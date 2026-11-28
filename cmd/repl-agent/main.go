package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"proxmox-replicator/internal/replica"
	"proxmox-replicator/internal/transport"
	"proxmox-replicator/internal/webui"

	"google.golang.org/grpc"
)

type tlsFlags struct{ ca, cert, key, peer string }

func (t *tlsFlags) register(flags *flag.FlagSet) {
	flags.StringVar(&t.ca, "ca", "", "trusted CA PEM file")
	flags.StringVar(&t.cert, "cert", "", "agent certificate PEM file")
	flags.StringVar(&t.key, "key", "", "agent private key PEM file")
	flags.StringVar(&t.peer, "peer-name", "", "peer's certificate DNS name")
}

func (t tlsFlags) load(server bool) (*tls.Config, error) {
	return transport.TLS(t.cert, t.key, t.ca, t.peer, server)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: repl-agent <target|sync|web> [flags]")
	}
	switch args[0] {
	case "web":
		return web(ctx, args[1:])
	case "target":
		return target(ctx, args[1:])
	case "sync":
		return syncSnapshot(ctx, args[1:])
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func target(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("target", flag.ContinueOnError)
	listen := flags.String("listen", "", "TCP listen address")
	directory := flags.String("store", "", "private destination storage directory")
	relationship := flags.String("relationship", "", "comma-separated authorized replication IDs, or * for a dedicated certificate authorized for all relationships")
	retain := flags.Int("retain", 1, "committed generations to keep, including the head (0 keeps all)")
	stagingTTL := flags.Duration("staging-ttl", 0, "expire idle staging and limit admission to one job (0 disables)")
	reflink := flags.Bool("require-reflink", false, "require copy-on-write file clones for increments")
	vg := flags.String("lvm-vg", "", "volume group for native target thin volumes")
	pool := flags.String("lvm-pool", "", "thin pool for native target thin volumes")
	allowPurge := flags.Bool("allow-purge", false, "allow irreversible purge for explicitly authorized relationship IDs")
	allowEnrollment := flags.Bool("allow-enrollment", false, "let the separately authorized console enroll unused destination VM IDs")
	recoveryMap := flags.String("recovery-vms", "", "comma-separated explicit relationship=destination VM mappings")
	recoveryPeer := flags.String("recovery-peer-name", "", "separate TLS client identity for VM recovery")
	recoveryStorage := flags.String("recovery-storage", "local-lvm", "Proxmox LVM-Thin storage for staged recovery disks")
	var tlsOptions tlsFlags
	tlsOptions.register(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *listen == "" || *directory == "" || (*relationship == "" && !*allowEnrollment) || flags.NArg() != 0 {
		return fmt.Errorf("target requires -listen, -store and -relationship")
	}
	if *allowPurge && *relationship == "*" {
		return fmt.Errorf("purge requires explicit relationship authorization")
	}
	config, err := tlsOptions.load(true)
	if err != nil {
		return err
	}
	if (*vg == "") != (*pool == "") {
		return fmt.Errorf("both -lvm-vg and -lvm-pool are required")
	}
	var native *replica.LVMOptions
	if *vg != "" {
		native = &replica.LVMOptions{VG: *vg, Pool: *pool}
	}
	storage, err := replica.OpenWithOptions(*directory, replica.Options{
		Retain: *retain, StagingTTL: *stagingTTL, RequireReflink: *reflink, LVM: native,
	})
	if err != nil {
		return err
	}
	defer storage.Close()
	maintain := func() error {
		if *relationship == "" {
			return nil
		}
		for _, id := range strings.Split(*relationship, ",") {
			if err := storage.Maintain(id); err != nil {
				return err
			}
		}
		return nil
	}
	if *relationship == "*" || *allowEnrollment {
		maintain = storage.MaintainAll
	}
	if err := maintain(); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	recovery := transport.RecoveryConfig{VMs: map[string]int{}, Storage: *recoveryStorage, PeerName: *recoveryPeer, AllowEnrollment: *allowEnrollment}
	if *recoveryMap != "" || *allowEnrollment {
		if native == nil || *relationship == "*" || *recoveryPeer == "" || *recoveryPeer == tlsOptions.peer {
			return fmt.Errorf("managed recovery requires native LVM, exact relationship authorization and a separate recovery TLS identity")
		}
		used := map[int]bool{}
		for _, mapping := range strings.Split(*recoveryMap, ",") {
			if *recoveryMap == "" {
				break
			}
			id, value, ok := strings.Cut(mapping, "=")
			vm, err := strconv.Atoi(value)
			if !ok || err != nil || vm < 100 || vm > 999999999 || !slices.Contains(strings.Split(*relationship, ","), id) ||
				used[vm] || recovery.VMs[id] != 0 {
				return fmt.Errorf("invalid recovery VM mapping %q", mapping)
			}
			used[vm] = true
			recovery.VMs[id] = vm
		}
	}
	if len(recovery.VMs) > 0 || *allowEnrollment {
		verify := config.VerifyConnection
		config.VerifyConnection = func(connection tls.ConnectionState) error {
			if len(connection.PeerCertificates) > 0 && slices.Contains(connection.PeerCertificates[0].DNSNames, *recoveryPeer) {
				return nil
			}
			return verify(connection)
		}
	}
	server := transport.NewServerWithRecovery(storage, *relationship, config, *allowPurge, recovery)
	stopped := make(chan struct{})
	defer close(stopped)
	if *retain > 0 || *stagingTTL > 0 {
		maintenanceDone := make(chan struct{})
		defer func() { <-maintenanceDone }()
		maintenanceStop := make(chan struct{})
		defer close(maintenanceStop)
		go func() {
			defer close(maintenanceDone)
			ticker := time.NewTicker(time.Minute)
			defer ticker.Stop()
			for {
				select {
				case <-maintenanceStop:
					return
				case <-ticker.C:
					if err := maintain(); err != nil {
						fmt.Fprintln(os.Stderr, "target maintenance:", err)
					}
				}
			}
		}()
	}
	go func() {
		select {
		case <-ctx.Done():
			server.GracefulStop()
		case <-stopped:
		}
	}()
	fmt.Fprintf(os.Stderr, "Listening on %s\n", listener.Addr())
	if err := server.Serve(listener); !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

func syncSnapshot(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("sync", flag.ContinueOnError)
	address := flags.String("target", "", "target agent address")
	relationship := flags.String("relationship", "", "replication relationship")
	sourcePath := flags.String("source", "", "immutable snapshot file or block device")
	basePath := flags.String("base", "", "immutable snapshot for the committed base")
	baseID := flags.String("base-id", "", "destination generation ID of the base snapshot")
	metadataPath := flags.String("thin-delta", "", "compact thin_delta XML for the two immutable snapshots")
	oldThinID := flags.Uint64("old-thin-id", 0, "thin device ID of the base snapshot")
	newThinID := flags.Uint64("new-thin-id", 0, "thin device ID of the source snapshot")
	deadline := flags.Duration("timeout", 30*time.Minute, "transfer deadline")
	var tlsOptions tlsFlags
	tlsOptions.register(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *address == "" || *relationship == "" || *sourcePath == "" ||
		*deadline <= 0 || flags.NArg() != 0 ||
		(*metadataPath == "" && (*basePath == "") != (*baseID == "")) ||
		(*metadataPath != "" && (*baseID == "" || *basePath != "" || *oldThinID == *newThinID)) {
		return fmt.Errorf("sync requires -target, -relationship, -source and both base flags for increments")
	}
	config, err := tlsOptions.load(false)
	if err != nil {
		return err
	}
	source, size, err := openImage(*sourcePath)
	if err != nil {
		return err
	}
	defer source.Close()

	var baseline io.ReaderAt
	if *basePath != "" {
		base, baseSize, err := openImage(*basePath)
		if err != nil {
			return err
		}
		defer base.Close()
		if size != baseSize {
			return fmt.Errorf("base and source sizes differ")
		}
		baseline = base
	}
	var manifest replica.Manifest
	if *metadataPath == "" {
		manifest, err = replica.Plan(*relationship, *baseID, baseline, source, size)
	} else {
		metadata, openErr := os.Open(*metadataPath)
		if openErr != nil {
			return openErr
		}
		defer metadata.Close()
		manifest, err = replica.PlanThinDelta(*relationship, *baseID, metadata, *oldThinID, *newThinID, source, size)
	}
	if err != nil {
		return err
	}
	client, err := transport.Dial(*address, config)
	if err != nil {
		return err
	}
	defer client.Close()
	transfer, cancel := context.WithTimeout(ctx, *deadline)
	defer cancel()
	id, err := client.Sync(transfer, manifest, source)
	if err != nil {
		return err
	}
	fmt.Println(id)
	return nil
}

func openImage(path string) (*os.File, int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, 0, err
	}
	mode := info.Mode()
	if mode.IsRegular() {
		return file, info.Size(), nil
	}
	if mode&os.ModeDevice != 0 && mode&os.ModeCharDevice == 0 {
		size, err := file.Seek(0, io.SeekEnd)
		if err == nil {
			return file, size, nil
		}
		file.Close()
		return nil, 0, err
	}
	file.Close()
	return nil, 0, fmt.Errorf("image must be a regular file or block device")
}

func web(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("web", flag.ContinueOnError)
	listen := flags.String("listen", "127.0.0.1:8443", "HTTPS listen address")
	cert := flags.String("cert", "", "HTTPS server certificate PEM")
	key := flags.String("key", "", "HTTPS server private key PEM")
	config := flags.String("config", "", "source-host UI configuration JSON")
	state := flags.String("state", "", "existing private state directory")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *cert == "" || *key == "" || *config == "" || *state == "" || flags.NArg() != 0 {
		return fmt.Errorf("web requires -cert, -key, -config and -state")
	}
	return webui.Serve(ctx, *listen, *cert, *key, *config, *state)
}
