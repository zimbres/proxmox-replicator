package transport

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"proxmox-replicator/internal/delta"
	"proxmox-replicator/internal/replica"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMutualTLSSeedAndIncrement(t *testing.T) {
	clientTLS, serverTLS := testTLS(t)
	store, err := replica.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := NewServerWithRecovery(store, "vm100,vm200", serverTLS, false, RecoveryConfig{VMs: map[string]int{"vm100": 2100}, Storage: "local-lvm"})
	defer server.Stop()
	go func() { _ = server.Serve(listener) }()
	client, err := Dial(listener.Addr().String(), clientTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	seed := bytes.Repeat([]byte{6}, replica.ChunkSize+16)
	fresh := bytes.Clone(seed)
	clear(fresh[:replica.ChunkSize])
	fresh[replica.ChunkSize] = 9
	first, err := replica.Plan("vm100", "", nil, bytes.NewReader(seed), int64(len(seed)))
	if err != nil {
		t.Fatal(err)
	}
	id, err := client.Sync(ctx, first, bytes.NewReader(seed))
	if err != nil {
		t.Fatal(err)
	}
	second, err := replica.Plan("vm100", id, bytes.NewReader(seed), bytes.NewReader(fresh), int64(len(fresh)))
	if err != nil {
		t.Fatal(err)
	}
	head, err := client.Sync(ctx, second, bytes.NewReader(fresh))
	if err != nil {
		t.Fatal(err)
	}
	if found, err := store.Head("vm100"); err != nil || found != head || head == id {
		t.Fatalf("unexpected head %q: %v", found, err)
	}
	if _, err := client.Head(ctx, "vm200"); err != nil {
		t.Fatalf("second authorized relationship denied: %v", err)
	}
	if _, err := client.Head(ctx, "vm2"); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("partial ID was not denied: %v", err)
	}

	if err := client.Recover(ctx, replica.RecoveryRequest{Relationship: "vm100", VM: 2101, Mode: "provision"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("recovery allowed an unauthorized VM: %v", err)
	}

	denied := first
	denied.Relationship = "another-vm"
	if _, err := client.Sync(ctx, denied, bytes.NewReader(seed)); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("authorization result: %v", err)
	}
}

func testTLS(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
	}
	caPublic, caPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, caPublic, caPrivate)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(parsed)
	leaf := func(serial int64, name string, use x509.ExtKeyUsage) tls.Certificate {
		t.Helper()
		public, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		template := &x509.Certificate{
			SerialNumber: big.NewInt(serial), DNSNames: []string{name},
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{use},
			NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		}
		cert, err := x509.CreateCertificate(rand.Reader, template, parsed, public, caPrivate)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{cert}, PrivateKey: key}
	}
	return &tls.Config{
			MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{leaf(2, "source.example", x509.ExtKeyUsageClientAuth)},
			ServerName: "target.example", RootCAs: roots,
		}, &tls.Config{
			MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{leaf(3, "target.example", x509.ExtKeyUsageServerAuth)},
			ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots,
			VerifyConnection: func(state tls.ConnectionState) error {
				if len(state.PeerCertificates) != 1 {
					return fmt.Errorf("unexpected certificate chain")
				}
				return state.PeerCertificates[0].VerifyHostname("source.example")
			},
		}
}

func TestLabThinDeltaTransport(t *testing.T) {
	basePath := os.Getenv("REPL_LAB_BASE")
	if basePath == "" {
		t.Skip("real LVM-Thin snapshots were not supplied")
	}
	open := func(path string) *os.File {
		t.Helper()
		file, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		return file
	}
	thinID := func(variable string) uint64 {
		t.Helper()
		id, err := strconv.ParseUint(os.Getenv(variable), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	base := open(basePath)
	fresh := open(os.Getenv("REPL_LAB_NEW"))
	metadata := open(os.Getenv("REPL_LAB_DELTA"))
	size, err := fresh.Seek(0, io.SeekEnd)
	if err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	options := replica.Options{Retain: 2, StagingTTL: time.Hour}
	if vg := os.Getenv("REPL_LAB_TARGET_VG"); vg != "" {
		options.LVM = &replica.LVMOptions{VG: vg, Pool: os.Getenv("REPL_LAB_TARGET_POOL")}
	}
	store, err := replica.OpenWithOptions(root, options)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	clientTLS, serverTLS := testTLS(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer(store, "lvm-lab", serverTLS, true)
	defer server.Stop()
	go func() { _ = server.Serve(listener) }()
	client, err := Dial(listener.Addr().String(), clientTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	seed, err := replica.Plan("lvm-lab", "", nil, base, size)
	if err != nil {
		t.Fatal(err)
	}
	baseID, err := client.Sync(ctx, seed, base)
	if err != nil {
		t.Fatal(err)
	}
	increment, err := replica.PlanThinDelta("lvm-lab", baseID, metadata, thinID("REPL_LAB_BASE_ID"), thinID("REPL_LAB_NEW_ID"), fresh, size)
	if err != nil {
		t.Fatal(err)
	}
	if len(increment.Chunks) == 0 {
		t.Fatal("lab fixture contains no changed chunks")
	}
	id, err := client.Sync(ctx, increment, fresh)
	if err != nil {
		t.Fatal(err)
	}
	image := open(filepath.Join(root, "lvm-lab", id, "disk.raw"))
	if err := delta.Verify(fresh, image, size); err != nil {
		t.Fatal(err)
	}
	priorImage := open(filepath.Join(root, "lvm-lab", baseID, "disk.raw"))
	if err := delta.Verify(base, priorImage, size); err != nil {
		t.Fatalf("committed base changed: %v", err)
	}
	if options.LVM != nil {
		if err := priorImage.Close(); err != nil {
			t.Fatal(err)
		}
		oldestDisk := filepath.Join(root, "lvm-lab", baseID, "disk.raw")
		oldestLV, err := os.Readlink(oldestDisk)
		if err != nil {
			t.Fatal(err)
		}
		third, err := replica.Plan("lvm-lab", id, fresh, fresh, size)
		if err != nil {
			t.Fatal(err)
		}
		last, err := client.Sync(ctx, third, fresh)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Maintain("lvm-lab"); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(oldestLV); !os.IsNotExist(err) {
			t.Fatalf("native retention did not remove old LV: %v", err)
		}
		if err := image.Close(); err != nil {
			t.Fatal(err)
		}
		lv, err := os.Readlink(filepath.Join(root, "lvm-lab", last, "disk.raw"))
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Purge(ctx, "lvm-lab", strings.Repeat("b", 64), last); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(lv); !os.IsNotExist(err) {
			t.Fatalf("purged managed LV is still present: %v", err)
		}
		if found, err := client.Head(ctx, "lvm-lab"); err != nil || found != "" {
			t.Fatalf("head after purge %q: %v", found, err)
		}
		if _, err := client.Sync(ctx, seed, base); err != nil {
			t.Fatalf("could not reseed after purge: %v", err)
		}

	}
}
