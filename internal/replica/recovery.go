package replica

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

type RecoveryRequest struct {
	Relationship string
	VM           int
	Generation   string
	DiskSlot     string
	Mode         string
	Options      map[string]string
	Network      map[string]string
}

var recoverySlot = regexp.MustCompile(`^(scsi|virtio|sata|ide)[0-9]+$`)

const recoveryUnstarted = "replica-recovery-state: staged"
const recoveryTestDisk = "replica-recovery-mode: test"

// TestRecoveryFailure means a failed test made no changes or verified its cleanup.
type TestRecoveryFailure struct{ error }

func recoveryOption(key string) bool {
	switch key {
	case "memory", "cores", "sockets", "cpu", "machine", "bios", "scsihw", "ostype", "numa", "agent", "kvm", "serial0":
		return true
	}
	return false
}

func (s *Store) Recover(r RecoveryRequest, storage string, requireEnrollment bool) (result error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	test := r.Mode == "test"
	testModified := false
	defer func() {
		if test && !testModified && result != nil {
			result = &TestRecoveryFailure{result}
		}
	}()
	if s.lvm == nil || !nameForStorage(storage) || !relationshipName.MatchString(r.Relationship) || r.VM < 100 || r.VM > 999999999 {
		return fmt.Errorf("native recovery requires an exact VM mapping and LVM-Thin target")
	}
	if requireEnrollment {
		if err := s.loadEnrollments(); err != nil {
			return err
		}
		if s.enrollments[r.Relationship] != r.VM {
			return fmt.Errorf("destination enrollment changed")
		}
	}
	if r.Mode != "provision" && r.Mode != "stage" && r.Mode != "prepare" && r.Mode != "start" && r.Mode != "promote" && r.Mode != "unstage" && r.Mode != "failback" && r.Mode != "failback-verify" && !test {
		return fmt.Errorf("invalid recovery operation")
	}
	if len(r.Network) != 0 && r.Mode != "prepare" && r.Mode != "promote" {
		return fmt.Errorf("network settings require planned promotion")
	}
	for key, value := range r.Network {
		if !recoveryNIC.MatchString(key) {
			return fmt.Errorf("invalid recovery NIC %q", key)
		}
		properties, err := recoveryNICProperties(value)
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		if bridge := properties["bridge"]; bridge != "" {
			if _, err := lvmCommand("ip", "link", "show", "dev", bridge); err != nil {
				return fmt.Errorf("destination bridge %s for %s is unavailable: %w", bridge, key, err)
			}
		}
	}
	node, err := os.Hostname()
	if err != nil || !nameForStorage(node) {
		return fmt.Errorf("cannot determine the local Proxmox node")
	}
	for key, value := range r.Options {
		if !recoveryOption(key) || value == "" || len(value) > 256 || strings.ContainsAny(value, "\r\n\x00") || key == "serial0" && value != "socket" || key == "kvm" && value != "0" && value != "1" {
			return fmt.Errorf("invalid recovery VM option %q", key)
		}
	}
	if r.Mode != "provision" {
		if !validID(r.Generation) || !recoverySlot.MatchString(r.DiskSlot) {
			return fmt.Errorf("invalid recovery generation or disk slot")
		}
		head, err := s.head(r.Relationship)
		if err != nil {
			return err
		}
		if head != r.Generation {
			return fmt.Errorf("recovery must use the current committed generation")
		}
	}
	host := recoveryHost{node: node, vm: strconv.Itoa(r.VM),
		owner: "replication-owner: " + s.lvm.Owner + " " + r.Relationship}
	config, err := host.config()
	if err != nil && r.Mode == "provision" {
		keys := make([]string, 0, len(r.Options))
		for key := range r.Options {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		args := []string{"create", host.vm, "--name", "repl-" + host.vm, "--description", host.owner, "--onboot", "0"}
		for _, key := range keys {
			args = append(args, "--"+key, r.Options[key])
		}
		if _, err := lvmCommand("qm", args...); err != nil {
			return fmt.Errorf("allocate recovery VM: %w", err)
		}
		config, err = host.config()
	}
	if err != nil {
		return err
	}
	if r.Mode == "failback" || r.Mode == "failback-verify" {
		return s.failbackRecovery(host, config, r, storage)
	}
	if err := host.verify(config); err != nil {
		return err
	}
	if r.Mode == "provision" {
		return nil
	}

	if err := s.checkRecoveryStorage(storage); err != nil {
		return err
	}
	marker := "replica-generation: " + r.Generation
	diskName := "vm-" + host.vm + "-disk-0"
	diskRef := storage + ":" + diskName
	if r.Mode == "unstage" {
		if hasLine(rawString(config["description"]), recoveryTestDisk) {
			return fmt.Errorf("destination has a test recovery disk")
		}
		return s.unstageRecoveryClone(host, config, r, marker, diskName, diskRef, "")
	}
	if err := s.lvm.activate(r.Generation, s.diskDir(r.Relationship, r.Generation), true); err != nil {
		return err
	}
	if hasLine(rawString(config["description"]), marker) {
		if test || hasLine(rawString(config["description"]), recoveryTestDisk) {
			return fmt.Errorf("destination already has a staged recovery disk")
		}
		if err := verifyRecoveryDisk(config, r.DiskSlot, diskRef); err != nil {
			return err
		}
		if err := s.checkRecoveryClone(diskName, r.Generation); err != nil {
			return err
		}
		if r.Mode == "stage" || r.Mode == "prepare" {
			return nil
		}
		description := rawString(config["description"])
		if hasLine(description, recoveryUnstarted) || len(r.Network) != 0 {
			digest := rawString(config["digest"])
			if digest == "" {
				return fmt.Errorf("missing target config digest")
			}
			args := []string{"set", host.vm, "--digest", digest, "--description", withoutRecoveryMarkers(description, recoveryUnstarted)}
			for _, key := range slices.Sorted(maps.Keys(r.Network)) {
				args = append(args, "--"+key, r.Network[key])
			}
			if _, err := lvmCommand("qm", args...); err != nil {
				return fmt.Errorf("configure destination for recovery start: %w", err)
			}
		}
		if r.Mode == "promote" {
			config, err = host.config()
			if err != nil {
				return err
			}
			if err := host.verifyWithNetwork(config, r.Network); err != nil {
				return err
			}
			if !hasLine(rawString(config["description"]), marker) {
				return fmt.Errorf("destination recovery generation changed")
			}
			if err := verifyRecoveryDisk(config, r.DiskSlot, diskRef); err != nil {
				return err
			}
		}
		if _, err := lvmCommand("qm", "start", host.vm); err != nil {
			return err
		}
		return host.expectState("running")
	}
	if r.Mode == "start" || r.Mode == "promote" {
		return fmt.Errorf("recovery disk is not staged")
	}
	if err := verifyRecoveryDisk(config, "", ""); err != nil {
		return err
	}
	digest := rawString(config["digest"])
	if digest == "" {
		return fmt.Errorf("missing target config digest")
	}
	description := host.owner + "\n" + marker + "\n" + recoveryUnstarted
	originalBoot := rawString(config["boot"])
	if test {
		if _, err := s.lvm.volume(diskName); !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				return err
			}
			return fmt.Errorf("test failover requires an unused recovery volume name")
		}
		testModified = true
		description = rawString(config["description"]) + "\n" + marker + "\n" + recoveryUnstarted + "\n" + recoveryTestDisk
	}
	if err := s.stageRecoveryClone(diskName, r.Generation); err != nil {
		return err
	}
	if _, err := lvmCommand("qm", "set", host.vm, "--digest", digest, "--"+r.DiskSlot, diskRef,
		"--boot", "order="+r.DiskSlot, "--description", description); err != nil {
		return err
	}
	config, err = host.config()
	if err != nil {
		return err
	}
	if err := host.verify(config); err != nil {
		return err
	}
	if description := rawString(config["description"]); !hasLine(description, marker) || !hasLine(description, recoveryUnstarted) {
		return fmt.Errorf("could not verify recovery generation marker")
	}
	if err := verifyRecoveryDisk(config, r.DiskSlot, diskRef); err != nil {
		return err
	}
	if test {
		if !hasLine(rawString(config["description"]), recoveryTestDisk) {
			return fmt.Errorf("could not verify test recovery marker")
		}
		return s.testRecoveryClone(host, r, marker, diskName, diskRef, originalBoot)
	}
	return nil
}

func (s *Store) testRecoveryClone(host recoveryHost, r RecoveryRequest, marker, diskName, diskRef, originalBoot string) (result error) {
	defer func() {
		if err := s.discardTestRecoveryClone(host, r, marker, diskName, diskRef, originalBoot); err != nil {
			result = errors.Join(result, fmt.Errorf("discard test recovery disk: %w", err))
		} else if result != nil {
			result = &TestRecoveryFailure{result}
		}
	}()

	if _, err := lvmCommand("qm", "start", host.vm); err != nil {
		return fmt.Errorf("start test VM: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	for {
		if _, err := lvmCommandContext(ctx, "qm", "agent", host.vm, "ping"); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("test VM guest agent did not respond within 90 seconds")
		case <-time.After(3 * time.Second):
		}
	}
}

func (s *Store) discardTestRecoveryClone(host recoveryHost, r RecoveryRequest, marker, diskName, diskRef, originalBoot string) error {
	config, err := host.config()
	if err != nil {
		return err
	}
	description := rawString(config["description"])
	if !hasLine(description, host.owner) || !hasLine(description, marker) || !hasLine(description, recoveryTestDisk) {
		return fmt.Errorf("destination test recovery identity changed")
	}
	if err := verifyRecoveryDisk(config, r.DiskSlot, diskRef); err != nil {
		return err
	}
	if err := s.checkRecoveryClone(diskName, r.Generation); err != nil {
		return err
	}
	state, err := host.state()
	if err != nil {
		return err
	}
	switch state {
	case "running":
		if _, err := lvmCommand("qm", "stop", host.vm); err != nil {
			return fmt.Errorf("stop test VM: %w", err)
		}
	case "stopped":
	default:
		return fmt.Errorf("unknown test VM status %q", state)
	}
	if err := host.verify(config); err != nil {
		return err
	}
	return s.unstageRecoveryClone(host, config, r, marker, diskName, diskRef, originalBoot)
}

func (s *Store) unstageRecoveryClone(host recoveryHost, config map[string]json.RawMessage, r RecoveryRequest, marker, diskName, diskRef, originalBoot string) error {
	args, err := recoveryCleanupArgs(host.vm, config, r.DiskSlot, diskRef, marker, originalBoot)
	if err != nil {
		return err
	}
	if len(args) != 0 {
		if err := s.checkRecoveryClone(diskName, r.Generation); err != nil {
			return err
		}
		if _, err := lvmCommand("qm", args...); err != nil {
			return fmt.Errorf("remove staged recovery disk: %w", err)
		}
	}
	if _, err := s.lvm.volume(diskName); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return err
		}
		return fmt.Errorf("staged recovery volume still exists")
	}
	config, err = host.config()
	if err != nil {
		return err
	}
	if err := host.verify(config); err != nil {
		return err
	}
	if description := rawString(config["description"]); hasLine(description, marker) || hasLine(description, recoveryUnstarted) || hasLine(description, recoveryTestDisk) {
		return fmt.Errorf("staged recovery generation is still configured")
	}
	if originalBoot != "" && rawString(config["boot"]) != originalBoot {
		return fmt.Errorf("original destination boot order was not restored")
	}
	return verifyRecoveryDisk(config, "", "")
}

func recoveryCleanupArgs(vm string, config map[string]json.RawMessage, slot, diskRef, marker, originalBoot string) ([]string, error) {
	description := rawString(config["description"])
	if !hasLine(description, marker) {
		return nil, verifyRecoveryDisk(config, "", "")
	}
	if !hasLine(description, recoveryUnstarted) {
		return nil, fmt.Errorf("destination disk is not marked as staged and unstarted")
	}
	if err := verifyRecoveryDisk(config, slot, diskRef); err != nil {
		return nil, err
	}
	digest := rawString(config["digest"])
	if digest == "" {
		return nil, fmt.Errorf("missing target config digest")
	}
	args := []string{"set", vm, "--digest", digest, "--force", "1",
		"--description", withoutRecoveryMarkers(description, marker, recoveryUnstarted, recoveryTestDisk)}
	if originalBoot != "" {
		return append(args, "--delete", slot, "--boot", originalBoot), nil
	}
	return append(args, "--delete", slot+",boot"), nil
}

func withoutRecoveryMarkers(description string, markers ...string) string {
	var lines []string
	for _, line := range strings.Split(description, "\n") {
		if !slices.Contains(markers, strings.TrimSpace(line)) {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "\n")
}

func nameForStorage(value string) bool { return lvmName.MatchString(value) }

func hasLine(value, wanted string) bool {
	for _, line := range strings.Split(value, "\n") {
		if strings.TrimSpace(line) == wanted {
			return true
		}
	}
	return false
}

func rawString(raw json.RawMessage) string {
	var value string
	_ = json.Unmarshal(raw, &value)
	return value
}

type recoveryHost struct{ node, vm, owner string }

func (h recoveryHost) query(path string, out any, args ...string) error {
	command := append([]string{"get", path, "--output-format", "json"}, args...)
	data, err := lvmCommand("pvesh", command...)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

func (h recoveryHost) path() string { return "/nodes/" + h.node + "/qemu/" + h.vm }

func (h recoveryHost) config() (map[string]json.RawMessage, error) {
	var config map[string]json.RawMessage
	err := h.query(h.path()+"/config", &config, "--current", "1")
	return config, err
}

func (h recoveryHost) expectState(wanted string) error {
	state, err := h.state()
	if err != nil {
		return err
	}
	if state != wanted {
		return fmt.Errorf("target VM %s is %s; expected %s", h.vm, state, wanted)
	}
	return nil
}

func (h recoveryHost) state() (string, error) {
	var status struct{ Status string }
	if err := h.query(h.path()+"/status/current", &status); err != nil {
		return "", err
	}
	return status.Status, nil
}

func (h recoveryHost) verify(cfg map[string]json.RawMessage) error {
	return h.verifyWithNetwork(cfg, nil)
}

func (h recoveryHost) verifyWithNetwork(cfg map[string]json.RawMessage, expected map[string]string) error {
	if err := h.verifyRecoveryConfig(cfg, expected); err != nil {
		return err
	}
	return h.expectState("stopped")
}

func (h recoveryHost) verifyRecoveryConfig(cfg map[string]json.RawMessage, expected map[string]string) error {
	if !hasLine(rawString(cfg["description"]), h.owner) {
		return fmt.Errorf("destination VM is not owned by this receiver relationship")
	}
	if onboot := string(cfg["onboot"]); onboot != "" && onboot != "0" && onboot != "false" && onboot != `"0"` {
		return fmt.Errorf("target VM autostart must be disabled")
	}
	if rawString(cfg["lock"]) != "" {
		return fmt.Errorf("target VM is locked")
	}
	for key := range cfg {
		if key == "args" || key == "hookscript" || strings.HasPrefix(key, "net") && !recoveryNIC.MatchString(key) || strings.HasPrefix(key, "hostpci") ||
			strings.HasPrefix(key, "usb") || strings.HasPrefix(key, "virtiofs") {
			return fmt.Errorf("managed recovery does not allow device or hook %s", key)
		}
	}
	if err := verifyRecoveryNetwork(cfg, expected); err != nil {
		return err
	}
	var pending []map[string]json.RawMessage
	if err := h.query(h.path()+"/pending", &pending); err != nil {
		return err
	}
	if pending == nil {
		return fmt.Errorf("target VM pending configuration could not be verified")
	}
	for _, item := range pending {
		del := string(item["delete"])
		if _, ok := item["pending"]; ok || del != "" && del != "0" && del != "false" && del != "null" {
			return fmt.Errorf("target VM has pending configuration")
		}
	}
	var resources []struct{ SID string }
	if err := h.query("/cluster/ha/resources", &resources); err != nil {
		return err
	}
	for _, item := range resources {
		if item.SID == "vm:"+h.vm {
			return fmt.Errorf("target VM is managed by HA")
		}
	}
	return nil
}

func verifyRecoveryDisk(config map[string]json.RawMessage, slot, reference string) error {
	for key, value := range config {
		if recoverySlot.MatchString(key) || strings.HasPrefix(key, "unused") || key == "efidisk0" || key == "tpmstate0" {
			disk, _, _ := strings.Cut(rawString(value), ",")
			if key != slot || disk != reference {
				return fmt.Errorf("destination VM already has a different disk")
			}
		}
	}
	if slot != "" {
		disk, _, _ := strings.Cut(rawString(config[slot]), ",")
		if disk != reference || rawString(config["boot"]) != "order="+slot {
			return fmt.Errorf("recovery boot disk is not configured")
		}
	}
	return nil
}

func (s *Store) checkRecoveryStorage(storage string) error {
	var actual struct{ Type, Vgname, Thinpool string }
	if err := (recoveryHost{}).query("/storage/"+storage, &actual); err != nil {
		return err
	}
	if actual.Type != "lvmthin" || actual.Vgname != s.lvm.VG || actual.Thinpool != s.lvm.Pool {
		return fmt.Errorf("recovery storage does not point to the receiver thin pool")
	}
	return nil
}

func (s *Store) checkRecoveryClone(name, generation string) error {
	volume, err := s.lvm.volume(name)
	if err != nil {
		return err
	}
	tags := strings.Split(volume.Tags, ",")
	owner, version := false, false
	for _, tag := range tags {
		owner = owner || strings.TrimSpace(tag) == s.lvm.Owner+"_recovery"
		version = version || strings.TrimSpace(tag) == "replgen_"+generation
	}
	if len(volume.Attr) < 2 || volume.Attr[0] != 'V' || volume.Attr[1] != 'w' || volume.Pool != s.lvm.Pool || !owner || !version {
		return fmt.Errorf("existing recovery volume is not the owned clone of this generation")
	}
	return nil
}

func (s *Store) stageRecoveryClone(name, generation string) error {
	if err := s.checkRecoveryClone(name, generation); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if _, err := lvmCommand("lvcreate", "--snapshot", "--permission", "rw", "--addtag", s.lvm.Owner+"_recovery",
			"--addtag", "replgen_"+generation, "--name", name, s.lvm.VG+"/"+s.lvm.name(generation)); err != nil {
			return err
		}
		if err := s.checkRecoveryClone(name, generation); err != nil {
			return err
		}
	}
	_, err := lvmCommand("lvchange", "-ay", "-K", s.lvm.VG+"/"+name)
	return err
}
