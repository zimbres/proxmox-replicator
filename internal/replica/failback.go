package replica

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"
)

func (s *Store) failbackRecovery(host recoveryHost, config map[string]json.RawMessage, r RecoveryRequest, storage string) error {
	if err := s.checkRecoveryStorage(storage); err != nil {
		return err
	}
	diskName := "vm-" + host.vm + "-disk-0"
	diskRef := storage + ":" + diskName
	marker := "replica-generation: " + r.Generation
	description := rawString(config["description"])
	if r.Mode == "failback-verify" || !hasLine(description, marker) {
		return s.verifyFailbackShell(host, config, diskName)
	}
	network, err := RecoveryNetwork(config)
	if err != nil {
		return err
	}
	if err := host.verifyRecoveryConfig(config, network); err != nil {
		return err
	}
	args, err := failbackCleanupArgs(host.vm, config, r.DiskSlot, diskRef, marker, network)
	if err != nil {
		return err
	}
	if err := s.checkRecoveryClone(diskName, r.Generation); err != nil {
		return err
	}
	var snapshots []struct{ Name string }
	if err := host.query(host.path()+"/snapshot", &snapshots); err != nil {
		return err
	}
	if snapshots == nil {
		return fmt.Errorf("destination snapshot inventory could not be verified")
	}
	for _, snapshot := range snapshots {
		if snapshot.Name != "current" {
			return fmt.Errorf("destination has a snapshot that may reference the recovery disk")
		}
	}
	state, err := host.state()
	if err != nil {
		return err
	}
	switch state {
	case "running":
		ctx, cancel := context.WithTimeout(context.Background(), 105*time.Second)
		defer cancel()
		if _, err := lvmCommandContext(ctx, "qm", "shutdown", host.vm, "--timeout", "90"); err != nil {
			return fmt.Errorf("shut down failed-over destination: %w", err)
		}
	case "stopped":
	default:
		return fmt.Errorf("unknown destination power state %q", state)
	}
	if err := host.expectState("stopped"); err != nil {
		return err
	}
	if err := s.checkRecoveryClone(diskName, r.Generation); err != nil {
		return err
	}
	if _, err := lvmCommand("qm", args...); err != nil {
		return fmt.Errorf("discard failed-over destination disk: %w", err)
	}
	config, err = host.config()
	if err != nil {
		return err
	}
	return s.verifyFailbackShell(host, config, diskName)
}

func failbackCleanupArgs(vm string, config map[string]json.RawMessage, slot, diskRef, marker string, network map[string]string) ([]string, error) {
	description := rawString(config["description"])
	if !hasLine(description, marker) || hasLine(description, recoveryUnstarted) || hasLine(description, recoveryTestDisk) {
		return nil, fmt.Errorf("destination disk is not the promoted recovery clone")
	}
	if err := verifyRecoveryDisk(config, slot, diskRef); err != nil {
		return nil, err
	}
	digest := rawString(config["digest"])
	if digest == "" {
		return nil, fmt.Errorf("missing destination config digest")
	}
	remove := append([]string{slot, "boot"}, slices.Sorted(maps.Keys(network))...)
	return []string{"set", vm, "--digest", digest, "--force", "1", "--delete", strings.Join(remove, ","),
		"--description", withoutRecoveryMarkers(description, marker)}, nil
}

func (s *Store) verifyFailbackShell(host recoveryHost, config map[string]json.RawMessage, diskName string) error {
	if err := host.verify(config); err != nil {
		return err
	}
	if err := verifyRecoveryDisk(config, "", ""); err != nil {
		return err
	}
	for _, line := range strings.Split(rawString(config["description"]), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "replica-generation:") || strings.HasPrefix(strings.TrimSpace(line), "replica-recovery-") {
			return fmt.Errorf("destination still carries a recovery marker")
		}
	}
	if _, err := s.lvm.volume(diskName); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return err
		}
		return fmt.Errorf("destination recovery volume still exists")
	}
	return nil
}
