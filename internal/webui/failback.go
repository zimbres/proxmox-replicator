package webui

import (
	"context"
	"fmt"
	"path/filepath"
)

func (s *server) failback(ctx context.Context, auth credentials, p Profile, generation string, log func(string)) error {
	slot, err := s.recoveryDiskSlot(ctx, auth, p, generation)
	if err != nil {
		return err
	}
	s.mu.Lock()
	base := s.jobs[p.ID].Captures.Base
	s.mu.Unlock()
	checkSource := func() (string, error) {
		config, err := s.source.config(ctx, auth, p.SourceVM)
		if err != nil {
			return "", err
		}
		if err := checkAutostart(config, p.SourceVM); err != nil {
			return "", err
		}
		if err := s.source.noHA(ctx, auth, p.SourceVM); err != nil {
			return "", err
		}
		if err := s.source.noPending(ctx, auth, p.SourceVM); err != nil {
			return "", err
		}
		origin, err := s.sourceDisk(ctx, config, p.SourceVM)
		if err != nil {
			return "", err
		}
		expectedSnapshot := filepath.Join(filepath.Dir(origin), "snap_"+filepath.Base(origin)+"_"+base.Name)
		if base.Path != expectedSnapshot {
			return "", fmt.Errorf("source disk does not match the original replication baseline")
		}
		return s.source.state(ctx, auth, p.SourceVM)
	}
	state, err := checkSource()
	if err != nil {
		return err
	}
	mode := "failback"
	if state == "running" {
		// A retry after the source start can only verify an already cleaned target.
		mode = "failback-verify"
	}
	log(fmt.Sprintf("Returning destination VM %d to replication standby", p.TargetVM))
	if err := s.runAgentRecovery(ctx, p, mode, generation, slot, nil); err != nil {
		return err
	}
	log("Confirmed destination is stopped and its recovery disk and network interfaces are removed")
	state, err = checkSource()
	if err != nil {
		return err
	}
	if state == "stopped" {
		log(fmt.Sprintf("Starting original source VM %d", p.SourceVM))
		if err := s.source.task(ctx, auth, s.source.vm(p.SourceVM)+"/status/start", nil); err != nil {
			return err
		}
	}
	state, err = s.source.state(ctx, auth, p.SourceVM)
	if err != nil {
		return err
	}
	if state != "running" {
		return fmt.Errorf("source VM did not report running after failback")
	}
	if err := s.runAgentRecovery(ctx, p, "failback-verify", generation, slot, nil); err != nil {
		return fmt.Errorf("verify standby destination after source start: %w", err)
	}
	log("Confirmed original source VM is running. Forward replication can resume.")
	return nil
}
