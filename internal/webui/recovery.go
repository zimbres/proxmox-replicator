package webui

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"proxmox-replicator/internal/replica"
	"proxmox-replicator/internal/transport"
)

var diskSlot = regexp.MustCompile("^(scsi|sata|virtio|ide)[0-9]+$")
var nic = regexp.MustCompile("^net[0-9]+$")
var generationID = regexp.MustCompile("^[a-f0-9]{64}$")

func (s *server) recovery(ctx context.Context, auth credentials, profile Profile, drill bool, generation string, log func(string), arm func() error) error {
	if !generationID.MatchString(generation) {
		return fmt.Errorf("no committed target generation")
	}
	if drill && profile.AgentRecovery {
		return s.agentTestFailover(ctx, auth, profile, generation, log, arm)
	}
	if !drill && profile.AgentRecovery {
		return s.agentFailover(ctx, auth, profile, generation, log, arm)
	}
	vm := profile.TargetVM
	if drill {
		vm = profile.TestVM
	}
	if vm == 0 {
		return fmt.Errorf("no test VM configured")
	}
	config, err := s.target.config(ctx, credentials{}, vm)
	if err != nil {
		return err
	}
	marker := "replica-generation: " + generation
	var marked bool
	for _, line := range strings.Split(textValue(config["description"]), "\n") {
		if strings.TrimSpace(line) == marker {
			marked = true
		}
	}
	if !marked || textValue(config["digest"]) == "" {
		return fmt.Errorf("target VM %d is not marked as staged for the committed generation", vm)
	}
	if err := stagedDisk(config, vm); err != nil {
		return err
	}
	if err := s.target.noPending(ctx, credentials{}, vm); err != nil {
		return err
	}
	if err := s.target.noHA(ctx, credentials{}, vm); err != nil {
		return err
	}
	if err := checkAutostart(config, vm); err != nil {
		return err
	}
	state, err := s.target.state(ctx, credentials{}, vm)
	if err != nil {
		return err
	}
	if state != "stopped" {
		return fmt.Errorf("target VM %d must be stopped", vm)
	}
	if drill {
		if err := s.isolate(ctx, vm, config, log); err != nil {
			return err
		}
		config, err = s.target.config(ctx, credentials{}, vm)
		if err != nil {
			return err
		}
		if err := verifyIsolation(config); err != nil {
			return err
		}
	} else if err := s.stopSource(ctx, auth, profile, log, arm); err != nil {
		return err
	}
	// Detect a new replica commit during the operation. The staged VM is tied to a specific commit.
	current, err := s.head(ctx, profile)
	if err != nil {
		return err
	}
	if current != generation {
		return fmt.Errorf("committed generation changed during recovery")
	}
	checked, err := s.target.config(ctx, credentials{}, vm)
	if err != nil {
		return err
	}
	if textValue(checked["digest"]) == "" || textValue(checked["digest"]) != textValue(config["digest"]) {
		return fmt.Errorf("target VM configuration changed during recovery")
	}
	if !drill {
		state, err := s.source.state(ctx, auth, profile.SourceVM)
		if err != nil {
			return err
		}
		if state != "stopped" {
			return fmt.Errorf("source VM restarted before target activation")
		}
	}
	if err := s.target.noPending(ctx, credentials{}, vm); err != nil {
		return err
	}
	log(fmt.Sprintf("Starting target VM %d", vm))
	if err := s.target.task(ctx, credentials{}, s.target.vm(vm)+"/status/start", nil); err != nil {
		return err
	}
	state, err = s.target.state(ctx, credentials{}, vm)
	if err != nil {
		return err
	}
	if state != "running" {
		return fmt.Errorf("target VM did not report running")
	}
	return nil
}

func checkAutostart(config map[string]json.RawMessage, vm int) error {
	if value, present := config["onboot"]; present {
		switch string(value) {
		case "false", "0", `"0"`:
		default:
			return fmt.Errorf("disable start at boot for VM %d before recovery", vm)
		}
	}
	if textValue(config["lock"]) != "" {
		return fmt.Errorf("VM %d is locked", vm)
	}
	return nil
}

func (s *server) isolate(ctx context.Context, vm int, config map[string]json.RawMessage, log func(string)) error {
	digest := textValue(config["digest"])
	if digest == "" {
		return fmt.Errorf("target VM config digest is unavailable")
	}
	form := url.Values{"digest": {digest}}
	for key, raw := range config {
		if forbiddenDrillDevice(key) {
			return fmt.Errorf("test VM contains unsupported device or hook %s", key)
		}
		if !nic.MatchString(key) {
			continue
		}
		value := textValue(raw)
		if value == "" {
			return fmt.Errorf("cannot read interface %s", key)
		}
		parts := strings.Split(value, ",")
		isolated := parts[:0]
		for _, part := range parts {
			if !strings.HasPrefix(part, "link_down=") {
				isolated = append(isolated, part)
			}
		}
		form.Set(key, strings.Join(append(isolated, "link_down=1"), ","))
	}
	if len(form) > 1 {
		log(fmt.Sprintf("Disconnecting %d network interfaces on test VM %d", len(form)-1, vm))
		if err := s.target.call(ctx, credentials{}, http.MethodPut, s.target.vm(vm)+"/config", form, nil); err != nil {
			return err
		}
	}
	current, err := s.target.config(ctx, credentials{}, vm)
	if err != nil {
		return err
	}
	if err := verifyIsolation(current); err != nil {
		return err
	}
	log("Verified test VM network links are disconnected")
	return nil
}

func verifyIsolation(current map[string]json.RawMessage) error {
	for key, raw := range current {
		if forbiddenDrillDevice(key) {
			return fmt.Errorf("test isolation could not be verified for %s", key)
		}
		if !nic.MatchString(key) {
			continue
		}
		down := false
		for _, item := range strings.Split(textValue(raw), ",") {
			if item == "link_down=1" {
				down = true
			}
		}
		if !down {
			return fmt.Errorf("interface %s is still connected", key)
		}
	}
	return nil
}

func forbiddenDrillDevice(key string) bool {
	return key == "args" || key == "hookscript" || strings.HasPrefix(key, "hostpci") ||
		strings.HasPrefix(key, "usb") || strings.HasPrefix(key, "virtiofs")
}

func stagedDisk(config map[string]json.RawMessage, vm int) error {
	pattern := regexp.MustCompile(fmt.Sprintf("^[A-Za-z0-9_-]+:vm-%d-disk-[0-9]+$", vm))
	count := 0
	for key, value := range config {
		if key == "efidisk0" || key == "tpmstate0" {
			return fmt.Errorf("VM %d has extra persistent platform volumes", vm)
		}
		if !diskSlot.MatchString(key) {
			continue
		}
		properties := strings.Split(textValue(value), ",")
		cdrom := false
		for _, prop := range properties[1:] {
			if prop == "media=cdrom" {
				cdrom = true
			}
		}
		if cdrom {
			continue
		}
		if !pattern.MatchString(properties[0]) {
			return fmt.Errorf("VM %d must use its own staged disk volume", vm)
		}
		count++
	}
	if count != 1 {
		return fmt.Errorf("VM %d must have exactly one staged disk", vm)
	}
	return nil
}

// failoverAborted means the shutdown task ended and the source is still running.
// Both recovery paths return this error before attempting to start the destination.
type failoverAborted struct{ error }

func (s *server) stopSource(ctx context.Context, auth credentials, profile Profile, log func(string), arm func() error) error {
	if err := s.source.noHA(ctx, auth, profile.SourceVM); err != nil {
		return err
	}
	sourceConfig, err := s.source.config(ctx, auth, profile.SourceVM)
	if err != nil {
		return err
	}
	if err := checkAutostart(sourceConfig, profile.SourceVM); err != nil {
		return err
	}
	state, err := s.source.state(ctx, auth, profile.SourceVM)
	if err != nil {
		return err
	}
	if err := arm(); err != nil {
		return err
	}
	if state == "running" {
		log(fmt.Sprintf("Requesting graceful shutdown of source VM %d", profile.SourceVM))
		if err := s.source.task(ctx, auth, s.source.vm(profile.SourceVM)+"/status/shutdown",
			url.Values{"timeout": {"90"}}); err != nil {
			var failure *proxmoxTaskFailed
			if errors.As(err, &failure) && failure.exitStatus != "" {
				if state, checkErr := s.source.state(ctx, auth, profile.SourceVM); checkErr == nil && state == "running" {
					return &failoverAborted{error: err}
				}
			}
			return err
		}
	}
	// Re-check source state and automatic-start settings immediately before promotion.
	sourceConfig, err = s.source.config(ctx, auth, profile.SourceVM)
	if err != nil {
		return err
	}
	if err := checkAutostart(sourceConfig, profile.SourceVM); err != nil {
		return err
	}
	if err := s.source.noHA(ctx, auth, profile.SourceVM); err != nil {
		return err
	}
	state, err = s.source.state(ctx, auth, profile.SourceVM)
	if err != nil {
		return err
	}
	if state != "stopped" {
		return fmt.Errorf("source shutdown could not be confirmed")
	}
	log("Confirmed source VM is stopped")
	return nil
}

func (s *server) runAgentRecovery(ctx context.Context, p Profile, action, generation, slot string, options map[string]string) error {
	client, err := s.recoveryClient(p)
	if err != nil {
		return err
	}
	defer client.Close()
	return client.Recover(ctx, replica.RecoveryRequest{
		Relationship: p.ID, VM: p.TargetVM, Mode: action, Generation: generation, DiskSlot: slot, Options: options,
	})
}

func (s *server) recoveryClient(p Profile) (*transport.Client, error) {
	tls, err := transport.TLS(s.recoveryCertificate, s.recoveryKey, p.CA, p.PeerName, false)
	if err != nil {
		return nil, err
	}
	return transport.Dial(p.Address, tls)
}

func (s *server) recoveryDiskSlot(ctx context.Context, auth credentials, p Profile, generation string) (string, error) {
	s.mu.Lock()
	base := s.jobs[p.ID].Captures.Base
	s.mu.Unlock()
	if base.Generation != generation || base.Name == "" {
		return "", fmt.Errorf("automatic recovery requires the source capture for the committed generation")
	}
	config, err := s.captureConfig(ctx, auth, p, base.Name)
	if err != nil {
		return "", err
	}
	slot := ""
	for key, value := range config {
		if diskSlot.MatchString(key) && !strings.Contains(","+textValue(value)+",", ",media=cdrom,") {
			if slot != "" {
				return "", fmt.Errorf("automatic recovery supports one boot disk")
			}
			slot = key
		}
	}
	if slot == "" {
		return "", fmt.Errorf("source capture has no boot disk")
	}
	return slot, nil
}

type completedRecoveryTest struct{ error }

func (s *server) agentTestFailover(ctx context.Context, auth credentials, p Profile, generation string, log func(string), arm func() error) error {
	slot, err := s.recoveryDiskSlot(ctx, auth, p, generation)
	if err != nil {
		return err
	}
	client, err := s.recoveryClient(p)
	if err != nil {
		return err
	}
	defer client.Close()
	if err := arm(); err != nil {
		return err
	}
	log(fmt.Sprintf("Testing destination VM %d on a disposable disk with networking disconnected", p.TargetVM))
	failure, err := client.TestRecovery(ctx, replica.RecoveryRequest{
		Relationship: p.ID, VM: p.TargetVM, Generation: generation, DiskSlot: slot,
	})
	if err != nil {
		return fmt.Errorf("receiver could not confirm test cleanup: %w", err)
	}
	if failure != "" {
		return &completedRecoveryTest{fmt.Errorf("test failover failed: %s", failure)}
	}
	log("Guest agent responded and the test disk was discarded")
	return nil
}

func (s *server) agentFailover(ctx context.Context, auth credentials, p Profile, generation string, log func(string), arm func() error) error {
	slot, err := s.recoveryDiskSlot(ctx, auth, p, generation)
	if err != nil {
		return err
	}
	// Check common source blockers before creating the staged disk.
	if err := s.source.noHA(ctx, auth, p.SourceVM); err != nil {
		return err
	}
	currentConfig, err := s.source.config(ctx, auth, p.SourceVM)
	if err != nil {
		return err
	}
	if err := checkAutostart(currentConfig, p.SourceVM); err != nil {
		return err
	}
	network, err := replica.RecoveryNetwork(currentConfig)
	if err != nil {
		return fmt.Errorf("read source networking: %w", err)
	}
	client, err := s.recoveryClient(p)
	if err != nil {
		return err
	}
	defer client.Close()
	log(fmt.Sprintf("Staging committed boot disk on target VM %d", p.TargetVM))
	if err := client.Recover(ctx, replica.RecoveryRequest{
		Relationship: p.ID, VM: p.TargetVM, Mode: "prepare", Generation: generation, DiskSlot: slot, Network: network,
	}); err != nil {
		return err
	}
	if err := s.stopSource(ctx, auth, p, log, arm); err != nil {
		var aborted *failoverAborted
		if !errors.As(err, &aborted) {
			return err
		}
		log(fmt.Sprintf("Removing the staged recovery disk from target VM %d", p.TargetVM))
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 45*time.Second)
		defer cancel()
		if cleanupErr := s.runAgentRecovery(cleanupCtx, p, "unstage", generation, slot, nil); cleanupErr != nil {
			// Keep the job blocked by omitting the resumable failover error from the error chain.
			return fmt.Errorf("%v; staged recovery disk cleanup failed: %w", err, cleanupErr)
		}
		log("Staged recovery disk removed")
		return err
	}
	currentConfig, err = s.source.config(ctx, auth, p.SourceVM)
	if err != nil {
		return err
	}
	if err := checkAutostart(currentConfig, p.SourceVM); err != nil {
		return err
	}
	network, err = replica.RecoveryNetwork(currentConfig)
	if err != nil {
		return fmt.Errorf("read source networking: %w", err)
	}
	state, err := s.source.state(ctx, auth, p.SourceVM)
	if err != nil {
		return err
	}
	if state != "stopped" {
		return fmt.Errorf("source VM restarted before target activation")
	}
	log(fmt.Sprintf("Applying %d source network interfaces to target VM %d before boot", len(network), p.TargetVM))
	return client.Recover(ctx, replica.RecoveryRequest{
		Relationship: p.ID, VM: p.TargetVM, Mode: "promote", Generation: generation, DiskSlot: slot, Network: network,
	})
}
