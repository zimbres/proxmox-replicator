package webui

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

func recoveryOwner(p Profile) string {
	return fmt.Sprintf("replication-owner: %s (source VM %d)", p.ID, p.SourceVM)
}

func destinationOptions(p Profile, config map[string]json.RawMessage) url.Values {
	result := url.Values{
		"vmid":        {strconv.Itoa(p.TargetVM)},
		"name":        {"repl-" + strconv.Itoa(p.TargetVM)},
		"description": {recoveryOwner(p)},
		"onboot":      {"0"},
		"start":       {"0"},
	}
	for _, key := range []string{"memory", "cores", "sockets", "cpu", "machine", "bios", "scsihw", "ostype", "numa", "agent"} {
		raw := config[key]
		if raw == nil {
			continue
		}
		if value := textValue(raw); value != "" {
			result.Set(key, value)
			continue
		}
		if _, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
			result.Set(key, string(raw))
		} else if string(raw) == "true" {
			result.Set(key, "1")
		} else if string(raw) == "false" {
			result.Set(key, "0")
		}
	}
	return result
}

// provision creates a stopped VM shell; native allocation rejects collisions.
func (s *server) provision(ctx context.Context, auth credentials, p Profile) error {
	config, err := s.source.config(ctx, auth, p.SourceVM)
	if err != nil {
		return err
	}
	if _, err = s.sourceDisk(ctx, config, p.SourceVM); err != nil {
		return err
	}
	if p.AgentRecovery {
		if p.ReceiverEnrollment {
			if err := s.enrollReceiver(ctx, p); err != nil {
				return fmt.Errorf("enroll receiver relationship: %w", err)
			}
		}
		options := map[string]string{}
		for key, values := range destinationOptions(p, config) {
			switch key {
			case "name", "vmid", "description", "onboot", "start":
				continue
			}
			options[key] = values[0]
		}
		if value := string(config["kvm"]); value == "0" || value == "false" {
			options["kvm"] = "0"
		}
		if textValue(config["serial0"]) == "socket" {
			options["serial0"] = "socket"
		}
		return s.runAgentRecovery(ctx, p, "provision", "", "", options)
	}
	current, lookupErr := s.target.config(ctx, credentials{}, p.TargetVM)
	if lookupErr == nil {
		return s.verifyProvision(ctx, p, current)
	}
	path := "/nodes/" + s.target.endpoint.Node + "/qemu"
	if err := s.target.task(ctx, credentials{}, path, destinationOptions(p, config)); err != nil {
		// A request that timed out may have created the VM. A retry verifies its ownership.
		return fmt.Errorf("create destination VM %d (target token needs VM.Allocate on /vms/%d): %w", p.TargetVM, p.TargetVM, err)
	}
	current, err = s.target.config(ctx, credentials{}, p.TargetVM)
	if err != nil {
		return err
	}
	return s.verifyProvision(ctx, p, current)
}

func (s *server) verifyProvision(ctx context.Context, p Profile, config map[string]json.RawMessage) error {
	owned := false
	for _, line := range strings.Split(textValue(config["description"]), "\n") {
		if strings.TrimSpace(line) == recoveryOwner(p) {
			owned = true
			break
		}
	}
	if !owned {
		return fmt.Errorf("destination VM %d already exists and is not owned by this replication", p.TargetVM)
	}
	if err := checkAutostart(config, p.TargetVM); err != nil {
		return err
	}
	for key := range config {
		if nic.MatchString(key) || forbiddenDrillDevice(key) {
			return fmt.Errorf("destination VM %d has unexpected network or host hardware", p.TargetVM)
		}
	}
	state, err := s.target.state(ctx, credentials{}, p.TargetVM)
	if err != nil {
		return err
	}
	if state != "stopped" {
		return fmt.Errorf("destination VM %d must remain stopped during provisioning", p.TargetVM)
	}
	return nil
}
