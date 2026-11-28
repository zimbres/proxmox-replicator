package webui

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"proxmox-replicator/internal/replica"
	"proxmox-replicator/internal/transport"
)

type capture struct {
	Name       string
	Path       string
	Generation string
}

type captureState struct {
	Base    capture
	Pending capture
	Retire  capture
}

var managedName = regexp.MustCompile(`^repl[0-9a-f]{16}$`)

func (s *server) createManaged(ctx context.Context, form url.Values, auth credentials) error {
	source, err := strconv.Atoi(form.Get("source_vm"))
	if err != nil {
		return fmt.Errorf("invalid source VM")
	}
	target, err := strconv.Atoi(form.Get("target_vm"))
	if err != nil {
		return fmt.Errorf("invalid recovery VM")
	}
	p := Profile{ID: fmt.Sprintf("vm%d", source), SourceVM: source, TargetVM: target, Managed: true, Provision: true, AgentRecovery: s.agentRecovery, ReceiverEnrollment: s.receiverEnrollment,
		Address: s.receiver.Address, CA: s.receiver.CA, Certificate: s.receiver.Certificate, Key: s.receiver.Key, PeerName: s.receiver.PeerName}
	if err := validateProfile(p); err != nil {
		return err
	}
	cfg, err := s.source.config(ctx, auth, source)
	if err != nil {
		return err
	}
	if _, err = s.sourceDisk(ctx, cfg, source); err != nil {
		return err
	}
	if !p.ReceiverEnrollment {
		head, err := s.head(ctx, p)
		if err != nil {
			return fmt.Errorf("receiver must authorize %s: %w", p.ID, err)
		}
		if head != "" {
			return fmt.Errorf("%s already has a receiver baseline; use the existing replication", p.ID)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.profiles[p.ID]; exists {
		return fmt.Errorf("%s is already configured", p.ID)
	}
	s.profiles[p.ID] = p
	if err := validateMappings(s.profiles); err != nil {
		delete(s.profiles, p.ID)
		return err
	}
	j := &job{ID: p.ID, Status: "Creating destination", Running: "provision", Profile: &p}
	appendLog(j, "Automatic snapshot management configured")
	s.jobs[p.ID] = j
	if err := s.save(); err != nil {
		delete(s.jobs, p.ID)
		delete(s.profiles, p.ID)
		return err
	}
	s.workers.Add(1)
	go s.execute(p, "provision", auth)
	return nil
}

func (s *server) automate(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, p := s.jobs[id], s.profiles[id]
	if j == nil || j.Deleted || j.Purge != nil || j.Running != "" || j.Blocked {
		return fmt.Errorf("replication cannot be changed in its current state")
	}
	if p.Managed {
		return nil
	}
	changed := *j
	if j.Generation != "" {
		changed.Captures.Base = capture{Path: p.SourceImage, Generation: j.Generation}
	}
	old := p
	p.Managed = true
	p.SourceImage, p.BaseImage, p.BaseID, p.ThinDelta = "", "", "", ""
	changed.Profile = &p
	changed.Logs = append([]entry(nil), j.Logs...)
	appendLog(&changed, "Automatic snapshot management enabled")
	s.profiles[id], s.jobs[id] = p, &changed
	if err := s.save(); err != nil {
		s.profiles[id], s.jobs[id] = old, j
		return err
	}
	return nil
}

func (s *server) journalCaptures(id string, state captureState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[id].Captures = state
	return s.save()
}

func (s *server) managedSync(ctx context.Context, auth credentials, p Profile, log func(string)) (string, error) {
	s.mu.Lock()
	state := s.jobs[p.ID].Captures
	s.mu.Unlock()
	tls, err := transport.TLS(p.Certificate, p.Key, p.CA, p.PeerName, false)
	if err != nil {
		return "", err
	}
	client, err := transport.Dial(p.Address, tls)
	if err != nil {
		return "", err
	}
	defer client.Close()
	lookup, cancel := context.WithTimeout(ctx, 10*time.Second)
	head, err := client.Head(lookup, p.ID)
	cancel()
	if err != nil {
		return "", err
	}
	if state.Pending.Generation != "" && head == state.Pending.Generation {
		log("Receiver already committed the interrupted transfer")
		return s.finishCapture(ctx, auth, p, state, head, log)
	}
	if head != state.Base.Generation {
		return "", fmt.Errorf("receiver head differs from the tracked source baseline; reconcile the existing generation")
	}
	if state.Retire.Name != "" {
		if err := s.removeCapture(ctx, auth, p, state.Retire); err != nil {
			return "", fmt.Errorf("retire previous snapshot: %w", err)
		}
		state.Retire = capture{}
		if err := s.journalCaptures(p.ID, state); err != nil {
			return "", err
		}
	}
	cfg, err := s.source.config(ctx, auth, p.SourceVM)
	if err != nil {
		return "", err
	}
	origin, err := s.sourceDisk(ctx, cfg, p.SourceVM)
	if err != nil {
		return "", err
	}
	if state.Pending.Name == "" {
		token, err := randomToken()
		if err != nil {
			return "", err
		}
		state.Pending = capture{Name: "repl" + token[:16]}
		if err := s.journalCaptures(p.ID, state); err != nil {
			return "", err
		}
	}
	if err := s.ensureCapture(ctx, auth, p, state.Pending.Name, origin, log); err != nil {
		return "", err
	}
	state.Pending.Path = filepath.Join(filepath.Dir(origin), "snap_"+filepath.Base(origin)+"_"+state.Pending.Name)
	if _, err := hostCommand(ctx, "lvchange", "-ay", "-K", state.Pending.Path); err != nil {
		return "", err
	}
	fresh, size, err := s.openManaged(ctx, p, state.Pending.Path)
	if err != nil {
		return "", err
	}
	defer fresh.Close()
	var base io.ReaderAt
	var old *os.File
	if state.Base.Path != "" {
		if state.Base.Name != "" {
			if _, err := hostCommand(ctx, "lvchange", "-ay", "-K", state.Base.Path); err != nil {
				return "", err
			}
		}
		var oldSize int64
		old, oldSize, err = s.openManaged(ctx, p, state.Base.Path)
		if err != nil {
			return "", err
		}
		defer old.Close()
		if oldSize != size {
			return "", fmt.Errorf("disk geometry changed; a new seed is required")
		}
		base = cancelReader{ctx, old}
	}
	log("Planning changed blocks")
	source := cancelReader{ctx, fresh}
	manifest, err := replica.Plan(p.ID, head, base, source, size)
	if err != nil {
		return "", err
	}
	id := manifest.ID()
	if state.Pending.Generation != "" && state.Pending.Generation != id {
		return "", fmt.Errorf("the interrupted capture no longer matches its journal")
	}
	state.Pending.Generation = id
	if err := s.journalCaptures(p.ID, state); err != nil {
		return "", err
	}
	log(fmt.Sprintf("Sending %d changed chunks to the receiver", len(manifest.Chunks)))
	committed, err := client.Sync(ctx, manifest, source)
	if err != nil {
		return "", err
	}
	if old != nil {
		_ = old.Close()
	}
	return s.finishCapture(ctx, auth, p, state, committed, log)
}

func (s *server) finishCapture(ctx context.Context, auth credentials, p Profile, state captureState, id string, log func(string)) (string, error) {
	state.Retire = state.Base
	state.Base, state.Pending = state.Pending, capture{}
	if err := s.journalCaptures(p.ID, state); err != nil {
		return "", err
	}
	if state.Retire.Name != "" {
		if err := s.removeCapture(ctx, auth, p, state.Retire); err != nil {
			log("Committed; previous source snapshot will be retired on the next run: " + err.Error())
		} else {
			state.Retire = capture{}
			if err := s.journalCaptures(p.ID, state); err != nil {
				return "", err
			}
		}
	}
	return id, nil
}

func (s *server) sourceDisk(ctx context.Context, cfg map[string]json.RawMessage, vm int) (string, error) {
	var volume string
	for key, raw := range cfg {
		if key == "efidisk0" || key == "tpmstate0" {
			return "", fmt.Errorf("automatic capture currently supports one disk without EFI or TPM volumes")
		}
		if !diskSlot.MatchString(key) {
			continue
		}
		properties := strings.Split(textValue(raw), ",")
		cdrom := false
		for _, prop := range properties[1:] {
			if prop == "media=cdrom" {
				cdrom = true
			}
		}
		if cdrom {
			continue
		}
		if volume != "" {
			return "", fmt.Errorf("automatic capture currently supports exactly one disk")
		}
		volume = properties[0]
	}
	storage, disk, ok := strings.Cut(volume, ":")
	if !ok || !name.MatchString(storage) || !strings.HasPrefix(disk, fmt.Sprintf("vm-%d-disk-", vm)) {
		return "", fmt.Errorf("source VM must have one owned LVM-Thin disk")
	}
	if _, err := strconv.ParseUint(strings.TrimPrefix(disk, fmt.Sprintf("vm-%d-disk-", vm)), 10, 32); err != nil {
		return "", fmt.Errorf("source disk volume name is not supported")
	}
	path, err := hostCommand(ctx, "pvesm", "path", volume)
	if err != nil {
		return "", err
	}
	if !thinPath.MatchString(path) || filepath.Base(path) != disk {
		return "", fmt.Errorf("source disk does not resolve to an LVM device")
	}
	attr, err := hostCommand(ctx, "lvs", "--readonly", "--noheadings", "-o", "lv_attr", path)
	if err != nil {
		return "", err
	}
	if len(attr) < 2 || attr[0] != 'V' || attr[1] != 'w' {
		return "", fmt.Errorf("source disk is not a writable thin LV")
	}
	return path, nil
}

func captureDescription(p Profile, name string) string {
	return "Proxmox replicator " + p.ID + " " + name
}

func (s *server) snapshots(ctx context.Context, auth credentials, p Profile) (map[string]bool, error) {
	var list []struct{ Name string }
	if err := s.source.call(ctx, auth, http.MethodGet, s.source.vm(p.SourceVM)+"/snapshot", nil, &list); err != nil {
		return nil, err
	}
	if list == nil {
		return nil, fmt.Errorf("Proxmox did not return a snapshot inventory")
	}
	names := map[string]bool{}
	for _, snapshot := range list {
		names[snapshot.Name] = true
	}
	return names, nil
}

func (s *server) captureConfig(ctx context.Context, auth credentials, p Profile, name string) (map[string]json.RawMessage, error) {
	if !managedName.MatchString(name) {
		return nil, fmt.Errorf("invalid managed snapshot name")
	}
	var cfg map[string]json.RawMessage
	if err := s.source.call(ctx, auth, http.MethodGet, s.source.vm(p.SourceVM)+"/snapshot/"+name+"/config", nil, &cfg); err != nil {
		return nil, err
	}
	if textValue(cfg["description"]) != captureDescription(p, name) || textValue(cfg["snapstate"]) != "" {
		return nil, fmt.Errorf("snapshot %s is unowned or incomplete", name)
	}
	return cfg, nil
}

func (s *server) ensureCapture(ctx context.Context, auth credentials, p Profile, name, origin string, log func(string)) error {
	names, err := s.snapshots(ctx, auth, p)
	if err != nil {
		return err
	}
	if !names[name] {
		log("Taking a disk-only Proxmox snapshot")
		if err := s.source.task(ctx, auth, s.source.vm(p.SourceVM)+"/snapshot",
			url.Values{"snapname": {name}, "vmstate": {"0"}, "description": {captureDescription(p, name)}}); err != nil {
			return err
		}
	}
	configuration, err := s.captureConfig(ctx, auth, p, name)
	if err != nil {
		return err
	}
	captured, err := s.sourceDisk(ctx, configuration, p.SourceVM)
	if err != nil {
		return err
	}
	if captured != origin {
		return fmt.Errorf("the source disk changed during snapshot creation")
	}
	return nil
}

func (s *server) removeCapture(ctx context.Context, auth credentials, p Profile, c capture) error {
	names, err := s.snapshots(ctx, auth, p)
	if err != nil {
		return err
	}
	if !names[c.Name] {
		return nil
	}
	if _, err := s.captureConfig(ctx, auth, p, c.Name); err != nil {
		return err
	}
	return s.source.taskWithMethod(ctx, auth, http.MethodDelete, s.source.vm(p.SourceVM)+"/snapshot/"+c.Name, nil)
}

func (s *server) openManaged(ctx context.Context, p Profile, path string) (*os.File, int64, error) {
	if err := s.approvedImage(path, p.SourceVM); err != nil {
		return nil, 0, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	size, err := file.Seek(0, io.SeekEnd)
	if err != nil || size <= 0 {
		file.Close()
		return nil, 0, fmt.Errorf("cannot determine snapshot size")
	}
	return file, size, nil
}

type cancelReader struct {
	context.Context
	io.ReaderAt
}

func (r cancelReader) ReadAt(p []byte, off int64) (int, error) {
	if err := r.Err(); err != nil {
		return 0, err
	}
	return r.ReaderAt.ReadAt(p, off)
}

func hostCommand(ctx context.Context, name string, args ...string) (string, error) {
	data, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(string(data)))
	}
	return strings.TrimSpace(string(data)), nil
}

func (s *server) enrollReceiver(ctx context.Context, p Profile) error {
	tls, err := transport.TLS(s.recoveryCertificate, s.recoveryKey, p.CA, p.PeerName, false)
	if err != nil {
		return err
	}
	client, err := transport.Dial(p.Address, tls)
	if err != nil {
		return err
	}
	defer client.Close()
	return client.Enroll(ctx, p.ID, p.TargetVM)
}
