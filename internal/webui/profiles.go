package webui

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type Receiver struct {
	Address     string
	CA          string
	Certificate string
	Key         string
	PeerName    string
}

var thinPath = regexp.MustCompile(`^/dev/[A-Za-z0-9][A-Za-z0-9+_.-]*/[A-Za-z0-9][A-Za-z0-9+_.-]*$`)

func (s *server) approvedFile(path string) error {
	if s.snapshotDir == "" || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return fmt.Errorf("file inputs require an absolute path inside the configured snapshot directory")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	if resolved != path {
		return fmt.Errorf("file input must use its canonical path without symlinks")
	}
	relative, err := filepath.Rel(s.snapshotDir, resolved)
	if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return fmt.Errorf("file input is outside the configured snapshot directory")
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("snapshot input must be a regular file")
	}
	return nil
}

func (s *server) approvedImage(path string, vm int) error {
	if !thinPath.MatchString(path) {
		return s.approvedFile(path)
	}
	parts := strings.Split(path, "/")
	if parts[2] == "." || parts[2] == ".." || parts[3] == "." || parts[3] == ".." {
		return fmt.Errorf("invalid thin snapshot device path")
	}
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeDevice == 0 || info.Mode()&os.ModeCharDevice != 0 {
		return fmt.Errorf("snapshot path is not a block device")
	}
	ctx, cancel := context.WithTimeout(s.ctx, 6*time.Second)
	defer cancel()
	data, err := exec.CommandContext(ctx, "lvs", "--readonly", "--noheadings", "--separator", "|", "-o", "lv_attr,origin", path).Output()
	if err != nil {
		return fmt.Errorf("cannot verify snapshot identity with LVM")
	}
	fields := strings.Split(strings.TrimSpace(string(data)), "|")
	if len(fields) != 2 {
		return fmt.Errorf("unexpected LVM snapshot record")
	}
	attr, origin := strings.TrimSpace(fields[0]), strings.TrimSpace(fields[1])
	if len(attr) < 2 || attr[0] != 'V' || attr[1] != 'r' || origin == "" {
		return fmt.Errorf("source and base devices must be read-only thin snapshots")
	}
	prefix := fmt.Sprintf("vm-%d-disk-", vm)
	diskNumber, matched := strings.CutPrefix(origin, prefix)
	if _, err := strconv.ParseUint(diskNumber, 10, 32); !matched || err != nil {
		return fmt.Errorf("snapshot origin does not belong to source VM %d", vm)
	}
	return nil
}

func (s *server) validateInputs(p Profile) error {
	if err := s.approvedImage(p.SourceImage, p.SourceVM); err != nil {
		return fmt.Errorf("source snapshot: %w", err)
	}
	if p.BaseImage != "" {
		if err := s.approvedImage(p.BaseImage, p.SourceVM); err != nil {
			return fmt.Errorf("base snapshot: %w", err)
		}
	}
	if p.ThinDelta != "" {
		return s.approvedFile(p.ThinDelta)
	}
	return nil
}

func validateProfile(p Profile) error {
	if !name.MatchString(p.ID) || p.SourceVM < 100 || p.SourceVM > 999999999 ||
		p.TargetVM < 100 || p.TargetVM > 999999999 || p.TestVM != 0 && (p.TestVM < 100 || p.TestVM > 999999999 || p.TestVM == p.TargetVM) ||
		p.Address == "" || (!p.Managed && p.SourceImage == "") || p.BaseID != "" && !generationID.MatchString(p.BaseID) {
		return fmt.Errorf("invalid replication ID, VM mapping, or baseline")
	}
	if p.Managed {
		return nil
	}
	if p.ThinDelta != "" {
		if p.BaseID == "" || p.BaseImage != "" || p.OldThinID == p.NewThinID {
			return fmt.Errorf("thin delta needs a committed base ID and two distinct thin device IDs")
		}
	} else if (p.BaseImage == "") != (p.BaseID == "") {
		return fmt.Errorf("provide both the base snapshot and its committed generation, or leave both blank for a seed")
	}
	return nil
}

func (s *server) updateProfile(form url.Values, edit bool) error {
	id := strings.TrimSpace(form.Get("id"))
	source, err := strconv.Atoi(form.Get("source_vm"))
	if err != nil {
		return fmt.Errorf("invalid source VM ID")
	}
	target, err := strconv.Atoi(form.Get("target_vm"))
	if err != nil {
		return fmt.Errorf("invalid recovery VM ID")
	}
	var test int
	if value := form.Get("test_vm"); value != "" {
		test, err = strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("invalid test VM ID")
		}
	}
	p := Profile{ID: id, SourceVM: source, TargetVM: target, TestVM: test,
		SourceImage: strings.TrimSpace(form.Get("source_image")), BaseImage: strings.TrimSpace(form.Get("base_image")),
		BaseID: strings.TrimSpace(form.Get("base_id")), ThinDelta: strings.TrimSpace(form.Get("thin_delta"))}
	if p.ThinDelta != "" {
		p.OldThinID, err = strconv.ParseUint(form.Get("old_thin_id"), 10, 24)
		if err != nil {
			return fmt.Errorf("invalid old thin ID")
		}
		p.NewThinID, err = strconv.ParseUint(form.Get("new_thin_id"), 10, 24)
		if err != nil {
			return fmt.Errorf("invalid new thin ID")
		}
	}
	s.mu.Lock()
	old, existed := s.profiles[id]
	s.mu.Unlock()
	receiver := s.receiver
	if existed {
		receiver = Receiver{old.Address, old.CA, old.Certificate, old.Key, old.PeerName}
	}
	p.Address, p.CA, p.Certificate, p.Key, p.PeerName = receiver.Address, receiver.CA, receiver.Certificate, receiver.Key, receiver.PeerName
	if err := validateProfile(p); err != nil {
		return err
	}
	if err := s.validateInputs(p); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[id]
	if edit {
		if j == nil || j.Deleted || j.Purge != nil || j.Running != "" || j.Blocked {
			return fmt.Errorf("replication cannot be edited while running or after cutover")
		}
		old = s.profiles[id]
		if old.Managed {
			return fmt.Errorf("this replication manages snapshots automatically")
		}
		if old.TestVM != 0 && old.TestVM != p.TestVM {
			return fmt.Errorf("an enrolled test VM cannot be reassigned")
		}
		if old.SourceVM != p.SourceVM || old.TargetVM != p.TargetVM {
			return fmt.Errorf("create a new replication to change the source or recovery VM")
		}
	} else if j != nil || existed {
		return fmt.Errorf("replication ID is already configured")
	}
	for other, profile := range s.profiles {
		if other == id {
			continue
		}
		if profile.SourceVM == p.SourceVM || profile.TargetVM == p.TargetVM || profile.TestVM == p.TargetVM ||
			p.TestVM != 0 && (profile.TargetVM == p.TestVM || profile.TestVM == p.TestVM) {
			return fmt.Errorf("VM mapping overlaps replication %s", other)
		}
	}
	if j == nil {
		j = &job{ID: id, Status: "Configured"}
	}
	updated := *j
	updated.Logs = append([]entry(nil), j.Logs...)
	updated.Profile = &p
	appendLog(&updated, "Replication settings saved")
	s.jobs[id], s.profiles[id] = &updated, p
	if err := s.save(); err != nil {
		if edit {
			s.jobs[id], s.profiles[id] = j, old
		} else {
			delete(s.jobs, id)
			delete(s.profiles, id)
		}
		return fmt.Errorf("could not save replication settings")
	}
	return nil
}

func validateMappings(profiles map[string]Profile) error {
	source, target := map[int]string{}, map[int]string{}
	for id, p := range profiles {
		if err := validateProfile(p); err != nil {
			return fmt.Errorf("profile %s: %w", id, err)
		}
		if other := source[p.SourceVM]; other != "" {
			return fmt.Errorf("source VM is shared by %s and %s", id, other)
		}
		source[p.SourceVM] = id
		for _, vm := range []int{p.TargetVM, p.TestVM} {
			if vm == 0 {
				continue
			}
			if other := target[vm]; other != "" {
				return fmt.Errorf("target VM is shared by %s and %s", id, other)
			}
			target[vm] = id
		}
	}
	return nil
}
