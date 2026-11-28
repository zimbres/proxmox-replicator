package replica

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
)

func (s *Store) loadEnrollments() error {
	if s.enrollments != nil {
		return nil
	}
	path := filepath.Join(s.root, ".enrollments.json")
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		s.enrollments = map[string]int{}
		return nil
	}
	if err != nil {
		return err
	}
	var mappings map[string]int
	if err := json.Unmarshal(data, &mappings); err != nil {
		return err
	}
	if mappings == nil {
		return fmt.Errorf("invalid receiver enrollments")
	}
	used := map[int]bool{}
	for rel, vm := range mappings {
		if !relationshipName.MatchString(rel) || vm < 100 || vm > 999999999 || used[vm] {
			return fmt.Errorf("invalid or overlapping recorded receiver enrollments")
		}
		used[vm] = true
	}
	s.enrollments = mappings
	return nil
}

func (s *Store) EnrolledVM(rel string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.loadEnrollments(); err != nil {
		return 0, err
	}
	return s.enrollments[rel], nil
}

// Enroll reserves a previously unused VM ID for exactly one named relationship.
func (s *Store) Enroll(rel string, vm int, storage string, legacy map[string]int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !relationshipName.MatchString(rel) || vm < 100 || vm > 999999999 || !nameForStorage(storage) || s.lvm == nil {
		return fmt.Errorf("enrollment requires a named relationship, valid VM ID, and LVM-Thin storage")
	}
	if err := s.loadEnrollments(); err != nil {
		return err
	}
	if other := s.enrollments[rel]; other != 0 {
		if other == vm {
			return syncDir(s.root)
		}
		return fmt.Errorf("relationship %s is already enrolled for destination VM %d", rel, other)
	}
	if other := legacy[rel]; other != 0 {
		if other == vm {
			return nil
		}
		return fmt.Errorf("relationship is already assigned to a different recovery VM")
	}
	for id, mapped := range legacy {
		if mapped == vm {
			return fmt.Errorf("destination VM %d is reserved for %s", vm, id)
		}
	}
	for id, mapped := range s.enrollments {
		if mapped == vm {
			return fmt.Errorf("destination VM %d is already enrolled as %s", vm, id)
		}
	}
	head, err := s.head(rel)
	if err != nil {
		return err
	}
	if head != "" {
		return fmt.Errorf("receiver already has a recovery point for %s", rel)
	}
	if err := s.checkRecoveryStorage(storage); err != nil {
		return err
	}
	host := recoveryHost{}
	var guests []struct{ VMID int }
	if err := host.query("/cluster/resources", &guests, "--type", "vm"); err != nil {
		return err
	}
	if guests == nil {
		return fmt.Errorf("could not verify the destination VM inventory")
	}
	for _, guest := range guests {
		if guest.VMID == vm {
			return fmt.Errorf("destination VM ID %d already exists", vm)
		}
	}
	node, err := os.Hostname()
	if err != nil || !nameForStorage(node) {
		return fmt.Errorf("cannot identify destination Proxmox node")
	}
	var volumes []json.RawMessage
	if err := host.query("/nodes/"+node+"/storage/"+storage+"/content", &volumes, "--vmid", strconv.Itoa(vm)); err != nil {
		return err
	}
	if volumes == nil || len(volumes) > 0 {
		return fmt.Errorf("destination VM ID %d has existing or unverified storage", vm)
	}
	return s.writeEnrollment(rel, vm)
}

func (s *Store) writeEnrollment(rel string, vm int) error {
	if err := s.loadEnrollments(); err != nil {
		return err
	}
	if vm == 0 && s.enrollments[rel] == 0 {
		return nil
	}
	next := make(map[string]int, len(s.enrollments)+1)
	for id, mapped := range s.enrollments {
		next[id] = mapped
	}
	if vm == 0 {
		delete(next, rel)
	} else {
		next[rel] = vm
	}
	if err := writeJSON(filepath.Join(s.root, ".enrollments.json"), next); err != nil {
		s.enrollments = nil
		return err
	}
	s.enrollments = next
	return nil
}

func (s *Store) HasPurgeReceipt(rel, operation string) bool {
	if !relationshipName.MatchString(rel) || !validID(operation) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := os.ReadFile(filepath.Join(s.root, ".purge-receipts", operation))
	return err == nil && string(data) == rel
}

// checkEnrollment runs under the storage lock, after transport authorization.
func (s *Store) checkEnrollment(rel string, vm []int) error {
	if len(vm) == 0 || vm[0] == 0 {
		return nil
	}
	if err := s.loadEnrollments(); err != nil {
		return err
	}
	if s.enrollments[rel] != vm[0] {
		return fmt.Errorf("receiver enrollment changed")
	}
	return nil
}
