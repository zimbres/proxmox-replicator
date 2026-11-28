package replica

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

var ErrPurgeHeadChanged = errors.New("receiver head changed since purge was requested")
var errPurgeInProgress = errors.New("relationship purge in progress")

func (s *Store) purgeIntent(rel string) string {
	return filepath.Join(s.root, ".purge-intent-"+rel)
}

// Purge removes one authorized relationship and all of its receiver generations.
// A durable receipt makes a repeated request harmless even after ID reuse.
func (s *Store) Purge(rel, operation, expected string) error {
	if !relationshipName.MatchString(rel) || !validID(operation) || expected != "" && !validID(expected) {
		return fmt.Errorf("invalid purge identity or expected head")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	receipts := filepath.Join(s.root, ".purge-receipts")
	receipt := filepath.Join(receipts, operation)
	recorded, receiptErr := os.ReadFile(receipt)
	if receiptErr != nil && !errors.Is(receiptErr, os.ErrNotExist) {
		return receiptErr
	}
	if receiptErr == nil && string(recorded) != rel {
		return fmt.Errorf("purge operation ID belongs to a different relationship")
	}

	intent := s.purgeIntent(rel)
	active, err := os.ReadFile(intent)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	archive := intent + ".data"
	parent := filepath.Join(s.root, rel)
	if receiptErr == nil {
		if err := syncDir(receipts); err != nil {
			return err
		}
		if err == nil && string(active) == operation {
			if err := s.writeEnrollment(rel, 0); err != nil {
				return err
			}
			if err := os.Remove(intent); err != nil {
				return err
			}
		}
		return syncDir(s.root)
	}
	if err == nil {
		if string(active) != operation {
			return fmt.Errorf("another purge is already in progress")
		}
	} else {
		head, err := s.head(rel)
		if err != nil {
			return err
		}
		if head != expected {
			return ErrPurgeHeadChanged
		}
		if _, err := os.Lstat(archive); !errors.Is(err, os.ErrNotExist) {
			if err == nil {
				return fmt.Errorf("unexpected existing purge archive")
			}
			return err
		}
		if err := atomicWrite(intent, []byte(operation)); err != nil {
			return err
		}
	}
	if err := syncDir(s.root); err != nil {
		return err
	}
	if err := os.Rename(parent, archive); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := syncDir(s.root); err != nil {
		return err
	}
	s.lastID = ""
	s.lastGeneration = generation{}
	if err := s.purgeArchive(rel, archive); err != nil {
		return err
	}
	if err := os.MkdirAll(receipts, 0700); err != nil {
		return err
	}
	if err := syncDir(s.root); err != nil {
		return err
	}
	if err := atomicWrite(receipt, []byte(rel)); err != nil {
		return err
	}
	if err := s.writeEnrollment(rel, 0); err != nil {
		return err
	}
	if err := os.Remove(intent); err != nil {
		return err
	}
	return syncDir(s.root)
}

func (s *Store) purgeArchive(rel, archive string) error {
	entries, err := os.ReadDir(archive)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		id := entry.Name()
		directory := filepath.Join(archive, id)
		if !entry.IsDir() {
			if id != "HEAD" && !strings.HasPrefix(id, ".pending-") {
				return fmt.Errorf("unexpected entry in purge archive: %q", id)
			}
			if err := os.Remove(directory); err != nil {
				return err
			}
			continue
		}
		intent := directory
		if strings.HasPrefix(id, ".reap-") {
			intent = filepath.Join(intent, "generation")
		}
		if !validID(id) && !strings.HasPrefix(id, ".reap-") && !strings.HasPrefix(id, ".staging-") {
			return fmt.Errorf("unexpected directory in purge archive: %q", id)
		}
		data, err := os.ReadFile(filepath.Join(intent, "state.json"))
		if err == nil {
			var current generation
			if err := json.Unmarshal(data, &current); err != nil {
				return err
			}
			if current.Manifest.Relationship != rel || validID(id) && current.Manifest.ID() != id {
				return fmt.Errorf("purge archive ownership mismatch")
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := s.removeWorkDirectory(directory); err != nil {
			return err
		}
		if err := syncDir(archive); err != nil {
			return err
		}
	}
	return os.Remove(archive)
}
