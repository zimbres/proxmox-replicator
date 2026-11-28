package replica

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type Options struct {
	LVM *LVMOptions
	// Retain includes the committed head. Zero disables committed pruning.
	Retain int
	// StagingTTL expires inactive work and limits admission to one staging generation.
	StagingTTL time.Duration
	// RequireReflink requires a copy-on-write clone when staging an increment.
	RequireReflink bool
}

// MaintainAll serves a dedicated source that may register multiple relationships.
func (s *Store) MaintainAll() error {
	entries, err := os.ReadDir(s.root)
	if err != nil {
		return err
	}
	var result error
	for _, entry := range entries {
		if entry.IsDir() && relationshipName.MatchString(entry.Name()) {
			if err := s.Maintain(entry.Name()); err != nil {
				result = errors.Join(result, fmt.Errorf("%s: %w", entry.Name(), err))
			}
		}
	}
	return result
}

func (s *Store) Maintain(rel string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	head, err := s.head(rel)
	if errors.Is(err, errPurgeInProgress) {
		return nil
	}
	if err != nil {
		return err
	}
	return s.maintain(rel, head, "", time.Now())
}

// maintain runs under the store lock. A staged image owns its full contents.
func (s *Store) maintain(rel, head, wanted string, now time.Time) error {
	if s.options.Retain == 0 && s.options.StagingTTL == 0 && s.lvm == nil {
		return nil
	}
	parent := filepath.Join(s.root, rel)
	entries, err := os.ReadDir(parent)
	if errors.Is(err, os.ErrNotExist) && head == "" {
		return nil
	}
	if err != nil {
		return err
	}
	// Confirm the HEAD rename is durable before deleting anything it replaced.
	if err := syncDir(parent); err != nil {
		return err
	}
	if s.lvm != nil && head != "" {
		if err := s.lvm.activate(head, s.diskDir(rel, head), true); err != nil {
			return err
		}
	}
	ancestors := make(map[string]bool)
	history := make([]string, 0)
	for id := head; id != ""; {
		if ancestors[id] {
			return fmt.Errorf("cycle in recovery history")
		}
		state, err := s.generation(rel, id)
		if errors.Is(err, os.ErrNotExist) && id != head {
			break // Older history may already have been pruned.
		}
		if err != nil {
			return fmt.Errorf("read recovery history: %w", err)
		}
		ancestors[id] = true
		history = append(history, id)
		id = state.Manifest.Base
	}

	var active string
	swept := false
	for _, entry := range entries {
		id := entry.Name()
		if entry.IsDir() && (strings.HasPrefix(id, ".reap-") || strings.HasPrefix(id, ".staging-")) {
			if err := s.removeWorkDirectory(filepath.Join(parent, id)); err != nil {
				return err
			}
			swept = true
			continue
		}
		if s.options.StagingTTL == 0 || !entry.IsDir() || !validID(id) || ancestors[id] {
			continue
		}
		state, err := s.generation(rel, id)
		if err != nil {
			return fmt.Errorf("inspect staging %s: %w", id, err)
		}
		directory := s.diskDir(rel, id)
		progress, err := os.Stat(filepath.Join(directory, "checkpoint"))
		if errors.Is(err, os.ErrNotExist) {
			progress, err = os.Stat(filepath.Join(directory, "state.json"))
		}
		if err != nil {
			return err
		}
		if now.Sub(progress.ModTime()) < s.options.StagingTTL {
			if id != wanted && state.Manifest.Base == head {
				active = id
			}
			continue
		}
		if err := s.removeGeneration(rel, id); err != nil {
			return err
		}
	}
	if s.options.Retain > 0 {
		// Delete oldest first so interruption leaves the surviving chain contiguous.
		for i := len(history) - 1; i >= s.options.Retain; i-- {
			if err := s.removeGeneration(rel, history[i]); err != nil {
				return err
			}
		}
	}
	if swept {
		if err := syncDir(parent); err != nil {
			return err
		}
	}
	if wanted != "" && active != "" {
		if _, err := os.Stat(s.diskDir(rel, wanted)); errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("staging generation %s is active; resume it or wait for expiration", active)
		} else if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) removeGeneration(rel, id string) error {
	if s.lastID == id {
		s.lastID = ""
		s.lastGeneration = generation{}
	}
	directory := s.diskDir(rel, id)
	// First move the entry out of the catalog namespace. A crash while
	// removing its contents cannot leave a malformed generation directory.
	garbage, err := os.MkdirTemp(filepath.Dir(directory), ".reap-")
	if err != nil {
		return err
	}
	if err := os.Rename(directory, filepath.Join(garbage, "generation")); err != nil {
		return err
	}
	if err := syncDir(garbage); err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(directory)); err != nil {
		return err
	}
	if err := s.removeWorkDirectory(garbage); err != nil {
		return err
	}
	return syncDir(filepath.Dir(directory))
}

func (s *Store) removeWorkDirectory(directory string) error {
	if s.lvm != nil {
		intent := directory
		if strings.HasPrefix(filepath.Base(directory), ".reap-") {
			intent = filepath.Join(intent, "generation")
		}
		data, err := os.ReadFile(filepath.Join(intent, "state.json"))
		if err == nil {
			var state generation
			if err := json.Unmarshal(data, &state); err != nil {
				return err
			}
			if err := state.Manifest.Validate(); err != nil {
				return err
			}
			if err := s.lvm.remove(state.Manifest.ID(), intent); err != nil {
				return err
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return os.RemoveAll(directory)
}
