package replica

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

type Store struct {
	enrollments    map[string]int
	root           string
	options        Options
	lvm            *lvmBackend
	lock           *os.File
	mu             sync.Mutex
	lastID         string
	lastGeneration generation
}

type Status struct {
	ID        string
	Next      int
	Committed bool
}

type generation struct {
	Manifest Manifest
	Next     int
}

func Open(root string) (*Store, error) {
	return OpenWithOptions(root, Options{})
}

func OpenWithOptions(root string, options Options) (*Store, error) {
	if options.Retain < 0 || options.StagingTTL < 0 {
		return nil, fmt.Errorf("retention and staging TTL must be nonnegative")
	}
	info, err := os.Stat(root)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("replica store must be an existing directory")
	}
	lock, err := lockStore(filepath.Join(root, ".lock"))
	if err != nil {
		return nil, err
	}
	if options.LVM != nil && options.RequireReflink {
		lock.Close()
		return nil, fmt.Errorf("LVM and reflink modes are mutually exclusive")
	}
	backend, err := openLVM(root, options.LVM)
	if err != nil {
		lock.Close()
		return nil, err
	}
	return &Store{root: root, lock: lock, options: options, lvm: backend}, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lock.Close()
}

func (s *Store) diskDir(rel, id string) string {
	return filepath.Join(s.root, rel, id)
}

func (s *Store) image(rel, id string) string {
	return filepath.Join(s.diskDir(rel, id), "disk.raw")
}

func (s *Store) Head(rel string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.head(rel)
}

func (s *Store) head(rel string) (string, error) {
	if !relationshipName.MatchString(rel) {
		return "", fmt.Errorf("invalid relationship")
	}
	if _, err := os.Lstat(s.purgeIntent(rel)); err == nil {
		return "", errPurgeInProgress
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	data, err := os.ReadFile(filepath.Join(s.root, rel, "HEAD"))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !validID(string(data)) {
		return "", fmt.Errorf("invalid catalog head")
	}
	return string(data), nil
}

func (s *Store) Begin(m Manifest, authorizedVM ...int) (Status, error) {
	if err := m.Validate(); err != nil {
		return Status{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkEnrollment(m.Relationship, authorizedVM); err != nil {
		return Status{}, err
	}
	head, err := s.head(m.Relationship)
	if err != nil {
		return Status{}, err
	}
	id := m.ID()
	if head == id {
		if s.lvm != nil {
			if err := s.lvm.activate(id, s.diskDir(m.Relationship, id), true); err != nil {
				return Status{}, err
			}
		}
		if err := syncDir(filepath.Join(s.root, m.Relationship)); err != nil {
			return Status{}, err
		}
		return Status{ID: id, Next: len(m.Chunks), Committed: true}, nil
	}
	if head != m.Base {
		return Status{}, fmt.Errorf("base %q differs from committed head %q", m.Base, head)
	}
	if err := s.maintain(m.Relationship, head, id, time.Now()); err != nil {
		return Status{}, err
	}
	g, err := s.generation(m.Relationship, id)
	if err == nil {
		if s.lvm != nil {
			if err := s.lvm.activate(id, s.diskDir(m.Relationship, id), false); err != nil {
				return Status{}, err
			}
		}
		if s.options.StagingTTL > 0 {
			checkpoint := filepath.Join(s.diskDir(m.Relationship, id), "checkpoint")
			if err := atomicWrite(checkpoint, []byte(strconv.Itoa(g.Next))); err != nil {
				return Status{}, err
			}
		}
		if err := syncDir(s.diskDir(m.Relationship, id)); err != nil {
			return Status{}, err
		}
		if err := syncDir(filepath.Join(s.root, m.Relationship)); err != nil {
			return Status{}, err
		}
		if err := syncDir(s.root); err != nil {
			return Status{}, err
		}
		return Status{ID: id, Next: g.Next}, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return Status{}, err
	}
	parent := filepath.Join(s.root, m.Relationship)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return Status{}, err
	}
	if err := syncDir(s.root); err != nil {
		return Status{}, err
	}
	temp, err := os.MkdirTemp(parent, ".staging-")
	if err != nil {
		return Status{}, err
	}
	if s.lvm == nil {
		defer os.RemoveAll(temp)
	}
	if err := writeJSON(filepath.Join(temp, "state.json"), generation{Manifest: m}); err != nil {
		return Status{}, err
	}
	if s.lvm != nil {
		// Persist the LV intent before creating any external storage object.
		if err := syncDir(parent); err != nil {
			return Status{}, err
		}
		if err := s.lvm.stage(filepath.Join(temp, "disk.raw"), m); err != nil {
			return Status{}, errors.Join(err, s.removeWorkDirectory(temp))
		}
		if err := syncDir(temp); err != nil {
			return Status{}, err
		}
	} else if err := s.stageImage(filepath.Join(temp, "disk.raw"), m); err != nil {
		return Status{}, err
	}
	if err := os.Rename(temp, s.diskDir(m.Relationship, id)); err != nil {
		return Status{}, err
	}
	if err := syncDir(parent); err != nil {
		return Status{}, err
	}
	return Status{ID: id}, nil
}

func (s *Store) stageImage(path string, m Manifest) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	if m.Base != "" {
		base, err := os.Open(s.image(m.Relationship, m.Base))
		if err != nil {
			return err
		}
		defer base.Close()
		info, err := base.Stat()
		if err != nil {
			return err
		}
		if info.Size() != m.Size {
			return fmt.Errorf("base size differs from manifest")
		}
		if s.options.RequireReflink {
			if err := cloneImage(file, base); err != nil {
				return fmt.Errorf("clone committed base: %w", err)
			}
		} else if _, err := io.CopyN(file, base, m.Size); err != nil {
			return err
		}
	}
	if err := file.Truncate(m.Size); err != nil {
		return err
	}
	return file.Sync()
}

func (s *Store) generation(rel, id string) (generation, error) {
	if !relationshipName.MatchString(rel) || !validID(id) {
		return generation{}, fmt.Errorf("invalid generation identity")
	}
	if s.lastID == id && s.lastGeneration.Manifest.Relationship == rel {
		return s.lastGeneration, nil
	}
	file, err := os.Open(filepath.Join(s.diskDir(rel, id), "state.json"))
	if err != nil {
		return generation{}, err
	}
	defer file.Close()
	var state generation
	if err := json.NewDecoder(file).Decode(&state); err != nil {
		return generation{}, err
	}
	if state.Manifest.Relationship != rel || state.Manifest.ID() != id ||
		state.Next < 0 || state.Next > len(state.Manifest.Chunks) {
		return generation{}, fmt.Errorf("corrupt generation state")
	}
	if err := state.Manifest.Validate(); err != nil {
		return generation{}, err
	}
	checkpoint, err := os.ReadFile(filepath.Join(s.diskDir(rel, id), "checkpoint"))
	if err == nil {
		state.Next, err = strconv.Atoi(string(checkpoint))
		if err != nil || state.Next < 0 || state.Next > len(state.Manifest.Chunks) {
			return generation{}, fmt.Errorf("invalid durable checkpoint")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return generation{}, err
	}
	s.lastID, s.lastGeneration = id, state
	return state, nil
}

func (s *Store) Put(rel, id string, index int, data []byte, authorizedVM ...int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkEnrollment(rel, authorizedVM); err != nil {
		return err
	}
	g, err := s.generation(rel, id)
	if err != nil {
		return err
	}
	head, err := s.head(rel)
	if err != nil {
		return err
	}
	if index < 0 || index >= len(g.Manifest.Chunks) || index > g.Next {
		return fmt.Errorf("unexpected chunk index %d", index)
	}
	chunk := g.Manifest.Chunks[index]
	if chunk.Zero {
		if len(data) != 0 {
			return fmt.Errorf("zero chunk contains payload")
		}
		data = make([]byte, chunk.Length)
	}
	if len(data) != chunk.Length || sha256.Sum256(data) != chunk.SHA256 {
		return fmt.Errorf("chunk checksum or size mismatch")
	}
	if index < g.Next {
		return syncDir(s.diskDir(rel, id))
	}
	if head != g.Manifest.Base {
		return fmt.Errorf("stale staging generation")
	}
	file, err := os.OpenFile(s.image(rel, id), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	if _, err := file.WriteAt(data, chunk.Offset); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	g.Next++
	if err := atomicWrite(filepath.Join(s.diskDir(rel, id), "checkpoint"), []byte(strconv.Itoa(g.Next))); err != nil {
		s.lastID = ""
		return err
	}
	s.lastGeneration = g
	return nil
}

func (s *Store) Commit(rel, id string, authorizedVM ...int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkEnrollment(rel, authorizedVM); err != nil {
		return err
	}
	head, err := s.head(rel)
	if err != nil {
		return err
	}
	if head == id && validID(id) {
		if s.lvm != nil {
			if err := s.lvm.activate(id, s.diskDir(rel, id), true); err != nil {
				return err
			}
		}
		return syncDir(filepath.Join(s.root, rel))
	}
	g, err := s.generation(rel, id)
	if err != nil {
		return err
	}
	if g.Manifest.Base != head || g.Next != len(g.Manifest.Chunks) {
		return fmt.Errorf("generation is stale or incomplete")
	}
	if s.lvm != nil {
		if err := s.lvm.activate(id, s.diskDir(rel, id), false); err != nil {
			return err
		}
	}
	disk, err := os.Open(s.image(rel, id))
	if err != nil {
		return err
	}
	defer disk.Close()
	digest := sha256.New()
	bytes, err := io.Copy(digest, disk)
	if err != nil {
		return err
	}
	var received [32]byte
	copy(received[:], digest.Sum(nil))
	if bytes != g.Manifest.Size || received != g.Manifest.SHA256 {
		return fmt.Errorf("generation verification failed")
	}
	if err := disk.Close(); err != nil {
		return err
	}
	if s.lvm != nil {
		if err := s.lvm.seal(id); err != nil {
			return err
		}
	}
	return atomicWrite(filepath.Join(s.root, rel, "HEAD"), []byte(id))
}

func writeJSON(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return atomicWrite(path, data)
}

func atomicWrite(path string, data []byte) error {
	dir := filepath.Dir(path)
	temp, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	defer temp.Close()
	if _, err := temp.Write(data); err != nil {
		return err
	}
	if err := temp.Sync(); err != nil {
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	if err := os.Rename(temp.Name(), path); err != nil {
		return err
	}
	return syncDir(dir)
}
