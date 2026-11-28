package replica

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

func TestPurgeAllowsReuseAndNeverDeletesNewBaselineOnRetry(t *testing.T) {
	root := t.TempDir()
	s, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { s.Close() }()
	seed := func(rel string) string {
		t.Helper()
		m, err := Plan(rel, "", nil, bytes.NewReader([]byte{7}), 1)
		if err != nil {
			t.Fatal(err)
		}
		result, err := s.Begin(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Put(rel, result.ID, 0, []byte{7}); err != nil {
			t.Fatal(err)
		}
		if err := s.Commit(rel, result.ID); err != nil {
			t.Fatal(err)
		}
		return result.ID
	}
	if err := s.writeEnrollment("vm100", 2001); err != nil {
		t.Fatal(err)
	}
	old, other := seed("vm100"), seed("vm200")
	operation := strings.Repeat("a", 64)
	if err := s.Purge("vm100", operation, ""); err == nil {
		t.Fatal("accepted stale head")
	}
	if err := s.Purge("vm100", operation, old); err != nil {
		t.Fatal(err)
	}
	if head, err := s.Head("vm100"); err != nil || head != "" {
		t.Fatalf("head after purge: %q %v", head, err)
	}
	if _, err := os.Stat(s.diskDir("vm100", old)); !os.IsNotExist(err) {
		t.Fatalf("retained old catalog: %v", err)
	}
	if head, err := s.Head("vm200"); err != nil || head != other {
		t.Fatalf("unrelated relationship changed: %q %v", head, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	if vm, err := s.EnrolledVM("vm100"); err != nil || vm != 0 {
		t.Fatalf("purge left an enrollment: %d %v", vm, err)
	}
	if err := s.writeEnrollment("vm100", 2002); err != nil {
		t.Fatal(err)
	}
	fresh := seed("vm100")
	if fresh != old {
		t.Fatal("test did not recreate the identical generation ID")
	}
	if err := s.Purge("vm100", operation, old); err != nil {
		t.Fatal(err)
	}
	if vm, err := s.EnrolledVM("vm100"); err != nil || vm != 2002 {
		t.Fatalf("old purge replay changed the enrollment: %d %v", vm, err)
	}
	if head, err := s.Head("vm100"); err != nil || head != fresh {
		t.Fatalf("replayed purge removed new head: %q %v", head, err)
	}
}
