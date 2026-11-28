package replica

import (
	"bytes"
	"errors"
	"os"
	"syscall"
	"testing"
)

func TestRequiredReflinkKeepsPreviousGeneration(t *testing.T) {
	store, err := OpenWithOptions(t.TempDir(), Options{RequireReflink: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	old := bytes.Repeat([]byte{1}, 4096)
	fresh := bytes.Repeat([]byte{2}, len(old))
	seed, err := Plan("vm100", "", nil, bytes.NewReader(old), int64(len(old)))
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.Begin(seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put("vm100", first.ID, 0, old); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit("vm100", first.ID); err != nil {
		t.Fatal(err)
	}
	increment, err := Plan("vm100", first.ID, bytes.NewReader(old), bytes.NewReader(fresh), int64(len(old)))
	if err != nil {
		t.Fatal(err)
	}
	stage, err := store.Begin(increment)
	switch {
	case err == nil:
		if err := store.Put("vm100", stage.ID, 0, fresh); err != nil {
			t.Fatal(err)
		}
		if err := store.Commit("vm100", stage.ID); err != nil {
			t.Fatal(err)
		}
	case errors.Is(err, syscall.EOPNOTSUPP), errors.Is(err, syscall.ENOTTY):
		head, readErr := store.Head("vm100")
		if readErr != nil || head != first.ID {
			t.Fatalf("failed clone changed HEAD: %s %v", head, readErr)
		}
		t.Logf("filesystem rejected reflink, as expected for non-reflink storage: %v", err)
	default:
		t.Fatal(err)
	}
	data, err := os.ReadFile(store.image("vm100", first.ID))
	if err != nil || !bytes.Equal(data, old) {
		t.Fatalf("committed baseline changed: %v", err)
	}
}
