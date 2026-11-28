package replica

import (
	"bytes"
	"os"
	"testing"
)

func TestStoreResumeAndCommit(t *testing.T) {
	root := t.TempDir()
	source := bytes.Repeat([]byte{1}, ChunkSize+512)
	manifest, err := Plan("vm100", "", nil, bytes.NewReader(source), int64(len(source)))
	if err != nil {
		t.Fatal(err)
	}
	store, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	status, err := store.Begin(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(manifest.Relationship, status.ID, 0, source[:ChunkSize]); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(manifest.Relationship, status.ID); err == nil {
		t.Fatal("published incomplete image")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	resumed, err := store.Begin(manifest)
	if err != nil || resumed.Next != 1 || resumed.ID != status.ID {
		t.Fatalf("resume: %+v %v", resumed, err)
	}
	if err := store.Put(manifest.Relationship, status.ID, 1, []byte("bad")); err == nil {
		t.Fatal("accepted corrupt data")
	}
	if err := store.Put(manifest.Relationship, status.ID, 1, source[ChunkSize:]); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(manifest.Relationship, status.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(manifest.Relationship, status.ID); err != nil {
		t.Fatal(err)
	}
	head, err := store.Head(manifest.Relationship)
	if err != nil || head != status.ID {
		t.Fatalf("head: %q %v", head, err)
	}
	image, err := os.ReadFile(store.image(manifest.Relationship, status.ID))
	if err != nil || !bytes.Equal(image, source) {
		t.Fatalf("image mismatch: %v", err)
	}

	next := bytes.Clone(source)
	clear(next[:ChunkSize])
	increment, err := Plan("vm100", head, bytes.NewReader(source), bytes.NewReader(next), int64(len(next)))
	if err != nil {
		t.Fatal(err)
	}
	staged, err := store.Begin(increment)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put("vm100", staged.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit("vm100", staged.ID); err != nil {
		t.Fatal(err)
	}
	previous, err := os.ReadFile(store.image("vm100", head))
	if err != nil || !bytes.Equal(previous, source) {
		t.Fatal("commit mutated the baseline")
	}
}
