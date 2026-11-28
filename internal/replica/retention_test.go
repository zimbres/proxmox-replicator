package replica

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRetentionKeepsNewestCommittedGenerations(t *testing.T) {
	t.Run("head only", func(t *testing.T) { checkRetention(t, 1) })
	t.Run("head and first ancestor", func(t *testing.T) { checkRetention(t, 2) })
}

func checkRetention(t *testing.T, retain int) {
	t.Helper()
	store, err := OpenWithOptions(t.TempDir(), Options{Retain: retain, StagingTTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var previous []byte
	var ids []string
	var head string
	const rel = "vm100"
	for i := byte(1); i <= 4; i++ {
		fresh := []byte{i}
		var manifest Manifest
		if head == "" {
			manifest, err = Plan(rel, "", nil, bytes.NewReader(fresh), 1)
		} else {
			manifest, err = Plan(rel, head, bytes.NewReader(previous), bytes.NewReader(fresh), 1)
		}
		if err != nil {
			t.Fatal(err)
		}
		state, err := store.Begin(manifest)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(rel, state.ID, 0, fresh); err != nil {
			t.Fatal(err)
		}
		if err := store.Commit(rel, state.ID); err != nil {
			t.Fatal(err)
		}
		previous, head = fresh, state.ID
		ids = append(ids, head)
	}
	if err := store.Maintain(rel); err != nil {
		t.Fatal(err)
	}
	for index, id := range ids {
		_, err := os.Stat(store.image(rel, id))
		pruned := index < len(ids)-retain
		if pruned && !os.IsNotExist(err) || !pruned && err != nil {
			t.Fatalf("generation %d retention: %v", index, err)
		}
	}
}

func TestAlternateStagingMustExpireBeforeReplacement(t *testing.T) {
	store, err := OpenWithOptions(t.TempDir(), Options{Retain: 2, StagingTTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	first, err := Plan("vm100", "", nil, bytes.NewReader([]byte{1}), 1)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Plan("vm100", "", nil, bytes.NewReader([]byte{2}), 1)
	if err != nil {
		t.Fatal(err)
	}
	state, err := store.Begin(first)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put("vm100", state.ID, 0, []byte{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Begin(second); err == nil {
		t.Fatal("admitted a second staging generation")
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(filepath.Join(store.diskDir("vm100", state.ID), "checkpoint"), old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Begin(second); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(store.diskDir("vm100", state.ID)); !os.IsNotExist(err) {
		t.Fatalf("expired staging remains: %v", err)
	}
}

func TestExpiredResumeRestartsAtZero(t *testing.T) {
	store, err := OpenWithOptions(t.TempDir(), Options{StagingTTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest, err := Plan("vm100", "", nil, bytes.NewReader([]byte{5}), 1)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := store.Begin(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put("vm100", stage.ID, 0, []byte{5}); err != nil {
		t.Fatal(err)
	}
	expired := time.Now().Add(-2 * time.Hour)
	checkpoint := filepath.Join(store.diskDir("vm100", stage.ID), "checkpoint")
	if err := os.Chtimes(checkpoint, expired, expired); err != nil {
		t.Fatal(err)
	}
	restarted, err := store.Begin(manifest)
	if err != nil || restarted.Next != 0 || restarted.ID != stage.ID {
		t.Fatalf("wanted a fresh stage for the same manifest, got %+v: %v", restarted, err)
	}
}
