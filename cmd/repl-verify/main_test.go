package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestReconstructPublishesOnlyVerifiedImages(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "base.raw")
	source := filepath.Join(dir, "source.raw")
	metadata := filepath.Join(dir, "delta.xml")
	output := filepath.Join(dir, "output.raw")
	old := make([]byte, 512)
	fresh := bytes.Repeat([]byte{1}, 512)
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(base, old)
	write(source, fresh)
	noChange := `<superblock data_block_size="1"><diff left="1" right="2"/></superblock>`
	write(metadata, []byte(noChange))
	if err := reconstruct(base, source, metadata, output, 1, 2); err == nil {
		t.Fatal("accepted an omitted change")
	}
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		t.Fatalf("visible output after failed verification: %v", err)
	}
	changed := `<superblock data_block_size="1"><diff left="1" right="2"><different begin="0" length="1"/></diff></superblock>`
	write(metadata, []byte(changed))
	if err := reconstruct(base, source, metadata, output, 1, 2); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(output); err != nil || !bytes.Equal(data, fresh) {
		t.Fatalf("output mismatch: %v", err)
	}
	if err := reconstruct(base, source, metadata, output, 1, 2); err == nil {
		t.Fatal("overwrote existing output")
	}
	if data, err := os.ReadFile(base); err != nil || !bytes.Equal(data, old) {
		t.Fatalf("base was changed: %v", err)
	}
}
