package replica

import (
	"bytes"
	"strings"
	"testing"
)

func TestPlanEmitsDataAndZero(t *testing.T) {
	old := bytes.Repeat([]byte{7}, ChunkSize*2)
	next := bytes.Clone(old)
	clear(next[:ChunkSize])
	next[ChunkSize] = 9
	manifest, err := Plan("vm100", strings.Repeat("1", 64), bytes.NewReader(old), bytes.NewReader(next), int64(len(next)))
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Chunks) != 2 || !manifest.Chunks[0].Zero || manifest.Chunks[1].Zero {
		t.Fatalf("incorrect delta: %+v", manifest.Chunks)
	}
	if err := manifest.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestInvalidManifest(t *testing.T) {
	manifest, err := Plan("vm100", "", nil, bytes.NewReader([]byte{1}), 1)
	if err != nil {
		t.Fatal(err)
	}
	manifest.Chunks[0].Offset = 1
	if err := manifest.Validate(); err == nil {
		t.Fatal("accepted out-of-bounds chunk")
	}
}
