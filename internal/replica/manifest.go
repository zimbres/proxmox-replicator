package replica

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"regexp"

	"proxmox-replicator/internal/delta"
)

const ChunkSize = 4 << 20
const MaxChunks = 262144

var relationshipName = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$")

type Chunk struct {
	Offset int64
	Length int
	SHA256 [32]byte
	Zero   bool
}

type Manifest struct {
	Relationship string
	Base         string
	Size         int64
	SHA256       [32]byte
	Chunks       []Chunk
}

func (m Manifest) ID() string {
	encoded, _ := json.Marshal(m)
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:])
}

func validID(id string) bool {
	decoded, err := hex.DecodeString(id)
	return err == nil && len(decoded) == sha256.Size && hex.EncodeToString(decoded) == id
}

func (m Manifest) Validate() error {
	if !relationshipName.MatchString(m.Relationship) || (m.Base != "" && !validID(m.Base)) ||
		m.Size <= 0 || len(m.Chunks) > MaxChunks {
		return fmt.Errorf("invalid manifest identity or geometry")
	}
	var end int64
	for _, chunk := range m.Chunks {
		if chunk.Offset < end || chunk.Offset >= m.Size || chunk.Offset%ChunkSize != 0 ||
			int64(chunk.Length) != min(int64(ChunkSize), m.Size-chunk.Offset) {
			return fmt.Errorf("invalid chunk geometry at offset %d", chunk.Offset)
		}
		end = chunk.Offset + int64(chunk.Length)
	}
	return nil
}

// Plan compares immutable logical images. A nil base treats omitted seed ranges as zero.
func Plan(relationship, baseID string, base, source io.ReaderAt, size int64) (Manifest, error) {
	if (baseID != "") != (base != nil) {
		return Manifest{}, fmt.Errorf("base image and generation ID must be supplied together")
	}
	return plan(relationship, baseID, base, source, size, nil)
}

// PlanThinDelta transfers chunks intersecting changed thin metadata ranges.
// It hashes the entire source so the target can detect an omitted change.
func PlanThinDelta(relationship, baseID string, metadata io.Reader, oldThinID, newThinID uint64, source io.ReaderAt, size int64) (Manifest, error) {
	if !validID(baseID) {
		return Manifest{}, fmt.Errorf("invalid destination baseline ID")
	}
	offsets := make([]int64, 0)
	err := delta.Walk(metadata, oldThinID, newThinID, size, func(start, end int64, _ bool) error {
		first := start / ChunkSize
		if len(offsets) > 0 {
			first = max(first, offsets[len(offsets)-1]/ChunkSize+1)
		}
		for index := first; index <= (end-1)/ChunkSize; index++ {
			if len(offsets) == MaxChunks {
				return fmt.Errorf("manifest exceeds %d changed chunks", MaxChunks)
			}
			offsets = append(offsets, index*ChunkSize)
		}
		return nil
	})
	if err != nil {
		return Manifest{}, err
	}
	return plan(relationship, baseID, nil, source, size, offsets)
}

func plan(relationship, baseID string, base, source io.ReaderAt, size int64, candidates []int64) (Manifest, error) {
	manifest := Manifest{Relationship: relationship, Base: baseID, Size: size}
	if err := manifest.Validate(); err != nil {
		return Manifest{}, err
	}
	previous := make([]byte, ChunkSize)
	current := make([]byte, ChunkSize)
	zeros := make([]byte, ChunkSize)
	digest := sha256.New()
	for offset := int64(0); offset < size; {
		length := int(min(int64(ChunkSize), size-offset))
		if err := readFullAt(source, current[:length], offset); err != nil {
			return Manifest{}, fmt.Errorf("read source at %d: %w", offset, err)
		}
		if base != nil {
			if err := readFullAt(base, previous[:length], offset); err != nil {
				return Manifest{}, fmt.Errorf("read baseline at %d: %w", offset, err)
			}
		}
		digest.Write(current[:length])
		changed := false
		if candidates == nil {
			changed = !bytes.Equal(previous[:length], current[:length])
		} else if len(candidates) > 0 && candidates[0] == offset {
			changed = true
			candidates = candidates[1:]
		}
		if changed {
			if len(manifest.Chunks) == MaxChunks {
				return Manifest{}, fmt.Errorf("manifest exceeds %d changed chunks", MaxChunks)
			}
			manifest.Chunks = append(manifest.Chunks, Chunk{
				Offset: offset, Length: length, SHA256: sha256.Sum256(current[:length]),
				Zero: bytes.Equal(zeros[:length], current[:length]),
			})
		}
		offset += int64(length)
	}
	copy(manifest.SHA256[:], digest.Sum(nil))
	return manifest, nil
}

func readFullAt(reader io.ReaderAt, buffer []byte, offset int64) error {
	n, err := reader.ReadAt(buffer, offset)
	if n == len(buffer) && (err == nil || err == io.EOF) {
		return nil
	}
	if err == nil {
		return io.ErrUnexpectedEOF
	}
	return err
}
