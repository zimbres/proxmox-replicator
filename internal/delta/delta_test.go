package delta

import (
	"bytes"
	"strings"
	"testing"
)

const fixture = `<superblock data_block_size="1"><diff left="2" right="3">
<same begin="0" length="1"/><different begin="1" length="1"/>
<left_only begin="2" length="1"/><right_only begin="3" length="1"/>
</diff></superblock>`

func TestReconstruct(t *testing.T) {
	base := append(bytes.Repeat([]byte{1}, 1536), make([]byte, 512)...)
	want := append(bytes.Repeat([]byte{1}, 512), bytes.Repeat([]byte{2}, 512)...)
	want = append(want, make([]byte, 512)...)
	want = append(want, bytes.Repeat([]byte{3}, 512)...)
	stage := memoryDisk(bytes.Clone(base))
	source := bytes.NewReader(want)
	if err := Apply(strings.NewReader(fixture), 2, 3, int64(len(want)), source, stage); err != nil {
		t.Fatal(err)
	}
	if err := Verify(source, bytes.NewReader(stage), int64(len(want))); err != nil {
		t.Fatal(err)
	}
}

func TestRejectInvalidDelta(t *testing.T) {
	cases := []string{
		strings.Replace(fixture, "right=\"3\"", "right=\"4\"", 1),
		strings.ReplaceAll(fixture, "left_only", "unexpected"),
		strings.Replace(fixture, "begin=\"3\"", "begin=\"2\"", 1),
		strings.Replace(fixture, "begin=\"3\"", "begin=\"18446744073709551615\"", 1),
		strings.Replace(fixture, "begin=\"3\"", "begin=\"4\"", 1),
		fixture + "<another/>",
		strings.TrimSuffix(fixture, "</superblock>"),
		strings.Replace(fixture, "begin=\"3\"", "begin=\"3\" begin=\"2\"", 1),
	}
	for _, input := range cases {
		err := Apply(strings.NewReader(input), 2, 3, 2048, bytes.NewReader(make([]byte, 2048)), memoryDisk(make([]byte, 2048)))
		if err == nil {
			t.Errorf("accepted invalid XML %q", input)
		}
	}
}

func TestVerifyDetectsOmittedChanges(t *testing.T) {
	if err := Verify(bytes.NewReader([]byte{1}), bytes.NewReader([]byte{0}), 1); err == nil {
		t.Fatal("accepted different disks")
	}
}

type memoryDisk []byte

func (d memoryDisk) WriteAt(p []byte, offset int64) (int, error) {
	return copy(d[offset:], p), nil
}

func TestApplyClipsLastThinBlockToVirtualSize(t *testing.T) {
	metadata := `<superblock data_block_size="128"><diff left="2" right="3"><left_only begin="1" length="1"/></diff></superblock>`
	stage := memoryDisk(bytes.Repeat([]byte{1}, 65536+512))
	expected := bytes.Clone(stage)
	clear(expected[65536:])
	source := bytes.NewReader(expected)
	if err := Apply(strings.NewReader(metadata), 2, 3, int64(len(stage)), source, stage); err != nil {
		t.Fatal(err)
	}
	if err := Verify(source, bytes.NewReader(stage), int64(len(stage))); err != nil {
		t.Fatal(err)
	}
}
