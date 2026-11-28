// Package delta reconstructs logical disks from compact thin_delta XML.
package delta

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"strconv"
)

const bufferSize = 1 << 20

// Apply updates a private staging disk already populated with the base bytes.
// The snapshots must be immutable and unmapped source ranges must read as zero.
// On error staging may be partially modified and must not be published.
func Apply(metadata io.Reader, baseID, newID uint64, size int64, source io.ReaderAt, staging io.WriterAt) error {
	data := make([]byte, bufferSize)
	zeros := make([]byte, bufferSize)
	return Walk(metadata, baseID, newID, size, func(start, end int64, zero bool) error {
		if zero {
			return writeRange(nil, staging, zeros, start, end)
		}
		return writeRange(source, staging, data, start, end)
	})
}

// Walk emits changed logical ranges in increasing order. The bool identifies
// a range mapped only in the old snapshot.
func Walk(metadata io.Reader, baseID, newID uint64, size int64, changed func(start, end int64, zero bool) error) error {
	if size <= 0 || size%512 != 0 || baseID == newID {
		return fmt.Errorf("invalid disk size or snapshot IDs")
	}
	decoder := xml.NewDecoder(metadata)
	var depth int
	var rootSeen, diffSeen bool
	var unit, previousEnd uint64

	for {
		token, err := decoder.Token()
		if err == io.EOF && depth == 0 && diffSeen {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read thin delta: %w", err)
		}
		switch token := token.(type) {
		case xml.StartElement:
			if token.Name.Space != "" {
				return fmt.Errorf("unexpected XML namespace")
			}
			name := token.Name.Local
			switch {
			case depth == 0 && !rootSeen && name == "superblock":
				rootSeen = true
				sectors, err := number(token, "data_block_size")
				if err != nil || sectors == 0 || sectors > (1<<30)/512 {
					return fmt.Errorf("invalid thin pool block size")
				}
				unit = sectors * 512
			case depth == 1 && !diffSeen && name == "diff":
				left, leftErr := number(token, "left")
				right, rightErr := number(token, "right")
				if leftErr != nil || rightErr != nil || left != baseID || right != newID {
					return fmt.Errorf("thin delta snapshot identity mismatch")
				}
				diffSeen = true
			case depth == 2:
				blocks := (uint64(size)-1)/unit + 1
				begin, beginErr := number(token, "begin")
				length, lengthErr := number(token, "length")
				if beginErr != nil || lengthErr != nil || begin < previousEnd ||
					begin >= blocks || length == 0 || length > blocks-begin {
					return fmt.Errorf("invalid %s extent at block %d", name, begin)
				}
				previousEnd = begin + length
				start := int64(begin * unit)
				end := int64(min(previousEnd*unit, uint64(size)))
				switch name {
				case "different", "right_only":
					if err := changed(start, end, false); err != nil {
						return err
					}
				case "left_only":
					if err := changed(start, end, true); err != nil {
						return err
					}
				case "same":
				default:
					return fmt.Errorf("unknown thin delta extent %q", name)
				}
			default:
				return fmt.Errorf("unexpected %s at XML depth %d", name, depth)
			}
			depth++
		case xml.EndElement:
			depth--
		case xml.CharData:
			if len(bytes.TrimSpace(token)) > 0 {
				return fmt.Errorf("unexpected thin delta text")
			}
		case xml.Comment:
		case xml.ProcInst:
			if rootSeen || token.Target != "xml" {
				return fmt.Errorf("unexpected XML processing instruction")
			}
		default:
			return fmt.Errorf("unexpected thin delta XML token")
		}
	}
}

func number(element xml.StartElement, name string) (uint64, error) {
	var value string
	var found bool
	for _, attr := range element.Attr {
		if attr.Name == (xml.Name{Local: name}) {
			if found {
				return 0, fmt.Errorf("duplicate %s attribute", name)
			}
			value, found = attr.Value, true
		}
	}
	return strconv.ParseUint(value, 10, 64)
}

func writeRange(source io.ReaderAt, staging io.WriterAt, buffer []byte, start, end int64) error {
	for offset := start; offset < end; {
		chunk := buffer[:min(int64(len(buffer)), end-offset)]
		if source != nil {
			if err := readAt(source, chunk, offset); err != nil {
				return fmt.Errorf("read source at %d: %w", offset, err)
			}
		}
		n, err := staging.WriteAt(chunk, offset)
		if err != nil {
			return fmt.Errorf("write staging at %d: %w", offset, err)
		}
		if n != len(chunk) {
			return fmt.Errorf("write staging at %d: %w", offset, io.ErrShortWrite)
		}
		offset += int64(n)
	}
	return nil
}

func readAt(disk io.ReaderAt, buffer []byte, offset int64) error {
	n, err := disk.ReadAt(buffer, offset)
	if n == len(buffer) && (err == nil || err == io.EOF) {
		return nil
	}
	if err == nil {
		return io.ErrUnexpectedEOF
	}
	return err
}

// Verify compares all logical bytes, including ranges omitted by thin_delta.
func Verify(source, staging io.ReaderAt, size int64) error {
	if size <= 0 {
		return fmt.Errorf("invalid verification size")
	}
	expected := make([]byte, bufferSize)
	actual := make([]byte, bufferSize)
	for offset := int64(0); offset < size; {
		length := min(int64(bufferSize), size-offset)
		if err := readAt(source, expected[:length], offset); err != nil {
			return fmt.Errorf("verify source at %d: %w", offset, err)
		}
		if err := readAt(staging, actual[:length], offset); err != nil {
			return fmt.Errorf("verify staging at %d: %w", offset, err)
		}
		if !bytes.Equal(expected[:length], actual[:length]) {
			return fmt.Errorf("disk mismatch in range [%d, %d)", offset, offset+length)
		}
		offset += length
	}
	return nil
}
