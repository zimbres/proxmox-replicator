package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"proxmox-replicator/internal/delta"
)

func main() {
	base := flag.String("base", "", "raw image of the base snapshot")
	source := flag.String("source", "", "immutable new snapshot image or block device")
	metadata := flag.String("delta", "", "compact thin_delta XML")
	output := flag.String("out", "", "new verified raw image path")
	baseID := flag.Uint64("base-id", 0, "left thin device ID")
	newID := flag.Uint64("new-id", 0, "right thin device ID")
	flag.Parse()
	if *base == "" || *source == "" || *metadata == "" || *output == "" ||
		*baseID == *newID || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := reconstruct(*base, *source, *metadata, *output, *baseID, *newID); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("Verified image written to %s\n", *output)
}

func reconstruct(basePath, sourcePath, metadataPath, outputPath string, baseID, newID uint64) error {
	base, err := os.Open(basePath)
	if err != nil {
		return err
	}
	defer base.Close()
	baseInfo, err := base.Stat()
	if err != nil {
		return err
	}
	size := baseInfo.Size()
	if !baseInfo.Mode().IsRegular() || size <= 0 || size%512 != 0 {
		return fmt.Errorf("base must be a nonempty regular file with sector-aligned size")
	}
	source, err := os.Open(sourcePath)
	if err != nil {
		return err
	}
	defer source.Close()
	sourceInfo, err := source.Stat()
	if err != nil {
		return err
	}
	mode := sourceInfo.Mode()
	if mode.IsRegular() {
		if sourceInfo.Size() != size {
			return fmt.Errorf("source and base image sizes differ")
		}
	} else {
		if mode&os.ModeDevice == 0 || mode&os.ModeCharDevice != 0 {
			return fmt.Errorf("source must be a regular file or block device")
		}
		deviceSize, err := source.Seek(0, io.SeekEnd)
		if err != nil {
			return fmt.Errorf("measure source block device: %w", err)
		}
		if deviceSize != size {
			return fmt.Errorf("source and base sizes differ")
		}
	}
	metadata, err := os.Open(metadataPath)
	if err != nil {
		return err
	}
	defer metadata.Close()
	stage, err := os.CreateTemp(filepath.Dir(outputPath), ".repl-verify-*")
	if err != nil {
		return err
	}
	defer os.Remove(stage.Name())
	defer stage.Close()

	if _, err := io.CopyN(stage, base, size); err != nil {
		return fmt.Errorf("copy base: %w", err)
	}
	if err := delta.Apply(metadata, baseID, newID, size, source, stage); err != nil {
		return err
	}
	if err := stage.Sync(); err != nil {
		return fmt.Errorf("flush staging: %w", err)
	}
	if err := delta.Verify(source, stage, size); err != nil {
		return err
	}
	if err := stage.Close(); err != nil {
		return err
	}
	// Link publishes the verified output without replacing any existing path.
	if err := os.Link(stage.Name(), outputPath); err != nil {
		return fmt.Errorf("publish verified image: %w", err)
	}
	return nil
}
