package replica

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"
)

type LVMOptions struct {
	VG   string
	Pool string
}

type lvmBackend struct {
	LVMOptions
	Owner    string
	PoolUUID string
}

var lvmName = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9_.+-]{0,62}$")
var ownerName = regexp.MustCompile("^repl_[0-9a-f]{24}$")

func openLVM(root string, options *LVMOptions) (*lvmBackend, error) {
	path := filepath.Join(root, ".lvm.json")
	data, err := os.ReadFile(path)
	if err == nil {
		var backend lvmBackend
		if err := json.Unmarshal(data, &backend); err != nil {
			return nil, err
		}
		if options == nil || backend.LVMOptions != *options || !ownerName.MatchString(backend.Owner) {
			return nil, fmt.Errorf("target store is bound to a different storage backend")
		}
		if backend.PoolUUID == "" {
			return nil, fmt.Errorf("missing catalog pool UUID")
		}
		if _, err := backend.pool(); err != nil {
			return nil, err
		}
		return &backend, nil
	}
	if !errors.Is(err, os.ErrNotExist) || options == nil {
		if errors.Is(err, os.ErrNotExist) {
			err = nil
		}
		return nil, err
	}
	if runtime.GOOS != "linux" || !lvmName.MatchString(options.VG) || !lvmName.MatchString(options.Pool) {
		return nil, fmt.Errorf("invalid Linux LVM volume group or thin pool")
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.Name() != ".lock" {
			return nil, fmt.Errorf("use a new catalog directory for the LVM backend")
		}
	}
	var random [12]byte
	if _, err := rand.Read(random[:]); err != nil {
		return nil, err
	}
	backend := &lvmBackend{LVMOptions: *options, Owner: "repl_" + hex.EncodeToString(random[:])}
	pool, err := backend.pool()
	if err != nil {
		return nil, err
	}
	backend.PoolUUID = pool.UUID
	if err := writeJSON(path, backend); err != nil {
		return nil, err
	}
	return backend, nil
}

func lvmCommand(name string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	return lvmCommandContext(ctx, name, args...)
}

func lvmCommandContext(ctx context.Context, name string, args ...string) ([]byte, error) {
	command := exec.CommandContext(ctx, name, args...)
	command.Env = append(os.Environ(), "LC_ALL=C")
	data, err := command.Output()
	if err != nil {
		var detail *exec.ExitError
		if errors.As(err, &detail) {
			return nil, fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(string(detail.Stderr)))
		}
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return data, nil
}

type lvmVolume struct {
	UUID          string `json:"lv_uuid"`
	Name          string `json:"lv_name"`
	Pool          string `json:"pool_lv"`
	Size          string `json:"lv_size"`
	Tags          string `json:"lv_tags"`
	Attr          string `json:"lv_attr"`
	DataUsage     string `json:"data_percent"`
	MetadataUsage string `json:"metadata_percent"`
}

func (b *lvmBackend) volume(name string) (lvmVolume, error) {
	data, err := lvmCommand("lvs", "--reportformat", "json", "--units", "b", "--nosuffix",
		"-o", "lv_name,lv_uuid,pool_lv,lv_size,lv_tags,lv_attr,data_percent,metadata_percent", b.VG)
	if err != nil {
		return lvmVolume{}, err
	}
	var response struct {
		Report []struct {
			Volumes []lvmVolume `json:"lv"`
		} `json:"report"`
	}
	if err := json.Unmarshal(data, &response); err != nil {
		return lvmVolume{}, err
	}
	for _, report := range response.Report {
		for _, volume := range report.Volumes {
			if volume.Name == name {
				return volume, nil
			}
		}
	}
	return lvmVolume{}, os.ErrNotExist
}

func (b *lvmBackend) pool() (lvmVolume, error) {
	if !lvmName.MatchString(b.VG) || !lvmName.MatchString(b.Pool) {
		return lvmVolume{}, fmt.Errorf("invalid LVM backend identity")
	}
	pool, err := b.volume(b.Pool)
	if err != nil {
		return lvmVolume{}, fmt.Errorf("locate thin pool: %w", err)
	}
	if len(pool.Attr) < 5 || pool.Attr[0] != 't' || pool.Attr[4] != 'a' {
		return lvmVolume{}, fmt.Errorf("configured thin pool is not active")
	}
	if pool.UUID == "" || (b.PoolUUID != "" && pool.UUID != b.PoolUUID) {
		return lvmVolume{}, fmt.Errorf("configured thin pool UUID differs from the catalog")
	}
	return pool, nil
}

func (b *lvmBackend) name(id string) string { return b.Owner + "_" + id }

func (b *lvmBackend) owned(id string) (lvmVolume, error) {
	if !validID(id) {
		return lvmVolume{}, fmt.Errorf("invalid LVM generation ID")
	}
	volume, err := b.volume(b.name(id))
	if err != nil {
		return lvmVolume{}, err
	}
	for _, tag := range strings.Split(volume.Tags, ",") {
		if strings.TrimSpace(tag) == b.Owner && volume.Pool == b.Pool &&
			len(volume.Attr) >= 5 && volume.Attr[0] == 'V' {
			return volume, nil
		}
	}
	return lvmVolume{}, fmt.Errorf("LV identity does not match the owned thin pool generation")
}

func (b *lvmBackend) path(id string) string { return filepath.Join("/dev", b.VG, b.name(id)) }

func (b *lvmBackend) stage(link string, manifest Manifest) error {
	if manifest.Size%512 != 0 {
		return fmt.Errorf("thin LV size must be sector-aligned")
	}
	pool, err := b.pool()
	if err != nil {
		return err
	}
	for _, raw := range []string{pool.DataUsage, pool.MetadataUsage} {
		used, err := strconv.ParseFloat(raw, 64)
		if err != nil || !(used >= 0 && used < 85) {
			return fmt.Errorf("thin pool data or metadata is above the 85%% admission threshold or unavailable")
		}
	}
	id := manifest.ID()
	if _, err := b.volume(b.name(id)); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return fmt.Errorf("staging LV name already exists")
		}
		return err
	}
	args := []string{"--name", b.name(id), "--addtag", b.Owner, "--permission", "rw"}
	if manifest.Base == "" {
		args = append(args, "--type", "thin", "--virtualsize", strconv.FormatInt(manifest.Size, 10)+"B",
			"--thinpool", b.VG+"/"+b.Pool)
	} else {
		base, err := b.owned(manifest.Base)
		if err != nil {
			return err
		}
		if base.Attr[1] != 'r' || base.Size != strconv.FormatInt(manifest.Size, 10) {
			return fmt.Errorf("committed thin baseline is writable or has different geometry")
		}
		args = append(args, "--snapshot", b.VG+"/"+b.name(manifest.Base))
	}
	if _, err := lvmCommand("lvcreate", args...); err != nil {
		return err
	}
	if _, err := lvmCommand("lvchange", "--activate", "y", "--ignoreactivationskip", b.VG+"/"+b.name(id)); err != nil {
		return err
	}
	volume, err := b.owned(id)
	if err != nil {
		return err
	}
	if volume.Size != strconv.FormatInt(manifest.Size, 10) || volume.Attr[1] != 'w' {
		return fmt.Errorf("staging LV has unexpected geometry or permission")
	}
	if volume.UUID == "" {
		return fmt.Errorf("staging LV has no UUID")
	}
	if err := atomicWrite(filepath.Join(filepath.Dir(link), "lv.uuid"), []byte(volume.UUID)); err != nil {
		return err
	}
	return os.Symlink(b.path(id), link)
}

func (b *lvmBackend) seal(id string) error {
	volume, err := b.owned(id)
	if err != nil {
		return err
	}
	if volume.Attr[1] == 'r' {
		return nil
	}
	_, err = lvmCommand("lvchange", "--permission", "r", b.VG+"/"+b.name(id))
	return err
}

func (b *lvmBackend) remove(id, directory string) error {
	if _, err := b.pool(); err != nil {
		return err
	}
	volume, err := b.owned(id)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	expected, err := os.ReadFile(filepath.Join(directory, "lv.uuid"))
	if err == nil && string(expected) != volume.UUID {
		return fmt.Errorf("refuse to remove an LV with a different UUID")
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	_, err = lvmCommand("lvremove", "--yes", b.VG+"/"+b.name(id))
	return err
}

func (b *lvmBackend) activate(id, directory string, committed bool) error {
	if _, err := b.pool(); err != nil {
		return err
	}
	volume, err := b.owned(id)
	if err != nil {
		return err
	}
	expected, err := os.ReadFile(filepath.Join(directory, "lv.uuid"))
	if err != nil {
		return err
	}
	target, err := os.Readlink(filepath.Join(directory, "disk.raw"))
	if err != nil {
		return err
	}
	if string(expected) != volume.UUID || target != b.path(id) || (committed && volume.Attr[1] != 'r') {
		return fmt.Errorf("active LV identity or permission differs from the catalog")
	}
	if volume.Attr[4] == 'a' {
		return nil
	}
	_, err = lvmCommand("lvchange", "--activate", "y", "--ignoreactivationskip", b.VG+"/"+b.name(id))
	return err
}
