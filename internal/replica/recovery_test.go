package replica

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func TestRecoveryCleanupRequiresMatchingStagedDisk(t *testing.T) {
	const marker = "replica-generation: expected"
	const disk = "local-lvm:vm-7777-disk-0"
	const staged = marker + "\n" + recoveryUnstarted
	for _, tc := range []struct {
		name         string
		description  string
		disks        map[string]string
		digest       string
		originalBoot string
		want         []string
		wantError    bool
	}{
		{
			name:        "matching disk",
			description: "owner\n" + staged + "\noperator note",
			disks:       map[string]string{"scsi0": disk + ",size=32G", "boot": "order=scsi0"},
			digest:      "verified",
			want:        []string{"set", "7777", "--digest", "verified", "--force", "1", "--description", "owner\noperator note", "--delete", "scsi0,boot"},
		},
		{
			name:         "test restores original boot order",
			description:  "owner\n" + staged + "\n" + recoveryTestDisk,
			disks:        map[string]string{"scsi0": disk, "boot": "order=scsi0"},
			digest:       "verified",
			originalBoot: "order=ide2",
			want:         []string{"set", "7777", "--digest", "verified", "--force", "1", "--description", "owner", "--delete", "scsi0", "--boot", "order=ide2"},
		},
		{name: "already cleaned", description: "owner"},
		{name: "other generation", description: "replica-generation: other", disks: map[string]string{"scsi0": disk}, wantError: true},
		{name: "start attempted or legacy disk", description: marker, disks: map[string]string{"scsi0": disk, "boot": "order=scsi0"}, digest: "verified", wantError: true},
		{name: "other volume", description: staged, disks: map[string]string{"scsi0": "local-lvm:vm-7777-disk-1", "boot": "order=scsi0"}, digest: "verified", wantError: true},
		{name: "extra volume", description: staged, disks: map[string]string{"scsi0": disk, "boot": "order=scsi0", "unused0": "local-lvm:vm-7777-disk-1"}, digest: "verified", wantError: true},
		{name: "missing digest", description: staged, disks: map[string]string{"scsi0": disk, "boot": "order=scsi0"}, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := make(map[string]json.RawMessage)
			for key, value := range tc.disks {
				config[key], _ = json.Marshal(value)
			}
			config["description"], _ = json.Marshal(tc.description)
			config["digest"], _ = json.Marshal(tc.digest)
			args, err := recoveryCleanupArgs("7777", config, "scsi0", disk, marker, tc.originalBoot)
			if (err != nil) != tc.wantError || !reflect.DeepEqual(args, tc.want) {
				t.Fatalf("cleanup args = %q, error = %v, want %q (error: %v)", args, err, tc.want, tc.wantError)
			}
		})
	}
}

func TestRecoveryDrillStopsAndDiscardsClone(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mock Proxmox commands use POSIX shell")
	}
	for _, mode := range []string{"healthy", "start-failed", "cleanup-failed"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			gen := strings.Repeat("a", 64)
			owner := "replication-owner: owner vm7777"
			marker := "replica-generation: " + gen
			disk := "local-lvm:vm-7777-disk-0"
			t.Setenv("DRILL_DIR", dir)
			t.Setenv("DRILL_MODE", mode)
			t.Setenv("DRILL_TAG", "replgen_"+gen)
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			fixtures := map[string]map[string]string{
				"staged.json": {"description": strings.Join([]string{owner, marker, recoveryUnstarted, recoveryTestDisk}, "\n"), "digest": "digest", "boot": "order=scsi0", "scsi0": disk},
				"clean.json":  {"description": owner, "digest": "clean"},
			}
			for name, fixture := range fixtures {
				data, err := json.Marshal(fixture)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			const commands = `#!/bin/sh
set -eu
cd "$DRILL_DIR"
case "${0##*/}" in
qm)
  echo "$1" >> actions
  case "$1" in
    start) [ "$DRILL_MODE" != start-failed ]; touch running ;;
    agent) [ "$3" = ping ] && [ -f running ] ;;
    stop) rm running ;;
    set) [ ! -f running ] && [ "$DRILL_MODE" != cleanup-failed ] && touch cleaned ;;
    *) exit 1 ;;
  esac ;;
pvesh)
  case "$2" in
    */config) if [ -f cleaned ]; then cat clean.json; else cat staged.json; fi ;;
    */current) if [ -f running ]; then echo '{"status":"running"}'; else echo '{"status":"stopped"}'; fi ;;
    */pending|*/ha/resources) echo '[]' ;;
    *) exit 1 ;;
  esac ;;
lvs)
  if [ -f cleaned ]; then echo '{"report":[{"lv":[]}]}'
  else printf '{"report":[{"lv":[{"lv_name":"vm-7777-disk-0","lv_attr":"Vwi","pool_lv":"data","lv_tags":"owner_recovery,%s"}]}]}\n' "$DRILL_TAG"; fi ;;
*) exit 1 ;;
esac
`
			for _, name := range []string{"qm", "pvesh", "lvs"} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(commands), 0700); err != nil {
					t.Fatal(err)
				}
			}
			s := &Store{lvm: &lvmBackend{LVMOptions: LVMOptions{VG: "pve", Pool: "data"}, Owner: "owner"}}
			host := recoveryHost{vm: "7777", node: "pve", owner: owner}
			err := s.testRecoveryClone(host, RecoveryRequest{Generation: gen, DiskSlot: "scsi0"}, marker, "vm-7777-disk-0", disk, "")
			var cleaned *TestRecoveryFailure
			switch mode {
			case "healthy":
				if err != nil {
					t.Fatal(err)
				}
			case "start-failed":
				if !errors.As(err, &cleaned) {
					t.Fatalf("expected failed test with confirmed cleanup, got %v", err)
				}
			case "cleanup-failed":
				if err == nil || errors.As(err, &cleaned) {
					t.Fatalf("expected unconfirmed cleanup, got %v", err)
				}
			}
			actions, err := os.ReadFile(filepath.Join(dir, "actions"))
			if err != nil {
				t.Fatal(err)
			}
			want := "start\nagent\nstop\nset\n"
			if mode == "start-failed" {
				want = "start\nset\n"
			}
			if string(actions) != want {
				t.Fatalf("actions = %q, want %q", actions, want)
			}
		})
	}
}
