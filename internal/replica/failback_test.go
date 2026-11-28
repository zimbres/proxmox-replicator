package replica

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestFailbackOnlyDiscardsPromotedRecoveryDisk(t *testing.T) {
	const disk = "local-lvm:vm-7777-disk-0"
	const marker = "replica-generation: committed"
	const owner = "replication-owner: owner vm7777"
	for _, tc := range []struct {
		name, description, volume string
		wantError                 bool
	}{
		{"promoted clone", owner + "\n" + marker, disk, false},
		{"staged clone", owner + "\n" + marker + "\n" + recoveryUnstarted, disk, true},
		{"test clone", owner + "\n" + marker + "\n" + recoveryTestDisk, disk, true},
		{"wrong generation", owner + "\nreplica-generation: stale", disk, true},
		{"wrong disk", owner + "\n" + marker, "local-lvm:vm-7777-disk-1", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := make(map[string]json.RawMessage)
			for key, val := range map[string]string{
				"description": tc.description, "digest": "current", "boot": "order=scsi0", "scsi0": tc.volume,
				"net0": "virtio=BC:24:11:AA:BB:CC,bridge=vmbr0",
			} {
				config[key], _ = json.Marshal(val)
			}
			network, err := RecoveryNetwork(config)
			if err != nil {
				t.Fatal(err)
			}
			args, err := failbackCleanupArgs("7777", config, "scsi0", disk, marker, network)
			if tc.wantError {
				if err == nil || args != nil {
					t.Fatalf("unexpected disk removal command %q, error %v", args, err)
				}
				return
			}
			want := []string{"set", "7777", "--digest", "current", "--force", "1", "--delete", "scsi0,boot,net0", "--description", owner}
			if err != nil || !reflect.DeepEqual(args, want) {
				t.Fatalf("got %q, %v, want %q", args, err, want)
			}
		})
	}
}
