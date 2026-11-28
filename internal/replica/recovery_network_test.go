package replica

import (
	"encoding/json"
	"maps"
	"testing"
)

func TestRecoveryNetworkPreservesMACAndInterfaceSettings(t *testing.T) {
	var source map[string]json.RawMessage
	if err := json.Unmarshal([]byte(`{
		"net0":"virtio=BC:24:11:AA:BB:CC,bridge=vmbr0,firewall=1,tag=20,queues=4",
		"net2":"e1000=BC:24:11:11:22:33,bridge=vmbr1,link_down=1",
		"memory":2048
	}`), &source); err != nil {
		t.Fatal(err)
	}
	network, err := RecoveryNetwork(source)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"net0": "virtio=BC:24:11:AA:BB:CC,bridge=vmbr0,firewall=1,tag=20,queues=4",
		"net2": "e1000=BC:24:11:11:22:33,bridge=vmbr1,link_down=1",
	}
	if !maps.Equal(network, want) {
		t.Fatalf("got %v, want %v", network, want)
	}

	for _, tc := range []struct {
		name, nic string
		wantError bool
	}{
		{"normalized equivalent", "model=virtio,macaddr=bc:24:11:aa:bb:cc,tag=20,queues=4,firewall=1,bridge=vmbr0", false},
		{"changed MAC", "virtio=BC:24:11:AA:BB:CD,bridge=vmbr0,firewall=1,tag=20,queues=4", true},
		{"changed VLAN", "virtio=BC:24:11:AA:BB:CC,bridge=vmbr0,firewall=1,tag=21,queues=4", true},
		{"missing MAC", "model=virtio,bridge=vmbr0,firewall=1,tag=20,queues=4", true},
		{"missing interface", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			destination := map[string]json.RawMessage{"net2": source["net2"]}
			if tc.nic != "" {
				destination["net0"], _ = json.Marshal(tc.nic)
			}
			if err := verifyRecoveryNetwork(destination, network); (err != nil) != tc.wantError {
				t.Fatalf("verification error = %v, want error %t", err, tc.wantError)
			}
		})
	}
	if err := verifyRecoveryNetwork(source, nil); err == nil {
		t.Fatal("isolated recovery accepted attached NICs")
	}
}
