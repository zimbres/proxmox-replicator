package webui

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestDestinationOptionsCreateStoppedWithoutSourceNetwork(t *testing.T) {
	var cfg map[string]json.RawMessage
	if err := json.Unmarshal([]byte(`{"cpu":"x86-64-v2-AES","memory":2048,"net0":"bridge=vmbr0","scsi0":"local-lvm:vm-1001-disk-0","onboot":1}`), &cfg); err != nil {
		t.Fatal(err)
	}
	values := destinationOptions(Profile{ID: "vm1001", SourceVM: 1001, TargetVM: 2001}, cfg)
	for key, want := range map[string]string{"vmid": "2001", "memory": "2048", "start": "0", "onboot": "0", "cpu": "x86-64-v2-AES", "net0": "", "scsi0": ""} {
		if got := values.Get(key); got != want {
			t.Errorf("%s=%q, want %q", key, got, want)
		}
	}
}

func TestVerifyProvisionAcceptsStagedGenerationNote(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"status":"stopped"}}`))
	}))
	defer target.Close()
	s := &server{target: &proxmox{endpoint: Endpoint{URL: target.URL, Node: "pve"}, client: target.Client()}}
	profile := Profile{ID: "vm1001", SourceVM: 1001, TargetVM: 1001}
	note, err := json.Marshal(recoveryOwner(profile) + "\nreplica-generation: test")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.verifyProvision(context.Background(), profile, map[string]json.RawMessage{"description": note}); err != nil {
		t.Fatal(err)
	}
}
