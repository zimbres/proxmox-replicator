package webui

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestAutomateKeepsExistingRecoveryBaseline(t *testing.T) {
	id := strings.Repeat("a", 64)
	p := Profile{ID: "vm100", SourceVM: 100, TargetVM: 200, SourceImage: "/dev/pve/known-snapshot", Address: "target:7443"}
	s := &server{path: filepath.Join(t.TempDir(), "jobs.json"), jobs: map[string]*job{
		p.ID: {ID: p.ID, Generation: id, Profile: &p},
	}, profiles: map[string]Profile{p.ID: p}}
	if err := s.automate(p.ID); err != nil {
		t.Fatal(err)
	}
	j := s.jobs[p.ID]
	if !j.Profile.Managed || j.Captures.Base.Path != p.SourceImage || j.Captures.Base.Generation != id || j.Captures.Base.Name != "" {
		t.Fatalf("manual baseline identity changed: %+v", j.Captures.Base)
	}
	if err := validateProfile(*j.Profile); err != nil {
		t.Fatal(err)
	}
}

func TestCaptureCleanupRejectsUnownedSnapshot(t *testing.T) {
	deleted := false
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "DELETE" {
			deleted = true
		}
		if strings.HasSuffix(r.URL.Path, "/snapshot") {
			_, _ = w.Write([]byte(`{"data":[{"name":"repl0123456789abcdef"}]}`))
		} else {
			_, _ = w.Write([]byte(`{"data":{"description":"Other operator's snapshot"}}`))
		}
	}))
	defer node.Close()
	s := &server{source: &proxmox{endpoint: Endpoint{URL: node.URL, Node: "source"}, client: node.Client()}}
	err := s.removeCapture(context.Background(), credentials{}, Profile{ID: "vm100", SourceVM: 100}, capture{Name: "repl0123456789abcdef"})
	if err == nil || deleted {
		t.Fatalf("unowned snapshot was not protected: deleted=%v err=%v", deleted, err)
	}
}
