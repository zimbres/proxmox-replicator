package webui

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestDeleteAndRestorePreserveCaptureAndCommittedHead(t *testing.T) {
	p := Profile{ID: "vm100", SourceVM: 100, TargetVM: 200, Managed: true, Address: "target"}
	base := capture{Name: "repl0123456789abcdef", Path: "/dev/pve/base", Generation: "generation"}
	s := &server{path: filepath.Join(t.TempDir(), "web-jobs.json"), profiles: map[string]Profile{p.ID: p},
		jobs: map[string]*job{p.ID: {ID: p.ID, Profile: &p, Status: "Committed", Generation: base.Generation,
			Captures: captureState{Base: base}}}}
	if err := s.setDeleted(p.ID, "wrong", true, "root@pam"); err == nil {
		t.Fatal("accepted wrong confirmation")
	}
	s.jobs[p.ID].Running = "sync"
	if err := s.setDeleted(p.ID, p.ID, true, "root@pam"); err == nil {
		t.Fatal("deleted an active job")
	}
	s.jobs[p.ID].Running = ""
	if err := s.setDeleted(p.ID, p.ID, true, "root@pam"); err != nil {
		t.Fatal(err)
	}
	if err := s.start(p.ID, "refresh", "", "", credentials{}); err == nil {
		t.Fatal("deleted job accepted an action")
	}
	data, err := os.ReadFile(s.path)
	if err != nil {
		t.Fatal(err)
	}
	var saved map[string]*job
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	j := saved[p.ID]
	if !j.Deleted || j.Captures.Base != base || j.Generation != base.Generation {
		t.Fatalf("recovery lineage changed: %+v", j)
	}
	s.jobs = saved
	if err := s.setDeleted(p.ID, "", false, "root@pam"); err != nil {
		t.Fatal(err)
	}
	if s.jobs[p.ID].Deleted || s.jobs[p.ID].Status != "Committed" || s.jobs[p.ID].Captures.Base != base {
		t.Fatalf("restored job differs: %+v", s.jobs[p.ID])
	}
}
