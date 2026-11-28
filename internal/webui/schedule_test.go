package webui

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestReplicationSchedulePersistsAndCanBeDisabled(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("catalog directory sync requires Linux")
	}
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("path") != "/vms/100" {
			t.Errorf("unexpected permission request %s", r.URL)
		}
		if cookie, err := r.Cookie("PVEAuthCookie"); err != nil || cookie.Value != "operator-ticket" {
			t.Error("permission check did not use the operator's ticket")
		}
		_, _ = w.Write([]byte(`{"data":{"/vms/100":{"VM.Audit":1,"VM.Snapshot":0}}}`))
	}))
	defer source.Close()
	s := &server{
		path: filepath.Join(t.TempDir(), "web-jobs.json"), scheduleToken: "source-token",
		source: &proxmox{endpoint: Endpoint{URL: source.URL}, client: source.Client()},
		jobs:   map[string]*job{"job": {ID: "job"}}, profiles: map[string]Profile{"job": {SourceVM: 100, Managed: true}},
	}
	auth := credentials{User: "operator", Ticket: "operator-ticket"}
	before := time.Now()
	if err := s.setSchedule(context.Background(), "job", "15", auth); err != nil {
		t.Fatal(err)
	}
	readJob := func() *job {
		t.Helper()
		data, err := os.ReadFile(s.path)
		if err != nil {
			t.Fatal(err)
		}
		var saved map[string]*job
		if err := json.Unmarshal(data, &saved); err != nil {
			t.Fatal(err)
		}
		return saved["job"]
	}
	saved := readJob()
	if saved.ScheduleMinutes != 15 || saved.NextRun < before.Add(15*time.Minute).Unix() {
		t.Fatalf("unexpected saved schedule: %+v", saved)
	}
	if err := s.setSchedule(context.Background(), "job", "0", auth); err != nil {
		t.Fatal(err)
	}
	if saved := readJob(); saved.ScheduleMinutes != 0 || saved.NextRun != 0 {
		t.Fatalf("schedule was not cleared: %+v", saved)
	}
}

func TestSchedulerWaitsForCommittedBaselineAndIdleConsole(t *testing.T) {
	now := time.Unix(1800000000, 0)
	j := &job{ID: "job", ScheduleMinutes: 15, NextRun: now.Unix() - 60}
	other := &job{ID: "other"}
	s := &server{jobs: map[string]*job{j.ID: j, other.ID: other}, profiles: map[string]Profile{j.ID: {Managed: true}}}
	if s.dueReplication(now) != nil {
		t.Fatal("scheduler selected a job before its first commit")
	}
	j.Captures.Base.Generation = "committed"
	j.Blocked = true
	if s.dueReplication(now) != nil {
		t.Fatal("scheduler selected a blocked job")
	}
	j.Blocked = false
	other.Running = "sync"
	if s.dueReplication(now) != nil {
		t.Fatal("scheduler overlapped another operation")
	}
	other.Running = ""
	if s.dueReplication(now) != j {
		t.Fatal("scheduler did not select the eligible due job")
	}
	j.NextRun = now.Unix() + 60
	if s.dueReplication(now) != nil {
		t.Fatal("scheduler started a job before its due time")
	}
}
