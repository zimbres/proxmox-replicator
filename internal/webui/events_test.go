package webui

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLiveEventsPublishChanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s := &server{ctx: ctx, jobs: map[string]*job{"example": {ID: "example", Status: "Configured"}},
		sessions: map[string]session{"test": {Auth: credentials{User: "admin@pam"}, Expires: time.Now().Add(time.Minute)}}}
	web := httptest.NewServer(s)
	defer web.Close()
	request, err := http.NewRequestWithContext(ctx, "GET", web.URL+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.AddCookie(&http.Cookie{Name: cookieName, Value: "test"})
	response, err := web.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != 200 || response.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("stream HTTP %d", response.StatusCode)
	}
	scanner := bufio.NewScanner(response.Body)
	next := func(expected string) {
		t.Helper()
		for scanner.Scan() {
			if strings.HasPrefix(scanner.Text(), "data: ") {
				if !strings.Contains(scanner.Text(), expected) {
					t.Fatalf("unexpected event %s", scanner.Text())
				}
				return
			}
		}
		t.Fatalf("no status update: %v", scanner.Err())
	}
	next("Configured")
	s.mu.Lock()
	s.jobs["example"].Status = "Committed"
	appendLog(s.jobs["example"], "Transfer completed")
	s.signal()
	s.mu.Unlock()
	next("Transfer completed")
	cancel()
}

func TestCreateAndEditSettingsPersist(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "image.raw")
	if err := os.WriteFile(file, []byte{1}, 0600); err != nil {
		t.Fatal(err)
	}
	s := &server{
		ctx: context.Background(), path: filepath.Join(root, "jobs.json"), snapshotDir: root,
		receiver: Receiver{Address: "pve-target:7443"}, jobs: map[string]*job{}, profiles: map[string]Profile{},
	}
	form := url.Values{"id": {"example"}, "source_vm": {"100"}, "target_vm": {"200"}, "source_image": {file}}
	if err := s.updateProfile(form, false); err != nil {
		t.Fatal(err)
	}
	form.Set("test_vm", "201")
	if err := s.updateProfile(form, true); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(s.path)
	if err != nil || !strings.Contains(string(data), `"TestVM":201`) {
		t.Fatalf("settings were not persisted: %v", err)
	}
	form.Set("target_vm", "999")
	if err := s.updateProfile(form, true); err == nil {
		t.Fatal("accepted change of an enrolled recovery VM identity")
	}
}
