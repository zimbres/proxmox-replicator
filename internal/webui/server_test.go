package webui

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNativeLoginIssuesOpaqueCookieAndRendersControls(t *testing.T) {
	var seen bool
	pve := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api2/json/access/ticket" || r.Method != "POST" {
			t.Errorf("unexpected native authentication request %s", r.URL)
			http.NotFound(w, r)
			return
		}
		seen = r.FormValue("username") == "operator@pam" && r.FormValue("password") == "test-only"
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]string{
			"username": "operator@pam", "ticket": "PVE:private-ticket", "CSRFPreventionToken": "private-token",
		}})
	}))
	defer pve.Close()
	s := &server{
		source: &proxmox{endpoint: Endpoint{URL: pve.URL}, client: pve.Client()},
		origin: "https://ui.test", operators: map[string]bool{"operator@pam": true},
		profiles: map[string]Profile{"daily": {ID: "daily", SourceVM: 100, TargetVM: 200, TestVM: 201}},
		jobs:     map[string]*job{"daily": {ID: "daily", Status: "Committed"}},
		sessions: map[string]session{}, attempts: map[string]time.Time{},
	}
	signIn := httptest.NewRecorder()
	s.ServeHTTP(signIn, httptest.NewRequest(http.MethodGet, "https://ui.test/", nil))
	if policy := signIn.Header().Get("Referrer-Policy"); policy != "same-origin" {
		t.Fatalf("login document must preserve the origin on its same-origin form POST; got %q", policy)
	}

	form := url.Values{"username": {"operator@pam"}, "password": {"test-only"}}
	login := httptest.NewRequest("POST", "https://ui.test/login", strings.NewReader(form.Encode()))
	login.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	login.Header.Set("Origin", "https://ui.test")
	response := httptest.NewRecorder()
	s.ServeHTTP(response, login)
	if !seen || response.Code != 303 {
		t.Fatalf("login result: %v %d", seen, response.Code)
	}
	cookies := response.Result().Cookies()
	if len(cookies) != 1 || !cookies[0].Secure || !cookies[0].HttpOnly || cookies[0].Value == "PVE:private-ticket" {
		t.Fatal("native ticket was not isolated behind a secure UI session")
	}
	view := httptest.NewRequest("GET", "https://ui.test/", nil)
	view.AddCookie(cookies[0])
	dashboard := httptest.NewRecorder()
	s.ServeHTTP(dashboard, view)
	for _, destination := range []string{"Run isolated test", "Shut down source and fail over", "Operation log", "Check status"} {
		if !strings.Contains(dashboard.Body.String(), destination) {
			t.Errorf("missing %q", destination)
		}
	}
	if strings.Contains(dashboard.Body.String(), "private-ticket") {
		t.Fatal("native ticket leaked into the browser")
	}

	foreign := httptest.NewRequest("POST", "https://ui.test/action", nil)
	foreign.AddCookie(cookies[0])
	foreign.Header.Set("Origin", "https://other.test")
	rejection := httptest.NewRecorder()
	s.ServeHTTP(rejection, foreign)
	if rejection.Code != 403 {
		t.Fatal("accepted a cross-origin mutation")
	}
}

func TestIsolationChangesAndRechecksEveryInterface(t *testing.T) {
	changed := false
	pve := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PUT" {
			_ = r.ParseForm()
			changed = r.Form.Get("digest") == "config-a" &&
				r.Form.Get("net0") == "virtio=12:34:56:78:90:ab,bridge=vmbr0,link_down=1" &&
				r.Form.Get("net1") == "bridge=vmbr1,link_down=1"
			_, _ = w.Write([]byte(`{"data":null}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":{"net0":"virtio=12:34:56:78:90:ab,bridge=vmbr0,link_down=1","net1":"bridge=vmbr1,link_down=1"}}`))
	}))
	defer pve.Close()
	s := &server{target: &proxmox{endpoint: Endpoint{URL: pve.URL, Node: "test"}, client: pve.Client()}}
	var config map[string]json.RawMessage
	if err := json.Unmarshal([]byte(`{"digest":"config-a","net0":"virtio=12:34:56:78:90:ab,bridge=vmbr0","net1":"bridge=vmbr1,link_down=0"}`), &config); err != nil {
		t.Fatal(err)
	}
	if err := s.isolate(context.Background(), 201, config, func(string) {}); err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("interfaces were not changed together")
	}
	config["hostpci0"] = json.RawMessage(`"0000:01:00.0"`)
	if err := s.isolate(context.Background(), 201, config, func(string) {}); err == nil {
		t.Fatal("accepted a test guest with a passthrough device")
	}
}

func TestFailoverCannotStartTargetUnlessSourceStops(t *testing.T) {
	for _, tc := range []struct {
		name, exitStatus, sourceAfterShutdown, wantError string
		pollFails, resumesReplication                    bool
	}{
		{"shutdown timeout with source running", "VM quit/powerdown failed - got timeout", "running", "got timeout", false, true},
		{"shutdown timeout with source stopped", "VM quit/powerdown failed - got timeout", "stopped", "got timeout", false, false},
		{"shutdown task status unknown", "", "running", "500", true, false},
		{"shutdown reported success with source running", "OK", "running", "shutdown could not be confirmed", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			generation := strings.Repeat("a", 64)
			var targetStart atomic.Bool
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/config"):
					_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"description": "replica-generation: " + generation, "digest": "ready", "sata0": "local-lvm:vm-200-disk-0"}})
				case strings.HasSuffix(r.URL.Path, "/access/permissions"):
					_, _ = w.Write([]byte(`{"data":{"/":{"Sys.Audit":1}}}`))
				case strings.HasSuffix(r.URL.Path, "/pending"), strings.HasSuffix(r.URL.Path, "/ha/resources"):
					_, _ = w.Write([]byte(`{"data":[]}`))
				case strings.HasSuffix(r.URL.Path, "/status/current"):
					_, _ = w.Write([]byte(`{"data":{"status":"stopped"}}`))
				default:
					targetStart.Store(true)
					http.Error(w, "unexpected target mutation", 500)
				}
			}))
			defer target.Close()
			var shutdown atomic.Bool
			source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/access/permissions"):
					_, _ = w.Write([]byte(`{"data":{"/":{"Sys.Audit":1}}}`))
				case strings.HasSuffix(r.URL.Path, "/ha/resources"):
					_, _ = w.Write([]byte(`{"data":[]}`))
				case strings.HasSuffix(r.URL.Path, "/config"):
					_, _ = w.Write([]byte(`{"data":{"onboot":0}}`))
				case strings.HasSuffix(r.URL.Path, "/status/current"):
					state := "running"
					if shutdown.Load() {
						state = tc.sourceAfterShutdown
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]string{"status": state}})
				case strings.HasSuffix(r.URL.Path, "/status/shutdown"):
					shutdown.Store(true)
					_, _ = w.Write([]byte(`{"data":"UPID:source:shutdown:"}`))
				case strings.Contains(r.URL.Path, "/tasks/"):
					if tc.pollFails {
						http.Error(w, "task unavailable", http.StatusInternalServerError)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]string{"status": "stopped", "exitstatus": tc.exitStatus}})
				default:
					t.Errorf("unexpected request %s", r.URL)
					http.NotFound(w, r)
				}
			}))
			defer source.Close()
			s := &server{
				source: &proxmox{endpoint: Endpoint{URL: source.URL, Node: "source"}, client: source.Client()},
				target: &proxmox{endpoint: Endpoint{URL: target.URL, Node: "target"}, client: target.Client()},
			}
			armed := false
			err := s.recovery(context.Background(), credentials{}, Profile{SourceVM: 100, TargetVM: 200}, false, generation, func(string) {}, func() error { armed = true; return nil })
			if err == nil || !strings.Contains(err.Error(), tc.wantError) || !shutdown.Load() || !armed || targetStart.Load() {
				t.Fatalf("unexpected failover result: armed=%v shutdown=%v targetStart=%v err=%v", armed, shutdown.Load(), targetStart.Load(), err)
			}
			var aborted *failoverAborted
			if resumable := errors.As(err, &aborted); resumable != tc.resumesReplication {
				t.Fatalf("resumable = %v, want %v", resumable, tc.resumesReplication)
			}
		})
	}
}

func TestPendingNetworkChangeBlocksRecovery(t *testing.T) {
	pve := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":[{"key":"net0","value":"link_down=1","pending":"link_down=0"}]}`))
	}))
	defer pve.Close()
	node := proxmox{endpoint: Endpoint{URL: pve.URL, Node: "target"}, client: pve.Client()}
	if err := node.noPending(context.Background(), credentials{}, 201); err == nil {
		t.Fatal("accepted a pending boot-time NIC change")
	}
}
