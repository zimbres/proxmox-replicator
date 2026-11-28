package webui

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"proxmox-replicator/internal/replica"
	"proxmox-replicator/internal/transport"
)

//go:embed page.html style.css live.js
var assets embed.FS
var page = template.Must(template.ParseFS(assets, "page.html"))
var name = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")

const cookieName = "__Host-repl-session"

type Profile struct {
	ReceiverEnrollment bool
	AgentRecovery      bool
	Provision          bool
	Managed            bool
	ThinDelta          string
	OldThinID          uint64
	NewThinID          uint64
	ID                 string
	SourceVM           int
	TargetVM           int
	TestVM             int
	Address            string
	CA                 string
	Certificate        string
	Key                string
	PeerName           string
	SourceImage        string
	BaseImage          string
	BaseID             string
}

type Config struct {
	ReceiverEnrollment  bool
	RecoveryCertificate string
	RecoveryKey         string
	AgentRecovery       bool
	Receiver            Receiver
	SnapshotDirectory   string
	PublicURL           string
	Source              Endpoint
	Target              Endpoint
	Operators           []string
	Profiles            []Profile
}

type entry struct {
	At   string
	Text string
}

type job struct {
	Purge           *purgeProgress `json:",omitempty"`
	Deleted         bool           `json:",omitempty"`
	Captures        captureState
	Profile         *Profile `json:",omitempty"`
	ID              string
	Status          string
	Generation      string
	Logs            []entry
	Running         string
	Blocked         bool
	FailedOver      bool  `json:",omitempty"`
	ScheduleMinutes int   `json:",omitempty"`
	NextRun         int64 `json:",omitempty"`
}

type session struct {
	Auth    credentials
	CSRF    string
	Expires time.Time
}

type server struct {
	receiverEnrollment  bool
	recoveryCertificate string
	recoveryKey         string
	agentRecovery       bool
	bootstrap           map[string]bool
	receiver            Receiver
	snapshotDir         string
	changed             chan struct{}
	source, target      *proxmox
	profiles            map[string]Profile
	operators           map[string]bool
	origin, path, exe   string
	mu                  sync.Mutex
	jobs                map[string]*job
	sessions            map[string]session
	attempts            map[string]time.Time
	ctx                 context.Context
	workers             sync.WaitGroup
	scheduleToken       string
}

func Serve(ctx context.Context, listen, cert, key, configPath, stateDir string) error {
	// The existing store lock prevents two processes from controlling the same state.
	guard, err := replica.Open(stateDir)
	if err != nil {
		return err
	}
	defer guard.Close()
	s, err := open(ctx, configPath, stateDir)
	if err != nil {
		return err
	}
	httpServer := &http.Server{
		Addr: listen, Handler: s, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 32 << 10,
	}
	stop := make(chan struct{})
	scheduleCtx, stopSchedule := context.WithCancel(ctx)
	scheduleDone := make(chan struct{})
	go func() {
		defer close(scheduleDone)
		s.runSchedule(scheduleCtx)
	}()
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		select {
		case <-ctx.Done():
			timeout, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = httpServer.Shutdown(timeout)
			_ = httpServer.Close()
		case <-stop:
		}
	}()
	err = httpServer.ListenAndServeTLS(cert, key)
	stopSchedule()
	<-scheduleDone
	close(stop)
	<-shutdownDone
	s.workers.Wait()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func open(ctx context.Context, configPath, stateDir string) (*server, error) {
	file, err := os.Open(configPath)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var cfg Config
	parser := json.NewDecoder(io.LimitReader(file, 1<<20))
	parser.DisallowUnknownFields()
	if err := parser.Decode(&cfg); err != nil {
		return nil, err
	}
	origin, err := url.Parse(cfg.PublicURL)
	if err != nil || origin.Scheme != "https" || origin.Host == "" || origin.User != nil ||
		origin.Path != "" || origin.RawQuery != "" || origin.Fragment != "" || len(cfg.Operators) == 0 ||
		cfg.Target.TokenFile == "" ||
		strings.EqualFold(strings.TrimRight(cfg.Source.URL, "/"), strings.TrimRight(cfg.Target.URL, "/")) {
		return nil, fmt.Errorf("configure an HTTPS public origin, explicit operators, and distinct source and target endpoints")
	}
	source, err := connect(cfg.Source)
	if err != nil {
		return nil, err
	}
	target, err := connect(cfg.Target)
	if err != nil {
		return nil, err
	}
	executable, err := os.Executable()
	if err != nil {
		return nil, err
	}
	s := &server{source: source, target: target, exe: executable, origin: cfg.PublicURL,
		path: filepath.Join(stateDir, "web-jobs.json"), profiles: map[string]Profile{},
		operators: map[string]bool{}, jobs: map[string]*job{}, sessions: map[string]session{},
		attempts: map[string]time.Time{}, ctx: ctx}
	s.scheduleToken, source.token = source.token, ""
	s.receiver = cfg.Receiver
	s.agentRecovery = cfg.AgentRecovery
	s.receiverEnrollment = cfg.ReceiverEnrollment
	if cfg.ReceiverEnrollment && !cfg.AgentRecovery {
		return nil, fmt.Errorf("receiver enrollment requires managed recovery")
	}
	s.recoveryCertificate, s.recoveryKey = cfg.RecoveryCertificate, cfg.RecoveryKey
	if cfg.AgentRecovery && (s.recoveryCertificate == "" || s.recoveryKey == "") {
		return nil, fmt.Errorf("managed recovery requires a separate recovery client certificate and key")
	}
	if s.receiver.Address == "" && len(cfg.Profiles) > 0 {
		p := cfg.Profiles[0]
		s.receiver = Receiver{p.Address, p.CA, p.Certificate, p.Key, p.PeerName}
	}
	if cfg.SnapshotDirectory != "" {
		if !filepath.IsAbs(cfg.SnapshotDirectory) {
			return nil, fmt.Errorf("snapshot directory must be absolute")
		}
		s.snapshotDir, err = filepath.EvalSymlinks(cfg.SnapshotDirectory)
		if err != nil {
			return nil, err
		}
	}
	s.bootstrap = make(map[string]bool)
	seenSource, seenTarget := map[int]bool{}, map[int]bool{}
	for _, user := range cfg.Operators {
		if user == "" || !strings.Contains(user, "@") {
			return nil, fmt.Errorf("operator must use user@realm")
		}
		s.operators[user] = true
	}
	for _, p := range cfg.Profiles {
		if !name.MatchString(p.ID) {
			return nil, fmt.Errorf("invalid replication ID")
		}
		if _, err := os.Stat(s.purgedProfilePath(p.ID)); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		s.bootstrap[p.ID] = true
		if !name.MatchString(p.ID) || s.profiles[p.ID].ID != "" || p.SourceVM < 100 || p.TargetVM < 100 ||
			p.TestVM != 0 && (p.TestVM < 100 || p.TestVM == p.TargetVM) || seenSource[p.SourceVM] ||
			seenTarget[p.TargetVM] || p.TestVM != 0 && seenTarget[p.TestVM] || p.Address == "" || p.SourceImage == "" ||
			(p.BaseImage == "") != (p.BaseID == "") || p.BaseID != "" && !generationID.MatchString(p.BaseID) {
			return nil, fmt.Errorf("invalid or overlapping replication profile %q", p.ID)
		}
		s.profiles[p.ID] = p
		seenSource[p.SourceVM] = true
		seenTarget[p.TargetVM] = true
		if p.TestVM != 0 {
			seenTarget[p.TestVM] = true
		}
	}
	data, err := os.ReadFile(s.path)
	if err == nil {
		if err := json.Unmarshal(data, &s.jobs); err != nil {
			return nil, err
		}
		if s.jobs == nil {
			return nil, fmt.Errorf("invalid job catalog")
		}
		recovered := false
		for id, j := range s.jobs {
			if j != nil && j.Profile != nil {
				if j.Profile.ID != id {
					return nil, fmt.Errorf("saved profile ID mismatch")
				}
				if err := validateProfile(*j.Profile); err != nil {
					return nil, err
				}
				s.profiles[id] = *j.Profile
			}
			if j == nil || id != j.ID || s.profiles[id].ID == "" {
				return nil, fmt.Errorf("missing configured profile for saved job %q", id)
			}
			if j.Profile == nil {
				profile := s.profiles[id]
				j.Profile = &profile
				recovered = true
			}
			if j.Blocked && j.Profile.AgentRecovery && !j.FailedOver {
				for i := len(j.Logs) - 1; i >= 0; i-- {
					if j.Logs[i].Text == "Failed back" {
						break
					}
					if j.Logs[i].Text == "Failed over" {
						j.FailedOver = true
						recovered = true
						break
					}
				}
			}
			if j.Running != "" {
				if j.Running == "failover" || j.Running == "failback" {
					j.Blocked = true
				}
				j.Status = "Interrupted"
				j.Running = ""
				appendLog(j, "Server restarted during an operation. Check source and target before retrying.")
				recovered = true
			}
		}
		if recovered {
			if err := s.save(); err != nil {
				return nil, err
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err := validateMappings(s.profiles); err != nil {
		return nil, err
	}
	return s, nil
}

func randomToken() (string, error) {
	var bytes [32]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes[:]), nil
}

func (s *server) head(ctx context.Context, p Profile) (string, error) {
	tls, err := transport.TLS(p.Certificate, p.Key, p.CA, p.PeerName, false)
	if err != nil {
		return "", err
	}
	client, err := transport.Dial(p.Address, tls)
	if err != nil {
		return "", err
	}
	defer client.Close()
	bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return client.Head(bounded, p.ID)
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'self'; script-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
	w.Header().Set("Referrer-Policy", "same-origin")
	if r.Method == "GET" && (r.URL.Path == "/style.css" || r.URL.Path == "/live.js") {
		data, _ := assets.ReadFile(strings.TrimPrefix(r.URL.Path, "/"))
		media := "text/css; charset=utf-8"
		if r.URL.Path == "/live.js" {
			media = "text/javascript; charset=utf-8"
		}
		w.Header().Set("Content-Type", media)
		_, _ = w.Write(data)
		return
	}
	if r.Method == "POST" {
		if r.Header.Get("Origin") != s.origin {
			http.Error(w, "Unexpected request origin", 403)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
		if err := r.ParseForm(); err != nil {
			http.Error(w, "Invalid request", 400)
			return
		}
	}
	if r.Method == "POST" && r.URL.Path == "/login" {
		s.login(w, r)
		return
	}
	if r.Method != "GET" && r.Method != "POST" {
		http.Error(w, "Method not allowed", 405)
		return
	}
	sess, key := s.session(r)
	if r.Method == "GET" && r.URL.Path == "/" {
		s.render(w, sess, "")
		return
	}
	if sess.Auth.User == "" {
		http.Error(w, "Sign in first", 401)
		return
	}
	if r.Method == "GET" && r.URL.Path == "/events" {
		s.events(w, r, key)
		return
	}
	if r.Method != "POST" {
		http.NotFound(w, r)
		return
	}
	if subtle.ConstantTimeCompare([]byte(r.PostForm.Get("csrf")), []byte(sess.CSRF)) != 1 {
		http.Error(w, "Invalid request token", 403)
		return
	}
	var err error
	id := r.PostForm.Get("id")
	switch r.URL.Path {
	case "/logout":
		s.mu.Lock()
		delete(s.sessions, key)
		s.signal()
		s.mu.Unlock()
		http.SetCookie(w, &http.Cookie{Name: cookieName, Value: "", Path: "/", MaxAge: -1, Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode})
	case "/create":
		if r.PostForm.Get("mode") == "automatic" {
			err = s.createManaged(r.Context(), r.PostForm, sess.Auth)
		} else if r.PostForm.Get("source_vm") == "" {
			err = s.create(id)
		} else {
			err = s.updateProfile(r.PostForm, false)
		}
	case "/edit":
		err = s.updateProfile(r.PostForm, true)
	case "/delete":
		err = s.startPurge(id, r.PostForm.Get("confirm"), r.PostForm.Get("ack"), sess.Auth)
	case "/restore":
		err = s.setDeleted(id, "", false, sess.Auth.User)
	case "/automate":
		err = s.automate(id)
	case "/schedule":
		err = s.setSchedule(r.Context(), id, r.PostForm.Get("minutes"), sess.Auth)
	case "/action":
		err = s.start(id, r.PostForm.Get("action"), r.PostForm.Get("confirm"), r.PostForm.Get("ack"), sess.Auth)
	default:
		http.NotFound(w, r)
		return
	}
	if r.URL.Path == "/action" && r.Header.Get("Accept") == "application/json" {
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		} else {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte("{}"))
		}
		return
	}
	if err != nil {
		s.render(w, sess, err.Error())
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (s *server) session(r *http.Request) (session, string) {
	cookie, err := r.Cookie(cookieName)
	if err != nil {
		return session{}, ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	value := s.sessions[cookie.Value]
	if time.Now().After(value.Expires) {
		delete(s.sessions, cookie.Value)
		return session{}, ""
	}
	return value, cookie.Value
}

func (s *server) login(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		ip = r.RemoteAddr
	}
	s.mu.Lock()
	for key, expiry := range s.attempts {
		if now.After(expiry) {
			delete(s.attempts, key)
		}
	}
	if now.Before(s.attempts[ip]) || len(s.attempts) >= 2048 {
		s.mu.Unlock()
		http.Error(w, "Wait briefly before trying again", 429)
		return
	}
	s.attempts[ip] = now.Add(2 * time.Second)
	s.mu.Unlock()
	user := strings.TrimSpace(r.PostForm.Get("username"))
	password := r.PostForm.Get("password")
	if !s.operators[user] || password == "" {
		s.render(w, session{}, "Sign in failed. Check the account, realm, and operator access.")
		return
	}
	auth, err := s.source.login(r.Context(), user, password)
	if err != nil {
		s.render(w, session{}, "Proxmox sign-in failed or requires an additional factor.")
		return
	}
	key, err := randomToken()
	if err != nil {
		http.Error(w, "Session unavailable", 500)
		return
	}
	csrf, err := randomToken()
	if err != nil {
		http.Error(w, "Session unavailable", 500)
		return
	}
	s.mu.Lock()
	for id, value := range s.sessions {
		if now.After(value.Expires) {
			delete(s.sessions, id)
		}
	}
	if len(s.sessions) >= 512 {
		s.mu.Unlock()
		http.Error(w, "Session capacity reached", 503)
		return
	}
	if old, err := r.Cookie(cookieName); err == nil {
		delete(s.sessions, old.Value)
	}
	s.sessions[key] = session{Auth: auth, CSRF: csrf, Expires: now.Add(time.Hour)}
	s.mu.Unlock()
	http.SetCookie(w, &http.Cookie{Name: cookieName, Value: key, Path: "/", MaxAge: 3600, Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode})
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (s *server) create(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.profiles[id].ID == "" || s.jobs[id] != nil {
		return fmt.Errorf("select an unused replication profile")
	}
	profile := s.profiles[id]
	s.jobs[id] = &job{ID: id, Status: "Configured", Profile: &profile}
	appendLog(s.jobs[id], "Replication configured")
	if err := s.save(); err != nil {
		delete(s.jobs, id)
		return fmt.Errorf("could not save replication")
	}
	return nil
}

func (s *server) setDeleted(id, confirmation string, deleted bool, user string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.jobs[id]
	if current == nil || current.Running != "" || current.Purge != nil {
		return fmt.Errorf("replication is unavailable or an operation is running")
	}
	if deleted && confirmation != id {
		return fmt.Errorf("enter the replication ID to confirm deletion")
	}
	if current.Deleted == deleted {
		return nil
	}
	changed := *current
	changed.Logs = append([]entry(nil), current.Logs...)
	changed.Deleted = deleted
	action := "Restored"
	if deleted {
		action = "Deleted"
	}
	appendLog(&changed, fmt.Sprintf("%s from the active list by %s", action, user))
	s.jobs[id] = &changed
	if err := s.save(); err != nil {
		s.jobs[id] = current
		return fmt.Errorf("could not save replication lifecycle change: %w", err)
	}
	return nil
}

func (s *server) start(id, action, confirm, acknowledgement string, auth credentials) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.startLocked(id, action, confirm, acknowledgement, auth, time.Now())
}

func (s *server) startLocked(id, action, confirm, acknowledgement string, auth credentials, now time.Time) error {
	j, p := s.jobs[id], s.profiles[id]
	if j == nil || j.Deleted || j.Purge != nil || j.Running != "" {
		return fmt.Errorf("replication is unavailable or already running")
	}
	switch action {
	case "failback":
		if !p.AgentRecovery || !j.Blocked || !j.FailedOver {
			return fmt.Errorf("failback requires a completed receiver-managed failover")
		}
		if confirm != id || acknowledgement != "discard-destination-writes" {
			return fmt.Errorf("confirm the replication ID and that destination writes will be discarded")
		}
	case "refresh", "stop-test":
		if action == "stop-test" && p.TestVM == 0 {
			return fmt.Errorf("no test VM configured")
		}
	case "sync", "test", "failover", "provision":
		if action == "provision" && !p.Provision {
			return fmt.Errorf("this job does not provision its destination")
		}
		if j.Blocked {
			return fmt.Errorf("replication requires operator reconciliation after failover")
		}
		if action == "failover" && (confirm != id || acknowledgement != "confirmed") {
			return fmt.Errorf("confirm the replication ID, recovery-point age, and source restart inhibition")
		}
		if action == "test" && p.TestVM == 0 && !p.AgentRecovery {
			return fmt.Errorf("no test VM configured")
		}
	default:
		return fmt.Errorf("unrecognized action")
	}
	previous := j.Status
	previousRun := j.NextRun
	j.Status = "In progress"
	j.Running = action
	if action == "sync" && j.ScheduleMinutes > 0 {
		j.NextRun = now.Add(time.Duration(j.ScheduleMinutes) * time.Minute).Unix()
	}
	if err := s.save(); err != nil {
		j.Running = ""
		j.Status = previous
		j.NextRun = previousRun
		return fmt.Errorf("could not journal operation")
	}
	s.workers.Add(1)
	go s.execute(p, action, auth)
	return nil
}

func appendLog(j *job, message string) {
	if len(message) > 2048 {
		message = message[:2048]
	}
	j.Logs = append(j.Logs, entry{At: time.Now().UTC().Format(time.RFC3339), Text: message})
	if len(j.Logs) > 100 {
		j.Logs = append([]entry(nil), j.Logs[len(j.Logs)-100:]...)
	}
}

func (s *server) save() error {
	data, err := json.Marshal(s.jobs)
	if err != nil {
		return err
	}
	if err := writeCatalogFile(s.path, data); err != nil {
		return err
	}
	s.signal()
	return nil
}

func writeCatalogFile(path string, data []byte) error {
	directory := filepath.Dir(path)
	temp, err := os.CreateTemp(directory, ".web-jobs-")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	defer temp.Close()
	if _, err := temp.Write(data); err != nil {
		return err
	}
	if err := temp.Sync(); err != nil {
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	if err := os.Rename(temp.Name(), path); err != nil {
		return err
	}
	dir, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return err
	}
	return nil
}

func (s *server) signal() {
	if s.changed != nil {
		close(s.changed)
	}
	s.changed = make(chan struct{})
}

func (s *server) execute(p Profile, action string, auth credentials) {
	defer s.workers.Done()
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Minute)
	defer cancel()
	log := func(message string) {
		s.mu.Lock()
		defer s.mu.Unlock()
		appendLog(s.jobs[p.ID], message)
		if err := s.save(); err != nil {
			fmt.Fprintln(os.Stderr, "UI journal write:", err)
		}
	}
	log(fmt.Sprintf("%s requested by %s", action, auth.User))
	var head string
	var err error
	switch action {
	case "provision":
		err = s.provision(ctx, auth, p)
	case "sync":
		if p.Provision && auth.apiToken == "" {
			if err = s.provision(ctx, auth, p); err != nil {
				break
			}
		}
		if p.Managed {
			head, err = s.managedSync(ctx, auth, p, log)
			break
		}
		if _, err = s.source.config(ctx, auth, p.SourceVM); err != nil {
			break
		}
		args := []string{"sync", "-target", p.Address, "-relationship", p.ID, "-source", p.SourceImage,
			"-ca", p.CA, "-cert", p.Certificate, "-key", p.Key, "-peer-name", p.PeerName}
		if p.ThinDelta != "" {
			args = append(args, "-thin-delta", p.ThinDelta, "-base-id", p.BaseID,
				"-old-thin-id", strconv.FormatUint(p.OldThinID, 10), "-new-thin-id", strconv.FormatUint(p.NewThinID, 10))
		} else if p.BaseID != "" {
			args = append(args, "-base", p.BaseImage, "-base-id", p.BaseID)
		}
		if err = s.validateInputs(p); err != nil {
			break
		}
		output, runErr := exec.CommandContext(ctx, s.exe, args...).CombinedOutput()
		if runErr != nil {
			err = fmt.Errorf("transfer failed: %s", strings.TrimSpace(string(output)))
		} else {
			head = strings.TrimSpace(string(output))
			if !generationID.MatchString(head) {
				err = fmt.Errorf("transfer returned an invalid generation ID")
			}
		}
	case "test", "failover":
		timeout := 3 * time.Minute
		if action == "test" && p.AgentRecovery {
			timeout = 8 * time.Minute
		}
		ctx, bound := context.WithTimeout(ctx, timeout)
		defer bound()
		head, err = s.head(ctx, p)
		if err == nil {
			err = s.recovery(ctx, auth, p, action == "test", head, log, func() error {
				s.mu.Lock()
				defer s.mu.Unlock()
				s.jobs[p.ID].Blocked = true
				return s.save()
			})
		}
	case "failback":
		ctx, bound := context.WithTimeout(ctx, 8*time.Minute)
		defer bound()
		s.mu.Lock()
		head = s.jobs[p.ID].Generation
		s.mu.Unlock()
		err = s.failback(ctx, auth, p, head, log)
	case "stop-test":
		ctx, bound := context.WithTimeout(ctx, 2*time.Minute)
		defer bound()
		err = s.target.task(ctx, credentials{}, s.target.vm(p.TestVM)+"/status/shutdown", url.Values{"timeout": {"90"}})
	case "refresh":
		head, err = s.head(ctx, p)
		if err == nil {
			var state string
			state, err = s.source.state(ctx, auth, p.SourceVM)
			if err == nil {
				log("Source VM is " + state)
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[p.ID]
	wasFailedOver := j.FailedOver
	j.Running = ""
	managedTest := action == "test" && p.AgentRecovery
	if err != nil {
		j.Status = "Action failed"
		appendLog(j, err.Error())
		var aborted *failoverAborted
		if action == "failover" && errors.As(err, &aborted) {
			j.Blocked = false
			appendLog(j, "Source VM is still running. Forward replication can resume.")
		}
		var completed *completedRecoveryTest
		if managedTest && errors.As(err, &completed) {
			j.Blocked = false
			appendLog(j, "Test finished. Forward replication can resume.")
		}
	} else {
		j.Status = map[string]string{"provision": "Destination created", "sync": "Committed", "test": "Test VM running", "failover": "Failed over", "failback": "Failed back", "stop-test": "Test stopped", "refresh": "Status checked"}[action]
		if action == "failover" && p.AgentRecovery {
			j.FailedOver = true
		}
		if action == "failback" {
			j.FailedOver = false
			j.Blocked = false
		}
		if managedTest {
			j.Blocked = false
			j.Status = "Test failover passed"
		}
		if action != "stop-test" && action != "provision" && (action != "refresh" || !j.FailedOver) {
			j.Generation = head
		}
		appendLog(j, j.Status)
	}
	if err := s.save(); err != nil {
		j.Blocked = true
		if action == "failback" {
			j.FailedOver = wasFailedOver
		}
		appendLog(j, "Could not save final operation state")
		fmt.Fprintln(os.Stderr, "UI journal write:", err)
	}
}

type row struct {
	Job     job
	Profile Profile
}
type view struct {
	Session           session
	Error             string
	Jobs              []row
	Deleted           []row
	Available         []Profile
	ScheduleAvailable bool
}

func (s *server) render(w http.ResponseWriter, sess session, message string) {
	data := view{Session: sess, Error: message, ScheduleAvailable: s.scheduleToken != ""}
	if sess.Auth.User != "" {
		s.mu.Lock()
		for id, p := range s.profiles {
			if j := s.jobs[id]; j != nil {
				snapshot := *j
				snapshot.Logs = append([]entry(nil), j.Logs...)
				if j.Deleted {
					data.Deleted = append(data.Deleted, row{Job: snapshot, Profile: p})
				} else {
					data.Jobs = append(data.Jobs, row{Job: snapshot, Profile: p})
				}
			} else {
				data.Available = append(data.Available, p)
			}
		}
		s.mu.Unlock()
		sort.Slice(data.Jobs, func(i, j int) bool { return data.Jobs[i].Job.ID < data.Jobs[j].Job.ID })
		sort.Slice(data.Deleted, func(i, j int) bool { return data.Deleted[i].Job.ID < data.Deleted[j].Job.ID })
		sort.Slice(data.Available, func(i, j int) bool { return data.Available[i].ID < data.Available[j].ID })
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := page.Execute(w, data); err != nil {
		fmt.Fprintln(os.Stderr, "render UI:", err)
	}
}
