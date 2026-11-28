package webui

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"time"
)

type liveJob struct {
	PurgePending     bool
	Deleted          bool
	ID               string
	Status           string
	Generation       string
	Logs             []entry
	Running          string
	Blocked          bool
	FailedOver       bool
	NextScheduledRun string
}

func (s *server) eventSnapshot(key string) ([]byte, <-chan struct{}, time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	session, exists := s.sessions[key]
	if !exists || !time.Now().Before(session.Expires) {
		return nil, nil, time.Time{}, false
	}
	if s.changed == nil {
		s.changed = make(chan struct{})
	}
	jobs := make([]liveJob, 0, len(s.jobs))
	for _, job := range s.jobs {
		jobs = append(jobs, liveJob{ID: job.ID, Status: job.Status, Generation: job.Generation, Logs: job.Logs,
			Running: job.Running, Blocked: job.Blocked, FailedOver: job.FailedOver, Deleted: job.Deleted,
			PurgePending: job.Purge != nil, NextScheduledRun: job.NextScheduledRun()})
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].ID < jobs[j].ID })
	data, err := json.Marshal(jobs)
	return data, s.changed, session.Expires, err == nil
}

func (s *server) events(w http.ResponseWriter, r *http.Request, key string) {
	controller := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	heartbeat := time.NewTicker(10 * time.Second)
	defer heartbeat.Stop()
	for {
		data, change, expiry, valid := s.eventSnapshot(key)
		if !valid {
			_ = controller.SetWriteDeadline(time.Now().Add(5 * time.Second))
			_, _ = fmt.Fprint(w, "event: signed-out\ndata: {}\n\n")
			_ = controller.Flush()
			return
		}
		if err := controller.SetWriteDeadline(time.Now().Add(23 * time.Second)); err != nil {
			return
		}
		if _, err := fmt.Fprintf(w, "event: jobs\ndata: %s\n\n", data); err != nil {
			return
		}
		if err := controller.Flush(); err != nil {
			return
		}
		timeout := time.NewTimer(time.Until(expiry))
		select {
		case <-r.Context().Done():
			timeout.Stop()
			return
		case <-s.ctx.Done():
			timeout.Stop()
			return
		case <-change:
		case <-heartbeat.C:
		case <-timeout.C:
		}
		timeout.Stop()
	}
}
