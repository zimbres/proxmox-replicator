package webui

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"
)

const maxScheduleMinutes = 7 * 24 * 60

func (j job) NextScheduledRun() string {
	if j.ScheduleMinutes == 0 || j.NextRun == 0 {
		return ""
	}
	return time.Unix(j.NextRun, 0).UTC().Format("2006-01-02 15:04 UTC")
}

func (s *server) setSchedule(ctx context.Context, id, input string, auth credentials) error {
	minutes, err := strconv.Atoi(input)
	if err != nil || minutes < 0 || minutes > maxScheduleMinutes {
		return fmt.Errorf("enter 0 to turn off scheduling or an interval from 1 to %d minutes", maxScheduleMinutes)
	}
	if minutes != 0 && s.scheduleToken == "" {
		return fmt.Errorf("configure a source API token on the console to enable scheduled replication")
	}
	s.mu.Lock()
	vm := s.profiles[id].SourceVM
	s.mu.Unlock()
	if minutes != 0 && vm != 0 {
		path := fmt.Sprintf("/vms/%d", vm)
		var permissions map[string]map[string]json.RawMessage
		if err := s.source.call(ctx, auth, http.MethodGet, "/access/permissions?path="+url.QueryEscape(path), nil, &permissions); err != nil {
			return fmt.Errorf("check source operator privileges: %w", err)
		}
		for _, privilege := range []string{"VM.Audit", "VM.Snapshot"} {
			if _, granted := permissions[path][privilege]; !granted {
				return fmt.Errorf("scheduling requires %s on source VM %d", privilege, vm)
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, profile := s.jobs[id], s.profiles[id]
	if current == nil || !profile.Managed || profile.SourceVM != vm || current.Deleted || current.Purge != nil || current.Running != "" {
		return fmt.Errorf("scheduling requires an idle managed replication")
	}
	updated := *current
	updated.Logs = append([]entry(nil), current.Logs...)
	updated.ScheduleMinutes, updated.NextRun = minutes, 0
	if minutes == 0 {
		appendLog(&updated, "Replication schedule turned off by "+auth.User)
	} else {
		updated.NextRun = time.Now().Add(time.Duration(minutes) * time.Minute).Unix()
		appendLog(&updated, fmt.Sprintf("Replication scheduled every %d minutes by %s", minutes, auth.User))
	}
	s.jobs[id] = &updated
	if err := s.save(); err != nil {
		s.jobs[id] = current
		return fmt.Errorf("save replication schedule: %w", err)
	}
	return nil
}

func (s *server) runSchedule(ctx context.Context) {
	if s.scheduleToken == "" {
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if ctx.Err() == nil {
				s.startDueReplication(now)
			}
		}
	}
}

func (s *server) startDueReplication(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if due := s.dueReplication(now); due != nil {
		auth := credentials{User: "replication schedule", apiToken: s.scheduleToken}
		if err := s.startLocked(due.ID, "sync", "", "", auth, now); err != nil {
			fmt.Fprintln(os.Stderr, "Scheduled replication:", err)
		}
	}
}

// dueReplication selects one eligible job with the server mutex held.
func (s *server) dueReplication(now time.Time) *job {
	var due *job
	for id, j := range s.jobs {
		if j.Running != "" {
			return nil
		}
		if !s.profiles[id].Managed || j.Deleted || j.Purge != nil || j.Blocked || j.Captures.Base.Generation == "" ||
			j.ScheduleMinutes <= 0 || j.ScheduleMinutes > maxScheduleMinutes || j.NextRun > now.Unix() {
			continue
		}
		if due == nil || j.NextRun < due.NextRun || j.NextRun == due.NextRun && j.ID < due.ID {
			due = j
		}
	}
	return due
}
