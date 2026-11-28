package webui

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"proxmox-replicator/internal/transport"
)

type purgeProgress struct {
	Operation    string
	Head         string
	Prepared     bool
	ReceiverDone bool
}

func (s *server) purgedProfilePath(id string) string {
	return filepath.Join(filepath.Dir(s.path), ".purged-profile-"+id)
}

func (s *server) startPurge(id, confirmation, acceptance string, auth credentials) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	original := s.jobs[id]
	if original == nil || original.Running != "" {
		return fmt.Errorf("replication is unavailable or an operation is running")
	}
	if id != confirmation || acceptance != "confirmed" {
		return fmt.Errorf("type the replication ID and confirm permanent removal of its recovery points")
	}
	progress := original.Purge
	if progress == nil {
		token, err := randomToken()
		if err != nil {
			return err
		}
		progress = &purgeProgress{Operation: token}
	}
	changed := *original
	changed.Logs = append([]entry(nil), original.Logs...)
	changed.Purge = progress
	changed.Running = "purge"
	changed.Status = "Purging"
	appendLog(&changed, "Permanent purge requested by "+auth.User)
	s.jobs[id] = &changed
	if err := s.save(); err != nil {
		s.jobs[id] = original
		return err
	}
	s.workers.Add(1)
	go s.purgeJob(s.profiles[id], auth, *progress, changed.Captures)
	return nil
}

func (s *server) savePurgeProgress(id string, progress purgeProgress) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[id].Purge = &progress
	return s.save()
}

func (s *server) purgeJob(profile Profile, auth credentials, progress purgeProgress, captures captureState) {
	defer s.workers.Done()
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Minute)
	defer cancel()
	err := s.runPurge(ctx, auth, profile, progress, captures)
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[profile.ID]
	if err == nil && s.bootstrap[profile.ID] {
		err = writeCatalogFile(s.purgedProfilePath(profile.ID), []byte(profile.ID))
	}
	if err == nil {
		delete(s.jobs, profile.ID)
		delete(s.profiles, profile.ID)
		err = s.save()
		if err == nil {
			return
		}
		s.jobs[profile.ID], s.profiles[profile.ID] = j, profile
	}
	j.Running = ""
	j.Status = "Purge incomplete"
	appendLog(j, err.Error())
	if err := s.save(); err != nil {
		fmt.Fprintln(os.Stderr, "UI purge journal:", err)
	}
}

func (s *server) runPurge(ctx context.Context, auth credentials, p Profile, progress purgeProgress, captures captureState) error {
	if !progress.ReceiverDone {
		config, err := transport.TLS(p.Certificate, p.Key, p.CA, p.PeerName, false)
		if err != nil {
			return err
		}
		client, err := transport.Dial(p.Address, config)
		if err != nil {
			return err
		}
		defer client.Close()
		if !progress.Prepared {
			probe, cancel := context.WithTimeout(ctx, 10*time.Second)
			head, err := client.Head(probe, p.ID)
			cancel()
			if err != nil {
				if p.ReceiverEnrollment && status.Code(err) == codes.PermissionDenied {
					vm, probeErr := s.receiverVM(ctx, p)
					if probeErr != nil {
						return probeErr
					}
					if vm == 0 {
						return s.purgeSourceCaptures(ctx, auth, p, captures)
					}
				}
				return fmt.Errorf("read receiver generation before purge: %w", err)
			}
			progress.Head = head
			progress.Prepared = true
			if err := s.savePurgeProgress(p.ID, progress); err != nil {
				return err
			}
		}
		if err := client.Purge(ctx, p.ID, progress.Operation, progress.Head); err != nil {
			if status.Code(err) == codes.Aborted {
				progress.Prepared = false
				if saveErr := s.savePurgeProgress(p.ID, progress); saveErr != nil {
					return saveErr
				}
			}
			return fmt.Errorf("purge receiver generations: %w", err)
		}
		progress.ReceiverDone = true
		if err := s.savePurgeProgress(p.ID, progress); err != nil {
			return err
		}
	}
	return s.purgeSourceCaptures(ctx, auth, p, captures)
}

func (s *server) receiverVM(ctx context.Context, p Profile) (int, error) {
	tls, err := transport.TLS(s.recoveryCertificate, s.recoveryKey, p.CA, p.PeerName, false)
	if err != nil {
		return 0, err
	}
	client, err := transport.Dial(p.Address, tls)
	if err != nil {
		return 0, err
	}
	defer client.Close()
	probe, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return client.Enrollment(probe, p.ID)
}

func (s *server) purgeSourceCaptures(ctx context.Context, auth credentials, p Profile, captures captureState) error {
	// Source snapshots created by an operator have no managed name and are preserved.
	visited := map[string]bool{}
	for _, c := range []capture{captures.Pending, captures.Base, captures.Retire} {
		if c.Name == "" || visited[c.Name] {
			continue
		}
		visited[c.Name] = true
		if err := s.removeCapture(ctx, auth, p, c); err != nil {
			return fmt.Errorf("purge managed source snapshot %s: %w", c.Name, err)
		}
	}
	return nil
}
