package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"

	"github.com/jimpo/foregent/internal/protocol"
)

// SessionStore persists local Sessions, Worktree setup markers, and unacknowledged
// TurnDone frames atomically at <work_root>/sessions.json.
type SessionStore struct {
	mu   sync.Mutex
	path string
	data sessionDiskState
}

type sessionDiskState struct {
	Sessions        map[string]protocol.SessionInfo `json:"sessions"`
	WorktreeSetupOK map[string]bool                 `json:"worktree_setup_ok,omitempty"`
	UnackedDone     []protocol.TurnDoneFrame        `json:"unacked_done,omitempty"`
}

// LoadSessionStore loads sessions.json (creating empty state if absent), converts
// any stale ActiveTurnID markers from a prior crashed Worker process into durable
// failed UnackedDone frames, and returns all persisted UnackedDone frames.
func LoadSessionStore(path string) (*SessionStore, []protocol.TurnDoneFrame, error) {
	s := &SessionStore{
		path: path,
		data: sessionDiskState{
			Sessions:        make(map[string]protocol.SessionInfo),
			WorktreeSetupOK: make(map[string]bool),
		},
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return s, nil, nil
		}
		return nil, nil, fmt.Errorf("read %s: %w", path, err)
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &s.data); err != nil {
			return nil, nil, fmt.Errorf("decode %s: %w", path, err)
		}
	}
	if s.data.Sessions == nil {
		s.data.Sessions = make(map[string]protocol.SessionInfo)
	}
	if s.data.WorktreeSetupOK == nil {
		s.data.WorktreeSetupOK = make(map[string]bool)
	}

	dirty := false
	for id, sess := range s.data.Sessions {
		if sess.ActiveTurnID != "" {
			// Use math.MaxInt64 so a crash TurnDone can never collide with an in-flight
			// TurnEvent (which starts at Seq: 1).
			s.data.UnackedDone = append(s.data.UnackedDone, protocol.TurnDoneFrame{
				Type:             protocol.TypeTurnDone,
				LinearSessionID:  sess.LinearSessionID,
				TurnID:           sess.ActiveTurnID,
				Seq:              math.MaxInt64,
				HarnessSessionID: sess.HarnessSessionID,
				Status:           protocol.StatusFailed,
				Error:            "worker restarted while turn was active",
			})
			sess.ActiveTurnID = ""
			s.data.Sessions[id] = sess
			dirty = true
		}
	}
	if dirty {
		if err := s.saveLocked(); err != nil {
			return nil, nil, err
		}
	}

	unacked := make([]protocol.TurnDoneFrame, len(s.data.UnackedDone))
	copy(unacked, s.data.UnackedDone)
	return s, unacked, nil
}

// Get returns a copy of a Session by LinearSessionID.
func (s *SessionStore) Get(sessionID string) (protocol.SessionInfo, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.data.Sessions[sessionID]
	return sess, ok
}

// All returns a snapshot of all persisted Sessions.
func (s *SessionStore) All() []protocol.SessionInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]protocol.SessionInfo, 0, len(s.data.Sessions))
	for _, sess := range s.data.Sessions {
		out = append(out, sess)
	}
	return out
}

// Upsert stores or updates a Session atomically on disk.
func (s *SessionStore) Upsert(sess protocol.SessionInfo) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data.Sessions[sess.LinearSessionID] = sess
	return s.saveLocked()
}

// CompleteTurn atomically clears ActiveTurnID on sess and persists the TurnDoneFrame
// in UnackedDone so a SIGTERM/crash between clearing ActiveTurnID and sending TurnDone
// can never lose TurnDone.
func (s *SessionStore) CompleteTurn(sess protocol.SessionInfo, done protocol.TurnDoneFrame) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess.ActiveTurnID = ""
	s.data.Sessions[sess.LinearSessionID] = sess
	s.data.UnackedDone = append(s.data.UnackedDone, done)
	return s.saveLocked()
}

// AckTurnDone removes the acknowledged TurnDoneFrame from disk.
func (s *SessionStore) AckTurnDone(turnID string, seq int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.data.UnackedDone[:0]
	removed := false
	for _, d := range s.data.UnackedDone {
		if d.TurnID == turnID && d.Seq == seq {
			removed = true
			continue
		}
		out = append(out, d)
	}
	if !removed {
		return nil
	}
	s.data.UnackedDone = out
	return s.saveLocked()
}

// DeleteByIssue removes all Sessions and setup markers for issueKey.
func (s *SessionStore) DeleteByIssue(repoGitHub, issueKey string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := false
	for id, sess := range s.data.Sessions {
		if sess.IssueKey == issueKey {
			delete(s.data.Sessions, id)
			changed = true
		}
	}
	wtKey := worktreeKey(repoGitHub, issueKey)
	if s.data.WorktreeSetupOK[wtKey] {
		delete(s.data.WorktreeSetupOK, wtKey)
		changed = true
	}
	if !changed {
		return nil
	}
	return s.saveLocked()
}

// IsWorktreeSetupOK reports whether dotlink + setup_cmd previously completed for this Worktree.
func (s *SessionStore) IsWorktreeSetupOK(repoGitHub, issueKey string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data.WorktreeSetupOK[worktreeKey(repoGitHub, issueKey)]
}

// MarkWorktreeSetupOK records setup completion for a Worktree atomically on disk.
func (s *SessionStore) MarkWorktreeSetupOK(repoGitHub, issueKey string, ok bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	wtKey := worktreeKey(repoGitHub, issueKey)
	if ok {
		s.data.WorktreeSetupOK[wtKey] = true
	} else {
		delete(s.data.WorktreeSetupOK, wtKey)
	}
	return s.saveLocked()
}

func worktreeKey(repoGitHub, issueKey string) string {
	return repoGitHub + ":" + issueKey
}

func (s *SessionStore) saveLocked() error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return fmt.Errorf("mkdir for sessions.json: %w", err)
	}
	encoded, err := json.MarshalIndent(s.data, "", "  ")
	if err != nil {
		return fmt.Errorf("encode sessions.json: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(s.path), ".sessions-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp sessions.json: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(encoded); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("write temp sessions.json: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("fsync temp sessions.json: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("close temp sessions.json: %w", err)
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("rename sessions.json: %w", err)
	}
	return nil
}
