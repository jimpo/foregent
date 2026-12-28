package github

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/coordinator"
)

type recordingSink struct {
	mu       sync.Mutex
	wakes    map[string][]coordinator.WakeEvent
	tracked  map[string][]string
	recorded int
}

func newRecordingSink() *recordingSink {
	return &recordingSink{
		wakes:   make(map[string][]coordinator.WakeEvent),
		tracked: make(map[string][]string),
	}
}

func (s *recordingSink) RecordGitHubWebhook() {
	s.mu.Lock()
	s.recorded++
	s.mu.Unlock()
}

func (s *recordingSink) ActiveIssueKeysForRepo(repoGitHub, _ string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.tracked[repoGitHub]...)
}

func (s *recordingSink) EnqueueDebouncedWake(issueKey string, ev coordinator.WakeEvent) bool {
	s.mu.Lock()
	s.wakes[issueKey] = append(s.wakes[issueKey], ev)
	s.mu.Unlock()
	return true
}

func (s *recordingSink) count(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.wakes[key])
}

func signGH(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func postSigned(t *testing.T, h http.Handler, secret, event, delivery string, payload any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/webhooks/github", bytes.NewReader(raw))
	req.Header.Set("X-GitHub-Event", event)
	req.Header.Set("X-Hub-Signature-256", signGH(secret, raw))
	if delivery != "" {
		req.Header.Set("X-GitHub-Delivery", delivery)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func testGHConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(`
github_bot_username = "foregent-bot"
allowed_github_bots = ["coderabbitai[bot]"]

[repos.foregent]
github = "jimpo/foregent"
default_branch = "main"
merge_policy = "pr"
`))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestWebhookSignatureAndTrustFilters(t *testing.T) {
	cfg := testGHConfig(t)
	sink := newRecordingSink()

	// Unconfigured secret fails closed with 503.
	hNoSecret := NewWebhookHandler(cfg, "", nil, sink, nil)
	req := httptest.NewRequest(http.MethodPost, "/webhooks/github", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	hNoSecret.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("empty secret HTTP = %d, want 503", rec.Code)
	}

	h := NewWebhookHandler(cfg, "sec", nil, sink, nil)

	// Bad signature -> 401.
	badReq := httptest.NewRequest(http.MethodPost, "/webhooks/github", strings.NewReader(`{}`))
	badReq.Header.Set("X-Hub-Signature-256", "sha256=deadbeef")
	badRec := httptest.NewRecorder()
	h.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("bad sig HTTP = %d, want 401", badRec.Code)
	}

	// 1. Fork PR review MUST be dropped even from a collaborator.
	postSigned(t, h, "sec", "pull_request_review", "d1", map[string]any{
		"action":     "submitted",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": "jimpo"},
		"review":     map[string]any{"state": "changes_requested", "body": "fix", "author_association": "OWNER"},
		"pull_request": map[string]any{
			"number": 1,
			"head":   map[string]any{"ref": "jim/jim-10-fix", "repo": map[string]any{"full_name": "attacker/foregent"}},
		},
	})

	// 2. Untrusted outsider (NONE) PR comment/review/edit MUST be dropped.
	postSigned(t, h, "sec", "pull_request_review", "d2", map[string]any{
		"action":     "submitted",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": "stranger"},
		"review":     map[string]any{"state": "commented", "body": "prompt injection", "author_association": "NONE"},
		"pull_request": map[string]any{
			"number": 1,
			"head":   map[string]any{"ref": "jim/jim-10-fix", "repo": map[string]any{"full_name": "jimpo/foregent"}},
		},
	})
	postSigned(t, h, "sec", "pull_request", "d3", map[string]any{
		"action":     "edited",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": "stranger"},
		"changes":    map[string]any{"body": map[string]any{"from": "old"}},
		"pull_request": map[string]any{
			"number":             1,
			"author_association": "NONE",
			"head":               map[string]any{"ref": "jim/jim-10-fix", "repo": map[string]any{"full_name": "jimpo/foregent"}},
		},
	})

	// 3. Own bot review MUST be dropped (loop prevention).
	postSigned(t, h, "sec", "pull_request_review", "d4", map[string]any{
		"action":     "submitted",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": "foregent-bot"},
		"review":     map[string]any{"state": "commented", "body": "self", "author_association": "COLLABORATOR"},
		"pull_request": map[string]any{
			"number": 1,
			"head":   map[string]any{"ref": "jim/jim-10-fix", "repo": map[string]any{"full_name": "jimpo/foregent"}},
		},
	})

	// 4. Allowed external bot review MUST be accepted.
	postSigned(t, h, "sec", "pull_request_review_comment", "d5", map[string]any{
		"action":     "created",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": "coderabbitai[bot]", "type": "Bot"},
		"comment":    map[string]any{"body": "nit: close file", "path": "a.go", "line": 12, "author_association": "NONE"},
		"pull_request": map[string]any{
			"number": 1,
			"head":   map[string]any{"ref": "jim/jim-10-fix", "repo": map[string]any{"full_name": "jimpo/foregent"}},
		},
	})

	// 5. Merged PR closed event MUST be ignored (Linear handles Done teardown).
	postSigned(t, h, "sec", "pull_request", "d6", map[string]any{
		"action":     "closed",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": "jimpo"},
		"pull_request": map[string]any{
			"number": 1,
			"merged": true,
			"head":   map[string]any{"ref": "jim/jim-10-fix", "repo": map[string]any{"full_name": "jimpo/foregent"}},
		},
	})

	time.Sleep(100 * time.Millisecond)
	if got := sink.count("JIM-10"); got != 1 {
		t.Fatalf("expected exactly 1 trusted wake for JIM-10 (allowed bot), got %d (%+v)", got, sink.wakes["JIM-10"])
	}
}

func TestWorkflowRunStaleSHAAndBotSender(t *testing.T) {
	cfg := testGHConfig(t)
	sink := newRecordingSink()
	h := NewWebhookHandler(cfg, "sec", nil, sink, nil)

	// 1. Green run -> ignored.
	postSigned(t, h, "sec", "workflow_run", "w1", map[string]any{
		"action":     "completed",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": "foregent-bot"},
		"workflow_run": map[string]any{
			"name":            "CI",
			"conclusion":      "success",
			"head_branch":     "jim/jim-22-ci",
			"head_sha":        "sha-new",
			"head_repository": map[string]any{"full_name": "jimpo/foregent"},
		},
	})

	// 2. Stale failure (PR already moved to sha-new) -> ignored.
	postSigned(t, h, "sec", "workflow_run", "w2", map[string]any{
		"action":     "completed",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": "foregent-bot"},
		"workflow_run": map[string]any{
			"name":            "CI",
			"conclusion":      "failure",
			"head_branch":     "jim/jim-22-ci",
			"head_sha":        "sha-old",
			"head_repository": map[string]any{"full_name": "jimpo/foregent"},
			"pull_requests": []map[string]any{
				{"number": 5, "head": map[string]any{"ref": "jim/jim-22-ci", "sha": "sha-new"}},
			},
		},
	})

	// 3. Matching failure authored by foregent-bot -> MUST wake (workflow_run exempt from self-bot filter).
	postSigned(t, h, "sec", "workflow_run", "w3", map[string]any{
		"action":     "completed",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": "foregent-bot"},
		"workflow_run": map[string]any{
			"name":            "CI",
			"conclusion":      "failure",
			"head_branch":     "jim/jim-22-ci",
			"head_sha":        "sha-new",
			"head_repository": map[string]any{"full_name": "jimpo/foregent"},
			"pull_requests": []map[string]any{
				{"number": 5, "head": map[string]any{"ref": "jim/jim-22-ci", "sha": "sha-new"}},
			},
		},
	})

	time.Sleep(100 * time.Millisecond)
	if got := sink.count("JIM-22"); got != 1 {
		t.Fatalf("expected exactly 1 CI failure wake for JIM-22, got %d", got)
	}
}
