package coordinator

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/linear"
	"github.com/jimpo/foregent/internal/protocol"
)

func TestWebhookIssueToLinearAssignee(t *testing.T) {
	t.Run("assignee object", func(t *testing.T) {
		iss := webhookIssueToLinear(&linear.WebhookIssue{
			Identifier: "JIM-1",
			Assignee:   &linear.User{ID: "u-1", Name: "Jim Posen"},
		})
		if iss.Assignee == nil || iss.Assignee.ID != "u-1" || iss.Assignee.Name != "Jim Posen" {
			t.Fatalf("got assignee %+v, want {ID:u-1 Name:Jim Posen}", iss.Assignee)
		}
	})

	t.Run("assigneeId fallback", func(t *testing.T) {
		iss := webhookIssueToLinear(&linear.WebhookIssue{
			Identifier: "JIM-2",
			AssigneeID: "u-2",
		})
		if iss.Assignee == nil || iss.Assignee.ID != "u-2" || iss.Assignee.Name != "" {
			t.Fatalf("got assignee %+v, want {ID:u-2 Name:}", iss.Assignee)
		}
	})

	t.Run("assignee name with separate assigneeId", func(t *testing.T) {
		iss := webhookIssueToLinear(&linear.WebhookIssue{
			Identifier: "JIM-3",
			AssigneeID: "u-3",
			Assignee:   &linear.User{Name: "Alice"},
		})
		if iss.Assignee == nil || iss.Assignee.ID != "u-3" || iss.Assignee.Name != "Alice" {
			t.Fatalf("got assignee %+v, want {ID:u-3 Name:Alice}", iss.Assignee)
		}
	})

	t.Run("unassigned", func(t *testing.T) {
		iss := webhookIssueToLinear(&linear.WebhookIssue{Identifier: "JIM-4"})
		if iss.Assignee != nil {
			t.Fatalf("got assignee %+v, want nil", iss.Assignee)
		}
	})
}

func TestHandleIssueUpdateTracksAssigneeChanges(t *testing.T) {
	cfg, err := config.Parse([]byte(`
default_harness = "agy"

[repos.demo]
github = "jimpo/demo"
`))
	if err != nil {
		t.Fatal(err)
	}
	c := New(Options{Config: cfg, StartupGrace: -1})
	c.mu.Lock()
	is := c.ensureIssueLocked("JIM-352")
	is.assigneeID = "human-1"
	is.assigneeKnown = true
	c.mu.Unlock()

	// Reassign to another human.
	dataReassigned, _ := json.Marshal(map[string]any{
		"id":         "issue-1",
		"identifier": "JIM-352",
		"assigneeId": "human-2",
	})
	c.handleIssueUpdate(&linear.WebhookPayload{
		Type:        "Issue",
		Action:      "update",
		Data:        dataReassigned,
		UpdatedFrom: map[string]any{"assigneeId": "human-1"},
	})
	c.mu.Lock()
	if is.assigneeID != "human-2" || !is.assigneeKnown {
		c.mu.Unlock()
		t.Fatalf("after reassign: assigneeID=%q known=%v, want human-2 true", is.assigneeID, is.assigneeKnown)
	}
	c.mu.Unlock()

	// Unassign issue.
	dataUnassigned, _ := json.Marshal(map[string]any{
		"id":         "issue-1",
		"identifier": "JIM-352",
		"assigneeId": nil,
	})
	c.handleIssueUpdate(&linear.WebhookPayload{
		Type:        "Issue",
		Action:      "update",
		Data:        dataUnassigned,
		UpdatedFrom: map[string]any{"assigneeId": "human-2"},
	})
	c.mu.Lock()
	if is.assigneeID != "" || !is.assigneeKnown {
		c.mu.Unlock()
		t.Fatalf("after unassign: assigneeID=%q known=%v, want \"\" true", is.assigneeID, is.assigneeKnown)
	}
	c.mu.Unlock()
}

func TestHydrationFailurePreservesAssigneeAndRecoversOnDispatch(t *testing.T) {
	var failFetch atomic.Bool
	failFetch.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oauth/token" {
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "tok-1", "expires_in": 3600})
			return
		}
		var req struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch {
		case strings.Contains(req.Query, "Viewer"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{"viewer": map[string]any{"id": "app-user-foregent"}},
			})
		case strings.Contains(req.Query, "FetchIssue"):
			if failFetch.Load() {
				w.WriteHeader(http.StatusBadGateway)
				_, _ = w.Write([]byte("temporary upstream error"))
				return
			}
			id, _ := req.Variables["id"].(string)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"issue": map[string]any{
						"id":          "issue-uuid-1",
						"identifier":  id,
						"title":       "Recovered issue",
						"description": "Body",
						"url":         "https://linear.app/sim/issue/" + id,
						"branchName":  "foregent/" + strings.ToLower(id),
						"state":       map[string]any{"id": "s1", "name": "In Progress", "type": "started", "position": 1},
						"assignee":    map[string]any{"id": "human-recovered", "name": "Jim Posen"},
						"team":        map[string]any{"id": "t1", "key": "JIM", "states": map[string]any{"nodes": []any{}}},
						"labels":      map[string]any{"nodes": []any{}},
						"children":    map[string]any{"nodes": []any{}},
						"comments":    map[string]any{"nodes": []any{}},
						"attachments": map[string]any{"nodes": []any{}},
					},
				},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"agentActivityCreate": map[string]any{"success": true, "agentActivity": map[string]any{"id": "act-1"}},
				},
			})
		}
	}))
	defer srv.Close()

	cfg, err := config.Parse([]byte(`
default_harness = "agy"

[repos.demo]
github = "jimpo/demo"
`))
	if err != nil {
		t.Fatal(err)
	}
	tp := linear.NewTokenProvider(srv.URL, "cid", "csec", srv.Client())
	lc := linear.NewClient(srv.URL, tp, srv.Client())
	c := New(Options{Config: cfg, LinearClient: lc, StartupGrace: -1})

	// 1. Existing known assignee must NOT be clobbered when FetchIssue fails transiently.
	c.mu.Lock()
	existing := c.ensureIssueLocked("JIM-100")
	existing.assigneeID = "human-existing"
	existing.assigneeKnown = true
	c.mu.Unlock()

	c.handleSessionCreated(&linear.WebhookPayload{
		Type:   "AgentSessionEvent",
		Action: "created",
		AgentSession: &linear.WebhookAgentSession{
			ID: "sess-100",
			Issue: &linear.WebhookIssue{
				ID:         "issue-100",
				Identifier: "JIM-100",
				Title:      "Existing issue",
			},
		},
	})
	c.mu.Lock()
	if existing.assigneeID != "human-existing" || !existing.assigneeKnown {
		c.mu.Unlock()
		t.Fatalf("transient fetch failure clobbered assignee: id=%q known=%v", existing.assigneeID, existing.assigneeKnown)
	}
	c.mu.Unlock()

	// 2. Unknown issue whose initial FetchIssue fails must stay assigneeKnown=false
	// so dispatchStartTurn recovers the assignee once Linear is healthy again.
	c.handleSessionCreated(&linear.WebhookPayload{
		Type:   "AgentSessionEvent",
		Action: "created",
		AgentSession: &linear.WebhookAgentSession{
			ID: "sess-200",
			Issue: &linear.WebhookIssue{
				ID:         "issue-200",
				Identifier: "JIM-200",
				Title:      "Unknown issue",
			},
		},
	})
	c.mu.Lock()
	is200 := c.issues["JIM-200"]
	if is200 == nil || is200.assigneeKnown || is200.assigneeID != "" {
		c.mu.Unlock()
		t.Fatalf("expected assigneeKnown=false after failed initial fetch, got %+v", is200)
	}
	c.mu.Unlock()

	// Now Linear recovers; simulate a resumed Turn dispatch (e.g. post-restart or post-outage)
	// and verify dispatchStartTurn hydrates and injects FOREGENT_LINEAR_ASSIGNEE_ID.
	failFetch.Store(false)
	sendCh := make(chan []byte, 4)
	c.mu.Lock()
	c.workers["wk-1"] = &connectedWorker{
		id:                "wk-1",
		maxConcurrentRuns: 2,
		activeTurns:       map[string]string{"turn-200": "JIM-200"},
		sendCh:            sendCh,
	}
	is200.ownerWorkerID = "wk-1"
	is200.activeTurnID = "turn-200"
	is200.activeSessionID = "sess-200"
	c.dispatchingTurns["turn-200"] = true
	c.mu.Unlock()

	c.dispatchStartTurn("wk-1", protocol.StartTurnFrame{
		Type:            protocol.TypeStartTurn,
		LinearSessionID: "sess-200",
		TurnID:          "turn-200",
		IssueKey:        "JIM-200",
		IsInitial:       false,
		Delegated:       true,
		Prompt:          "resume",
		RepoSpec:        protocol.RepoSpec{Name: "demo", GitHub: "jimpo/demo", DefaultBranch: "main"},
		BranchName:      "foregent/jim-200",
		BaseBranch:      "main",
		Harness:         "agy",
		ResumeSessionID: "thread-200",
	})

	select {
	case raw := <-sendCh:
		var got protocol.StartTurnFrame
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal StartTurnFrame: %v", err)
		}
		if got.Env["FOREGENT_LINEAR_ASSIGNEE_ID"] != "human-recovered" {
			t.Fatalf("recovered FOREGENT_LINEAR_ASSIGNEE_ID = %q, want %q", got.Env["FOREGENT_LINEAR_ASSIGNEE_ID"], "human-recovered")
		}
	default:
		t.Fatal("expected StartTurnFrame to be enqueued on worker")
	}

	c.mu.Lock()
	if is200.assigneeID != "human-recovered" || !is200.assigneeKnown {
		c.mu.Unlock()
		t.Fatalf("expected recovered assignee cached on issueState, got id=%q known=%v", is200.assigneeID, is200.assigneeKnown)
	}
	c.mu.Unlock()
}
