package linear

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestWebhookVerifyTimestampAndDedupe(t *testing.T) {
	secret := "test-secret"
	body := []byte(`{"type":"AgentSessionEvent","action":"created"}`)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	sig := hex.EncodeToString(mac.Sum(nil))

	if !VerifySignature(secret, body, sig) {
		t.Fatal("expected valid signature")
	}
	if VerifySignature(secret, body, "deadbeef") {
		t.Fatal("expected invalid signature rejection")
	}

	now := time.Unix(1700000000, 0)
	if !ValidateTimestamp(now.Add(-6*time.Hour).UnixMilli(), now) {
		t.Fatal("expected 6h retry timestamp to be accepted")
	}
	if ValidateTimestamp(now.Add(-8*time.Hour).UnixMilli(), now) {
		t.Fatal("expected 8h old timestamp to be rejected")
	}
	if ValidateTimestamp(now.Add(10*time.Minute).UnixMilli(), now) {
		t.Fatal("expected far-future timestamp to be rejected")
	}

	d := NewDeduper(2)
	if d.SeenBefore("a") || d.SeenBefore("b") {
		t.Fatal("fresh keys reported seen")
	}
	if !d.SeenBefore("a") {
		t.Fatal("duplicate key not detected")
	}
	if d.SeenBefore("c") {
		t.Fatal("third key should evict first, not collide")
	}
	if d.SeenBefore("a") {
		t.Fatal("evicted key should no longer be seen")
	}
}

func TestDelegationVsMentionAndStopSignal(t *testing.T) {
	delegated := &WebhookAgentSession{
		Comment: &WebhookComment{Body: "This thread is for an agent session"},
	}
	if delegated.IsMentionTriggered() {
		t.Fatal("delegation marker misclassified as @mention")
	}
	mention := &WebhookAgentSession{
		Comment: &WebhookComment{Body: "@foregent please check tests"},
	}
	if !mention.IsMentionTriggered() {
		t.Fatal("@mention misclassified as delegation")
	}

	if !(&WebhookAgentActivity{Signal: "stop"}).IsStopSignal() {
		t.Fatal("signal=stop not detected")
	}
	var stopBody WebhookAgentActivity
	stopBody.Content.Body = "  STOP "
	if !stopBody.IsStopSignal() {
		t.Fatal("body=stop not detected")
	}
}

func TestClient401RefreshAndSingleRetry(t *testing.T) {
	var tokenCalls atomic.Int32
	var gqlCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth/token":
			n := tokenCalls.Add(1)
			tok := "tok-1"
			if n > 1 {
				tok = "tok-2"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": tok,
				"expires_in":   3600 * 24 * 30,
			})
		case "/graphql":
			gqlCalls.Add(1)
			if r.Header.Get("Authorization") == "Bearer tok-1" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{"viewer": map[string]any{"id": "app-user-1"}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	tp := NewTokenProvider(srv.URL, "cid", "csec", srv.Client())
	client := NewClient(srv.URL, tp, srv.Client())

	id, err := client.ViewerID(context.Background())
	if err != nil {
		t.Fatalf("ViewerID failed: %v", err)
	}
	if id != "app-user-1" {
		t.Fatalf("ViewerID = %q, want app-user-1", id)
	}
	if tokenCalls.Load() != 2 || gqlCalls.Load() != 2 {
		t.Fatalf("expected 2 token calls and 2 graphql calls, got %d and %d", tokenCalls.Load(), gqlCalls.Load())
	}
}

func TestFirstStartedState(t *testing.T) {
	states := []WorkflowState{
		{ID: "s1", Name: "Backlog", Type: "backlog", Position: 0},
		{ID: "s3", Name: "In Review", Type: "started", Position: 2},
		{ID: "s2", Name: "In Progress", Type: "started", Position: 1},
	}
	got, ok := FirstStartedState(states)
	if !ok || got.ID != "s2" {
		t.Fatalf("FirstStartedState = %+v (%v), want s2", got, ok)
	}
}

func TestWebhookFixtures(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "webhooks", "linear_agent_session_created.json"))
	if err != nil {
		t.Fatal(err)
	}
	p, err := ParseWebhook(raw)
	if err != nil {
		t.Fatal(err)
	}
	if p.Type != "AgentSessionEvent" || p.Action != "created" || p.AgentSession.IsMentionTriggered() {
		t.Fatalf("unexpected created fixture parse: %+v", p)
	}

	rawStop, err := os.ReadFile(filepath.Join("..", "..", "testdata", "webhooks", "linear_agent_session_prompted_stop.json"))
	if err != nil {
		t.Fatal(err)
	}
	pStop, err := ParseWebhook(rawStop)
	if err != nil {
		t.Fatal(err)
	}
	if !pStop.AgentActivity.IsStopSignal() {
		t.Fatalf("expected stop signal from fixture: %+v", pStop)
	}
}

func TestIsRetryableLinearRateLimit(t *testing.T) {
	if !IsRetryable(&HTTPError{StatusCode: http.StatusBadRequest, Body: `{"errors":[{"extensions":{"code":"RATELIMITED"}}]}`}) {
		t.Fatal("expected HTTP 400 RATELIMITED to be retryable")
	}
	if IsRetryable(&HTTPError{StatusCode: http.StatusBadRequest, Body: `{"errors":[{"message":"bad input"}]}`}) {
		t.Fatal("expected plain HTTP 400 to be non-retryable")
	}
}

func TestClientAgentSessionStatus(t *testing.T) {
	statuses := map[string]any{
		"s-await": map[string]any{"status": "awaitingInput"},
		"s-act":   map[string]any{"status": "active"},
		"s-nil":   nil,
		// Racing ephemeral action flipped top-level status back to active, but
		// the latest non-ephemeral activity is still an elicitation.
		"s-raced": map[string]any{
			"status": "active",
			"activities": map[string]any{
				"nodes": []map[string]any{
					{"ephemeral": true, "content": map[string]any{"__typename": "AgentActivityActionContent"}},
					{"ephemeral": false, "content": map[string]any{"__typename": "AgentActivityElicitationContent"}},
				},
			},
		},
		// A newer non-ephemeral user prompt supersedes an earlier elicitation.
		"s-prompted": map[string]any{
			"status": "active",
			"activities": map[string]any{
				"nodes": []map[string]any{
					{"ephemeral": true, "content": map[string]any{"__typename": "AgentActivityActionContent"}},
					{"ephemeral": false, "content": map[string]any{"__typename": "AgentActivityPromptContent"}},
					{"ephemeral": false, "content": map[string]any{"__typename": "AgentActivityElicitationContent"}},
				},
			},
		},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oauth/token" {
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "tok", "expires_in": 3600})
			return
		}
		var req struct {
			Variables map[string]any `json:"variables"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		id, _ := req.Variables["id"].(string)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"agentSession": statuses[id]},
		})
	}))
	defer srv.Close()

	tp := NewTokenProvider(srv.URL, "cid", "csec", srv.Client())
	c := NewClient(srv.URL, tp, srv.Client())
	ctx := context.Background()

	for id, want := range map[string]string{
		"s-await":    "awaitingInput",
		"s-act":      "active",
		"s-nil":      "",
		"s-raced":    "awaitingInput",
		"s-prompted": "active",
	} {
		got, err := c.AgentSessionStatus(ctx, id)
		if err != nil || got != want {
			t.Fatalf("AgentSessionStatus(%q) = (%q, %v), want (%q, nil)", id, got, err, want)
		}
	}
}

func TestValidatePlanEntries(t *testing.T) {
	validAll := []PlanEntry{
		{Content: "Orient codebase", Status: PlanStatusCompleted},
		{Content: "Implement feature", Status: PlanStatusInProgress},
		{Content: "Run verification", Status: PlanStatusPending},
		{Content: "Old approach", Status: PlanStatusCanceled},
	}
	if err := ValidatePlanEntries(validAll); err != nil {
		t.Fatalf("valid entries rejected: %v", err)
	}

	// Exactly 10,000 multibyte runes should pass.
	if err := ValidatePlanEntries([]PlanEntry{{Content: strings.Repeat("é", 10000), Status: PlanStatusPending}}); err != nil {
		t.Fatalf("10000 multibyte runes rejected: %v", err)
	}

	tooMany := make([]PlanEntry, 101)
	for i := range tooMany {
		tooMany[i] = PlanEntry{Content: "step", Status: PlanStatusPending}
	}

	badCases := []struct {
		name    string
		entries []PlanEntry
	}{
		{"empty nil", nil},
		{"empty slice", []PlanEntry{}},
		{"too many entries", tooMany},
		{"empty content", []PlanEntry{{Content: "", Status: PlanStatusPending}}},
		{"whitespace content", []PlanEntry{{Content: "   \t\n ", Status: PlanStatusPending}}},
		{"over 10000 runes", []PlanEntry{{Content: strings.Repeat("é", 10001), Status: PlanStatusPending}}},
		{"invalid status", []PlanEntry{{Content: "Step", Status: "done"}}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidatePlanEntries(tc.entries); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestUpdateAgentSessionPlan(t *testing.T) {
	var calls atomic.Int32
	var gotAuth string
	var gotID string
	var gotPlan []PlanEntry
	var mode string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		gotAuth = r.Header.Get("Authorization")
		var req struct {
			Query     string `json:"query"`
			Variables struct {
				ID    string `json:"id"`
				Input struct {
					Plan []PlanEntry `json:"plan"`
				} `json:"input"`
			} `json:"variables"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode request: %v", err)
		}
		gotID = req.Variables.ID
		gotPlan = req.Variables.Input.Plan

		switch mode {
		case "gql_error":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"message": "invalid plan"}},
			})
		case "success_false":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"agentSessionUpdate": map[string]any{"success": false},
				},
			})
		case "http_error":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("bad request"))
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"agentSessionUpdate": map[string]any{
						"success":      true,
						"agentSession": map[string]any{"id": gotID},
					},
				},
			})
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	entries := []PlanEntry{
		{Content: "Orient", Status: PlanStatusCompleted},
		{Content: "Code", Status: PlanStatusInProgress},
		{Content: "Verify", Status: PlanStatusPending},
	}

	// Pre-request validation fails with 0 HTTP calls.
	if err := UpdateAgentSessionPlan(ctx, srv.URL, "Bearer tok", "   ", entries, srv.Client()); err == nil {
		t.Fatal("expected error for empty sessionID")
	}
	if err := UpdateAgentSessionPlan(ctx, srv.URL, "Bearer tok", "sess-1", nil, srv.Client()); err == nil {
		t.Fatal("expected error for empty plan entries")
	}
	if calls.Load() != 0 {
		t.Fatalf("expected 0 HTTP calls on validation failures, got %d", calls.Load())
	}

	// Happy path verifies verbatim Authorization and exact variables.
	mode = "ok"
	if err := UpdateAgentSessionPlan(ctx, srv.URL+"/", "lin_api_raw_key", " sess-42 ", entries, srv.Client()); err != nil {
		t.Fatalf("UpdateAgentSessionPlan failed: %v", err)
	}
	if gotAuth != "lin_api_raw_key" {
		t.Fatalf("Authorization = %q, want verbatim lin_api_raw_key", gotAuth)
	}
	if gotID != "sess-42" {
		t.Fatalf("variables.id = %q, want sess-42", gotID)
	}
	if !reflect.DeepEqual(gotPlan, entries) {
		t.Fatalf("variables.input.plan = %+v, want %+v", gotPlan, entries)
	}

	// GraphQL error is non-retryable.
	mode = "gql_error"
	err := UpdateAgentSessionPlan(ctx, srv.URL, "Bearer tok", "sess-42", entries, srv.Client())
	if err == nil || !strings.Contains(err.Error(), "linear graphql error: invalid plan") || IsRetryable(err) {
		t.Fatalf("unexpected graphql error: %v (retryable=%v)", err, IsRetryable(err))
	}

	// success=false is non-retryable.
	mode = "success_false"
	err = UpdateAgentSessionPlan(ctx, srv.URL, "Bearer tok", "sess-42", entries, srv.Client())
	if err == nil || !strings.Contains(err.Error(), "returned success=false") || IsRetryable(err) {
		t.Fatalf("unexpected success=false error: %v (retryable=%v)", err, IsRetryable(err))
	}

	// Non-200 HTTP returns *HTTPError.
	mode = "http_error"
	err = UpdateAgentSessionPlan(ctx, srv.URL, "Bearer tok", "sess-42", entries, srv.Client())
	if err == nil || IsRetryable(err) {
		t.Fatalf("unexpected HTTP 400 error: %v (retryable=%v)", err, IsRetryable(err))
	}
}

func TestClientFetchIssueAssignee(t *testing.T) {
	var sawAssigneeField atomic.Bool
	issues := map[string]map[string]any{
		"JIM-1": {
			"id":          "issue-1",
			"identifier":  "JIM-1",
			"title":       "Assigned issue",
			"description": "Body",
			"url":         "https://linear.app/sim/issue/JIM-1",
			"branchName":  "foregent/jim-1",
			"state":       map[string]any{"id": "s1", "name": "In Progress", "type": "started", "position": 1},
			"assignee":    map[string]any{"id": "user-human-1", "name": "Jim Posen"},
			"team": map[string]any{
				"id":     "team-jim",
				"key":    "JIM",
				"states": map[string]any{"nodes": []any{}},
			},
			"labels":      map[string]any{"nodes": []any{}},
			"children":    map[string]any{"nodes": []any{}},
			"comments":    map[string]any{"nodes": []any{}},
			"attachments": map[string]any{"nodes": []any{}},
		},
		"JIM-2": {
			"id":          "issue-2",
			"identifier":  "JIM-2",
			"title":       "Unassigned issue",
			"description": "Body",
			"url":         "https://linear.app/sim/issue/JIM-2",
			"branchName":  "foregent/jim-2",
			"state":       map[string]any{"id": "s1", "name": "Backlog", "type": "backlog", "position": 0},
			"assignee":    nil,
			"team": map[string]any{
				"id":     "team-jim",
				"key":    "JIM",
				"states": map[string]any{"nodes": []any{}},
			},
			"labels":      map[string]any{"nodes": []any{}},
			"children":    map[string]any{"nodes": []any{}},
			"comments":    map[string]any{"nodes": []any{}},
			"attachments": map[string]any{"nodes": []any{}},
		},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oauth/token" {
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "tok", "expires_in": 3600})
			return
		}
		var req struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode request: %v", err)
			return
		}
		if strings.Contains(req.Query, "assignee { id name }") {
			sawAssigneeField.Store(true)
		}
		id, _ := req.Variables["id"].(string)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"issue": issues[id]},
		})
	}))
	defer srv.Close()

	tp := NewTokenProvider(srv.URL, "cid", "csec", srv.Client())
	client := NewClient(srv.URL, tp, srv.Client())
	ctx := context.Background()

	assigned, err := client.FetchIssue(ctx, "JIM-1")
	if err != nil {
		t.Fatalf("FetchIssue(JIM-1) failed: %v", err)
	}
	if !sawAssigneeField.Load() {
		t.Fatal("FetchIssue query did not request assignee { id name }")
	}
	wantAssignee := &User{ID: "user-human-1", Name: "Jim Posen"}
	if !reflect.DeepEqual(assigned.Assignee, wantAssignee) {
		t.Fatalf("assigned.Assignee = %+v, want %+v", assigned.Assignee, wantAssignee)
	}

	unassigned, err := client.FetchIssue(ctx, "JIM-2")
	if err != nil {
		t.Fatalf("FetchIssue(JIM-2) failed: %v", err)
	}
	if unassigned.Assignee != nil {
		t.Fatalf("unassigned.Assignee = %+v, want nil", unassigned.Assignee)
	}
}
