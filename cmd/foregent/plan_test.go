package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/jimpo/foregent/internal/linear"
	"github.com/jimpo/foregent/internal/sim"
)

func TestRunWorkerPlanValidation(t *testing.T) {
	cases := []struct {
		name  string
		args  []string
		stdin string
		want  string
	}{
		{"empty stdin no args", nil, "", "empty"},
		{"unknown flag", []string{"--bogus", "step"}, "", "flag provided but not defined"},
		{"mixed flags and positional", []string{"--done", "step 1", "extra"}, "", "cannot mix"},
		{"dash with extra args", []string{"-", "extra"}, "", "unexpected positional"},
		{"non-dash positional", []string{"step 1"}, "", "unexpected positional"},
		{"invalid json", []string{"-"}, `{not json`, "parse plan JSON"},
		{"unknown field in array", []string{"-"}, `[{"content":"a","status":"pending","extra":1}]`, "unknown field"},
		{"unknown field in wrapper", []string{"-"}, `{"entries":[{"content":"a","status":"pending"}],"extra":1}`, "unknown field"},
		{"trailing json garbage", []string{"-"}, `[{"content":"a","status":"pending"}] {"trailing":true}`, "trailing"},
		{"invalid status", []string{"-"}, `[{"content":"a","status":"done"}]`, "invalid status"},
		{"empty content via flag", []string{"--done", "   "}, "", "content must not be empty"},
		{"empty content via json", []string{"-"}, `[{"content":"","status":"pending"}]`, "content must not be empty"},
		{"empty json array", []string{"-"}, `[]`, "at least 1 entry"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("FOREGENT_LINEAR_SESSION_ID", "sess-1")
			t.Setenv("LINEAR_API_TOKEN", "Bearer tok")
			var out, errBuf bytes.Buffer
			err := runWorkerPlan(tc.args, strings.NewReader(tc.stdin), &out, &errBuf)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want substring %q", err, tc.want)
			}
		})
	}

	t.Run("missing session env", func(t *testing.T) {
		t.Setenv("FOREGENT_LINEAR_SESSION_ID", "")
		t.Setenv("LINEAR_API_TOKEN", "Bearer tok")
		var out, errBuf bytes.Buffer
		err := runWorkerPlan([]string{"--done", "step 1"}, strings.NewReader(""), &out, &errBuf)
		if err == nil || !strings.Contains(err.Error(), "FOREGENT_LINEAR_SESSION_ID is not set") {
			t.Fatalf("err = %v, want missing session error", err)
		}
	})

	t.Run("missing token env", func(t *testing.T) {
		t.Setenv("FOREGENT_LINEAR_SESSION_ID", "sess-1")
		t.Setenv("LINEAR_API_TOKEN", "")
		var out, errBuf bytes.Buffer
		err := runWorkerPlan([]string{"--done", "step 1"}, strings.NewReader(""), &out, &errBuf)
		if err == nil || !strings.Contains(err.Error(), "LINEAR_API_TOKEN is not set") {
			t.Fatalf("err = %v, want missing token error", err)
		}
	})

	t.Run("help returns nil and prints usage", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := runWorkerPlan([]string{"--help"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("--help returned error: %v", err)
		}
		if !strings.Contains(out.String(), "Usage: foregent worker plan") {
			t.Fatalf("stdout = %q, want usage", out.String())
		}
	})
}

func TestRunWorkerPlanPostsToLinear(t *testing.T) {
	var gotAuth string
	var gotID string
	var gotPlan []linear.PlanEntry

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		var req struct {
			Variables struct {
				ID    string `json:"id"`
				Input struct {
					Plan []linear.PlanEntry `json:"plan"`
				} `json:"input"`
			} `json:"variables"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode request: %v", err)
		}
		gotID = req.Variables.ID
		gotPlan = req.Variables.Input.Plan
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"agentSessionUpdate": map[string]any{
					"success":      true,
					"agentSession": map[string]any{"id": gotID},
				},
			},
		})
	}))
	defer srv.Close()

	t.Setenv("FOREGENT_LINEAR_SESSION_ID", "  sess-99\n")
	t.Setenv("LINEAR_API_TOKEN", " Bearer tok-plan\n")
	t.Setenv("LINEAR_API_URL", " "+srv.URL+"/ ")

	t.Run("repeatable interleaved flags preserve order", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		args := []string{
			"--done", "Orient codebase",
			"--completed", "Design API",
			"--in-progress", "Implement CLI",
			"--pending", "Run tests",
			"--canceled", "Old approach",
		}
		if err := runWorkerPlan(args, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("runWorkerPlan flags failed: %v", err)
		}
		want := []linear.PlanEntry{
			{Content: "Orient codebase", Status: linear.PlanStatusCompleted},
			{Content: "Design API", Status: linear.PlanStatusCompleted},
			{Content: "Implement CLI", Status: linear.PlanStatusInProgress},
			{Content: "Run tests", Status: linear.PlanStatusPending},
			{Content: "Old approach", Status: linear.PlanStatusCanceled},
		}
		if gotAuth != "Bearer tok-plan" || gotID != "sess-99" {
			t.Fatalf("auth=%q id=%q", gotAuth, gotID)
		}
		if !reflect.DeepEqual(gotPlan, want) {
			t.Fatalf("plan = %+v, want %+v", gotPlan, want)
		}
	})

	t.Run("implicit stdin json array", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		in := `[{"content":"Step A","status":"completed"},{"content":"Step B","status":"inProgress"}]`
		if err := runWorkerPlan(nil, strings.NewReader(in), &out, &errBuf); err != nil {
			t.Fatalf("runWorkerPlan implicit stdin array failed: %v", err)
		}
		want := []linear.PlanEntry{
			{Content: "Step A", Status: linear.PlanStatusCompleted},
			{Content: "Step B", Status: linear.PlanStatusInProgress},
		}
		if !reflect.DeepEqual(gotPlan, want) {
			t.Fatalf("plan = %+v, want %+v", gotPlan, want)
		}
	})

	t.Run("explicit dash stdin json array", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		in := `  [{"content":"Only step","status":"pending"}]  `
		if err := runWorkerPlan([]string{"-"}, strings.NewReader(in), &out, &errBuf); err != nil {
			t.Fatalf("runWorkerPlan '-' stdin array failed: %v", err)
		}
		want := []linear.PlanEntry{{Content: "Only step", Status: linear.PlanStatusPending}}
		if !reflect.DeepEqual(gotPlan, want) {
			t.Fatalf("plan = %+v, want %+v", gotPlan, want)
		}
	})

	t.Run("stdin entries object wrapper", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		in := `{"entries":[{"content":"Wrap 1","status":"completed"},{"content":"Wrap 2","status":"canceled"}]}`
		if err := runWorkerPlan([]string{"-"}, strings.NewReader(in), &out, &errBuf); err != nil {
			t.Fatalf("runWorkerPlan entries wrapper failed: %v", err)
		}
		want := []linear.PlanEntry{
			{Content: "Wrap 1", Status: linear.PlanStatusCompleted},
			{Content: "Wrap 2", Status: linear.PlanStatusCanceled},
		}
		if !reflect.DeepEqual(gotPlan, want) {
			t.Fatalf("plan = %+v, want %+v", gotPlan, want)
		}
	})
}

func TestRunWorkerPlanAgainstSim(t *testing.T) {
	s := sim.New("lin-sec", "gh-sec")
	defer s.Close()

	t.Setenv("FOREGENT_LINEAR_SESSION_ID", "sess-sim-1")
	t.Setenv("LINEAR_API_TOKEN", "Bearer sim-tok")
	t.Setenv("LINEAR_API_URL", s.URL())

	var out, errBuf bytes.Buffer
	err := runWorkerPlan([]string{
		"--done", "Orient",
		"--in-progress", "Implement",
		"--pending", "Verify",
	}, strings.NewReader(""), &out, &errBuf)
	if err != nil {
		t.Fatalf("runWorkerPlan against sim failed: %v", err)
	}

	updates := s.PlanUpdates("sess-sim-1")
	if len(updates) != 1 {
		t.Fatalf("got %d plan updates, want 1", len(updates))
	}
	want := []linear.PlanEntry{
		{Content: "Orient", Status: linear.PlanStatusCompleted},
		{Content: "Implement", Status: linear.PlanStatusInProgress},
		{Content: "Verify", Status: linear.PlanStatusPending},
	}
	if updates[0].AgentSessionID != "sess-sim-1" || !reflect.DeepEqual(updates[0].Entries, want) {
		t.Fatalf("recorded plan update = %+v, want entries %+v", updates[0], want)
	}
}
