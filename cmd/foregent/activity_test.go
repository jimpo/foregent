package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jimpo/foregent/internal/linear"
)

func TestRunWorkerActivityValidation(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"missing type", nil, "missing activity type"},
		{"reject response", []string{"response", "done"}, "do not post 'response'"},
		{"bad type", []string{"action", "x"}, "unsupported activity type"},
		{"ephemeral elicitation", []string{"--ephemeral", "elicitation", "q"}, "--ephemeral is only supported"},
		{"ephemeral error", []string{"error", "--ephemeral", "boom"}, "--ephemeral is only supported"},
		{"dash with extra args", []string{"thought", "-", "extra"}, "cannot be combined"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("FOREGENT_LINEAR_SESSION_ID", "sess-1")
			t.Setenv("LINEAR_API_TOKEN", "Bearer tok")
			var out, errBuf bytes.Buffer
			err := runWorkerActivity(tc.args, strings.NewReader(""), &out, &errBuf)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestRunWorkerActivityPostsToLinear(t *testing.T) {
	var gotAuth string
	var gotInput linear.ActivityInput
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		var req struct {
			Variables struct {
				Input linear.ActivityInput `json:"input"`
			} `json:"variables"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		gotInput = req.Variables.Input
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"agentActivityCreate": map[string]any{
					"success":       true,
					"agentActivity": map[string]any{"id": "act-99"},
				},
			},
		})
	}))
	defer srv.Close()

	t.Setenv("FOREGENT_LINEAR_SESSION_ID", " sess-42\n")
	t.Setenv("LINEAR_API_TOKEN", "Bearer tok-abc\n")
	t.Setenv("LINEAR_API_URL", srv.URL+"/")

	var out, errBuf bytes.Buffer
	if err := runWorkerActivity([]string{"thought", "--ephemeral", "Running tests"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("ephemeral thought failed: %v", err)
	}
	if strings.TrimSpace(out.String()) != "act-99" {
		t.Fatalf("stdout = %q, want act-99", out.String())
	}
	if gotAuth != "Bearer tok-abc" || gotInput.AgentSessionID != "sess-42" {
		t.Fatalf("auth=%q session=%q", gotAuth, gotInput.AgentSessionID)
	}
	if gotInput.Ephemeral == nil || !*gotInput.Ephemeral {
		t.Fatalf("expected ephemeral=true, got %+v", gotInput.Ephemeral)
	}
	if gotInput.Content["type"] != "thought" || gotInput.Content["body"] != "Running tests" {
		t.Fatalf("unexpected content: %+v", gotInput.Content)
	}

	out.Reset()
	if err := runWorkerActivity([]string{"elicitation"}, strings.NewReader("line 1\nline 2\n"), &out, &errBuf); err != nil {
		t.Fatalf("stdin elicitation failed: %v", err)
	}
	if gotInput.Ephemeral != nil {
		t.Fatalf("expected ephemeral omitted when false, got %+v", *gotInput.Ephemeral)
	}
	if gotInput.Content["type"] != "elicitation" || gotInput.Content["body"] != "line 1\nline 2\n" {
		t.Fatalf("unexpected stdin content: %+v", gotInput.Content)
	}
}
