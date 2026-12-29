package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestNormalizeCoordinatorURL(t *testing.T) {
	tests := []struct {
		in      string
		want    string
		wantErr string
	}{
		{in: "https://foregent.example.com", want: "https://foregent.example.com"},
		{in: "https://foregent.example.com/", want: "https://foregent.example.com"},
		{in: "http://localhost:8080", want: "http://localhost:8080"},
		{in: "http://localhost:8080/", want: "http://localhost:8080"},
		{in: "wss://foregent.example.com/ws/worker", want: "https://foregent.example.com"},
		{in: "wss://foregent.example.com/ws/worker/", want: "https://foregent.example.com"},
		{in: "ws://127.0.0.1:8080/ws/worker", want: "http://127.0.0.1:8080"},
		{in: "wss://foregent.example.com/sub/ws/worker", want: "https://foregent.example.com/sub"},
		{in: "WSS://foregent.example.com/ws/worker?foo=bar#frag", want: "https://foregent.example.com"},
		{in: "  https://foregent.example.com  ", want: "https://foregent.example.com"},
		{in: "", wantErr: "--coordinator or FOREGENT_COORDINATOR_URL is required"},
		{in: "   ", wantErr: "--coordinator or FOREGENT_COORDINATOR_URL is required"},
		{in: "foregent.example.com", wantErr: "unsupported coordinator URL scheme"},
		{in: "ftp://foregent.example.com", wantErr: "unsupported coordinator URL scheme"},
		{in: "https://", wantErr: "missing host"},
	}

	for _, tc := range tests {
		got, err := normalizeCoordinatorURL(tc.in)
		if tc.wantErr != "" {
			if err == nil {
				t.Errorf("normalizeCoordinatorURL(%q) = %q, want error containing %q", tc.in, got, tc.wantErr)
			} else if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("normalizeCoordinatorURL(%q) error = %q, want substring %q", tc.in, err.Error(), tc.wantErr)
			}
			continue
		}
		if err != nil {
			t.Errorf("normalizeCoordinatorURL(%q) unexpected error: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("normalizeCoordinatorURL(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestRunStatusAuthAndURLPrecedence(t *testing.T) {
	var gotPath, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"workers":[],"sessions":[],"queued_turns":0,"last_linear_webhook":"","last_github_webhook":""}`))
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/worker"

	tests := []struct {
		name     string
		args     []string
		env      map[string]string
		wantAuth string
	}{
		{
			name:     "env coordinator ws url and FOREGENT_ADMIN_TOKEN",
			args:     nil,
			env:      map[string]string{"FOREGENT_COORDINATOR_URL": wsURL, "FOREGENT_ADMIN_TOKEN": "env-admin"},
			wantAuth: "Bearer env-admin",
		},
		{
			name:     "flag token overrides FOREGENT_ADMIN_TOKEN",
			args:     []string{"--coordinator", srv.URL, "--token", "flag-admin"},
			env:      map[string]string{"FOREGENT_COORDINATOR_URL": "https://unused.invalid", "FOREGENT_ADMIN_TOKEN": "env-admin"},
			wantAuth: "Bearer flag-admin",
		},
		{
			name:     "no fallback to STATUS_TOKEN",
			args:     []string{"--coordinator", srv.URL},
			env:      map[string]string{"STATUS_TOKEN": "coordinator-secret"},
			wantAuth: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotPath, gotAuth = "", ""
			var out bytes.Buffer
			err := runStatus(tc.args, &out, func(k string) string { return tc.env[k] }, srv.Client(), time.Now)
			if err != nil {
				t.Fatalf("runStatus: %v", err)
			}
			if gotPath != "/api/status" {
				t.Errorf("request path = %q, want /api/status", gotPath)
			}
			if gotAuth != tc.wantAuth {
				t.Errorf("Authorization = %q, want %q", gotAuth, tc.wantAuth)
			}
		})
	}
}

func TestRunStatusErrors(t *testing.T) {
	t.Run("missing coordinator URL", func(t *testing.T) {
		var out bytes.Buffer
		err := runStatus(nil, &out, func(string) string { return "" }, nil, time.Now)
		if err == nil || !strings.Contains(err.Error(), "FOREGENT_COORDINATOR_URL") {
			t.Fatalf("err = %v, want missing coordinator error", err)
		}
	})

	t.Run("401 without token", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
		}))
		defer srv.Close()

		var out bytes.Buffer
		err := runStatus([]string{"--coordinator", srv.URL}, &out, func(string) string { return "" }, srv.Client(), time.Now)
		if err == nil || !strings.Contains(err.Error(), "401") || !strings.Contains(err.Error(), "FOREGENT_ADMIN_TOKEN") {
			t.Fatalf("err = %v, want 401 guidance", err)
		}
	})

	t.Run("401 with token does not leak token", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
		}))
		defer srv.Close()

		const secret = "super-secret-admin-token"
		var out bytes.Buffer
		err := runStatus([]string{"--coordinator", srv.URL, "--token", secret}, &out, func(string) string { return "" }, srv.Client(), time.Now)
		if err == nil || !strings.Contains(err.Error(), "401") {
			t.Fatalf("err = %v, want 401 error", err)
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("error leaked secret token: %v", err)
		}
	})

	t.Run("500 server error includes status and body", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "boom backend down", http.StatusInternalServerError)
		}))
		defer srv.Close()

		var out bytes.Buffer
		err := runStatus([]string{"--coordinator", srv.URL}, &out, func(string) string { return "" }, srv.Client(), time.Now)
		if err == nil || !strings.Contains(err.Error(), "500") || !strings.Contains(err.Error(), "boom backend down") {
			t.Fatalf("err = %v, want HTTP 500 with body", err)
		}
	})

	t.Run("invalid JSON rejected in --json and pretty modes", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("<html>not json</html>"))
		}))
		defer srv.Close()

		var out bytes.Buffer
		if err := runStatus([]string{"--coordinator", srv.URL, "--json"}, &out, func(string) string { return "" }, srv.Client(), time.Now); err == nil {
			t.Fatal("expected error for invalid JSON in --json mode")
		}
		if out.Len() != 0 {
			t.Fatalf("expected empty stdout on invalid JSON, got %q", out.String())
		}
		if err := runStatus([]string{"--coordinator", srv.URL}, &out, func(string) string { return "" }, srv.Client(), time.Now); err == nil {
			t.Fatal("expected error for invalid JSON in default mode")
		}
	})

	t.Run("unexpected positional arguments", func(t *testing.T) {
		var out bytes.Buffer
		err := runStatus([]string{"extra"}, &out, func(string) string { return "" }, nil, time.Now)
		if err == nil || !strings.Contains(err.Error(), "unexpected arguments") {
			t.Fatalf("err = %v, want unexpected arguments error", err)
		}
	})
}

func TestRunStatusFormatting(t *testing.T) {
	const rawPayload = `{
  "workers": [
    {"id":"devbox-1","tags":["devbox","rust"],"harnesses":["agy","claude","codex","pi"],"active_runs":1,"max_concurrent_runs":3},
    {"id":"devbox-2","tags":["devbox"],"harnesses":["agy","claude"],"active_runs":0,"max_concurrent_runs":3}
  ],
  "sessions": [
    {"linear_session_id":"sess-internal-1","issue_key":"JIM-42","repo":"foregent","harness":"agy","model":"gemini-4-neon-high","worker_id":"devbox-1","active_turn_id":"turn-internal-9","delegated":true},
    {"linear_session_id":"sess-internal-2","issue_key":"JIM-39","repo":"foregent","harness":"claude","worker_id":"devbox-1","delegated":false}
  ],
  "queued_turns": 1,
  "last_linear_webhook": "2026-12-29T13:52:10Z",
  "last_github_webhook": "2026-12-29T13:48:03Z"
}`
	fixedNow := time.Date(2026, 12, 29, 13, 54, 15, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(rawPayload))
	}))
	defer srv.Close()

	t.Run("default output", func(t *testing.T) {
		var out bytes.Buffer
		err := runStatus([]string{"--coordinator", srv.URL}, &out, func(string) string { return "" }, srv.Client(), func() time.Time { return fixedNow })
		if err != nil {
			t.Fatalf("runStatus: %v", err)
		}
		want := strings.Join([]string{
			"WORKERS (2)",
			"ID        SLOTS  HARNESSES            TAGS",
			"devbox-1  1/3    agy,claude,codex,pi  devbox,rust",
			"devbox-2  0/3    agy,claude           devbox",
			"",
			"SESSIONS (2)",
			"ISSUE   REPO      HARNESS/MODEL           WORKER    KIND       STATE",
			"JIM-42  foregent  agy/gemini-4-neon-high  devbox-1  delegated  running",
			"JIM-39  foregent  claude                  devbox-1  mention    idle",
			"",
		}, "\n")
		if out.String() != want {
			t.Fatalf("default output mismatch:\ngot:\n%s\nwant:\n%s", out.String(), want)
		}
		for _, forbidden := range []string{"sess-internal-1", "turn-internal-9", "COORDINATOR", "Queued turns"} {
			if strings.Contains(out.String(), forbidden) {
				t.Errorf("default output must not contain %q", forbidden)
			}
		}
	})

	for _, flagName := range []string{"-v", "--verbose"} {
		t.Run("verbose output "+flagName, func(t *testing.T) {
			var out bytes.Buffer
			err := runStatus([]string{"--coordinator", srv.URL, flagName}, &out, func(string) string { return "" }, srv.Client(), func() time.Time { return fixedNow })
			if err != nil {
				t.Fatalf("runStatus: %v", err)
			}
			want := strings.Join([]string{
				"WORKERS (2)",
				"ID        SLOTS  HARNESSES            TAGS",
				"devbox-1  1/3    agy,claude,codex,pi  devbox,rust",
				"devbox-2  0/3    agy,claude           devbox",
				"",
				"SESSIONS (2)",
				"ISSUE   REPO      HARNESS/MODEL           WORKER    KIND       STATE",
				"JIM-42  foregent  agy/gemini-4-neon-high  devbox-1  delegated  running",
				"JIM-39  foregent  claude                  devbox-1  mention    idle",
				"",
				"COORDINATOR",
				"Queued turns:         1",
				"Last Linear webhook:  2026-12-29T13:52:10Z (2m ago)",
				"Last GitHub webhook:  2026-12-29T13:48:03Z (6m ago)",
				"",
			}, "\n")
			if out.String() != want {
				t.Fatalf("verbose output mismatch:\ngot:\n%s\nwant:\n%s", out.String(), want)
			}
			for _, forbidden := range []string{"sess-internal-1", "turn-internal-9"} {
				if strings.Contains(out.String(), forbidden) {
					t.Errorf("verbose output must not contain %q", forbidden)
				}
			}
		})
	}

	t.Run("json output", func(t *testing.T) {
		var out bytes.Buffer
		err := runStatus([]string{"--coordinator", srv.URL, "--json"}, &out, func(string) string { return "" }, srv.Client(), func() time.Time { return fixedNow })
		if err != nil {
			t.Fatalf("runStatus: %v", err)
		}
		if out.String() != rawPayload+"\n" {
			t.Fatalf("--json output mismatch:\ngot:\n%s\nwant:\n%s", out.String(), rawPayload+"\n")
		}
	})
}

func TestRunStatusEmptyFormatting(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"workers":[],"sessions":null,"queued_turns":0,"last_linear_webhook":"","last_github_webhook":""}`))
	}))
	defer srv.Close()

	t.Run("default empty", func(t *testing.T) {
		var out bytes.Buffer
		if err := runStatus([]string{"--coordinator", srv.URL}, &out, func(string) string { return "" }, srv.Client(), time.Now); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
		want := "WORKERS (0)\n(none)\n\nSESSIONS (0)\n(none)\n"
		if out.String() != want {
			t.Fatalf("empty default mismatch:\ngot:\n%q\nwant:\n%q", out.String(), want)
		}
	})

	t.Run("verbose empty webhooks", func(t *testing.T) {
		var out bytes.Buffer
		if err := runStatus([]string{"--coordinator", srv.URL, "-v"}, &out, func(string) string { return "" }, srv.Client(), time.Now); err != nil {
			t.Fatalf("runStatus: %v", err)
		}
		want := strings.Join([]string{
			"WORKERS (0)",
			"(none)",
			"",
			"SESSIONS (0)",
			"(none)",
			"",
			"COORDINATOR",
			"Queued turns:         0",
			"Last Linear webhook:  never",
			"Last GitHub webhook:  never",
			"",
		}, "\n")
		if out.String() != want {
			t.Fatalf("empty verbose mismatch:\ngot:\n%s\nwant:\n%s", out.String(), want)
		}
	})
}
