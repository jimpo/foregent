package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"text/tabwriter"
	"time"
)

const (
	defaultStatusTimeout = 15 * time.Second
	maxStatusBodyBytes   = 4 << 20
)

type statusResponse struct {
	Workers           []statusWorker  `json:"workers"`
	Sessions          []statusSession `json:"sessions"`
	QueuedTurns       int             `json:"queued_turns"`
	LastLinearWebhook string          `json:"last_linear_webhook"`
	LastGitHubWebhook string          `json:"last_github_webhook"`
}

type statusWorker struct {
	ID                string   `json:"id"`
	Tags              []string `json:"tags,omitempty"`
	Harnesses         []string `json:"harnesses,omitempty"`
	ActiveRuns        int      `json:"active_runs"`
	MaxConcurrentRuns int      `json:"max_concurrent_runs"`
}

type statusSession struct {
	IssueKey     string `json:"issue_key"`
	Repo         string `json:"repo,omitempty"`
	Harness      string `json:"harness,omitempty"`
	Model        string `json:"model,omitempty"`
	WorkerID     string `json:"worker_id,omitempty"`
	ActiveTurnID string `json:"active_turn_id,omitempty"`
	Delegated    bool   `json:"delegated"`
}

func runStatus(args []string, out io.Writer, getenv func(string) string, client *http.Client, now func() time.Time) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	coordFlag := fs.String("coordinator", "", "Coordinator URL (or FOREGENT_COORDINATOR_URL)")
	tokenFlag := fs.String("token", "", "Admin Bearer token (or FOREGENT_ADMIN_TOKEN)")
	jsonOut := fs.Bool("json", false, "print raw /api/status JSON payload")
	var verbose bool
	fs.BoolVar(&verbose, "v", false, "include Coordinator queue and webhook metadata")
	fs.BoolVar(&verbose, "verbose", false, "include Coordinator queue and webhook metadata")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}

	rawURL := strings.TrimSpace(*coordFlag)
	if rawURL == "" && getenv != nil {
		rawURL = strings.TrimSpace(getenv("FOREGENT_COORDINATOR_URL"))
	}
	baseURL, err := normalizeCoordinatorURL(rawURL)
	if err != nil {
		return err
	}

	token := strings.TrimSpace(*tokenFlag)
	if token == "" && getenv != nil {
		token = strings.TrimSpace(getenv("FOREGENT_ADMIN_TOKEN"))
	}

	if client == nil {
		client = &http.Client{Timeout: defaultStatusTimeout}
	}
	if now == nil {
		now = time.Now
	}

	body, err := fetchStatus(context.Background(), client, baseURL+"/api/status", token)
	if err != nil {
		return err
	}

	if *jsonOut {
		if !json.Valid(body) {
			return fmt.Errorf("coordinator returned invalid JSON")
		}
		_, err := fmt.Fprintf(out, "%s\n", bytes.TrimSpace(body))
		return err
	}

	var st statusResponse
	if err := json.Unmarshal(body, &st); err != nil {
		return fmt.Errorf("decode status response: %w", err)
	}
	return writeStatus(out, st, verbose, now())
}

func normalizeCoordinatorURL(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", fmt.Errorf("--coordinator or FOREGENT_COORDINATOR_URL is required")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid coordinator URL %q: %w", raw, err)
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
		u.Scheme = strings.ToLower(u.Scheme)
	case "ws":
		u.Scheme = "http"
	case "wss":
		u.Scheme = "https"
	default:
		return "", fmt.Errorf("unsupported coordinator URL scheme %q (expected http, https, ws, or wss)", u.Scheme)
	}
	if u.Host == "" {
		return "", fmt.Errorf("invalid coordinator URL %q: missing host", raw)
	}
	u.Path = strings.TrimRight(u.Path, "/")
	u.Path = strings.TrimSuffix(u.Path, "/ws/worker")
	u.Path = strings.TrimRight(u.Path, "/")
	u.RawPath = ""
	u.RawQuery = ""
	u.Fragment = ""
	return u.String(), nil
}

func fetchStatus(ctx context.Context, client *http.Client, endpoint, token string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build status request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch status: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxStatusBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read status response: %w", err)
	}
	if len(body) > maxStatusBodyBytes {
		return nil, fmt.Errorf("status response exceeded %d bytes", maxStatusBodyBytes)
	}

	if resp.StatusCode == http.StatusUnauthorized {
		if token == "" {
			return nil, fmt.Errorf("unauthorized (HTTP 401): set --token or FOREGENT_ADMIN_TOKEN")
		}
		return nil, fmt.Errorf("unauthorized (HTTP 401): invalid admin token")
	}
	if resp.StatusCode != http.StatusOK {
		msg := strings.Join(strings.Fields(string(body)), " ")
		if len(msg) > 200 {
			msg = msg[:200] + "..."
		}
		if msg != "" {
			return nil, fmt.Errorf("coordinator returned HTTP %d: %s", resp.StatusCode, msg)
		}
		return nil, fmt.Errorf("coordinator returned HTTP %d", resp.StatusCode)
	}
	return body, nil
}

func writeStatus(out io.Writer, st statusResponse, verbose bool, now time.Time) error {
	var buf bytes.Buffer

	fmt.Fprintf(&buf, "WORKERS (%d)\n", len(st.Workers))
	if len(st.Workers) == 0 {
		buf.WriteString("(none)\n")
	} else {
		tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "ID\tSLOTS\tHARNESSES\tTAGS")
		for _, w := range st.Workers {
			fmt.Fprintf(tw, "%s\t%d/%d\t%s\t%s\n",
				dashIfEmpty(w.ID),
				w.ActiveRuns, w.MaxConcurrentRuns,
				dashIfEmpty(strings.Join(w.Harnesses, ",")),
				dashIfEmpty(strings.Join(w.Tags, ",")),
			)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}

	fmt.Fprintf(&buf, "\nSESSIONS (%d)\n", len(st.Sessions))
	if len(st.Sessions) == 0 {
		buf.WriteString("(none)\n")
	} else {
		tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "ISSUE\tREPO\tHARNESS/MODEL\tWORKER\tKIND\tSTATE")
		for _, s := range st.Sessions {
			kind := "mention"
			if s.Delegated {
				kind = "delegated"
			}
			state := "idle"
			if s.ActiveTurnID != "" {
				state = "running"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
				dashIfEmpty(s.IssueKey),
				dashIfEmpty(s.Repo),
				formatHarnessModel(s.Harness, s.Model),
				dashIfEmpty(s.WorkerID),
				kind,
				state,
			)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}

	if verbose {
		buf.WriteString("\nCOORDINATOR\n")
		tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
		fmt.Fprintf(tw, "Queued turns:\t%d\n", st.QueuedTurns)
		fmt.Fprintf(tw, "Last Linear webhook:\t%s\n", formatWebhookTime(st.LastLinearWebhook, now))
		fmt.Fprintf(tw, "Last GitHub webhook:\t%s\n", formatWebhookTime(st.LastGitHubWebhook, now))
		if err := tw.Flush(); err != nil {
			return err
		}
	}

	_, err := out.Write(buf.Bytes())
	return err
}

func formatHarnessModel(harness, model string) string {
	switch {
	case harness != "" && model != "":
		return harness + "/" + model
	case harness != "":
		return harness
	case model != "":
		return model
	default:
		return "-"
	}
}

func formatWebhookTime(raw string, now time.Time) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "never"
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return raw
	}
	d := now.Sub(t)
	if d < 0 {
		return raw
	}
	return fmt.Sprintf("%s (%s ago)", raw, formatRelativeAge(d))
}

func formatRelativeAge(d time.Duration) string {
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd", int(d.Hours()/24))
	}
}

func dashIfEmpty(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
