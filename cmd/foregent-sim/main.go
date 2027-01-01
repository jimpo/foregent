package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/coordinator"
	"github.com/jimpo/foregent/internal/github"
	"github.com/jimpo/foregent/internal/harness"
	"github.com/jimpo/foregent/internal/linear"
	"github.com/jimpo/foregent/internal/sim"
	"github.com/jimpo/foregent/internal/worker"
)

// echoHarness is a zero-cost built-in Harness for instant smoke drives without LLM calls.
type echoHarness struct{}

func (echoHarness) Name() string { return "echo" }
func (echoHarness) Start(_ context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) (harness.RunHandle, error) {
	return &echoHandle{req: req, emit: emit}, nil
}

type echoHandle struct {
	req  harness.RunRequest
	emit func(harness.NormalizedEvent)
}

func (h *echoHandle) Steer(_ context.Context, msg string) error {
	h.emit(harness.NormalizedEvent{Kind: harness.EventThought, Body: "Received steer: " + msg})
	return nil
}
func (h *echoHandle) Stop(_ context.Context) error { return nil }
func (h *echoHandle) Wait() (harness.RunResult, error) {
	h.emit(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "inspect", Parameter: h.req.WorkDir})
	h.emit(harness.NormalizedEvent{Kind: harness.EventActionEnd, ToolName: "inspect", Parameter: h.req.WorkDir, Body: "ok"})
	return harness.RunResult{
		HarnessSessionID: "echo-thread-1",
		FinalText:        "Echo harness completed in " + h.req.WorkDir,
	}, nil
}

func main() {
	harnessName := flag.String("harness", "echo", "harness to run: echo, agy, claude, codex, pi")
	modelName := flag.String("model", "", "optional model override")
	repoPath := flag.String("repo", "", "optional existing bare/git repo path (default: temp bare repo)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	tmpDir, err := os.MkdirTemp("", "foregent-sim-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "mktemp: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	bare := *repoPath
	if bare == "" {
		bare, err = sim.InitBareGitRepo(tmpDir, "sim-repo")
		if err != nil {
			fmt.Fprintf(os.Stderr, "init bare repo: %v\n", err)
			os.Exit(1)
		}
	}

	harnesses := map[string]harness.Harness{"echo": echoHarness{}}
	for name, h := range harness.DefaultRegistry() {
		harnesses[name] = h
	}
	if _, ok := harnesses[*harnessName]; !ok {
		fmt.Fprintf(os.Stderr, "harness %q not available\n", *harnessName)
		os.Exit(1)
	}

	cfgTOML := fmt.Sprintf(`
default_harness = %q
default_model = %q

[repos.demo]
github = "sim/demo"
default_branch = "main"
merge_policy = "pr"
worker_tags = ["sim"]
`, *harnessName, *modelName)
	cfg, err := config.Parse([]byte(cfgTOML))
	if err != nil {
		fmt.Fprintf(os.Stderr, "config: %v\n", err)
		os.Exit(1)
	}

	s := sim.New("sim-linear-secret", "sim-gh-secret")
	defer s.Close()

	tp := linear.NewTokenProvider(s.URL(), "sim-cid", "sim-csec", nil)
	lc := linear.NewClient(s.URL(), tp, nil)

	ghAuth, err := github.NewAppAuth(github.AppAuthOptions{
		APIURL:        s.URL(),
		AppID:         s.GitHubAppID,
		PrivateKeyPEM: s.GitHubAppPrivateKeyPEM,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "github app auth: %v\n", err)
		os.Exit(1)
	}
	botID, err := ghAuth.BotIdentity(context.Background())
	if err != nil {
		fmt.Fprintf(os.Stderr, "github bot identity: %v\n", err)
		os.Exit(1)
	}

	coord := coordinator.New(coordinator.Options{
		Config:              cfg,
		LinearClient:        lc,
		LinearWebhookSecret: "sim-linear-secret",
		WorkerTokens:        []string{"sim-wk-token"},
		DebounceDelay:       100 * time.Millisecond,
		Logger:              logger,
		GitHubAuth:          ghAuth,
	})
	ghClient := github.NewClient(s.URL(), ghAuth, nil)
	ghClient.MergeabilityWait = 20 * time.Millisecond
	coord.SetGitHubHandler(github.NewWebhookHandler(cfg, "sim-gh-secret", botID.Login, ghClient, coord, logger))
	srv := httptest.NewServer(coord.Handler())
	s.CoordinatorURL = srv.URL
	defer func() {
		coord.Close()
		srv.Close()
	}()

	workRoot := filepath.Join(tmpDir, "workroot")
	gm := worker.NewGitManager(workRoot)
	gm.RepoURLFunc = func(slug string) string { return bare }

	wk, err := worker.New(worker.Options{
		WorkerID:          "sim-worker",
		CoordinatorURL:    "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/worker",
		Token:             "sim-wk-token",
		WorkRoot:          workRoot,
		Tags:              []string{"sim"},
		MaxConcurrentRuns: 2,
		Git:               gm,
		Harnesses:         harnesses,
		Logger:            logger,
		Summary:           worker.SummaryConfig{CLI: "none"},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "worker: %v\n", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = wk.Run(ctx) }()

	fmt.Printf("Foregent Sim ready (harness=%s, repo=%s, coordinator=%s)\n", *harnessName, bare, srv.URL)
	fmt.Println("Commands: create <title> | delegate <KEY> | mention <KEY> <msg> | reply <SESS> <msg> | stop <SESS> | wait <SESS> | activities <SESS> | state <KEY> <done|canceled> [app|human] | gh <review|ci-fail|push-main> <KEY> [msg] | status | quit")

	scanner := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("sim> ")
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		cmd := fields[0]
		switch cmd {
		case "quit", "exit":
			return
		case "create":
			title := strings.TrimSpace(strings.TrimPrefix(line, "create"))
			if title == "" {
				title = "Untitled Issue"
			}
			iss := s.CreateIssue(sim.CreateIssueOpts{Title: title})
			fmt.Printf("Created %s (branch=%s)\n", iss.Identifier, iss.BranchName)
		case "delegate":
			if len(fields) < 2 {
				fmt.Println("usage: delegate <KEY>")
				continue
			}
			sessID, err := s.DelegateIssue(fields[1])
			if err != nil {
				fmt.Printf("error: %v\n", err)
				continue
			}
			fmt.Printf("Delegated %s -> session %s\n", fields[1], sessID)
		case "mention":
			if len(fields) < 3 {
				fmt.Println("usage: mention <KEY> <comment>")
				continue
			}
			body := strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(line, "mention"), " "+fields[1]))
			sessID, err := s.MentionIssue(fields[1], body)
			if err != nil {
				fmt.Printf("error: %v\n", err)
				continue
			}
			fmt.Printf("Mentioned %s -> session %s\n", fields[1], sessID)
		case "reply":
			if len(fields) < 3 {
				fmt.Println("usage: reply <SESSION> <message>")
				continue
			}
			body := strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(line, "reply"), " "+fields[1]))
			if err := s.PromptSession(fields[1], body); err != nil {
				fmt.Printf("error: %v\n", err)
			}
		case "stop":
			if len(fields) < 2 {
				fmt.Println("usage: stop <SESSION>")
				continue
			}
			if err := s.StopSession(fields[1]); err != nil {
				fmt.Printf("error: %v\n", err)
			}
		case "wait":
			if len(fields) < 2 {
				fmt.Println("usage: wait <SESSION>")
				continue
			}
			wctx, wcancel := context.WithTimeout(ctx, 2*time.Minute)
			_, err := s.WaitForActivity(wctx, fields[1], func(list []sim.RecordedActivity) bool {
				for _, a := range list {
					if a.Content["type"] == "response" || a.Content["type"] == "error" || a.Content["type"] == "elicitation" {
						return true
					}
				}
				return false
			})
			wcancel()
			if err != nil {
				fmt.Printf("wait error: %v\n", err)
			}
		case "activities":
			if len(fields) < 2 {
				fmt.Println("usage: activities <SESSION>")
				continue
			}
			for i, a := range s.Activities(fields[1]) {
				eph := ""
				if a.Ephemeral != nil && *a.Ephemeral {
					eph = " [ephemeral]"
				}
				raw, _ := json.Marshal(a.Content)
				fmt.Printf("  %d. %s%s %s\n", i+1, a.Timestamp.Format("15:04:05"), eph, string(raw))
			}
		case "state":
			if len(fields) < 3 {
				fmt.Println("usage: state <KEY> <done|canceled> [app|human]")
				continue
			}
			actor := "human-1"
			if len(fields) >= 4 && fields[3] == "app" {
				actor = s.AppUserID
			}
			if err := s.UpdateIssueState(fields[1], fields[2], actor); err != nil {
				fmt.Printf("error: %v\n", err)
			}
		case "gh":
			if len(fields) < 3 {
				fmt.Println("usage: gh <review|ci-fail|push-main> <KEY> [msg]")
				continue
			}
			sub, key := fields[1], fields[2]
			branch := "agent/" + strings.ToLower(key)
			prNum := 1
			if _, digits, ok := strings.Cut(key, "-"); ok {
				var n int
				if _, serr := fmt.Sscanf(digits, "%d", &n); serr == nil && n > 0 {
					prNum = n
				}
			}
			switch sub {
			case "review":
				msg := "Please address this review."
				if len(fields) >= 4 {
					msg = strings.Join(fields[3:], " ")
				}
				err = s.SendGitHubWebhook("pull_request_review", map[string]any{
					"action":     "submitted",
					"repository": map[string]any{"full_name": "sim/demo"},
					"sender":     map[string]any{"login": "reviewer", "type": "User"},
					"review":     map[string]any{"state": "changes_requested", "body": msg, "author_association": "OWNER"},
					"pull_request": map[string]any{
						"number": prNum, "html_url": fmt.Sprintf("https://github.com/sim/demo/pull/%d", prNum),
						"head": map[string]any{"ref": branch, "repo": map[string]any{"full_name": "sim/demo"}},
					},
				})
			case "ci-fail":
				err = s.SendGitHubWebhook("workflow_run", map[string]any{
					"action":     "completed",
					"repository": map[string]any{"full_name": "sim/demo"},
					"sender":     map[string]any{"login": botID.Login, "type": "Bot"},
					"workflow_run": map[string]any{
						"name": "CI", "conclusion": "failure", "head_branch": branch, "head_sha": "abc123",
						"html_url":        "https://github.com/sim/demo/actions/runs/1",
						"head_repository": map[string]any{"full_name": "sim/demo"},
					},
				})
			case "push-main":
				s.AddPR("sim/demo", sim.SimPR{Number: prNum, HeadRef: branch, HeadRepo: "sim/demo", BaseRef: "main", Mergeable: "CONFLICTING", MergeStateStatus: "DIRTY"})
				err = s.SendGitHubWebhook("push", map[string]any{
					"ref":        "refs/heads/main",
					"repository": map[string]any{"full_name": "sim/demo"},
					"sender":     map[string]any{"login": "maintainer", "type": "User"},
					"commits":    []map[string]any{{"message": "Advance main"}},
				})
			default:
				fmt.Printf("unknown gh subcommand %q\n", sub)
				continue
			}
			if err != nil {
				fmt.Printf("error: %v\n", err)
			}
		case "status":
			resp, err := http.Get(srv.URL + "/api/status")
			if err != nil {
				fmt.Printf("error: %v\n", err)
				continue
			}
			var pretty any
			_ = json.NewDecoder(resp.Body).Decode(&pretty)
			resp.Body.Close()
			b, _ := json.MarshalIndent(pretty, "", "  ")
			fmt.Println(string(b))
		default:
			fmt.Printf("unknown command %q\n", cmd)
		}
	}
}
