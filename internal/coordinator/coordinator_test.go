package coordinator_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/coordinator"
	"github.com/jimpo/foregent/internal/harness"
	"github.com/jimpo/foregent/internal/linear"
	"github.com/jimpo/foregent/internal/protocol"
	"github.com/jimpo/foregent/internal/sim"
	"github.com/jimpo/foregent/internal/worker"
)

// fakeHarness is a programmable Harness for deterministic wire-level E2E tests.
type fakeHarness struct {
	name string
	run  func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) *fakeHandle
}

func (f *fakeHarness) Name() string { return f.name }
func (f *fakeHarness) Start(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) (harness.RunHandle, error) {
	return f.run(ctx, req, emit), nil
}

type fakeHandle struct {
	steerFn func(ctx context.Context, msg string) error
	stopFn  func(ctx context.Context) error
	waitFn  func() (harness.RunResult, error)
}

func (h *fakeHandle) Steer(ctx context.Context, msg string) error {
	if h.steerFn != nil {
		return h.steerFn(ctx, msg)
	}
	return nil
}

func (h *fakeHandle) Stop(ctx context.Context) error {
	if h.stopFn != nil {
		return h.stopFn(ctx)
	}
	return nil
}

func (h *fakeHandle) Wait() (harness.RunResult, error) {
	return h.waitFn()
}

type e2eEnv struct {
	t           *testing.T
	tmpDir      string
	bareRepo    string
	sim         *sim.Sim
	cfg         *config.Config
	coord       *coordinator.Coordinator
	coordServer *httptest.Server
	worker      *worker.Worker
	cancelWk    context.CancelFunc
	wkDone      chan error
}

func setupE2E(t *testing.T, tomlCfg string, maxConcurrent int, fh *fakeHarness) *e2eEnv {
	t.Helper()
	return setupE2EWithSummary(t, tomlCfg, maxConcurrent, fh, worker.SummaryConfig{CLI: "none"})
}

func setupE2EWithSummary(t *testing.T, tomlCfg string, maxConcurrent int, fh *fakeHarness, summary worker.SummaryConfig) *e2eEnv {
	t.Helper()
	tmp := t.TempDir()
	bare, err := sim.InitBareGitRepo(tmp, "demo")
	if err != nil {
		t.Fatalf("InitBareGitRepo: %v", err)
	}
	cfg, err := config.Parse([]byte(tomlCfg))
	if err != nil {
		t.Fatalf("config.Parse: %v", err)
	}

	s := sim.New("lin-sec", "gh-sec")
	t.Cleanup(s.Close)

	tp := linear.NewTokenProvider(s.URL(), "cid", "csec", nil)
	lc := linear.NewClient(s.URL(), tp, nil)

	coord := coordinator.New(coordinator.Options{
		Config:              cfg,
		LinearClient:        lc,
		LinearWebhookSecret: "lin-sec",
		WorkerTokens:        []string{"wk-tok"},
		StartupGrace:        2 * time.Second,
		CleanupTimeout:      2 * time.Second,
		DebounceDelay:       25 * time.Millisecond,
	})
	srv := httptest.NewServer(coord.Handler())
	t.Cleanup(srv.Close)
	s.CoordinatorURL = srv.URL

	workRoot := filepath.Join(tmp, "workroot")
	gm := worker.NewGitManager(workRoot)
	gm.RepoURLFunc = func(slug string) string { return bare }

	wk, err := worker.New(worker.Options{
		WorkerID:          "devbox-1",
		CoordinatorURL:    "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/worker",
		Token:             "wk-tok",
		WorkRoot:          workRoot,
		Tags:              []string{"devbox"},
		MaxConcurrentRuns: maxConcurrent,
		Git:               gm,
		Harnesses:         map[string]harness.Harness{fh.Name(): fh},
		Summary:           summary,
	})
	if err != nil {
		t.Fatalf("worker.New: %v", err)
	}

	wkCtx, cancelWk := context.WithCancel(context.Background())
	wkDone := make(chan error, 1)
	go func() { wkDone <- wk.Run(wkCtx) }()
	t.Cleanup(func() {
		cancelWk()
		<-wkDone
	})

	// Wait until worker is visible in /api/status.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := srv.Client().Get(srv.URL + "/api/status")
		if err == nil {
			var body [4096]byte
			n, _ := resp.Body.Read(body[:])
			resp.Body.Close()
			if strings.Contains(string(body[:n]), `"devbox-1"`) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}

	return &e2eEnv{
		t:           t,
		tmpDir:      tmp,
		bareRepo:    bare,
		sim:         s,
		cfg:         cfg,
		coord:       coord,
		coordServer: srv,
		worker:      wk,
		cancelWk:    cancelWk,
		wkDone:      wkDone,
	}
}

const singleRepoTOML = `
default_harness = "agy"

[repos.demo]
github = "jimpo/demo"
default_branch = "main"
merge_policy = "pr"
worker_tags = ["devbox"]
`

const multiRepoTOML = `
default_harness = "agy"

[repos.alpha]
github = "jimpo/alpha"
worker_tags = ["devbox"]
[repos.alpha.routing]
labels = ["alpha"]

[repos.beta]
github = "jimpo/beta"
worker_tags = ["devbox"]
[repos.beta.routing]
projects = ["BetaProj"]
`

func TestRoutingPrecedenceAndTags(t *testing.T) {
	cfg, err := config.Parse([]byte(multiRepoTOML))
	if err != nil {
		t.Fatal(err)
	}
	tags := coordinator.ParseIssueTags("Please fix [repo=beta#release-1] [harness=codex] [model=gpt-6.2-sol]")
	if tags.Repo != "beta" || tags.BaseBranch != "release-1" || tags.Harness != "codex" || tags.Model != "gpt-6.2-sol" {
		t.Fatalf("unexpected tags: %+v", tags)
	}

	// Description tag wins over label.
	repo, base, ok := coordinator.ResolveRepo(cfg, "", &linear.Issue{Labels: []string{"alpha"}}, tags)
	if !ok || repo.Name != "beta" || base != "release-1" {
		t.Fatalf("ResolveRepo tag = (%q, %q, %v)", repo.Name, base, ok)
	}

	// Existing repo is sticky and beats tags.
	repo, _, ok = coordinator.ResolveRepo(cfg, "alpha", &linear.Issue{}, tags)
	if !ok || repo.Name != "alpha" {
		t.Fatalf("ResolveRepo sticky = (%q, %v)", repo.Name, ok)
	}

	// Ambiguous returns false.
	if _, _, ok := coordinator.ResolveRepo(cfg, "", &linear.Issue{}, coordinator.IssueTags{}); ok {
		t.Fatal("expected ambiguous repo resolution to return false")
	}

	// Stateless selection matching.
	if r, ok := coordinator.MatchRepoSelection(cfg, "beta"); !ok || r.Name != "beta" {
		t.Fatalf("MatchRepoSelection failed: %+v %v", r, ok)
	}
}

func TestE2E_DelegationLifecycleAndActivityStreaming(t *testing.T) {
	var env *e2eEnv
	var seenEnv map[string]string
	var seenPrompt string
	var seenWorkDir string
	var mu sync.Mutex

	const wantSummary = "Inspecting the repository documentation."
	longParam := strings.Repeat("p", 250)
	fh := &fakeHarness{
		name: "agy",
		run: func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) *fakeHandle {
			mu.Lock()
			seenEnv = req.Env
			seenPrompt = req.Prompt
			seenWorkDir = req.WorkDir
			mu.Unlock()
			return &fakeHandle{
				waitFn: func() (harness.RunResult, error) {
					emit(harness.NormalizedEvent{Kind: harness.EventText, Body: "Looking at README.md"})
					emit(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "read_file", Parameter: "README.md"})
					emit(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "  ", Parameter: longParam})
					emit(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "run_command", Parameter: "foregent worker activity thought 'milestone'"})
					emit(harness.NormalizedEvent{Kind: harness.EventActionEnd, ToolName: "read_file", Parameter: "README.md", Body: "# demo"})

					// Wait for the periodic ephemeral summary thought to post before turn_done
					// (since turn_done's durable response drops any still-queued ephemeral items).
					waitCtx, cancelWait := context.WithTimeout(ctx, 3*time.Second)
					_, err := env.sim.WaitForActivity(waitCtx, req.Env["FOREGENT_LINEAR_SESSION_ID"], func(list []sim.RecordedActivity) bool {
						for _, a := range list {
							if a.Content["type"] == "thought" && a.Ephemeral != nil && *a.Ephemeral && a.Content["body"] == wantSummary {
								return true
							}
						}
						return false
					})
					cancelWait()
					if err != nil {
						return harness.RunResult{}, err
					}

					emit(harness.NormalizedEvent{Kind: harness.EventText, Body: "All done!"})
					return harness.RunResult{HarnessSessionID: "agy-thread-1"}, nil
				},
			}
		},
	}

	env = setupE2EWithSummary(t, singleRepoTOML, 2, fh, worker.SummaryConfig{
		Interval: 25 * time.Millisecond,
		CLI:      "claude",
		Run: func(ctx context.Context, prompt string) (string, error) {
			return wantSummary, nil
		},
	})
	iss := env.sim.CreateIssue(sim.CreateIssueOpts{
		Identifier:  "JIM-10",
		Title:       "Add widget",
		Description: "Implement widget carefully.",
		StateType:   "backlog",
	})

	sessID, err := env.sim.DelegateIssue(iss.Identifier)
	if err != nil {
		t.Fatalf("DelegateIssue: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	acts, err := env.sim.WaitForActivity(ctx, sessID, func(list []sim.RecordedActivity) bool {
		for _, a := range list {
			if a.Content["type"] == "response" {
				return true
			}
		}
		return false
	})
	if err != nil {
		t.Fatalf("WaitForActivity: %v (got %+v)", err, acts)
	}

	// Verify Issue transitioned from Backlog -> In Progress.
	updated, _ := env.sim.GetIssue("JIM-10")
	if updated.State.Type != "started" || updated.State.Name != "In Progress" {
		t.Fatalf("expected In Progress after delegation, got %+v", updated.State)
	}

	// Verify Coordinator drops EventActionStart/EventActionEnd and raw EventThought/EventText,
	// while posting the Worker's ephemeral summary thought with Ephemeral: true.
	var types []string
	var finalResp string
	var summaryThoughts []sim.RecordedActivity
	for _, a := range acts {
		tp, _ := a.Content["type"].(string)
		types = append(types, tp)
		if tp == "action" {
			t.Fatalf("expected zero action activities posted to Linear, got %+v", a)
		}
		if tp == "thought" {
			body, _ := a.Content["body"].(string)
			if body == "Looking at README.md" {
				t.Fatalf("unexpected raw Harness thought posted to Linear: %+v", a)
			}
			if body == wantSummary {
				if a.Ephemeral == nil || !*a.Ephemeral {
					t.Fatalf("expected summary thought to be ephemeral, got %+v", a)
				}
				summaryThoughts = append(summaryThoughts, a)
			}
		}
		if tp == "response" {
			finalResp, _ = a.Content["body"].(string)
		}
	}
	if len(summaryThoughts) == 0 {
		t.Fatalf("expected at least 1 ephemeral summary thought %q, got activities=%+v", wantSummary, acts)
	}
	if finalResp != "All done!" {
		t.Fatalf("final response = %q, want 'All done!' (activities=%+v)", finalResp, acts)
	}
	if len(types) == 0 || types[len(types)-1] != "response" {
		t.Fatalf("unexpected activity sequence: %s", strings.Join(types, ","))
	}

	mu.Lock()
	defer mu.Unlock()
	if !strings.HasPrefix(seenEnv["LINEAR_API_TOKEN"], "Bearer sim-token-") {
		t.Fatalf("expected Bearer LINEAR_API_TOKEN, got %q", seenEnv["LINEAR_API_TOKEN"])
	}
	if seenEnv["FOREGENT_LINEAR_USER_ID"] != env.sim.AppUserID {
		t.Fatalf("expected FOREGENT_LINEAR_USER_ID=%q, got %q", env.sim.AppUserID, seenEnv["FOREGENT_LINEAR_USER_ID"])
	}
	if seenEnv["FOREGENT_LINEAR_SESSION_ID"] != sessID {
		t.Fatalf("expected FOREGENT_LINEAR_SESSION_ID=%q, got %q", sessID, seenEnv["FOREGENT_LINEAR_SESSION_ID"])
	}
	for _, want := range []string{
		"JIM-10",
		"FOREGENT.md",
		"`foregent-worker` and `implement`",
		"file://",
		"https://github.com/<owner>/<repo>/blob/<ref>/<path>",
	} {
		if !strings.Contains(seenPrompt, want) {
			t.Fatalf("prompt missing %q:\n%s", want, seenPrompt)
		}
	}
	if _, err := os.Stat(filepath.Join(seenWorkDir, "README.md")); err != nil {
		t.Fatalf("worktree missing README.md: %v", err)
	}
}

func TestE2E_ElicitationNotClobberedOnTurnDone(t *testing.T) {
	var env *e2eEnv
	var turnCount int
	var mu sync.Mutex
	var summaryCall atomic.Int32
	const preElicitSummary = "Pre-elicitation summary."
	const postElicitSummary = "Post-elicitation summary."
	wantPlan := []linear.PlanEntry{
		{Content: "Orient issue", Status: linear.PlanStatusCompleted},
		{Content: "Ask clarifying question", Status: linear.PlanStatusInProgress},
		{Content: "Implement answer", Status: linear.PlanStatusPending},
	}
	fh := &fakeHarness{
		name: "agy",
		run: func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) *fakeHandle {
			mu.Lock()
			turnCount++
			n := turnCount
			mu.Unlock()
			return &fakeHandle{
				waitFn: func() (harness.RunResult, error) {
					if n == 2 {
						return harness.RunResult{HarnessSessionID: "t-elicit", FinalText: "Applied option A."}, nil
					}
					sessID := req.Env["FOREGENT_LINEAR_SESSION_ID"]

					// Trigger an ephemeral summary before elicitation and wait until it lands
					// in the simulator so we deterministically exercise both pre- and post-elicitation checks.
					emit(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "read_file", Parameter: "README.md"})
					waitCtx, cancelWait := context.WithTimeout(ctx, 3*time.Second)
					_, err := env.sim.WaitForActivity(waitCtx, sessID, func(list []sim.RecordedActivity) bool {
						for _, a := range list {
							if a.Content["type"] == "thought" && a.Content["body"] == preElicitSummary {
								return true
							}
						}
						return false
					})
					cancelWait()
					if err != nil {
						return harness.RunResult{}, err
					}

					// Exercise UpdateAgentSessionPlan against the simulator.
					if err := linear.UpdateAgentSessionPlan(ctx, env.sim.URL(), req.Env["LINEAR_API_TOKEN"], sessID, wantPlan, nil); err != nil {
						return harness.RunResult{}, err
					}

					// Simulate the lead agent calling `foregent worker activity elicitation` directly.
					payload, _ := json.Marshal(map[string]any{
						"query": `mutation CreateAgentActivity($input: AgentActivityCreateInput!) { agentActivityCreate(input: $input) { success agentActivity { id } } }`,
						"variables": map[string]any{
							"input": map[string]any{
								"agentSessionId": sessID,
								"content":        map[string]any{"type": "elicitation", "body": "Which option should I pick?"},
							},
						},
					})
					httpReq, err := http.NewRequest(http.MethodPost, env.sim.URL()+"/graphql", bytes.NewReader(payload))
					if err != nil {
						return harness.RunResult{}, err
					}
					httpReq.Header.Set("Authorization", req.Env["LINEAR_API_TOKEN"])
					httpReq.Header.Set("Content-Type", "application/json")
					resp, err := http.DefaultClient.Do(httpReq)
					if err != nil {
						return harness.RunResult{}, err
					}
					_ = resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						t.Errorf("direct elicitation HTTP status = %d", resp.StatusCode)
					}

					// Emit an event after elicitation so the summarizer emits a late ephemeral
					// thought; wait for its AgentSessionStatus check (#2) before returning so
					// turn_done doesn't drop it from the streamer queue before checking awaitingInput.
					emit(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "edit_file", Parameter: "ignored.go"})
					wait2Ctx, cancelWait2 := context.WithTimeout(ctx, 3*time.Second)
					_, err = env.sim.WaitForStatusCheck(wait2Ctx, sessID, 2)
					cancelWait2()
					if err != nil {
						return harness.RunResult{}, err
					}
					return harness.RunResult{HarnessSessionID: "t-elicit", FinalText: "Waiting for your answer."}, nil
				},
			}
		},
	}

	env = setupE2EWithSummary(t, singleRepoTOML, 2, fh, worker.SummaryConfig{
		Interval: 25 * time.Millisecond,
		CLI:      "claude",
		Run: func(ctx context.Context, prompt string) (string, error) {
			switch summaryCall.Add(1) {
			case 1:
				return preElicitSummary, nil
			case 2:
				return postElicitSummary, nil
			default:
				<-ctx.Done()
				return "", ctx.Err()
			}
		},
	})
	iss := env.sim.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-11", Title: "Needs clarification"})
	sessID, err := env.sim.DelegateIssue(iss.Identifier)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Wait deterministically for all 3 AgentSessionStatus checks:
	// 1. pre-elicitation ephemeral summary (active -> posted)
	// 2. late post-elicitation ephemeral summary (awaitingInput -> skipped)
	// 3. turn_done response (awaitingInput -> skipped)
	if _, err := env.sim.WaitForStatusCheck(ctx, sessID, 3); err != nil {
		t.Fatalf("expected 3 AgentSessionStatus checks (pre-summary, late-summary, turn_done): %v", err)
	}
	acts := env.sim.Activities(sessID)
	sawPreSummary := false
	sawElicit := false
	for _, a := range acts {
		if a.Content["type"] == "thought" && a.Content["body"] == preElicitSummary {
			if a.Ephemeral == nil || !*a.Ephemeral {
				t.Fatalf("expected pre-elicitation summary to be ephemeral, got %+v", a)
			}
			sawPreSummary = true
		}
		if a.Content["type"] == "thought" && a.Content["body"] == postElicitSummary {
			t.Fatalf("expected late ephemeral summary not to clobber elicitation, got activities=%+v", acts)
		}
		if a.Content["type"] == "elicitation" {
			sawElicit = true
		}
		if a.Content["type"] == "response" {
			t.Fatalf("expected turn_done not to clobber elicitation with response, got activities=%+v", acts)
		}
	}
	if !sawPreSummary || !sawElicit {
		t.Fatalf("expected pre-elicitation summary (%v) and elicitation (%v), got %+v", sawPreSummary, sawElicit, acts)
	}

	plans := env.sim.PlanUpdates(sessID)
	if len(plans) != 1 || !reflect.DeepEqual(plans[0].Entries, wantPlan) {
		t.Fatalf("recorded plan updates = %+v, want 1 update with %+v", plans, wantPlan)
	}

	// Follow-up human reply transitions status back to active; turn 2 MUST post response.
	if err := env.sim.PromptSession(sessID, "Pick option A"); err != nil {
		t.Fatal(err)
	}
	acts, err = env.sim.WaitForActivity(ctx, sessID, func(list []sim.RecordedActivity) bool {
		for _, a := range list {
			if a.Content["type"] == "response" && a.Content["body"] == "Applied option A." {
				return true
			}
		}
		return false
	})
	if err != nil {
		t.Fatalf("expected turn 2 response after reply to elicitation: %v (acts=%+v)", err, acts)
	}
}

func TestE2E_RepoSelectElicitation(t *testing.T) {
	fh := &fakeHarness{
		name: "agy",
		run: func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) *fakeHandle {
			return &fakeHandle{
				waitFn: func() (harness.RunResult, error) {
					return harness.RunResult{HarnessSessionID: "t1", FinalText: "Ran on selected repo"}, nil
				},
			}
		},
	}

	env := setupE2E(t, multiRepoTOML, 2, fh)
	iss := env.sim.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-20", Title: "Ambiguous"})
	sessID, err := env.sim.DelegateIssue(iss.Identifier)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = env.sim.WaitForActivity(ctx, sessID, func(list []sim.RecordedActivity) bool {
		for _, a := range list {
			if a.Content["type"] == "elicitation" && a.Signal == "select" {
				return true
			}
		}
		return false
	})
	if err != nil {
		t.Fatalf("expected select elicitation: %v", err)
	}

	if err := env.sim.PromptSession(sessID, "alpha"); err != nil {
		t.Fatal(err)
	}

	acts, err := env.sim.WaitForActivity(ctx, sessID, func(list []sim.RecordedActivity) bool {
		for _, a := range list {
			if a.Content["type"] == "response" {
				return true
			}
		}
		return false
	})
	if err != nil {
		t.Fatalf("expected response after repo selection: %v (%+v)", err, acts)
	}
}

func TestE2E_SteerRejectedFallsBackToFollowUpTurn(t *testing.T) {
	var mu sync.Mutex
	turnNum := 0
	var secondResumeID string
	var secondPrompt string
	turn1Started := make(chan struct{})
	releaseTurn1 := make(chan struct{})

	fh := &fakeHarness{
		name: "agy",
		run: func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) *fakeHandle {
			mu.Lock()
			turnNum++
			n := turnNum
			if n == 2 {
				secondResumeID = req.ResumeSessionID
				secondPrompt = req.Prompt
			}
			mu.Unlock()

			if n == 1 {
				close(turn1Started)
				return &fakeHandle{
					steerFn: func(ctx context.Context, msg string) error {
						return os.ErrClosed // reject steer -> Coordinator must queue follow-up!
					},
					waitFn: func() (harness.RunResult, error) {
						<-releaseTurn1
						return harness.RunResult{HarnessSessionID: "thread-xyz", FinalText: "Turn 1 done"}, nil
					},
				}
			}
			return &fakeHandle{
				waitFn: func() (harness.RunResult, error) {
					return harness.RunResult{HarnessSessionID: "thread-xyz", FinalText: "Turn 2 handled steer"}, nil
				},
			}
		},
	}

	env := setupE2E(t, singleRepoTOML, 2, fh)
	iss := env.sim.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-30", Title: "Steer fallback"})
	sessID, err := env.sim.DelegateIssue(iss.Identifier)
	if err != nil {
		t.Fatal(err)
	}

	<-turn1Started
	if err := env.sim.PromptSession(sessID, "Also check edge case B"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	close(releaseTurn1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = env.sim.WaitForActivity(ctx, sessID, func(list []sim.RecordedActivity) bool {
		for _, a := range list {
			if a.Content["type"] == "response" && a.Content["body"] == "Turn 2 handled steer" {
				return true
			}
		}
		return false
	})
	if err != nil {
		t.Fatalf("expected follow-up Turn 2 response: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if secondResumeID != "thread-xyz" {
		t.Fatalf("second turn ResumeSessionID = %q, want thread-xyz", secondResumeID)
	}
	if !strings.Contains(secondPrompt, "Also check edge case B") {
		t.Fatalf("second turn prompt missing steer text: %q", secondPrompt)
	}
}

func TestE2E_DirectPushAppDoneDefersCleanupUntilTurnDone(t *testing.T) {
	turnStarted := make(chan struct{})
	releaseTurn := make(chan struct{})
	stoppedCalled := false
	var mu sync.Mutex

	fh := &fakeHarness{
		name: "agy",
		run: func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) *fakeHandle {
			close(turnStarted)
			return &fakeHandle{
				stopFn: func(ctx context.Context) error {
					mu.Lock()
					stoppedCalled = true
					mu.Unlock()
					return nil
				},
				waitFn: func() (harness.RunResult, error) {
					<-releaseTurn
					return harness.RunResult{HarnessSessionID: "dp-1", FinalText: "Pushed directly to main."}, nil
				},
			}
		},
	}

	env := setupE2E(t, singleRepoTOML, 2, fh)
	iss := env.sim.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-40", Title: "Direct push"})
	sessID, err := env.sim.DelegateIssue(iss.Identifier)
	if err != nil {
		t.Fatal(err)
	}
	<-turnStarted

	// Simulate agent itself calling `linearis issues update JIM-40 --state Done` BEFORE ending its Turn.
	if err := env.sim.UpdateIssueState("JIM-40", "completed", env.sim.AppUserID); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	if stoppedCalled {
		t.Fatal("app-authored Done must NOT stop the active Turn")
	}
	mu.Unlock()

	// Worktree must still exist while Turn is running.
	wtDir := filepath.Join(env.tmpDir, "workroot", "worktrees", "jimpo", "demo", "JIM-40")
	if _, err := os.Stat(wtDir); err != nil {
		t.Fatalf("worktree removed prematurely while Turn active: %v", err)
	}

	// Now let the Turn finish; final response must be posted AND THEN worktree cleaned up.
	close(releaseTurn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = env.sim.WaitForActivity(ctx, sessID, func(list []sim.RecordedActivity) bool {
		for _, a := range list {
			if a.Content["type"] == "response" && a.Content["body"] == "Pushed directly to main." {
				return true
			}
		}
		return false
	})
	if err != nil {
		t.Fatalf("expected final response after deferred cleanup: %v", err)
	}

	// Wait briefly for cleanup_issue to remove the worktree.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(wtDir); os.IsNotExist(err) {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("expected worktree %s to be cleaned up after turn_done", wtDir)
}

func TestE2E_HumanCloseStopsActiveTurnImmediately(t *testing.T) {
	turnStarted := make(chan struct{})
	stopped := make(chan struct{})

	fh := &fakeHarness{
		name: "agy",
		run: func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) *fakeHandle {
			close(turnStarted)
			return &fakeHandle{
				stopFn: func(ctx context.Context) error {
					close(stopped)
					return nil
				},
				waitFn: func() (harness.RunResult, error) {
					<-stopped
					return harness.RunResult{HarnessSessionID: "hc-1", Interrupted: true}, nil
				},
			}
		},
	}

	env := setupE2E(t, singleRepoTOML, 2, fh)
	iss := env.sim.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-41", Title: "Human cancels"})
	sessID, err := env.sim.DelegateIssue(iss.Identifier)
	if err != nil {
		t.Fatal(err)
	}
	<-turnStarted

	// Human moves Issue to Canceled -> must stop immediately and post "Stopped.".
	if err := env.sim.UpdateIssueState("JIM-41", "canceled", "human-1"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = env.sim.WaitForActivity(ctx, sessID, func(list []sim.RecordedActivity) bool {
		for _, a := range list {
			if a.Content["type"] == "response" && a.Content["body"] == "Stopped." {
				return true
			}
		}
		return false
	})
	if err != nil {
		t.Fatalf("expected 'Stopped.' response on human cancel: %v", err)
	}
}

func TestE2E_CoordinatorRestartUnackedReplayAndGraceWindow(t *testing.T) {
	var mu sync.Mutex
	turnNum := 0
	turn1Started := make(chan struct{})
	releaseTurn1 := make(chan struct{})

	fh := &fakeHarness{
		name: "agy",
		run: func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) *fakeHandle {
			mu.Lock()
			turnNum++
			n := turnNum
			mu.Unlock()
			if n == 1 {
				close(turn1Started)
				return &fakeHandle{
					waitFn: func() (harness.RunResult, error) {
						<-releaseTurn1
						return harness.RunResult{HarnessSessionID: "survive-1", FinalText: "Finished while coordinator down"}, nil
					},
				}
			}
			return &fakeHandle{
				waitFn: func() (harness.RunResult, error) {
					return harness.RunResult{HarnessSessionID: "survive-1", FinalText: "Handled held prompt after restart"}, nil
				},
			}
		},
	}

	tmp := t.TempDir()
	bare, err := sim.InitBareGitRepo(tmp, "demo")
	if err != nil {
		t.Fatal(err)
	}
	cfg, _ := config.Parse([]byte(singleRepoTOML))
	s := sim.New("lin-sec", "gh-sec")
	defer s.Close()

	tp := linear.NewTokenProvider(s.URL(), "cid", "csec", nil)
	lc := linear.NewClient(s.URL(), tp, nil)

	// Coordinator #1 on a fixed local address? We can start Coordinator #1, close it,
	// and point a fresh Worker or use a proxy/listener reuse. Simplest: restart Coordinator
	// on the exact same TCP port!
	coord1 := coordinator.New(coordinator.Options{
		Config:              cfg,
		LinearClient:        lc,
		LinearWebhookSecret: "lin-sec",
		WorkerTokens:        []string{"wk-tok"},
		StartupGrace:        3 * time.Second,
	})
	srv1 := httptest.NewServer(coord1.Handler())
	addr := srv1.Listener.Addr().String()
	s.CoordinatorURL = srv1.URL

	workRoot := filepath.Join(tmp, "workroot")
	gm := worker.NewGitManager(workRoot)
	gm.RepoURLFunc = func(slug string) string { return bare }

	wk, err := worker.New(worker.Options{
		WorkerID:          "devbox-1",
		CoordinatorURL:    "ws://" + addr + "/ws/worker",
		Token:             "wk-tok",
		WorkRoot:          workRoot,
		Tags:              []string{"devbox"},
		MaxConcurrentRuns: 2,
		Git:               gm,
		Harnesses:         map[string]harness.Harness{"agy": fh},
		Summary:           worker.SummaryConfig{CLI: "none"},
	})
	if err != nil {
		t.Fatal(err)
	}
	wkCtx, cancelWk := context.WithCancel(context.Background())
	wkDone := make(chan error, 1)
	go func() { wkDone <- wk.Run(wkCtx) }()
	defer func() {
		cancelWk()
		<-wkDone
	}()

	time.Sleep(100 * time.Millisecond)

	iss := envSimCreate(s, "JIM-50")
	sessID, err := s.DelegateIssue(iss.Identifier)
	if err != nil {
		t.Fatal(err)
	}
	<-turn1Started

	// Shut down Coordinator #1 while Turn 1 is still running!
	coord1.Close()
	srv1.Close()

	// Finish Turn 1 while Coordinator is completely down -> TurnDone stays unacked in Worker.
	close(releaseTurn1)
	time.Sleep(100 * time.Millisecond)

	// Boot Coordinator #2 on the exact same address.
	coord2 := coordinator.New(coordinator.Options{
		Config:              cfg,
		LinearClient:        lc,
		LinearWebhookSecret: "lin-sec",
		WorkerTokens:        []string{"wk-tok"},
		StartupGrace:        3 * time.Second,
	})
	srv2 := httptest.NewUnstartedServer(coord2.Handler())
	ln, err := listenSameAddr(addr)
	if err != nil {
		t.Fatalf("re-listen %s: %v", addr, err)
	}
	srv2.Listener = ln
	srv2.Start()
	defer srv2.Close()
	s.CoordinatorURL = srv2.URL

	// Immediately send a prompted reply to Coordinator #2 BEFORE Worker reconnects (startup grace).
	if err := s.PromptSession(sessID, "Follow up during grace window"); err != nil {
		t.Fatal(err)
	}

	// Worker reconnects -> register delivers unacked TurnDone ("Finished while coordinator down")
	// AND Coordinator #2 replays the held prompt into Turn 2 ("Handled held prompt after restart")!
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	acts, err := s.WaitForActivity(ctx, sessID, func(list []sim.RecordedActivity) bool {
		has1, has2 := false, false
		for _, a := range list {
			if a.Content["type"] == "response" && a.Content["body"] == "Finished while coordinator down" {
				has1 = true
			}
			if a.Content["type"] == "response" && a.Content["body"] == "Handled held prompt after restart" {
				has2 = true
			}
		}
		return has1 && has2
	})
	if err != nil {
		t.Fatalf("expected both unacked Turn 1 response and Turn 2 grace-window response: %v (acts=%+v)", err, acts)
	}
}

func envSimCreate(s *sim.Sim, key string) linear.Issue {
	return s.CreateIssue(sim.CreateIssueOpts{Identifier: key, Title: "Test " + key})
}

func listenSameAddr(addr string) (net.Listener, error) {
	return net.Listen("tcp", addr)
}

type stubGitHubAuth struct {
	mu     sync.Mutex
	tokens map[string]string
	errs   map[string]error
	name   string
	email  string
	idErr  error
}

func (s *stubGitHubAuth) InstallationToken(_ context.Context, owner string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.errs[owner]; err != nil {
		return "", err
	}
	return s.tokens[owner], nil
}

func (s *stubGitHubAuth) GitIdentity(_ context.Context) (string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.name, s.email, s.idErr
}

func TestGitHubAuthDispatch_DotfilesAndFailure(t *testing.T) {
	cfg, err := config.Parse([]byte(`
default_harness = "agy"

[repos.demo]
github = "jimpo/demo"
default_branch = "main"
merge_policy = "pr"
worker_tags = ["devbox"]

[repos.demo.dotfiles]
repo = "otherorg/dotfiles"
`))
	if err != nil {
		t.Fatal(err)
	}

	s := sim.New("lin-sec", "gh-sec")
	t.Cleanup(s.Close)

	tp := linear.NewTokenProvider(s.URL(), "cid", "csec", nil)
	lc := linear.NewClient(s.URL(), tp, nil)

	auth := &stubGitHubAuth{
		tokens: map[string]string{
			"jimpo":    "tok-jimpo-main",
			"otherorg": "tok-otherorg-df",
		},
		errs:  make(map[string]error),
		name:  "foregent[bot]",
		email: "123456+foregent[bot]@users.noreply.github.com",
	}

	coord := coordinator.New(coordinator.Options{
		Config:              cfg,
		LinearClient:        lc,
		LinearWebhookSecret: "lin-sec",
		WorkerTokens:        []string{"wk-tok"},
		StartupGrace:        -1,
		DebounceDelay:       25 * time.Millisecond,
		GitHubAuth:          auth,
	})
	srv := httptest.NewServer(coord.Handler())
	t.Cleanup(func() {
		coord.Close()
		srv.Close()
	})
	s.CoordinatorURL = srv.URL

	// Connect a lightweight fake Worker over WebSocket so we can inspect exact StartTurnFrame payloads.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/worker"
	ws, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		HTTPHeader: map[string][]string{"Authorization": {"Bearer wk-tok"}},
	})
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	defer ws.CloseNow()

	regBytes, _ := protocol.MarshalFrame(protocol.RegisterFrame{
		Type:              protocol.TypeRegister,
		WorkerID:          "fake-wk",
		Tags:              []string{"devbox"},
		MaxConcurrentRuns: 4,
		Harnesses:         []string{"agy"},
	})
	if err := ws.Write(ctx, websocket.MessageText, regBytes); err != nil {
		t.Fatalf("write register: %v", err)
	}

	startTurns := make(chan protocol.StartTurnFrame, 8)
	go func() {
		for {
			_, data, err := ws.Read(ctx)
			if err != nil {
				return
			}
			var env protocol.Envelope
			if err := json.Unmarshal(data, &env); err == nil && env.Type == protocol.TypeStartTurn {
				var st protocol.StartTurnFrame
				if err := json.Unmarshal(data, &st); err == nil {
					startTurns <- st
				}
			}
		}
	}()

	completeTurn := func(st protocol.StartTurnFrame) {
		doneBytes, _ := protocol.MarshalFrame(protocol.TurnDoneFrame{
			Type:            protocol.TypeTurnDone,
			LinearSessionID: st.LinearSessionID,
			TurnID:          st.TurnID,
			Seq:             1,
			Status:          protocol.StatusCompleted,
			FinalText:       "done",
		})
		if err := ws.Write(ctx, websocket.MessageText, doneBytes); err != nil {
			t.Fatalf("write turn_done: %v", err)
		}
	}

	// 1. Cross-owner dotfiles fetches DotfilesToken for otherorg without putting it in Env.
	envSimCreate(s, "JIM-10")
	if _, err := s.DelegateIssue("JIM-10"); err != nil {
		t.Fatal(err)
	}
	var st1 protocol.StartTurnFrame
	select {
	case st1 = <-startTurns:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for StartTurnFrame #1")
	}
	if st1.Env["GITHUB_TOKEN"] != "tok-jimpo-main" {
		t.Fatalf("st1 GITHUB_TOKEN = %q, want tok-jimpo-main", st1.Env["GITHUB_TOKEN"])
	}
	if st1.DotfilesToken != "tok-otherorg-df" {
		t.Fatalf("st1 DotfilesToken = %q, want tok-otherorg-df", st1.DotfilesToken)
	}
	for k, v := range st1.Env {
		if strings.Contains(strings.ToLower(k), "dotfiles") || v == "tok-otherorg-df" {
			t.Fatalf("DotfilesToken leaked into StartTurnFrame.Env: %s=%q", k, v)
		}
	}
	completeTurn(st1)

	// 2. When dotfiles owner lookup fails, Coordinator still dispatches with empty DotfilesToken.
	auth.mu.Lock()
	auth.errs["otherorg"] = errors.New("not installed on otherorg")
	auth.mu.Unlock()

	envSimCreate(s, "JIM-11")
	if _, err := s.DelegateIssue("JIM-11"); err != nil {
		t.Fatal(err)
	}
	var st2 protocol.StartTurnFrame
	select {
	case st2 = <-startTurns:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for StartTurnFrame #2")
	}
	if st2.Env["GITHUB_TOKEN"] != "tok-jimpo-main" {
		t.Fatalf("st2 GITHUB_TOKEN = %q, want tok-jimpo-main", st2.Env["GITHUB_TOKEN"])
	}
	if st2.DotfilesToken != "" {
		t.Fatalf("st2 DotfilesToken = %q, want empty", st2.DotfilesToken)
	}
	completeTurn(st2)

	// 3. When InstallationToken fails for main repo owner, Coordinator posts Linear error
	// activity and releases the Issue lock cleanly so a retry dispatches normally.
	auth.mu.Lock()
	auth.errs["jimpo"] = errors.New("installation suspended")
	auth.mu.Unlock()

	envSimCreate(s, "JIM-12")
	sess12, err := s.DelegateIssue("JIM-12")
	if err != nil {
		t.Fatal(err)
	}
	acts, err := s.WaitForActivity(ctx, sess12, func(list []sim.RecordedActivity) bool {
		for _, a := range list {
			if a.Content["type"] == "error" {
				return true
			}
		}
		return false
	})
	if err != nil {
		t.Fatalf("timed out waiting for error activity on JIM-12: %v", err)
	}
	var errBody string
	for _, a := range acts {
		if a.Content["type"] == "error" {
			errBody, _ = a.Content["body"].(string)
		}
	}
	if !strings.Contains(errBody, "Failed to obtain GitHub App credentials for jimpo") {
		t.Fatalf("unexpected error activity body: %q", errBody)
	}
	if strings.Contains(errBody, "tok-jimpo-main") {
		t.Fatalf("error activity leaked token: %q", errBody)
	}

	// Restore main owner auth and verify Issue lock was released by dispatching a retry.
	auth.mu.Lock()
	delete(auth.errs, "jimpo")
	auth.mu.Unlock()
	if err := s.PromptSession(sess12, "retry after auth restored"); err != nil {
		t.Fatal(err)
	}
	select {
	case st3 := <-startTurns:
		if st3.IssueKey != "JIM-12" || st3.Env["GITHUB_TOKEN"] != "tok-jimpo-main" {
			t.Fatalf("unexpected retry StartTurnFrame: %+v", st3)
		}
		completeTurn(st3)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for retry StartTurnFrame after failed auth dispatch (Issue lock not released?)")
	}
}

func TestStatusIncludesSessionModel(t *testing.T) {
	cfg, err := config.Parse([]byte(singleRepoTOML))
	if err != nil {
		t.Fatal(err)
	}
	coord := coordinator.New(coordinator.Options{
		Config:       cfg,
		WorkerTokens: []string{"wk-tok"},
	})
	srv := httptest.NewServer(coord.Handler())
	t.Cleanup(func() {
		coord.Close()
		srv.Close()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/worker"
	ws, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		HTTPHeader: map[string][]string{"Authorization": {"Bearer wk-tok"}},
	})
	if err != nil {
		t.Fatalf("websocket.Dial: %v", err)
	}
	defer ws.CloseNow()

	regBytes, err := protocol.MarshalFrame(protocol.RegisterFrame{
		Type:              protocol.TypeRegister,
		WorkerID:          "devbox-1",
		Tags:              []string{"devbox"},
		MaxConcurrentRuns: 3,
		Harnesses:         []string{"agy", "claude"},
		Sessions: []protocol.SessionInfo{
			{
				LinearSessionID: "sess-1",
				IssueKey:        "JIM-42",
				Repo:            "demo",
				Harness:         "agy",
				Model:           "gemini-4-neon-high",
				Delegated:       true,
				ActiveTurnID:    "turn-1",
				CreatedAt:       time.Now().UTC(),
			},
			{
				LinearSessionID: "sess-2",
				IssueKey:        "JIM-39",
				Repo:            "demo",
				Harness:         "claude",
				Delegated:       false,
				CreatedAt:       time.Now().UTC(),
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ws.Write(ctx, websocket.MessageText, regBytes); err != nil {
		t.Fatalf("ws.Write register: %v", err)
	}

	var payload struct {
		Sessions []map[string]any `json:"sessions"`
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := srv.Client().Get(srv.URL + "/api/status")
		if err != nil {
			t.Fatalf("GET /api/status: %v", err)
		}
		err = json.NewDecoder(resp.Body).Decode(&payload)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("decode /api/status: %v", err)
		}
		if len(payload.Sessions) == 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(payload.Sessions) != 2 {
		t.Fatalf("got %d sessions, want 2", len(payload.Sessions))
	}

	byID := make(map[string]map[string]any, len(payload.Sessions))
	for _, s := range payload.Sessions {
		id, _ := s["linear_session_id"].(string)
		byID[id] = s
	}

	if got := byID["sess-1"]["model"]; got != "gemini-4-neon-high" {
		t.Fatalf("sess-1 model = %v, want %q", got, "gemini-4-neon-high")
	}
	if _, exists := byID["sess-2"]["model"]; exists {
		t.Fatalf("sess-2 model should be omitted when empty, got %v", byID["sess-2"]["model"])
	}
}

func TestE2E_TurnEnvAssigneeInheritance(t *testing.T) {
	type capturedTurn struct {
		env    map[string]string
		prompt string
	}
	var mu sync.Mutex
	turnsBySession := make(map[string][]capturedTurn)

	fh := &fakeHarness{
		name: "agy",
		run: func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) *fakeHandle {
			envCopy := make(map[string]string, len(req.Env))
			for k, v := range req.Env {
				envCopy[k] = v
			}
			sessID := req.Env["FOREGENT_LINEAR_SESSION_ID"]
			mu.Lock()
			turnsBySession[sessID] = append(turnsBySession[sessID], capturedTurn{
				env:    envCopy,
				prompt: req.Prompt,
			})
			turnIdx := len(turnsBySession[sessID])
			mu.Unlock()
			return &fakeHandle{
				waitFn: func() (harness.RunResult, error) {
					return harness.RunResult{
						HarnessSessionID: "thread-" + sessID,
						FinalText:        "done-" + string(rune('0'+turnIdx)),
					}, nil
				},
			}
		},
	}

	env := setupE2E(t, singleRepoTOML, 3, fh)

	waitResponses := func(sessID string, wantCount int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := env.sim.WaitForActivity(ctx, sessID, func(list []sim.RecordedActivity) bool {
			count := 0
			for _, a := range list {
				if a.Content["type"] == "response" {
					count++
				}
			}
			return count >= wantCount
		})
		if err != nil {
			t.Fatalf("WaitForActivity(%s, %d): %v", sessID, wantCount, err)
		}
	}

	// 1. Human-assigned issue: initial turn and follow-up turn both receive FOREGENT_LINEAR_ASSIGNEE_ID.
	humanIss := env.sim.CreateIssue(sim.CreateIssueOpts{
		Identifier:  "JIM-352",
		Title:       "Human assigned",
		Description: "Decompose into sub-issues.",
		Assignee:    &linear.User{ID: "human-42", Name: "Jim Posen"},
	})
	humanSess, err := env.sim.DelegateIssue(humanIss.Identifier)
	if err != nil {
		t.Fatalf("DelegateIssue(JIM-352): %v", err)
	}
	waitResponses(humanSess, 1)

	if err := env.sim.PromptSession(humanSess, "Continue decomposing."); err != nil {
		t.Fatalf("PromptSession(JIM-352): %v", err)
	}
	waitResponses(humanSess, 2)

	// 2. Issue assigned to the Foregent app user itself: must NOT inject FOREGENT_LINEAR_ASSIGNEE_ID.
	appIss := env.sim.CreateIssue(sim.CreateIssueOpts{
		Identifier:  "JIM-353",
		Title:       "Bot assigned",
		Description: "Assigned to app user.",
		Assignee:    &linear.User{ID: env.sim.AppUserID, Name: "Foregent"},
	})
	appSess, err := env.sim.DelegateIssue(appIss.Identifier)
	if err != nil {
		t.Fatalf("DelegateIssue(JIM-353): %v", err)
	}
	waitResponses(appSess, 1)

	// 3. Unassigned issue: must NOT inject FOREGENT_LINEAR_ASSIGNEE_ID or Assignee prompt line.
	unassignedIss := env.sim.CreateIssue(sim.CreateIssueOpts{
		Identifier:  "JIM-354",
		Title:       "Unassigned",
		Description: "No assignee.",
	})
	unassignedSess, err := env.sim.DelegateIssue(unassignedIss.Identifier)
	if err != nil {
		t.Fatalf("DelegateIssue(JIM-354): %v", err)
	}
	waitResponses(unassignedSess, 1)

	mu.Lock()
	defer mu.Unlock()

	humanTurns := turnsBySession[humanSess]
	if len(humanTurns) != 2 {
		t.Fatalf("expected 2 turns for JIM-352, got %d", len(humanTurns))
	}
	if got := humanTurns[0].env["FOREGENT_LINEAR_ASSIGNEE_ID"]; got != "human-42" {
		t.Fatalf("initial turn FOREGENT_LINEAR_ASSIGNEE_ID = %q, want %q", got, "human-42")
	}
	if got := humanTurns[1].env["FOREGENT_LINEAR_ASSIGNEE_ID"]; got != "human-42" {
		t.Fatalf("follow-up turn FOREGENT_LINEAR_ASSIGNEE_ID = %q, want %q", got, "human-42")
	}
	if !strings.Contains(humanTurns[0].prompt, "Assignee: Jim Posen\n") {
		t.Fatalf("JIM-352 initial prompt missing Assignee line:\n%s", humanTurns[0].prompt)
	}

	appTurns := turnsBySession[appSess]
	if len(appTurns) != 1 {
		t.Fatalf("expected 1 turn for JIM-353, got %d", len(appTurns))
	}
	if val, ok := appTurns[0].env["FOREGENT_LINEAR_ASSIGNEE_ID"]; ok {
		t.Fatalf("expected FOREGENT_LINEAR_ASSIGNEE_ID to be omitted when assigned to app user, got %q", val)
	}

	unassignedTurns := turnsBySession[unassignedSess]
	if len(unassignedTurns) != 1 {
		t.Fatalf("expected 1 turn for JIM-354, got %d", len(unassignedTurns))
	}
	if val, ok := unassignedTurns[0].env["FOREGENT_LINEAR_ASSIGNEE_ID"]; ok {
		t.Fatalf("expected FOREGENT_LINEAR_ASSIGNEE_ID to be omitted for unassigned issue, got %q", val)
	}
	if strings.Contains(unassignedTurns[0].prompt, "Assignee:") {
		t.Fatalf("unexpected Assignee line in unassigned prompt:\n%s", unassignedTurns[0].prompt)
	}
}
