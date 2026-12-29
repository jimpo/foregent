package worker

import (
	"context"
	"encoding/base64"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jimpo/foregent/internal/harness"
	"github.com/jimpo/foregent/internal/protocol"
)

type quickHarness struct {
	started chan string
}

func (q *quickHarness) Name() string { return "agy" }
func (q *quickHarness) Start(_ context.Context, req harness.RunRequest, _ func(harness.NormalizedEvent)) (harness.RunHandle, error) {
	q.started <- req.WorkDir
	return &quickHandle{}, nil
}

type quickHandle struct{}

func (*quickHandle) Steer(context.Context, string) error { return nil }
func (*quickHandle) Stop(context.Context) error          { return nil }
func (*quickHandle) Wait() (harness.RunResult, error) {
	return harness.RunResult{HarnessSessionID: "h-1", FinalText: "ok"}, nil
}

// Regression test for Opus M1 Round 2 blocker #1: a start_turn arriving while
// cleanup_issue (teardown_cmd + worktree remove) is running on the same Issue
// must wait until cleanup finishes before writing sessions.json or using the Worktree.
func TestWorkerSerializesCleanupBeforeNewStartTurn(t *testing.T) {
	tmp := t.TempDir()
	bare := initBareRepo(t, tmp)
	workRoot := filepath.Join(tmp, "workroot")
	gm := NewGitManager(workRoot)
	gm.RepoURLFunc = func(string) string { return bare }

	qh := &quickHarness{started: make(chan string, 1)}
	w, err := New(Options{
		WorkerID:  "w1",
		WorkRoot:  workRoot,
		Git:       gm,
		Harnesses: map[string]harness.Harness{"agy": qh},
	})
	if err != nil {
		t.Fatal(err)
	}

	spec := protocol.RepoSpec{
		Name:          "demo",
		GitHub:        "jimpo/demo",
		DefaultBranch: "main",
		MergePolicy:   "pr",
	}
	// Pre-create a ready worktree.
	wt, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-99", "jim-99", "main", false, "", "")
	if err != nil {
		t.Fatal(err)
	}
	_ = w.sessions.MarkWorktreeSetupOK("jimpo/demo", "JIM-99", true)
	teardownDone := filepath.Join(tmp, "teardown-done")

	// Start cleanup with a slow teardown_cmd, then immediately dispatch start_turn.
	w.startCleanupIssue(context.Background(), protocol.CleanupIssueFrame{
		Type:        protocol.TypeCleanupIssue,
		IssueKey:    "JIM-99",
		RepoGitHub:  "jimpo/demo",
		TeardownCmd: "sleep 0.25 && touch " + teardownDone,
	})
	w.handleStartTurn(context.Background(), protocol.StartTurnFrame{
		Type:            protocol.TypeStartTurn,
		LinearSessionID: "sess-new",
		TurnID:          "turn-new",
		IssueKey:        "JIM-99",
		IsInitial:       true,
		Prompt:          "go",
		RepoSpec:        spec,
		BranchName:      "jim-99",
		BaseBranch:      "main",
		Harness:         "agy",
	})

	select {
	case dir := <-qh.started:
		// By the time the new Harness starts, teardown MUST have finished and worktree recreated cleanly.
		if _, err := os.Stat(teardownDone); err != nil {
			t.Fatalf("new Turn started BEFORE teardown_cmd completed!")
		}
		if dir != wt {
			t.Fatalf("unexpected worktree path %q (want %q)", dir, wt)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for new Turn to start after cleanup")
	}

	w.turnWG.Wait()
	if _, ok := w.sessions.Get("sess-new"); !ok {
		t.Fatal("expected sess-new to survive in sessions.json (not deleted by stale cleanup)")
	}
}

type slowStopHandle struct {
	delay time.Duration
	done  chan struct{}
}

func (*slowStopHandle) Steer(context.Context, string) error { return nil }
func (h *slowStopHandle) Stop(context.Context) error {
	time.Sleep(h.delay)
	close(h.done)
	return nil
}
func (h *slowStopHandle) Wait() (harness.RunResult, error) {
	<-h.done
	return harness.RunResult{HarnessSessionID: "h-slow"}, nil
}

func TestStopAllActiveTurnsParallel(t *testing.T) {
	w, err := New(Options{
		WorkerID:  "w-stop",
		WorkRoot:  t.TempDir(),
		Harnesses: map[string]harness.Harness{"agy": &quickHarness{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	const n = 4
	const perStop = 150 * time.Millisecond
	for i := 0; i < n; i++ {
		id := "turn-" + string(rune('a'+i))
		w.activeTurns[id] = &activeTurn{
			turnID:      id,
			handle:      &slowStopHandle{delay: perStop, done: make(chan struct{})},
			cancelSetup: func() {},
		}
	}

	start := time.Now()
	w.stopAllActiveTurns()
	elapsed := time.Since(start)

	if elapsed >= 3*perStop {
		t.Fatalf("stopAllActiveTurns took %v for %d handles (%v each) — appears serial", elapsed, n, perStop)
	}
	for id, at := range w.activeTurns {
		if !at.isStopped() {
			t.Fatalf("turn %s not marked stopped", id)
		}
	}
}

type captureReqHarness struct {
	reqs chan harness.RunRequest
}

func (c *captureReqHarness) Name() string { return "agy" }
func (c *captureReqHarness) Start(_ context.Context, req harness.RunRequest, _ func(harness.NormalizedEvent)) (harness.RunHandle, error) {
	c.reqs <- req
	return &quickHandle{}, nil
}

func TestWorkerInjectsGitAuthEnvAndCommitIdentity(t *testing.T) {
	tmp := t.TempDir()
	bare := initBareRepo(t, tmp)
	workRoot := filepath.Join(tmp, "workroot")
	gm := NewGitManager(workRoot)
	gm.RepoURLFunc = func(string) string { return bare }

	// Pre-populate GIT_CONFIG_COUNT=1 in the process env and verify Worker appends
	// GitHub auth at index 1 while preserving index 0.
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "core.autocrlf")
	t.Setenv("GIT_CONFIG_VALUE_0", "false")

	ch := &captureReqHarness{reqs: make(chan harness.RunRequest, 1)}
	w, err := New(Options{
		WorkerID:  "w-auth",
		WorkRoot:  workRoot,
		Git:       gm,
		Harnesses: map[string]harness.Harness{"agy": ch},
	})
	if err != nil {
		t.Fatal(err)
	}

	const ghTok = "ghs_test_token_123"
	const dfTok = "ghs_dotfiles_secret_456"
	const botName = "foregent[bot]"
	const botEmail = "123456+foregent[bot]@users.noreply.github.com"

	frameEnv := map[string]string{
		"GITHUB_TOKEN":        ghTok,
		"GIT_AUTHOR_NAME":     botName,
		"GIT_COMMITTER_NAME":  botName,
		"GIT_AUTHOR_EMAIL":    botEmail,
		"GIT_COMMITTER_EMAIL": botEmail,
	}

	w.handleStartTurn(context.Background(), protocol.StartTurnFrame{
		Type:            protocol.TypeStartTurn,
		LinearSessionID: "sess-auth",
		TurnID:          "turn-auth",
		IssueKey:        "JIM-150",
		IsInitial:       true,
		Prompt:          "commit a file",
		RepoSpec: protocol.RepoSpec{
			Name:          "demo",
			GitHub:        "jimpo/demo",
			DefaultBranch: "main",
			MergePolicy:   "pr",
		},
		BranchName:    "jim-150",
		BaseBranch:    "main",
		Harness:       "agy",
		Env:           frameEnv,
		DotfilesToken: dfTok,
	})

	var req harness.RunRequest
	select {
	case req = <-ch.reqs:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for harness start")
	}
	w.turnWG.Wait()

	wantBasic := "AUTHORIZATION: basic " + base64.StdEncoding.EncodeToString([]byte("x-access-token:"+ghTok))
	checks := map[string]string{
		"GITHUB_TOKEN":        ghTok,
		"GIT_AUTHOR_NAME":     botName,
		"GIT_COMMITTER_NAME":  botName,
		"GIT_AUTHOR_EMAIL":    botEmail,
		"GIT_COMMITTER_EMAIL": botEmail,
		"GIT_TERMINAL_PROMPT": "0",
		"GIT_CONFIG_COUNT":    "2",
		"GIT_CONFIG_KEY_1":    "http.https://github.com/.extraHeader",
		"GIT_CONFIG_VALUE_1":  wantBasic,
	}
	for k, want := range checks {
		if got := req.Env[k]; got != want {
			t.Errorf("req.Env[%q] = %q, want %q", k, got, want)
		}
	}
	for k, v := range req.Env {
		if strings.Contains(strings.ToLower(k), "dotfiles") || v == dfTok {
			t.Errorf("DotfilesToken leaked into Harness RunRequest.Env: %s=%q", k, v)
		}
	}

	// Verify an actual git commit inside the worktree uses the injected bot identity.
	commitCmd := exec.Command("git", "commit", "--allow-empty", "-m", "test")
	commitCmd.Dir = req.WorkDir
	commitCmd.Env = harness.MergeEnv(req.Env)
	if out, err := commitCmd.CombinedOutput(); err != nil {
		t.Fatalf("git commit failed: %v\n%s", err, out)
	}
	logCmd := exec.Command("git", "log", "-1", "--format=%an|%ae|%cn|%ce")
	logCmd.Dir = req.WorkDir
	out, err := logCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git log failed: %v\n%s", err, out)
	}
	wantIdentity := botName + "|" + botEmail + "|" + botName + "|" + botEmail
	if got := strings.TrimSpace(string(out)); got != wantIdentity {
		t.Fatalf("git commit identity = %q, want %q", got, wantIdentity)
	}

	// Verify the worker's own binary directory is on PATH for spawned Harnesses.
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	exeDir := filepath.Clean(filepath.Dir(exe))
	var mergedPath string
	for _, kv := range harness.MergeEnv(req.Env) {
		if v, ok := strings.CutPrefix(kv, "PATH="); ok {
			mergedPath = v
		}
	}
	foundExeDir := false
	for _, entry := range filepath.SplitList(mergedPath) {
		if entry != "" && filepath.Clean(entry) == exeDir {
			foundExeDir = true
			break
		}
	}
	if !foundExeDir {
		t.Errorf("merged PATH = %q does not contain worker executable dir %q", mergedPath, exeDir)
	}
}

func TestPrependPathDir(t *testing.T) {
	sep := string(os.PathListSeparator)

	t.Run("prepends when missing", func(t *testing.T) {
		env := map[string]string{"PATH": "/usr/bin" + sep + "/bin"}
		prependPathDir(env, "/opt/foregent/bin")
		want := "/opt/foregent/bin" + sep + "/usr/bin" + sep + "/bin"
		if env["PATH"] != want {
			t.Fatalf("PATH = %q, want %q", env["PATH"], want)
		}
	})

	t.Run("deduplicates clean match", func(t *testing.T) {
		env := map[string]string{"PATH": "/usr/bin" + sep + "/opt/foregent/bin/"}
		prependPathDir(env, "/opt/foregent/bin")
		want := "/usr/bin" + sep + "/opt/foregent/bin/"
		if env["PATH"] != want {
			t.Fatalf("PATH = %q, want %q", env["PATH"], want)
		}
	})

	t.Run("sets PATH when empty", func(t *testing.T) {
		env := map[string]string{"PATH": ""}
		prependPathDir(env, "/opt/foregent/bin")
		if env["PATH"] != "/opt/foregent/bin" {
			t.Fatalf("PATH = %q, want /opt/foregent/bin", env["PATH"])
		}
	})

	t.Run("falls back to process PATH when unset", func(t *testing.T) {
		t.Setenv("PATH", "/usr/bin"+sep+"/bin")
		env := map[string]string{}
		prependPathDir(env, "/opt/foregent/bin")
		want := "/opt/foregent/bin" + sep + "/usr/bin" + sep + "/bin"
		if env["PATH"] != want {
			t.Fatalf("PATH = %q, want %q", env["PATH"], want)
		}
	})
}
