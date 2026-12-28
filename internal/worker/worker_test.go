package worker

import (
	"context"
	"os"
	"path/filepath"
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
	gm := NewGitManager(workRoot, "")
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
	wt, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-99", "jim-99", "main", false)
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
