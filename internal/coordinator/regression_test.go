package coordinator_test

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/coordinator"
	"github.com/jimpo/foregent/internal/harness"
	"github.com/jimpo/foregent/internal/linear"
	"github.com/jimpo/foregent/internal/sim"
)

type slowDeadlockPoster struct {
	mu    sync.Mutex
	delay time.Duration
	count int
}

func (p *slowDeadlockPoster) CreateAgentActivity(_ context.Context, _ linear.ActivityInput) (string, error) {
	time.Sleep(p.delay)
	p.mu.Lock()
	p.count++
	p.mu.Unlock()
	return "id", nil
}

// Regression test for Opus M1 finding #1: Enqueue with coalesced ephemeral items
// MUST NOT invoke dropped callbacks synchronously on the caller's goroutine (which
// would deadlock if the caller holds a mutex that the callback also locks).
func TestStreamerSlowPosterNoReentrantDeadlock(t *testing.T) {
	poster := &slowDeadlockPoster{delay: 20 * time.Millisecond}
	s := coordinator.NewSessionStreamer(poster, nil)

	var callerMu sync.Mutex
	var ackCount atomic.Int32

	ephem := true
	callerMu.Lock()
	for i := 0; i < 12; i++ {
		s.Enqueue(linear.ActivityInput{
			AgentSessionID: "sess-slow",
			Ephemeral:      &ephem,
			Content:        map[string]any{"type": "action", "action": "read"},
		}, func() {
			// If Enqueue ran this synchronously while callerMu is held, this deadlocks!
			callerMu.Lock()
			ackCount.Add(1)
			callerMu.Unlock()
		})
	}
	callerMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s.Flush(ctx, "sess-slow")

	if ackCount.Load() != 12 {
		t.Fatalf("expected all 12 callbacks (posted + coalesced) to run, got %d", ackCount.Load())
	}
}

type flakyPoster struct {
	failFirst int
	calls     atomic.Int32
}

func (p *flakyPoster) CreateAgentActivity(_ context.Context, _ linear.ActivityInput) (string, error) {
	n := int(p.calls.Add(1))
	if n <= p.failFirst {
		return "", &linear.HTTPError{StatusCode: http.StatusBadGateway, Body: "bad gateway"}
	}
	return "ok", nil
}

// Regression test for Opus M1 finding #20: transient 502 retries before acking.
func TestStreamerRetriesTransient502(t *testing.T) {
	poster := &flakyPoster{failFirst: 2}
	s := coordinator.NewSessionStreamer(poster, nil)

	acked := make(chan struct{})
	s.Enqueue(linear.ActivityInput{
		AgentSessionID: "sess-retry",
		Content:        map[string]any{"type": "response", "body": "Final"},
	}, func() {
		close(acked)
	})

	select {
	case <-acked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for retry ack")
	}
	if poster.calls.Load() != 3 {
		t.Fatalf("expected 3 attempts (2 x 502 + 1 ok), got %d", poster.calls.Load())
	}
}

// Regression test for Opus M1 finding #19: MatchRepoSelection must not match
// free-form sentences that happen to start with a Repo name.
func TestMatchRepoSelectionExactOnly(t *testing.T) {
	cfg, err := config.Parse([]byte(singleRepoTOML))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := coordinator.MatchRepoSelection(cfg, "demo is broken, please fix the tests"); ok {
		t.Fatal("free-form sentence must not match Repo name")
	}
	if r, ok := coordinator.MatchRepoSelection(cfg, "demo"); !ok || r.Name != "demo" {
		t.Fatalf("exact name should match: %+v %v", r, ok)
	}
	if r, ok := coordinator.MatchRepoSelection(cfg, "jimpo/demo"); !ok || r.Name != "demo" {
		t.Fatalf("exact slug should match: %+v %v", r, ok)
	}
	if r, ok := coordinator.MatchRepoSelection(cfg, "demo (jimpo/demo)"); !ok || r.Name != "demo" {
		t.Fatalf("formatted option should match: %+v %v", r, ok)
	}
}

// Regression test for Opus M1 Round 3 finding #1: a user reply arriving while a
// Session's initial Turn is still queued (all Worker slots full) folds into the
// initial Turn's prompt rather than spawning two separate initial Turns.
func TestE2E_ReplyWhileInitialQueuedFoldsIntoInitialPrompt(t *testing.T) {
	blockerStarted := make(chan struct{})
	releaseBlocker := make(chan struct{})

	var mu sync.Mutex
	var jim2Prompts []string

	fh := &fakeHarness{
		name: "agy",
		run: func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) *fakeHandle {
			if strings.Contains(req.Prompt, "JIM-70") {
				close(blockerStarted)
				return &fakeHandle{
					waitFn: func() (harness.RunResult, error) {
						<-releaseBlocker
						return harness.RunResult{HarnessSessionID: "t70", FinalText: "blocker done"}, nil
					},
				}
			}
			mu.Lock()
			jim2Prompts = append(jim2Prompts, req.Prompt)
			mu.Unlock()
			return &fakeHandle{
				waitFn: func() (harness.RunResult, error) {
					return harness.RunResult{HarnessSessionID: "t71", FinalText: "single folded turn done"}, nil
				},
			}
		},
	}

	env := setupE2E(t, singleRepoTOML, 1, fh)
	env.sim.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-70", Title: "Blocker"})
	env.sim.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-71", Title: "Queued issue"})

	if _, err := env.sim.DelegateIssue("JIM-70"); err != nil {
		t.Fatal(err)
	}
	<-blockerStarted

	sess71, err := env.sim.DelegateIssue("JIM-71")
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)

	// Reply to JIM-71 while it is still queued waiting for the single worker slot.
	if err := env.sim.PromptSession(sess71, "Extra constraint X"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	close(releaseBlocker)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := env.sim.WaitForActivity(ctx, sess71, func(list []sim.RecordedActivity) bool {
		for _, a := range list {
			if a.Content["type"] == "response" && a.Content["body"] == "single folded turn done" {
				return true
			}
		}
		return false
	}); err != nil {
		t.Fatalf("WaitForActivity: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(jim2Prompts) != 1 {
		t.Fatalf("expected exactly 1 folded Turn for JIM-71, got %d", len(jim2Prompts))
	}
	if !strings.Contains(jim2Prompts[0], "<foregent_instructions>") || !strings.Contains(jim2Prompts[0], "Extra constraint X") {
		t.Fatalf("folded prompt missing instructions or reply: %q", jim2Prompts[0])
	}
}
