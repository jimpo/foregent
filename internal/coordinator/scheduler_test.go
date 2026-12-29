package coordinator_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jimpo/foregent/internal/coordinator"
	"github.com/jimpo/foregent/internal/harness"
	"github.com/jimpo/foregent/internal/linear"
	"github.com/jimpo/foregent/internal/sim"
)

func TestDebouncerCoalesceAndCancel(t *testing.T) {
	var mu sync.Mutex
	var fired []string
	var firedCounts []int

	d := coordinator.NewIssueDebouncer(30*time.Millisecond, func(issueKey string, events []coordinator.WakeEvent) {
		mu.Lock()
		fired = append(fired, issueKey)
		firedCounts = append(firedCounts, len(events))
		mu.Unlock()
	})

	d.Add("JIM-1", coordinator.WakeEvent{Source: "gh", Body: "comment 1"})
	d.Add("JIM-1", coordinator.WakeEvent{Source: "gh", Body: "comment 2"})
	d.Add("JIM-2", coordinator.WakeEvent{Source: "gh", Body: "will cancel"})
	d.Cancel("JIM-2")

	time.Sleep(80 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(fired) != 1 || fired[0] != "JIM-1" || firedCounts[0] != 2 {
		t.Fatalf("unexpected debouncer fire: keys=%v counts=%v", fired, firedCounts)
	}
}

type recordingPoster struct {
	mu    sync.Mutex
	delay time.Duration
	order []string
}

func (p *recordingPoster) CreateAgentActivity(_ context.Context, in linear.ActivityInput) (string, error) {
	if p.delay > 0 {
		time.Sleep(p.delay)
	}
	p.mu.Lock()
	tp, _ := in.Content["type"].(string)
	p.order = append(p.order, tp)
	p.mu.Unlock()
	return "id", nil
}

func TestStreamerOrderingAndAckAfterPost(t *testing.T) {
	poster := &recordingPoster{delay: 5 * time.Millisecond}
	s := coordinator.NewSessionStreamer(poster, nil)

	var acked []string
	var mu sync.Mutex
	ack := func(label string) func() {
		return func() {
			mu.Lock()
			acked = append(acked, label)
			mu.Unlock()
		}
	}

	ephem := true
	final := false
	s.Enqueue(linear.ActivityInput{AgentSessionID: "s1", Ephemeral: &ephem, Content: map[string]any{"type": "action"}}, ack("start"))
	s.Enqueue(linear.ActivityInput{AgentSessionID: "s1", Ephemeral: &final, Content: map[string]any{"type": "action"}}, ack("end"))
	s.Enqueue(linear.ActivityInput{AgentSessionID: "s1", Content: map[string]any{"type": "response"}}, ack("done"))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s.Flush(ctx, "s1")

	mu.Lock()
	gotAck := strings.Join(acked, ",")
	mu.Unlock()
	if gotAck != "start,end,done" {
		t.Fatalf("ack order = %q, want start,end,done", gotAck)
	}
}

type statusRecordingPoster struct {
	recordingPoster
	statusFn func(ctx context.Context, sessionID string) (string, error)
}

func (p *statusRecordingPoster) AgentSessionStatus(ctx context.Context, sessionID string) (string, error) {
	return p.statusFn(ctx, sessionID)
}

func TestStreamerEnqueueIfNotAwaitingInput(t *testing.T) {
	ctx := context.Background()

	t.Run("skips awaitingInput and runs onDone", func(t *testing.T) {
		p := &statusRecordingPoster{
			statusFn: func(context.Context, string) (string, error) { return "awaitingInput", nil },
		}
		s := coordinator.NewSessionStreamer(p, nil)
		acked := false
		s.EnqueueIfNotAwaitingInput(linear.ActivityInput{
			AgentSessionID: "s1",
			Content:        map[string]any{"type": "response", "body": "stale"},
		}, func() { acked = true })
		s.Flush(ctx, "s1")
		if !acked || len(p.order) != 0 {
			t.Fatalf("acked=%v posted=%v, want acked=true posted=[]", acked, p.order)
		}
	})

	t.Run("posts when active", func(t *testing.T) {
		p := &statusRecordingPoster{
			statusFn: func(context.Context, string) (string, error) { return "active", nil },
		}
		s := coordinator.NewSessionStreamer(p, nil)
		s.EnqueueIfNotAwaitingInput(linear.ActivityInput{
			AgentSessionID: "s1",
			Content:        map[string]any{"type": "response", "body": "done"},
		}, nil)
		s.Flush(ctx, "s1")
		if len(p.order) != 1 || p.order[0] != "response" {
			t.Fatalf("posted=%v, want [response]", p.order)
		}
	})

	t.Run("retries transient status error then skips", func(t *testing.T) {
		calls := 0
		p := &statusRecordingPoster{
			statusFn: func(context.Context, string) (string, error) {
				calls++
				if calls == 1 {
					return "", &linear.HTTPError{StatusCode: 502, Body: "bad gateway"}
				}
				return "awaitingInput", nil
			},
		}
		s := coordinator.NewSessionStreamer(p, nil)
		s.EnqueueIfNotAwaitingInput(linear.ActivityInput{
			AgentSessionID: "s1",
			Content:        map[string]any{"type": "response", "body": "done"},
		}, nil)
		s.Flush(ctx, "s1")
		if calls != 2 || len(p.order) != 0 {
			t.Fatalf("calls=%d posted=%v, want calls=2 posted=[]", calls, p.order)
		}
	})

	t.Run("falls back to post on persistent status error", func(t *testing.T) {
		p := &statusRecordingPoster{
			statusFn: func(context.Context, string) (string, error) {
				return "", &linear.HTTPError{StatusCode: 400, Body: "linear graphql error: boom"}
			},
		}
		s := coordinator.NewSessionStreamer(p, nil)
		s.EnqueueIfNotAwaitingInput(linear.ActivityInput{
			AgentSessionID: "s1",
			Content:        map[string]any{"type": "response", "body": "done"},
		}, nil)
		s.Flush(ctx, "s1")
		if len(p.order) != 1 {
			t.Fatalf("posted=%v, want [response]", p.order)
		}
	})

	t.Run("skips ephemeral on persistent status error and runs onDone", func(t *testing.T) {
		p := &statusRecordingPoster{
			statusFn: func(context.Context, string) (string, error) {
				return "", &linear.HTTPError{StatusCode: 400, Body: "linear graphql error: boom"}
			},
		}
		s := coordinator.NewSessionStreamer(p, nil)
		ephem := true
		acked := false
		s.EnqueueIfNotAwaitingInput(linear.ActivityInput{
			AgentSessionID: "s1",
			Ephemeral:      &ephem,
			Content:        map[string]any{"type": "action", "action": "read_file", "parameter": "README.md"},
		}, func() { acked = true })
		s.Flush(ctx, "s1")
		if !acked || len(p.order) != 0 {
			t.Fatalf("acked=%v posted=%v, want acked=true posted=[]", acked, p.order)
		}
	})

	t.Run("posts for non-checker poster", func(t *testing.T) {
		p := &recordingPoster{}
		s := coordinator.NewSessionStreamer(p, nil)
		s.EnqueueIfNotAwaitingInput(linear.ActivityInput{
			AgentSessionID: "s1",
			Content:        map[string]any{"type": "response", "body": "done"},
		}, nil)
		s.Flush(ctx, "s1")
		if len(p.order) != 1 {
			t.Fatalf("posted=%v, want [response]", p.order)
		}
	})

	t.Run("non-ephemeral drops queued ephemeral items and runs their onDone", func(t *testing.T) {
		gate := make(chan struct{})
		inFlight := make(chan struct{})
		p := &gatedPoster{inFlight: inFlight, gate: gate}
		s := coordinator.NewSessionStreamer(p, nil)
		ephem := true
		var acked []string
		var mu sync.Mutex
		ack := func(name string) func() {
			return func() {
				mu.Lock()
				acked = append(acked, name)
				mu.Unlock()
			}
		}
		// Item 1 blocks the drain goroutine so items 2 and 3 sit queued.
		s.Enqueue(linear.ActivityInput{AgentSessionID: "s1", Ephemeral: &ephem, Content: map[string]any{"type": "action", "action": "first"}}, ack("first"))
		<-inFlight
		s.Enqueue(linear.ActivityInput{AgentSessionID: "s1", Ephemeral: &ephem, Content: map[string]any{"type": "action", "action": "stale1"}}, ack("stale1"))
		s.Enqueue(linear.ActivityInput{AgentSessionID: "s1", Ephemeral: &ephem, Content: map[string]any{"type": "action", "action": "stale2"}}, ack("stale2"))
		s.Enqueue(linear.ActivityInput{AgentSessionID: "s1", Content: map[string]any{"type": "response", "body": "done"}}, ack("resp"))
		close(gate)
		s.Flush(ctx, "s1")

		if len(p.posted) != 2 || p.posted[0] != "action" || p.posted[1] != "response" {
			t.Fatalf("posted = %v, want [action response]", p.posted)
		}
		if len(acked) != 4 {
			t.Fatalf("acked = %v, want all 4 callbacks run", acked)
		}
	})

	t.Run("ephemeral does not retry on 502", func(t *testing.T) {
		var statusCalls, postCalls int
		p := &countingErrPoster{
			statusFn: func(context.Context, string) (string, error) {
				statusCalls++
				return "active", nil
			},
			postFn: func(context.Context, linear.ActivityInput) (string, error) {
				postCalls++
				return "", &linear.HTTPError{StatusCode: 502, Body: "bad gateway"}
			},
		}
		s := coordinator.NewSessionStreamer(p, nil)
		ephem := true
		s.EnqueueIfNotAwaitingInput(linear.ActivityInput{
			AgentSessionID: "s1",
			Ephemeral:      &ephem,
			Content:        map[string]any{"type": "action", "action": "read", "parameter": "a"},
		}, nil)
		s.Flush(ctx, "s1")
		if statusCalls != 1 || postCalls != 1 {
			t.Fatalf("statusCalls=%d postCalls=%d, want 1 and 1", statusCalls, postCalls)
		}
	})

	t.Run("elicitation stored between action status check and action post still blocks response", func(t *testing.T) {
		// Reproduces the exact race where:
		// 1. Ephemeral action's AgentSessionStatus sees "active".
		// 2. Agent posts elicitation directly before the ephemeral action posts.
		// 3. Ephemeral action lands AFTER elicitation (flipping sim status to active).
		// 4. turn_done response checks AgentSessionStatus (which inspects latest
		//    non-ephemeral activity -> still "awaitingInput") and skips response!
		s := sim.New("lin-sec", "gh-sec")
		defer s.Close()
		s.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-99", Title: "Race"})
		// Register session in sim (webhook delivery error is ignored since no Coordinator is attached).
		s.CoordinatorURL = "http://127.0.0.1:0"
		sessID, _ := s.DelegateIssue("JIM-99")

		// Use the real linear.Client wired to sim, wrapped only to inject the elicitation
		// between status check #1 and action post #1.
		tp := linear.NewTokenProvider(s.URL(), "cid", "csec", nil)
		lc := linear.NewClient(s.URL(), tp, nil)
		var injected bool
		racer := &racePoster{
			client: lc,
			onStatusReturn: func(ctx context.Context, sid string) {
				if injected {
					return
				}
				injected = true
				tok, err := lc.BearerToken(ctx)
				if err != nil {
					t.Errorf("BearerToken: %v", err)
					return
				}
				_, err = linear.PostAgentActivity(ctx, s.URL(), "Bearer "+tok, linear.ActivityInput{
					AgentSessionID: sid,
					Content:        map[string]any{"type": "elicitation", "body": "Which DB?"},
				}, nil)
				if err != nil {
					t.Errorf("inject elicitation: %v", err)
				}
			},
		}

		streamer := coordinator.NewSessionStreamer(racer, nil)
		ephem := true
		streamer.EnqueueIfNotAwaitingInput(linear.ActivityInput{
			AgentSessionID: sessID,
			Ephemeral:      &ephem,
			Content:        map[string]any{"type": "action", "action": "run_command", "parameter": "ls"},
		}, nil)
		// Wait until the racing action has landed after the injected elicitation,
		// then enqueue turn_done's response.
		streamer.Flush(ctx, sessID)
		streamer.EnqueueIfNotAwaitingInput(linear.ActivityInput{
			AgentSessionID: sessID,
			Content:        map[string]any{"type": "response", "body": "Should be skipped"},
		}, nil)
		streamer.Flush(ctx, sessID)

		acts := s.Activities(sessID)
		if len(acts) != 2 || acts[0].Content["type"] != "elicitation" || acts[1].Content["type"] != "action" {
			t.Fatalf("expected [elicitation, action] with NO response, got %+v", acts)
		}
	})
}

type gatedPoster struct {
	mu       sync.Mutex
	inFlight chan struct{}
	gate     chan struct{}
	once     sync.Once
	posted   []string
}

func (p *gatedPoster) CreateAgentActivity(_ context.Context, in linear.ActivityInput) (string, error) {
	p.once.Do(func() {
		close(p.inFlight)
		<-p.gate
	})
	p.mu.Lock()
	tp, _ := in.Content["type"].(string)
	p.posted = append(p.posted, tp)
	p.mu.Unlock()
	return "id", nil
}

type countingErrPoster struct {
	statusFn func(context.Context, string) (string, error)
	postFn   func(context.Context, linear.ActivityInput) (string, error)
}

func (p *countingErrPoster) AgentSessionStatus(ctx context.Context, sessionID string) (string, error) {
	return p.statusFn(ctx, sessionID)
}

func (p *countingErrPoster) CreateAgentActivity(ctx context.Context, in linear.ActivityInput) (string, error) {
	return p.postFn(ctx, in)
}

type racePoster struct {
	client         *linear.Client
	onStatusReturn func(ctx context.Context, sessionID string)
}

func (p *racePoster) AgentSessionStatus(ctx context.Context, sessionID string) (string, error) {
	status, err := p.client.AgentSessionStatus(ctx, sessionID)
	if err == nil && p.onStatusReturn != nil {
		p.onStatusReturn(ctx, sessionID)
	}
	return status, err
}

func (p *racePoster) CreateAgentActivity(ctx context.Context, in linear.ActivityInput) (string, error) {
	return p.client.CreateAgentActivity(ctx, in)
}

func TestE2E_WorktreeLockDoesNotHeadOfLineBlockOtherIssues(t *testing.T) {
	var mu sync.Mutex
	issue1Started := make(chan struct{})
	releaseIssue1 := make(chan struct{})
	issue2Done := make(chan struct{})
	mentionStarted := make(chan struct{})

	fh := &fakeHarness{
		name: "agy",
		run: func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) *fakeHandle {
			switch {
			case strings.Contains(req.Prompt, "JIM-60") && strings.Contains(req.Prompt, "Trigger: delegated"):
				close(issue1Started)
				return &fakeHandle{
					waitFn: func() (harness.RunResult, error) {
						<-releaseIssue1
						return harness.RunResult{HarnessSessionID: "s60-main", FinalText: "JIM-60 main done"}, nil
					},
				}
			case strings.Contains(req.Prompt, "JIM-60") && strings.Contains(req.Prompt, "@mention"):
				close(mentionStarted)
				return &fakeHandle{
					waitFn: func() (harness.RunResult, error) {
						return harness.RunResult{HarnessSessionID: "s60-mention", FinalText: "JIM-60 mention done"}, nil
					},
				}
			default:
				return &fakeHandle{
					waitFn: func() (harness.RunResult, error) {
						mu.Lock()
						select {
						case <-issue2Done:
						default:
							close(issue2Done)
						}
						mu.Unlock()
						return harness.RunResult{HarnessSessionID: "s61-main", FinalText: "JIM-61 done"}, nil
					},
				}
			}
		},
	}

	env := setupE2E(t, singleRepoTOML, 2, fh)
	env.sim.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-60", Title: "Busy issue"})
	env.sim.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-61", Title: "Independent issue"})

	// Start JIM-60 delegated turn (holds JIM-60 worktree lock, 1 of 2 worker slots).
	if _, err := env.sim.DelegateIssue("JIM-60"); err != nil {
		t.Fatal(err)
	}
	<-issue1Started

	// Queue a side @mention on JIM-60 (must wait on JIM-60's worktree lock).
	mentionSess, err := env.sim.MentionIssue("JIM-60", "@foregent quick question")
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)

	// Now delegate JIM-61: even though JIM-60's @mention is ahead in queue, JIM-61 must NOT be blocked!
	if _, err := env.sim.DelegateIssue("JIM-61"); err != nil {
		t.Fatal(err)
	}

	select {
	case <-issue2Done:
	case <-time.After(3 * time.Second):
		t.Fatal("JIM-61 was head-of-line blocked by JIM-60's worktree lock!")
	}

	// Mention on JIM-60 must NOT have started while JIM-60 main turn is still running.
	select {
	case <-mentionStarted:
		t.Fatal("JIM-60 @mention started concurrently with JIM-60 delegated turn!")
	default:
	}

	// Release JIM-60 main turn -> now JIM-60 @mention runs!
	close(releaseIssue1)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err = env.sim.WaitForActivity(ctx, mentionSess, func(list []sim.RecordedActivity) bool {
		for _, a := range list {
			if a.Content["type"] == "response" && a.Content["body"] == "JIM-60 mention done" {
				return true
			}
		}
		return false
	})
	if err != nil {
		t.Fatalf("expected JIM-60 @mention to finish after main turn released lock: %v", err)
	}
}
