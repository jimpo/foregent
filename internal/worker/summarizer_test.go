package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/jimpo/foregent/internal/harness"
	"github.com/jimpo/foregent/internal/protocol"
)

func TestTurnSummarizer_DeltaBufferingAndDrain(t *testing.T) {
	sum := newTurnSummarizer(context.Background(), SummaryConfig{CLI: "none"}, nil, nil)

	// Empty text/thought events are ignored.
	sum.Record(harness.NormalizedEvent{Kind: harness.EventText, Body: "   "})
	sum.Record(harness.NormalizedEvent{Kind: harness.EventThought, Body: "\n"})
	if delta, dropped := sum.drainPending(); len(delta) != 0 || dropped != 0 {
		t.Fatalf("expected empty drain, got len=%d dropped=%d", len(delta), dropped)
	}

	// Enforce maxSummaryEventRunes truncation on event fields.
	sum.Record(harness.NormalizedEvent{
		Kind:       harness.EventActionStart,
		ToolName:   "read_file",
		ToolCallID: "call-id-ignored",
		Parameter:  strings.Repeat("x", maxSummaryEventRunes+50),
		Body:       strings.Repeat("y", maxSummaryEventRunes+50),
	})
	truncDelta, _ := sum.drainPending()
	if len(truncDelta) != 1 {
		t.Fatalf("truncDelta len = %d, want 1", len(truncDelta))
	}
	if truncDelta[0].ToolCallID != "" {
		t.Fatalf("expected ToolCallID cleared, got %q", truncDelta[0].ToolCallID)
	}
	if utf8.RuneCountInString(truncDelta[0].Parameter) != maxSummaryEventRunes+3 || !strings.HasSuffix(truncDelta[0].Parameter, "...") {
		t.Fatalf("parameter not truncated: len=%d", utf8.RuneCountInString(truncDelta[0].Parameter))
	}
	if utf8.RuneCountInString(truncDelta[0].Body) != maxSummaryEventRunes+3 || !strings.HasSuffix(truncDelta[0].Body, "...") {
		t.Fatalf("body not truncated: len=%d", utf8.RuneCountInString(truncDelta[0].Body))
	}

	// EventActionEnd keeps both head and tail so failures at the end of output survive.
	sum.Record(harness.NormalizedEvent{
		Kind:     harness.EventActionEnd,
		ToolName: "Bash",
		Body:     "HEAD_MARKER " + strings.Repeat("m", maxSummaryEventRunes*2) + " TAIL_FAILURE",
	})
	endDelta, _ := sum.drainPending()
	if len(endDelta) != 1 || !strings.Contains(endDelta[0].Body, "HEAD_MARKER") || !strings.Contains(endDelta[0].Body, "TAIL_FAILURE") {
		t.Fatalf("expected head+tail preserved in EventActionEnd body, got %+v", endDelta)
	}

	// Enforce maxSummaryDeltaEvents (40) while staying under maxSummaryDeltaBytes.
	for i := 0; i < maxSummaryDeltaEvents+7; i++ {
		sum.Record(harness.NormalizedEvent{
			Kind:       harness.EventActionStart,
			ToolName:   "read_file",
			ToolCallID: "call-id-ignored",
			Parameter:  strings.Repeat("x", 40),
		})
	}
	delta, dropped := sum.drainPending()
	if len(delta) != maxSummaryDeltaEvents {
		t.Fatalf("delta len = %d, want %d", len(delta), maxSummaryDeltaEvents)
	}
	if dropped != 7 {
		t.Fatalf("dropped = %d, want 7", dropped)
	}
	// Draining clears buffer atomically.
	if d2, dr2 := sum.drainPending(); len(d2) != 0 || dr2 != 0 {
		t.Fatalf("expected empty second drain, got len=%d dropped=%d", len(d2), dr2)
	}

	// Enforce maxSummaryDeltaBytes (6000) even when event count < maxSummaryDeltaEvents.
	for i := 0; i < 20; i++ {
		sum.Record(harness.NormalizedEvent{
			Kind:      harness.EventActionEnd,
			ToolName:  "bash",
			Parameter: strings.Repeat("p", maxSummaryEventRunes),
			Body:      strings.Repeat("b", maxSummaryEventRunes),
		})
	}
	delta, dropped = sum.drainPending()
	if dropped == 0 {
		t.Fatalf("expected byte cap to drop oldest events, got dropped=0 (len=%d)", len(delta))
	}
	totalBytes := 0
	for _, ev := range delta {
		totalBytes += summaryEventBytes(ev)
	}
	if totalBytes > maxSummaryDeltaBytes {
		t.Fatalf("totalBytes = %d > maxSummaryDeltaBytes (%d)", totalBytes, maxSummaryDeltaBytes)
	}
}

func TestTurnSummarizer_TickerThrottlingPrevStatusAndStop(t *testing.T) {
	var mu sync.Mutex
	var prompts []string
	var emitted []string
	var callNum int

	call2Started := make(chan struct{})
	releaseCall2 := make(chan struct{})

	sum := newTurnSummarizer(context.Background(), SummaryConfig{
		Interval: 20 * time.Millisecond,
		CLI:      "claude",
		Run: func(ctx context.Context, prompt string) (string, error) {
			mu.Lock()
			callNum++
			n := callNum
			prompts = append(prompts, prompt)
			mu.Unlock()
			if n == 1 {
				return "  First\n  summary\twith spaces  ", nil
			}
			close(call2Started)
			<-ctx.Done()
			close(releaseCall2)
			return "", ctx.Err()
		},
	}, nil, func(body string) {
		mu.Lock()
		emitted = append(emitted, body)
		mu.Unlock()
	})

	sum.Start()
	defer sum.Stop()

	// Wait >2 intervals with zero events -> must skip idle ticks completely.
	time.Sleep(60 * time.Millisecond)
	mu.Lock()
	if callNum != 0 || len(emitted) != 0 {
		t.Fatalf("expected idle ticks skipped, got calls=%d emitted=%v", callNum, emitted)
	}
	mu.Unlock()

	// Record event -> tick 1 fires and emits sanitized summary.
	sum.Record(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "read_file", Parameter: "a.go"})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(emitted)
		mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	if len(emitted) != 1 || emitted[0] != "First summary with spaces" {
		t.Fatalf("emitted = %#v, want [\"First summary with spaces\"]", emitted)
	}
	mu.Unlock()

	// Record another event -> tick 2 passes sanitized prevStatus into prompt;
	// Stop() cancels in-flight Run and must NOT emit any fallback summary.
	sum.Record(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "edit_file", Parameter: "b.go"})
	select {
	case <-call2Started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for tick 2")
	}

	sum.Stop()
	<-releaseCall2

	mu.Lock()
	defer mu.Unlock()
	if len(prompts) < 2 || !strings.Contains(prompts[1], "Previous status: First summary with spaces") {
		t.Fatalf("second prompt missing sanitized prevStatus: %#v", prompts)
	}
	if len(emitted) != 1 {
		t.Fatalf("expected no fallback emit after Stop() cancellation, got emitted=%#v", emitted)
	}
}

func TestTurnSummarizer_FallbacksAndSanitization(t *testing.T) {
	t.Run("CLI none skips Run", func(t *testing.T) {
		var ran atomic.Bool
		var emitted string
		sum := newTurnSummarizer(context.Background(), SummaryConfig{
			CLI: "none",
			Run: func(ctx context.Context, prompt string) (string, error) {
				ran.Store(true)
				return "should not run", nil
			},
		}, nil, func(body string) {
			emitted = body
		})
		sum.Record(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "read_file", Parameter: "README.md"})
		sum.runTick()
		if ran.Load() {
			t.Fatal("expected CLI=none to skip Run even when Run is set")
		}
		if emitted == "" || strings.Contains(emitted, "read_file") || strings.Contains(emitted, "README.md") {
			t.Fatalf("unexpected deterministic summary: %q", emitted)
		}
	})

	t.Run("runner error falls back", func(t *testing.T) {
		var emitted string
		sum := newTurnSummarizer(context.Background(), SummaryConfig{
			CLI: "claude",
			Run: func(ctx context.Context, prompt string) (string, error) {
				return "", errors.New("boom")
			},
		}, nil, func(body string) {
			emitted = body
		})
		sum.Record(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "Edit", Parameter: "foo.go"})
		sum.runTick()
		if !strings.Contains(strings.ToLower(emitted), "editing") {
			t.Fatalf("expected editing fallback, got %q", emitted)
		}
	})

	t.Run("per-tick timeout while sumCtx alive falls back", func(t *testing.T) {
		var emitted string
		sum := newTurnSummarizer(context.Background(), SummaryConfig{
			CLI: "claude",
			Run: func(ctx context.Context, prompt string) (string, error) {
				return "", context.DeadlineExceeded
			},
		}, nil, func(body string) {
			emitted = body
		})
		sum.Record(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "Bash", Parameter: "go test ./..."})
		sum.runTick()
		if !strings.Contains(strings.ToLower(emitted), "test") {
			t.Fatalf("expected test fallback on per-tick timeout, got %q", emitted)
		}
	})

	t.Run("whitespace-only output falls back", func(t *testing.T) {
		var emitted string
		sum := newTurnSummarizer(context.Background(), SummaryConfig{
			CLI: "claude",
			Run: func(ctx context.Context, prompt string) (string, error) {
				return " \n\t  ", nil
			},
		}, nil, func(body string) {
			emitted = body
		})
		sum.Record(harness.NormalizedEvent{Kind: harness.EventError, Body: "failed"})
		sum.runTick()
		if !strings.Contains(strings.ToLower(emitted), "error") {
			t.Fatalf("expected error fallback on empty output, got %q", emitted)
		}
	})

	t.Run("sanitizeSummary truncates once for Body and prevStatus", func(t *testing.T) {
		var emitted string
		long := "word " + strings.Repeat("x", maxSummaryRunes+100) + "\n\tmore"
		sum := newTurnSummarizer(context.Background(), SummaryConfig{
			CLI: "claude",
			Run: func(ctx context.Context, prompt string) (string, error) {
				return long, nil
			},
		}, nil, func(body string) {
			emitted = body
		})
		sum.Record(harness.NormalizedEvent{Kind: harness.EventThought, Body: "thinking"})
		sum.runTick()
		if !strings.HasSuffix(emitted, "...") || utf8.RuneCountInString(emitted) > maxSummaryRunes+3 {
			t.Fatalf("unexpected sanitized summary len=%d: %q", utf8.RuneCountInString(emitted), emitted)
		}
		if sum.prevStatus != emitted {
			t.Fatalf("prevStatus (%q) != emitted Body (%q)", sum.prevStatus, emitted)
		}
	})
}

func TestDeterministicSummaryQuality(t *testing.T) {
	cases := []struct {
		name      string
		delta     []harness.NormalizedEvent
		dropped   int
		wantSubs  []string
		forbidden []string
	}{
		{
			name: "read and search",
			delta: []harness.NormalizedEvent{
				{Kind: harness.EventActionStart, ToolName: "read_file", Parameter: "/tmp/work/secret/main.go"},
				{Kind: harness.EventActionStart, ToolName: "grep_search", Parameter: "https://example.com/foo"},
			},
			wantSubs:  []string{"reading", "searching"},
			forbidden: []string{"read_file", "grep_search", "/tmp/work", "main.go", "https://"},
		},
		{
			name: "edit",
			delta: []harness.NormalizedEvent{
				{Kind: harness.EventActionStart, ToolName: "FileChange", Parameter: "internal/worker/worker.go"},
				{Kind: harness.EventActionStart, ToolName: "Edit", Parameter: "foo.go"},
			},
			wantSubs:  []string{"editing"},
			forbidden: []string{"FileChange", "Edit", "worker.go", "foo.go"},
		},
		{
			name: "test and check",
			delta: []harness.NormalizedEvent{
				{Kind: harness.EventActionStart, ToolName: "Bash", Parameter: "go test -race ./..."},
			},
			wantSubs:  []string{"test"},
			forbidden: []string{"Bash", "go test"},
		},
		{
			name: "git",
			delta: []harness.NormalizedEvent{
				{Kind: harness.EventActionStart, ToolName: "run_command", Parameter: "git rebase origin/main"},
			},
			wantSubs:  []string{"git"},
			forbidden: []string{"run_command", "rebase", "origin/main"},
		},
		{
			name: "command",
			delta: []harness.NormalizedEvent{
				{Kind: harness.EventActionStart, ToolName: "run_command", Parameter: "ls -la /etc"},
			},
			wantSubs:  []string{"command"},
			forbidden: []string{"run_command", "/etc", "ls -la"},
		},
		{
			name: "command with gh substring is not git",
			delta: []harness.NormalizedEvent{
				{Kind: harness.EventActionStart, ToolName: "run_command", Parameter: "echo through it"},
			},
			wantSubs:  []string{"command"},
			forbidden: []string{"git", "run_command", "through"},
		},
		{
			name: "planning tools not misclassified as edit or subagent",
			delta: []harness.NormalizedEvent{
				{Kind: harness.EventActionStart, ToolName: "TodoWrite", Parameter: "step 1"},
				{Kind: harness.EventActionStart, ToolName: "TaskCreate", Parameter: "step 2"},
			},
			wantSubs:  []string{"analyzing", "planning"},
			forbidden: []string{"editing", "subagent", "TodoWrite", "TaskCreate"},
		},
		{
			name: "subagent",
			delta: []harness.NormalizedEvent{
				{Kind: harness.EventActionStart, ToolName: "invoke_subagent", Parameter: "research"},
			},
			wantSubs:  []string{"subagent"},
			forbidden: []string{"invoke_subagent", "research"},
		},
		{
			name: "error",
			delta: []harness.NormalizedEvent{
				{Kind: harness.EventActionStart, ToolName: "Bash", Parameter: "go test ./..."},
				{Kind: harness.EventError, Body: "exit status 1 at /repo/main.go"},
			},
			wantSubs:  []string{"test", "error"},
			forbidden: []string{"Bash", "/repo/main.go"},
		},
		{
			name: "thinking",
			delta: []harness.NormalizedEvent{
				{Kind: harness.EventThought, Body: "Examining internal/coordinator/coordinator.go"},
			},
			wantSubs:  []string{"analyzing", "planning"},
			forbidden: []string{"internal/coordinator"},
		},
		{
			name:      "dropped only",
			delta:     nil,
			dropped:   12,
			wantSubs:  []string{"Working through"},
			forbidden: []string{"read_file", "Bash", "http"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := deterministicSummary(tc.delta, tc.dropped)
			if got == "" {
				t.Fatal("deterministicSummary returned empty string")
			}
			lower := strings.ToLower(got)
			for _, sub := range tc.wantSubs {
				if !strings.Contains(lower, strings.ToLower(sub)) {
					t.Errorf("summary %q missing expected %q", got, sub)
				}
			}
			for _, bad := range tc.forbidden {
				if strings.Contains(got, bad) {
					t.Errorf("summary %q leaked forbidden token %q", got, bad)
				}
			}
		})
	}
}

func TestWorkerNew_SummaryConfigValidation(t *testing.T) {
	base := func(sc SummaryConfig) Options {
		return Options{
			WorkerID:  "w-val",
			WorkRoot:  t.TempDir(),
			Harnesses: map[string]harness.Harness{"agy": &quickHarness{}},
			Summary:   sc,
		}
	}

	if _, err := New(base(SummaryConfig{Interval: -time.Second})); err == nil {
		t.Fatal("expected error for negative summary interval")
	}
	for _, badCLI := range []string{"CLAUDE", "codex", "bogus"} {
		if _, err := New(base(SummaryConfig{CLI: badCLI})); err == nil {
			t.Fatalf("expected error for invalid summary CLI %q", badCLI)
		}
	}

	wDefault, err := New(base(SummaryConfig{}))
	if err != nil {
		t.Fatalf("default SummaryConfig failed: %v", err)
	}
	if wDefault.opts.Summary.Interval != DefaultSummaryInterval ||
		wDefault.opts.Summary.CLI != DefaultSummaryCLI ||
		wDefault.opts.Summary.Model != DefaultSummaryModel {
		t.Fatalf("unexpected defaults: %+v", wDefault.opts.Summary)
	}

	wNone, err := New(base(SummaryConfig{CLI: "none"}))
	if err != nil {
		t.Fatalf("CLI=none failed: %v", err)
	}
	if wNone.opts.Summary.CLI != "none" || wNone.opts.Summary.Interval != DefaultSummaryInterval {
		t.Fatalf("unexpected CLI=none opts: %+v", wNone.opts.Summary)
	}
}

func TestWorkerTurn_EphemeralSummaryBeforeTurnDoneAndStopCancelsSlowRun(t *testing.T) {
	tmp := t.TempDir()
	bare := initBareRepo(t, tmp)
	workRoot := filepath.Join(tmp, "workroot")
	gm := NewGitManager(workRoot)
	gm.RepoURLFunc = func(string) string { return bare }

	var mu sync.Mutex
	var events []protocol.TurnEventFrame
	var doneFrame *protocol.TurnDoneFrame
	frameSeqOrder := make([]string, 0)
	gotSummaryFrame := make(chan struct{})
	var summaryOnce sync.Once
	gotDone := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer ws.CloseNow()
		ctx := r.Context()
		// Read register.
		if _, _, err := ws.Read(ctx); err != nil {
			return
		}
		// Send start_turn.
		startBytes, _ := protocol.MarshalFrame(protocol.StartTurnFrame{
			Type:            protocol.TypeStartTurn,
			LinearSessionID: "sess-sum",
			TurnID:          "turn-sum",
			IssueKey:        "JIM-200",
			IsInitial:       true,
			Prompt:          "go",
			RepoSpec: protocol.RepoSpec{
				Name:          "demo",
				GitHub:        "jimpo/demo",
				DefaultBranch: "main",
				MergePolicy:   "pr",
			},
			BranchName: "jim-200",
			BaseBranch: "main",
			Harness:    "agy",
		})
		_ = ws.Write(ctx, websocket.MessageText, startBytes)

		for {
			_, data, err := ws.Read(ctx)
			if err != nil {
				return
			}
			var env protocol.Envelope
			if err := json.Unmarshal(data, &env); err != nil {
				continue
			}
			switch env.Type {
			case protocol.TypeTurnEvent:
				var ev protocol.TurnEventFrame
				if err := json.Unmarshal(data, &ev); err == nil {
					mu.Lock()
					events = append(events, ev)
					if ev.Kind == protocol.EventThought && ev.Ephemeral {
						frameSeqOrder = append(frameSeqOrder, "ephemeral_thought")
						summaryOnce.Do(func() { close(gotSummaryFrame) })
					}
					mu.Unlock()
					ackBytes, _ := protocol.MarshalFrame(protocol.AckFrame{Type: protocol.TypeAck, TurnID: ev.TurnID, Seq: ev.Seq})
					_ = ws.Write(ctx, websocket.MessageText, ackBytes)
				}
			case protocol.TypeTurnDone:
				var d protocol.TurnDoneFrame
				if err := json.Unmarshal(data, &d); err == nil {
					mu.Lock()
					doneFrame = &d
					frameSeqOrder = append(frameSeqOrder, "turn_done")
					mu.Unlock()
					ackBytes, _ := protocol.MarshalFrame(protocol.AckFrame{Type: protocol.TypeAck, TurnID: d.TurnID, Seq: d.Seq})
					_ = ws.Write(ctx, websocket.MessageText, ackBytes)
					close(gotDone)
				}
			}
		}
	}))
	defer srv.Close()

	var runCalls atomic.Int32
	slowRunStarted := make(chan struct{})
	slowRunCanceled := make(chan struct{})
	allowFinish := make(chan struct{})

	th := &testStreamHarness{
		run: func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) harness.RunHandle {
			return &testStreamHandle{
				waitFn: func() (harness.RunResult, error) {
					emit(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "read_file", Parameter: "main.go"})
					<-gotSummaryFrame
					// Trigger a second event so tick 2 enters slow Run, then allow Turn to complete.
					emit(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "edit_file", Parameter: "main.go"})
					<-slowRunStarted
					<-allowFinish
					return harness.RunResult{HarnessSessionID: "h-sum", FinalText: "Finished"}, nil
				},
			}
		},
	}

	wk, err := New(Options{
		WorkerID:       "w-sum",
		CoordinatorURL: "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/worker",
		WorkRoot:       workRoot,
		Git:            gm,
		Harnesses:      map[string]harness.Harness{"agy": th},
		Summary: SummaryConfig{
			Interval: 20 * time.Millisecond,
			CLI:      "claude",
			Run: func(ctx context.Context, prompt string) (string, error) {
				n := runCalls.Add(1)
				if n == 1 {
					return "Reading the repository code.", nil
				}
				if n == 2 {
					close(slowRunStarted)
					close(allowFinish)
				}
				<-ctx.Done()
				if n == 2 {
					close(slowRunCanceled)
				}
				return "", ctx.Err()
			},
		},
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

	select {
	case <-gotDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for TurnDoneFrame")
	}
	select {
	case <-slowRunCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected Stop() to cancel in-flight slow Run promptly")
	}
	// Give a brief window to ensure no late summary frame is sent after TurnDoneFrame.
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if doneFrame == nil {
		t.Fatal("missing TurnDoneFrame")
	}
	var ephSeq int64
	ephCount := 0
	for _, ev := range events {
		if ev.Kind == protocol.EventThought && ev.Ephemeral {
			ephCount++
			ephSeq = ev.Seq
			if ev.Body != "Reading the repository code." {
				t.Fatalf("unexpected ephemeral body: %q", ev.Body)
			}
		}
	}
	if ephCount != 1 {
		t.Fatalf("expected exactly 1 ephemeral summary frame, got %d (events=%+v)", ephCount, events)
	}
	if ephSeq >= doneFrame.Seq {
		t.Fatalf("ephemeral seq (%d) must be strictly before TurnDone seq (%d)", ephSeq, doneFrame.Seq)
	}
	if len(frameSeqOrder) != 2 || frameSeqOrder[0] != "ephemeral_thought" || frameSeqOrder[1] != "turn_done" {
		t.Fatalf("unexpected frame order: %v", frameSeqOrder)
	}
}

type testStreamHarness struct {
	run func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) harness.RunHandle
}

func (h *testStreamHarness) Name() string { return "agy" }
func (h *testStreamHarness) Start(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) (harness.RunHandle, error) {
	return h.run(ctx, req, emit), nil
}

type testStreamHandle struct {
	waitFn func() (harness.RunResult, error)
}

func (*testStreamHandle) Steer(context.Context, string) error { return nil }
func (*testStreamHandle) Stop(context.Context) error          { return nil }
func (h *testStreamHandle) Wait() (harness.RunResult, error)  { return h.waitFn() }

type capturedWorkerLog struct {
	Level   slog.Level
	Message string
	Attrs   map[string]any
}

type workerCaptureHandler struct {
	minLevel slog.Level
	mu       *sync.Mutex
	records  *[]capturedWorkerLog
	attrs    []slog.Attr
}

func newWorkerCaptureHandler(minLevel slog.Level) *workerCaptureHandler {
	return &workerCaptureHandler{
		minLevel: minLevel,
		mu:       &sync.Mutex{},
		records:  &[]capturedWorkerLog{},
	}
}

func (h *workerCaptureHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.minLevel
}

func (h *workerCaptureHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any)
	for _, a := range h.attrs {
		attrs[a.Key] = a.Value.Any()
	}
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	*h.records = append(*h.records, capturedWorkerLog{
		Level:   r.Level,
		Message: r.Message,
		Attrs:   attrs,
	})
	h.mu.Unlock()
	return nil
}

func (h *workerCaptureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	next = append(next, h.attrs...)
	next = append(next, attrs...)
	return &workerCaptureHandler{
		minLevel: h.minLevel,
		mu:       h.mu,
		records:  h.records,
		attrs:    next,
	}
}

func (h *workerCaptureHandler) WithGroup(_ string) slog.Handler {
	return h
}

func (h *workerCaptureHandler) Records() []capturedWorkerLog {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]capturedWorkerLog, len(*h.records))
	copy(out, *h.records)
	return out
}

func findLogRecord(recs []capturedWorkerLog, level slog.Level, msg string) (capturedWorkerLog, bool) {
	for _, r := range recs {
		if r.Level == level && r.Message == msg {
			return r, true
		}
	}
	return capturedWorkerLog{}, false
}

func TestTurnSummarizer_Logging(t *testing.T) {
	t.Run("CLI error warns once then drops to debug with scoped attrs", func(t *testing.T) {
		h := newWorkerCaptureHandler(slog.LevelDebug)
		scopedLogger := slog.New(h).With("issue", "JIM-301", "turn_id", "turn-301")

		sum := newTurnSummarizer(context.Background(), SummaryConfig{
			CLI: "claude",
			Run: func(ctx context.Context, prompt string) (string, error) {
				return "", errors.New("claude crashed")
			},
		}, scopedLogger, func(string) {})

		sum.Record(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "Edit", Parameter: "a.go"})
		sum.runTick()
		sum.Record(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "Bash", Parameter: "go test ./..."})
		sum.runTick()

		recs := h.Records()
		warnCount := 0
		debugErrCount := 0
		emitCount := 0
		for _, r := range recs {
			if r.Message == "turn summarizer CLI failed; using deterministic fallback" {
				if r.Attrs["issue"] != "JIM-301" || r.Attrs["turn_id"] != "turn-301" || r.Attrs["reason"] != "cli_error" {
					t.Fatalf("missing scoped attrs or reason on CLI failure log: %+v", r)
				}
				switch r.Level {
				case slog.LevelWarn:
					warnCount++
				case slog.LevelDebug:
					debugErrCount++
				}
			}
			if r.Level == slog.LevelDebug && r.Message == "turn summarizer emitting summary" && r.Attrs["source"] == "fallback" {
				emitCount++
			}
		}
		if warnCount != 1 || debugErrCount != 1 {
			t.Fatalf("warnCount=%d debugErrCount=%d, want 1 and 1 (recs=%+v)", warnCount, debugErrCount, recs)
		}
		if emitCount != 2 {
			t.Fatalf("emitCount=%d, want 2", emitCount)
		}
	})

	t.Run("empty CLI output warns once then drops to debug and falls back", func(t *testing.T) {
		h := newWorkerCaptureHandler(slog.LevelDebug)
		scopedLogger := slog.New(h).With("issue", "JIM-302", "turn_id", "turn-302")

		sum := newTurnSummarizer(context.Background(), SummaryConfig{
			CLI: "claude",
			Run: func(ctx context.Context, prompt string) (string, error) {
				return "   \n\t  ", nil
			},
		}, scopedLogger, func(string) {})

		sum.Record(harness.NormalizedEvent{Kind: harness.EventError, Body: "failed"})
		sum.runTick()
		sum.Record(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "Edit", Parameter: "b.go"})
		sum.runTick()

		recs := h.Records()
		warnCount := 0
		debugEmptyCount := 0
		for _, r := range recs {
			if r.Message == "turn summarizer CLI returned empty output; using deterministic fallback" {
				if r.Attrs["issue"] != "JIM-302" || r.Attrs["turn_id"] != "turn-302" || r.Attrs["reason"] != "empty_output" {
					t.Fatalf("missing scoped attrs or reason on empty output log: %+v", r)
				}
				switch r.Level {
				case slog.LevelWarn:
					warnCount++
				case slog.LevelDebug:
					debugEmptyCount++
				}
			}
		}
		if warnCount != 1 || debugEmptyCount != 1 {
			t.Fatalf("warnCount=%d debugEmptyCount=%d, want 1 and 1 (recs=%+v)", warnCount, debugEmptyCount, recs)
		}
	})

	t.Run("idle skip, cli_none fallback, and claude success debug logs", func(t *testing.T) {
		h := newWorkerCaptureHandler(slog.LevelDebug)
		logger := slog.New(h)

		sumNone := newTurnSummarizer(context.Background(), SummaryConfig{CLI: "none"}, logger, func(string) {})
		sumNone.runTick() // idle
		sumNone.Record(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "read_file", Parameter: "a.go"})
		sumNone.runTick() // cli_none

		sumCLI := newTurnSummarizer(context.Background(), SummaryConfig{
			CLI: "claude",
			Run: func(ctx context.Context, prompt string) (string, error) {
				return "Reading code.", nil
			},
		}, logger, func(string) {})
		sumCLI.Record(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "read_file", Parameter: "a.go"})
		sumCLI.runTick()

		recs := h.Records()
		if _, ok := findLogRecord(recs, slog.LevelDebug, "turn summarizer tick skipped: idle"); !ok {
			t.Fatalf("missing idle skip debug log: %+v", recs)
		}
		fbRec, ok := findLogRecord(recs, slog.LevelDebug, "turn summarizer used deterministic fallback")
		if !ok || fbRec.Attrs["reason"] != "cli_none" {
			t.Fatalf("missing cli_none fallback debug log: %+v", recs)
		}
		okRec, ok := findLogRecord(recs, slog.LevelDebug, "turn summarizer CLI succeeded")
		if !ok {
			t.Fatalf("missing CLI succeeded debug log: %+v", recs)
		}
		if _, hasDuration := okRec.Attrs["duration"]; !hasDuration {
			t.Fatalf("CLI succeeded log missing duration: %+v", okRec)
		}
		if okRec.Attrs["summary_len"] != int64(len("Reading code.")) {
			t.Fatalf("summary_len = %v (%T), want %d", okRec.Attrs["summary_len"], okRec.Attrs["summary_len"], len("Reading code."))
		}
		emitCLI := false
		for _, r := range recs {
			if r.Level == slog.LevelDebug && r.Message == "turn summarizer emitting summary" && r.Attrs["source"] == "cli" {
				emitCLI = true
			}
		}
		if !emitCLI {
			t.Fatalf("missing emitting summary debug log for CLI source: %+v", recs)
		}
	})
}

func TestWorkerTurn_StructuredLoggingEndToEnd(t *testing.T) {
	tmp := t.TempDir()
	bare := initBareRepo(t, tmp)
	workRoot := filepath.Join(tmp, "workroot")
	gm := NewGitManager(workRoot)
	gm.RepoURLFunc = func(string) string { return bare }

	h := newWorkerCaptureHandler(slog.LevelDebug)
	logger := slog.New(h)

	gotDone := make(chan struct{})
	gotSummary := make(chan struct{})
	var summaryOnce sync.Once

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer ws.CloseNow()
		ctx := r.Context()
		if _, _, err := ws.Read(ctx); err != nil {
			return
		}
		startBytes, _ := protocol.MarshalFrame(protocol.StartTurnFrame{
			Type:            protocol.TypeStartTurn,
			LinearSessionID: "sess-log",
			TurnID:          "turn-log",
			IssueKey:        "JIM-356",
			IsInitial:       true,
			Prompt:          "go",
			RepoSpec: protocol.RepoSpec{
				Name:          "demo",
				GitHub:        "jimpo/demo",
				DefaultBranch: "main",
				MergePolicy:   "pr",
			},
			BranchName: "jim-356",
			BaseBranch: "main",
			Harness:    "agy",
			Model:      "m1",
		})
		_ = ws.Write(ctx, websocket.MessageText, startBytes)

		for {
			_, data, err := ws.Read(ctx)
			if err != nil {
				return
			}
			var env protocol.Envelope
			if err := json.Unmarshal(data, &env); err != nil {
				continue
			}
			switch env.Type {
			case protocol.TypeTurnEvent:
				var ev protocol.TurnEventFrame
				if err := json.Unmarshal(data, &ev); err == nil {
					if ev.Kind == protocol.EventThought && ev.Ephemeral {
						summaryOnce.Do(func() { close(gotSummary) })
					}
					ackBytes, _ := protocol.MarshalFrame(protocol.AckFrame{Type: protocol.TypeAck, TurnID: ev.TurnID, Seq: ev.Seq})
					_ = ws.Write(ctx, websocket.MessageText, ackBytes)
				}
			case protocol.TypeTurnDone:
				var d protocol.TurnDoneFrame
				if err := json.Unmarshal(data, &d); err == nil {
					ackBytes, _ := protocol.MarshalFrame(protocol.AckFrame{Type: protocol.TypeAck, TurnID: d.TurnID, Seq: d.Seq})
					_ = ws.Write(ctx, websocket.MessageText, ackBytes)
					close(gotDone)
				}
			}
		}
	}))
	defer srv.Close()

	th := &testStreamHarness{
		run: func(ctx context.Context, req harness.RunRequest, emit func(harness.NormalizedEvent)) harness.RunHandle {
			return &testStreamHandle{
				waitFn: func() (harness.RunResult, error) {
					emit(harness.NormalizedEvent{Kind: harness.EventActionStart, ToolName: "Edit", Parameter: "main.go"})
					<-gotSummary
					return harness.RunResult{HarnessSessionID: "h-log", FinalText: "Done"}, nil
				},
			}
		},
	}

	wk, err := New(Options{
		WorkerID:       "w-log",
		CoordinatorURL: "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/worker",
		WorkRoot:       workRoot,
		Git:            gm,
		Logger:         logger,
		Harnesses:      map[string]harness.Harness{"agy": th},
		Summary: SummaryConfig{
			Interval: 15 * time.Millisecond,
			CLI:      "claude",
			Run: func(ctx context.Context, prompt string) (string, error) {
				return "", errors.New("summarizer unavailable")
			},
		},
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

	select {
	case <-gotDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for TurnDoneFrame")
	}

	recs := h.Records()
	startRec, ok := findLogRecord(recs, slog.LevelInfo, "turn started")
	if !ok {
		t.Fatalf("missing INFO turn started log: %+v", recs)
	}
	if startRec.Attrs["issue"] != "JIM-356" || startRec.Attrs["turn_id"] != "turn-log" || startRec.Attrs["harness"] != "agy" {
		t.Fatalf("unexpected turn started attrs: %+v", startRec.Attrs)
	}

	doneRec, ok := findLogRecord(recs, slog.LevelInfo, "turn completed")
	if !ok {
		t.Fatalf("missing INFO turn completed log: %+v", recs)
	}
	if doneRec.Attrs["issue"] != "JIM-356" || doneRec.Attrs["turn_id"] != "turn-log" || doneRec.Attrs["harness"] != "agy" || doneRec.Attrs["status"] != protocol.StatusCompleted {
		t.Fatalf("unexpected turn completed attrs: %+v", doneRec.Attrs)
	}

	sumWarn, ok := findLogRecord(recs, slog.LevelWarn, "turn summarizer CLI failed; using deterministic fallback")
	if !ok {
		t.Fatalf("missing summarizer WARN log: %+v", recs)
	}
	if sumWarn.Attrs["issue"] != "JIM-356" || sumWarn.Attrs["turn_id"] != "turn-log" {
		t.Fatalf("summarizer WARN missing scoped issue/turn_id: %+v", sumWarn.Attrs)
	}
}
