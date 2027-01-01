package coordinator

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jimpo/foregent/internal/linear"
	"github.com/jimpo/foregent/internal/protocol"
)

type capturedCoordLog struct {
	Level   slog.Level
	Message string
	Attrs   map[string]any
}

type coordCaptureHandler struct {
	minLevel slog.Level
	mu       *sync.Mutex
	records  *[]capturedCoordLog
	attrs    []slog.Attr
}

func newCoordCaptureHandler(minLevel slog.Level) *coordCaptureHandler {
	return &coordCaptureHandler{
		minLevel: minLevel,
		mu:       &sync.Mutex{},
		records:  &[]capturedCoordLog{},
	}
}

func (h *coordCaptureHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.minLevel
}

func (h *coordCaptureHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any)
	for _, a := range h.attrs {
		attrs[a.Key] = a.Value.Any()
	}
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	*h.records = append(*h.records, capturedCoordLog{
		Level:   r.Level,
		Message: r.Message,
		Attrs:   attrs,
	})
	h.mu.Unlock()
	return nil
}

func (h *coordCaptureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	next = append(next, h.attrs...)
	next = append(next, attrs...)
	return &coordCaptureHandler{
		minLevel: h.minLevel,
		mu:       h.mu,
		records:  h.records,
		attrs:    next,
	}
}

func (h *coordCaptureHandler) WithGroup(_ string) slog.Handler {
	return h
}

func (h *coordCaptureHandler) Records() []capturedCoordLog {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]capturedCoordLog, len(*h.records))
	copy(out, *h.records)
	return out
}

func findCoordLog(recs []capturedCoordLog, level slog.Level, msg string) (capturedCoordLog, bool) {
	for _, r := range recs {
		if r.Level == level && r.Message == msg {
			return r, true
		}
	}
	return capturedCoordLog{}, false
}

func TestHandleTurnEventLocked_DebugLogging(t *testing.T) {
	h := newCoordCaptureHandler(slog.LevelDebug)
	logger := slog.New(h)

	c := New(Options{Logger: logger})
	c.mu.Lock()
	c.sessionIndex["sess-1"] = "JIM-356"
	c.workers["wk-1"] = &connectedWorker{
		id:     "wk-1",
		sendCh: make(chan []byte, 16),
		logger: logger,
	}

	c.handleTurnEventLocked("wk-1", protocol.TurnEventFrame{
		Type:            protocol.TypeTurnEvent,
		LinearSessionID: "sess-1",
		TurnID:          "turn-1",
		Seq:             1,
		Kind:            protocol.EventThought,
		Ephemeral:       true,
		Body:            "Working on tests",
	})
	c.handleTurnEventLocked("wk-1", protocol.TurnEventFrame{
		Type:            protocol.TypeTurnEvent,
		LinearSessionID: "sess-1",
		TurnID:          "turn-1",
		Seq:             2,
		Kind:            protocol.EventThought,
		Ephemeral:       true,
		Body:            "   ",
	})
	c.handleTurnEventLocked("wk-1", protocol.TurnEventFrame{
		Type:            protocol.TypeTurnEvent,
		LinearSessionID: "sess-1",
		TurnID:          "turn-1",
		Seq:             3,
		Kind:            protocol.EventThought,
		Ephemeral:       false,
		Body:            "internal thought",
	})
	c.handleTurnEventLocked("wk-1", protocol.TurnEventFrame{
		Type:            protocol.TypeTurnEvent,
		LinearSessionID: "sess-1",
		TurnID:          "turn-1",
		Seq:             4,
		Kind:            protocol.EventActionStart,
		ToolName:        "Edit",
	})
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c.streamer.Flush(ctx, "sess-1")

	recs := h.Records()

	assertFields := func(r capturedCoordLog, seq int64) {
		t.Helper()
		if r.Attrs["worker"] != "wk-1" ||
			r.Attrs["issue"] != "JIM-356" ||
			r.Attrs["turn_id"] != "turn-1" ||
			r.Attrs["session"] != "sess-1" ||
			r.Attrs["seq"] != seq {
			t.Fatalf("unexpected fields for %q (want seq=%d): %+v", r.Message, seq, r.Attrs)
		}
	}

	r1, ok := findCoordLog(recs, slog.LevelDebug, "accepting ephemeral thought")
	if !ok {
		t.Fatalf("missing accepting ephemeral thought log: %+v", recs)
	}
	assertFields(r1, 1)

	r2, ok := findCoordLog(recs, slog.LevelDebug, "dropping ephemeral thought")
	if !ok || r2.Attrs["reason"] != "empty_body" {
		t.Fatalf("missing empty_body drop log: %+v", recs)
	}
	assertFields(r2, 2)

	r3, ok := findCoordLog(recs, slog.LevelDebug, "dropping thought event")
	if !ok || r3.Attrs["reason"] != "non_ephemeral" {
		t.Fatalf("missing non_ephemeral drop log: %+v", recs)
	}
	assertFields(r3, 3)

	r4, ok := findCoordLog(recs, slog.LevelDebug, "dropping turn event")
	if !ok || r4.Attrs["reason"] != "ignored_kind" {
		t.Fatalf("missing ignored_kind drop log: %+v", recs)
	}
	assertFields(r4, 4)
}

type fakePosterWithStatus struct {
	mu       sync.Mutex
	gate     chan struct{}
	status   string
	posted   []linear.ActivityInput
	nextID   int
	onCreate func()
}

func (p *fakePosterWithStatus) AgentSessionStatus(_ context.Context, _ string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.status, nil
}

func (p *fakePosterWithStatus) CreateAgentActivity(_ context.Context, in linear.ActivityInput) (string, error) {
	if p.onCreate != nil {
		p.onCreate()
	}
	if p.gate != nil {
		<-p.gate
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.posted = append(p.posted, in)
	p.nextID++
	return "act-" + string(rune('0'+p.nextID)), nil
}

func TestSessionStreamer_DebugLogging(t *testing.T) {
	t.Run("coalescing and dropping ephemeral activities + posted activity log", func(t *testing.T) {
		h := newCoordCaptureHandler(slog.LevelDebug)
		logger := slog.New(h)

		gate := make(chan struct{})
		firstEntered := make(chan struct{})
		var firstOnce sync.Once
		poster := &fakePosterWithStatus{
			gate:   gate,
			status: "active",
			onCreate: func() {
				firstOnce.Do(func() { close(firstEntered) })
			},
		}
		s := NewSessionStreamer(poster, logger)

		// First item blocks the drain goroutine on gate so subsequent items queue up.
		s.Enqueue(linear.ActivityInput{
			AgentSessionID: "sess-s1",
			Content:        map[string]any{"type": "thought", "body": "initial"},
		}, nil)
		<-firstEntered

		// Queue 4 ephemeral items, then 1 more to trigger coalescing (len >= 4).
		for i := 0; i < 5; i++ {
			s.Enqueue(linear.ActivityInput{
				AgentSessionID: "sess-s1",
				Ephemeral:      boolPtr(true),
				Content:        map[string]any{"type": "thought", "body": "eph"},
			}, nil)
		}

		// Enqueue a durable response, which drops the queued ephemeral items.
		s.Enqueue(linear.ActivityInput{
			AgentSessionID: "sess-s1",
			Content:        map[string]any{"type": "response", "body": "Done."},
		}, nil)

		close(gate)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		s.Flush(ctx, "sess-s1")

		recs := h.Records()
		if _, ok := findCoordLog(recs, slog.LevelDebug, "coalesced queued ephemeral activity"); !ok {
			t.Fatalf("missing coalesced queued ephemeral activity debug log: %+v", recs)
		}
		dropRec, ok := findCoordLog(recs, slog.LevelDebug, "dropped queued ephemeral activities for durable activity")
		if !ok {
			t.Fatalf("missing dropped queued ephemeral activities debug log: %+v", recs)
		}
		if dropRec.Attrs["session"] != "sess-s1" || dropRec.Attrs["activity_type"] != "response" || dropRec.Attrs["dropped"] != int64(4) {
			t.Fatalf("unexpected drop log attrs: %+v", dropRec.Attrs)
		}

		postRec, ok := findCoordLog(recs, slog.LevelDebug, "posted agent activity")
		if !ok {
			t.Fatalf("missing posted agent activity debug log: %+v", recs)
		}
		if postRec.Attrs["session"] != "sess-s1" || postRec.Attrs["activity_id"] != "act-1" || postRec.Attrs["activity_type"] != "thought" || postRec.Attrs["ephemeral"] != false {
			t.Fatalf("unexpected posted activity log attrs: %+v", postRec.Attrs)
		}
	})

	t.Run("awaitingInput skip debug log", func(t *testing.T) {
		h := newCoordCaptureHandler(slog.LevelDebug)
		logger := slog.New(h)

		poster := &fakePosterWithStatus{status: "awaitingInput"}
		s := NewSessionStreamer(poster, logger)
		s.EnqueueIfNotAwaitingInput(linear.ActivityInput{
			AgentSessionID: "sess-s2",
			Content:        map[string]any{"type": "response", "body": "Done."},
		}, nil)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		s.Flush(ctx, "sess-s2")

		recs := h.Records()
		skipRec, ok := findCoordLog(recs, slog.LevelDebug, "skipping activity because session is awaitingInput")
		if !ok {
			t.Fatalf("missing awaitingInput skip debug log: %+v", recs)
		}
		if skipRec.Attrs["session"] != "sess-s2" || skipRec.Attrs["activity_type"] != "response" || skipRec.Attrs["ephemeral"] != false {
			t.Fatalf("unexpected awaitingInput skip attrs: %+v", skipRec.Attrs)
		}
	})
}
