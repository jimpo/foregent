package coordinator

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/jimpo/foregent/internal/linear"
)

const maxPostAttempts = 5

type activityItem struct {
	input               linear.ActivityInput
	ephemeral           bool
	skipIfAwaitingInput bool
	onDone              func()
	flushCh             chan struct{}
}

type sessionStatusChecker interface {
	AgentSessionStatus(ctx context.Context, sessionID string) (string, error)
}

// ActivityPoster interface abstracts Linear activity creation for clean testing.
type ActivityPoster interface {
	CreateAgentActivity(ctx context.Context, in linear.ActivityInput) (string, error)
}

// SessionStreamer serializes createAgentActivity calls per Linear Session so
// tool completions never overtake tool starts, while remaining non-blocking to
// callers (coalescing queued ephemeral updates when Linear is slow and retrying
// transient 429/5xx/network errors). All callbacks run strictly on the drain
// goroutine, never synchronously inside Enqueue.
type SessionStreamer struct {
	poster       ActivityPoster
	logger       *slog.Logger
	retryBackoff time.Duration

	mu     sync.Mutex
	queues map[string]*sessionQueue
}

type sessionQueue struct {
	mu      sync.Mutex
	items   []activityItem
	dropped []func()
	running bool
}

// NewSessionStreamer creates a SessionStreamer backed by poster.
func NewSessionStreamer(poster ActivityPoster, logger *slog.Logger) *SessionStreamer {
	if logger == nil {
		logger = slog.Default()
	}
	return &SessionStreamer{
		poster:       poster,
		logger:       logger,
		retryBackoff: 500 * time.Millisecond,
		queues:       make(map[string]*sessionQueue),
	}
}

func (s *SessionStreamer) queueFor(sessionID string) *sessionQueue {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.queues[sessionID]
	if !ok {
		q = &sessionQueue{}
		s.queues[sessionID] = q
	}
	return q
}

// Enqueue appends an activity for sessionID without blocking or running any
// callbacks synchronously on the caller's goroutine.
func (s *SessionStreamer) Enqueue(in linear.ActivityInput, onDone func()) {
	s.enqueue(in, false, onDone)
}

// EnqueueIfNotAwaitingInput appends an activity that is skipped on the drain
// goroutine if Linear reports the session is currently "awaitingInput" (e.g.
// because the agent posted an elicitation directly via `foregent worker activity`).
func (s *SessionStreamer) EnqueueIfNotAwaitingInput(in linear.ActivityInput, onDone func()) {
	s.enqueue(in, true, onDone)
}

func activityType(in linear.ActivityInput) string {
	t, _ := in.Content["type"].(string)
	return t
}

func (s *SessionStreamer) enqueue(in linear.ActivityInput, skipIfAwaitingInput bool, onDone func()) {
	ephemeral := in.Ephemeral != nil && *in.Ephemeral
	q := s.queueFor(in.AgentSessionID)

	q.mu.Lock()
	if ephemeral && len(q.items) > 0 {
		last := q.items[len(q.items)-1]
		if last.ephemeral && last.flushCh == nil && len(q.items) >= 4 {
			if last.onDone != nil {
				q.dropped = append(q.dropped, last.onDone)
			}
			q.items[len(q.items)-1] = activityItem{input: in, ephemeral: true, skipIfAwaitingInput: skipIfAwaitingInput, onDone: onDone}
			s.logger.Debug("coalesced queued ephemeral activity", "session", in.AgentSessionID, "queue_len", len(q.items))
		} else {
			q.items = append(q.items, activityItem{input: in, ephemeral: true, skipIfAwaitingInput: skipIfAwaitingInput, onDone: onDone})
		}
	} else {
		// Drop any queued ephemeral items so stale liveness updates never delay
		// or race ahead of a durable activity (response, error, elicitation).
		droppedCount := 0
		kept := q.items[:0]
		for _, it := range q.items {
			if it.ephemeral && it.flushCh == nil {
				droppedCount++
				if it.onDone != nil {
					q.dropped = append(q.dropped, it.onDone)
				}
				continue
			}
			kept = append(kept, it)
		}
		q.items = kept
		q.items = append(q.items, activityItem{input: in, ephemeral: ephemeral, skipIfAwaitingInput: skipIfAwaitingInput, onDone: onDone})
		if droppedCount > 0 {
			s.logger.Debug("dropped queued ephemeral activities for durable activity",
				"session", in.AgentSessionID, "activity_type", activityType(in), "dropped", droppedCount)
		}
	}
	if !q.running {
		q.running = true
		go s.drain(in.AgentSessionID, q)
	}
	q.mu.Unlock()
}

// Flush blocks until all currently queued activities for sessionID finish posting
// (or ctx is canceled).
func (s *SessionStreamer) Flush(ctx context.Context, sessionID string) {
	s.mu.Lock()
	q, ok := s.queues[sessionID]
	s.mu.Unlock()
	if !ok {
		return
	}

	done := make(chan struct{})
	q.mu.Lock()
	if !q.running && len(q.items) == 0 && len(q.dropped) == 0 {
		q.mu.Unlock()
		return
	}
	q.items = append(q.items, activityItem{flushCh: done})
	if !q.running {
		q.running = true
		go s.drain(sessionID, q)
	}
	q.mu.Unlock()

	select {
	case <-done:
	case <-ctx.Done():
	}
}

func (s *SessionStreamer) drain(sessionID string, q *sessionQueue) {
	for {
		q.mu.Lock()
		var dropped []func()
		if len(q.dropped) > 0 {
			dropped = q.dropped
			q.dropped = nil
		}
		var item activityItem
		hasItem := false
		if len(q.items) > 0 {
			item = q.items[0]
			q.items = q.items[1:]
			hasItem = true
		} else if len(dropped) == 0 {
			q.running = false
			q.mu.Unlock()
			return
		}
		q.mu.Unlock()

		for _, cb := range dropped {
			cb()
		}
		if !hasItem {
			continue
		}

		if item.flushCh != nil {
			close(item.flushCh)
			continue
		}

		if s.poster != nil {
			skip := false
			statusAttempts := 3
			postAttempts := maxPostAttempts
			if item.ephemeral {
				statusAttempts = 1
				postAttempts = 1
			}
			if item.skipIfAwaitingInput {
				if checker, ok := s.poster.(sessionStatusChecker); ok {
					status, err := s.statusWithRetry(sessionID, checker, statusAttempts)
					if err != nil {
						if item.ephemeral {
							s.logger.Warn("agentSessionStatus check failed; skipping ephemeral activity",
								"session", sessionID, "activity_type", activityType(item.input), "ephemeral", item.ephemeral, "err", err)
							skip = true
						} else {
							s.logger.Warn("agentSessionStatus check failed; posting response anyway",
								"session", sessionID, "activity_type", activityType(item.input), "ephemeral", item.ephemeral, "err", err)
						}
					} else if status == "awaitingInput" {
						s.logger.Debug("skipping activity because session is awaitingInput",
							"session", sessionID, "activity_type", activityType(item.input), "ephemeral", item.ephemeral)
						skip = true
					}
				}
			}
			if !skip {
				s.postWithRetry(sessionID, item.input, postAttempts)
			}
		}
		if item.onDone != nil {
			item.onDone()
		}
	}
}

func (s *SessionStreamer) statusWithRetry(sessionID string, checker sessionStatusChecker, maxAttempts int) (string, error) {
	delay := s.retryBackoff
	if delay <= 0 {
		delay = 200 * time.Millisecond
	}
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		status, err := checker.AgentSessionStatus(ctx, sessionID)
		cancel()
		if err == nil {
			return status, nil
		}
		lastErr = err
		if !linear.IsRetryable(err) || attempt == maxAttempts {
			return "", lastErr
		}
		s.logger.Debug("retrying agentSessionStatus after transient error",
			"session", sessionID, "attempt", attempt, "max_attempts", maxAttempts, "backoff", delay, "err", err)
		time.Sleep(delay)
		delay = min(delay*2, 10*time.Second)
	}
	return "", lastErr
}

func (s *SessionStreamer) postWithRetry(sessionID string, input linear.ActivityInput, maxAttempts int) {
	delay := s.retryBackoff
	if delay <= 0 {
		delay = 200 * time.Millisecond
	}
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	ephemeral := input.Ephemeral != nil && *input.Ephemeral
	actType := activityType(input)
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		activityID, err := s.poster.CreateAgentActivity(ctx, input)
		cancel()
		if err == nil {
			s.logger.Debug("posted agent activity",
				"session", sessionID, "activity_id", activityID, "activity_type", actType, "ephemeral", ephemeral, "attempt", attempt)
			return
		}
		if !linear.IsRetryable(err) || attempt == maxAttempts {
			s.logger.Warn("createAgentActivity failed",
				"session", sessionID, "activity_type", actType, "ephemeral", ephemeral, "attempt", attempt, "err", err)
			return
		}
		s.logger.Debug("retrying createAgentActivity after transient error",
			"session", sessionID, "activity_type", actType, "attempt", attempt, "max_attempts", maxAttempts, "backoff", delay, "err", err)
		time.Sleep(delay)
		delay = min(delay*2, 10*time.Second)
	}
}

func boolPtr(v bool) *bool { return &v }
