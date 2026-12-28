package coordinator

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/jimpo/foregent/internal/linear"
)

const (
	maxQueuedActivities = 64
	maxPostAttempts     = 5
)

type activityItem struct {
	input     linear.ActivityInput
	ephemeral bool
	onDone    func()
	flushCh   chan struct{}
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
	ephemeral := in.Ephemeral != nil && *in.Ephemeral
	q := s.queueFor(in.AgentSessionID)

	q.mu.Lock()
	if ephemeral && len(q.items) > 0 {
		last := q.items[len(q.items)-1]
		if last.ephemeral && last.flushCh == nil && len(q.items) >= 4 {
			if last.onDone != nil {
				q.dropped = append(q.dropped, last.onDone)
			}
			q.items[len(q.items)-1] = activityItem{input: in, ephemeral: true, onDone: onDone}
		} else {
			q.items = append(q.items, activityItem{input: in, ephemeral: true, onDone: onDone})
		}
	} else {
		if len(q.items) >= maxQueuedActivities {
			for i, it := range q.items {
				if it.ephemeral && it.flushCh == nil {
					if it.onDone != nil {
						q.dropped = append(q.dropped, it.onDone)
					}
					q.items = append(q.items[:i], q.items[i+1:]...)
					break
				}
			}
		}
		q.items = append(q.items, activityItem{input: in, ephemeral: ephemeral, onDone: onDone})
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
			s.postWithRetry(sessionID, item.input)
		}
		if item.onDone != nil {
			item.onDone()
		}
	}
}

func (s *SessionStreamer) postWithRetry(sessionID string, input linear.ActivityInput) {
	delay := s.retryBackoff
	if delay <= 0 {
		delay = 200 * time.Millisecond
	}
	for attempt := 1; attempt <= maxPostAttempts; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		_, err := s.poster.CreateAgentActivity(ctx, input)
		cancel()
		if err == nil {
			return
		}
		if !linear.IsRetryable(err) || attempt == maxPostAttempts {
			s.logger.Warn("createAgentActivity failed", "session", sessionID, "attempt", attempt, "err", err)
			return
		}
		time.Sleep(delay)
		delay = min(delay*2, 10*time.Second)
	}
}

func boolPtr(v bool) *bool { return &v }
