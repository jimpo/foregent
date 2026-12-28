package coordinator

import (
	"context"
	"log/slog"
	"sync"

	"github.com/jimpo/foregent/internal/linear"
)

const maxQueuedActivities = 64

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
// callers (coalescing queued ephemeral updates when Linear is slow).
type SessionStreamer struct {
	poster ActivityPoster
	logger *slog.Logger

	mu     sync.Mutex
	queues map[string]*sessionQueue
}

type sessionQueue struct {
	mu      sync.Mutex
	cond    *sync.Cond
	items   []activityItem
	running bool
}

// NewSessionStreamer creates a SessionStreamer backed by poster.
func NewSessionStreamer(poster ActivityPoster, logger *slog.Logger) *SessionStreamer {
	if logger == nil {
		logger = slog.Default()
	}
	return &SessionStreamer{
		poster: poster,
		logger: logger,
		queues: make(map[string]*sessionQueue),
	}
}

func (s *SessionStreamer) queueFor(sessionID string) *sessionQueue {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.queues[sessionID]
	if !ok {
		q = &sessionQueue{}
		q.cond = sync.NewCond(&q.mu)
		s.queues[sessionID] = q
	}
	return q
}

// Enqueue appends an activity for sessionID without blocking the caller.
// If the queue is full and the item (or an older queued item) is ephemeral,
// older ephemeral items are coalesced/dropped (still invoking their onDone ack)
// so durable responses, errors, and final actions are never lost.
func (s *SessionStreamer) Enqueue(in linear.ActivityInput, onDone func()) {
	ephemeral := in.Ephemeral != nil && *in.Ephemeral
	q := s.queueFor(in.AgentSessionID)

	var droppedCallbacks []func()

	q.mu.Lock()
	if ephemeral && len(q.items) > 0 {
		// Coalesce consecutive trailing ephemeral thoughts/actions if Linear is backlogged.
		last := q.items[len(q.items)-1]
		if last.ephemeral && last.flushCh == nil && len(q.items) >= 4 {
			if last.onDone != nil {
				droppedCallbacks = append(droppedCallbacks, last.onDone)
			}
			q.items[len(q.items)-1] = activityItem{input: in, ephemeral: true, onDone: onDone}
		} else {
			q.items = append(q.items, activityItem{input: in, ephemeral: true, onDone: onDone})
		}
	} else {
		if len(q.items) >= maxQueuedActivities {
			// Drop oldest ephemeral item to make room for a durable activity.
			for i, it := range q.items {
				if it.ephemeral && it.flushCh == nil {
					if it.onDone != nil {
						droppedCallbacks = append(droppedCallbacks, it.onDone)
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
	q.cond.Signal()
	q.mu.Unlock()

	for _, cb := range droppedCallbacks {
		cb()
	}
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
	if !q.running && len(q.items) == 0 {
		q.mu.Unlock()
		return
	}
	q.items = append(q.items, activityItem{flushCh: done})
	q.cond.Signal()
	q.mu.Unlock()

	select {
	case <-done:
	case <-ctx.Done():
	}
}

func (s *SessionStreamer) drain(sessionID string, q *sessionQueue) {
	for {
		q.mu.Lock()
		if len(q.items) == 0 {
			q.running = false
			q.mu.Unlock()
			return
		}
		item := q.items[0]
		q.items = q.items[1:]
		q.mu.Unlock()

		if item.flushCh != nil {
			close(item.flushCh)
			continue
		}

		if s.poster != nil {
			if _, err := s.poster.CreateAgentActivity(context.Background(), item.input); err != nil {
				s.logger.Warn("createAgentActivity failed", "session", sessionID, "err", err)
			}
		}
		if item.onDone != nil {
			item.onDone()
		}
	}
}

func boolPtr(v bool) *bool { return &v }
