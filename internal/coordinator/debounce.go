package coordinator

import (
	"sync"
	"time"
)

// IssueDebouncer coalesces rapid per-Issue wake events over a configurable window
// (default 5s) with generation checks so canceled/cleaned-up Issues never fire stale wakes.
type IssueDebouncer struct {
	delay  time.Duration
	onFire func(issueKey string, events []WakeEvent)

	mu      sync.Mutex
	entries map[string]*debounceEntry
}

type debounceEntry struct {
	gen    uint64
	events []WakeEvent
	timer  *time.Timer
}

// NewIssueDebouncer creates a debouncer firing onFire after delay of inactivity per Issue.
func NewIssueDebouncer(delay time.Duration, onFire func(issueKey string, events []WakeEvent)) *IssueDebouncer {
	if delay <= 0 {
		delay = 5 * time.Second
	}
	return &IssueDebouncer{
		delay:   delay,
		onFire:  onFire,
		entries: make(map[string]*debounceEntry),
	}
}

// Add appends ev to issueKey's pending burst and resets its timer.
func (d *IssueDebouncer) Add(issueKey string, ev WakeEvent) {
	d.mu.Lock()
	defer d.mu.Unlock()

	e, ok := d.entries[issueKey]
	if !ok {
		e = &debounceEntry{}
		d.entries[issueKey] = e
	}
	e.gen++
	gen := e.gen
	e.events = append(e.events, ev)
	if e.timer != nil {
		e.timer.Stop()
	}
	e.timer = time.AfterFunc(d.delay, func() {
		d.fire(issueKey, gen)
	})
}

// Cancel discards all pending debounced events for issueKey (e.g. on stop or cleanup).
func (d *IssueDebouncer) Cancel(issueKey string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if e, ok := d.entries[issueKey]; ok {
		e.gen++
		if e.timer != nil {
			e.timer.Stop()
		}
		e.events = nil
		delete(d.entries, issueKey)
	}
}

func (d *IssueDebouncer) fire(issueKey string, gen uint64) {
	d.mu.Lock()
	e, ok := d.entries[issueKey]
	if !ok || e.gen != gen {
		d.mu.Unlock()
		return
	}
	events := e.events
	delete(d.entries, issueKey)
	d.mu.Unlock()

	if len(events) > 0 && d.onFire != nil {
		d.onFire(issueKey, events)
	}
}
