package harness

import (
	"context"
	"log/slog"
)

// Event kind constants produced by Harness adapters (Worker performs 1-behind
// buffering on EventText to emit protocol EventThought / TurnDone.FinalText).
const (
	EventThought     = "thought"
	EventActionStart = "action_start"
	EventActionEnd   = "action_end"
	EventText        = "text"
	EventError       = "error"
)

// NormalizedEvent is the Harness-agnostic stream event emitted to the Worker.
type NormalizedEvent struct {
	Kind       string
	ToolName   string
	ToolCallID string
	Parameter  string
	Body       string
}

// RunRequest configures a single Harness Turn invocation.
type RunRequest struct {
	WorkDir         string
	Prompt          string
	Model           string
	ResumeSessionID string
	Env             map[string]string
	RawLogPath      string
	Logger          *slog.Logger
}

// RunResult is returned when a Harness Turn exits.
type RunResult struct {
	HarnessSessionID string
	FinalText        string
	Interrupted      bool
}

// RunHandle controls a live Harness Turn.
type RunHandle interface {
	Steer(ctx context.Context, message string) error
	Stop(ctx context.Context) error
	Wait() (RunResult, error)
}

// Harness adapts one CLI coding runtime (agy, claude, codex, pi).
type Harness interface {
	Name() string
	Start(ctx context.Context, req RunRequest, emit func(NormalizedEvent)) (RunHandle, error)
}
