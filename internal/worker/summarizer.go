package worker

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jimpo/foregent/internal/harness"
)

const (
	DefaultSummaryInterval = 30 * time.Second
	DefaultSummaryCLI      = "claude"
	DefaultSummaryModel    = "haiku"

	summaryTimeout        = 15 * time.Second
	maxSummaryRunes       = 300
	maxSummaryEventRunes  = 240
	maxSummaryDeltaEvents = 40
	maxSummaryDeltaBytes  = 6000
)

// SummaryConfig configures the periodic ephemeral Turn summarizer.
type SummaryConfig struct {
	// Interval between summary ticks. Zero defaults to DefaultSummaryInterval (30s);
	// negative values are rejected by New.
	Interval time.Duration
	// CLI selects the headless summarizer backend: "claude" (default when empty)
	// or "none" (skip CLI and always use deterministic 1-liner fallback).
	// Exact lowercase values only; "none" takes priority even if Run is set.
	CLI string
	// Model overrides the CLI model ID. Empty defaults to DefaultSummaryModel ("haiku")
	// when CLI is "claude".
	Model string
	// Run optionally overrides the claude CLI invocation (primarily for tests).
	// Ignored when CLI is "none".
	Run func(ctx context.Context, prompt string) (string, error)
}

// Effective returns a normalized copy of SummaryConfig with defaults applied.
func (c SummaryConfig) Effective() SummaryConfig {
	eff := c
	if eff.Interval <= 0 {
		eff.Interval = DefaultSummaryInterval
	}
	if eff.CLI == "" {
		eff.CLI = DefaultSummaryCLI
	}
	if eff.CLI == "none" {
		eff.Model = ""
	} else if eff.CLI == "claude" && eff.Model == "" {
		eff.Model = DefaultSummaryModel
	}
	return eff
}

type turnSummarizer struct {
	interval time.Duration
	cli      string
	model    string
	run      func(ctx context.Context, prompt string) (string, error)
	logger   *slog.Logger
	onEmit   func(body string)

	sumCtx context.Context
	cancel context.CancelFunc

	startOnce sync.Once
	started   atomic.Bool
	done      chan struct{}

	mu           sync.Mutex
	pending      []harness.NormalizedEvent
	pendingBytes int
	dropped      int

	prevStatus      string
	warnedCLIFailed bool
	warnedCLIEmpty  bool
}

func newTurnSummarizer(turnCtx context.Context, cfg SummaryConfig, logger *slog.Logger, onEmit func(body string)) *turnSummarizer {
	eff := cfg.Effective()
	run := eff.Run
	if run == nil {
		model := eff.Model
		run = func(ctx context.Context, prompt string) (string, error) {
			return harness.RunClaudeOnce(ctx, model, prompt)
		}
	}
	if logger == nil {
		logger = slog.Default()
	}
	sumCtx, cancel := context.WithCancel(turnCtx)
	return &turnSummarizer{
		interval: eff.Interval,
		cli:      eff.CLI,
		model:    eff.Model,
		run:      run,
		logger:   logger,
		onEmit:   onEmit,
		sumCtx:   sumCtx,
		cancel:   cancel,
		done:     make(chan struct{}),
	}
}

func (s *turnSummarizer) Start() {
	s.startOnce.Do(func() {
		s.started.Store(true)
		go s.loop()
	})
}

func (s *turnSummarizer) Stop() {
	s.cancel()
	if s.started.Load() {
		<-s.done
	}
}

// Record appends a normalized event from the main agent stream without blocking emit.
func (s *turnSummarizer) Record(ev harness.NormalizedEvent) {
	if ev.Kind == "" {
		return
	}
	ev.ToolCallID = ""
	ev.ToolName = harness.Truncate(ev.ToolName, maxSummaryEventRunes)
	ev.Parameter = harness.Truncate(ev.Parameter, maxSummaryEventRunes)
	if ev.Kind == harness.EventActionEnd {
		ev.Body = truncateHeadTail(ev.Body, maxSummaryEventRunes)
	} else {
		ev.Body = harness.Truncate(ev.Body, maxSummaryEventRunes)
	}
	if (ev.Kind == harness.EventText || ev.Kind == harness.EventThought) && ev.Body == "" {
		return
	}

	sz := summaryEventBytes(ev)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending = append(s.pending, ev)
	s.pendingBytes += sz
	for len(s.pending) > maxSummaryDeltaEvents || (s.pendingBytes > maxSummaryDeltaBytes && len(s.pending) > 0) {
		oldest := s.pending[0]
		s.pending = s.pending[1:]
		s.pendingBytes -= summaryEventBytes(oldest)
		s.dropped++
	}
	if len(s.pending) == 0 {
		s.pendingBytes = 0
	}
}

func (s *turnSummarizer) drainPending() (delta []harness.NormalizedEvent, dropped int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 && s.dropped == 0 {
		return nil, 0
	}
	delta = s.pending
	s.pending = nil
	s.pendingBytes = 0
	dropped = s.dropped
	s.dropped = 0
	return delta, dropped
}

func (s *turnSummarizer) loop() {
	defer close(s.done)
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.sumCtx.Done():
			return
		case <-ticker.C:
			s.runTick()
		}
	}
}

func (s *turnSummarizer) runTick() {
	if s.sumCtx.Err() != nil {
		return
	}
	delta, dropped := s.drainPending()
	if len(delta) == 0 && dropped == 0 {
		s.logger.Debug("turn summarizer tick skipped: idle")
		return
	}

	var summary string
	var source string
	if s.cli == "none" {
		summary = sanitizeSummary(deterministicSummary(delta, dropped))
		source = "fallback"
		s.logger.Debug("turn summarizer used deterministic fallback", "reason", "cli_none", "events", len(delta), "dropped", dropped)
	} else {
		prompt := buildSummaryPrompt(s.prevStatus, delta, dropped)
		callCtx, callCancel := context.WithTimeout(s.sumCtx, summaryTimeout)
		start := time.Now()
		out, err := s.run(callCtx, prompt)
		callCancel()
		duration := time.Since(start).Round(time.Millisecond)

		// Never emit a fallback summary if the Turn completed or stopped during the call.
		if s.sumCtx.Err() != nil {
			s.logger.Debug("turn summarizer tick canceled during CLI call", "cli", s.cli, "model", s.model, "duration", duration)
			return
		}
		if err != nil {
			if !s.warnedCLIFailed {
				s.warnedCLIFailed = true
				s.logger.Warn("turn summarizer CLI failed; using deterministic fallback",
					"reason", "cli_error", "cli", s.cli, "model", s.model, "duration", duration, "events", len(delta), "dropped", dropped, "err", err)
			} else {
				s.logger.Debug("turn summarizer CLI failed; using deterministic fallback",
					"reason", "cli_error", "cli", s.cli, "model", s.model, "duration", duration, "events", len(delta), "dropped", dropped, "err", err)
			}
			summary = sanitizeSummary(deterministicSummary(delta, dropped))
			source = "fallback"
		} else {
			summary = sanitizeSummary(out)
			if summary == "" {
				if !s.warnedCLIEmpty {
					s.warnedCLIEmpty = true
					s.logger.Warn("turn summarizer CLI returned empty output; using deterministic fallback",
						"reason", "empty_output", "cli", s.cli, "model", s.model, "duration", duration, "events", len(delta), "dropped", dropped)
				} else {
					s.logger.Debug("turn summarizer CLI returned empty output; using deterministic fallback",
						"reason", "empty_output", "cli", s.cli, "model", s.model, "duration", duration, "events", len(delta), "dropped", dropped)
				}
				summary = sanitizeSummary(deterministicSummary(delta, dropped))
				source = "fallback"
			} else {
				source = "cli"
				s.logger.Debug("turn summarizer CLI succeeded",
					"cli", s.cli, "model", s.model, "duration", duration, "events", len(delta), "dropped", dropped, "summary_len", len(summary))
			}
		}
	}

	if summary == "" || s.sumCtx.Err() != nil {
		return
	}
	s.prevStatus = summary
	if s.onEmit != nil {
		s.logger.Debug("turn summarizer emitting summary", "source", source, "summary_len", len(summary), "summary", summary)
		s.onEmit(summary)
	}
}

func truncateHeadTail(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	runes := []rune(s)
	if maxRunes <= 0 || len(runes) <= maxRunes {
		return s
	}
	const sep = " ... "
	headLen := maxRunes / 2
	tailLen := maxRunes - headLen
	return strings.TrimRight(string(runes[:headLen]), " \t\r\n") + sep + strings.TrimLeft(string(runes[len(runes)-tailLen:]), " \t\r\n")
}

func summaryEventBytes(ev harness.NormalizedEvent) int {
	return len(ev.Kind) + len(ev.ToolName) + len(ev.Parameter) + len(ev.Body) + 1
}

func sanitizeSummary(s string) string {
	collapsed := strings.Join(strings.Fields(s), " ")
	return harness.Truncate(collapsed, maxSummaryRunes)
}

func buildSummaryPrompt(prevStatus string, delta []harness.NormalizedEvent, dropped int) string {
	var b strings.Builder
	b.WriteString("Summarize this coding agent's current progress in 1-2 short plain-English sentences for a Linear ticket status indicator.\n")
	b.WriteString("Describe the current activity and any surprises or blockers.\n")
	b.WriteString("Do NOT include raw tool names, file paths, code symbols, line numbers, or URLs.\n")
	b.WriteString("Output ONLY the plain-English summary text (no markdown headers, bullets, quotes, or preamble).\n")
	if prevStatus != "" {
		b.WriteString("\nPrevious status: ")
		b.WriteString(prevStatus)
		b.WriteByte('\n')
	}
	if dropped > 0 {
		fmt.Fprintf(&b, "\nNote: %d earlier events were omitted.\n", dropped)
	}
	b.WriteString("\nRecent events:\n")
	for _, ev := range delta {
		b.WriteString("- ")
		b.WriteString(ev.Kind)
		if ev.ToolName != "" {
			b.WriteString(" [")
			b.WriteString(ev.ToolName)
			b.WriteByte(']')
		}
		if ev.Parameter != "" {
			b.WriteByte(' ')
			b.WriteString(ev.Parameter)
		}
		if ev.Body != "" {
			b.WriteString(" :: ")
			b.WriteString(ev.Body)
		}
		b.WriteByte('\n')
	}
	return b.String()
}

func deterministicSummary(delta []harness.NormalizedEvent, dropped int) string {
	var (
		readSearch bool
		edit       bool
		testCheck  bool
		gitOp      bool
		command    bool
		subagent   bool
		thinking   bool
		hadError   bool
	)

	for _, ev := range delta {
		switch ev.Kind {
		case harness.EventError:
			hadError = true
		case harness.EventThought, harness.EventText:
			thinking = true
		case harness.EventActionStart, harness.EventActionEnd:
			cat := classifyToolActivity(ev.ToolName, ev.Parameter)
			switch cat {
			case "read_search":
				readSearch = true
			case "edit":
				edit = true
			case "test_check":
				testCheck = true
			case "git":
				gitOp = true
			case "subagent":
				subagent = true
			case "command":
				command = true
			case "planning":
				thinking = true
			}
		}
	}

	var parts []string
	if readSearch {
		parts = append(parts, "reading and searching the codebase")
	}
	if edit {
		parts = append(parts, "editing code")
	}
	if testCheck {
		parts = append(parts, "running tests and checks")
	}
	if gitOp {
		parts = append(parts, "running git operations")
	}
	if command {
		parts = append(parts, "running commands")
	}
	if subagent {
		parts = append(parts, "coordinating subagents")
	}
	if thinking && len(parts) == 0 {
		parts = append(parts, "analyzing and planning next steps")
	}

	if len(parts) == 0 {
		if hadError {
			return "Hit an error while working through the current step."
		}
		return "Working through the current step."
	}

	if len(parts) > 3 {
		parts = parts[:3]
	}

	var summary string
	switch len(parts) {
	case 1:
		summary = "Currently " + parts[0]
	case 2:
		summary = "Currently " + parts[0] + ", and " + parts[1]
	default:
		summary = "Currently " + strings.Join(parts[:len(parts)-1], ", ") + ", and " + parts[len(parts)-1]
	}
	if hadError {
		return summary + "; hit an error along the way."
	}
	return summary + "."
}

func classifyToolActivity(toolName, param string) string {
	tool := strings.ToLower(strings.TrimSpace(toolName))
	p := strings.ToLower(strings.TrimSpace(param))

	switch {
	case containsAny(tool, "todowrite", "todoread", "taskcreate", "taskupdate", "tasklist", "taskget", "update_steps"):
		return "planning"
	case containsAny(tool, "subagent", "invoke_subagent", "send_message", "spawn_agent", "swarm", "agent", "task"):
		return "subagent"
	case containsAny(tool, "edit", "write", "patch", "filechange", "replace", "notebook", "create_file", "delete_file"):
		return "edit"
	case containsAny(tool, "test", "lint", "check", "vet", "fmt"):
		return "test_check"
	case containsAny(tool, "read", "view", "search", "grep", "glob", "find", "list", "cat", "fetch", "websearch", "inspect"):
		return "read_search"
	case containsAny(tool, "git"):
		return "git"
	case containsAny(tool, "bash", "shell", "command", "exec", "terminal") || tool == "sh":
		switch {
		case isTestOrCheckCommand(p):
			return "test_check"
		case isGitCommand(p):
			return "git"
		default:
			return "command"
		}
	default:
		switch {
		case isTestOrCheckCommand(p):
			return "test_check"
		case isGitCommand(p):
			return "git"
		default:
			return ""
		}
	}
}

func isTestOrCheckCommand(cmd string) bool {
	return containsAny(cmd,
		"go test", "go vet", "gofmt", "go build",
		"pytest", "unittest",
		"cargo test", "cargo check", "cargo clippy",
		"npm test", "pnpm test", "yarn test", "vitest", "jest",
		"eslint", "golangci-lint", "prek", "nix flake check", "nix build", "make test",
	)
}

func isGitCommand(cmd string) bool {
	for _, field := range strings.Fields(cmd) {
		if field == "git" || field == "gh" {
			return true
		}
	}
	return false
}

func containsAny(s string, needles ...string) bool {
	for _, n := range needles {
		if strings.Contains(s, n) {
			return true
		}
	}
	return false
}
