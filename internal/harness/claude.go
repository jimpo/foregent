package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
)

// Claude adapts the Claude Code CLI (`claude`) via -p --input-format stream-json
// --output-format stream-json --verbose --permission-mode bypassPermissions.
type Claude struct {
	Binary string
}

// NewClaude returns a Claude Harness adapter using binary (default "claude").
func NewClaude(binary string) *Claude {
	if binary == "" {
		binary = "claude"
	}
	return &Claude{Binary: binary}
}

func (c *Claude) Name() string { return "claude" }

func (c *Claude) Start(ctx context.Context, req RunRequest, emit func(NormalizedEvent)) (RunHandle, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	args := []string{
		"-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		"--permission-mode", "bypassPermissions",
	}
	if req.Model != "" {
		args = append(args, "--model", req.Model)
	}
	if req.ResumeSessionID != "" {
		args = append(args, "--resume", req.ResumeSessionID)
	}

	h := &claudeHandle{
		emit:       emit,
		toolNames:  make(map[string]string),
		toolParams: make(map[string]string),
	}

	proc, err := startStdioProc(c.Binary, args, req, h.handleLine, nil)
	if err != nil {
		return nil, err
	}
	h.proc = proc

	line, err := encodeClaudeUserMessage(req.Prompt)
	if err != nil {
		return nil, proc.abortStartup(fmt.Errorf("encode initial claude prompt: %w", err))
	}
	if err := proc.sendLine(line); err != nil {
		return nil, proc.abortStartup(fmt.Errorf("send initial claude prompt: %w", err))
	}
	return h, nil
}

type claudeHandle struct {
	proc *stdioProc
	emit func(NormalizedEvent)

	mu          sync.Mutex
	stopped     bool
	sawResult   bool
	sessionID   string
	finalText   string
	lastErr     string
	interrupted bool
	toolNames   map[string]string
	toolParams  map[string]string
}

func encodeClaudeUserMessage(content string) ([]byte, error) {
	msg := map[string]any{
		"type": "user",
		"message": map[string]any{
			"role":    "user",
			"content": content,
		},
	}
	line, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	return append(line, '\n'), nil
}

func (h *claudeHandle) Steer(_ context.Context, message string) error {
	line, err := encodeClaudeUserMessage(message)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopped || h.sawResult || h.proc.isStdinClosed() {
		return errSteerClosed
	}
	return h.proc.sendLine(line)
}

func (h *claudeHandle) Stop(_ context.Context) error {
	h.mu.Lock()
	h.stopped = true
	h.interrupted = true
	h.mu.Unlock()
	h.proc.stop()
	return nil
}

func (h *claudeHandle) Wait() (RunResult, error) {
	<-h.proc.done
	cmdErr, readErr := h.proc.errors()

	h.mu.Lock()
	defer h.mu.Unlock()
	res := RunResult{
		HarnessSessionID: h.sessionID,
		FinalText:        h.finalText,
		Interrupted:      h.interrupted,
	}
	if h.interrupted {
		return res, nil
	}
	if readErr != nil {
		return res, readErr
	}
	if errors.Is(cmdErr, exec.ErrWaitDelay) && h.sawResult && h.lastErr == "" {
		cmdErr = nil
	}
	if cmdErr != nil {
		if h.lastErr != "" {
			return res, fmt.Errorf("%s (%w)", h.lastErr, cmdErr)
		}
		if stderr := h.proc.stderrSummary(); stderr != "" {
			return res, fmt.Errorf("claude exited: %w: %s", cmdErr, Truncate(stderr, 400))
		}
		return res, fmt.Errorf("claude exited: %w", cmdErr)
	}
	if h.lastErr != "" {
		return res, errors.New(h.lastErr)
	}
	if !h.sawResult {
		return res, errors.New("claude exited without emitting a result event")
	}
	return res, nil
}

type claudeContentBlock struct {
	Type      string          `json:"type"`
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Input     json.RawMessage `json:"input"`
	Text      string          `json:"text"`
	Thinking  string          `json:"thinking"`
	ToolUseID string          `json:"tool_use_id"`
	Content   json.RawMessage `json:"content"`
	IsError   bool            `json:"is_error"`
}

type claudeEvent struct {
	Type      string   `json:"type"`
	Subtype   string   `json:"subtype"`
	SessionID string   `json:"session_id"`
	IsError   bool     `json:"is_error"`
	Result    string   `json:"result"`
	Errors    []string `json:"errors"`
	Message   *struct {
		Role    string               `json:"role"`
		Content []claudeContentBlock `json:"content"`
	} `json:"message"`
}

func (h *claudeHandle) handleLine(line []byte) {
	var ev claudeEvent
	if err := json.Unmarshal(line, &ev); err != nil {
		return
	}
	if ev.SessionID != "" {
		h.mu.Lock()
		h.sessionID = ev.SessionID
		h.mu.Unlock()
	}

	switch ev.Type {
	case "assistant":
		if ev.Message == nil || h.emit == nil {
			return
		}
		for _, blk := range ev.Message.Content {
			switch blk.Type {
			case "thinking":
				if strings.TrimSpace(blk.Thinking) != "" {
					h.emit(NormalizedEvent{Kind: EventThought, Body: blk.Thinking})
				}
			case "tool_use":
				param := Truncate(rawJSONSummary(blk.Input), DefaultOutputLimit)
				h.mu.Lock()
				h.toolNames[blk.ID] = blk.Name
				h.toolParams[blk.ID] = param
				h.mu.Unlock()
				h.emit(NormalizedEvent{
					Kind:       EventActionStart,
					ToolName:   blk.Name,
					ToolCallID: blk.ID,
					Parameter:  param,
				})
			case "text":
				if strings.TrimSpace(blk.Text) != "" {
					h.emit(NormalizedEvent{Kind: EventText, Body: blk.Text})
				}
			}
		}
	case "user":
		if ev.Message == nil || h.emit == nil {
			return
		}
		for _, blk := range ev.Message.Content {
			if blk.Type != "tool_result" {
				continue
			}
			h.mu.Lock()
			name := h.toolNames[blk.ToolUseID]
			param := h.toolParams[blk.ToolUseID]
			h.mu.Unlock()
			if name == "" {
				name = "tool"
			}
			out := extractClaudeToolResult(blk.Content)
			h.emit(NormalizedEvent{
				Kind:       EventActionEnd,
				ToolName:   name,
				ToolCallID: blk.ToolUseID,
				Parameter:  param,
				Body:       Truncate(out, DefaultOutputLimit),
			})
		}
	case "result":
		// Claude can fold mid-tool steers into the active Turn and emit a single
		// result for multiple stdin user messages (or emit a second result for an
		// already-queued stdin message before EOF). Close stdin on the first result
		// and keep reading stdout until exit so Wait() never hangs.
		h.mu.Lock()
		h.sawResult = true
		if ev.Result != "" {
			h.finalText = ev.Result
		}
		if ev.IsError || (ev.Subtype != "" && !strings.EqualFold(ev.Subtype, "success")) {
			switch {
			case ev.Result != "":
				h.lastErr = ev.Result
			case len(ev.Errors) > 0:
				h.lastErr = strings.Join(ev.Errors, "; ")
			default:
				h.lastErr = fmt.Sprintf("claude finished with subtype %q", ev.Subtype)
			}
		} else {
			h.lastErr = ""
		}
		h.mu.Unlock()
		h.proc.scheduleExitGrace()
	}
}

func extractClaudeToolResult(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &blocks); err == nil && len(blocks) > 0 {
		var parts []string
		for _, b := range blocks {
			if b.Text != "" {
				parts = append(parts, b.Text)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	return trimmed
}
