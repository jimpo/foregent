package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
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

	cmd := exec.Command(c.Binary, args...)
	cmd.Dir = req.WorkDir
	cmd.Env = MergeEnv(req.Env)
	ConfigureProcessGroup(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("claude stdin pipe: %w", err)
	}
	stdoutR, stdoutW := io.Pipe()
	stderrR, stderrW := io.Pipe()
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW

	if err := cmd.Start(); err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		_ = stderrR.Close()
		_ = stderrW.Close()
		return nil, fmt.Errorf("start claude: %w", err)
	}

	var logFile *os.File
	if req.RawLogPath != "" {
		logFile, _ = os.OpenFile(req.RawLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	}

	h := &claudeHandle{
		cmd:          cmd,
		stdin:        stdin,
		stdinCh:      make(chan []byte, 32),
		emit:         emit,
		logFile:      logFile,
		pendingTurns: 1,
		done:         make(chan struct{}),
		toolNames:    make(map[string]string),
		toolParams:   make(map[string]string),
	}

	line, err := encodeClaudeUserMessage(req.Prompt)
	if err != nil {
		_ = stdin.Close()
		SignalProcessGroup(cmd, syscall.SIGKILL)
		_ = cmd.Wait()
		_ = stdoutW.Close()
		_ = stderrW.Close()
		_ = stdoutR.Close()
		_ = stderrR.Close()
		if logFile != nil {
			_ = logFile.Close()
		}
		return nil, fmt.Errorf("encode initial claude prompt: %w", err)
	}
	h.stdinCh <- line

	go h.stdinLoop()
	go h.run(stdoutR, stdoutW, stderrR, stderrW)
	return h, nil
}

type claudeHandle struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	stdinCh chan []byte
	emit    func(NormalizedEvent)
	logFile *os.File

	mu           sync.Mutex
	stdinClosed  bool
	stopped      bool
	pendingTurns int
	sawResult    bool
	sessionID    string
	finalText    string
	lastErr      string
	interrupted  bool
	toolNames    map[string]string
	toolParams   map[string]string

	done    chan struct{}
	waitErr error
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

func (h *claudeHandle) stdinLoop() {
	defer h.stdin.Close()
	for line := range h.stdinCh {
		if _, err := h.stdin.Write(line); err != nil {
			return
		}
	}
}

func (h *claudeHandle) closeStdinLocked() {
	if h.stdinClosed {
		return
	}
	h.stdinClosed = true
	close(h.stdinCh)
}

func (h *claudeHandle) Steer(_ context.Context, message string) error {
	line, err := encodeClaudeUserMessage(message)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stdinClosed || h.stopped {
		return errSteerClosed
	}
	select {
	case h.stdinCh <- line:
		h.pendingTurns++
		return nil
	default:
		return errSteerClosed
	}
}

func (h *claudeHandle) Stop(_ context.Context) error {
	h.mu.Lock()
	h.stopped = true
	h.interrupted = true
	h.closeStdinLocked()
	h.mu.Unlock()

	StopProcessGroup(h.cmd, h.done, 5*time.Second)
	return nil
}

func (h *claudeHandle) Wait() (RunResult, error) {
	<-h.done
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
	if h.waitErr != nil {
		return res, h.waitErr
	}
	if h.lastErr != "" {
		return res, errors.New(h.lastErr)
	}
	return res, nil
}

func (h *claudeHandle) run(stdoutR *io.PipeReader, stdoutW *io.PipeWriter, stderrR *io.PipeReader, stderrW *io.PipeWriter) {
	defer close(h.done)
	defer func() {
		if h.logFile != nil {
			_ = h.logFile.Close()
		}
	}()

	var stderrBuf strings.Builder
	stderrDone := make(chan struct{})
	go func() {
		defer close(stderrDone)
		_ = ReadLines(stderrR, func(line []byte) {
			if stderrBuf.Len() < 4096 {
				stderrBuf.Write(line)
				stderrBuf.WriteByte('\n')
			}
		})
	}()

	stdoutDone := make(chan error, 1)
	go func() {
		stdoutDone <- ReadLines(stdoutR, func(line []byte) {
			if h.logFile != nil {
				_, _ = h.logFile.Write(line)
				_, _ = h.logFile.Write([]byte{'\n'})
			}
			h.handleLine(line)
		})
	}()

	cmdErr := h.cmd.Wait()
	SignalProcessGroup(h.cmd, syscall.SIGKILL)

	h.mu.Lock()
	h.closeStdinLocked()
	h.mu.Unlock()

	_ = stdoutW.Close()
	_ = stderrW.Close()
	readErr := <-stdoutDone
	<-stderrDone
	_ = stdoutR.Close()
	_ = stderrR.Close()

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.interrupted {
		return
	}
	if readErr != nil {
		h.waitErr = readErr
		return
	}
	if errors.Is(cmdErr, exec.ErrWaitDelay) && h.sawResult && h.lastErr == "" && h.pendingTurns <= 0 {
		cmdErr = nil
	}
	if cmdErr != nil {
		if h.lastErr != "" {
			h.waitErr = fmt.Errorf("%s (%w)", h.lastErr, cmdErr)
		} else if msg := strings.TrimSpace(stderrBuf.String()); msg != "" {
			h.waitErr = fmt.Errorf("claude exited: %w: %s", cmdErr, Truncate(msg, 400))
		} else {
			h.waitErr = fmt.Errorf("claude exited: %w", cmdErr)
		}
		return
	}
	if !h.sawResult {
		h.waitErr = errors.New("claude exited without emitting a result event")
		return
	}
	if h.pendingTurns > 0 {
		h.waitErr = fmt.Errorf("claude exited with %d unfinished turn(s)", h.pendingTurns)
	}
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
	Type      string `json:"type"`
	Subtype   string `json:"subtype"`
	SessionID string `json:"session_id"`
	IsError   bool   `json:"is_error"`
	Result    string `json:"result"`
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
		h.mu.Lock()
		h.sawResult = true
		if ev.Result != "" {
			h.finalText = ev.Result
		}
		if ev.IsError || (ev.Subtype != "" && !strings.EqualFold(ev.Subtype, "success")) {
			if ev.Result != "" {
				h.lastErr = ev.Result
			} else {
				h.lastErr = fmt.Sprintf("claude finished with subtype %q", ev.Subtype)
			}
		} else {
			h.lastErr = ""
		}
		h.pendingTurns--
		if h.pendingTurns <= 0 {
			h.closeStdinLocked()
		}
		h.mu.Unlock()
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
