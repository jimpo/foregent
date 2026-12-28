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
	"sync/atomic"
	"syscall"
	"time"
)

// Pi adapts the Pi coding agent CLI (`pi --mode rpc --approve`) via JSONL over stdio.
type Pi struct {
	Binary string
}

// NewPi returns a Pi Harness adapter using binary (default "pi").
func NewPi(binary string) *Pi {
	if binary == "" {
		binary = "pi"
	}
	return &Pi{Binary: binary}
}

func (p *Pi) Name() string { return "pi" }

func (p *Pi) Start(ctx context.Context, req RunRequest, emit func(NormalizedEvent)) (RunHandle, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	args := []string{
		"--mode", "rpc",
		"--approve",
	}
	if req.Model != "" {
		args = append(args, "--model", req.Model)
	}
	if req.ResumeSessionID != "" {
		args = append(args, "--session", req.ResumeSessionID)
	}

	cmd := exec.Command(p.Binary, args...)
	cmd.Dir = req.WorkDir
	cmd.Env = MergeEnv(req.Env)
	ConfigureProcessGroup(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("pi stdin pipe: %w", err)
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
		return nil, fmt.Errorf("start pi: %w", err)
	}

	var logFile *os.File
	if req.RawLogPath != "" {
		logFile, _ = os.OpenFile(req.RawLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	}

	h := &piHandle{
		cmd:        cmd,
		stdin:      stdin,
		stdinCh:    make(chan []byte, 64),
		emit:       emit,
		logFile:    logFile,
		sessionID:  req.ResumeSessionID,
		pending:    make(map[string]chan piCommandResponse),
		toolParams: make(map[string]string),
		settled:    make(chan struct{}),
		done:       make(chan struct{}),
	}

	go h.stdinLoop()
	go h.run(stdoutR, stdoutW, stderrR, stderrW)

	if err := h.sendInitialPrompt(ctx, req.Prompt); err != nil {
		_ = h.Stop(context.Background())
		<-h.done
		return nil, err
	}
	return h, nil
}

type piCommandResponse struct {
	Success bool
	Error   string
	Data    json.RawMessage
}

type piHandle struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	stdinCh chan []byte
	emit    func(NormalizedEvent)
	logFile *os.File

	reqSeq atomic.Int64

	mu          sync.Mutex
	stdinClosed bool
	stopped     bool
	interrupted bool
	sessionID   string
	finalText   string
	lastErr     string
	pending     map[string]chan piCommandResponse
	toolParams  map[string]string

	settledOnce sync.Once
	settled     chan struct{}
	done        chan struct{}
	waitErr     error
}

func (h *piHandle) sendInitialPrompt(ctx context.Context, prompt string) error {
	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	// Capture session ID up front via get_state (RPC mode does not emit a session header).
	if raw, err := h.command(initCtx, "get_state", nil); err == nil {
		var st struct {
			SessionID   string `json:"sessionId"`
			SessionFile string `json:"sessionFile"`
		}
		if json.Unmarshal(raw, &st) == nil {
			h.mu.Lock()
			if st.SessionFile != "" {
				h.sessionID = st.SessionFile
			} else if st.SessionID != "" {
				h.sessionID = st.SessionID
			}
			h.mu.Unlock()
		}
	}

	raw, err := h.command(initCtx, "prompt", map[string]any{"message": prompt})
	if err != nil {
		return fmt.Errorf("pi prompt: %w", err)
	}
	var respData struct {
		Disposition string `json:"disposition"`
	}
	_ = json.Unmarshal(raw, &respData)
	// Per pi rpc.md: if disposition == "handled", no run started so don't wait for agent_settled.
	if respData.Disposition == "handled" {
		h.mu.Lock()
		h.closeStdinLocked()
		h.mu.Unlock()
		h.settledOnce.Do(func() { close(h.settled) })
	}
	return nil
}

func (h *piHandle) command(ctx context.Context, cmdType string, fields map[string]any) (json.RawMessage, error) {
	id := fmt.Sprintf("req-%d", h.reqSeq.Add(1))
	respCh := make(chan piCommandResponse, 1)

	h.mu.Lock()
	if h.stdinClosed {
		h.mu.Unlock()
		return nil, errSteerClosed
	}
	h.pending[id] = respCh
	h.mu.Unlock()

	msg := map[string]any{"id": id, "type": cmdType}
	for k, v := range fields {
		msg[k] = v
	}
	if err := h.sendJSON(msg); err != nil {
		h.mu.Lock()
		delete(h.pending, id)
		h.mu.Unlock()
		return nil, err
	}

	select {
	case resp, ok := <-respCh:
		if !ok {
			return nil, errors.New("pi exited before command response")
		}
		if !resp.Success {
			if resp.Error != "" {
				return nil, errors.New(resp.Error)
			}
			return nil, fmt.Errorf("pi command %s failed", cmdType)
		}
		return resp.Data, nil
	case <-ctx.Done():
		h.mu.Lock()
		delete(h.pending, id)
		h.mu.Unlock()
		return nil, ctx.Err()
	case <-h.done:
		return nil, errors.New("pi exited")
	}
}

func (h *piHandle) sendJSON(v any) error {
	line, err := json.Marshal(v)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stdinClosed {
		return errSteerClosed
	}
	select {
	case h.stdinCh <- line:
		return nil
	default:
		return errSteerClosed
	}
}

func (h *piHandle) stdinLoop() {
	defer h.stdin.Close()
	for line := range h.stdinCh {
		if _, err := h.stdin.Write(line); err != nil {
			return
		}
	}
}

func (h *piHandle) closeStdinLocked() {
	if h.stdinClosed {
		return
	}
	h.stdinClosed = true
	close(h.stdinCh)
}

func (h *piHandle) Steer(ctx context.Context, message string) error {
	h.mu.Lock()
	if h.stdinClosed || h.stopped {
		h.mu.Unlock()
		return errSteerClosed
	}
	h.mu.Unlock()

	steerCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, err := h.command(steerCtx, "steer", map[string]any{"message": message})
	return err
}

func (h *piHandle) Stop(ctx context.Context) error {
	h.mu.Lock()
	h.stopped = true
	h.interrupted = true
	h.mu.Unlock()

	abortCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	_, _ = h.command(abortCtx, "abort", nil)
	cancel()

	h.mu.Lock()
	h.closeStdinLocked()
	h.mu.Unlock()

	StopProcessGroup(h.cmd, h.done, 5*time.Second)
	return nil
}

func (h *piHandle) Wait() (RunResult, error) {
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

func (h *piHandle) run(stdoutR *io.PipeReader, stdoutW *io.PipeWriter, stderrR *io.PipeReader, stderrW *io.PipeWriter) {
	defer close(h.done)
	defer func() {
		if h.logFile != nil {
			_ = h.logFile.Close()
		}
		h.mu.Lock()
		for id, ch := range h.pending {
			close(ch)
			delete(h.pending, id)
		}
		h.mu.Unlock()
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
	select {
	case <-h.settled:
		if errors.Is(cmdErr, exec.ErrWaitDelay) && h.lastErr == "" {
			return
		}
		if cmdErr != nil && h.lastErr == "" {
			return
		}
		return
	default:
	}
	if cmdErr != nil {
		if msg := strings.TrimSpace(stderrBuf.String()); msg != "" {
			h.waitErr = fmt.Errorf("pi exited: %w: %s", cmdErr, Truncate(msg, 400))
		} else {
			h.waitErr = fmt.Errorf("pi exited: %w", cmdErr)
		}
		return
	}
	if h.lastErr == "" {
		h.waitErr = errors.New("pi exited before agent_settled")
	}
}

type piEvent struct {
	Type         string          `json:"type"`
	ID           string          `json:"id"`
	Command      string          `json:"command"`
	Success      bool            `json:"success"`
	Error        string          `json:"error"`
	ErrorMessage string          `json:"errorMessage"`
	Data         json.RawMessage `json:"data"`
	Aborted      bool            `json:"aborted"`
	ToolCallID   string          `json:"toolCallId"`
	ToolName     string          `json:"toolName"`
	Args         json.RawMessage `json:"args"`
	Result       json.RawMessage `json:"result"`
	IsError      bool            `json:"isError"`
	Message      *struct {
		Role       string          `json:"role"`
		StopReason string          `json:"stopReason"`
		ErrorMsg   string          `json:"errorMessage"`
		Content    json.RawMessage `json:"content"`
	} `json:"message"`
}

func (h *piHandle) handleLine(line []byte) {
	var ev piEvent
	if err := json.Unmarshal(line, &ev); err != nil {
		return
	}

	switch ev.Type {
	case "response":
		if ev.ID != "" {
			h.mu.Lock()
			ch := h.pending[ev.ID]
			delete(h.pending, ev.ID)
			h.mu.Unlock()
			if ch != nil {
				ch <- piCommandResponse{
					Success: ev.Success,
					Error:   ev.Error,
					Data:    ev.Data,
				}
			}
		}

	case "tool_execution_start":
		if h.emit == nil {
			return
		}
		param := Truncate(rawJSONSummary(ev.Args), DefaultOutputLimit)
		h.mu.Lock()
		h.toolParams[ev.ToolCallID] = param
		h.mu.Unlock()
		h.emit(NormalizedEvent{
			Kind:       EventActionStart,
			ToolName:   ev.ToolName,
			ToolCallID: ev.ToolCallID,
			Parameter:  param,
		})

	case "tool_execution_end":
		if h.emit == nil {
			return
		}
		h.mu.Lock()
		param := h.toolParams[ev.ToolCallID]
		h.mu.Unlock()
		out := extractPiToolResult(ev.Result)
		h.emit(NormalizedEvent{
			Kind:       EventActionEnd,
			ToolName:   ev.ToolName,
			ToolCallID: ev.ToolCallID,
			Parameter:  param,
			Body:       Truncate(out, DefaultOutputLimit),
		})

	case "message_end":
		if ev.Message == nil || ev.Message.Role != "assistant" {
			return
		}
		if strings.EqualFold(ev.Message.StopReason, "error") && ev.Message.ErrorMsg != "" {
			h.mu.Lock()
			h.lastErr = ev.Message.ErrorMsg
			h.mu.Unlock()
		}
		texts, thoughts := extractPiAssistantBlocks(ev.Message.Content)
		if h.emit != nil {
			for _, th := range thoughts {
				h.emit(NormalizedEvent{Kind: EventThought, Body: th})
			}
		}
		if len(texts) > 0 {
			joined := strings.Join(texts, "\n")
			h.mu.Lock()
			h.finalText = joined
			h.mu.Unlock()
			if h.emit != nil {
				h.emit(NormalizedEvent{Kind: EventText, Body: joined})
			}
		}

	case "agent_settled":
		h.mu.Lock()
		if ev.Aborted {
			h.interrupted = true
		}
		// Close stdin to request orderly shutdown of pi after agent_settled.
		h.closeStdinLocked()
		h.mu.Unlock()
		h.settledOnce.Do(func() { close(h.settled) })
	}
}

func extractPiAssistantBlocks(raw json.RawMessage) (texts, thoughts []string) {
	var blocks []struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		Thinking string `json:"thinking"`
	}
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return nil, nil
	}
	for _, b := range blocks {
		switch b.Type {
		case "text":
			if strings.TrimSpace(b.Text) != "" {
				texts = append(texts, b.Text)
			}
		case "thinking":
			if strings.TrimSpace(b.Thinking) != "" {
				thoughts = append(thoughts, b.Thinking)
			}
		}
	}
	return texts, thoughts
}

func extractPiToolResult(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var obj struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(raw, &obj); err == nil && len(obj.Content) > 0 {
		var parts []string
		for _, c := range obj.Content {
			if c.Text != "" {
				parts = append(parts, c.Text)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	return rawJSONSummary(raw)
}
