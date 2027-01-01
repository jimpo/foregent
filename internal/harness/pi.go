package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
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

	h := &piHandle{
		logger:     reqLogger(req.Logger),
		emit:       emit,
		sessionID:  req.ResumeSessionID,
		pending:    make(map[string]chan piCommandResponse),
		toolParams: make(map[string]string),
		settled:    make(chan struct{}),
	}

	proc, err := newStdioProc(p.Binary, args, req)
	if err != nil {
		return nil, err
	}
	h.proc = proc
	proc.start(h.handleLine, h.closePending)

	if err := h.sendInitialPrompt(ctx, req.Prompt); err != nil {
		return nil, proc.abortStartup(err)
	}
	return h, nil
}

type piCommandResponse struct {
	Success      bool
	Error        string
	Data         json.RawMessage
	AfterSettled bool
}

type piHandle struct {
	logger *slog.Logger
	proc   *stdioProc
	emit   func(NormalizedEvent)
	reqSeq atomic.Int64

	mu          sync.Mutex
	stopped     bool
	interrupted bool
	isSettled   bool
	sessionID   string
	finalText   string
	lastErr     string
	pending     map[string]chan piCommandResponse
	toolParams  map[string]string

	settledOnce sync.Once
	settled     chan struct{}
}

func (h *piHandle) closePending() {
	h.mu.Lock()
	for id, ch := range h.pending {
		close(ch)
		delete(h.pending, id)
	}
	h.mu.Unlock()
}

func (h *piHandle) sendInitialPrompt(ctx context.Context, prompt string) error {
	// Keep a short timeout for get_state only; do not ignore failures (e.g. bad --session).
	stateCtx, cancelState := context.WithTimeout(ctx, 20*time.Second)
	rawState, err := h.command(stateCtx, "get_state", nil)
	cancelState()
	if err != nil {
		return fmt.Errorf("pi get_state: %w", err)
	}
	var st struct {
		SessionID   string `json:"sessionId"`
		SessionFile string `json:"sessionFile"`
	}
	if json.Unmarshal(rawState, &st) == nil {
		h.mu.Lock()
		if st.SessionFile != "" {
			h.sessionID = st.SessionFile
		} else if st.SessionID != "" {
			h.sessionID = st.SessionID
		}
		h.mu.Unlock()
	}

	// Do not apply a 20s timeout to prompt: Pi's _prepareRun can run compaction
	// before sending the prompt response on long resumed sessions.
	raw, err := h.command(ctx, "prompt", map[string]any{"message": prompt})
	if err != nil {
		return fmt.Errorf("pi prompt: %w", err)
	}
	var respData struct {
		Disposition string `json:"disposition"`
	}
	_ = json.Unmarshal(raw, &respData)
	if respData.Disposition == "handled" {
		h.mu.Lock()
		h.isSettled = true
		h.mu.Unlock()
		h.settledOnce.Do(func() { close(h.settled) })
		h.proc.scheduleExitGrace()
	}
	return nil
}

func (h *piHandle) command(ctx context.Context, cmdType string, fields map[string]any) (json.RawMessage, error) {
	id := fmt.Sprintf("req-%d", h.reqSeq.Add(1))
	respCh := make(chan piCommandResponse, 1)

	h.mu.Lock()
	if h.proc.isStdinClosed() {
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
		if cmdType == "steer" && resp.AfterSettled {
			return nil, errSteerClosed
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
	}
}

func (h *piHandle) sendJSON(v any) error {
	line, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return h.proc.sendLine(append(line, '\n'))
}

func (h *piHandle) Steer(ctx context.Context, message string) error {
	h.mu.Lock()
	if h.stopped || h.isSettled || h.proc.isStdinClosed() {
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
	if _, err := h.command(abortCtx, "abort", nil); err != nil {
		h.logger.Debug("harness graceful stop RPC failed; falling back to signal", "err", err)
	}
	cancel()

	h.proc.stop()
	return nil
}

func (h *piHandle) Wait() (RunResult, error) {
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
	select {
	case <-h.settled:
		if h.lastErr != "" {
			return res, errors.New(h.lastErr)
		}
		return res, nil
	default:
	}
	if h.lastErr != "" {
		return res, errors.New(h.lastErr)
	}
	if cmdErr != nil {
		if stderr := h.proc.stderrSummary(); stderr != "" {
			return res, fmt.Errorf("pi exited: %w: %s", cmdErr, Truncate(stderr, 400))
		}
		return res, fmt.Errorf("pi exited: %w", cmdErr)
	}
	return res, errors.New("pi exited before agent_settled")
}

type piEvent struct {
	Type       string          `json:"type"`
	ID         string          `json:"id"`
	Method     string          `json:"method"`
	Command    string          `json:"command"`
	Success    bool            `json:"success"`
	Error      string          `json:"error"`
	Data       json.RawMessage `json:"data"`
	Aborted    bool            `json:"aborted"`
	ToolCallID string          `json:"toolCallId"`
	ToolName   string          `json:"toolName"`
	Args       json.RawMessage `json:"args"`
	Result     json.RawMessage `json:"result"`
	IsError    bool            `json:"isError"`
	Message    *struct {
		Role       string          `json:"role"`
		StopReason string          `json:"stopReason"`
		ErrorMsg   string          `json:"errorMessage"`
		Content    json.RawMessage `json:"content"`
	} `json:"message"`
}

func (h *piHandle) handleLine(line []byte) {
	var ev piEvent
	if err := json.Unmarshal(line, &ev); err != nil {
		h.logger.Debug("ignoring non-JSON harness stdout line", "line_len", len(line), "err", err)
		return
	}

	switch ev.Type {
	case "response":
		if ev.ID != "" {
			h.mu.Lock()
			ch := h.pending[ev.ID]
			delete(h.pending, ev.ID)
			afterSettled := h.isSettled
			h.mu.Unlock()
			if ch != nil {
				ch <- piCommandResponse{
					Success:      ev.Success,
					Error:        ev.Error,
					Data:         ev.Data,
					AfterSettled: afterSettled,
				}
			}
		}

	case "extension_ui_request":
		// Cancel blocking dialog requests so headless Runs never hang waiting for UI input.
		switch ev.Method {
		case "select", "confirm", "input", "editor":
			if ev.ID != "" {
				_ = h.sendJSON(map[string]any{
					"type":      "extension_ui_response",
					"id":        ev.ID,
					"cancelled": true,
				})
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
		h.mu.Lock()
		if strings.EqualFold(ev.Message.StopReason, "error") {
			if ev.Message.ErrorMsg != "" {
				h.lastErr = ev.Message.ErrorMsg
			} else {
				h.lastErr = "pi assistant message ended with error"
			}
		} else {
			// Clear any previous transient error once a retry succeeds.
			h.lastErr = ""
		}
		h.mu.Unlock()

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
		h.isSettled = true
		if ev.Aborted {
			h.interrupted = true
		}
		h.mu.Unlock()
		h.settledOnce.Do(func() { close(h.settled) })
		h.proc.scheduleExitGrace()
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
