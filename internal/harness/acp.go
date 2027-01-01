package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const defaultACPSteerAckWindow = 200 * time.Millisecond

// ACP adapts any Agent Client Protocol (ACP) CLI speaking JSON-RPC 2.0 over stdio.
// Construct instances via NewACP.
type ACP struct {
	name   string
	Binary string
	Args   []string
}

// NewACP returns a generic ACP Harness adapter using binary (default name) and a copy of args.
func NewACP(name, binary string, args []string) *ACP {
	if binary == "" {
		binary = name
	}
	return &ACP{
		name:   name,
		Binary: binary,
		Args:   append([]string(nil), args...),
	}
}

func (a *ACP) Name() string {
	if a.name == "" {
		return "acp"
	}
	return a.name
}

func (a *ACP) Start(ctx context.Context, req RunRequest, emit func(NormalizedEvent)) (RunHandle, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	h := &acpHandle{
		name:           a.Name(),
		logger:         reqLogger(req.Logger),
		emit:           emit,
		steerAckWindow: defaultACPSteerAckWindow,
		pending:        make(map[int64]chan acpRPCResponse),
		activePrompts:  make(map[int64]chan acpRPCResponse),
		steerWaiters:   make(map[int64]chan struct{}),
		startedTools:   make(map[string]string),
		finishedTools:  make(map[string]bool),
		toolParams:     make(map[string]string),
	}

	proc, err := newStdioProc(a.Binary, a.Args, req)
	if err != nil {
		return nil, err
	}
	h.proc = proc
	proc.start(h.handleLine, h.closePending)

	if err := h.handshakeAndStart(ctx, req); err != nil {
		return nil, proc.abortStartup(err)
	}
	return h, nil
}

type acpRPCResponse struct {
	Result json.RawMessage
	Err    string
}

type acpRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type acpWireMessage struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *acpRPCError    `json:"error"`
}

type acpHandle struct {
	name           string
	logger         *slog.Logger
	proc           *stdioProc
	emit           func(NormalizedEvent)
	reqSeq         atomic.Int64
	toolSeq        atomic.Int64
	steerAckWindow time.Duration

	mu                sync.Mutex
	stopped           bool
	interrupted       bool
	turnCompleted     bool
	sawResult         bool
	suppressUpdates   bool
	sessionID         string
	finalText         string
	lastErr           string
	unfinishedPrompts int

	thoughtMsgID string
	textMsgID    string
	thoughtBuf   strings.Builder
	textBuf      strings.Builder

	pending       map[int64]chan acpRPCResponse
	activePrompts map[int64]chan acpRPCResponse
	steerWaiters  map[int64]chan struct{}
	startedTools  map[string]string
	finishedTools map[string]bool
	toolParams    map[string]string
}

func (h *acpHandle) closePending() {
	h.mu.Lock()
	for id, ch := range h.pending {
		close(ch)
		delete(h.pending, id)
	}
	h.unfinishedPrompts = len(h.activePrompts)
	for id, ch := range h.activePrompts {
		if ch != nil {
			close(ch)
		}
		delete(h.activePrompts, id)
	}
	h.mu.Unlock()
}

func (h *acpHandle) handshakeAndStart(ctx context.Context, req RunRequest) error {
	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	rawInit, err := h.call(initCtx, "initialize", map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": map[string]any{},
		"clientInfo": map[string]any{
			"name":    "foregent",
			"version": "0.1.0",
		},
	})
	if err != nil {
		return fmt.Errorf("%s initialize: %w", h.name, err)
	}

	supportsResume, supportsLoad := parseACPCapabilities(rawInit)

	sid, err := h.setupSession(initCtx, req, supportsResume, supportsLoad)
	if err != nil {
		return err
	}
	h.mu.Lock()
	h.sessionID = sid
	h.mu.Unlock()

	if req.Model != "" {
		if _, err := h.call(initCtx, "session/set_model", map[string]any{
			"sessionId": sid,
			"modelId":   req.Model,
		}); err != nil {
			return fmt.Errorf("%s session/set_model: %w", h.name, err)
		}
	}

	if err := initCtx.Err(); err != nil {
		return err
	}

	id := h.reqSeq.Add(1)
	h.mu.Lock()
	h.activePrompts[id] = nil
	h.mu.Unlock()

	if err := h.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": sid,
			"prompt": []map[string]any{
				{"type": "text", "text": req.Prompt},
			},
		},
	}); err != nil {
		h.mu.Lock()
		delete(h.activePrompts, id)
		h.mu.Unlock()
		return fmt.Errorf("%s send initial session/prompt: %w", h.name, err)
	}
	return nil
}

func parseACPCapabilities(raw json.RawMessage) (supportsResume, supportsLoad bool) {
	var res struct {
		AgentCapabilities struct {
			LoadSession         bool `json:"loadSession"`
			SessionCapabilities struct {
				Resume json.RawMessage `json:"resume"`
			} `json:"sessionCapabilities"`
		} `json:"agentCapabilities"`
	}
	_ = json.Unmarshal(raw, &res)
	supportsLoad = res.AgentCapabilities.LoadSession
	supportsResume = rawJSONSummary(res.AgentCapabilities.SessionCapabilities.Resume) != ""
	return supportsResume, supportsLoad
}

func (h *acpHandle) setupSession(ctx context.Context, req RunRequest, supportsResume, supportsLoad bool) (string, error) {
	if req.ResumeSessionID == "" {
		raw, err := h.call(ctx, "session/new", map[string]any{
			"cwd":        req.WorkDir,
			"mcpServers": []any{},
		})
		if err != nil {
			return "", fmt.Errorf("%s session/new: %w", h.name, err)
		}
		var res struct {
			SessionID string `json:"sessionId"`
		}
		_ = json.Unmarshal(raw, &res)
		if res.SessionID == "" {
			return "", fmt.Errorf("%s session/new returned empty sessionId", h.name)
		}
		return res.SessionID, nil
	}

	method := "session/resume"
	if !supportsResume && supportsLoad {
		method = "session/load"
		h.mu.Lock()
		h.suppressUpdates = true
		h.mu.Unlock()
		defer func() {
			h.mu.Lock()
			h.suppressUpdates = false
			h.mu.Unlock()
		}()
	}

	raw, err := h.call(ctx, method, map[string]any{
		"sessionId":  req.ResumeSessionID,
		"cwd":        req.WorkDir,
		"mcpServers": []any{},
	})
	if err != nil {
		return "", fmt.Errorf("%s %s: %w", h.name, method, err)
	}
	var res struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(raw, &res)
	if res.SessionID != "" {
		return res.SessionID, nil
	}
	return req.ResumeSessionID, nil
}

func (h *acpHandle) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := h.reqSeq.Add(1)
	respCh := make(chan acpRPCResponse, 1)

	h.mu.Lock()
	h.pending[id] = respCh
	h.mu.Unlock()

	if err := h.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}); err != nil {
		h.mu.Lock()
		delete(h.pending, id)
		h.mu.Unlock()
		return nil, err
	}

	// Rely on closePending() closing respCh on process exit instead of selecting on
	// proc.done, so a buffered response is never lost to a race with exit.
	select {
	case resp, ok := <-respCh:
		if !ok {
			return nil, fmt.Errorf("%s closed before %s response", h.name, method)
		}
		if resp.Err != "" {
			return nil, errors.New(resp.Err)
		}
		return resp.Result, nil
	case <-ctx.Done():
		h.mu.Lock()
		delete(h.pending, id)
		h.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (h *acpHandle) notify(method string, params any) error {
	return h.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
}

func (h *acpHandle) sendJSON(v any) error {
	line, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return h.proc.sendLine(append(line, '\n'))
}

func (h *acpHandle) Steer(ctx context.Context, message string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	id := h.reqSeq.Add(1)
	ackCh := make(chan acpRPCResponse, 1)
	earlierDone := make(chan struct{})

	h.mu.Lock()
	if h.stopped || h.turnCompleted || h.sessionID == "" {
		h.mu.Unlock()
		return errSteerClosed
	}
	sid := h.sessionID
	h.activePrompts[id] = ackCh
	h.steerWaiters[id] = earlierDone
	ackWindow := h.steerAckWindow
	h.mu.Unlock()

	defer func() {
		h.mu.Lock()
		delete(h.steerWaiters, id)
		h.mu.Unlock()
	}()

	if err := h.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": sid,
			"prompt": []map[string]any{
				{"type": "text", "text": message},
			},
		},
	}); err != nil {
		h.mu.Lock()
		delete(h.activePrompts, id)
		delete(h.steerWaiters, id)
		h.mu.Unlock()
		return err
	}

	timer := time.NewTimer(ackWindow)
	defer timer.Stop()

	select {
	case resp, ok := <-ackCh:
		if !ok {
			return fmt.Errorf("%s closed before steer prompt response", h.name)
		}
		if resp.Err != "" {
			return errors.New(resp.Err)
		}
		return nil
	case <-ctx.Done():
		// The prompt was already written; cancellation/timeout leaves delivery unconfirmed.
		return ctx.Err()
	case <-earlierDone:
	case <-timer.C:
	}

	h.mu.Lock()
	delete(h.steerWaiters, id)
	h.mu.Unlock()

	select {
	case resp, ok := <-ackCh:
		if !ok {
			return fmt.Errorf("%s closed before steer prompt response", h.name)
		}
		if resp.Err != "" {
			return errors.New(resp.Err)
		}
	default:
	}
	return nil
}

func (h *acpHandle) Stop(_ context.Context) error {
	h.mu.Lock()
	h.stopped = true
	h.interrupted = true
	sid := h.sessionID
	h.mu.Unlock()

	if sid != "" {
		if err := h.notify("session/cancel", map[string]any{
			"sessionId": sid,
		}); err == nil {
			timer := time.NewTimer(150 * time.Millisecond)
			select {
			case <-h.proc.done:
				timer.Stop()
				return nil
			case <-timer.C:
			}
		} else {
			h.logger.Debug("harness graceful stop RPC failed; falling back to signal", "err", err)
		}
	}

	h.proc.stop()
	return nil
}

func (h *acpHandle) Wait() (RunResult, error) {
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
	if (errors.Is(cmdErr, exec.ErrWaitDelay) || h.proc.wasGraceKilled()) && h.sawResult && h.lastErr == "" && h.unfinishedPrompts == 0 {
		cmdErr = nil
	}
	if cmdErr != nil {
		if h.lastErr != "" {
			return res, fmt.Errorf("%s (%w)", h.lastErr, cmdErr)
		}
		if stderr := h.proc.stderrSummary(); stderr != "" {
			return res, fmt.Errorf("%s exited: %w: %s", h.name, cmdErr, Truncate(stderr, 400))
		}
		return res, fmt.Errorf("%s exited: %w", h.name, cmdErr)
	}
	if h.lastErr != "" {
		return res, errors.New(h.lastErr)
	}
	if h.unfinishedPrompts > 0 {
		return res, fmt.Errorf("%s exited with %d unfinished prompt(s)", h.name, h.unfinishedPrompts)
	}
	if !h.sawResult {
		return res, fmt.Errorf("%s exited without emitting a prompt result", h.name)
	}
	return res, nil
}

func (h *acpHandle) handleLine(line []byte) {
	var msg acpWireMessage
	if err := json.Unmarshal(line, &msg); err != nil {
		h.logger.Debug("ignoring non-JSON harness stdout line", "line_len", len(line), "err", err)
		return
	}

	hasID := len(msg.ID) > 0 && strings.TrimSpace(string(msg.ID)) != "null"

	if hasID && msg.Method == "" {
		var id int64
		if err := json.Unmarshal(msg.ID, &id); err != nil {
			return
		}
		h.mu.Lock()
		ch, isPending := h.pending[id]
		if isPending {
			delete(h.pending, id)
		}
		h.mu.Unlock()
		if isPending {
			if ch != nil {
				ch <- acpRPCResponse{
					Result: msg.Result,
					Err:    acpErrorString(msg.Error),
				}
			}
			return
		}
		h.handlePromptResponse(id, msg)
		return
	}

	if hasID && msg.Method != "" {
		h.replyServerRequest(msg.ID, msg.Method, msg.Params)
		return
	}

	if !hasID && msg.Method == "session/update" {
		h.handleSessionUpdate(msg.Params)
	}
}

func acpErrorString(rpcErr *acpRPCError) string {
	if rpcErr == nil {
		return ""
	}
	if rpcErr.Message != "" {
		if rpcErr.Code != 0 {
			return fmt.Sprintf("acp error %d: %s", rpcErr.Code, rpcErr.Message)
		}
		return rpcErr.Message
	}
	return fmt.Sprintf("acp error %d", rpcErr.Code)
}

func (h *acpHandle) handlePromptResponse(id int64, msg acpWireMessage) {
	resp := acpRPCResponse{
		Result: msg.Result,
		Err:    acpErrorString(msg.Error),
	}

	h.mu.Lock()
	ackCh, ok := h.activePrompts[id]
	if !ok {
		h.mu.Unlock()
		return
	}
	delete(h.activePrompts, id)
	_, steerStillWaiting := h.steerWaiters[id]
	if ackCh != nil && steerStillWaiting {
		// Buffered size 1 with a single sender; closePending runs strictly after stdout exits.
		ackCh <- resp
	}
	remaining := len(h.activePrompts)
	if remaining == 0 {
		h.turnCompleted = true
	}
	h.mu.Unlock()

	if remaining > 0 {
		h.flushBuffers(true, true)
		h.mu.Lock()
		for waitID, waiter := range h.steerWaiters {
			if id < waitID {
				close(waiter)
				delete(h.steerWaiters, waitID)
			}
		}
		h.mu.Unlock()
		if msg.Error != nil && !steerStillWaiting && h.emit != nil {
			h.emit(NormalizedEvent{Kind: EventError, Body: resp.Err})
		}
		return
	}

	h.flushBuffers(true, true)

	h.mu.Lock()
	h.sawResult = true
	if msg.Error != nil {
		h.lastErr = resp.Err
	} else {
		h.lastErr, h.interrupted = parseACPPromptResult(msg.Result, h.interrupted)
	}
	h.mu.Unlock()

	h.proc.scheduleExitGrace()
}

func parseACPPromptResult(raw json.RawMessage, wasInterrupted bool) (lastErr string, interrupted bool) {
	interrupted = wasInterrupted
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return "acp emitted empty prompt result payload", interrupted
	}
	var res struct {
		StopReason string `json:"stopReason"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return fmt.Sprintf("invalid acp prompt result: %v", err), interrupted
	}
	switch res.StopReason {
	case "end_turn", "max_tokens", "max_turn_requests":
		return "", interrupted
	case "cancelled":
		return "", true
	case "refusal":
		return "acp prompt refused", interrupted
	case "":
		return "acp prompt result missing stopReason", interrupted
	default:
		return fmt.Sprintf("acp prompt finished with unknown stopReason %q", res.StopReason), interrupted
	}
}

func (h *acpHandle) replyServerRequest(rawID json.RawMessage, method string, params json.RawMessage) {
	if method == "session/request_permission" {
		var p struct {
			Options []struct {
				OptionID string `json:"optionId"`
				Kind     string `json:"kind"`
			} `json:"options"`
		}
		_ = json.Unmarshal(params, &p)

		optID := selectACPPermissionOption(p.Options)
		var outcome map[string]any
		if optID != "" {
			outcome = map[string]any{
				"outcome":  "selected",
				"optionId": optID,
			}
		} else {
			outcome = map[string]any{
				"outcome": "cancelled",
			}
		}
		if err := h.sendJSON(map[string]any{
			"jsonrpc": "2.0",
			"id":      rawID,
			"result": map[string]any{
				"outcome": outcome,
			},
		}); err != nil {
			h.logger.Warn("failed to reply to harness server request", "method", method, "err", err)
		}
		return
	}

	h.logger.Warn("unsupported harness server request", "method", method)
	if err := h.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      rawID,
		"error": map[string]any{
			"code":    -32601,
			"message": "unsupported server request: " + method,
		},
	}); err != nil {
		h.logger.Warn("failed to reply to harness server request", "method", method, "err", err)
	}
}

func selectACPPermissionOption(options []struct {
	OptionID string `json:"optionId"`
	Kind     string `json:"kind"`
}) string {
	var allowOnce string
	for _, opt := range options {
		if opt.OptionID == "" {
			continue
		}
		switch opt.Kind {
		case "allow_always":
			return opt.OptionID
		case "allow_once":
			if allowOnce == "" {
				allowOnce = opt.OptionID
			}
		}
	}
	return allowOnce
}

type acpTextContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type acpToolContent struct {
	Type    string          `json:"type"`
	Text    string          `json:"text"`
	Content *acpTextContent `json:"content"`
}

type acpSessionUpdate struct {
	SessionUpdate string          `json:"sessionUpdate"`
	MessageID     string          `json:"messageId"`
	Content       json.RawMessage `json:"content"`

	ToolCallID string          `json:"toolCallId"`
	Name       string          `json:"name"`
	Title      string          `json:"title"`
	Kind       string          `json:"kind"`
	Status     string          `json:"status"`
	RawInput   json.RawMessage `json:"rawInput"`
	Args       json.RawMessage `json:"args"`
	RawOutput  json.RawMessage `json:"rawOutput"`
}

func (h *acpHandle) handleSessionUpdate(params json.RawMessage) {
	var p struct {
		SessionID string           `json:"sessionId"`
		Update    acpSessionUpdate `json:"update"`
	}
	if err := json.Unmarshal(params, &p); err != nil {
		return
	}

	h.mu.Lock()
	if h.suppressUpdates || (p.SessionID != "" && h.sessionID != "" && p.SessionID != h.sessionID) {
		h.mu.Unlock()
		return
	}
	h.mu.Unlock()

	u := p.Update
	switch u.SessionUpdate {
	case "agent_thought_chunk":
		h.handleTextChunk(u, true)
	case "agent_message_chunk":
		h.handleTextChunk(u, false)
	case "tool_call", "tool_call_update":
		h.handleToolUpdate(u)
	}
}

func (h *acpHandle) handleTextChunk(u acpSessionUpdate, isThought bool) {
	var c acpTextContent
	if err := json.Unmarshal(u.Content, &c); err != nil {
		return
	}

	h.mu.Lock()
	var events []NormalizedEvent
	if isThought {
		events = append(events, h.popBufferedLocked(false, true)...)
		if u.MessageID != "" {
			if u.MessageID != h.thoughtMsgID {
				events = append(events, h.popBufferedLocked(true, false)...)
			}
			h.thoughtMsgID = u.MessageID
		}
		if (c.Type == "" || c.Type == "text") && c.Text != "" {
			h.thoughtBuf.WriteString(c.Text)
		}
	} else {
		events = append(events, h.popBufferedLocked(true, false)...)
		if u.MessageID != "" {
			if u.MessageID != h.textMsgID {
				events = append(events, h.popBufferedLocked(false, true)...)
			}
			h.textMsgID = u.MessageID
		}
		if (c.Type == "" || c.Type == "text") && c.Text != "" {
			h.textBuf.WriteString(c.Text)
		}
	}
	h.mu.Unlock()

	h.emitEvents(events)
}

func (h *acpHandle) handleToolUpdate(u acpSessionUpdate) {
	h.flushBuffers(true, true)

	callID := u.ToolCallID
	if callID == "" {
		callID = fmt.Sprintf("call-%d", h.toolSeq.Add(1))
	}

	var toolContent []acpToolContent
	if len(u.Content) > 0 {
		_ = json.Unmarshal(u.Content, &toolContent)
	}
	status := strings.ToLower(strings.TrimSpace(u.Status))
	isDone := status == "completed" || status == "failed" || status == "error"

	h.mu.Lock()
	prevName, alreadyStarted := h.startedTools[callID]
	alreadyFinished := h.finishedTools[callID]

	toolName := u.Name
	if toolName == "" {
		toolName = prevName
	}
	if toolName == "" {
		toolName = u.Title
	}
	if toolName == "" {
		toolName = u.Kind
	}
	if toolName == "" {
		toolName = "tool"
	}
	h.startedTools[callID] = toolName

	param := rawJSONSummary(u.RawInput)
	if param == "" {
		param = rawJSONSummary(u.Args)
	}
	if param == "" {
		param = h.toolParams[callID]
	}
	if param == "" && u.Title != "" && u.Title != toolName {
		param = u.Title
	}
	if param != "" {
		h.toolParams[callID] = param
	}

	if isDone {
		h.finishedTools[callID] = true
	}
	h.mu.Unlock()

	if h.emit == nil {
		return
	}

	truncParam := Truncate(param, DefaultOutputLimit)
	if !alreadyStarted {
		h.emit(NormalizedEvent{
			Kind:       EventActionStart,
			ToolName:   toolName,
			ToolCallID: callID,
			Parameter:  truncParam,
		})
	}
	if isDone && !alreadyFinished {
		output := extractACPToolOutput(toolContent, u.RawOutput, status)
		h.emit(NormalizedEvent{
			Kind:       EventActionEnd,
			ToolName:   toolName,
			ToolCallID: callID,
			Parameter:  truncParam,
			Body:       Truncate(output, DefaultOutputLimit),
		})
	}
}

func extractACPToolOutput(content []acpToolContent, rawOutput json.RawMessage, status string) string {
	var parts []string
	for _, item := range content {
		if item.Type == "content" && item.Content != nil {
			if (item.Content.Type == "" || item.Content.Type == "text") && item.Content.Text != "" {
				parts = append(parts, item.Content.Text)
			}
		} else if (item.Type == "" || item.Type == "text") && item.Text != "" {
			parts = append(parts, item.Text)
		}
	}
	if len(parts) > 0 {
		return strings.Join(parts, "\n")
	}

	trimmed := strings.TrimSpace(string(rawOutput))
	if trimmed != "" && trimmed != "null" {
		var s string
		if err := json.Unmarshal(rawOutput, &s); err == nil {
			if s != "" {
				return s
			}
		} else {
			var obj struct {
				Output  json.RawMessage `json:"output"`
				Error   json.RawMessage `json:"error"`
				Message json.RawMessage `json:"message"`
			}
			if err := json.Unmarshal(rawOutput, &obj); err == nil {
				if out := rawJSONSummary(obj.Output); out != "" {
					return out
				}
				if out := rawJSONSummary(obj.Error); out != "" {
					return out
				}
				if out := rawJSONSummary(obj.Message); out != "" {
					return out
				}
			}
			return rawJSONSummary(rawOutput)
		}
	}

	if status == "failed" || status == "error" {
		return status
	}
	return ""
}

func (h *acpHandle) flushBuffers(flushThought, flushText bool) {
	h.mu.Lock()
	events := h.popBufferedLocked(flushThought, flushText)
	h.mu.Unlock()
	h.emitEvents(events)
}

func (h *acpHandle) popBufferedLocked(flushThought, flushText bool) []NormalizedEvent {
	var events []NormalizedEvent
	if flushThought {
		if h.thoughtBuf.Len() > 0 {
			if thought := strings.TrimSpace(h.thoughtBuf.String()); thought != "" {
				events = append(events, NormalizedEvent{Kind: EventThought, Body: thought})
			}
			h.thoughtBuf.Reset()
		}
		h.thoughtMsgID = ""
	}
	if flushText {
		if h.textBuf.Len() > 0 {
			if text := strings.TrimSpace(h.textBuf.String()); text != "" {
				h.finalText = text
				events = append(events, NormalizedEvent{Kind: EventText, Body: text})
			}
			h.textBuf.Reset()
		}
		h.textMsgID = ""
	}
	return events
}

func (h *acpHandle) emitEvents(events []NormalizedEvent) {
	if h.emit == nil || len(events) == 0 {
		return
	}
	for _, ev := range events {
		h.emit(ev)
	}
}
