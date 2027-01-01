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

// Codex adapts the OpenAI Codex CLI via `codex app-server` JSON-RPC 2.0 over stdio.
type Codex struct {
	Binary string
}

// NewCodex returns a Codex Harness adapter using binary (default "codex").
func NewCodex(binary string) *Codex {
	if binary == "" {
		binary = "codex"
	}
	return &Codex{Binary: binary}
}

func (c *Codex) Name() string { return "codex" }

func (c *Codex) Start(ctx context.Context, req RunRequest, emit func(NormalizedEvent)) (RunHandle, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	h := &codexHandle{
		logger:   reqLogger(req.Logger),
		emit:     emit,
		pending:  make(map[int64]chan codexRPCResponse),
		turnDone: make(chan struct{}),
	}

	proc, err := newStdioProc(c.Binary, []string{"app-server"}, req)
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

type codexRPCResponse struct {
	Result json.RawMessage
	Err    string
}

type codexHandle struct {
	logger *slog.Logger
	proc   *stdioProc
	emit   func(NormalizedEvent)
	reqSeq atomic.Int64

	mu           sync.Mutex
	stopped      bool
	interrupted  bool
	threadID     string
	activeTurnID string
	steerable    bool
	finalText    string
	lastErr      string
	pending      map[int64]chan codexRPCResponse

	turnDoneOnce sync.Once
	turnDone     chan struct{}
}

func (h *codexHandle) closePending() {
	h.mu.Lock()
	for id, ch := range h.pending {
		close(ch)
		delete(h.pending, id)
	}
	h.mu.Unlock()
}

func (h *codexHandle) handshakeAndStart(ctx context.Context, req RunRequest) error {
	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	if _, err := h.call(initCtx, "initialize", map[string]any{
		"clientInfo": map[string]any{
			"name":    "foregent",
			"version": "0.1.0",
		},
	}); err != nil {
		return fmt.Errorf("codex initialize: %w", err)
	}
	if err := h.notify("initialized", map[string]any{}); err != nil {
		return fmt.Errorf("codex initialized notification: %w", err)
	}

	threadParams := map[string]any{
		"cwd":            req.WorkDir,
		"approvalPolicy": "never",
		"sandbox":        "danger-full-access",
	}
	if req.Model != "" {
		threadParams["model"] = req.Model
	}

	method := "thread/start"
	if req.ResumeSessionID != "" {
		method = "thread/resume"
		threadParams["threadId"] = req.ResumeSessionID
	}

	rawThread, err := h.call(initCtx, method, threadParams)
	if err != nil {
		return fmt.Errorf("codex %s: %w", method, err)
	}
	var threadRes struct {
		Thread *struct {
			ID string `json:"id"`
		} `json:"thread"`
	}
	_ = json.Unmarshal(rawThread, &threadRes)
	threadID := req.ResumeSessionID
	if threadRes.Thread != nil && threadRes.Thread.ID != "" {
		threadID = threadRes.Thread.ID
	}
	if threadID == "" {
		return fmt.Errorf("codex %s returned empty thread id", method)
	}
	h.mu.Lock()
	h.threadID = threadID
	h.mu.Unlock()

	rawTurn, err := h.call(initCtx, "turn/start", map[string]any{
		"threadId": threadID,
		"input": []map[string]any{
			{"type": "text", "text": req.Prompt},
		},
	})
	if err != nil {
		return fmt.Errorf("codex turn/start: %w", err)
	}
	var turnRes struct {
		Turn *struct {
			ID string `json:"id"`
		} `json:"turn"`
	}
	_ = json.Unmarshal(rawTurn, &turnRes)
	h.mu.Lock()
	if turnRes.Turn != nil && turnRes.Turn.ID != "" {
		h.activeTurnID = turnRes.Turn.ID
	}
	h.mu.Unlock()
	return nil
}

func (h *codexHandle) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := h.reqSeq.Add(1)
	respCh := make(chan codexRPCResponse, 1)

	h.mu.Lock()
	if h.proc.isStdinClosed() {
		h.mu.Unlock()
		return nil, errSteerClosed
	}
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
			return nil, errors.New("codex app-server closed before response")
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

func (h *codexHandle) notify(method string, params any) error {
	return h.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
}

func (h *codexHandle) sendJSON(v any) error {
	line, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return h.proc.sendLine(append(line, '\n'))
}

func (h *codexHandle) Steer(ctx context.Context, message string) error {
	h.mu.Lock()
	threadID := h.threadID
	turnID := h.activeTurnID
	steerable := h.steerable && !h.stopped && !h.proc.isStdinClosed()
	h.mu.Unlock()

	if !steerable || threadID == "" || turnID == "" {
		return errors.New("codex turn not steerable")
	}
	steerCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, err := h.call(steerCtx, "turn/steer", map[string]any{
		"threadId":       threadID,
		"expectedTurnId": turnID,
		"input": []map[string]any{
			{"type": "text", "text": message},
		},
	})
	return err
}

func (h *codexHandle) Stop(ctx context.Context) error {
	h.mu.Lock()
	h.stopped = true
	h.interrupted = true
	threadID := h.threadID
	turnID := h.activeTurnID
	h.mu.Unlock()

	if threadID != "" && turnID != "" {
		intCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		if _, err := h.call(intCtx, "turn/interrupt", map[string]any{
			"threadId": threadID,
			"turnId":   turnID,
		}); err != nil {
			h.logger.Debug("harness graceful stop RPC failed; falling back to signal", "err", err)
		}
		cancel()
	}

	h.proc.stop()
	return nil
}

func (h *codexHandle) Wait() (RunResult, error) {
	<-h.proc.done
	cmdErr, readErr := h.proc.errors()

	h.mu.Lock()
	defer h.mu.Unlock()
	res := RunResult{
		HarnessSessionID: h.threadID,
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
	case <-h.turnDone:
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
			return res, fmt.Errorf("codex app-server exited: %w: %s", cmdErr, Truncate(stderr, 400))
		}
		return res, fmt.Errorf("codex app-server exited: %w", cmdErr)
	}
	return res, errors.New("codex app-server exited before turn/completed")
}

type codexWireMessage struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func (h *codexHandle) handleLine(line []byte) {
	var msg codexWireMessage
	if err := json.Unmarshal(line, &msg); err != nil {
		h.logger.Debug("ignoring non-JSON harness stdout line", "line_len", len(line), "err", err)
		return
	}

	hasID := len(msg.ID) > 0 && string(msg.ID) != "null"

	if hasID && msg.Method == "" {
		var id int64
		if err := json.Unmarshal(msg.ID, &id); err == nil {
			h.mu.Lock()
			ch := h.pending[id]
			delete(h.pending, id)
			h.mu.Unlock()
			if ch != nil {
				resp := codexRPCResponse{Result: msg.Result}
				if msg.Error != nil {
					resp.Err = msg.Error.Message
				}
				ch <- resp
			}
		}
		return
	}

	if hasID && msg.Method != "" {
		h.replyServerRequest(msg.ID, msg.Method)
		return
	}

	h.handleNotification(msg.Method, msg.Params)
}

func (h *codexHandle) replyServerRequest(rawID json.RawMessage, method string) {
	var id any
	_ = json.Unmarshal(rawID, &id)

	var result any
	switch method {
	case "item/commandExecution/requestApproval", "item/fileChange/requestApproval":
		result = map[string]any{"decision": "accept"}
	case "execCommandApproval", "applyPatchApproval":
		result = map[string]any{"decision": "approved"}
	case "item/permissions/requestApproval":
		result = map[string]any{"permissions": map[string]any{}, "scope": "turn"}
	case "mcpServer/elicitation/request":
		result = map[string]any{"action": "decline"}
	case "item/tool/requestUserInput":
		result = map[string]any{"answers": map[string]any{}}
	default:
		// Reply with JSON-RPC Method Not Found so unsupported server requests never hang
		// or receive schema-invalid empty objects.
		h.logger.Warn("unsupported harness server request", "method", method)
		if err := h.sendJSON(map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"error": map[string]any{
				"code":    -32601,
				"message": "unsupported server request: " + method,
			},
		}); err != nil {
			h.logger.Warn("failed to reply to harness server request", "method", method, "err", err)
		}
		return
	}

	if err := h.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"result":  result,
	}); err != nil {
		h.logger.Warn("failed to reply to harness server request", "method", method, "err", err)
	}
}

func (h *codexHandle) handleNotification(method string, params json.RawMessage) {
	// Filter notifications by threadId so subagent threads sharing the app-server
	// connection never overwrite activeTurnID, finalText, or terminate the parent Turn.
	var meta struct {
		ThreadID string `json:"threadId"`
	}
	_ = json.Unmarshal(params, &meta)
	h.mu.Lock()
	myThread := h.threadID
	h.mu.Unlock()
	if meta.ThreadID != "" && myThread != "" && meta.ThreadID != myThread {
		return
	}

	switch method {
	case "turn/started":
		var p struct {
			Turn *struct {
				ID string `json:"id"`
			} `json:"turn"`
		}
		_ = json.Unmarshal(params, &p)
		h.mu.Lock()
		if p.Turn != nil && p.Turn.ID != "" {
			h.activeTurnID = p.Turn.ID
		}
		h.steerable = true
		h.mu.Unlock()

	case "item/started":
		h.handleItem(params, false)

	case "item/completed":
		h.handleItem(params, true)

	case "turn/completed":
		var p struct {
			Turn *struct {
				Status string `json:"status"`
				Error  *struct {
					Message string `json:"message"`
				} `json:"error"`
			} `json:"turn"`
		}
		_ = json.Unmarshal(params, &p)
		h.mu.Lock()
		h.steerable = false
		if p.Turn != nil {
			switch strings.ToLower(p.Turn.Status) {
			case "interrupted":
				h.interrupted = true
			case "failed":
				if p.Turn.Error != nil && p.Turn.Error.Message != "" {
					h.lastErr = p.Turn.Error.Message
				} else {
					h.lastErr = "codex turn failed"
				}
			}
		}
		h.mu.Unlock()
		h.turnDoneOnce.Do(func() { close(h.turnDone) })
		h.proc.scheduleExitGrace()
	}
}

func (h *codexHandle) handleItem(params json.RawMessage, completed bool) {
	if h.emit == nil && !completed {
		return
	}
	var p struct {
		Item struct {
			ID               string          `json:"id"`
			Type             string          `json:"type"`
			Text             string          `json:"text"`
			Summary          []string        `json:"summary"`
			Command          string          `json:"command"`
			AggregatedOutput string          `json:"aggregatedOutput"`
			Status           string          `json:"status"`
			Server           string          `json:"server"`
			Tool             string          `json:"tool"`
			Arguments        json.RawMessage `json:"arguments"`
			Query            string          `json:"query"`
			Changes          []struct {
				Path string          `json:"path"`
				Kind json.RawMessage `json:"kind"`
			} `json:"changes"`
			Error *struct {
				Message string `json:"message"`
			} `json:"error"`
		} `json:"item"`
	}
	if err := json.Unmarshal(params, &p); err != nil {
		return
	}
	it := p.Item

	switch it.Type {
	case "agentMessage":
		if completed && strings.TrimSpace(it.Text) != "" {
			h.mu.Lock()
			h.finalText = it.Text
			h.mu.Unlock()
			if h.emit != nil {
				h.emit(NormalizedEvent{Kind: EventText, Body: it.Text})
			}
		}
	case "reasoning":
		if completed && h.emit != nil && len(it.Summary) > 0 {
			joined := strings.TrimSpace(strings.Join(it.Summary, "\n"))
			if joined != "" {
				h.emit(NormalizedEvent{Kind: EventThought, Body: joined})
			}
		}
	case "commandExecution":
		if h.emit == nil {
			return
		}
		if !completed {
			h.emit(NormalizedEvent{Kind: EventActionStart, ToolName: "Bash", ToolCallID: it.ID, Parameter: Truncate(it.Command, DefaultOutputLimit)})
		} else {
			h.emit(NormalizedEvent{Kind: EventActionEnd, ToolName: "Bash", ToolCallID: it.ID, Parameter: Truncate(it.Command, DefaultOutputLimit), Body: Truncate(it.AggregatedOutput, DefaultOutputLimit)})
		}
	case "fileChange":
		if h.emit == nil {
			return
		}
		var paths []string
		for _, ch := range it.Changes {
			paths = append(paths, extractCodexChangeKind(ch.Kind)+" "+ch.Path)
		}
		summary := strings.Join(paths, ", ")
		if !completed {
			h.emit(NormalizedEvent{Kind: EventActionStart, ToolName: "FileChange", ToolCallID: it.ID, Parameter: Truncate(summary, DefaultOutputLimit)})
		} else {
			h.emit(NormalizedEvent{Kind: EventActionEnd, ToolName: "FileChange", ToolCallID: it.ID, Parameter: Truncate(summary, DefaultOutputLimit), Body: it.Status})
		}
	case "mcpToolCall":
		if h.emit == nil {
			return
		}
		name := it.Tool
		if it.Server != "" {
			name = it.Server + "/" + it.Tool
		}
		param := Truncate(rawJSONSummary(it.Arguments), DefaultOutputLimit)
		if !completed {
			h.emit(NormalizedEvent{Kind: EventActionStart, ToolName: name, ToolCallID: it.ID, Parameter: param})
		} else {
			body := it.Status
			if it.Error != nil && it.Error.Message != "" {
				body = it.Error.Message
			}
			h.emit(NormalizedEvent{Kind: EventActionEnd, ToolName: name, ToolCallID: it.ID, Parameter: param, Body: Truncate(body, DefaultOutputLimit)})
		}
	case "webSearch":
		if h.emit == nil {
			return
		}
		if !completed {
			h.emit(NormalizedEvent{Kind: EventActionStart, ToolName: "WebSearch", ToolCallID: it.ID, Parameter: Truncate(it.Query, DefaultOutputLimit)})
		} else {
			h.emit(NormalizedEvent{Kind: EventActionEnd, ToolName: "WebSearch", ToolCallID: it.ID, Parameter: Truncate(it.Query, DefaultOutputLimit), Body: "done"})
		}
	}
}

func extractCodexChangeKind(raw json.RawMessage) string {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil && s != "" {
		return s
	}
	var obj struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &obj); err == nil && obj.Type != "" {
		return obj.Type
	}
	return "update"
}
