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

	cmd := exec.Command(c.Binary, "app-server")
	cmd.Dir = req.WorkDir
	cmd.Env = MergeEnv(req.Env)
	ConfigureProcessGroup(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("codex stdin pipe: %w", err)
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
		return nil, fmt.Errorf("start codex app-server: %w", err)
	}

	var logFile *os.File
	if req.RawLogPath != "" {
		logFile, _ = os.OpenFile(req.RawLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	}

	h := &codexHandle{
		cmd:      cmd,
		stdin:    stdin,
		stdinCh:  make(chan []byte, 64),
		emit:     emit,
		logFile:  logFile,
		pending:  make(map[int64]chan codexRPCResponse),
		done:     make(chan struct{}),
		turnDone: make(chan struct{}),
	}

	go h.stdinLoop()
	go h.run(stdoutR, stdoutW, stderrR, stderrW)

	// Perform initialize -> initialized -> thread/start (or thread/resume) -> turn/start.
	if err := h.handshakeAndStart(ctx, req); err != nil {
		_ = h.Stop(context.Background())
		<-h.done
		return nil, err
	}
	return h, nil
}

type codexRPCResponse struct {
	Result json.RawMessage
	Err    string
}

type codexHandle struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	stdinCh chan []byte
	emit    func(NormalizedEvent)
	logFile *os.File

	reqSeq atomic.Int64

	mu           sync.Mutex
	stdinClosed  bool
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
	done         chan struct{}
	waitErr      error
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
	if h.stdinClosed {
		h.mu.Unlock()
		return nil, errSteerClosed
	}
	h.pending[id] = respCh
	h.mu.Unlock()

	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	if err := h.sendJSON(payload); err != nil {
		h.mu.Lock()
		delete(h.pending, id)
		h.mu.Unlock()
		return nil, err
	}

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
	case <-h.done:
		return nil, errors.New("codex app-server exited")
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

func (h *codexHandle) stdinLoop() {
	defer h.stdin.Close()
	for line := range h.stdinCh {
		if _, err := h.stdin.Write(line); err != nil {
			return
		}
	}
}

func (h *codexHandle) closeStdinLocked() {
	if h.stdinClosed {
		return
	}
	h.stdinClosed = true
	close(h.stdinCh)
}

func (h *codexHandle) Steer(ctx context.Context, message string) error {
	h.mu.Lock()
	threadID := h.threadID
	turnID := h.activeTurnID
	steerable := h.steerable && !h.stopped && !h.stdinClosed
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
		_, _ = h.call(intCtx, "turn/interrupt", map[string]any{
			"threadId": threadID,
			"turnId":   turnID,
		})
		cancel()
	}

	h.mu.Lock()
	h.closeStdinLocked()
	h.mu.Unlock()

	StopProcessGroup(h.cmd, h.done, 5*time.Second)
	return nil
}

func (h *codexHandle) Wait() (RunResult, error) {
	<-h.done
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
	if h.waitErr != nil {
		return res, h.waitErr
	}
	if h.lastErr != "" {
		return res, errors.New(h.lastErr)
	}
	return res, nil
}

func (h *codexHandle) run(stdoutR *io.PipeReader, stdoutW *io.PipeWriter, stderrR *io.PipeReader, stderrW *io.PipeWriter) {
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
	// Closing stdin after turn/completed causes app-server to exit cleanly.
	select {
	case <-h.turnDone:
		if errors.Is(cmdErr, exec.ErrWaitDelay) && h.lastErr == "" {
			return
		}
		if cmdErr != nil && h.lastErr == "" {
			// Clean EOF shutdown on app-server after turn/completed.
			return
		}
		return
	default:
	}
	if cmdErr != nil {
		if msg := strings.TrimSpace(stderrBuf.String()); msg != "" {
			h.waitErr = fmt.Errorf("codex app-server exited: %w: %s", cmdErr, Truncate(msg, 400))
		} else {
			h.waitErr = fmt.Errorf("codex app-server exited: %w", cmdErr)
		}
		return
	}
	if h.lastErr == "" {
		h.waitErr = errors.New("codex app-server exited before turn/completed")
	}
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
		return
	}

	hasID := len(msg.ID) > 0 && string(msg.ID) != "null"

	// 1. Response to one of our requests (has id, no method).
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

	// 2. Server-initiated request (has BOTH id and method) — MUST answer every
	// server request so the app-server Turn never hangs.
	if hasID && msg.Method != "" {
		h.replyServerRequest(msg.ID, msg.Method)
		return
	}

	// 3. Server notification (method only).
	h.handleNotification(msg.Method, msg.Params)
}

func (h *codexHandle) replyServerRequest(rawID json.RawMessage, method string) {
	lower := strings.ToLower(method)
	var result any
	switch {
	case strings.Contains(lower, "auth"):
		result = map[string]any{"chatgptAuthToken": nil}
	case method == "item/permissions/requestApproval":
		result = map[string]any{"permissions": map[string]any{}, "scope": "turn"}
	case method == "mcpServer/elicitation/request":
		result = map[string]any{"action": "decline"}
	case method == "item/tool/requestUserInput":
		result = map[string]any{"answers": map[string]any{}}
	case strings.Contains(lower, "approval"):
		result = map[string]any{"decision": "accept"}
	default:
		result = map[string]any{}
	}
	var id any
	_ = json.Unmarshal(rawID, &id)
	_ = h.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"result":  result,
	})
}

func (h *codexHandle) handleNotification(method string, params json.RawMessage) {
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
		h.closeStdinLocked()
		h.mu.Unlock()
		h.turnDoneOnce.Do(func() { close(h.turnDone) })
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
			Command          string          `json:"command"`
			AggregatedOutput string          `json:"aggregatedOutput"`
			Status           string          `json:"status"`
			Server           string          `json:"server"`
			Tool             string          `json:"tool"`
			Arguments        json.RawMessage `json:"arguments"`
			Query            string          `json:"query"`
			Changes          []struct {
				Path string `json:"path"`
				Kind string `json:"kind"`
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
			paths = append(paths, ch.Kind+" "+ch.Path)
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
