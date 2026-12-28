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

// Agy adapts the Antigravity CLI (`agy`) via --no-server --input-format stream-json
// --output-format stream-json.
type Agy struct {
	Binary string
}

// NewAgy returns an Agy Harness adapter using binary (default "agy").
func NewAgy(binary string) *Agy {
	if binary == "" {
		binary = "agy"
	}
	return &Agy{Binary: binary}
}

func (a *Agy) Name() string { return "agy" }

func (a *Agy) Start(ctx context.Context, req RunRequest, emit func(NormalizedEvent)) (RunHandle, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	args := []string{
		"--no-server",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--dangerously-skip-permissions",
	}
	if req.Model != "" {
		args = append(args, "--model", req.Model)
	}
	if req.ResumeSessionID != "" {
		args = append(args, "--resume", req.ResumeSessionID)
	}
	args = append(args, "-p=")

	h := &agyHandle{
		emit:          emit,
		pendingTurns:  1,
		startedTools:  make(map[string]string),
		finishedTools: make(map[string]bool),
		stepText:      make(map[int]*strings.Builder),
	}

	proc, err := newStdioProc(a.Binary, args, req)
	if err != nil {
		return nil, err
	}
	h.proc = proc
	proc.start(h.handleLine, nil)

	line, err := encodeAgyUserMessage(req.Prompt)
	if err != nil {
		return nil, proc.abortStartup(fmt.Errorf("encode initial agy prompt: %w", err))
	}
	if err := proc.sendLine(line); err != nil {
		return nil, proc.abortStartup(fmt.Errorf("send initial agy prompt: %w", err))
	}
	return h, nil
}

type agyHandle struct {
	proc *stdioProc
	emit func(NormalizedEvent)

	mu            sync.Mutex
	stopped       bool
	pendingTurns  int
	sawResult     bool
	sessionID     string
	finalText     string
	lastErr       string
	interrupted   bool
	startedTools  map[string]string
	finishedTools map[string]bool
	stepText      map[int]*strings.Builder
}

type agyInputMsg struct {
	Event   string `json:"event"`
	Message struct {
		Content string `json:"content"`
	} `json:"message"`
}

func encodeAgyUserMessage(content string) ([]byte, error) {
	var msg agyInputMsg
	msg.Event = "user"
	msg.Message.Content = content
	line, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	return append(line, '\n'), nil
}

func (h *agyHandle) Steer(_ context.Context, message string) error {
	line, err := encodeAgyUserMessage(message)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopped || h.proc.isStdinClosed() {
		return errSteerClosed
	}
	if err := h.proc.sendLine(line); err != nil {
		return err
	}
	h.pendingTurns++
	return nil
}

func (h *agyHandle) Stop(_ context.Context) error {
	h.mu.Lock()
	h.stopped = true
	h.interrupted = true
	h.mu.Unlock()
	h.proc.stop()
	return nil
}

func (h *agyHandle) Wait() (RunResult, error) {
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
	if (errors.Is(cmdErr, exec.ErrWaitDelay) || h.proc.wasGraceKilled()) && h.sawResult && h.lastErr == "" && h.pendingTurns <= 0 {
		cmdErr = nil
	}
	if cmdErr != nil {
		if h.lastErr != "" {
			return res, fmt.Errorf("%s (%w)", h.lastErr, cmdErr)
		}
		if stderr := h.proc.stderrSummary(); stderr != "" {
			return res, fmt.Errorf("agy exited: %w: %s", cmdErr, Truncate(stderr, 400))
		}
		return res, fmt.Errorf("agy exited: %w", cmdErr)
	}
	if h.lastErr != "" {
		return res, errors.New(h.lastErr)
	}
	if !h.sawResult {
		return res, errors.New("agy exited without emitting a result event")
	}
	if h.pendingTurns > 0 {
		return res, fmt.Errorf("agy exited with %d unfinished turn(s)", h.pendingTurns)
	}
	return res, nil
}

type agyToolInfo struct {
	Name       string          `json:"name"`
	Parameters json.RawMessage `json:"parameters"`
	Output     json.RawMessage `json:"output"`
	Error      json.RawMessage `json:"error"`
}

type agyStepFields struct {
	StepIndex  int          `json:"step_index"`
	StepType   string       `json:"step_type"`
	State      string       `json:"state"`
	TextDelta  string       `json:"text_delta"`
	ToolName   string       `json:"tool_name"`
	ToolCallID string       `json:"tool_call_id"`
	ToolInfo   *agyToolInfo `json:"tool_info"`
	Thinking   string       `json:"thinking"`
}

type agyStreamEvent struct {
	Event          string `json:"event"`
	ConversationID string `json:"conversation_id"`
	agyStepFields
	StepUpdate *agyStepFields `json:"step_update"`
	Result     *struct {
		ConversationID string `json:"conversation_id"`
		Status         string `json:"status"`
		Response       string `json:"response"`
		Error          string `json:"error"`
		FinishedReason string `json:"finished_reason"`
	} `json:"result"`
}

func (h *agyHandle) handleLine(line []byte) {
	var ev agyStreamEvent
	if err := json.Unmarshal(line, &ev); err != nil {
		return
	}

	if ev.ConversationID != "" {
		h.mu.Lock()
		h.sessionID = ev.ConversationID
		h.mu.Unlock()
	}

	switch ev.Event {
	case "init":
	case "step_update":
		su := ev.agyStepFields
		if ev.StepUpdate != nil {
			su = *ev.StepUpdate
		}
		h.handleStepUpdate(su)
	case "result":
		h.mu.Lock()
		h.sawResult = true
		if ev.Result != nil {
			if ev.Result.ConversationID != "" {
				h.sessionID = ev.Result.ConversationID
			}
			if ev.Result.Response != "" {
				h.finalText = ev.Result.Response
			}
			status := strings.ToUpper(strings.TrimSpace(ev.Result.Status))
			switch {
			case status == "INTERRUPTED" || strings.EqualFold(ev.Result.FinishedReason, "interrupted"):
				h.interrupted = true
			case status == "SUCCESS":
				h.lastErr = ""
			default:
				if ev.Result.Error != "" {
					h.lastErr = ev.Result.Error
				} else if ev.Result.FinishedReason != "" {
					h.lastErr = fmt.Sprintf("agy finished with status %q (%s)", status, ev.Result.FinishedReason)
				} else {
					h.lastErr = fmt.Sprintf("agy finished with non-success status %q", status)
				}
			}
		} else {
			h.lastErr = "agy emitted empty result payload"
		}
		h.pendingTurns--
		shouldClose := h.pendingTurns <= 0
		h.mu.Unlock()
		if shouldClose {
			h.proc.scheduleExitGrace()
		}
	}
}

func (h *agyHandle) handleStepUpdate(su agyStepFields) {
	if h.emit == nil {
		return
	}
	state := strings.ToUpper(strings.TrimSpace(su.State))
	stepType := strings.ToLower(strings.TrimSpace(su.StepType))

	if su.Thinking != "" {
		h.emit(NormalizedEvent{Kind: EventThought, Body: su.Thinking})
	}

	toolName := su.ToolName
	if toolName == "" && su.ToolInfo != nil {
		toolName = su.ToolInfo.Name
	}
	if toolName != "" || su.ToolInfo != nil || stepType == "tool" {
		if toolName == "" {
			toolName = "tool"
		}
		callID := su.ToolCallID
		if callID == "" {
			callID = fmt.Sprintf("step-%d-%s", su.StepIndex, toolName)
		}
		var param, output string
		if su.ToolInfo != nil {
			param = rawJSONSummary(su.ToolInfo.Parameters)
			output = rawJSONSummary(su.ToolInfo.Output)
			if output == "" {
				output = extractToolError(su.ToolInfo.Error)
			}
		}
		isDone := state == "DONE" || state == "COMPLETED" || state == "ERROR" || state == "FAILED"

		h.mu.Lock()
		_, alreadyStarted := h.startedTools[callID]
		alreadyFinished := h.finishedTools[callID]
		if !alreadyStarted {
			h.startedTools[callID] = toolName
		}
		if isDone {
			h.finishedTools[callID] = true
		}
		h.mu.Unlock()

		if !alreadyStarted {
			h.emit(NormalizedEvent{
				Kind:       EventActionStart,
				ToolName:   toolName,
				ToolCallID: callID,
				Parameter:  Truncate(param, DefaultOutputLimit),
			})
		}
		if isDone && !alreadyFinished {
			h.emit(NormalizedEvent{
				Kind:       EventActionEnd,
				ToolName:   toolName,
				ToolCallID: callID,
				Parameter:  Truncate(param, DefaultOutputLimit),
				Body:       Truncate(output, DefaultOutputLimit),
			})
		}
		return
	}

	if su.TextDelta != "" || state == "DONE" {
		h.mu.Lock()
		sb, ok := h.stepText[su.StepIndex]
		if !ok && su.TextDelta != "" {
			sb = &strings.Builder{}
			h.stepText[su.StepIndex] = sb
		}
		if sb != nil && su.TextDelta != "" {
			sb.WriteString(su.TextDelta)
		}
		var completed string
		if state == "DONE" && sb != nil {
			completed = strings.TrimSpace(sb.String())
			delete(h.stepText, su.StepIndex)
		}
		h.mu.Unlock()

		if completed != "" {
			if strings.Contains(stepType, "think") {
				h.emit(NormalizedEvent{Kind: EventThought, Body: completed})
			} else {
				h.emit(NormalizedEvent{Kind: EventText, Body: completed})
			}
		}
	}
}

func rawJSONSummary(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	return trimmed
}

func extractToolError(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	var obj struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(raw, &obj); err == nil && (obj.Message != "" || obj.Type != "") {
		if obj.Type != "" && obj.Message != "" {
			return obj.Type + ": " + obj.Message
		}
		if obj.Message != "" {
			return obj.Message
		}
		return obj.Type
	}
	return trimmed
}
