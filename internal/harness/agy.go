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

var errSteerClosed = errors.New("harness stdin already closed")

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
	// Attach empty prompt to -p= so -p does not consume a subsequent flag while
	// enabling print/stream-json stdin mode.
	args = append(args, "-p=")

	cmd := exec.Command(a.Binary, args...)
	cmd.Dir = req.WorkDir
	cmd.Env = MergeEnv(req.Env)
	ConfigureProcessGroup(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("agy stdin pipe: %w", err)
	}
	// Use io.Pipe for stdout/stderr instead of StdoutPipe/StderrPipe so cmd.Wait()
	// can run first and enforce WaitDelay + process-group SIGKILL if an orphaned
	// child holds stdout/stderr open after the leader exits.
	stdoutR, stdoutW := io.Pipe()
	stderrR, stderrW := io.Pipe()
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW

	if err := cmd.Start(); err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		_ = stderrR.Close()
		_ = stderrW.Close()
		return nil, fmt.Errorf("start agy: %w", err)
	}

	var logFile *os.File
	if req.RawLogPath != "" {
		logFile, _ = os.OpenFile(req.RawLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	}

	h := &agyHandle{
		cmd:           cmd,
		stdin:         stdin,
		stdinCh:       make(chan []byte, 32),
		emit:          emit,
		logFile:       logFile,
		pendingTurns:  1,
		done:          make(chan struct{}),
		startedTools:  make(map[string]string),
		finishedTools: make(map[string]bool),
		stepText:      make(map[int]*strings.Builder),
	}

	line, err := encodeAgyUserMessage(req.Prompt)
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
		return nil, fmt.Errorf("encode initial agy prompt: %w", err)
	}
	h.stdinCh <- line

	go h.stdinLoop()
	go h.run(stdoutR, stdoutW, stderrR, stderrW)
	return h, nil
}

type agyHandle struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	stdinCh chan []byte
	emit    func(NormalizedEvent)
	logFile *os.File

	mu            sync.Mutex
	stdinClosed   bool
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

	done    chan struct{}
	waitErr error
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

func (h *agyHandle) stdinLoop() {
	defer h.stdin.Close()
	for line := range h.stdinCh {
		if _, err := h.stdin.Write(line); err != nil {
			return
		}
	}
}

func (h *agyHandle) closeStdinLocked() {
	if h.stdinClosed {
		return
	}
	h.stdinClosed = true
	close(h.stdinCh)
}

func (h *agyHandle) Steer(_ context.Context, message string) error {
	line, err := encodeAgyUserMessage(message)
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

func (h *agyHandle) Stop(_ context.Context) error {
	h.mu.Lock()
	h.stopped = true
	h.interrupted = true
	h.closeStdinLocked()
	h.mu.Unlock()

	StopProcessGroup(h.cmd, h.done, 5*time.Second)
	return nil
}

func (h *agyHandle) Wait() (RunResult, error) {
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

func (h *agyHandle) run(stdoutR *io.PipeReader, stdoutW *io.PipeWriter, stderrR *io.PipeReader, stderrW *io.PipeWriter) {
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

	// Wait for the leader process first; Go enforces cmd.WaitDelay if an orphaned
	// grandchild still holds the pipe open, then we kill the process group and close pipes.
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
	// If WaitDelay fired only because an orphaned background child kept stdout open
	// after agy already emitted a clean SUCCESS result, treat the turn as completed.
	if errors.Is(cmdErr, exec.ErrWaitDelay) && h.sawResult && h.lastErr == "" && h.pendingTurns <= 0 {
		cmdErr = nil
	}
	if cmdErr != nil {
		if h.lastErr != "" {
			h.waitErr = fmt.Errorf("%s (%w)", h.lastErr, cmdErr)
		} else if msg := strings.TrimSpace(stderrBuf.String()); msg != "" {
			h.waitErr = fmt.Errorf("agy exited: %w: %s", cmdErr, Truncate(msg, 400))
		} else {
			h.waitErr = fmt.Errorf("agy exited: %w", cmdErr)
		}
		return
	}
	if !h.sawResult {
		h.waitErr = errors.New("agy exited without emitting a result event")
		return
	}
	if h.pendingTurns > 0 {
		h.waitErr = fmt.Errorf("agy exited with %d unfinished turn(s)", h.pendingTurns)
	}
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
		// ConversationID already captured above.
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
		// Close stdin under the same mutex as Steer when all queued turns finish,
		// then keep reading stdout until EOF.
		if h.pendingTurns <= 0 {
			h.closeStdinLocked()
		}
		h.mu.Unlock()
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
