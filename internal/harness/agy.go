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
	"time"
)

var errSteerClosed = errors.New("harness stdin already closed")

// Agy adapts the Antigravity CLI (`agy`) via --input-format stream-json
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
	args := []string{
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
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("agy stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("agy stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start agy: %w", err)
	}

	var logFile *os.File
	if req.RawLogPath != "" {
		logFile, _ = os.OpenFile(req.RawLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	}

	h := &agyHandle{
		cmd:           cmd,
		stdin:         stdin,
		emit:          emit,
		logFile:       logFile,
		pendingTurns:  1,
		done:          make(chan struct{}),
		startedTools:  make(map[string]string),
		finishedTools: make(map[string]bool),
	}

	// Send initial prompt as an NDJSON stream-json user message.
	if err := h.writeUserMessageLocked(req.Prompt); err != nil {
		_ = stdin.Close()
		StopProcessGroup(cmd, h.done, 2*time.Second)
		_ = cmd.Wait()
		if logFile != nil {
			_ = logFile.Close()
		}
		return nil, fmt.Errorf("write initial agy prompt: %w", err)
	}

	go h.run(stdout, stderr)
	return h, nil
}

type agyHandle struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	emit    func(NormalizedEvent)
	logFile *os.File

	mu            sync.Mutex
	stdinClosed   bool
	stopped       bool
	pendingTurns  int
	sessionID     string
	finalText     string
	lastErr       string
	interrupted   bool
	startedTools  map[string]string // step/tool id -> tool name
	finishedTools map[string]bool

	done    chan struct{}
	waitErr error
}

type agyInputMsg struct {
	Event   string `json:"event"`
	Message struct {
		Content string `json:"content"`
	} `json:"message"`
}

func (h *agyHandle) writeUserMessageLocked(content string) error {
	var msg agyInputMsg
	msg.Event = "user"
	msg.Message.Content = content
	line, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	_, err = h.stdin.Write(line)
	return err
}

func (h *agyHandle) Steer(_ context.Context, message string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stdinClosed || h.stopped {
		return errSteerClosed
	}
	if err := h.writeUserMessageLocked(message); err != nil {
		return err
	}
	h.pendingTurns++
	return nil
}

func (h *agyHandle) Stop(_ context.Context) error {
	h.mu.Lock()
	h.stopped = true
	h.interrupted = true
	if !h.stdinClosed {
		h.stdinClosed = true
		_ = h.stdin.Close()
	}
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

func (h *agyHandle) run(stdout, stderr io.Reader) {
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
		_ = ReadLines(stderr, func(line []byte) {
			if stderrBuf.Len() < 4096 {
				stderrBuf.Write(line)
				stderrBuf.WriteByte('\n')
			}
		})
	}()

	readErr := ReadLines(stdout, func(line []byte) {
		if h.logFile != nil {
			_, _ = h.logFile.Write(line)
			_, _ = h.logFile.Write([]byte{'\n'})
		}
		h.handleLine(line)
	})

	h.mu.Lock()
	if !h.stdinClosed {
		h.stdinClosed = true
		_ = h.stdin.Close()
	}
	h.mu.Unlock()

	<-stderrDone
	cmdErr := h.cmd.Wait()

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.interrupted {
		return
	}
	if readErr != nil {
		h.waitErr = readErr
		return
	}
	if cmdErr != nil {
		if h.lastErr != "" {
			h.waitErr = fmt.Errorf("%s (%w)", h.lastErr, cmdErr)
		} else if msg := strings.TrimSpace(stderrBuf.String()); msg != "" {
			h.waitErr = fmt.Errorf("agy exited: %w: %s", cmdErr, Truncate(msg, 400))
		} else {
			h.waitErr = fmt.Errorf("agy exited: %w", cmdErr)
		}
	}
}

type agyStreamEvent struct {
	Event          string `json:"event"`
	ConversationID string `json:"conversation_id"`
	StepIndex      int    `json:"step_index"`
	StepType       string `json:"step_type"`
	Status         string `json:"status"`
	StepUpdate     *struct {
		StepIndex  int             `json:"step_index"`
		StepType   string          `json:"step_type"`
		Status     string          `json:"status"`
		ToolName   string          `json:"tool_name"`
		ToolCallID string          `json:"tool_call_id"`
		Input      json.RawMessage `json:"input"`
		Args       json.RawMessage `json:"args"`
		Parameter  string          `json:"parameter"`
		Output     string          `json:"output"`
		Result     string          `json:"result"`
		Text       string          `json:"text"`
		Content    string          `json:"content"`
		Response   string          `json:"response"`
		Thinking   string          `json:"thinking"`
		Error      string          `json:"error"`
	} `json:"step_update"`
	Result *struct {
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
		h.handleStepUpdate(ev)
	case "result":
		h.mu.Lock()
		if ev.Result != nil {
			if ev.Result.ConversationID != "" {
				h.sessionID = ev.Result.ConversationID
			}
			if ev.Result.Response != "" {
				h.finalText = ev.Result.Response
			}
			if ev.Result.FinishedReason == "interrupted" {
				h.interrupted = true
			} else if strings.EqualFold(ev.Result.Status, "ERROR") && ev.Result.Error != "" {
				h.lastErr = ev.Result.Error
			} else {
				h.lastErr = ""
			}
		}
		h.pendingTurns--
		// Close stdin under the same mutex as Steer when all queued turns finish,
		// then keep reading stdout until EOF.
		if h.pendingTurns <= 0 && !h.stdinClosed {
			h.stdinClosed = true
			_ = h.stdin.Close()
		}
		h.mu.Unlock()
	}
}

func (h *agyHandle) handleStepUpdate(ev agyStreamEvent) {
	if h.emit == nil || ev.StepUpdate == nil {
		return
	}
	su := ev.StepUpdate
	stepType := strings.ToLower(su.StepType)
	if stepType == "" {
		stepType = strings.ToLower(ev.StepType)
	}
	status := strings.ToLower(su.Status)
	if status == "" {
		status = strings.ToLower(ev.Status)
	}

	if su.Thinking != "" {
		h.emit(NormalizedEvent{Kind: EventThought, Body: su.Thinking})
	}
	if su.ToolName != "" {
		callID := su.ToolCallID
		if callID == "" {
			callID = fmt.Sprintf("step-%d-%s", su.StepIndex, su.ToolName)
		}
		param := su.Parameter
		if param == "" && len(su.Input) > 0 {
			param = string(su.Input)
		}
		if param == "" && len(su.Args) > 0 {
			param = string(su.Args)
		}
		isDone := status == "done" || status == "completed" || status == "error" || status == "failed" || su.Output != "" || su.Result != "" || su.Error != ""
		h.mu.Lock()
		_, alreadyStarted := h.startedTools[callID]
		alreadyFinished := h.finishedTools[callID]
		if !alreadyStarted {
			h.startedTools[callID] = su.ToolName
		}
		if isDone {
			h.finishedTools[callID] = true
		}
		h.mu.Unlock()

		if !alreadyStarted {
			h.emit(NormalizedEvent{
				Kind:       EventActionStart,
				ToolName:   su.ToolName,
				ToolCallID: callID,
				Parameter:  Truncate(param, DefaultOutputLimit),
			})
		}
		if isDone && !alreadyFinished {
			out := su.Output
			if out == "" {
				out = su.Result
			}
			if out == "" {
				out = su.Error
			}
			h.emit(NormalizedEvent{
				Kind:       EventActionEnd,
				ToolName:   su.ToolName,
				ToolCallID: callID,
				Parameter:  Truncate(param, DefaultOutputLimit),
				Body:       Truncate(out, DefaultOutputLimit),
			})
		}
		return
	}

	text := su.Response
	if text == "" {
		text = su.Text
	}
	if text == "" {
		text = su.Content
	}
	if text != "" && (status == "" || status == "done" || status == "completed" || strings.Contains(stepType, "response") || strings.Contains(stepType, "text")) {
		h.emit(NormalizedEvent{Kind: EventText, Body: text})
	}
}
