package harness

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	DefaultOutputLimit = 500
	defaultExitGrace   = 10 * time.Second
)

var errSteerClosed = errors.New("harness stdin already closed")

// ConfigureProcessGroup puts cmd in its own process group so Stop and context
// cancellation signal the process group (note: subprocesses that create a new
// session via setsid are outside this group).
func ConfigureProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = 5 * time.Second
	if cmd.Cancel != nil {
		cmd.Cancel = func() error {
			SignalProcessGroup(cmd, syscall.SIGKILL)
			return nil
		}
	}
}

// SignalProcessGroup sends sig to cmd's process group (best effort).
func SignalProcessGroup(cmd *exec.Cmd, sig syscall.Signal) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = syscall.Kill(-cmd.Process.Pid, sig)
}

// StopProcessGroup interrupts the process group with SIGINT, then SIGKILL after grace.
func StopProcessGroup(cmd *exec.Cmd, done <-chan struct{}, grace time.Duration) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	SignalProcessGroup(cmd, syscall.SIGINT)
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-timer.C:
		SignalProcessGroup(cmd, syscall.SIGKILL)
	}
}

// ReadLines reads arbitrarily long newline-delimited lines using bufio.Reader
// (avoiding bufio.Scanner's 64 KB token limit).
func ReadLines(r io.Reader, onLine func(line []byte)) error {
	br := bufio.NewReaderSize(r, 64*1024)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimRight(line, "\r\n")
			if len(trimmed) > 0 {
				onLine(trimmed)
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// MergeEnv overlays overrides onto os.Environ(), replacing existing keys and
// stripping sensitive Worker auth variables so Harnesses never inherit them.
func MergeEnv(overrides map[string]string) []string {
	base := os.Environ()
	out := make([]string, 0, len(base)+len(overrides))
	for _, kv := range base {
		k, _, ok := strings.Cut(kv, "=")
		if ok {
			if k == "FOREGENT_WORKER_TOKEN" {
				continue
			}
			if _, replaced := overrides[k]; replaced {
				continue
			}
		}
		out = append(out, kv)
	}
	for k, v := range overrides {
		out = append(out, k+"="+v)
	}
	return out
}

// Truncate clips s to at most maxRunes runes, appending "..." if truncated.
func Truncate(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	var b strings.Builder
	b.Grow(maxRunes + 3)
	n := 0
	for _, r := range s {
		if n >= maxRunes {
			break
		}
		b.WriteRune(r)
		n++
	}
	b.WriteString("...")
	return b.String()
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

func reqLogger(l *slog.Logger) *slog.Logger {
	if l != nil {
		return l
	}
	return slog.New(slog.DiscardHandler)
}

// stdioProc encapsulates the shared subprocess I/O lifecycle across all four
// Harness adapters: process-group start, io.Pipe stdout/stderr (so cmd.Wait runs
// before pipe drain and WaitDelay bounds orphaned grandchildren), non-blocking
// stdin writer goroutine, raw JSONL logging, stderr capture, and post-terminal
// exit grace timer.
type stdioProc struct {
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	stdinCh   chan []byte
	logFile   *os.File
	logger    *slog.Logger
	exitGrace time.Duration

	mu          sync.Mutex
	stdinClosed bool
	exitTimer   *time.Timer
	graceKilled bool
	stderrBuf   strings.Builder
	cmdErr      error
	readErr     error

	stdoutR *io.PipeReader
	stdoutW *io.PipeWriter
	stderrR *io.PipeReader
	stderrW *io.PipeWriter

	done chan struct{}
}

func newStdioProc(binary string, args []string, req RunRequest) (*stdioProc, error) {
	cmd := exec.Command(binary, args...)
	cmd.Dir = req.WorkDir
	cmd.Env = MergeEnv(req.Env)
	ConfigureProcessGroup(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("%s stdin pipe: %w", binary, err)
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
		return nil, fmt.Errorf("start %s: %w", binary, err)
	}

	logger := reqLogger(req.Logger)

	var logFile *os.File
	if req.RawLogPath != "" {
		var openErr error
		logFile, openErr = os.OpenFile(req.RawLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if openErr != nil {
			logger.Warn("failed to open harness raw log file", "path", req.RawLogPath, "err", openErr)
		}
	}

	return &stdioProc{
		cmd:       cmd,
		stdin:     stdin,
		stdinCh:   make(chan []byte, 64),
		logFile:   logFile,
		logger:    logger,
		exitGrace: defaultExitGrace,
		stdoutR:   stdoutR,
		stdoutW:   stdoutW,
		stderrR:   stderrR,
		stderrW:   stderrW,
		done:      make(chan struct{}),
	}, nil
}

// start launches stdin/stdout/stderr goroutines. Callers MUST store the *stdioProc
// reference on their handle before calling start so onLine never races with assignment.
func (p *stdioProc) start(onLine func([]byte), onExit func()) {
	go func() {
		defer p.stdin.Close()
		for line := range p.stdinCh {
			if _, err := p.stdin.Write(line); err != nil {
				if !p.isStdinClosed() {
					p.logger.Debug("harness stdin write failed", "err", err)
				}
				return
			}
		}
	}()

	go func() {
		defer func() {
			p.mu.Lock()
			if p.exitTimer != nil {
				p.exitTimer.Stop()
			}
			p.closeStdinLocked()
			p.mu.Unlock()
			if p.logFile != nil {
				_ = p.logFile.Close()
			}
			if onExit != nil {
				onExit()
			}
			close(p.done)
		}()

		stderrDone := make(chan struct{})
		go func() {
			defer close(stderrDone)
			_ = ReadLines(p.stderrR, func(line []byte) {
				p.mu.Lock()
				if p.stderrBuf.Len() < 4096 {
					p.stderrBuf.Write(line)
					p.stderrBuf.WriteByte('\n')
				}
				p.mu.Unlock()
			})
		}()

		stdoutDone := make(chan error, 1)
		go func() {
			stdoutDone <- ReadLines(p.stdoutR, func(line []byte) {
				if p.logFile != nil {
					_, _ = p.logFile.Write(line)
					_, _ = p.logFile.Write([]byte{'\n'})
				}
				onLine(line)
			})
		}()

		cmdErr := p.cmd.Wait()
		SignalProcessGroup(p.cmd, syscall.SIGKILL)

		p.mu.Lock()
		p.closeStdinLocked()
		p.mu.Unlock()

		_ = p.stdoutW.Close()
		_ = p.stderrW.Close()
		readErr := <-stdoutDone
		<-stderrDone
		_ = p.stdoutR.Close()
		_ = p.stderrR.Close()

		p.mu.Lock()
		p.cmdErr = cmdErr
		p.readErr = readErr
		p.mu.Unlock()
	}()
}

func (p *stdioProc) sendLine(line []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stdinClosed {
		return errSteerClosed
	}
	select {
	case p.stdinCh <- line:
		return nil
	default:
		return errSteerClosed
	}
}

func (p *stdioProc) closeStdin() {
	p.mu.Lock()
	p.closeStdinLocked()
	p.mu.Unlock()
}

func (p *stdioProc) closeStdinLocked() {
	if p.stdinClosed {
		return
	}
	p.stdinClosed = true
	close(p.stdinCh)
}

func (p *stdioProc) isStdinClosed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stdinClosed
}

// scheduleExitGrace closes stdin and ensures the subprocess exits within
// p.exitGrace without marking the Turn interrupted if it ignores stdin EOF.
func (p *stdioProc) scheduleExitGrace() {
	p.mu.Lock()
	p.closeStdinLocked()
	if p.exitTimer != nil {
		p.exitTimer.Stop()
	}
	grace := p.exitGrace
	if grace <= 0 {
		grace = defaultExitGrace
	}
	p.exitTimer = time.AfterFunc(grace, func() {
		p.logger.Warn("harness process did not exit within grace period; sending SIGKILL", "grace", grace)
		p.mu.Lock()
		p.graceKilled = true
		p.mu.Unlock()
		SignalProcessGroup(p.cmd, syscall.SIGKILL)
	})
	p.mu.Unlock()
}

// cancelExitGrace stops an armed post-result exit timer (e.g. when Claude starts
// a follow-up turn for an already-queued steer or background subagent).
func (p *stdioProc) cancelExitGrace() {
	p.mu.Lock()
	if p.exitTimer != nil {
		p.exitTimer.Stop()
		p.exitTimer = nil
	}
	p.mu.Unlock()
}

func (p *stdioProc) wasGraceKilled() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.graceKilled
}

func (p *stdioProc) stop() {
	p.closeStdin()
	StopProcessGroup(p.cmd, p.done, 5*time.Second)
}

// abortStartup shuts down a process that failed during initialization without
// losing stderr diagnostics, returning the formatted exit error if available.
func (p *stdioProc) abortStartup(cause error) error {
	p.closeStdin()
	StopProcessGroup(p.cmd, p.done, 2*time.Second)
	<-p.done
	if stderr := p.stderrSummary(); stderr != "" {
		return fmt.Errorf("%w (stderr: %s)", cause, Truncate(stderr, 400))
	}
	return cause
}

func (p *stdioProc) stderrSummary() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return strings.TrimSpace(p.stderrBuf.String())
}

func (p *stdioProc) errors() (cmdErr, readErr error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cmdErr, p.readErr
}
