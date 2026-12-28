package harness

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const DefaultOutputLimit = 500

// ConfigureProcessGroup puts cmd in its own process group so Stop and context
// cancellation signal the entire subprocess tree rather than only the direct child.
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
