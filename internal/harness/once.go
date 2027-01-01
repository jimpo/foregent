package harness

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
)

const maxOnceOutputBytes = 32 * 1024

// claudeBinary allows unit tests to swap the claude executable without touching PATH.
var claudeBinary = "claude"

type limitedBuffer struct {
	buf bytes.Buffer
	max int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if remain := b.max - b.buf.Len(); remain > 0 {
		if len(p) > remain {
			b.buf.Write(p[:remain])
		} else {
			b.buf.Write(p)
		}
	}
	// Report all bytes consumed so noisy subprocesses do not hit EPIPE.
	return len(p), nil
}

// RunClaudeOnce executes a single stateless, tool-less `claude -p` prompt in a
// fresh empty temporary directory and returns trimmed stdout.
//
// The prompt is passed via stdin rather than as a positional CLI argument because
// `--tools ""` is variadic and stdin avoids leaking Turn data in process args.
// Sensitive Worker/Turn tokens (`FOREGENT_WORKER_TOKEN`, `GITHUB_TOKEN`,
// `LINEAR_API_TOKEN`) are stripped from the subprocess environment.
func RunClaudeOnce(ctx context.Context, model, prompt string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}

	tmpDir, err := os.MkdirTemp("", "foregent-summary-*")
	if err != nil {
		return "", fmt.Errorf("create summary temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	args := []string{
		"-p",
		"--no-session-persistence",
		"--safe-mode",
		"--tools", "",
	}
	if m := strings.TrimSpace(model); m != "" {
		args = append(args, "--model", m)
	}

	cmd := exec.CommandContext(ctx, claudeBinary, args...)
	cmd.Dir = tmpDir
	cmd.Stdin = strings.NewReader(prompt)
	ConfigureProcessGroup(cmd)

	env := MergeEnv(nil)
	env = slices.DeleteFunc(env, func(kv string) bool {
		k, _, ok := strings.Cut(kv, "=")
		return ok && (k == "GITHUB_TOKEN" || k == "LINEAR_API_TOKEN")
	})
	cmd.Env = env

	stdout := &limitedBuffer{max: maxOnceOutputBytes}
	stderr := &limitedBuffer{max: maxOnceOutputBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	if err := cmd.Run(); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", fmt.Errorf("claude once: %w", ctxErr)
		}
		errText := strings.TrimSpace(stderr.buf.String())
		if errText == "" {
			errText = strings.TrimSpace(stdout.buf.String())
		}
		if errText != "" {
			return "", fmt.Errorf("claude once: %w: %s", err, Truncate(errText, 400))
		}
		return "", fmt.Errorf("claude once: %w", err)
	}
	return strings.TrimSpace(stdout.buf.String()), nil
}
