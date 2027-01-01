package harness

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestRunClaudeOnce_ArgsStdinCwdEnv(t *testing.T) {
	tmp := t.TempDir()
	outDir := filepath.Join(tmp, "out")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Fatal(err)
	}

	script := filepath.Join(tmp, "fake-claude")
	code := `#!/bin/sh
out="$TEST_OUT_DIR"
printf '%s\0' "$@" > "$out/args.bin"
cat > "$out/stdin.txt"
pwd > "$out/pwd.txt"
ls -A > "$out/ls.txt"
env > "$out/env.txt"
printf '  Summarized output line. \n'
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	orig := claudeBinary
	claudeBinary = script
	t.Cleanup(func() { claudeBinary = orig })

	t.Setenv("TEST_OUT_DIR", outDir)
	t.Setenv("FOREGENT_WORKER_TOKEN", "secret-worker")
	t.Setenv("GITHUB_TOKEN", "secret-gh")
	t.Setenv("LINEAR_API_TOKEN", "secret-linear")
	t.Setenv("KEEP_ME", "visible")

	got, err := RunClaudeOnce(context.Background(), "haiku", "hello from stdin\nline 2")
	if err != nil {
		t.Fatalf("RunClaudeOnce: %v", err)
	}
	if got != "Summarized output line." {
		t.Fatalf("got = %q, want %q", got, "Summarized output line.")
	}

	rawArgs, err := os.ReadFile(filepath.Join(outDir, "args.bin"))
	if err != nil {
		t.Fatal(err)
	}
	gotArgs := strings.Split(strings.TrimSuffix(string(rawArgs), "\x00"), "\x00")
	wantArgs := []string{"-p", "--no-session-persistence", "--safe-mode", "--tools", "", "--model", "haiku"}
	if !slices.Equal(gotArgs, wantArgs) {
		t.Fatalf("args = %#v, want %#v", gotArgs, wantArgs)
	}

	stdinData, err := os.ReadFile(filepath.Join(outDir, "stdin.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(stdinData) != "hello from stdin\nline 2" {
		t.Fatalf("stdin = %q, want %q", string(stdinData), "hello from stdin\nline 2")
	}

	pwdBytes, err := os.ReadFile(filepath.Join(outDir, "pwd.txt"))
	if err != nil {
		t.Fatal(err)
	}
	cwd := strings.TrimSpace(string(pwdBytes))
	if !strings.Contains(filepath.Base(cwd), "foregent-summary-") {
		t.Fatalf("unexpected cwd %q (expected foregent-summary-* temp dir)", cwd)
	}
	if _, err := os.Stat(cwd); !os.IsNotExist(err) {
		t.Fatalf("expected temp dir %q to be cleaned up after return, stat err=%v", cwd, err)
	}

	lsBytes, err := os.ReadFile(filepath.Join(outDir, "ls.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(lsBytes)) != "" {
		t.Fatalf("expected empty temp dir, got entries: %q", string(lsBytes))
	}

	envBytes, err := os.ReadFile(filepath.Join(outDir, "env.txt"))
	if err != nil {
		t.Fatal(err)
	}
	envText := string(envBytes)
	for _, secret := range []string{"FOREGENT_WORKER_TOKEN=", "GITHUB_TOKEN=", "LINEAR_API_TOKEN="} {
		if strings.Contains(envText, secret) {
			t.Fatalf("sensitive env var %q leaked into subprocess", secret)
		}
	}
	if !strings.Contains(envText, "KEEP_ME=visible") {
		t.Fatalf("expected KEEP_ME=visible in subprocess env")
	}

	// Verify --model is omitted when model is empty/whitespace.
	if _, err := RunClaudeOnce(context.Background(), "  ", "prompt"); err != nil {
		t.Fatalf("RunClaudeOnce empty model: %v", err)
	}
	rawArgs, err = os.ReadFile(filepath.Join(outDir, "args.bin"))
	if err != nil {
		t.Fatal(err)
	}
	gotArgs = strings.Split(strings.TrimSuffix(string(rawArgs), "\x00"), "\x00")
	wantArgsNoModel := []string{"-p", "--no-session-persistence", "--safe-mode", "--tools", ""}
	if !slices.Equal(gotArgs, wantArgsNoModel) {
		t.Fatalf("args with empty model = %#v, want %#v", gotArgs, wantArgsNoModel)
	}
}

func TestRunClaudeOnce_OutputLimitAndError(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-claude-big")
	code := `#!/bin/sh
if [ "$FAIL_ME" = "1" ]; then
  printf 'something broke in stderr' >&2
  exit 2
fi
if [ "$FAIL_ME" = "2" ]; then
  printf 'Not logged in'
  exit 1
fi
head -c 65536 /dev/zero | tr '\0' 'a'
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	orig := claudeBinary
	claudeBinary = script
	t.Cleanup(func() { claudeBinary = orig })

	t.Setenv("FAIL_ME", "0")
	out, err := RunClaudeOnce(context.Background(), "haiku", "prompt")
	if err != nil {
		t.Fatalf("RunClaudeOnce large stdout: %v", err)
	}
	if len(out) != maxOnceOutputBytes {
		t.Fatalf("stdout len = %d, want capped at %d", len(out), maxOnceOutputBytes)
	}

	t.Setenv("FAIL_ME", "1")
	_, err = RunClaudeOnce(context.Background(), "haiku", "prompt")
	if err == nil || !strings.Contains(err.Error(), "something broke in stderr") {
		t.Fatalf("expected error containing stderr, got %v", err)
	}

	t.Setenv("FAIL_ME", "2")
	_, err = RunClaudeOnce(context.Background(), "haiku", "prompt")
	if err == nil || !strings.Contains(err.Error(), "Not logged in") {
		t.Fatalf("expected error containing stdout fallback, got %v", err)
	}
}

func TestRunClaudeOnce_ContextCancelKillsProcessGroup(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-claude-hang")
	code := `#!/bin/sh
sleep 30 &
wait
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	orig := claudeBinary
	claudeBinary = script
	t.Cleanup(func() { claudeBinary = orig })

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := RunClaudeOnce(ctx, "haiku", "prompt")
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("RunClaudeOnce took %v to cancel process group", elapsed)
	}
}
