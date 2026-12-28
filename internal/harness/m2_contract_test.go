//go:build contract

package harness

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func runBasicContract(t *testing.T, h Harness, model string) {
	t.Helper()
	tmp := t.TempDir()
	const token = "FOREGENT_CONTRACT_77"
	if err := os.WriteFile(filepath.Join(tmp, "secret.txt"), []byte(token+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var events []NormalizedEvent
	emit := func(ev NormalizedEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	handle, err := h.Start(ctx, RunRequest{
		WorkDir: tmp,
		Model:   model,
		Prompt:  "Read secret.txt and reply with its exact contents only.",
	}, emit)
	if err != nil {
		t.Fatalf("%s Start: %v", h.Name(), err)
	}
	res, err := handle.Wait()
	if err != nil {
		t.Fatalf("%s Wait: %v", h.Name(), err)
	}
	if res.HarnessSessionID == "" {
		t.Fatalf("%s returned empty HarnessSessionID", h.Name())
	}
	if !strings.Contains(res.FinalText, token) {
		t.Fatalf("%s FinalText = %q, want %q", h.Name(), res.FinalText, token)
	}

	mu.Lock()
	sawEnd := false
	for _, ev := range events {
		if ev.Kind == EventActionEnd {
			sawEnd = true
		}
	}
	mu.Unlock()
	if !sawEnd {
		t.Fatalf("%s expected at least one EventActionEnd, got %+v", h.Name(), events)
	}

	// Verify session resume retains context.
	handle2, err := h.Start(ctx, RunRequest{
		WorkDir:         tmp,
		Model:           model,
		ResumeSessionID: res.HarnessSessionID,
		Prompt:          "What exact code was in secret.txt? Reply with only the code.",
	}, nil)
	if err != nil {
		t.Fatalf("%s Resume Start: %v", h.Name(), err)
	}
	res2, err := handle2.Wait()
	if err != nil {
		t.Fatalf("%s Resume Wait: %v", h.Name(), err)
	}
	if !strings.Contains(res2.FinalText, token) {
		t.Fatalf("%s resumed FinalText = %q, want %q", h.Name(), res2.FinalText, token)
	}
}

func TestClaudeContract(t *testing.T) {
	runBasicContract(t, NewClaude("claude"), "haiku")
}

func TestCodexContract(t *testing.T) {
	runBasicContract(t, NewCodex("codex"), "gpt-6-luna")
}

func TestPiContract(t *testing.T) {
	runBasicContract(t, NewPi("pi"), "")
}
