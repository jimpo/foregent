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

func TestAgyContract_StartToolAndResume(t *testing.T) {
	tmp := t.TempDir()
	if err := os.WriteFile(filepath.Join(tmp, "test-secret.txt"), []byte("FOREGENT_OK_42\n"), 0o644); err != nil {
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

	h, err := NewAgy("agy").Start(ctx, RunRequest{
		WorkDir: tmp,
		Model:   "gemini-helium-low",
		Prompt:  "Read test-secret.txt and reply with its exact contents only.",
	}, emit)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	stop1 := context.AfterFunc(ctx, func() { _ = h.Stop(context.Background()) })
	res, err := h.Wait()
	stop1()
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if ctx.Err() != nil {
		t.Fatalf("Turn 1 timed out: %v", ctx.Err())
	}
	if res.HarnessSessionID == "" {
		t.Fatal("expected non-empty HarnessSessionID")
	}
	if !strings.Contains(res.FinalText, "FOREGENT_OK_42") {
		t.Fatalf("FinalText = %q, want FOREGENT_OK_42", res.FinalText)
	}

	mu.Lock()
	var sawActionEnd, sawText bool
	for _, ev := range events {
		if ev.Kind == EventActionEnd {
			sawActionEnd = true
		}
		if ev.Kind == EventText {
			sawText = true
		}
	}
	mu.Unlock()
	if !sawActionEnd {
		t.Fatalf("expected at least one action_end event, got %+v", events)
	}
	if !sawText && res.FinalText == "" {
		t.Fatalf("expected text or final response, got %+v", events)
	}

	// Resume conversation and verify memory.
	h2, err := NewAgy("agy").Start(ctx, RunRequest{
		WorkDir:         tmp,
		Model:           "gemini-helium-low",
		ResumeSessionID: res.HarnessSessionID,
		Prompt:          "What exact code was in test-secret.txt?",
	}, nil)
	if err != nil {
		t.Fatalf("Resume Start: %v", err)
	}
	stop2 := context.AfterFunc(ctx, func() { _ = h2.Stop(context.Background()) })
	res2, err := h2.Wait()
	stop2()
	if err != nil {
		t.Fatalf("Resume Wait: %v", err)
	}
	if ctx.Err() != nil {
		t.Fatalf("Resume timed out: %v", ctx.Err())
	}
	if !strings.Contains(res2.FinalText, "FOREGENT_OK_42") {
		t.Fatalf("resumed FinalText = %q, want FOREGENT_OK_42", res2.FinalText)
	}
}
