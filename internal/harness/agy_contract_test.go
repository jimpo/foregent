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
	if err := os.WriteFile(filepath.Join(tmp, "secret.txt"), []byte("FOREGENT_OK_42\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var events []NormalizedEvent
	emit := func(ev NormalizedEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	h, err := NewAgy("agy").Start(ctx, RunRequest{
		WorkDir: tmp,
		Model:   "gemini-helium-low",
		Prompt:  "Read secret.txt and reply with its exact contents only.",
	}, emit)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if res.HarnessSessionID == "" {
		t.Fatal("expected non-empty HarnessSessionID")
	}
	if !strings.Contains(res.FinalText, "FOREGENT_OK_42") {
		t.Fatalf("FinalText = %q, want FOREGENT_OK_42", res.FinalText)
	}

	// Resume conversation and verify memory.
	h2, err := NewAgy("agy").Start(ctx, RunRequest{
		WorkDir:         tmp,
		Model:           "gemini-helium-low",
		ResumeSessionID: res.HarnessSessionID,
		Prompt:          "What exact code was in secret.txt?",
	}, nil)
	if err != nil {
		t.Fatalf("Resume Start: %v", err)
	}
	res2, err := h2.Wait()
	if err != nil {
		t.Fatalf("Resume Wait: %v", err)
	}
	if !strings.Contains(res2.FinalText, "FOREGENT_OK_42") {
		t.Fatalf("resumed FinalText = %q, want FOREGENT_OK_42", res2.FinalText)
	}
}
