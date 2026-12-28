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

func TestAgySteerAndStdinCloseMutex(t *testing.T) {
	// Fake agy script that reads NDJSON user messages from stdin and emits
	// init + step_update + result per message until stdin closes.
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-agy")
	code := `#!/bin/sh
echo '{"event":"init","conversation_id":"conv-123"}'
n=0
while IFS= read -r line; do
  n=$((n + 1))
  echo '{"event":"step_update","step_update":{"step_index":1,"tool_name":"view_file","tool_call_id":"tc-1","parameter":"note.txt","status":"running"}}'
  echo '{"event":"step_update","step_update":{"step_index":1,"tool_name":"view_file","tool_call_id":"tc-1","parameter":"note.txt","status":"done","output":"hello"}}'
  sleep 0.1
  if [ "$n" -eq 1 ]; then
    echo '{"event":"result","result":{"conversation_id":"conv-123","status":"SUCCESS","response":"first-turn"}}'
  else
    echo '{"event":"result","result":{"conversation_id":"conv-123","status":"SUCCESS","response":"steered-turn"}}'
  fi
done
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var events []NormalizedEvent
	emit := func(ev NormalizedEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}

	agy := NewAgy(script)
	rawLog := filepath.Join(tmp, "raw.jsonl")
	h, err := agy.Start(context.Background(), RunRequest{
		WorkDir:    tmp,
		Prompt:     "hello",
		RawLogPath: rawLog,
	}, emit)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Queue a steer while first turn is running -> agy processes both turns before stdin closes!
	if err := h.Steer(context.Background(), "second message"); err != nil {
		t.Fatalf("Steer: %v", err)
	}

	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if res.HarnessSessionID != "conv-123" {
		t.Fatalf("sessionID = %q, want conv-123", res.HarnessSessionID)
	}
	if res.FinalText != "steered-turn" {
		t.Fatalf("FinalText = %q, want steered-turn", res.FinalText)
	}

	// Steer after process exit must fail cleanly so Coordinator falls back to follow-up Turn.
	if err := h.Steer(context.Background(), "too late"); err == nil {
		t.Fatal("expected Steer after exit to fail")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(events) < 2 || events[0].Kind != EventActionStart || events[1].Kind != EventActionEnd {
		t.Fatalf("unexpected events: %+v", events)
	}

	raw, err := os.ReadFile(rawLog)
	if err != nil || !strings.Contains(string(raw), "steered-turn") {
		t.Fatalf("expected raw JSONL log to record output: err=%v len=%d", err, len(raw))
	}
}

func TestAgyStopInterruptsProcessGroup(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-agy-slow")
	code := `#!/bin/sh
echo '{"event":"init","conversation_id":"conv-slow"}'
sleep 30
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	h, err := NewAgy(script).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "wait"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	if err := h.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait after stop: %v", err)
	}
	if !res.Interrupted {
		t.Fatal("expected Interrupted=true")
	}
	if time.Since(start) > 3*time.Second {
		t.Fatalf("Stop took too long: %v", time.Since(start))
	}
}
