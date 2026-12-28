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

func TestAgyPublishedSchemaSteerAndStdinClose(t *testing.T) {
	// Fake agy emitting the published stream-json schema: top-level step_update
	// fields (step_index, step_type, state=ACTIVE/DONE, text_delta, tool_info).
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-agy")
	code := `#!/bin/sh
echo '{"event":"init","conversation_id":"conv-123"}'
n=0
while IFS= read -r line; do
  n=$((n + 1))
  echo '{"event":"step_update","conversation_id":"conv-123","step_index":0,"step_type":"agent_response","state":"ACTIVE","text_delta":"Checking "}'
  echo '{"event":"step_update","conversation_id":"conv-123","step_index":0,"step_type":"agent_response","state":"DONE","text_delta":"note.txt."}'
  echo '{"event":"step_update","conversation_id":"conv-123","step_index":1,"step_type":"tool","state":"ACTIVE","tool_name":"view_file","tool_info":{"name":"view_file","parameters":{"path":"note.txt"}}}'
  echo '{"event":"step_update","conversation_id":"conv-123","step_index":1,"step_type":"tool","state":"DONE","tool_name":"view_file","tool_info":{"name":"view_file","parameters":{"path":"note.txt"},"output":"hello"}}'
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

	if err := h.Steer(context.Background(), "second message"); err != nil {
		t.Fatalf("Steer: %v", err)
	}

	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if res.HarnessSessionID != "conv-123" || res.FinalText != "steered-turn" {
		t.Fatalf("unexpected result: %+v", res)
	}
	if err := h.Steer(context.Background(), "too late"); err == nil {
		t.Fatal("expected Steer after exit to fail")
	}

	mu.Lock()
	defer mu.Unlock()
	var sawText, sawStart, sawEnd bool
	for _, ev := range events {
		if ev.Kind == EventText && ev.Body == "Checking note.txt." {
			sawText = true
		}
		if ev.Kind == EventActionStart && ev.ToolName == "view_file" && strings.Contains(ev.Parameter, "note.txt") {
			sawStart = true
		}
		if ev.Kind == EventActionEnd && ev.ToolName == "view_file" && ev.Body == "hello" {
			sawEnd = true
		}
	}
	if !sawText || !sawStart || !sawEnd {
		t.Fatalf("missing expected normalized events: text=%v start=%v end=%v events=%+v", sawText, sawStart, sawEnd, events)
	}

	raw, err := os.ReadFile(rawLog)
	if err != nil || !strings.Contains(string(raw), "steered-turn") {
		t.Fatalf("raw JSONL log incomplete: err=%v", err)
	}
}

func TestAgyStrictStatusAndMissingResultFail(t *testing.T) {
	cases := []struct {
		name   string
		output string
	}{
		{"exit without result", `echo '{"event":"init","conversation_id":"c1"}'`},
		{"non-success status INVALID", `echo '{"event":"result","result":{"conversation_id":"c1","status":"INVALID"}}'`},
		{"ERROR with empty message", `echo '{"event":"result","result":{"conversation_id":"c1","status":"ERROR"}}'`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			script := filepath.Join(tmp, "fake-agy")
			if err := os.WriteFile(script, []byte("#!/bin/sh\n"+tc.output+"\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			h, err := NewAgy(script).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "hi"}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.Wait(); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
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

func TestAgyOrphanedChildHoldingStdoutDoesNotHangWait(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-agy-orphan")
	code := `#!/bin/sh
echo '{"event":"init","conversation_id":"conv-orphan"}'
sleep 30 &
echo '{"event":"result","result":{"conversation_id":"conv-orphan","status":"SUCCESS","response":"done-before-orphan"}}'
exit 0
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	h, err := NewAgy(script).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "hi"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait failed with orphan child: %v", err)
	}
	if res.FinalText != "done-before-orphan" {
		t.Fatalf("FinalText = %q, want done-before-orphan", res.FinalText)
	}
	if time.Since(start) > 8*time.Second {
		t.Fatalf("Wait hung on orphan child: %v", time.Since(start))
	}
}
