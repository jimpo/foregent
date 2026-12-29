package harness

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestNewAgyDefaults(t *testing.T) {
	a := NewAgy("")
	if a.Name() != "agy" {
		t.Fatalf("Name() = %q, want %q", a.Name(), "agy")
	}
	if a.Binary != "agy" {
		t.Fatalf("Binary = %q, want %q", a.Binary, "agy")
	}
	wantArgs := []string{"acp", "--stdio", "--dangerously-skip-permissions"}
	if !reflect.DeepEqual(a.Args, wantArgs) {
		t.Fatalf("Args = %#v, want %#v", a.Args, wantArgs)
	}
}

func TestAgyACPSmokeWithSteer(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-agy")
	seenArgsFile := filepath.Join(tmp, "seen-args.txt")
	code := `#!/bin/sh
printf '%s\n' "$*" > ` + seenArgsFile + `
prompt_count=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"agy-sess-1"}}'
      ;;
    *'"method":"session/prompt"'*)
      prompt_count=$((prompt_count + 1))
      if [ "$prompt_count" -eq 1 ]; then
        echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"agy-sess-1","update":{"sessionUpdate":"tool_call","toolCallId":"tc-1","name":"view_file","status":"in_progress","rawInput":{"path":"note.txt"}}}}'
      else
        echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"agy-sess-1","update":{"sessionUpdate":"tool_call_update","toolCallId":"tc-1","status":"completed","content":[{"type":"text","text":"hello"}]}}}'
        echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
        echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"agy-sess-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"steered-reply"}}}}'
        echo '{"jsonrpc":"2.0","id":4,"result":{"stopReason":"end_turn"}}'
      fi
      ;;
  esac
done
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var events []NormalizedEvent
	toolStarted := make(chan struct{})
	var once sync.Once

	h, err := NewAgy(script).Start(context.Background(), RunRequest{
		WorkDir: tmp,
		Prompt:  "hello",
	}, func(ev NormalizedEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
		if ev.Kind == EventActionStart {
			once.Do(func() { close(toolStarted) })
		}
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	<-toolStarted
	if err := h.Steer(context.Background(), "second message"); err != nil {
		t.Fatalf("Steer: %v", err)
	}

	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if res.HarnessSessionID != "agy-sess-1" || res.FinalText != "steered-reply" || res.Interrupted {
		t.Fatalf("unexpected RunResult: %+v", res)
	}

	argsBytes, err := os.ReadFile(seenArgsFile)
	if err != nil || strings.TrimSpace(string(argsBytes)) != "acp --stdio --dangerously-skip-permissions" {
		t.Fatalf("invoked args = %q err=%v, want %q", string(argsBytes), err, "acp --stdio --dangerously-skip-permissions")
	}

	mu.Lock()
	defer mu.Unlock()
	var sawStart, sawEnd, sawText bool
	for _, ev := range events {
		if ev.Kind == EventActionStart && ev.ToolName == "view_file" && strings.Contains(ev.Parameter, "note.txt") {
			sawStart = true
		}
		if ev.Kind == EventActionEnd && ev.ToolName == "view_file" && ev.Body == "hello" {
			sawEnd = true
		}
		if ev.Kind == EventText && ev.Body == "steered-reply" {
			sawText = true
		}
	}
	if !sawStart || !sawEnd || !sawText {
		t.Fatalf("missing expected events: start=%v end=%v text=%v events=%+v", sawStart, sawEnd, sawText, events)
	}
}
