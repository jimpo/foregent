package harness

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestClaudeStreamJSONSteerAndToolEvents(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-claude")
	code := `#!/bin/sh
echo '{"type":"system","subtype":"init","session_id":"claude-sess-1"}'
n=0
while IFS= read -r line; do
  n=$((n + 1))
  echo '{"type":"assistant","session_id":"claude-sess-1","message":{"role":"assistant","content":[{"type":"tool_use","id":"tu-1","name":"Read","input":{"file_path":"note.txt"}}]}}'
  echo '{"type":"user","session_id":"claude-sess-1","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu-1","content":"hello-claude"}]}}'
  echo '{"type":"assistant","session_id":"claude-sess-1","message":{"role":"assistant","content":[{"type":"text","text":"Read note.txt."}]}}'
  sleep 0.1
  if [ "$n" -eq 1 ]; then
    echo '{"type":"result","subtype":"success","is_error":false,"session_id":"claude-sess-1","result":"turn-1"}'
  else
    echo '{"type":"result","subtype":"success","is_error":false,"session_id":"claude-sess-1","result":"turn-2-steered"}'
  fi
done
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var events []NormalizedEvent
	h, err := NewClaude(script).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, func(ev NormalizedEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := h.Steer(context.Background(), "follow up"); err != nil {
		t.Fatalf("Steer: %v", err)
	}
	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if res.HarnessSessionID != "claude-sess-1" || res.FinalText != "turn-2-steered" {
		t.Fatalf("unexpected result: %+v", res)
	}

	mu.Lock()
	defer mu.Unlock()
	var sawStart, sawEnd, sawText bool
	for _, ev := range events {
		if ev.Kind == EventActionStart && ev.ToolName == "Read" && strings.Contains(ev.Parameter, "note.txt") {
			sawStart = true
		}
		if ev.Kind == EventActionEnd && ev.ToolName == "Read" && ev.Body == "hello-claude" {
			sawEnd = true
		}
		if ev.Kind == EventText && ev.Body == "Read note.txt." {
			sawText = true
		}
	}
	if !sawStart || !sawEnd || !sawText {
		t.Fatalf("missing events: start=%v end=%v text=%v all=%+v", sawStart, sawEnd, sawText, events)
	}
}

func TestCodexAppServerHandshakeSteerAndServerRequest(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-codex")
	// Fake codex app-server that tests initialize, thread/start, turn/start,
	// server-initiated approval request, turn/steer with expectedTurnId, and turn/completed.
	code := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"userAgent":"codex-test"}}'
      ;;
    *'"method":"thread/start"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-42"}}}'
      ;;
    *'"method":"turn/start"'*)
      echo '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"trn-7"}}}'
      echo '{"jsonrpc":"2.0","method":"turn/started","params":{"turn":{"id":"trn-7"}}}'
      echo '{"jsonrpc":"2.0","id":99,"method":"item/commandExecution/requestApproval","params":{}}'
      echo '{"jsonrpc":"2.0","method":"item/started","params":{"item":{"id":"cmd-1","type":"commandExecution","command":"cat note.txt"}}}'
      ;;
    *'"id":99'*'"decision":"accept"'*)
      echo '{"jsonrpc":"2.0","method":"item/completed","params":{"item":{"id":"cmd-1","type":"commandExecution","command":"cat note.txt","aggregatedOutput":"hello-codex","status":"completed"}}}'
      ;;
    *'"method":"turn/steer"'*'"expectedTurnId":"trn-7"'*)
      echo '{"jsonrpc":"2.0","id":4,"result":{}}'
      echo '{"jsonrpc":"2.0","method":"item/completed","params":{"item":{"id":"msg-1","type":"agentMessage","text":"Codex handled steer"}}}'
      echo '{"jsonrpc":"2.0","method":"turn/completed","params":{"turn":{"id":"trn-7","status":"completed"}}}'
      ;;
  esac
done
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var events []NormalizedEvent
	toolDone := make(chan struct{})
	var once sync.Once

	h, err := NewCodex(script).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, func(ev NormalizedEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
		if ev.Kind == EventActionEnd {
			once.Do(func() { close(toolDone) })
		}
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	<-toolDone
	if err := h.Steer(context.Background(), "extra check"); err != nil {
		t.Fatalf("Steer: %v", err)
	}

	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if res.HarnessSessionID != "thr-42" || res.FinalText != "Codex handled steer" {
		t.Fatalf("unexpected codex result: %+v", res)
	}
}

func TestPiRPCSteerAndAgentSettled(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-pi")
	// Emits agent_end first (must NOT exit yet!), waits for steer, then emits agent_settled.
	code := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"type":"get_state"'*)
      echo '{"id":"req-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-sess-9"}}'
      ;;
    *'"type":"prompt"'*)
      echo '{"id":"req-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
      echo '{"type":"tool_execution_start","toolCallId":"tc-1","toolName":"read","args":{"path":"note.txt"}}'
      echo '{"type":"tool_execution_end","toolCallId":"tc-1","toolName":"read","result":{"content":[{"type":"text","text":"hello-pi"}]},"isError":false}'
      echo '{"type":"agent_end","willRetry":true}'
      ;;
    *'"type":"steer"'*)
      echo '{"id":"req-3","type":"response","command":"steer","success":true}'
      echo '{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"Pi settled after steer"}]}}'
      echo '{"type":"agent_settled","aborted":false}'
      ;;
  esac
done
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	toolDone := make(chan struct{})
	var once sync.Once
	h, err := NewPi(script).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, func(ev NormalizedEvent) {
		if ev.Kind == EventActionEnd && ev.Body == "hello-pi" {
			once.Do(func() { close(toolDone) })
		}
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	<-toolDone
	if err := h.Steer(context.Background(), "keep going"); err != nil {
		t.Fatalf("Steer: %v", err)
	}

	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if res.HarnessSessionID != "pi-sess-9" || res.FinalText != "Pi settled after steer" {
		t.Fatalf("unexpected pi result: %+v", res)
	}
}
