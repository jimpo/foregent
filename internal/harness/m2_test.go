package harness

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestClaudeCombinedSteerSingleResultAndToolEvents(t *testing.T) {
	// Simulates real Claude 2.1.358 folding a mid-tool steer into the active Turn
	// and emitting ONE result for two stdin user messages.
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-claude")
	code := `#!/bin/sh
echo '{"type":"system","subtype":"init","session_id":"claude-sess-1"}'
IFS= read -r first
echo '{"type":"assistant","session_id":"claude-sess-1","message":{"role":"assistant","content":[{"type":"tool_use","id":"tu-1","name":"Read","input":{"file_path":"note.txt"}}]}}'
IFS= read -r steer
echo '{"type":"user","session_id":"claude-sess-1","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu-1","content":"hello-claude"}]}}'
echo '{"type":"assistant","session_id":"claude-sess-1","message":{"role":"assistant","content":[{"type":"text","text":"Handled both prompt and steer."}]}}'
echo '{"type":"result","subtype":"success","is_error":false,"session_id":"claude-sess-1","result":"combined-result"}'
# Wait for stdin EOF like real claude --input-format stream-json does.
cat >/dev/null
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var events []NormalizedEvent
	toolStarted := make(chan struct{})
	var once sync.Once

	h, err := NewClaude(script).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, func(ev NormalizedEvent) {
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
	if err := h.Steer(context.Background(), "follow up"); err != nil {
		t.Fatalf("Steer: %v", err)
	}
	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if res.HarnessSessionID != "claude-sess-1" || res.FinalText != "combined-result" {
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
		if ev.Kind == EventText && ev.Body == "Handled both prompt and steer." {
			sawText = true
		}
	}
	if !sawStart || !sawEnd || !sawText {
		t.Fatalf("missing events: start=%v end=%v text=%v all=%+v", sawStart, sawEnd, sawText, events)
	}
}

func TestClaudeErrorsArrayDecoded(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-claude-err")
	code := `#!/bin/sh
IFS= read -r first
echo '{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["No conversation found with session ID bad-id"]}'
exit 1
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}
	h, err := NewClaude(script).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "hi"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Wait()
	if err == nil || !strings.Contains(err.Error(), "No conversation found") {
		t.Fatalf("expected decoded errors array message, got %v", err)
	}
}

func TestCodexSubagentThreadIsolationFileChangeObjectAndServerRequests(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-codex")
	// Tests:
	// 1. Subagent child thread notifications (threadId=thr-child) MUST NOT terminate parent turn or overwrite finalText.
	// 2. Object-typed changes[].kind ({"type":"update"}) decodes into FileChange events.
	// 3. Unsupported server request receives JSON-RPC -32601 error.
	// 4. Reasoning summary emits EventThought.
	code := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"userAgent":"codex-test"}}'
      ;;
    *'"method":"thread/start"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"thread":{"id":"thr-parent"}}}'
      ;;
    *'"method":"turn/start"'*)
      echo '{"jsonrpc":"2.0","id":3,"result":{"turn":{"id":"trn-parent"}}}'
      echo '{"jsonrpc":"2.0","method":"turn/started","params":{"threadId":"thr-parent","turn":{"id":"trn-parent"}}}'
      # Child subagent thread runs and finishes first — MUST be ignored!
      echo '{"jsonrpc":"2.0","method":"turn/started","params":{"threadId":"thr-child","turn":{"id":"trn-child"}}}'
      echo '{"jsonrpc":"2.0","method":"item/completed","params":{"threadId":"thr-child","item":{"id":"cm1","type":"agentMessage","text":"CHILD-FINAL"}}}'
      echo '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-child","turn":{"id":"trn-child","status":"completed"}}}'
      # Unsupported server request must get -32601.
      echo '{"jsonrpc":"2.0","id":77,"method":"item/tool/call","params":{}}'
      ;;
    *'-32601'*'"id":77'*)
      echo '{"jsonrpc":"2.0","method":"item/completed","params":{"threadId":"thr-parent","item":{"id":"r1","type":"reasoning","summary":["Checked files"]}}}'
      echo '{"jsonrpc":"2.0","method":"item/completed","params":{"threadId":"thr-parent","item":{"id":"fc1","type":"fileChange","status":"completed","changes":[{"path":"main.go","kind":{"type":"update","move_path":null}}]}}}'
      echo '{"jsonrpc":"2.0","method":"item/completed","params":{"threadId":"thr-parent","item":{"id":"pm1","type":"agentMessage","text":"PARENT-FINAL"}}}'
      echo '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thr-parent","turn":{"id":"trn-parent","status":"completed"}}}'
      ;;
  esac
done
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var events []NormalizedEvent
	h, err := NewCodex(script).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, func(ev NormalizedEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if res.HarnessSessionID != "thr-parent" || res.FinalText != "PARENT-FINAL" {
		t.Fatalf("unexpected codex result (child leaked?): %+v", res)
	}

	mu.Lock()
	defer mu.Unlock()
	var sawFileChange, sawThought bool
	for _, ev := range events {
		if ev.Kind == EventActionEnd && ev.ToolName == "FileChange" && strings.Contains(ev.Parameter, "update main.go") {
			sawFileChange = true
		}
		if ev.Kind == EventThought && ev.Body == "Checked files" {
			sawThought = true
		}
	}
	if !sawFileChange || !sawThought {
		t.Fatalf("missing codex events: fileChange=%v thought=%v all=%+v", sawFileChange, sawThought, events)
	}
}

func TestPiRetryClearsErrorCancelsExtensionUIAndRejectsLateSteer(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-pi")
	// Tests:
	// 1. extension_ui_request ("confirm") gets cancelled response and does not hang.
	// 2. message_end with stopReason="error" followed by retry with stopReason="stop" succeeds!
	// 3. steer response arriving AFTER agent_settled returns errSteerClosed.
	code := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"type":"get_state"'*)
      echo '{"id":"req-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-sess-9"}}'
      ;;
    *'"type":"prompt"'*)
      echo '{"id":"req-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
      echo '{"type":"extension_ui_request","id":"ui-1","method":"confirm","title":"Allow?"}'
      ;;
    *'"cancelled":true'*'"id":"ui-1"'*'"type":"extension_ui_response"'*)
      echo '{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"529 overloaded","content":[]}}'
      echo '{"type":"agent_end","willRetry":true}'
      echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"Recovered after retry"}]}}'
      echo '{"type":"agent_settled","aborted":false}'
      ;;
  esac
done
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	h, err := NewPi(script).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, nil)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait should succeed after retry clears lastErr, got err=%v", err)
	}
	if res.HarnessSessionID != "pi-sess-9" || res.FinalText != "Recovered after retry" {
		t.Fatalf("unexpected pi result: %+v", res)
	}
	if err := h.Steer(context.Background(), "late steer"); err == nil {
		t.Fatal("expected late steer after settled to fail")
	}
}

func TestPiStartupErrorPreservesStderr(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-pi-bad-sess")
	code := `#!/bin/sh
echo "No session found matching bad-id" >&2
exit 1
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}
	_, err := NewPi(script).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go", ResumeSessionID: "bad-id"}, nil)
	if err == nil || !strings.Contains(err.Error(), "No session found matching bad-id") {
		t.Fatalf("expected stderr preserved in startup error, got %v", err)
	}
}
