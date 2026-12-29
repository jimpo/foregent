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

func TestACPFreshSessionToolDedupChunksAndRawLog(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-acp")
	seenArgsFile := filepath.Join(tmp, "seen-args.txt")
	code := `#!/bin/sh
printf '%s\n' "$*" > ` + seenArgsFile + `
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-sess-1"}}'
      ;;
    *'"method":"session/set_model"'*)
      echo '{"jsonrpc":"2.0","id":3,"result":{}}'
      ;;
    *'"method":"session/prompt"'*)
      # Ignore notifications from a foreign sessionId.
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"other-sess","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"FOREIGN"}}}}'
      # Thought chunks across two messageIds -> flushes first before starting second.
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"agent_thought_chunk","messageId":"th-1","content":{"type":"text","text":"Plan "}}}}'
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"agent_thought_chunk","messageId":"th-1","content":{"type":"text","text":"step 1"}}}}'
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"agent_thought_chunk","messageId":"th-2","content":{"type":"text","text":"Plan step 2"}}}}'
      # Tool call #1: nested ACP content output, duplicate in_progress + completed updates.
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"tool_call","toolCallId":"tc-1","name":"read_file","title":"Read note","kind":"read","status":"in_progress","rawInput":{"path":"note.txt"}}}}'
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"tool_call_update","toolCallId":"tc-1","status":"in_progress"}}}'
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"tool_call_update","toolCallId":"tc-1","status":"completed","content":[{"type":"content","content":{"type":"text","text":"nested-output"}}]}}}'
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"tool_call_update","toolCallId":"tc-1","status":"completed","content":[{"type":"content","content":{"type":"text","text":"dup-output"}}]}}}'
      # Tool call #2: flat content + rawOutput fallback.
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"tool_call","toolCallId":"tc-2","title":"Run check","status":"completed","args":{"cmd":"ls"},"content":[{"type":"text","text":"flat-output"}]}}}'
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"tool_call_update","toolCallId":"tc-3","name":"shell","status":"failed","rawOutput":{"error":"exit 2"}}}}'
      # Final message chunks.
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"agent_message_chunk","messageId":"msg-1","content":{"type":"text","text":"All "}}}}'
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"agent_message_chunk","messageId":"msg-1","content":{"type":"text","text":"done."}}}}'
      echo '{"jsonrpc":"2.0","id":4,"result":{"stopReason":"end_turn"}}'
      ;;
  esac
done
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	origArgs := []string{"acp", "--flag"}
	adapter := NewACP("agy", script, origArgs)
	origArgs[0] = "mutated"
	if adapter.Name() != "agy" {
		t.Fatalf("Name() = %q, want agy", adapter.Name())
	}

	var mu sync.Mutex
	var events []NormalizedEvent
	rawLog := filepath.Join(tmp, "raw.jsonl")
	h, err := adapter.Start(context.Background(), RunRequest{
		WorkDir:    tmp,
		Model:      "gemini-test",
		Prompt:     "check note",
		RawLogPath: rawLog,
	}, func(ev NormalizedEvent) {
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
	if res.HarnessSessionID != "acp-sess-1" || res.FinalText != "All done." || res.Interrupted {
		t.Fatalf("unexpected RunResult: %+v", res)
	}

	argsBytes, err := os.ReadFile(seenArgsFile)
	if err != nil || strings.TrimSpace(string(argsBytes)) != "acp --flag" {
		t.Fatalf("copied args mismatch: %q err=%v", string(argsBytes), err)
	}

	raw, err := os.ReadFile(rawLog)
	if err != nil || !strings.Contains(string(raw), `"stopReason":"end_turn"`) {
		t.Fatalf("raw JSONL log incomplete: err=%v", err)
	}

	mu.Lock()
	defer mu.Unlock()

	var thoughts, texts []string
	starts := map[string]int{}
	ends := map[string]NormalizedEvent{}
	endCounts := map[string]int{}
	for _, ev := range events {
		switch ev.Kind {
		case EventThought:
			thoughts = append(thoughts, ev.Body)
		case EventText:
			texts = append(texts, ev.Body)
		case EventActionStart:
			starts[ev.ToolCallID]++
		case EventActionEnd:
			ends[ev.ToolCallID] = ev
			endCounts[ev.ToolCallID]++
		}
	}

	if len(thoughts) != 2 || thoughts[0] != "Plan step 1" || thoughts[1] != "Plan step 2" {
		t.Fatalf("thoughts = %#v, want [Plan step 1, Plan step 2]", thoughts)
	}
	if len(texts) != 1 || texts[0] != "All done." {
		t.Fatalf("texts = %#v, want [All done.]", texts)
	}
	if starts["tc-1"] != 1 || endCounts["tc-1"] != 1 {
		t.Fatalf("expected deduplicated tc-1 start/end, got starts=%d ends=%d", starts["tc-1"], endCounts["tc-1"])
	}
	if ends["tc-1"].ToolName != "read_file" || !strings.Contains(ends["tc-1"].Parameter, "note.txt") || ends["tc-1"].Body != "nested-output" {
		t.Fatalf("unexpected tc-1 end event: %+v", ends["tc-1"])
	}
	if ends["tc-2"].ToolName != "Run check" || !strings.Contains(ends["tc-2"].Parameter, "ls") || ends["tc-2"].Body != "flat-output" {
		t.Fatalf("unexpected tc-2 end event: %+v", ends["tc-2"])
	}
	if ends["tc-3"].ToolName != "shell" || ends["tc-3"].Body != "exit 2" {
		t.Fatalf("unexpected tc-3 end event: %+v", ends["tc-3"])
	}
}

func TestACPResumeAndLoadReplaySuppression(t *testing.T) {
	t.Run("session/resume when sessionCapabilities.resume advertised", func(t *testing.T) {
		tmp := t.TempDir()
		script := filepath.Join(tmp, "fake-acp-resume")
		reqLog := filepath.Join(tmp, "reqs.jsonl")
		code := `#!/bin/sh
while IFS= read -r line; do
  printf '%s\n' "$line" >> ` + reqLog + `
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"sessionCapabilities":{"resume":{}}}}}'
      ;;
    *'"method":"session/resume"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"resumed-42"}}'
      ;;
    *'"method":"session/prompt"'*)
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"resumed-42","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Resumed reply"}}}}'
      echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      ;;
  esac
done
`
		if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
			t.Fatal(err)
		}
		h, err := NewACP("acp", script, nil).Start(context.Background(), RunRequest{
			WorkDir:         tmp,
			ResumeSessionID: "orig-42",
			Prompt:          "continue",
		}, nil)
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		res, err := h.Wait()
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if res.HarnessSessionID != "resumed-42" || res.FinalText != "Resumed reply" {
			t.Fatalf("unexpected result: %+v", res)
		}
		reqs, _ := os.ReadFile(reqLog)
		if !strings.Contains(string(reqs), `"method":"session/resume"`) || strings.Contains(string(reqs), `"method":"session/load"`) {
			t.Fatalf("expected session/resume without session/load, got:\n%s", reqs)
		}
	})

	t.Run("session/load suppresses replayed history updates", func(t *testing.T) {
		tmp := t.TempDir()
		script := filepath.Join(tmp, "fake-acp-load")
		code := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
      ;;
    *'"method":"session/load"'*)
      # Replayed history during session/load MUST be suppressed.
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"loaded-7","update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"REPLAYED-THOUGHT"}}}}'
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"loaded-7","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"REPLAYED-TEXT"}}}}'
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"loaded-7","update":{"sessionUpdate":"tool_call","toolCallId":"old-tc","name":"bash","status":"completed"}}}'
      echo '{"jsonrpc":"2.0","id":2,"result":{}}'
      ;;
    *'"method":"session/prompt"'*)
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"loaded-7","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Live reply"}}}}'
      echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      ;;
  esac
done
`
		if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
			t.Fatal(err)
		}

		var mu sync.Mutex
		var events []NormalizedEvent
		h, err := NewACP("acp", script, nil).Start(context.Background(), RunRequest{
			WorkDir:         tmp,
			ResumeSessionID: "loaded-7",
			Prompt:          "next",
		}, func(ev NormalizedEvent) {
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
		if res.HarnessSessionID != "loaded-7" || res.FinalText != "Live reply" {
			t.Fatalf("unexpected result: %+v", res)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(events) != 1 || events[0].Kind != EventText || events[0].Body != "Live reply" {
			t.Fatalf("expected only Live reply event, got %+v", events)
		}
	})
}

func TestACPSteerConcurrentStrictRejectionAndPostExit(t *testing.T) {
	t.Run("concurrent prompt resolves prompt 1 early then prompt 2 completes", func(t *testing.T) {
		tmp := t.TempDir()
		script := filepath.Join(tmp, "fake-acp-steer-ok")
		code := `#!/bin/sh
prompt_count=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"steer-sess"}}'
      ;;
    *'"method":"session/prompt"'*)
      prompt_count=$((prompt_count + 1))
      if [ "$prompt_count" -eq 1 ]; then
        echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"steer-sess","update":{"sessionUpdate":"tool_call","toolCallId":"tc-steer","name":"wait","status":"in_progress"}}}'
      else
        # Prompt #1 resolves early cleanly while steered prompt #2 continues running.
        echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"steer-sess","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"First part"}}}}'
        echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
        sleep 0.25
        echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"steer-sess","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Steered final"}}}}'
        echo '{"jsonrpc":"2.0","id":4,"result":{"stopReason":"end_turn"}}'
      fi
      ;;
  esac
done
`
		if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
			t.Fatal(err)
		}

		toolStarted := make(chan struct{})
		var once sync.Once
		h, err := NewACP("acp", script, nil).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, func(ev NormalizedEvent) {
			if ev.Kind == EventActionStart {
				once.Do(func() { close(toolStarted) })
			}
		})
		if err != nil {
			t.Fatalf("Start: %v", err)
		}

		<-toolStarted
		if err := h.Steer(context.Background(), "steer now"); err != nil {
			t.Fatalf("Steer: %v", err)
		}
		res, err := h.Wait()
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if res.FinalText != "Steered final" {
			t.Fatalf("FinalText = %q, want Steered final", res.FinalText)
		}
		if err := h.Steer(context.Background(), "after exit"); err == nil {
			t.Fatal("expected Steer after exit to fail")
		}
	})

	t.Run("strict server rejects concurrent steer with -32600 while prompt 1 succeeds", func(t *testing.T) {
		tmp := t.TempDir()
		script := filepath.Join(tmp, "fake-acp-steer-reject")
		code := `#!/bin/sh
prompt_count=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"strict-sess"}}'
      ;;
    *'"method":"session/prompt"'*)
      prompt_count=$((prompt_count + 1))
      if [ "$prompt_count" -eq 1 ]; then
        echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"strict-sess","update":{"sessionUpdate":"tool_call","toolCallId":"tc-strict","name":"bash","status":"in_progress"}}}'
      else
        echo '{"jsonrpc":"2.0","id":4,"error":{"code":-32600,"message":"prompt already active"}}'
        echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"strict-sess","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Prompt 1 survived"}}}}'
        echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      fi
      ;;
  esac
done
`
		if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
			t.Fatal(err)
		}

		toolStarted := make(chan struct{})
		var once sync.Once
		h, err := NewACP("acp", script, nil).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, func(ev NormalizedEvent) {
			if ev.Kind == EventActionStart {
				once.Do(func() { close(toolStarted) })
			}
		})
		if err != nil {
			t.Fatalf("Start: %v", err)
		}

		<-toolStarted
		ah := h.(*acpHandle)
		ah.mu.Lock()
		ah.steerAckWindow = 2 * time.Second
		ah.mu.Unlock()
		err = h.Steer(context.Background(), "rejected steer")
		if err == nil || !strings.Contains(err.Error(), "prompt already active") {
			t.Fatalf("expected Steer rejection error, got %v", err)
		}
		res, err := h.Wait()
		if err != nil {
			t.Fatalf("Wait after rejected steer: %v", err)
		}
		if res.FinalText != "Prompt 1 survived" {
			t.Fatalf("FinalText = %q, want Prompt 1 survived", res.FinalText)
		}
	})
}

func TestACPPermissionAutoApprovalAndUnknownServerRequest(t *testing.T) {
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fake-acp-perm")
	repliesLog := filepath.Join(tmp, "replies.jsonl")
	code := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"perm-sess"}}'
      ;;
    *'"method":"session/prompt"'*)
      echo '{"jsonrpc":"2.0","id":91,"method":"session/request_permission","params":{"options":[{"optionId":"opt-once","kind":"allow_once"},{"optionId":"opt-always","kind":"allow_always"}]}}'
      ;;
    *'"id":91'*)
      printf '%s\n' "$line" >> ` + repliesLog + `
      echo '{"jsonrpc":"2.0","id":92,"method":"session/request_permission","params":{"options":[{"optionId":"opt-only-once","kind":"allow_once"}]}}'
      ;;
    *'"id":92'*)
      printf '%s\n' "$line" >> ` + repliesLog + `
      echo '{"jsonrpc":"2.0","id":93,"method":"custom/unknown","params":{}}'
      ;;
    *'"id":93'*)
      printf '%s\n' "$line" >> ` + repliesLog + `
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"perm-sess","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Approved"}}}}'
      echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      ;;
  esac
done
`
	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatal(err)
	}

	h, err := NewACP("acp", script, nil).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, nil)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	res, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if res.FinalText != "Approved" {
		t.Fatalf("FinalText = %q, want Approved", res.FinalText)
	}
	repliesBytes, err := os.ReadFile(repliesLog)
	if err != nil {
		t.Fatal(err)
	}
	replies := string(repliesBytes)
	if !strings.Contains(replies, `"optionId":"opt-always"`) {
		t.Fatalf("expected allow_always preference, got:\n%s", replies)
	}
	if !strings.Contains(replies, `"optionId":"opt-only-once"`) {
		t.Fatalf("expected allow_once fallback, got:\n%s", replies)
	}
	if !strings.Contains(replies, `-32601`) {
		t.Fatalf("expected -32601 error for unknown server request, got:\n%s", replies)
	}
}

func TestACPLateSteerRejectionAndRejectOnlyPermission(t *testing.T) {
	t.Run("late steer rejection after ack window emits EventError while prompt 1 completes", func(t *testing.T) {
		tmp := t.TempDir()
		script := filepath.Join(tmp, "fake-acp-late-reject")
		trigger := filepath.Join(tmp, "emit-late-error")
		code := `#!/bin/sh
prompt_count=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"late-sess"}}'
      ;;
    *'"method":"session/prompt"'*)
      prompt_count=$((prompt_count + 1))
      if [ "$prompt_count" -eq 1 ]; then
        echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"late-sess","update":{"sessionUpdate":"tool_call","toolCallId":"tc-late","name":"bash","status":"in_progress"}}}'
      else
        while [ ! -f ` + trigger + ` ]; do
          sleep 0.01
        done
        echo '{"jsonrpc":"2.0","id":4,"error":{"code":-32600,"message":"late steer rejected"}}'
        echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"late-sess","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Prompt 1 finished"}}}}'
        echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      fi
      ;;
  esac
done
`
		if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
			t.Fatal(err)
		}

		toolStarted := make(chan struct{})
		var once sync.Once
		var mu sync.Mutex
		var events []NormalizedEvent
		h, err := NewACP("acp", script, nil).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, func(ev NormalizedEvent) {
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
		ah := h.(*acpHandle)
		ah.mu.Lock()
		ah.steerAckWindow = 20 * time.Millisecond
		ah.mu.Unlock()

		if err := h.Steer(context.Background(), "late steer"); err != nil {
			t.Fatalf("expected Steer to return nil past ack window, got %v", err)
		}
		if err := os.WriteFile(trigger, []byte("go\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		res, err := h.Wait()
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if res.FinalText != "Prompt 1 finished" {
			t.Fatalf("FinalText = %q, want Prompt 1 finished", res.FinalText)
		}

		mu.Lock()
		defer mu.Unlock()
		var errEvents []string
		for _, ev := range events {
			if ev.Kind == EventError {
				errEvents = append(errEvents, ev.Body)
			}
		}
		if len(errEvents) != 1 || !strings.Contains(errEvents[0], "late steer rejected") {
			t.Fatalf("expected 1 EventError with late steer rejected, got %#v (all events: %+v)", errEvents, events)
		}
	})

	t.Run("reject-only permission cancels and preserves large integer request ID", func(t *testing.T) {
		tmp := t.TempDir()
		script := filepath.Join(tmp, "fake-acp-reject-perm")
		repliesLog := filepath.Join(tmp, "replies.jsonl")
		code := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"rej-perm-sess"}}'
      ;;
    *'"method":"session/prompt"'*)
      echo '{"jsonrpc":"2.0","id":9007199254740993,"method":"session/request_permission","params":{"options":[{"optionId":"opt-rej-once","kind":"reject_once"},{"optionId":"opt-rej-always","kind":"reject_always"}]}}'
      ;;
    *'"id":9007199254740993'*)
      printf '%s\n' "$line" >> ` + repliesLog + `
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"rej-perm-sess","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Cancelled perm"}}}}'
      echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      ;;
  esac
done
`
		if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
			t.Fatal(err)
		}

		h, err := NewACP("acp", script, nil).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, nil)
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		res, err := h.Wait()
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if res.FinalText != "Cancelled perm" {
			t.Fatalf("FinalText = %q, want Cancelled perm", res.FinalText)
		}
		repliesBytes, err := os.ReadFile(repliesLog)
		if err != nil {
			t.Fatal(err)
		}
		replies := string(repliesBytes)
		if !strings.Contains(replies, `"id":9007199254740993`) {
			t.Fatalf("expected large integer ID 9007199254740993 preserved, got:\n%s", replies)
		}
		if !strings.Contains(replies, `"outcome":{"outcome":"cancelled"}`) {
			t.Fatalf("expected cancelled outcome when only reject options exist, got:\n%s", replies)
		}
		if strings.Contains(replies, "opt-rej") {
			t.Fatalf("expected reject option never selected, got:\n%s", replies)
		}
	})
}

func TestACPStopSendsCancelAndInterruptsHungProcess(t *testing.T) {
	t.Run("Stop sends session/cancel and exits cleanly", func(t *testing.T) {
		tmp := t.TempDir()
		script := filepath.Join(tmp, "fake-acp-cancel")
		cancelSeen := filepath.Join(tmp, "cancel-seen")
		code := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"cancel-sess"}}'
      ;;
    *'"method":"session/cancel"'*)
      printf '%s\n' "$line" > ` + cancelSeen + `
      echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"cancelled"}}'
      exit 0
      ;;
  esac
done
`
		if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
			t.Fatal(err)
		}

		h, err := NewACP("acp", script, nil).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "wait"}, nil)
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		if err := h.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		res, err := h.Wait()
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if !res.Interrupted {
			t.Fatal("expected Interrupted=true")
		}
		data, err := os.ReadFile(cancelSeen)
		if err != nil || !strings.Contains(string(data), `"sessionId":"cancel-sess"`) {
			t.Fatalf("expected session/cancel notification, got %q err=%v", string(data), err)
		}
	})

	t.Run("Stop interrupts hung process group quickly", func(t *testing.T) {
		tmp := t.TempDir()
		script := filepath.Join(tmp, "fake-acp-hung")
		code := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"hung-sess"}}'
      ;;
    *'"method":"session/prompt"'*)
      sleep 30
      ;;
  esac
done
`
		if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
			t.Fatal(err)
		}

		h, err := NewACP("acp", script, nil).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "hang"}, nil)
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		start := time.Now()
		if err := h.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		res, err := h.Wait()
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if !res.Interrupted {
			t.Fatal("expected Interrupted=true")
		}
		if time.Since(start) > 3*time.Second {
			t.Fatalf("Stop took too long: %v", time.Since(start))
		}
	})
}

func TestACPFailureCases(t *testing.T) {
	cases := []struct {
		name     string
		promptOp string
		wantErr  string
	}{
		{
			name:     "missing prompt response on early exit",
			promptOp: `exit 0`,
			wantErr:  "exited with 1 unfinished prompt(s)",
		},
		{
			name:     "json-rpc error on prompt",
			promptOp: `echo '{"jsonrpc":"2.0","id":3,"error":{"code":-32000,"message":"model overloaded"}}'`,
			wantErr:  "model overloaded",
		},
		{
			name:     "empty stopReason",
			promptOp: `echo '{"jsonrpc":"2.0","id":3,"result":{}}'`,
			wantErr:  "missing stopReason",
		},
		{
			name:     "invalid stopReason",
			promptOp: `echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"bogus"}}'`,
			wantErr:  "unknown stopReason",
		},
		{
			name:     "refusal stopReason",
			promptOp: `echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"refusal"}}'`,
			wantErr:  "refused",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			script := filepath.Join(tmp, "fake-acp-fail")
			code := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"fail-sess"}}'
      ;;
    *'"method":"session/prompt"'*)
      ` + tc.promptOp + `
      ;;
  esac
done
`
			if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
				t.Fatal(err)
			}

			h, err := NewACP("acp", script, nil).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, nil)
			if err != nil {
				t.Fatalf("Start: %v", err)
			}
			_, err = h.Wait()
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestACPOrphanedChildAndExitGraceKill(t *testing.T) {
	t.Run("orphaned child holding stdout does not hang Wait", func(t *testing.T) {
		tmp := t.TempDir()
		script := filepath.Join(tmp, "fake-acp-orphan")
		code := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"orphan-sess"}}'
      ;;
    *'"method":"session/prompt"'*)
      sleep 30 &
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"orphan-sess","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"done-before-orphan"}}}}'
      echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      exit 0
      ;;
  esac
done
`
		if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
			t.Fatal(err)
		}

		start := time.Now()
		h, err := NewACP("acp", script, nil).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, nil)
		if err != nil {
			t.Fatalf("Start: %v", err)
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
	})

	t.Run("exit grace kill after clean end_turn still succeeds", func(t *testing.T) {
		tmp := t.TempDir()
		script := filepath.Join(tmp, "fake-acp-grace")
		code := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"grace-sess"}}'
      ;;
    *'"method":"session/prompt"'*)
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"grace-sess","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"ok-grace"}}}}'
      echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      sleep 30
      ;;
  esac
done
`
		if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
			t.Fatal(err)
		}

		h, err := NewACP("acp", script, nil).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, nil)
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		ah := h.(*acpHandle)
		ah.proc.mu.Lock()
		ah.proc.exitGrace = 150 * time.Millisecond
		ah.proc.mu.Unlock()

		res, err := h.Wait()
		if err != nil || res.FinalText != "ok-grace" {
			t.Fatalf("expected clean success after grace kill, got res=%+v err=%v", res, err)
		}
	})
}

func TestACPSteerZeroAckWindowExactlyOneRejectionSignal(t *testing.T) {
	if got := (&ACP{}).Name(); got != "acp" {
		t.Fatalf("zero-value Name() = %q, want acp", got)
	}

	for i := 0; i < 10; i++ {
		tmp := t.TempDir()
		script := filepath.Join(tmp, "fake-acp-zero-ack")
		code := `#!/bin/sh
prompt_count=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"zero-ack-sess"}}'
      ;;
    *'"method":"session/prompt"'*)
      prompt_count=$((prompt_count + 1))
      if [ "$prompt_count" -eq 1 ]; then
        echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"zero-ack-sess","update":{"sessionUpdate":"tool_call","toolCallId":"tc-zero","name":"bash","status":"in_progress"}}}'
      else
        echo '{"jsonrpc":"2.0","id":4,"error":{"code":-32600,"message":"prompt already active"}}'
        echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"zero-ack-sess","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Prompt 1 ok"}}}}'
        echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      fi
      ;;
  esac
done
`
		if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
			t.Fatal(err)
		}

		toolStarted := make(chan struct{})
		var once sync.Once
		var mu sync.Mutex
		var events []NormalizedEvent
		h, err := NewACP("", script, nil).Start(context.Background(), RunRequest{WorkDir: tmp, Prompt: "go"}, func(ev NormalizedEvent) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
			if ev.Kind == EventActionStart {
				once.Do(func() { close(toolStarted) })
			}
		})
		if err != nil {
			t.Fatalf("iter %d: Start: %v", i, err)
		}

		<-toolStarted
		ah := h.(*acpHandle)
		ah.mu.Lock()
		ah.steerAckWindow = 0
		ah.mu.Unlock()

		steerErr := h.Steer(context.Background(), "rejected steer")
		if steerErr != nil && !strings.Contains(steerErr.Error(), "prompt already active") {
			t.Fatalf("iter %d: unexpected Steer error: %v", i, steerErr)
		}

		res, err := h.Wait()
		if err != nil {
			t.Fatalf("iter %d: Wait: %v", i, err)
		}
		if res.FinalText != "Prompt 1 ok" {
			t.Fatalf("iter %d: FinalText = %q, want Prompt 1 ok", i, res.FinalText)
		}

		mu.Lock()
		var errEvents []string
		for _, ev := range events {
			if ev.Kind == EventError {
				errEvents = append(errEvents, ev.Body)
			}
		}
		mu.Unlock()

		if len(errEvents) > 1 {
			t.Fatalf("iter %d: expected at most 1 EventError, got %#v", i, errEvents)
		}
		sawEventError := len(errEvents) == 1
		if sawEventError && !strings.Contains(errEvents[0], "prompt already active") {
			t.Fatalf("iter %d: unexpected EventError %q", i, errEvents[0])
		}
		if (steerErr != nil) == sawEventError {
			t.Fatalf("iter %d: expected exactly one rejection signal (steerErr=%v, sawEventError=%v, errEvents=%#v)", i, steerErr, sawEventError, errEvents)
		}
	}
}
