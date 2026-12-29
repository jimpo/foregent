package worker

import (
	"context"
	"encoding/base64"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jimpo/foregent/internal/protocol"
)

func initBareRepo(t *testing.T, dir string) string {
	t.Helper()
	bare := filepath.Join(dir, "remote.git")
	seed := filepath.Join(dir, "seed")
	runCmd(t, dir, "git", "init", "--bare", bare)
	runCmd(t, dir, "git", "init", "-b", "main", seed)
	runCmd(t, seed, "git", "config", "user.email", "test@foregent.dev")
	runCmd(t, seed, "git", "config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(seed, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runCmd(t, seed, "git", "add", ".")
	runCmd(t, seed, "git", "commit", "-m", "initial")
	runCmd(t, seed, "git", "remote", "add", "origin", bare)
	runCmd(t, seed, "git", "push", "-u", "origin", "main")
	return bare
}

func runCmd(t *testing.T, dir string, name string, args ...string) {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%s %v failed: %v\n%s", name, args, err, out)
	}
}

func TestGitManagerLifecycleAndFailedSetupRecovery(t *testing.T) {
	tmp := t.TempDir()
	bare := initBareRepo(t, tmp)
	workRoot := filepath.Join(tmp, "workroot")

	gm := NewGitManager(workRoot)
	gm.RepoURLFunc = func(slug string) string { return bare }

	// 1. Failing setup_cmd must remove the fresh worktree so next Turn retries.
	specFail := protocol.RepoSpec{
		Name:          "demo",
		GitHub:        "jimpo/demo",
		DefaultBranch: "main",
		MergePolicy:   "pr",
		SetupCmd:      "echo boom && exit 1",
	}
	if _, _, err := gm.EnsureWorktree(context.Background(), specFail, "JIM-1", "jim-1-feat", "main", false, "", ""); err == nil {
		t.Fatal("expected setup_cmd failure")
	}
	if _, err := os.Stat(gm.WorktreeDir("jimpo/demo", "JIM-1")); !os.IsNotExist(err) {
		t.Fatal("expected failed fresh worktree to be removed")
	}

	// 2. Next attempt with working setup_cmd succeeds (even though local branch already existed!).
	specOK := specFail
	specOK.SetupCmd = "touch .setup-ran"
	wt, fresh, err := gm.EnsureWorktree(context.Background(), specOK, "JIM-1", "jim-1-feat", "main", false, "", "")
	if err != nil {
		t.Fatalf("EnsureWorktree failed: %v", err)
	}
	if !fresh {
		t.Fatal("expected fresh setup")
	}
	if _, err := os.Stat(filepath.Join(wt, ".setup-ran")); err != nil {
		t.Fatalf("expected setup_cmd artifact: %v", err)
	}

	// 3. Reuse existing worktree when setupPreviouslyOK is true (no re-run of setup_cmd).
	_ = os.Remove(filepath.Join(wt, ".setup-ran"))
	wt2, fresh2, err := gm.EnsureWorktree(context.Background(), specOK, "JIM-1", "jim-1-feat", "main", true, "", "")
	if err != nil || wt2 != wt || fresh2 {
		t.Fatalf("expected reuse of existing worktree, got wt=%q fresh=%v err=%v", wt2, fresh2, err)
	}

	// 4. Cleanup removes worktree, runs teardown_cmd, and preserves local branch so recreation works.
	marker := filepath.Join(tmp, "teardown-ran")
	if err := gm.CleanupWorktree(context.Background(), "jimpo/demo", "JIM-1", "touch "+marker); err != nil {
		t.Fatalf("CleanupWorktree failed: %v", err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("expected teardown_cmd to run")
	}
	if _, err := os.Stat(wt); !os.IsNotExist(err) {
		t.Fatal("expected worktree directory to be removed")
	}
	// Recreating on the preserved local branch succeeds and injects per-Turn GitHub auth into setup_cmd.
	t.Setenv("GIT_CONFIG_COUNT", "")
	const ghTok = "ghs_setup_hook_tok"
	specWithToken := specOK
	specWithToken.SetupCmd = `test "$GITHUB_TOKEN" = "ghs_setup_hook_tok" && test "$GIT_TERMINAL_PROMPT" = "0" && printf "%s|%s|%s" "$GIT_CONFIG_COUNT" "$GIT_CONFIG_KEY_0" "$GIT_CONFIG_VALUE_0" > .setup-env`
	wt3, _, err := gm.EnsureWorktree(context.Background(), specWithToken, "JIM-1", "jim-1-feat", "main", false, ghTok, "")
	if err != nil {
		t.Fatalf("re-create worktree on preserved branch failed: %v", err)
	}
	gotEnv, err := os.ReadFile(filepath.Join(wt3, ".setup-env"))
	if err != nil {
		t.Fatalf("read .setup-env: %v", err)
	}
	wantHeader := "AUTHORIZATION: basic " + base64.StdEncoding.EncodeToString([]byte("x-access-token:"+ghTok))
	wantEnv := "1|http.https://github.com/.extraHeader|" + wantHeader
	if strings.TrimSpace(string(gotEnv)) != wantEnv {
		t.Fatalf("setup_cmd git auth env = %q, want %q", string(gotEnv), wantEnv)
	}
}

func TestSessionStoreStaleActiveTurnConversion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sessions.json")
	store, stale, err := LoadSessionStore(path)
	if err != nil || len(stale) != 0 {
		t.Fatalf("fresh load: stale=%v err=%v", stale, err)
	}
	if err := store.Upsert(protocol.SessionInfo{
		LinearSessionID: "sess-1",
		IssueKey:        "JIM-9",
		Repo:            "demo",
		Harness:         "agy",
		ActiveTurnID:    "turn-crash",
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate Worker restart.
	store2, unacked, err := LoadSessionStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(unacked) != 1 || unacked[0].TurnID != "turn-crash" || unacked[0].Status != protocol.StatusFailed || unacked[0].Seq != math.MaxInt64 {
		t.Fatalf("expected 1 failed unacked turn_done with Seq=MaxInt64, got %+v", unacked)
	}
	sess, ok := store2.Get("sess-1")
	if !ok || sess.ActiveTurnID != "" {
		t.Fatalf("expected ActiveTurnID cleared on disk, got %+v", sess)
	}
	if err := store2.AckTurnDone("turn-crash", math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	_, unackedAfter, err := LoadSessionStore(path)
	if err != nil || len(unackedAfter) != 0 {
		t.Fatalf("expected acked turn_done removed from disk, got %+v err=%v", unackedAfter, err)
	}
}
