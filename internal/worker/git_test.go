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

func initBareRepoWithSeed(t *testing.T, dir string) (bare, seed string) {
	t.Helper()
	bare = initBareRepo(t, dir)
	return bare, filepath.Join(dir, "seed")
}

func writeFakePrek(t *testing.T, dir, body string) string {
	t.Helper()
	path := filepath.Join(dir, "fake-prek")
	if err := os.WriteFile(path, []byte("#!/bin/sh\nset -eu\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestGitManagerPrekHooksInstalledWhenAddedToMain(t *testing.T) {
	tmp := t.TempDir()
	bare, seed := initBareRepoWithSeed(t, tmp)
	workRoot := filepath.Join(tmp, "workroot")
	invocations := filepath.Join(tmp, "prek-invocations.log")

	fakePrek := writeFakePrek(t, tmp, `
printf "%s|%s\n" "$PWD" "$*" >> "`+invocations+`"
mkdir -p .git/hooks
printf "#!/bin/sh\nexit 0\n" > .git/hooks/pre-commit
chmod +x .git/hooks/pre-commit
`)

	gm := NewGitManager(workRoot)
	gm.RepoURLFunc = func(slug string) string { return bare }
	gm.PrekBin = fakePrek

	spec := protocol.RepoSpec{
		Name:          "demo",
		GitHub:        "jimpo/demo",
		DefaultBranch: "main",
		MergePolicy:   "pr",
	}

	// 1. Initial clone has no prek config: prek must not run.
	if _, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-1", "jim-1", "main", false, "", ""); err != nil {
		t.Fatalf("EnsureWorktree JIM-1: %v", err)
	}
	if _, err := os.Stat(invocations); !os.IsNotExist(err) {
		t.Fatalf("expected prek not to run without config, stat err=%v", err)
	}

	// 2. Push prek.toml to main on origin.
	if err := os.WriteFile(filepath.Join(seed, "prek.toml"), []byte("[[repos]]\nrepo = \"builtin\"\nhooks = [{ id = \"trailing-whitespace\" }]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runCmd(t, seed, "git", "add", "prek.toml")
	runCmd(t, seed, "git", "commit", "-m", "add prek.toml")
	runCmd(t, seed, "git", "push", "origin", "main")

	// 3. Next EnsureWorktree syncs main and installs prek hooks once.
	if _, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-2", "jim-2", "main", false, "", ""); err != nil {
		t.Fatalf("EnsureWorktree JIM-2: %v", err)
	}
	raw, err := os.ReadFile(invocations)
	if err != nil {
		t.Fatalf("expected prek to run after prek.toml added to main: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	wantLine := gm.MainRepoDir("jimpo/demo") + "|install --allow-missing-config"
	if len(lines) != 1 || lines[0] != wantLine {
		t.Fatalf("prek invocations = %q, want [%q]", lines, wantLine)
	}

	// 4. Subsequent EnsureWorktree sees installed hook and does not re-run prek.
	if _, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-3", "jim-3", "main", false, "", ""); err != nil {
		t.Fatalf("EnsureWorktree JIM-3: %v", err)
	}
	raw2, err := os.ReadFile(invocations)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(raw2)) != wantLine {
		t.Fatalf("expected prek not to re-run once hooks exist, got %q", string(raw2))
	}
}

func TestGitManagerPrekConfigFileVariantsAndConfigHooks(t *testing.T) {
	for _, cfgFile := range []string{"prek.toml", ".pre-commit-config.yaml", ".pre-commit-config.yml"} {
		t.Run(cfgFile, func(t *testing.T) {
			tmp := t.TempDir()
			bare, seed := initBareRepoWithSeed(t, tmp)
			if err := os.WriteFile(filepath.Join(seed, cfgFile), []byte("# config\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			runCmd(t, seed, "git", "add", cfgFile)
			runCmd(t, seed, "git", "commit", "-m", "add "+cfgFile)
			runCmd(t, seed, "git", "push", "origin", "main")

			invocations := filepath.Join(tmp, "prek.log")
			// Simulate Git 2.54+ config-based hook registration (no .git/hooks/ files).
			fakePrek := writeFakePrek(t, tmp, `
echo "$*" >> "`+invocations+`"
git config --local --add prek.managedhook pre-commit
git config --local hook.prek-managed-pre-commit.event pre-commit
git config --local hook.prek-managed-pre-commit.command true
`)

			gm := NewGitManager(filepath.Join(tmp, "workroot"))
			gm.RepoURLFunc = func(slug string) string { return bare }
			gm.PrekBin = fakePrek

			spec := protocol.RepoSpec{Name: "demo", GitHub: "jimpo/demo", DefaultBranch: "main", MergePolicy: "pr"}
			if _, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-1", "jim-1", "main", false, "", ""); err != nil {
				t.Fatalf("EnsureWorktree JIM-1: %v", err)
			}
			if _, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-2", "jim-2", "main", false, "", ""); err != nil {
				t.Fatalf("EnsureWorktree JIM-2: %v", err)
			}
			raw, err := os.ReadFile(invocations)
			if err != nil {
				t.Fatalf("expected prek to run for %s: %v", cfgFile, err)
			}
			if got := strings.TrimSpace(string(raw)); got != "install --allow-missing-config" {
				t.Fatalf("expected single 'install --allow-missing-config' invocation for %s, got %q", cfgFile, got)
			}
		})
	}
}

func TestGitManagerPrekSkipsWhenUnavailableOrHooksAlreadyPresent(t *testing.T) {
	setupRepoWithPrekToml := func(t *testing.T) (tmp, bare string) {
		t.Helper()
		tmp = t.TempDir()
		var seed string
		bare, seed = initBareRepoWithSeed(t, tmp)
		if err := os.WriteFile(filepath.Join(seed, "prek.toml"), []byte("[[repos]]\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		runCmd(t, seed, "git", "add", "prek.toml")
		runCmd(t, seed, "git", "commit", "-m", "add prek.toml")
		runCmd(t, seed, "git", "push", "origin", "main")
		return tmp, bare
	}

	spec := protocol.RepoSpec{Name: "demo", GitHub: "jimpo/demo", DefaultBranch: "main", MergePolicy: "pr"}

	t.Run("missing_prek_binary", func(t *testing.T) {
		tmp, bare := setupRepoWithPrekToml(t)
		gm := NewGitManager(filepath.Join(tmp, "workroot"))
		gm.RepoURLFunc = func(slug string) string { return bare }
		gm.PrekBin = "prek-definitely-missing-binary-for-test"

		if _, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-1", "jim-1", "main", false, "", ""); err != nil {
			t.Fatalf("EnsureWorktree should succeed when prek is unavailable: %v", err)
		}
	})

	t.Run("existing_legacy_hook", func(t *testing.T) {
		tmp, bare := setupRepoWithPrekToml(t)
		workRoot := filepath.Join(tmp, "workroot")
		gm := NewGitManager(workRoot)
		gm.RepoURLFunc = func(slug string) string { return bare }
		// Pre-clone mainDir and plant an executable custom hook before EnsureWorktree.
		mainDir := gm.MainRepoDir(spec.GitHub)
		if err := os.MkdirAll(filepath.Dir(mainDir), 0o755); err != nil {
			t.Fatal(err)
		}
		runCmd(t, filepath.Dir(mainDir), "git", "clone", bare, mainDir)
		hookPath := filepath.Join(mainDir, ".git", "hooks", "pre-push")
		if err := os.WriteFile(hookPath, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatal(err)
		}

		marker := filepath.Join(tmp, "ran")
		gm.PrekBin = writeFakePrek(t, tmp, `touch "`+marker+`"`)
		if _, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-1", "jim-1", "main", false, "", ""); err != nil {
			t.Fatalf("EnsureWorktree: %v", err)
		}
		if _, err := os.Stat(marker); !os.IsNotExist(err) {
			t.Fatal("expected prek not to run when .git/hooks/pre-push already exists")
		}
	})

	t.Run("existing_core_hooks_path", func(t *testing.T) {
		tmp, bare := setupRepoWithPrekToml(t)
		workRoot := filepath.Join(tmp, "workroot")
		gm := NewGitManager(workRoot)
		gm.RepoURLFunc = func(slug string) string { return bare }
		mainDir := gm.MainRepoDir(spec.GitHub)
		if err := os.MkdirAll(filepath.Dir(mainDir), 0o755); err != nil {
			t.Fatal(err)
		}
		runCmd(t, filepath.Dir(mainDir), "git", "clone", bare, mainDir)
		runCmd(t, mainDir, "git", "config", "--local", "core.hooksPath", ".githooks")

		marker := filepath.Join(tmp, "ran")
		gm.PrekBin = writeFakePrek(t, tmp, `touch "`+marker+`"`)
		if _, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-1", "jim-1", "main", false, "", ""); err != nil {
			t.Fatalf("EnsureWorktree: %v", err)
		}
		if _, err := os.Stat(marker); !os.IsNotExist(err) {
			t.Fatal("expected prek not to run when core.hooksPath is configured")
		}
	})

	t.Run("existing_git_config_hook", func(t *testing.T) {
		tmp, bare := setupRepoWithPrekToml(t)
		workRoot := filepath.Join(tmp, "workroot")
		gm := NewGitManager(workRoot)
		gm.RepoURLFunc = func(slug string) string { return bare }
		mainDir := gm.MainRepoDir(spec.GitHub)
		if err := os.MkdirAll(filepath.Dir(mainDir), 0o755); err != nil {
			t.Fatal(err)
		}
		runCmd(t, filepath.Dir(mainDir), "git", "clone", bare, mainDir)
		runCmd(t, mainDir, "git", "config", "--local", "hook.custom.event", "pre-commit")
		runCmd(t, mainDir, "git", "config", "--local", "hook.custom.command", "true")

		marker := filepath.Join(tmp, "ran")
		gm.PrekBin = writeFakePrek(t, tmp, `touch "`+marker+`"`)
		if _, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-1", "jim-1", "main", false, "", ""); err != nil {
			t.Fatalf("EnsureWorktree: %v", err)
		}
		if _, err := os.Stat(marker); !os.IsNotExist(err) {
			t.Fatal("expected prek not to run when hook.<name>.event is configured")
		}
	})

	t.Run("prek_install_failure_non_fatal", func(t *testing.T) {
		tmp, bare := setupRepoWithPrekToml(t)
		gm := NewGitManager(filepath.Join(tmp, "workroot"))
		gm.RepoURLFunc = func(slug string) string { return bare }
		gm.PrekBin = writeFakePrek(t, tmp, `echo "bad config" >&2; exit 1`)

		if _, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-1", "jim-1", "main", false, "", ""); err != nil {
			t.Fatalf("EnsureWorktree should not fail when prek install fails: %v", err)
		}
	})

	t.Run("failing_post_checkout_hook_does_not_block_worktree_add", func(t *testing.T) {
		tmp, bare := setupRepoWithPrekToml(t)
		gm := NewGitManager(filepath.Join(tmp, "workroot"))
		gm.RepoURLFunc = func(slug string) string { return bare }
		mainDir := gm.MainRepoDir(spec.GitHub)
		if err := os.MkdirAll(filepath.Dir(mainDir), 0o755); err != nil {
			t.Fatal(err)
		}
		runCmd(t, filepath.Dir(mainDir), "git", "clone", bare, mainDir)
		// Configure both a legacy hook file and a Git 2.54+ config post-checkout hook that always fails.
		hookPath := filepath.Join(mainDir, ".git", "hooks", "post-checkout")
		if err := os.WriteFile(hookPath, []byte("#!/bin/sh\necho boom >&2\nexit 1\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		runCmd(t, mainDir, "git", "config", "--local", "hook.fail-post-checkout.event", "post-checkout")
		runCmd(t, mainDir, "git", "config", "--local", "hook.fail-post-checkout.command", "exit 1")

		wt, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-1", "jim-1", "main", false, "", "")
		if err != nil {
			t.Fatalf("EnsureWorktree should not fail on post-checkout hook: %v", err)
		}
		if _, err := os.Stat(filepath.Join(wt, "README.md")); err != nil {
			t.Fatalf("expected populated worktree checkout: %v", err)
		}
	})
}

func TestGitManagerPrekRealBinary(t *testing.T) {
	if _, err := exec.LookPath("prek"); err != nil {
		t.Skip("prek not installed on PATH")
	}

	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	if err := os.MkdirAll(homeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", homeDir)
	t.Setenv("PREK_HOME", filepath.Join(tmp, "prek-home"))

	bare, seed := initBareRepoWithSeed(t, tmp)
	gm := NewGitManager(filepath.Join(tmp, "workroot"))
	gm.RepoURLFunc = func(slug string) string { return bare }
	spec := protocol.RepoSpec{Name: "demo", GitHub: "jimpo/demo", DefaultBranch: "main", MergePolicy: "pr"}

	// Create an older Worktree BEFORE prek.toml is added to main.
	wtOld, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-0", "jim-0", "main", false, "", "")
	if err != nil {
		t.Fatalf("EnsureWorktree JIM-0: %v", err)
	}

	// Now add prek.toml to main on origin.
	prekCfg := "[[repos]]\nrepo = \"builtin\"\nhooks = [{ id = \"trailing-whitespace\" }]\n"
	if err := os.WriteFile(filepath.Join(seed, "prek.toml"), []byte(prekCfg), 0o644); err != nil {
		t.Fatal(err)
	}
	runCmd(t, seed, "git", "add", "prek.toml")
	runCmd(t, seed, "git", "commit", "-m", "add prek.toml")
	runCmd(t, seed, "git", "push", "origin", "main")

	wt, _, err := gm.EnsureWorktree(context.Background(), spec, "JIM-1", "jim-1", "main", false, "", "")
	if err != nil {
		t.Fatalf("EnsureWorktree JIM-1: %v", err)
	}

	installed, err := gm.hasInstalledHooksLocked(context.Background(), gm.MainRepoDir(spec.GitHub))
	if err != nil || !installed {
		t.Fatalf("expected prek hooks installed in main repo, installed=%v err=%v", installed, err)
	}

	// Verify the installed hook actually executes on commit inside the new Worktree.
	runCmd(t, wt, "git", "config", "user.email", "test@foregent.dev")
	runCmd(t, wt, "git", "config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(wt, "dirty.txt"), []byte("trailing   \n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runCmd(t, wt, "git", "add", "dirty.txt")
	cmd := exec.Command("git", "commit", "-m", "should trigger prek")
	cmd.Dir = wt
	out, commitErr := cmd.CombinedOutput()
	if commitErr == nil {
		t.Fatalf("expected prek trailing-whitespace hook to reject commit, output:\n%s", out)
	}
	if !strings.Contains(string(out), "trailing-whitespace") {
		t.Fatalf("expected trailing-whitespace hook output, got:\n%s", out)
	}

	// Verify commits still succeed in older Worktrees whose branch predates prek.toml
	// (requires --allow-missing-config).
	runCmd(t, wtOld, "git", "config", "user.email", "test@foregent.dev")
	runCmd(t, wtOld, "git", "config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(wtOld, "note.txt"), []byte("clean\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runCmd(t, wtOld, "git", "add", "note.txt")
	runCmd(t, wtOld, "git", "commit", "-m", "commit without prek config")
}

func TestRunHook_RedactsGitHubToken(t *testing.T) {
	t.Setenv("GIT_CONFIG_COUNT", "")
	t.Setenv("GIT_CONFIG_KEY_0", "")
	t.Setenv("GIT_CONFIG_VALUE_0", "")

	const secretTok = "ghs_secret_test_token_12345"
	basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + secretTok))
	hookEnv := map[string]string{
		"GITHUB_TOKEN": secretTok,
	}
	appendGitHubAuthConfig(hookEnv, secretTok)

	gm := NewGitManager(t.TempDir())
	err := gm.runHook(context.Background(), t.TempDir(), `echo "tok=$GITHUB_TOKEN hdr=$GIT_CONFIG_VALUE_0"; exit 1`, 0, hookEnv)
	if err == nil {
		t.Fatal("expected hook failure")
	}
	msg := err.Error()
	if strings.Contains(msg, secretTok) {
		t.Fatalf("hook error leaked raw GITHUB_TOKEN: %q", msg)
	}
	if strings.Contains(msg, basic) {
		t.Fatalf("hook error leaked base64 GitHub auth header: %q", msg)
	}
	if !strings.Contains(msg, "[REDACTED]") {
		t.Fatalf("expected [REDACTED] placeholder in hook error, got %q", msg)
	}
}
