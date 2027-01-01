package worker

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jimpo/foregent/internal/harness"
	"github.com/jimpo/foregent/internal/protocol"
)

const (
	defaultSetupTimeout    = 5 * time.Minute
	defaultTeardownTimeout = 2 * time.Minute
	defaultPrekTimeout     = 30 * time.Second
)

var prekConfigFiles = []string{
	"prek.toml",
	".pre-commit-config.yaml",
	".pre-commit-config.yml",
}

// GitManager manages main Repo caches, per-Issue git Worktrees, Dotfiles Overlays,
// and lifecycle hooks under WorkRoot with cancellable per-Repo-clone locking.
type GitManager struct {
	WorkRoot        string
	DotlinkBin      string
	PrekBin         string
	RepoURLFunc     func(slug string) string
	SetupTimeout    time.Duration
	TeardownTimeout time.Duration
	PrekTimeout     time.Duration
	Logger          *slog.Logger

	mu       sync.Mutex
	repoLock map[string]chan struct{}
}

// NewGitManager creates a GitManager rooted at workRoot.
func NewGitManager(workRoot string) *GitManager {
	return &GitManager{
		WorkRoot:        workRoot,
		DotlinkBin:      "dotlink",
		PrekBin:         "prek",
		SetupTimeout:    defaultSetupTimeout,
		TeardownTimeout: defaultTeardownTimeout,
		PrekTimeout:     defaultPrekTimeout,
		repoLock:        make(map[string]chan struct{}),
	}
}

func (g *GitManager) log() *slog.Logger {
	if g.Logger != nil {
		return g.Logger
	}
	return slog.Default()
}

func (g *GitManager) acquireRepoLock(ctx context.Context, key string) (func(), error) {
	g.mu.Lock()
	ch, ok := g.repoLock[key]
	if !ok {
		ch = make(chan struct{}, 1)
		g.repoLock[key] = ch
	}
	g.mu.Unlock()

	select {
	case ch <- struct{}{}:
		return func() { <-ch }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (g *GitManager) repoURL(slug string) string {
	if g.RepoURLFunc != nil {
		return g.RepoURLFunc(slug)
	}
	return "https://github.com/" + slug + ".git"
}

// MainRepoDir returns <work_root>/repos/<owner>/<repo>.
func (g *GitManager) MainRepoDir(slug string) string {
	owner, name, _ := strings.Cut(slug, "/")
	return filepath.Join(g.WorkRoot, "repos", owner, name)
}

// DotfilesDir returns <work_root>/dotfiles/<owner>/<dotfiles-repo>.
func (g *GitManager) DotfilesDir(slug string) string {
	owner, name, _ := strings.Cut(slug, "/")
	return filepath.Join(g.WorkRoot, "dotfiles", owner, name)
}

// WorktreeDir returns <work_root>/worktrees/<owner>/<repo>/<ISSUE-KEY>.
func (g *GitManager) WorktreeDir(slug, issueKey string) string {
	owner, name, _ := strings.Cut(slug, "/")
	return filepath.Join(g.WorkRoot, "worktrees", owner, name, issueKey)
}

// ClonedRepos lists all owner/name Repos currently cloned under <work_root>/repos.
func (g *GitManager) ClonedRepos() []string {
	reposRoot := filepath.Join(g.WorkRoot, "repos")
	owners, err := os.ReadDir(reposRoot)
	if err != nil {
		return nil
	}
	var out []string
	for _, owner := range owners {
		if !owner.IsDir() {
			continue
		}
		repos, err := os.ReadDir(filepath.Join(reposRoot, owner.Name()))
		if err != nil {
			continue
		}
		for _, r := range repos {
			if r.IsDir() {
				out = append(out, owner.Name()+"/"+r.Name())
			}
		}
	}
	return out
}

// EnsureWorktree prepares the per-Issue Worktree, applying Dotfiles Overlay and
// setup_cmd on fresh creation. The per-Repo lock is held only around git and
// .dotfiles operations (released before setup_cmd). Failed fresh Worktrees are removed.
func (g *GitManager) EnsureWorktree(
	ctx context.Context,
	spec protocol.RepoSpec,
	issueKey, branchName, baseBranch string,
	setupPreviouslyOK bool,
	ghToken, dotfilesToken string,
) (worktreePath string, freshSetup bool, err error) {
	mainDir := g.MainRepoDir(spec.GitHub)
	wtDir := g.WorktreeDir(spec.GitHub, issueKey)

	// Fast path: reuse an already-ready Worktree without hitting GitHub (so an
	// upstream outage never breaks follow-up Turns).
	if setupPreviouslyOK {
		if info, statErr := os.Stat(wtDir); statErr == nil && info.IsDir() {
			g.log().Debug("reusing existing worktree", "repo", spec.GitHub, "issue", issueKey, "dir", wtDir)
			return wtDir, false, nil
		}
	}

	unlock, err := g.acquireRepoLock(ctx, spec.GitHub)
	if err != nil {
		return "", false, err
	}

	if err := g.ensureCloneLocked(ctx, spec.GitHub, mainDir, ghToken); err != nil {
		unlock()
		return "", false, err
	}
	if _, err := g.runGit(ctx, mainDir, ghToken, "fetch", "origin", "--prune"); err != nil {
		unlock()
		return "", false, fmt.Errorf("git fetch origin: %w", err)
	}
	_, _ = g.runGit(ctx, mainDir, "", "worktree", "prune")

	if err := g.syncMainBranchLocked(ctx, mainDir, spec.DefaultBranch); err != nil {
		unlock()
		return "", false, err
	}
	if err := g.ensurePrekHooksLocked(ctx, mainDir); err != nil {
		unlock()
		return "", false, err
	}

	// Re-check under lock in case setupPreviouslyOK is true or a partial directory remains.
	if info, statErr := os.Stat(wtDir); statErr == nil && info.IsDir() {
		if setupPreviouslyOK {
			unlock()
			return wtDir, false, nil
		}
		_, _ = g.runGit(ctx, mainDir, "", "worktree", "remove", "--force", wtDir)
		_ = os.RemoveAll(wtDir)
		_, _ = g.runGit(ctx, mainDir, "", "worktree", "prune")
	}

	if err := os.MkdirAll(filepath.Dir(wtDir), 0o755); err != nil {
		unlock()
		return "", false, fmt.Errorf("mkdir worktree parent: %w", err)
	}

	if branchName == "" {
		branchName = strings.ToLower(issueKey)
	}
	if baseBranch == "" {
		baseBranch = spec.DefaultBranch
		if baseBranch == "" {
			baseBranch = "main"
		}
	}

	if err := g.addWorktreeLocked(ctx, mainDir, wtDir, branchName, baseBranch, spec.DefaultBranch); err != nil {
		unlock()
		return "", false, err
	}

	removeFreshLocked := func() {
		_, _ = g.runGit(context.Background(), mainDir, "", "worktree", "remove", "--force", wtDir)
		_ = os.RemoveAll(wtDir)
		_, _ = g.runGit(context.Background(), mainDir, "", "worktree", "prune")
	}

	if spec.Dotfiles != nil && spec.Dotfiles.Repo != "" {
		if err := g.applyDotfilesLocked(ctx, mainDir, wtDir, *spec.Dotfiles, dotfilesToken); err != nil {
			removeFreshLocked()
			unlock()
			return "", false, err
		}
	}

	// Release the per-Repo lock before running potentially slow setup_cmd hooks so
	// other Issues in the same Repo are not blocked.
	unlock()

	if strings.TrimSpace(spec.SetupCmd) != "" {
		var hookEnv map[string]string
		if ghToken != "" {
			hookEnv = map[string]string{
				"GITHUB_TOKEN":        ghToken,
				"GIT_TERMINAL_PROMPT": "0",
			}
			appendGitHubAuthConfig(hookEnv, ghToken)
		}
		if err := g.runHook(ctx, wtDir, spec.SetupCmd, g.SetupTimeout, hookEnv); err != nil {
			if ctx.Err() != nil {
				g.log().Debug("setup_cmd canceled; removing fresh worktree", "repo", spec.GitHub, "issue", issueKey, "err", ctx.Err())
			} else {
				g.log().Warn("setup_cmd failed; removing fresh worktree", "repo", spec.GitHub, "issue", issueKey, "err", err)
			}
			if relock, lockErr := g.acquireRepoLock(context.Background(), spec.GitHub); lockErr == nil {
				removeFreshLocked()
				relock()
			}
			return "", false, fmt.Errorf("setup_cmd failed: %w", err)
		}
	}

	return wtDir, true, nil
}

// CleanupWorktree runs teardown_cmd outside the per-Repo lock (best effort) and
// removes the Worktree while preserving the local branch in the main Repo clone.
func (g *GitManager) CleanupWorktree(ctx context.Context, repoGitHub, issueKey, teardownCmd string) error {
	mainDir := g.MainRepoDir(repoGitHub)
	wtDir := g.WorktreeDir(repoGitHub, issueKey)

	if _, err := os.Stat(wtDir); err == nil && strings.TrimSpace(teardownCmd) != "" {
		if err := g.runHook(ctx, wtDir, teardownCmd, g.TeardownTimeout, nil); err != nil {
			g.log().Warn("teardown_cmd failed; continuing cleanup", "repo", repoGitHub, "issue", issueKey, "err", err)
		}
	}

	unlock, err := g.acquireRepoLock(ctx, repoGitHub)
	if err != nil {
		return err
	}
	defer unlock()

	if _, err := os.Stat(wtDir); os.IsNotExist(err) {
		if _, err := os.Stat(mainDir); err == nil {
			_, _ = g.runGit(ctx, mainDir, "", "worktree", "prune")
		}
		return nil
	}

	if _, err := os.Stat(mainDir); err == nil {
		if _, err := g.runGit(ctx, mainDir, "", "worktree", "remove", "--force", wtDir); err != nil {
			g.log().Warn("git worktree remove failed; falling back to RemoveAll", "repo", repoGitHub, "issue", issueKey, "err", err)
			if rmErr := os.RemoveAll(wtDir); rmErr != nil {
				g.log().Warn("worktree RemoveAll fallback failed", "repo", repoGitHub, "issue", issueKey, "err", rmErr)
			}
		}
		_, _ = g.runGit(ctx, mainDir, "", "worktree", "prune")
	} else {
		if rmErr := os.RemoveAll(wtDir); rmErr != nil {
			g.log().Warn("worktree RemoveAll failed", "repo", repoGitHub, "issue", issueKey, "err", rmErr)
		}
	}
	return nil
}

func (g *GitManager) ensureCloneLocked(ctx context.Context, slug, mainDir, token string) error {
	if _, err := os.Stat(filepath.Join(mainDir, ".git")); err == nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(mainDir), 0o755); err != nil {
		return fmt.Errorf("mkdir repo parent: %w", err)
	}
	if _, err := g.runGit(ctx, filepath.Dir(mainDir), token, "clone", g.repoURL(slug), mainDir); err != nil {
		return fmt.Errorf("git clone %s: %w", slug, err)
	}
	return nil
}

func (g *GitManager) syncMainBranchLocked(ctx context.Context, mainDir, defaultBranch string) error {
	var targetRef string
	switch {
	case defaultBranch != "" && g.refExists(ctx, mainDir, "refs/remotes/origin/"+defaultBranch):
		targetRef = "origin/" + defaultBranch
	case g.refExists(ctx, mainDir, "refs/remotes/origin/HEAD"):
		targetRef = "origin/HEAD"
	case g.refExists(ctx, mainDir, "refs/remotes/origin/main"):
		targetRef = "origin/main"
	case g.refExists(ctx, mainDir, "refs/remotes/origin/master"):
		targetRef = "origin/master"
	default:
		return nil
	}

	targetSHA, err := g.runGit(ctx, mainDir, "", "rev-parse", targetRef)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return nil
	}
	headSHA, headErr := g.runGit(ctx, mainDir, "", "rev-parse", "HEAD")
	if headErr == nil && strings.TrimSpace(headSHA) == strings.TrimSpace(targetSHA) {
		return nil
	}

	// Keep the main Repo checkout synced to targetRef so newly added files (e.g., prek.toml)
	// are visible without firing checkout hooks.
	if _, err := g.runGit(ctx, mainDir, "", "reset", "--hard", targetRef); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		g.log().Warn("failed to reset main repo checkout", "dir", mainDir, "ref", targetRef, "err", err)
	}
	return nil
}

func hasPrekConfig(dir string) bool {
	for _, name := range prekConfigFiles {
		info, err := os.Stat(filepath.Join(dir, name))
		if err == nil && !info.IsDir() {
			return true
		}
	}
	return false
}

func (g *GitManager) hasInstalledHooksLocked(ctx context.Context, mainDir string) (bool, error) {
	// Check traditional .git/hooks/ executables (Git < 2.54, pre-commit, custom hooks).
	hooksDir := filepath.Join(mainDir, ".git", "hooks")
	entries, err := os.ReadDir(hooksDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || strings.HasSuffix(name, ".sample") {
			continue
		}
		info, statErr := os.Stat(filepath.Join(hooksDir, name))
		if statErr == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return true, nil
		}
	}

	// Check repo-local Git config hooks (Git 2.54+ hook.<name>.event, prek.managedhook,
	// or a repo-local core.hooksPath override).
	cmd := exec.CommandContext(ctx, "git", "config", "--local", "--get-regexp", `^(prek\.managedhook|hook\..*\.event|core\.hookspath)$`)
	cmd.Dir = mainDir
	cmd.Env = harness.MergeEnv(map[string]string{"GIT_TERMINAL_PROMPT": "0"})
	harness.ConfigureProcessGroup(cmd)
	out, err := cmd.Output()
	if err == nil {
		return strings.TrimSpace(string(out)) != "", nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return false, nil
	}
	return false, err
}

func (g *GitManager) ensurePrekHooksLocked(ctx context.Context, mainDir string) error {
	if !hasPrekConfig(mainDir) {
		return nil
	}

	prekBin := g.PrekBin
	if prekBin == "" {
		prekBin = "prek"
	}
	prekPath, err := exec.LookPath(prekBin)
	if err != nil {
		g.log().Debug("prek binary not found on PATH; skipping hook install", "dir", mainDir, "bin", prekBin)
		return nil
	}

	installed, err := g.hasInstalledHooksLocked(ctx, mainDir)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		g.log().Warn("failed to inspect existing git hooks; skipping prek install", "dir", mainDir, "err", err)
		return nil
	}
	if installed {
		return nil
	}

	timeout := g.PrekTimeout
	if timeout <= 0 {
		timeout = defaultPrekTimeout
	}
	prekCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(prekCtx, prekPath, "install", "--allow-missing-config")
	cmd.Dir = mainDir
	cmd.Env = harness.MergeEnv(nil)
	harness.ConfigureProcessGroup(cmd)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		g.log().Warn("prek install failed; continuing without hooks", "dir", mainDir, "err", err, "output", harness.Truncate(out.String(), 400))
		return nil
	}
	g.log().Info("installed prek hooks", "dir", mainDir)
	return nil
}

func (g *GitManager) addWorktreeLocked(ctx context.Context, mainDir, wtDir, branchName, baseBranch, defaultBranch string) error {
	localExists := g.refExists(ctx, mainDir, "refs/heads/"+branchName)
	remoteExists := g.refExists(ctx, mainDir, "refs/remotes/origin/"+branchName)

	// Use --no-checkout followed by git reset --hard so repo post-checkout / post-merge hooks
	// (e.g., installed via prek) never run under repoLock or block Worktree creation
	// before Dotfiles Overlay and setup_cmd have run.
	populate := func(target string) error {
		if _, err := g.runGit(ctx, wtDir, "", "reset", "--hard", target); err != nil {
			_, _ = g.runGit(context.Background(), mainDir, "", "worktree", "remove", "--force", wtDir)
			_ = os.RemoveAll(wtDir)
			_, _ = g.runGit(context.Background(), mainDir, "", "worktree", "prune")
			return fmt.Errorf("git reset --hard %s in worktree: %w", target, err)
		}
		return nil
	}

	switch {
	case localExists:
		if _, err := g.runGit(ctx, mainDir, "", "worktree", "add", "--no-checkout", wtDir, branchName); err != nil {
			return fmt.Errorf("git worktree add %s: %w", branchName, err)
		}
		target := "HEAD"
		if remoteExists {
			if _, err := g.runGit(ctx, wtDir, "", "merge-base", "--is-ancestor", "HEAD", "origin/"+branchName); err == nil {
				target = "origin/" + branchName
			}
		}
		return populate(target)
	case remoteExists:
		if _, err := g.runGit(ctx, mainDir, "", "worktree", "add", "--no-checkout", "-b", branchName, "--track", wtDir, "origin/"+branchName); err != nil {
			return fmt.Errorf("git worktree add tracking origin/%s: %w", branchName, err)
		}
		return populate("HEAD")
	default:
		startRef := "origin/" + baseBranch
		if !g.refExists(ctx, mainDir, "refs/remotes/origin/"+baseBranch) {
			if defaultBranch != "" && g.refExists(ctx, mainDir, "refs/remotes/origin/"+defaultBranch) {
				startRef = "origin/" + defaultBranch
			} else {
				startRef = "HEAD"
			}
		}
		if _, err := g.runGit(ctx, mainDir, "", "worktree", "add", "--no-checkout", "-b", branchName, wtDir, startRef); err != nil {
			return fmt.Errorf("git worktree add -b %s from %s: %w", branchName, startRef, err)
		}
		return populate("HEAD")
	}
}

func (g *GitManager) applyDotfilesLocked(ctx context.Context, mainDir, wtDir string, df protocol.DotfilesSpec, token string) error {
	unlock, err := g.acquireRepoLock(ctx, "dotfiles:"+df.Repo)
	if err != nil {
		return err
	}
	defer unlock()

	dfDir := g.DotfilesDir(df.Repo)
	if err := g.ensureCloneLocked(ctx, df.Repo, dfDir, token); err != nil {
		return fmt.Errorf("clone dotfiles overlay %s: %w", df.Repo, err)
	}
	if _, err := g.runGit(ctx, dfDir, token, "fetch", "origin", "--prune"); err != nil {
		return fmt.Errorf("fetch dotfiles overlay %s: %w", df.Repo, err)
	}
	targetRef := "origin/HEAD"
	if !g.refExists(ctx, dfDir, "refs/remotes/origin/HEAD") {
		if g.refExists(ctx, dfDir, "refs/remotes/origin/main") {
			targetRef = "origin/main"
		} else {
			targetRef = "origin/master"
		}
	}
	if _, err := g.runGit(ctx, dfDir, "", "reset", "--hard", targetRef); err != nil {
		return fmt.Errorf("reset dotfiles overlay %s: %w", df.Repo, err)
	}

	target := dfDir
	if df.Path != "" {
		target = filepath.Join(dfDir, df.Path)
	}
	if _, err := os.Stat(target); err != nil {
		return fmt.Errorf("dotfiles overlay path %s: %w", target, err)
	}

	linkPath := filepath.Join(mainDir, ".dotfiles")
	_ = os.Remove(linkPath)
	if err := os.Symlink(target, linkPath); err != nil {
		return fmt.Errorf("symlink %s -> %s: %w", linkPath, target, err)
	}

	dotlink := g.DotlinkBin
	if dotlink == "" {
		dotlink = "dotlink"
	}
	cmd := exec.CommandContext(ctx, dotlink, "apply", "--current", wtDir)
	cmd.Dir = wtDir
	cmd.Env = harness.MergeEnv(nil)
	harness.ConfigureProcessGroup(cmd)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("dotlink apply failed: %w (%s)", err, strings.TrimSpace(out.String()))
	}
	return nil
}

func (g *GitManager) runHook(ctx context.Context, dir, script string, timeout time.Duration, envOverrides map[string]string) error {
	if timeout <= 0 {
		timeout = defaultSetupTimeout
	}
	hookCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(hookCtx, "sh", "-c", script)
	cmd.Dir = dir
	cmd.Env = harness.MergeEnv(envOverrides)
	harness.ConfigureProcessGroup(cmd)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		outStr := out.String()
		if tok := envOverrides["GITHUB_TOKEN"]; tok != "" {
			basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + tok))
			outStr = strings.ReplaceAll(outStr, tok, "[REDACTED]")
			outStr = strings.ReplaceAll(outStr, basic, "[REDACTED]")
		}
		return fmt.Errorf("%w: %s", err, harness.Truncate(outStr, 400))
	}
	return nil
}

func (g *GitManager) refExists(ctx context.Context, dir, ref string) bool {
	_, err := g.runGit(ctx, dir, "", "show-ref", "--verify", "--quiet", ref)
	return err == nil
}

// appendGitHubAuthConfig appends a GIT_CONFIG_* http.extraHeader entry for github.com
// at the next GIT_CONFIG_COUNT index, preserving any pre-existing GIT_CONFIG_* entries.
func appendGitHubAuthConfig(overrides map[string]string, ghToken string) {
	if ghToken == "" {
		return
	}
	idx := 0
	rawCount := overrides["GIT_CONFIG_COUNT"]
	if rawCount == "" {
		rawCount = os.Getenv("GIT_CONFIG_COUNT")
	}
	if cur, err := strconv.Atoi(rawCount); err == nil && cur > 0 {
		idx = cur
	}
	basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + ghToken))
	overrides["GIT_CONFIG_COUNT"] = strconv.Itoa(idx + 1)
	overrides[fmt.Sprintf("GIT_CONFIG_KEY_%d", idx)] = "http.https://github.com/.extraHeader"
	overrides[fmt.Sprintf("GIT_CONFIG_VALUE_%d", idx)] = "AUTHORIZATION: basic " + basic
}

func (g *GitManager) runGit(ctx context.Context, dir, token string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	overrides := map[string]string{
		"GIT_TERMINAL_PROMPT": "0",
	}
	// Append GitHub auth at the next GIT_CONFIG_COUNT index so inherited GIT_CONFIG_*
	// entries (such as test URL rewrites) are preserved and tokens stay out of argv.
	if token != "" && g.RepoURLFunc == nil {
		appendGitHubAuthConfig(overrides, token)
	}
	cmd.Env = harness.MergeEnv(overrides)
	harness.ConfigureProcessGroup(cmd)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(out.String()))
	}
	return out.String(), nil
}
