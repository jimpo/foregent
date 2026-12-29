package worker

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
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
)

// GitManager manages main Repo caches, per-Issue git Worktrees, Dotfiles Overlays,
// and lifecycle hooks under WorkRoot with cancellable per-Repo-clone locking.
type GitManager struct {
	WorkRoot        string
	DotlinkBin      string
	RepoURLFunc     func(slug string) string
	SetupTimeout    time.Duration
	TeardownTimeout time.Duration

	mu       sync.Mutex
	repoLock map[string]chan struct{}
}

// NewGitManager creates a GitManager rooted at workRoot.
func NewGitManager(workRoot string) *GitManager {
	return &GitManager{
		WorkRoot:        workRoot,
		DotlinkBin:      "dotlink",
		SetupTimeout:    defaultSetupTimeout,
		TeardownTimeout: defaultTeardownTimeout,
		repoLock:        make(map[string]chan struct{}),
	}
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
		_ = g.runHook(ctx, wtDir, teardownCmd, g.TeardownTimeout, nil)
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
			_ = os.RemoveAll(wtDir)
		}
		_, _ = g.runGit(ctx, mainDir, "", "worktree", "prune")
	} else {
		_ = os.RemoveAll(wtDir)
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

func (g *GitManager) addWorktreeLocked(ctx context.Context, mainDir, wtDir, branchName, baseBranch, defaultBranch string) error {
	localExists := g.refExists(ctx, mainDir, "refs/heads/"+branchName)
	remoteExists := g.refExists(ctx, mainDir, "refs/remotes/origin/"+branchName)

	switch {
	case localExists:
		if _, err := g.runGit(ctx, mainDir, "", "worktree", "add", wtDir, branchName); err != nil {
			return fmt.Errorf("git worktree add %s: %w", branchName, err)
		}
		if remoteExists {
			_, _ = g.runGit(ctx, wtDir, "", "merge", "--ff-only", "origin/"+branchName)
		}
		return nil
	case remoteExists:
		if _, err := g.runGit(ctx, mainDir, "", "worktree", "add", "-b", branchName, "--track", wtDir, "origin/"+branchName); err != nil {
			return fmt.Errorf("git worktree add tracking origin/%s: %w", branchName, err)
		}
		return nil
	default:
		startRef := "origin/" + baseBranch
		if !g.refExists(ctx, mainDir, "refs/remotes/origin/"+baseBranch) {
			if defaultBranch != "" && g.refExists(ctx, mainDir, "refs/remotes/origin/"+defaultBranch) {
				startRef = "origin/" + defaultBranch
			} else {
				startRef = "HEAD"
			}
		}
		if _, err := g.runGit(ctx, mainDir, "", "worktree", "add", "-b", branchName, wtDir, startRef); err != nil {
			return fmt.Errorf("git worktree add -b %s from %s: %w", branchName, startRef, err)
		}
		return nil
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
		return fmt.Errorf("%w: %s", err, harness.Truncate(out.String(), 400))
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
