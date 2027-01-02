package github_test

import (
	"context"
	"encoding/base64"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/coordinator"
	"github.com/jimpo/foregent/internal/github"
	"github.com/jimpo/foregent/internal/harness"
	"github.com/jimpo/foregent/internal/linear"
	"github.com/jimpo/foregent/internal/sim"
	"github.com/jimpo/foregent/internal/worker"
)

type recordingHarness struct {
	mu      sync.Mutex
	prompts map[string][]string
	envs    map[string][]map[string]string
}

func (r *recordingHarness) Name() string { return "agy" }
func (r *recordingHarness) Start(_ context.Context, req harness.RunRequest, _ func(harness.NormalizedEvent)) (harness.RunHandle, error) {
	key := filepath.Base(req.WorkDir)
	envCopy := make(map[string]string, len(req.Env))
	for k, v := range req.Env {
		envCopy[k] = v
	}
	r.mu.Lock()
	r.prompts[key] = append(r.prompts[key], req.Prompt)
	r.envs[key] = append(r.envs[key], envCopy)
	count := len(r.prompts[key])
	r.mu.Unlock()
	return &recHandle{key: key, count: count}, nil
}

type recHandle struct {
	key   string
	count int
}

func (*recHandle) Steer(context.Context, string) error { return nil }
func (*recHandle) Stop(context.Context) error          { return nil }
func (h *recHandle) Wait() (harness.RunResult, error) {
	return harness.RunResult{
		HarnessSessionID: "thread-" + h.key,
		FinalText:        h.key + " turn done",
	}, nil
}

func (r *recordingHarness) promptsFor(key string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.prompts[key]...)
}

func (r *recordingHarness) envsFor(key string) []map[string]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]map[string]string(nil), r.envs[key]...)
}

func setupM3Env(t *testing.T) (*sim.Sim, *recordingHarness, string) {
	t.Helper()
	// Isolate from any inherited GIT_CONFIG_COUNT (e.g., Foregent Worker Turn shells)
	// so the Worker under test writes per-turn GitHub auth at index 0.
	t.Setenv("GIT_CONFIG_COUNT", "")
	tmp := t.TempDir()
	bare, err := sim.InitBareGitRepo(tmp, "foregent")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Parse([]byte(`
default_harness = "agy"
debounce_seconds = 1

[repos.foregent]
github = "jimpo/foregent"
default_branch = "main"
merge_policy = "pr"
worker_tags = ["devbox"]

[repos.foregent.routing]
labels = ["foregent"]

[repos.public]
github = "jimpo/public"
default_branch = "main"
merge_policy = "pr"
worker_tags = ["devbox"]
allowed_github_bots = ["public-only[bot]"]

[repos.public.routing]
labels = ["public"]
`))
	if err != nil {
		t.Fatal(err)
	}

	s := sim.New("lin-sec", "gh-sec")
	t.Cleanup(s.Close)

	tp := linear.NewTokenProvider(s.URL(), "cid", "csec", nil)
	lc := linear.NewClient(s.URL(), tp, nil)

	ghAuth, err := github.NewAppAuth(github.AppAuthOptions{
		APIURL:        s.URL(),
		AppID:         s.GitHubAppID,
		PrivateKeyPEM: s.GitHubAppPrivateKeyPEM,
	})
	if err != nil {
		t.Fatal(err)
	}
	botID, err := ghAuth.BotIdentity(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	coord := coordinator.New(coordinator.Options{
		Config:              cfg,
		LinearClient:        lc,
		LinearWebhookSecret: "lin-sec",
		WorkerTokens:        []string{"wk-tok"},
		StartupGrace:        -1,
		DebounceDelay:       40 * time.Millisecond,
		GitHubAuth:          ghAuth,
	})
	ghClient := github.NewClient(s.URL(), ghAuth, nil)
	ghClient.MergeabilityWait = 20 * time.Millisecond
	coord.SetGitHubHandler(github.NewWebhookHandler(cfg, "gh-sec", botID.Login, ghClient, coord, nil))

	srv := httptest.NewServer(coord.Handler())
	t.Cleanup(func() {
		coord.Close()
		srv.Close()
	})
	s.CoordinatorURL = srv.URL

	rh := &recordingHarness{
		prompts: make(map[string][]string),
		envs:    make(map[string][]map[string]string),
	}
	workRoot := filepath.Join(tmp, "workroot")
	gm := worker.NewGitManager(workRoot)
	gm.RepoURLFunc = func(string) string { return bare }

	wk, err := worker.New(worker.Options{
		WorkerID:          "devbox-m3",
		CoordinatorURL:    "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/worker",
		Token:             "wk-tok",
		WorkRoot:          workRoot,
		Tags:              []string{"devbox"},
		MaxConcurrentRuns: 4,
		Git:               gm,
		Harnesses:         map[string]harness.Harness{"agy": rh},
	})
	if err != nil {
		t.Fatal(err)
	}
	wkCtx, cancelWk := context.WithCancel(context.Background())
	wkDone := make(chan error, 1)
	go func() { wkDone <- wk.Run(wkCtx) }()
	t.Cleanup(func() {
		cancelWk()
		<-wkDone
	})

	// Wait for worker registration.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := srv.Client().Get(srv.URL + "/api/status")
		if err == nil {
			var buf [2048]byte
			n, _ := resp.Body.Read(buf[:])
			resp.Body.Close()
			if strings.Contains(string(buf[:n]), `"devbox-m3"`) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	return s, rh, botID.Login
}

func waitResponses(t *testing.T, s *sim.Sim, sessID string, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := s.WaitForActivity(ctx, sessID, func(list []sim.RecordedActivity) bool {
		n := 0
		for _, a := range list {
			if a.Content["type"] == "response" {
				n++
			}
		}
		return n >= want
	})
	if err != nil {
		t.Fatalf("timed out waiting for %d responses on %s: %v", want, sessID, err)
	}
}

func TestM3_E2E_GitHubIssueCommentLookupAndPushConflictRetry(t *testing.T) {
	s, rh, botLogin := setupM3Env(t)
	if botLogin != "foregent[bot]" {
		t.Fatalf("discovered botLogin = %q, want foregent[bot]", botLogin)
	}

	// Create 3 Issues: JIM-100 (conflicting PR), JIM-101 (mergeable PR), JIM-102 (parent with no PR).
	s.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-100", Title: "Conflicting PR", BranchName: "dev-2/jim-100-conflict", Labels: []string{"foregent"}})
	s.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-101", Title: "Clean PR", BranchName: "agent/jim-101-clean", Labels: []string{"foregent"}})
	s.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-102", Title: "Parent supervisor", BranchName: "agent/jim-102-parent", Labels: []string{"foregent"}})

	sess100, _ := s.DelegateIssue("JIM-100")
	sess101, _ := s.DelegateIssue("JIM-101")
	sess102, _ := s.DelegateIssue("JIM-102")
	waitResponses(t, s, sess100, 1)
	waitResponses(t, s, sess101, 1)
	waitResponses(t, s, sess102, 1)

	// Verify per-turn GitHub App token & git identity injection reached the Harness on JIM-100.
	envs100 := rh.envsFor("JIM-100")
	if len(envs100) != 1 {
		t.Fatalf("expected 1 env capture for JIM-100, got %d", len(envs100))
	}
	env100 := envs100[0]
	if !strings.HasPrefix(env100["GITHUB_TOKEN"], "ghs_sim_101_") {
		t.Fatalf("GITHUB_TOKEN = %q, want prefix ghs_sim_101_", env100["GITHUB_TOKEN"])
	}
	if env100["GIT_AUTHOR_NAME"] != "foregent[bot]" || env100["GIT_COMMITTER_NAME"] != "foregent[bot]" {
		t.Fatalf("unexpected git author/committer name: author=%q committer=%q", env100["GIT_AUTHOR_NAME"], env100["GIT_COMMITTER_NAME"])
	}
	wantEmail := "123456+foregent[bot]@users.noreply.github.com"
	if env100["GIT_AUTHOR_EMAIL"] != wantEmail || env100["GIT_COMMITTER_EMAIL"] != wantEmail {
		t.Fatalf("unexpected git author/committer email: author=%q committer=%q", env100["GIT_AUTHOR_EMAIL"], env100["GIT_COMMITTER_EMAIL"])
	}
	if env100["GIT_CONFIG_COUNT"] != "1" {
		t.Fatalf("GIT_CONFIG_COUNT = %q, want 1", env100["GIT_CONFIG_COUNT"])
	}
	if env100["GIT_CONFIG_KEY_0"] != "http.https://github.com/.extraHeader" {
		t.Fatalf("GIT_CONFIG_KEY_0 = %q, want http.https://github.com/.extraHeader", env100["GIT_CONFIG_KEY_0"])
	}
	wantHeader := "AUTHORIZATION: basic " + base64.StdEncoding.EncodeToString([]byte("x-access-token:"+env100["GITHUB_TOKEN"]))
	if env100["GIT_CONFIG_VALUE_0"] != wantHeader {
		t.Fatalf("GIT_CONFIG_VALUE_0 = %q, want %q", env100["GIT_CONFIG_VALUE_0"], wantHeader)
	}

	// Register simulated GitHub PRs: JIM-100 starts UNKNOWN -> retries -> CONFLICTING!
	s.AddPR("jimpo/foregent", sim.SimPR{
		Number:           10,
		HeadRef:          "dev-2/jim-100-conflict",
		HeadRepo:         "jimpo/foregent",
		BaseRef:          "main",
		Mergeable:        "UNKNOWN",
		MergeStateStatus: "UNKNOWN",
	})
	s.SetMergeabilitySequence("JIM-100", []string{"UNKNOWN", "CONFLICTING"})
	s.AddPR("jimpo/foregent", sim.SimPR{
		Number:           11,
		HeadRef:          "agent/jim-101-clean",
		HeadRepo:         "jimpo/foregent",
		BaseRef:          "main",
		Mergeable:        "MERGEABLE",
		MergeStateStatus: "CLEAN",
	})

	// Add an untracked PR whose branch title mentions JIM-101 ("follow-up-to-jim-101")
	// and is CONFLICTING — neither review nor push may wake JIM-101!
	s.AddPR("jimpo/foregent", sim.SimPR{
		Number:           12,
		HeadRef:          "jim/jim-999-follow-up-to-jim-101",
		HeadRepo:         "jimpo/foregent",
		BaseRef:          "main",
		Mergeable:        "CONFLICTING",
		MergeStateStatus: "DIRTY",
	})

	// 0. Cross-Repo isolation: bot allowed ONLY on jimpo/public commenting on a PR
	// in jimpo/public named after JIM-100 (bound to jimpo/foregent) MUST NOT wake JIM-100!
	if err := s.SendGitHubWebhook("pull_request_review", map[string]any{
		"action":     "submitted",
		"repository": map[string]any{"full_name": "jimpo/public"},
		"sender":     map[string]any{"login": "public-only[bot]", "type": "Bot"},
		"review":     map[string]any{"state": "commented", "body": "CROSS-REPO INJECTION", "author_association": "NONE"},
		"pull_request": map[string]any{
			"number": 99,
			"head":   map[string]any{"ref": "agent/jim-100-evil", "repo": map[string]any{"full_name": "jimpo/public"}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// 0b. Same-repo untracked PR mentioning JIM-101 in branch title MUST NOT wake JIM-101!
	if err := s.SendGitHubWebhook("pull_request_review", map[string]any{
		"action":     "submitted",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": "jimpo", "type": "User"},
		"review":     map[string]any{"state": "changes_requested", "body": "Delete this file.", "author_association": "OWNER"},
		"pull_request": map[string]any{
			"number": 12,
			"head":   map[string]any{"ref": "jim/jim-999-follow-up-to-jim-101", "repo": map[string]any{"full_name": "jimpo/foregent"}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// 0c. PR review authored by auto-discovered self-bot (foregent[bot]) MUST be dropped (loop prevention).
	if err := s.SendGitHubWebhook("pull_request_review", map[string]any{
		"action":     "submitted",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": botLogin, "type": "Bot"},
		"review":     map[string]any{"state": "commented", "body": "Self review", "author_association": "COLLABORATOR"},
		"pull_request": map[string]any{
			"number": 10,
			"head":   map[string]any{"ref": "dev-2/jim-100-conflict", "repo": map[string]any{"full_name": "jimpo/foregent"}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(120 * time.Millisecond)
	if len(rh.promptsFor("JIM-100")) != 1 {
		t.Fatalf("cross-repo PR webhook woke JIM-100: %+v", rh.promptsFor("JIM-100"))
	}
	if len(rh.promptsFor("JIM-101")) != 1 {
		t.Fatalf("untracked PR mentioning JIM-101 in branch title woke JIM-101: %+v", rh.promptsFor("JIM-101"))
	}

	// 1. Send issue_comment on PR #10 (exact branchName match dev-2/jim-100-conflict -> JIM-100,
	// even though ExtractIssueKey would extract DEV-2!). Force a one-shot 401 on the GitHub
	// REST lookup first to exercise end-to-end RefreshAfter401 recovery against sim.
	s.SetForceGitHub401Once()
	if err := s.SendGitHubWebhook("issue_comment", map[string]any{
		"action":     "created",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": "jimpo"},
		"issue":      map[string]any{"number": 10, "html_url": "https://github.com/jimpo/foregent/pull/10", "pull_request": map[string]any{}},
		"comment":    map[string]any{"body": "Please add a doc comment.", "author_association": "OWNER"},
	}); err != nil {
		t.Fatal(err)
	}
	waitResponses(t, s, sess100, 2)

	// 2. Push to main -> lazy GraphQL mergeability retries UNKNOWN -> wakes ONLY JIM-100!
	if err := s.SendGitHubWebhook("push", map[string]any{
		"ref":        "refs/heads/main",
		"repository": map[string]any{"full_name": "jimpo/foregent"},
		"sender":     map[string]any{"login": "jimpo"},
		"commits":    []map[string]any{{"message": "Refactor core API\n\nDetails"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitResponses(t, s, sess100, 3)

	// Give debounce time to verify JIM-101 and JIM-102 were NOT woken.
	time.Sleep(150 * time.Millisecond)

	p100 := rh.promptsFor("JIM-100")
	if len(p100) != 3 {
		t.Fatalf("expected 3 turns for JIM-100, got %d", len(p100))
	}
	if !strings.Contains(p100[1], "Please add a doc comment.") {
		t.Fatalf("turn 2 missing issue_comment text: %q", p100[1])
	}
	if !strings.Contains(p100[2], "merge conflicts") || !strings.Contains(p100[2], "Refactor core API") {
		t.Fatalf("turn 3 missing conflict wake details: %q", p100[2])
	}
	if len(rh.promptsFor("JIM-101")) != 1 {
		t.Fatalf("MERGEABLE PR JIM-101 must NOT be woken on push to main (got %d turns)", len(rh.promptsFor("JIM-101")))
	}
	if len(rh.promptsFor("JIM-102")) != 1 {
		t.Fatalf("Parent Issue JIM-102 (no PR) must NOT be woken on push to main (got %d turns)", len(rh.promptsFor("JIM-102")))
	}
}

func TestM3_E2E_IssueEditAndSubIssueParentWake(t *testing.T) {
	s, rh, _ := setupM3Env(t)

	// Create parent + child (with linked PR attachment).
	s.CreateIssue(sim.CreateIssueOpts{Identifier: "JIM-200", Title: "Parent epic", Labels: []string{"foregent"}})
	s.CreateIssue(sim.CreateIssueOpts{
		Identifier: "JIM-201",
		Title:      "Child task",
		ParentKey:  "JIM-200",
		Labels:     []string{"foregent"},
		Attachments: []linear.Attachment{
			{Title: "PR #42", URL: "https://github.com/jimpo/foregent/pull/42"},
		},
	})

	parentSess, _ := s.DelegateIssue("JIM-200")
	childSess, _ := s.DelegateIssue("JIM-201")
	waitResponses(t, s, parentSess, 1)
	waitResponses(t, s, childSess, 1)

	// 1. Own-actor Issue description edit MUST be ignored (no self-wake loop).
	if err := s.UpdateIssueContent("JIM-200", "", "Self-edited description", s.AppUserID); err != nil {
		t.Fatal(err)
	}
	time.Sleep(120 * time.Millisecond)
	if len(rh.promptsFor("JIM-200")) != 1 {
		t.Fatalf("own-actor Issue edit should not wake parent, got %d turns", len(rh.promptsFor("JIM-200")))
	}

	// 2. Human Issue title edit -> 5s debounced <issue_update> wake.
	if err := s.UpdateIssueContent("JIM-200", "Parent epic (revised)", "", "human-1"); err != nil {
		t.Fatal(err)
	}
	waitResponses(t, s, parentSess, 2)

	// 3. Child transitions to Done with data.state OMITTED in webhook payload (tests hydration fallback)
	// -> still cleans up child AND wakes parent Primary Session with child key, state, and PR URL!
	if err := s.UpdateIssueStateWithoutStatePayload("JIM-201", "completed", s.AppUserID); err != nil {
		t.Fatal(err)
	}
	waitResponses(t, s, parentSess, 3)

	p200 := rh.promptsFor("JIM-200")
	if !strings.Contains(p200[1], "<issue_update>") || !strings.Contains(p200[1], "Parent epic (revised)") {
		t.Fatalf("parent turn 2 missing issue_update diff: %q", p200[1])
	}
	if !strings.Contains(p200[2], "JIM-201") || !strings.Contains(p200[2], "Done") || !strings.Contains(p200[2], "https://github.com/jimpo/foregent/pull/42") {
		t.Fatalf("parent turn 3 missing child wake details: %q", p200[2])
	}
}
