package github

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/coordinator"
	"github.com/jimpo/foregent/internal/linear"
)

const (
	sigPrefix             = "sha256="
	maxGitHubWebhookBytes = 25 << 20 // GitHub caps webhook payloads at 25 MiB
)

// VerifySignature validates GitHub's X-Hub-Signature-256 header against raw body bytes.
func VerifySignature(secret string, body []byte, signature string) bool {
	if secret == "" || !strings.HasPrefix(signature, sigPrefix) {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	expected := sigPrefix + hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(expected), []byte(strings.ToLower(strings.TrimSpace(signature))))
}

// WakeSink is the Coordinator interface that receives GitHub wakes.
type WakeSink interface {
	RecordGitHubWebhook()
	ActiveIssueKeysForRepo(repoGitHub, mergePolicy string) []string
	ResolveIssueForRepo(repoGitHub, branch, firstKey string) string
	EnqueueDebouncedWake(issueKey string, ev coordinator.WakeEvent) bool
}

// WebhookHandler verifies and translates inbound GitHub webhooks into debounced
// Coordinator wakes per ARCHITECTURE.md §5.4.
type WebhookHandler struct {
	cfg      *config.Config
	secret   string
	botLogin string
	client   *Client
	sink     WakeSink
	deduper  *linear.Deduper
	logger   *slog.Logger
}

// NewWebhookHandler constructs a POST /webhooks/github http.Handler.
func NewWebhookHandler(cfg *config.Config, secret, botLogin string, client *Client, sink WakeSink, logger *slog.Logger) *WebhookHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &WebhookHandler{
		cfg:      cfg,
		secret:   secret,
		botLogin: strings.TrimSpace(botLogin),
		client:   client,
		sink:     sink,
		deduper:  linear.NewDeduper(256),
		logger:   logger,
	}
}

func (h *WebhookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.secret == "" {
		http.Error(w, "github webhook secret not configured", http.StatusServiceUnavailable)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxGitHubWebhookBytes+1))
	if err != nil {
		http.Error(w, "read body failed", http.StatusBadRequest)
		return
	}
	eventType := r.Header.Get("X-GitHub-Event")
	if len(body) > maxGitHubWebhookBytes {
		h.logger.Warn("rejected github webhook: payload too large", "event", eventType)
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
		return
	}
	sig := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Hub-Signature-256")))
	if !VerifySignature(h.secret, body, sig) {
		h.logger.Warn("rejected github webhook: invalid signature", "event", eventType)
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}
	if !json.Valid(body) {
		h.logger.Warn("rejected github webhook: invalid json", "event", eventType)
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	// Dedupe on both verified HMAC and X-GitHub-Delivery header.
	sigSeen := h.deduper.SeenBefore("ghsig:" + sig)
	delivery := r.Header.Get("X-GitHub-Delivery")
	delivSeen := delivery != "" && h.deduper.SeenBefore("ghdeliv:"+delivery)
	if sigSeen || delivSeen {
		h.logger.Debug("ignoring duplicate github webhook delivery", "event", eventType, "delivery", delivery)
		w.WriteHeader(http.StatusOK)
		return
	}
	if h.sink != nil {
		h.sink.RecordGitHubWebhook()
	}

	// Return 200 immediately; lazy PR lookups and GraphQL mergeability retries run async.
	go h.process(eventType, body)
	w.WriteHeader(http.StatusOK)
}

type ghUser struct {
	Login string `json:"login"`
	Type  string `json:"type"`
}

type ghRepoRef struct {
	FullName string `json:"full_name"`
}

type ghPRRef struct {
	Ref  string     `json:"ref"`
	SHA  string     `json:"sha"`
	Repo *ghRepoRef `json:"repo"`
}

type ghPullRequest struct {
	Number            int     `json:"number"`
	Title             string  `json:"title"`
	HTMLURL           string  `json:"html_url"`
	Merged            bool    `json:"merged"`
	AuthorAssociation string  `json:"author_association"`
	Head              ghPRRef `json:"head"`
	Base              ghPRRef `json:"base"`
	User              *ghUser `json:"user"`
}

type ghPayload struct {
	Action      string         `json:"action"`
	Ref         string         `json:"ref"`
	Deleted     bool           `json:"deleted"`
	Reason      string         `json:"reason"`
	Repository  *ghRepoRef     `json:"repository"`
	Sender      *ghUser        `json:"sender"`
	PullRequest *ghPullRequest `json:"pull_request"`
	Changes     map[string]any `json:"changes"`
	Review      *struct {
		State             string  `json:"state"`
		Body              string  `json:"body"`
		HTMLURL           string  `json:"html_url"`
		AuthorAssociation string  `json:"author_association"`
		User              *ghUser `json:"user"`
	} `json:"review"`
	Comment *struct {
		Body              string  `json:"body"`
		HTMLURL           string  `json:"html_url"`
		Path              string  `json:"path"`
		Line              int     `json:"line"`
		OriginalLine      int     `json:"original_line"`
		AuthorAssociation string  `json:"author_association"`
		User              *ghUser `json:"user"`
	} `json:"comment"`
	Thread *struct {
		Comments []struct {
			Body              string `json:"body"`
			HTMLURL           string `json:"html_url"`
			Path              string `json:"path"`
			Line              int    `json:"line"`
			OriginalLine      int    `json:"original_line"`
			AuthorAssociation string `json:"author_association"`
		} `json:"comments"`
	} `json:"thread"`
	Issue *struct {
		Number      int             `json:"number"`
		HTMLURL     string          `json:"html_url"`
		PullRequest json.RawMessage `json:"pull_request"`
		User        *ghUser         `json:"user"`
	} `json:"issue"`
	WorkflowRun *struct {
		Name           string     `json:"name"`
		Conclusion     string     `json:"conclusion"`
		HeadBranch     string     `json:"head_branch"`
		HeadSHA        string     `json:"head_sha"`
		HTMLURL        string     `json:"html_url"`
		HeadRepository *ghRepoRef `json:"head_repository"`
		PullRequests   []struct {
			Number int     `json:"number"`
			Head   ghPRRef `json:"head"`
		} `json:"pull_requests"`
	} `json:"workflow_run"`
	Commits []struct {
		Message string `json:"message"`
	} `json:"commits"`
}

func (h *WebhookHandler) process(eventType string, body []byte) {
	if h.sink == nil {
		return
	}
	var p ghPayload
	if err := json.Unmarshal(body, &p); err != nil {
		h.logger.Warn("failed to decode github webhook payload", "event", eventType, "err", err)
		return
	}
	if p.Repository == nil || p.Repository.FullName == "" {
		return
	}
	repo, ok := h.cfg.RepoByGitHub(p.Repository.FullName)
	if !ok {
		h.logger.Debug("ignoring github webhook for unconfigured repo", "event", eventType, "repo", p.Repository.FullName)
		return
	}

	senderLogin := ""
	senderType := ""
	if p.Sender != nil {
		senderLogin = p.Sender.Login
		senderType = p.Sender.Type
	}

	// Always drop events authored by our own GitHub bot, EXCEPT workflow_run
	// (GitHub attributes CI runs triggered by the bot's push to the bot).
	if eventType != "workflow_run" && h.isSelfBot(senderLogin) {
		h.logger.Debug("ignoring github webhook authored by self bot", "event", eventType, "repo", repo.GitHub, "actor", senderLogin)
		return
	}

	switch eventType {
	case "push":
		h.handlePush(repo, &p)
	case "workflow_run":
		h.handleWorkflowRun(repo, &p)
	case "pull_request_review":
		h.handlePRReview(repo, &p, senderLogin, senderType)
	case "pull_request_review_comment":
		h.handlePRReviewComment(repo, &p, senderLogin, senderType)
	case "pull_request_review_thread":
		h.handlePRReviewThread(repo, &p, senderLogin, senderType)
	case "issue_comment":
		h.handleIssueComment(repo, &p, senderLogin, senderType)
	case "pull_request":
		h.handlePullRequest(repo, &p, senderLogin, senderType)
	}
}

func (h *WebhookHandler) isSelfBot(login string) bool {
	return h.botLogin != "" && strings.EqualFold(login, h.botLogin)
}

func (h *WebhookHandler) isAllowedBot(repo config.RepoConfig, login string) bool {
	if login == "" {
		return false
	}
	for _, b := range h.cfg.AllowedGitHubBots {
		if strings.EqualFold(b, login) {
			return true
		}
	}
	for _, b := range repo.AllowedGitHubBots {
		if strings.EqualFold(b, login) {
			return true
		}
	}
	return false
}

func (h *WebhookHandler) isTrustedActor(repo config.RepoConfig, login, senderType, authorAssociation string) bool {
	if h.isAllowedBot(repo, login) {
		return true
	}
	if strings.EqualFold(senderType, "Bot") {
		return false
	}
	switch strings.ToUpper(strings.TrimSpace(authorAssociation)) {
	case "OWNER", "MEMBER", "COLLABORATOR":
		return true
	default:
		return false
	}
}

func isSameRepoHead(repo config.RepoConfig, headRepo *ghRepoRef) bool {
	// Require head.repo.full_name to be present and match the configured Repo
	// so fork PRs can never wake an agent.
	if headRepo == nil || headRepo.FullName == "" {
		return false
	}
	return strings.EqualFold(headRepo.FullName, repo.GitHub)
}

func (h *WebhookHandler) resolveKey(repo config.RepoConfig, branch string) string {
	return h.sink.ResolveIssueForRepo(repo.GitHub, branch, ExtractIssueKey(branch))
}

func (h *WebhookHandler) enqueueWake(key string, ev coordinator.WakeEvent) {
	accepted := h.sink.EnqueueDebouncedWake(key, ev)
	h.logger.Debug("enqueued github wake", "repo", ev.RepoGitHub, "issue", key, "event", ev.Event, "actor", ev.Actor, "accepted", accepted)
}

func (h *WebhookHandler) handlePRReview(repo config.RepoConfig, p *ghPayload, senderLogin, senderType string) {
	if p.PullRequest == nil || p.Review == nil || !isSameRepoHead(repo, p.PullRequest.Head.Repo) {
		return
	}
	switch p.Action {
	case "submitted", "edited", "dismissed":
	default:
		return
	}
	if p.Action == "dismissed" {
		// Dismissing a review requires repo write access; review.author_association
		// belongs to the original reviewer, not the dismisser.
		if strings.EqualFold(senderType, "Bot") && !h.isAllowedBot(repo, senderLogin) {
			return
		}
	} else if !h.isTrustedActor(repo, senderLogin, senderType, p.Review.AuthorAssociation) {
		return
	}
	key := h.resolveKey(repo, p.PullRequest.Head.Ref)
	if key == "" {
		return
	}
	state := strings.ReplaceAll(strings.ToLower(p.Review.State), "_", " ")
	var parts []string
	switch p.Action {
	case "edited":
		parts = append(parts, "Review edited.")
	case "dismissed":
		parts = append(parts, "Review dismissed; it no longer asks for anything.")
	}
	if state != "" {
		parts = append(parts, "Review state: "+state+".")
	}
	// Never copy Review.Body on dismissed events: the review may have been authored
	// by an untrusted external user even though a trusted maintainer dismissed it.
	if p.Action != "dismissed" {
		if body := strings.TrimSpace(p.Review.Body); body != "" {
			parts = append(parts, body)
		}
	}
	link := p.Review.HTMLURL
	if link == "" {
		link = p.PullRequest.HTMLURL
	}
	h.enqueueWake(key, coordinator.WakeEvent{
		RepoGitHub: repo.GitHub,
		Source:     "GitHub PR review",
		Event:      "pull_request_review " + p.Action,
		Actor:      senderLogin,
		Link:       link,
		Body:       strings.Join(parts, "\n\n"),
	})
}

func (h *WebhookHandler) handlePRReviewComment(repo config.RepoConfig, p *ghPayload, senderLogin, senderType string) {
	if p.PullRequest == nil || p.Comment == nil || !isSameRepoHead(repo, p.PullRequest.Head.Repo) {
		return
	}
	if p.Action != "created" && p.Action != "edited" {
		return
	}
	if !h.isTrustedActor(repo, senderLogin, senderType, p.Comment.AuthorAssociation) {
		return
	}
	key := h.resolveKey(repo, p.PullRequest.Head.Ref)
	if key == "" {
		return
	}
	var parts []string
	if p.Action == "edited" {
		parts = append(parts, "Comment edited.")
	}
	if loc := formatLocation(p.Comment.Path, p.Comment.Line, p.Comment.OriginalLine); loc != "" {
		parts = append(parts, loc)
	}
	if body := strings.TrimSpace(p.Comment.Body); body != "" {
		parts = append(parts, body)
	}
	link := p.Comment.HTMLURL
	if link == "" {
		link = p.PullRequest.HTMLURL
	}
	h.enqueueWake(key, coordinator.WakeEvent{
		RepoGitHub: repo.GitHub,
		Source:     "GitHub inline review comment",
		Event:      "pull_request_review_comment " + p.Action,
		Actor:      senderLogin,
		Link:       link,
		Body:       strings.Join(parts, "\n\n"),
	})
}

func (h *WebhookHandler) handlePRReviewThread(repo config.RepoConfig, p *ghPayload, senderLogin, senderType string) {
	if p.PullRequest == nil || !isSameRepoHead(repo, p.PullRequest.Head.Repo) {
		return
	}
	if p.Action != "resolved" && p.Action != "unresolved" {
		return
	}
	// Reject unallowed bots; GitHub already restricts resolving/unresolving to collaborators/PR author.
	if strings.EqualFold(senderType, "Bot") && !h.isAllowedBot(repo, senderLogin) {
		return
	}
	key := h.resolveKey(repo, p.PullRequest.Head.Ref)
	if key == "" {
		return
	}
	link := p.PullRequest.HTMLURL
	header := fmt.Sprintf("Review thread %s.", p.Action)
	// Never copy thread comment bodies: the first comment may have been authored
	// by an untrusted external user even though a trusted maintainer resolved/unresolved it.
	if p.Thread != nil && len(p.Thread.Comments) > 0 {
		first := p.Thread.Comments[0]
		if first.HTMLURL != "" {
			link = first.HTMLURL
		}
		if loc := formatLocation(first.Path, first.Line, first.OriginalLine); loc != "" {
			header = fmt.Sprintf("Review thread %s at %s.", p.Action, loc)
		}
	}
	h.enqueueWake(key, coordinator.WakeEvent{
		RepoGitHub: repo.GitHub,
		Source:     "GitHub review thread",
		Event:      "pull_request_review_thread " + p.Action,
		Actor:      senderLogin,
		Link:       link,
		Body:       header,
	})
}

func (h *WebhookHandler) handleIssueComment(repo config.RepoConfig, p *ghPayload, senderLogin, senderType string) {
	if p.Issue == nil || p.Comment == nil || len(p.Issue.PullRequest) == 0 || string(p.Issue.PullRequest) == "null" {
		return
	}
	if p.Action != "created" && p.Action != "edited" {
		return
	}
	// Cheap trust check BEFORE making the read-only GitHub REST lookup.
	if !h.isTrustedActor(repo, senderLogin, senderType, p.Comment.AuthorAssociation) {
		return
	}
	if h.client == nil {
		h.logger.Warn("github client unavailable for issue_comment lookup", "repo", repo.GitHub, "pr", p.Issue.Number)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	pr, err := h.client.GetPullRequest(ctx, repo.GitHub, p.Issue.Number)
	cancel()
	if err != nil {
		h.logger.Warn("github PR lookup for issue_comment failed", "repo", repo.GitHub, "pr", p.Issue.Number, "err", err)
		return
	}
	if pr.HeadRepo == "" || !strings.EqualFold(pr.HeadRepo, repo.GitHub) {
		return
	}
	key := h.resolveKey(repo, pr.HeadRef)
	if key == "" {
		return
	}
	var parts []string
	if p.Action == "edited" {
		parts = append(parts, "Comment edited.")
	}
	if body := strings.TrimSpace(p.Comment.Body); body != "" {
		parts = append(parts, body)
	}
	link := p.Comment.HTMLURL
	if link == "" {
		link = p.Issue.HTMLURL
	}
	h.enqueueWake(key, coordinator.WakeEvent{
		RepoGitHub: repo.GitHub,
		Source:     "GitHub PR comment",
		Event:      "issue_comment " + p.Action,
		Actor:      senderLogin,
		Link:       link,
		Body:       strings.Join(parts, "\n\n"),
	})
}

func (h *WebhookHandler) handlePullRequest(repo config.RepoConfig, p *ghPayload, senderLogin, senderType string) {
	if p.PullRequest == nil || !isSameRepoHead(repo, p.PullRequest.Head.Repo) {
		return
	}
	key := h.resolveKey(repo, p.PullRequest.Head.Ref)
	if key == "" {
		return
	}

	var body string
	switch p.Action {
	case "closed":
		// Merged PRs rely on Linear's GitHub integration moving the Issue to Done.
		if p.PullRequest.Merged {
			return
		}
		body = "Pull request closed without merging."
	case "reopened":
		body = "Pull request reopened."
	case "converted_to_draft":
		body = "Pull request converted to draft."
	case "ready_for_review":
		body = "Pull request marked ready for review."
	case "dequeued":
		body = "Pull request removed from merge queue."
		if p.Reason != "" {
			body += " Reason: " + p.Reason + "."
		}
	case "edited":
		// Reject unallowed Bots (e.g. title/bookkeeping apps) and untrusted self-edits.
		// Note: pull_request.author_association belongs to the PR creator, not necessarily sender;
		// non-author human editors on a same-repo PR already hold collaborator/triage access on GitHub.
		if strings.EqualFold(senderType, "Bot") {
			if !h.isAllowedBot(repo, senderLogin) {
				return
			}
		} else if p.PullRequest.User == nil || strings.EqualFold(p.PullRequest.User.Login, senderLogin) {
			if !h.isTrustedActor(repo, senderLogin, senderType, p.PullRequest.AuthorAssociation) {
				return
			}
		}
		body = describePREdit(p.Changes, p.PullRequest)
		if body == "" {
			return
		}
	default:
		return
	}

	h.enqueueWake(key, coordinator.WakeEvent{
		RepoGitHub: repo.GitHub,
		Source:     "GitHub pull_request",
		Event:      "pull_request " + p.Action,
		Actor:      senderLogin,
		Link:       p.PullRequest.HTMLURL,
		Body:       body,
	})
}

func describePREdit(changes map[string]any, pr *ghPullRequest) string {
	if len(changes) == 0 {
		return ""
	}
	var lines []string
	if _, ok := changes["title"]; ok {
		lines = append(lines, "Title changed to: "+pr.Title)
	}
	if _, ok := changes["body"]; ok {
		lines = append(lines, "PR description body edited.")
	}
	if _, ok := changes["base"]; ok {
		lines = append(lines, "Base branch changed to: "+pr.Base.Ref)
	}
	return strings.Join(lines, "\n")
}

func (h *WebhookHandler) handleWorkflowRun(repo config.RepoConfig, p *ghPayload) {
	if p.Action != "completed" || p.WorkflowRun == nil {
		return
	}
	wr := p.WorkflowRun
	switch strings.ToLower(wr.Conclusion) {
	case "failure", "timed_out", "action_required":
	default:
		// Skip green/neutral/skipped/cancelled runs.
		return
	}
	if !isSameRepoHead(repo, wr.HeadRepository) {
		return
	}

	key := h.resolveKey(repo, wr.HeadBranch)
	prNum := 0
	for _, pr := range wr.PullRequests {
		if pr.Head.Ref == wr.HeadBranch {
			prNum = pr.Number
			// Drop stale CI failure if the webhook's attached PR already moved to a newer SHA.
			if pr.Head.SHA != "" && wr.HeadSHA != "" && pr.Head.SHA != wr.HeadSHA {
				h.logger.Debug("dropping stale workflow_run webhook", "repo", repo.GitHub, "issue", key, "pr", prNum, "workflow_sha", wr.HeadSHA, "pr_sha", pr.Head.SHA)
				return
			}
			break
		}
	}
	if key == "" {
		return
	}

	// Double-check against current PR head.sha when a PR number & GitHub client are available
	// so late failures from superseded force-pushes never wake the agent.
	if prNum > 0 && wr.HeadSHA != "" && h.client != nil && h.client.auth != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		prInfo, err := h.client.GetPullRequest(ctx, repo.GitHub, prNum)
		cancel()
		if err != nil {
			h.logger.Warn("github PR lookup for stale workflow_run check failed; proceeding with wake", "repo", repo.GitHub, "issue", key, "pr", prNum, "err", err)
		} else if prInfo.HeadSHA != "" && prInfo.HeadSHA != wr.HeadSHA {
			h.logger.Debug("dropping stale workflow_run webhook", "repo", repo.GitHub, "issue", key, "pr", prNum, "workflow_sha", wr.HeadSHA, "pr_sha", prInfo.HeadSHA)
			return
		}
	}

	body := fmt.Sprintf("Workflow %q finished with conclusion: %s.", wr.Name, wr.Conclusion)
	if wr.HeadSHA != "" {
		body += fmt.Sprintf("\nCommit: %s", wr.HeadSHA)
	}
	h.enqueueWake(key, coordinator.WakeEvent{
		RepoGitHub: repo.GitHub,
		Source:     "GitHub CI failure",
		Event:      fmt.Sprintf("workflow_run %s (%s)", wr.Name, wr.Conclusion),
		Link:       wr.HTMLURL,
		Body:       body,
	})
}

func (h *WebhookHandler) handlePush(repo config.RepoConfig, p *ghPayload) {
	if p.Deleted || p.Ref != "refs/heads/"+repo.DefaultBranch {
		return
	}
	if h.client == nil {
		h.logger.Warn("github client unavailable for push conflict check", "repo", repo.GitHub)
		return
	}
	if len(h.sink.ActiveIssueKeysForRepo(repo.GitHub, config.MergePolicyPR)) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conflicting, err := h.client.ConflictingPRs(ctx, repo.GitHub, repo.DefaultBranch, func(branch string) string {
		return h.resolveKey(repo, branch)
	})
	if err != nil {
		h.logger.Warn("github mergeability check failed after push to default branch", "repo", repo.GitHub, "err", err)
		return
	}

	var subjects []string
	for i, c := range p.Commits {
		if i >= 10 {
			break
		}
		firstLine, _, _ := strings.Cut(strings.TrimSpace(c.Message), "\n")
		if firstLine != "" {
			subjects = append(subjects, "- "+firstLine)
		}
	}
	commitSummary := strings.Join(subjects, "\n")

	for key, pr := range conflicting {
		body := fmt.Sprintf("`%s` advanced and PR #%d now has merge conflicts (`%s`). Please fetch, rebase onto `origin/%s`, resolve conflicts, and force-push with lease.",
			repo.DefaultBranch, pr.Number, pr.State, repo.DefaultBranch)
		if commitSummary != "" {
			body += "\n\nRecent commits on " + repo.DefaultBranch + ":\n" + commitSummary
		}
		h.enqueueWake(key, coordinator.WakeEvent{
			RepoGitHub: repo.GitHub,
			Source:     "GitHub merge conflict",
			Event:      fmt.Sprintf("push to %s left PR #%d conflicting", repo.DefaultBranch, pr.Number),
			Link:       fmt.Sprintf("https://github.com/%s/pull/%d", repo.GitHub, pr.Number),
			Body:       body,
		})
	}
}

func formatLocation(path string, line, origLine int) string {
	if path == "" {
		return ""
	}
	ln := line
	if ln <= 0 {
		ln = origLine
	}
	if ln > 0 {
		return fmt.Sprintf("%s:%d", path, ln)
	}
	return path
}
