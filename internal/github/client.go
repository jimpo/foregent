package github

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"
)

const (
	DefaultAPIURL            = "https://api.github.com"
	defaultMergeabilityTries = 4 // initial query + up to 3 retries per ARCHITECTURE.md §5.4
	defaultMergeabilityWait  = 3 * time.Second
	mergeInfoPreviewAccept   = "application/vnd.github.merge-info-preview+json"
)

var branchIssueKeyRe = regexp.MustCompile(`[A-Za-z][A-Za-z0-9]*-\d+`)

// ExtractIssueKeys returns all unique upper-cased Linear Issue key candidates
// (e.g. "JIM-42") found in a PR head branch name, preserving order.
func ExtractIssueKeys(branch string) []string {
	matches := branchIssueKeyRe.FindAllString(branch, -1)
	if len(matches) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(matches))
	out := make([]string, 0, len(matches))
	for _, m := range matches {
		u := strings.ToUpper(m)
		if !seen[u] {
			seen[u] = true
			out = append(out, u)
		}
	}
	return out
}

// ExtractIssueKey extracts the first Linear Issue key (upper-cased, e.g. "JIM-42")
// from a PR head branch name, or "" if none is present.
func ExtractIssueKey(branch string) string {
	keys := ExtractIssueKeys(branch)
	if len(keys) == 0 {
		return ""
	}
	return keys[0]
}

// PullRequestInfo is the minimal REST metadata needed for issue_comment lookup
// and stale workflow_run head_sha verification.
type PullRequestInfo struct {
	Number   int
	HeadRef  string
	HeadRepo string
	HeadSHA  string
	BaseRef  string
	HTMLURL  string
}

// ConflictingPR identifies an open PR that conflicts with the Repo's default branch.
type ConflictingPR struct {
	Number int
	State  string
}

// Client performs the Coordinator's two read-only GitHub lookups:
// 1. GET /repos/{owner}/{name}/pulls/{number} (for issue_comment & stale CI check)
// 2. GraphQL open PR mergeability query (on push to default_branch).
type Client struct {
	apiURL            string
	token             string
	httpClient        *http.Client
	MergeabilityTries int
	MergeabilityWait  time.Duration
}

// NewClient constructs a read-only GitHub API client.
func NewClient(apiURL, token string, httpClient *http.Client) *Client {
	if apiURL == "" {
		apiURL = DefaultAPIURL
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	return &Client{
		apiURL:            strings.TrimRight(apiURL, "/"),
		token:             token,
		httpClient:        httpClient,
		MergeabilityTries: defaultMergeabilityTries,
		MergeabilityWait:  defaultMergeabilityWait,
	}
}

// GetPullRequest fetches minimal head/base metadata for repoSlug#number.
func (c *Client) GetPullRequest(ctx context.Context, repoSlug string, number int) (*PullRequestInfo, error) {
	if c.token == "" {
		return nil, fmt.Errorf("GITHUB_TOKEN is not set")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/repos/%s/pulls/%d", c.apiURL, repoSlug, number), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/vnd.github+json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("get github PR %s#%d: %w", repoSlug, number, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("github PR %s#%d HTTP %d: %s", repoSlug, number, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed struct {
		Number  int    `json:"number"`
		HTMLURL string `json:"html_url"`
		Head    struct {
			Ref  string `json:"ref"`
			SHA  string `json:"sha"`
			Repo *struct {
				FullName string `json:"full_name"`
			} `json:"repo"`
		} `json:"head"`
		Base struct {
			Ref string `json:"ref"`
		} `json:"base"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("decode github PR %s#%d: %w", repoSlug, number, err)
	}
	headRepo := ""
	if parsed.Head.Repo != nil {
		headRepo = parsed.Head.Repo.FullName
	}
	return &PullRequestInfo{
		Number:   parsed.Number,
		HeadRef:  parsed.Head.Ref,
		HeadRepo: headRepo,
		HeadSHA:  parsed.Head.SHA,
		BaseRef:  parsed.Base.Ref,
		HTMLURL:  parsed.HTMLURL,
	}, nil
}

const openPRMergeabilityQuery = `
query($owner: String!, $name: String!, $base: String!) {
  repository(owner: $owner, name: $name) {
    pullRequests(
      states: OPEN, baseRefName: $base, first: 100,
      orderBy: {field: CREATED_AT, direction: DESC}
    ) {
      nodes {
        number
        headRefName
        headRepository { nameWithOwner }
        mergeable
        mergeStateStatus
      }
    }
  }
}
`

// ConflictingPRs queries open PRs targeting baseBranch in repoSlug and returns
// only those matching trackedKeys (non-fork head repo) whose mergeability is
// CONFLICTING or DIRTY. Retries while any tracked PR reports UNKNOWN.
func (c *Client) ConflictingPRs(ctx context.Context, repoSlug, baseBranch string, trackedKeys []string) (map[string]ConflictingPR, error) {
	if c.token == "" || len(trackedKeys) == 0 {
		return nil, nil
	}
	owner, name, ok := strings.Cut(repoSlug, "/")
	if !ok {
		return nil, fmt.Errorf("invalid github slug %q", repoSlug)
	}
	wanted := make(map[string]bool, len(trackedKeys))
	for _, k := range trackedKeys {
		wanted[strings.ToUpper(k)] = true
	}

	tries := c.MergeabilityTries
	if tries <= 0 {
		tries = defaultMergeabilityTries
	}
	wait := c.MergeabilityWait
	if wait <= 0 {
		wait = defaultMergeabilityWait
	}

	reqBody, err := json.Marshal(map[string]any{
		"query": openPRMergeabilityQuery,
		"variables": map[string]any{
			"owner": owner,
			"name":  name,
			"base":  baseBranch,
		},
	})
	if err != nil {
		return nil, err
	}

	var latest map[string]ConflictingPR
	for attempt := 0; attempt < tries; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				if conflicts := filterConflicting(latest); len(conflicts) > 0 {
					return conflicts, nil
				}
				return nil, ctx.Err()
			case <-timer.C:
			}
		}

		states, err := c.fetchMergeStates(ctx, repoSlug, reqBody, wanted)
		if err != nil {
			if latest != nil {
				return filterConflicting(latest), nil
			}
			return nil, err
		}
		latest = states

		anyUnknown := false
		for _, pr := range latest {
			if pr.State == "UNKNOWN" {
				anyUnknown = true
				break
			}
		}
		if !anyUnknown {
			break
		}
	}

	return filterConflicting(latest), nil
}

func (c *Client) fetchMergeStates(ctx context.Context, repoSlug string, reqBody []byte, wanted map[string]bool) (map[string]ConflictingPR, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.apiURL+"/graphql", bytes.NewReader(reqBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", mergeInfoPreviewAccept)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("post github graphql: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("github graphql HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed struct {
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
		Data struct {
			Repository *struct {
				PullRequests struct {
					Nodes []struct {
						Number         int    `json:"number"`
						HeadRefName    string `json:"headRefName"`
						HeadRepository *struct {
							NameWithOwner string `json:"nameWithOwner"`
						} `json:"headRepository"`
						Mergeable        string `json:"mergeable"`
						MergeStateStatus string `json:"mergeStateStatus"`
					} `json:"nodes"`
				} `json:"pullRequests"`
			} `json:"repository"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("decode github graphql: %w", err)
	}
	if len(parsed.Errors) > 0 && (parsed.Data.Repository == nil || len(parsed.Data.Repository.PullRequests.Nodes) == 0) {
		return nil, fmt.Errorf("github graphql error: %s", parsed.Errors[0].Message)
	}
	if parsed.Data.Repository == nil {
		return nil, nil
	}

	states := make(map[string]ConflictingPR)
	for _, node := range parsed.Data.Repository.PullRequests.Nodes {
		// Fail closed against fork PRs (including deleted forks where headRepository is null).
		if node.HeadRepository == nil || !strings.EqualFold(node.HeadRepository.NameWithOwner, repoSlug) {
			continue
		}
		key := ""
		for _, cand := range ExtractIssueKeys(node.HeadRefName) {
			if wanted[cand] {
				key = cand
				break
			}
		}
		if key == "" {
			continue
		}
		st := node.Mergeable
		if node.MergeStateStatus == "DIRTY" {
			st = "CONFLICTING"
		}
		if st != "MERGEABLE" && st != "CONFLICTING" {
			st = "UNKNOWN"
		}
		cand := ConflictingPR{Number: node.Number, State: st}
		if prev, exists := states[key]; !exists || mergeSeverity(cand.State) > mergeSeverity(prev.State) {
			states[key] = cand
		}
	}
	return states, nil
}

func mergeSeverity(state string) int {
	switch state {
	case "CONFLICTING":
		return 3
	case "UNKNOWN":
		return 2
	default:
		return 1
	}
}

func filterConflicting(all map[string]ConflictingPR) map[string]ConflictingPR {
	out := make(map[string]ConflictingPR)
	for k, v := range all {
		if v.State == "CONFLICTING" {
			out[k] = v
		}
	}
	return out
}
