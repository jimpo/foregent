package coordinator

import (
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/linear"
)

var (
	repoTagRe    = regexp.MustCompile(`(?i)\[repo=([A-Za-z0-9_.-]+)(?:#([A-Za-z0-9_./-]+))?\]`)
	harnessTagRe = regexp.MustCompile(`(?i)\[harness=([A-Za-z0-9_.-]+)\]`)
	modelTagRe   = regexp.MustCompile(`(?i)\[model=([^\s\]]+)\]`)
)

// IssueTags holds parsed description override tags.
type IssueTags struct {
	Repo       string
	BaseBranch string
	Harness    string
	Model      string
}

// ParseIssueTags extracts [repo=...], [repo=...#branch], [harness=...], and [model=...] tags.
func ParseIssueTags(description string) IssueTags {
	var tags IssueTags
	if m := repoTagRe.FindStringSubmatch(description); len(m) >= 2 {
		tags.Repo = m[1]
		if len(m) >= 3 {
			tags.BaseBranch = m[2]
		}
	}
	if m := harnessTagRe.FindStringSubmatch(description); len(m) >= 2 {
		tags.Harness = strings.ToLower(m[1])
	}
	if m := modelTagRe.FindStringSubmatch(description); len(m) >= 2 {
		tags.Model = m[1]
	}
	return tags
}

// ResolveRepo determines which configured Repo handles an Issue using the precedence:
// existingRepo -> [repo=...] tag -> labels -> projects -> teams -> single-Repo catch-all.
// Returns (repo, baseBranchOverride, matched).
func ResolveRepo(cfg *config.Config, existingRepo string, issue *linear.Issue, tags IssueTags) (config.RepoConfig, string, bool) {
	if existingRepo != "" {
		if r, ok := cfg.Repos[existingRepo]; ok {
			return r, tags.BaseBranch, true
		}
	}
	if tags.Repo != "" {
		if r, ok := findRepoByName(cfg, tags.Repo); ok {
			return r, tags.BaseBranch, true
		}
	}

	names := sortedRepoNames(cfg)

	// Labels
	if issue != nil && len(issue.Labels) > 0 {
		for _, name := range names {
			r := cfg.Repos[name]
			if anyCaseInsensitiveMatch(issue.Labels, r.Routing.Labels) {
				return r, tags.BaseBranch, true
			}
		}
	}
	// Projects
	if issue != nil && issue.ProjectName != "" {
		for _, name := range names {
			r := cfg.Repos[name]
			if containsCaseInsensitive(r.Routing.Projects, issue.ProjectName) {
				return r, tags.BaseBranch, true
			}
		}
	}
	// Teams
	if issue != nil && issue.TeamKey != "" {
		for _, name := range names {
			r := cfg.Repos[name]
			if containsCaseInsensitive(r.Routing.Teams, issue.TeamKey) {
				return r, tags.BaseBranch, true
			}
		}
	}
	// Single-Repo catch-all
	if len(cfg.Repos) == 1 {
		return cfg.Repos[names[0]], tags.BaseBranch, true
	}
	return config.RepoConfig{}, "", false
}

// MatchRepoSelection statelessly matches a user's elicitation reply ONLY against
// an exact Repo name, exact GitHub slug, or exact "name (owner/repo)" format.
func MatchRepoSelection(cfg *config.Config, reply string) (config.RepoConfig, bool) {
	trimmed := strings.TrimSpace(strings.Trim(reply, "`"))
	if trimmed == "" {
		return config.RepoConfig{}, false
	}
	if r, ok := findRepoByName(cfg, trimmed); ok {
		return r, true
	}
	if r, ok := cfg.RepoByGitHub(trimmed); ok {
		return r, true
	}
	for name, r := range cfg.Repos {
		if strings.EqualFold(trimmed, fmt.Sprintf("%s (%s)", name, r.GitHub)) {
			return r, true
		}
	}
	return config.RepoConfig{}, false
}

func findRepoByName(cfg *config.Config, name string) (config.RepoConfig, bool) {
	if r, ok := cfg.Repos[name]; ok {
		return r, true
	}
	for k, r := range cfg.Repos {
		if strings.EqualFold(k, name) {
			return r, true
		}
	}
	return config.RepoConfig{}, false
}

func sortedRepoNames(cfg *config.Config) []string {
	names := make([]string, 0, len(cfg.Repos))
	for name := range cfg.Repos {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func containsCaseInsensitive(list []string, target string) bool {
	for _, item := range list {
		if strings.EqualFold(item, target) {
			return true
		}
	}
	return false
}

func anyCaseInsensitiveMatch(a, b []string) bool {
	for _, x := range a {
		if containsCaseInsensitive(b, x) {
			return true
		}
	}
	return false
}
