package config

import (
	"fmt"
	"os"
	"strings"

	"github.com/BurntSushi/toml"
)

const (
	MergePolicyPR         = "pr"
	MergePolicyDirectPush = "direct-push"
)

// Config is the Coordinator TOML configuration loaded once at startup.
type Config struct {
	DefaultHarness    string                `toml:"default_harness"`
	DefaultModel      string                `toml:"default_model"`
	DefaultModels     map[string]string     `toml:"default_models"`
	GitHubBotUsername string                `toml:"github_bot_username"`
	AllowedGitHubBots []string              `toml:"allowed_github_bots"`
	DebounceSeconds   int                   `toml:"debounce_seconds"`
	Repos             map[string]RepoConfig `toml:"repos"`
}

// RepoConfig describes a single configured GitHub Repo in the Coordinator catalog.
type RepoConfig struct {
	Name              string            `toml:"-"`
	GitHub            string            `toml:"github"`
	DefaultBranch     string            `toml:"default_branch"`
	MergePolicy       string            `toml:"merge_policy"`
	DefaultHarness    string            `toml:"default_harness"`
	DefaultModel      string            `toml:"default_model"`
	DefaultModels     map[string]string `toml:"default_models"`
	WorkerTags        []string          `toml:"worker_tags"`
	AllowedGitHubBots []string          `toml:"allowed_github_bots"`
	SetupCmd          string            `toml:"setup_cmd"`
	TeardownCmd       string            `toml:"teardown_cmd"`
	Routing           RoutingConfig     `toml:"routing"`
	Dotfiles          *DotfilesConfig   `toml:"dotfiles"`
}

// RoutingConfig maps Linear metadata to a Repo.
type RoutingConfig struct {
	Teams    []string `toml:"teams"`
	Projects []string `toml:"projects"`
	Labels   []string `toml:"labels"`
}

// DotfilesConfig names a read-only Dotfiles Overlay repo (and optional subdir).
type DotfilesConfig struct {
	Repo string `toml:"repo"`
	Path string `toml:"path"`
}

// Load reads and validates a Coordinator TOML config from disk.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	return Parse(data)
}

// Parse decodes and validates Coordinator TOML bytes.
func Parse(data []byte) (*Config, error) {
	var cfg Config
	md, err := toml.Decode(string(data), &cfg)
	if err != nil {
		return nil, fmt.Errorf("decode config: %w", err)
	}
	if undecoded := md.Undecoded(); len(undecoded) > 0 {
		return nil, fmt.Errorf("unknown config keys: %v", undecoded)
	}
	if err := cfg.normalizeAndValidate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) normalizeAndValidate() error {
	c.GitHubBotUsername = strings.TrimSpace(c.GitHubBotUsername)
	if c.DefaultHarness == "" {
		c.DefaultHarness = "agy"
	}
	if c.DebounceSeconds <= 0 {
		c.DebounceSeconds = 5
	}
	if len(c.Repos) == 0 {
		return fmt.Errorf("config must define at least one [repos.<name>] entry")
	}
	seenGitHub := make(map[string]string, len(c.Repos))
	for name, repo := range c.Repos {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("repo name must not be empty")
		}
		repo.Name = name
		if !isValidGitHubSlug(repo.GitHub) {
			return fmt.Errorf("repo %q: github must be in owner/name format, got %q", name, repo.GitHub)
		}
		lowerGH := strings.ToLower(repo.GitHub)
		if prev, dup := seenGitHub[lowerGH]; dup {
			return fmt.Errorf("duplicate github repo %q in [repos.%s] and [repos.%s]", repo.GitHub, prev, name)
		}
		seenGitHub[lowerGH] = name
		if repo.DefaultBranch == "" {
			repo.DefaultBranch = "main"
		}
		if repo.MergePolicy == "" {
			repo.MergePolicy = MergePolicyPR
		}
		if repo.MergePolicy != MergePolicyPR && repo.MergePolicy != MergePolicyDirectPush {
			return fmt.Errorf("repo %q: invalid merge_policy %q (want %q or %q)",
				name, repo.MergePolicy, MergePolicyPR, MergePolicyDirectPush)
		}
		if repo.Dotfiles != nil && !isValidGitHubSlug(repo.Dotfiles.Repo) {
			return fmt.Errorf("repo %q: dotfiles.repo must be in owner/name format, got %q",
				name, repo.Dotfiles.Repo)
		}
		c.Repos[name] = repo
	}
	return nil
}

func isValidGitHubSlug(s string) bool {
	parts := strings.Split(s, "/")
	return len(parts) == 2 && parts[0] != "" && parts[1] != ""
}

// ResolveHarness returns the Harness name for a Repo given an optional Issue tag override.
func (c *Config) ResolveHarness(repo RepoConfig, tagHarness string) string {
	if tagHarness != "" {
		return tagHarness
	}
	if repo.DefaultHarness != "" {
		return repo.DefaultHarness
	}
	return c.DefaultHarness
}

// ResolveModel returns the Model for a resolved Harness, ensuring a default model
// from another Harness is never applied across Harnesses.
func (c *Config) ResolveModel(repo RepoConfig, harness, tagModel string) string {
	if tagModel != "" {
		return tagModel
	}
	if m := repo.DefaultModels[harness]; m != "" {
		return m
	}
	if repo.DefaultModel != "" && repo.DefaultHarness != "" && repo.DefaultHarness == harness {
		return repo.DefaultModel
	}
	if m := c.DefaultModels[harness]; m != "" {
		return m
	}
	if c.DefaultModel != "" && c.DefaultHarness == harness {
		return c.DefaultModel
	}
	return ""
}

// RepoByGitHub finds a configured Repo by owner/name (case-insensitive).
func (c *Config) RepoByGitHub(slug string) (RepoConfig, bool) {
	for _, r := range c.Repos {
		if strings.EqualFold(r.GitHub, slug) {
			return r, true
		}
	}
	return RepoConfig{}, false
}
