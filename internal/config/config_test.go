package config

import "testing"

func TestParseAndResolveModel(t *testing.T) {
	raw := `
default_harness = "agy"
default_model = "gemini-4-neon-high"
github_bot_username = "foregent-bot"

[default_models]
claude = "sonnet"

[repos.foregent]
github = "jimpo/foregent"
merge_policy = "pr"
default_harness = "agy"

[repos.foregent.routing]
projects = ["Foregent"]
labels = ["foregent"]

[repos.foregent.dotfiles]
repo = "jimpo/dotfiles"
path = "foregent"
`
	cfg, err := Parse([]byte(raw))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if cfg.DebounceSeconds != 5 {
		t.Fatalf("DebounceSeconds = %d, want 5", cfg.DebounceSeconds)
	}
	repo := cfg.Repos["foregent"]
	if repo.Name != "foregent" || repo.DefaultBranch != "main" {
		t.Fatalf("unexpected repo defaults: %+v", repo)
	}

	// Matching harness uses default_model.
	if got := cfg.ResolveModel(repo, "agy", ""); got != "gemini-4-neon-high" {
		t.Fatalf("ResolveModel(agy) = %q, want gemini-4-neon-high", got)
	}
	// Switching to claude uses default_models[claude], never agy's default_model.
	if got := cfg.ResolveModel(repo, "claude", ""); got != "sonnet" {
		t.Fatalf("ResolveModel(claude) = %q, want sonnet", got)
	}
	// Switching to codex (no configured model) omits --model.
	if got := cfg.ResolveModel(repo, "codex", ""); got != "" {
		t.Fatalf("ResolveModel(codex) = %q, want empty", got)
	}
	// Explicit tag overrides all.
	if got := cfg.ResolveModel(repo, "codex", "gpt-6.2-sol"); got != "gpt-6.2-sol" {
		t.Fatalf("ResolveModel(codex, tag) = %q, want gpt-6.2-sol", got)
	}
}

func TestParseValidationErrors(t *testing.T) {
	cases := []struct {
		name string
		toml string
	}{
		{"no repos", `default_harness = "agy"`},
		{"bad slug", `[repos.a]` + "\n" + `github = "not-a-slug"`},
		{"bad merge policy", `[repos.a]` + "\n" + `github = "o/r"` + "\n" + `merge_policy = "automerge"`},
		{"unknown key", `bogus = true` + "\n" + `[repos.a]` + "\n" + `github = "o/r"`},
		{"bad dotfiles slug", `[repos.a]` + "\n" + `github = "o/r"` + "\n" + `[repos.a.dotfiles]` + "\n" + `repo = "bad"`},
		{"duplicate github slug", `[repos.a]` + "\n" + `github = "Org/Repo"` + "\n" + `[repos.b]` + "\n" + `github = "org/repo"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.toml)); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestBotUsernameTrimmed(t *testing.T) {
	cfg, err := Parse([]byte(`
github_bot_username = "  foregent-bot  "
[repos.a]
github = "o/r"
`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GitHubBotUsername != "foregent-bot" {
		t.Fatalf("GitHubBotUsername = %q, want trimmed", cfg.GitHubBotUsername)
	}
}

func TestExampleConfigParses(t *testing.T) {
	cfg, err := Load("../../deploy/config.example.toml")
	if err != nil {
		t.Fatalf("deploy/config.example.toml failed to load: %v", err)
	}
	if _, ok := cfg.Repos["foregent"]; !ok {
		t.Fatalf("expected foregent repo in example config")
	}
}
