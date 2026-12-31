package coordinator_test

import (
	"strings"
	"testing"

	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/coordinator"
	"github.com/jimpo/foregent/internal/linear"
)

func TestBuildInitialPromptTemplates(t *testing.T) {
	issue := &linear.Issue{Identifier: "JIM-349", Title: "Prompt template"}

	t.Run("pr default base", func(t *testing.T) {
		repo := config.RepoConfig{
			Name:          "foregent",
			GitHub:        "jimpo/foregent",
			DefaultBranch: "main",
			MergePolicy:   config.MergePolicyPR,
		}
		got := coordinator.BuildInitialPrompt(repo, issue, "foregent/jim-349", "main", nil, false, "")
		for _, want := range []string{
			"<foregent_instructions>\n",
			"</foregent_instructions>\n\n<repo_context>\n",
			"FOREGENT.md",
			"`foregent-worker` and `implement`",
			"file://",
			"https://github.com/<owner>/<repo>/blob/<ref>/<path>",
			"fetch and rebase onto `origin/main`,",
			"push branch `foregent/jim-349`",
			"`gh pr create`",
			"credentials or environment tokens",
		} {
			if !strings.Contains(got, want) {
				t.Fatalf("pr default-base prompt missing %q:\n%s", want, got)
			}
		}
		for _, unwanted := range []string{
			"--base",
			"does not exist yet",
			"foregent worker plan",
			"foregent worker activity",
			"linearis issues create",
		} {
			if strings.Contains(got, unwanted) {
				t.Fatalf("pr default-base prompt unexpectedly included %q:\n%s", unwanted, got)
			}
		}
	})

	t.Run("pr non-default base", func(t *testing.T) {
		repo := config.RepoConfig{
			Name:          "foregent",
			GitHub:        "jimpo/foregent",
			DefaultBranch: "main",
			MergePolicy:   config.MergePolicyPR,
		}
		got := coordinator.BuildInitialPrompt(repo, issue, "foregent/jim-349-child", "foregent/jim-349", nil, false, "")
		for _, want := range []string{
			"fetch and rebase onto `origin/foregent/jim-349` (if `origin/foregent/jim-349` does not exist yet, use `origin/main`),",
			"`gh pr create --base foregent/jim-349`",
		} {
			if !strings.Contains(got, want) {
				t.Fatalf("pr non-default-base prompt missing %q:\n%s", want, got)
			}
		}
	})

	t.Run("direct-push", func(t *testing.T) {
		repo := config.RepoConfig{
			Name:          "foregent",
			GitHub:        "jimpo/foregent",
			DefaultBranch: "main",
			MergePolicy:   config.MergePolicyDirectPush,
		}
		got := coordinator.BuildInitialPrompt(repo, issue, "foregent/jim-349", "main", nil, false, "")
		for _, want := range []string{
			"Merge policy is `direct-push`",
			"`origin/main`",
			"`git push origin HEAD:main`",
			"`linearis issues update`",
		} {
			if !strings.Contains(got, want) {
				t.Fatalf("direct-push prompt missing %q:\n%s", want, got)
			}
		}
		if strings.Contains(got, "gh pr create") {
			t.Fatalf("direct-push prompt unexpectedly mentioned gh pr create:\n%s", got)
		}
	})
}

func TestBuildInitialPromptAssignee(t *testing.T) {
	repo := config.RepoConfig{
		Name:          "foregent",
		GitHub:        "jimpo/foregent",
		DefaultBranch: "main",
		MergePolicy:   config.MergePolicyPR,
	}

	t.Run("assignee with name and id", func(t *testing.T) {
		issue := &linear.Issue{
			Identifier: "JIM-352",
			Title:      "Inherit assignee",
			State:      linear.WorkflowState{Name: "In Progress", Type: "started"},
			Assignee:   &linear.User{ID: "user-human-1", Name: "Jim Posen"},
		}
		got := coordinator.BuildInitialPrompt(repo, issue, "foregent/jim-352", "main", nil, false, "")
		if !strings.Contains(got, "Assignee: Jim Posen\n") {
			t.Fatalf("expected Assignee line with name:\n%s", got)
		}
	})

	t.Run("assignee with id only", func(t *testing.T) {
		issue := &linear.Issue{
			Identifier: "JIM-352",
			Title:      "Inherit assignee",
			Assignee:   &linear.User{ID: "user-human-1"},
		}
		got := coordinator.BuildInitialPrompt(repo, issue, "foregent/jim-352", "main", nil, false, "")
		if !strings.Contains(got, "Assignee: user-human-1\n") {
			t.Fatalf("expected Assignee fallback to ID:\n%s", got)
		}
	})

	t.Run("unassigned", func(t *testing.T) {
		issue := &linear.Issue{
			Identifier: "JIM-352",
			Title:      "Inherit assignee",
		}
		got := coordinator.BuildInitialPrompt(repo, issue, "foregent/jim-352", "main", nil, false, "")
		if strings.Contains(got, "Assignee:") {
			t.Fatalf("unexpected Assignee line for unassigned issue:\n%s", got)
		}
	})
}
