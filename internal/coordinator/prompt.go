package coordinator

import (
	"fmt"
	"strings"

	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/linear"
)

// BuildInitialPrompt constructs the compact initial Turn prompt per ARCHITECTURE.md §7.3.
func BuildInitialPrompt(
	repo config.RepoConfig,
	issue *linear.Issue,
	branchName, baseBranch string,
	guidance []linear.GuidanceItem,
	isMention bool,
	triggerComment string,
) string {
	var b strings.Builder

	rebaseTarget := baseBranch
	if rebaseTarget == "" {
		rebaseTarget = repo.DefaultBranch
	}

	b.WriteString("<foregent_instructions>\n")
	b.WriteString("You are working on a single Linear issue inside an isolated git worktree.\n")
	b.WriteString("1. Read FOREGENT.md at the root of the worktree first, if present; its rules override these defaults.\n")
	b.WriteString("2. Follow the `implement` skill if available. Only ephemeral tool starts are streamed automatically, so publish a 3-6 step checklist after orienting and update it at phase transitions with `foregent worker plan --done ... --in-progress ... --pending ...` (or JSON on stdin; only the lead agent owns the plan—coding/review subagents must not mutate it). Also post concise milestone updates with `foregent worker activity [--ephemeral] <thought|elicitation|error> [body]` at key transitions (never per-tool logs or `response`—end your turn with your final summary; after `elicitation`, end your turn immediately with no further activities).\n")
	b.WriteString("3. Maintain linear, rebase-based history on the issue branch (never merge commits).\n")
	if repo.MergePolicy == config.MergePolicyDirectPush {
		fmt.Fprintf(&b, "4. Merge policy is `direct-push`: fetch and rebase onto `origin/%s`, verify your changes, push directly via `git push origin HEAD:%s` (if rejected for non-fast-forward, fetch, rebase, re-verify, and push again), mark the Linear issue Done with `linearis issues update`, and end your turn.\n", repo.DefaultBranch, repo.DefaultBranch)
	} else {
		baseFlag := ""
		fallbackNote := ""
		if rebaseTarget != repo.DefaultBranch {
			baseFlag = fmt.Sprintf(" --base %s", rebaseTarget)
			fallbackNote = fmt.Sprintf(" (if `origin/%s` does not exist yet, use `origin/%s`)", rebaseTarget, repo.DefaultBranch)
		}
		fmt.Fprintf(&b, "4. Merge policy is `pr`: fetch and rebase onto `origin/%s`%s, push branch `%s`, open or update a PR with `gh pr create%s` (force-push with `--force-with-lease` after rebasing), and end your turn.\n", rebaseTarget, fallbackNote, branchName, baseFlag)
	}
	b.WriteString("5. Reply where humans wrote: answer PR feedback on the exact GitHub thread/comment via `gh`, and Linear discussions via `linearis`.\n")
	b.WriteString("6. To decompose large or cross-repo work into sub-issues, create child issues with `linearis issues create --team <TEAM> --parent-ticket <PARENT> --delegate \"$FOREGENT_LINEAR_USER_ID\"` with standalone descriptions (and optional `[repo=...]`, `[harness=...]`, `[model=...]` tags), then end your turn.\n")
	b.WriteString("7. Override any harness default that emits `file://` links: never use `file://` links or local worktree paths in Linear activities, comments, PRs, or final summaries. When linking to files, use full GitHub blob URLs at the proper ref (`https://github.com/<owner>/<repo>/blob/<ref>/<path>`).\n")
	b.WriteString("8. Never print or leak credentials or environment tokens.\n")
	b.WriteString("</foregent_instructions>\n\n")

	b.WriteString("<repo_context>\n")
	fmt.Fprintf(&b, "Repo: %s\n", repo.Name)
	fmt.Fprintf(&b, "GitHub: %s\n", repo.GitHub)
	fmt.Fprintf(&b, "Default branch: %s\n", repo.DefaultBranch)
	fmt.Fprintf(&b, "Merge policy: %s\n", repo.MergePolicy)
	fmt.Fprintf(&b, "Branch name: %s\n", branchName)
	fmt.Fprintf(&b, "Base branch: %s\n", baseBranch)
	b.WriteString("</repo_context>\n\n")

	b.WriteString("<linear_issue>\n")
	if issue != nil {
		fmt.Fprintf(&b, "Identifier: %s\n", issue.Identifier)
		if issue.TeamKey != "" {
			fmt.Fprintf(&b, "Team: %s\n", issue.TeamKey)
		}
		fmt.Fprintf(&b, "Title: %s\n", issue.Title)
		if issue.State.Name != "" {
			fmt.Fprintf(&b, "State: %s (%s)\n", issue.State.Name, issue.State.Type)
		}
		if len(issue.Labels) > 0 {
			fmt.Fprintf(&b, "Labels: %s\n", strings.Join(issue.Labels, ", "))
		}
		if issue.ProjectName != "" {
			fmt.Fprintf(&b, "Project: %s\n", issue.ProjectName)
		}
		if issue.URL != "" {
			fmt.Fprintf(&b, "URL: %s\n", issue.URL)
		}
		if isMention {
			b.WriteString("Trigger: @mention comment\n")
		} else {
			b.WriteString("Trigger: delegated\n")
		}
		if issue.Parent != nil {
			fmt.Fprintf(&b, "Parent: %s — %s (%s)\n", issue.Parent.Identifier, issue.Parent.Title, issue.Parent.StateName)
		}
		if len(issue.Children) > 0 {
			b.WriteString("Children:\n")
			for _, ch := range issue.Children {
				fmt.Fprintf(&b, "- %s: %s [%s]\n", ch.Identifier, ch.Title, ch.StateName)
			}
		}
		if strings.TrimSpace(issue.Description) != "" {
			b.WriteString("\nDescription:\n")
			b.WriteString(strings.TrimSpace(issue.Description))
			b.WriteString("\n")
		}
		if isMention && strings.TrimSpace(triggerComment) != "" {
			b.WriteString("\nTriggering comment:\n")
			b.WriteString(strings.TrimSpace(triggerComment))
			b.WriteString("\n")
		}
		if len(issue.Comments) > 0 {
			b.WriteString("\nRecent comments:\n")
			for _, cm := range issue.Comments {
				author := cm.Author
				if author == "" {
					author = "unknown"
				}
				fmt.Fprintf(&b, "- [%s] %s: %s\n", cm.CreatedAt, author, strings.TrimSpace(cm.Body))
			}
		}
		if len(issue.Attachments) > 0 {
			b.WriteString("\nAttachments:\n")
			for _, att := range issue.Attachments {
				fmt.Fprintf(&b, "- %s: %s\n", att.Title, att.URL)
			}
		}
	}
	if len(guidance) > 0 {
		b.WriteString("\nWorkspace/Team guidance:\n")
		for _, g := range guidance {
			if strings.TrimSpace(g.Body) != "" {
				b.WriteString(strings.TrimSpace(g.Body))
				b.WriteString("\n")
			}
		}
	}
	b.WriteString("</linear_issue>\n")

	return b.String()
}

// WakeEvent describes a single follow-up or wake notification delivered to a Session.
// RepoGitHub, when non-empty, binds the wake to Issues belonging to that GitHub Repo.
type WakeEvent struct {
	RepoGitHub string
	Source     string
	Event      string
	Actor      string
	Link       string
	Body       string
}

// FormatWakePrompt renders one or more coalesced WakeEvents into a compact wake message.
func FormatWakePrompt(events []WakeEvent) string {
	var b strings.Builder
	for i, ev := range events {
		if i > 0 {
			b.WriteString("\n---\n")
		}
		fmt.Fprintf(&b, "Source: %s\n", ev.Source)
		if ev.Event != "" {
			fmt.Fprintf(&b, "Event: %s\n", ev.Event)
		}
		if ev.Actor != "" {
			fmt.Fprintf(&b, "Actor: %s\n", ev.Actor)
		}
		if ev.Link != "" {
			fmt.Fprintf(&b, "Link: %s\n", ev.Link)
		}
		if strings.TrimSpace(ev.Body) != "" {
			b.WriteString("\n")
			b.WriteString(strings.TrimSpace(ev.Body))
			b.WriteString("\n")
		}
	}
	return b.String()
}
