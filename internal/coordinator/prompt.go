package coordinator

import (
	_ "embed"
	"fmt"
	"strings"
	"text/template"

	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/linear"
)

//go:embed prompt_instructions.md.tmpl
var initialInstructionsTmplSrc string

var initialInstructionsTmpl = template.Must(
	template.New("prompt_instructions.md.tmpl").
		Option("missingkey=error").
		Parse(initialInstructionsTmplSrc),
)

type initialInstructionsData struct {
	DirectPush     bool
	DefaultBranch  string
	RebaseTarget   string
	NonDefaultBase bool
	BranchName     string
}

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

	if err := initialInstructionsTmpl.Execute(&b, initialInstructionsData{
		DirectPush:     repo.MergePolicy == config.MergePolicyDirectPush,
		DefaultBranch:  repo.DefaultBranch,
		RebaseTarget:   rebaseTarget,
		NonDefaultBase: rebaseTarget != repo.DefaultBranch,
		BranchName:     branchName,
	}); err != nil {
		panic(fmt.Sprintf("execute initial instructions template: %v", err))
	}
	b.WriteString("\n")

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
		if issue.Assignee != nil {
			assignee := strings.TrimSpace(issue.Assignee.Name)
			if assignee == "" {
				assignee = strings.TrimSpace(issue.Assignee.ID)
			}
			if assignee != "" {
				fmt.Fprintf(&b, "Assignee: %s\n", assignee)
			}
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
