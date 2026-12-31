---
name: foregent-worker
description: >-
  Conventions for agents working on Linear issues dispatched by a Foregent Worker:
  lead-owned `foregent worker plan` checklists, high-signal `foregent worker activity`
  updates and elicitations, Linear issue state and label rules, concise plain-English
  tone and GitHub blob linking, sub-issue decomposition via `linearis`, and replying
  where humans wrote.
---

# Foregent Worker Conventions

You are running inside an isolated git worktree managed by a Foregent Worker on a single Linear issue. Follow `FOREGENT.md` at the repo root first if present; it overrides defaults.

## Plan checklist (`foregent worker plan`)

- Publish a 3–6 step checklist after orienting and update it at phase transitions:
  ```bash
  foregent worker plan \
    --done "Orient codebase" \
    --in-progress "Implement change" \
    --pending "Run checks and review" \
    --pending "Open PR"
  ```
- Repeatable flags `--done` (`--completed`), `--in-progress`, `--pending`, and `--canceled` preserve step order; or pipe a JSON array of `{"content","status"}` entries on stdin.
- Only the lead agent owns the plan; coding and review subagents must not mutate it.

## Session activities (`foregent worker activity`)

`foregent worker activity` posts directly to Linear using `FOREGENT_LINEAR_SESSION_ID` and `LINEAR_API_TOKEN` (accepting `[body]` as an argument or from stdin / `-`).

- **Non-ephemeral `thought`** (`foregent worker activity thought "<message>"`): reserve for **surprising or important findings, key decisions, or course-corrections along the way**. Do **not** post routine phase milestones — the plan checklist and automatic ephemeral updates already cover routine progress.
- **Elicitation** (`foregent worker activity elicitation "<question>"`): use only when genuinely blocked on a human decision or missing input. End your turn immediately afterward with no further activities.
- **Error** (`foregent worker activity error "<message>"`): use only for fatal/unrecoverable failures that must surface explicitly.
- **Never post per-tool logs or `response`** via `foregent worker activity` — end your turn with your final summary instead (the Coordinator posts it as the session `response`).

## Linear issue state and labels

- Read the issue and recent comments first (use `linearis` if you need full or updated details beyond `<linear_issue>`).
- Respect repo label rules (e.g., stop before coding on `design` or `investigation` issues and post findings or a proposal as a comment).
- Leave delegation state transitions (such as `In Progress` on delegation or `Done` when a PR merges) to Foregent unless you are explicitly responsible for them — e.g., marking the issue `Done` via `linearis issues update` after pushing under `direct-push`, or moving it to `In Review` when handing off a `design` or `investigation`.
- Do not change the issue's title, description, labels, or priority unless asked; record design decisions or deviations in a comment.

## Tone and links

- Write in plain English: concise, scannable, and high signal-to-noise.
- Keep links minimal — include a link only when it genuinely helps the reader.
- Never emit `file://` links or local worktree paths in Linear activities, comments, PRs, or final summaries. When linking to a file is genuinely useful, use a full GitHub blob URL at the proper ref (`https://github.com/<owner>/<repo>/blob/<ref>/<path>`).

## Replying where humans wrote

- Answer PR reviews and inline review comments on the exact GitHub thread or comment via `gh`.
- Answer Linear discussions via `linearis`.

## Sub-issue decomposition

To split large or cross-repo work into child issues, create them with `linearis` and end your turn (Foregent handles routing and parent wakeups):

```bash
linearis issues create \
  --team <TEAM> \
  --parent-ticket <PARENT> \
  ${FOREGENT_LINEAR_ASSIGNEE_ID:+--assignee="$FOREGENT_LINEAR_ASSIGNEE_ID"} \
  --delegate "$FOREGENT_LINEAR_USER_ID" \
  --description "<standalone description>" \
  "<title>"
```

- Pass `--assignee "$FOREGENT_LINEAR_ASSIGNEE_ID"` whenever set so delegated children inherit the parent's human assignee and appear in their Linear Workbench.
- Give each child a standalone description and optional `[repo=...]`, `[harness=...]`, or `[model=...]` tags as needed.
