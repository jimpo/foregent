# Git Worktrees Instead of Jujutsu Workspaces

Workers isolate per-Issue checkouts using `git worktree` rather than Jujutsu (`jj`) workspaces, while enforcing linear, rebase-based history through agent instructions.

## Considered Options

- **Pure `jj` workspaces** (Foregent V2's approach): aligns directly with a personal `jj` workflow, but secondary `jj` workspaces have no `.git`, breaking `gh`, raw `git`, build scripts that inspect git metadata, and harness git-root trust detection.

## Consequences

- `git`, `gh`, `dotlink`, build scripts, and all four Harnesses work natively inside every Worktree with no special workarounds.
- All Repos must be hosted on GitHub; local-only non-GitHub repositories are out of scope.
- Linear history is enforced by convention in the worker prompt (and GitHub branch rules / fast-forward pushes) rather than by a bridge-controlled `jj bookmark move`.
