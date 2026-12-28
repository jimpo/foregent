# Foregent

An autonomous multi-agent coding system that bridges Linear and GitHub webhooks to distributed execution workers running CLI coding harnesses.

## Language

**Coordinator**:
The central Kubernetes service that receives Linear and GitHub webhooks, resolves routing, streams Linear activities, and dispatches work to connected workers.
_Avoid_: Bridge, orchestrator, server

**Worker**:
A connected execution host that manages local git repositories, worktrees, and dotfiles overlays, and drives coding harnesses on behalf of the Coordinator.
_Avoid_: Node, runner, agent

**Harness**:
A CLI coding runtime executed by a Worker (`agy`, `claude`, `codex`, or `pi`).
_Avoid_: Provider, runner, agent

**Issue**:
A Linear work item tracked and acted on by Foregent.
_Avoid_: Ticket, task

**Session**:
A Linear `AgentSession` together with Foregent's active binding for it.
_Avoid_: Conversation, thread

**Primary Session**:
The delegated Session on an Issue that receives Issue-level wakes (such as GitHub PR events and sub-issue completions), falling back to the most recent Session if none was delegated.
_Avoid_: Main session, default session

**Harness Thread**:
A Harness's underlying resumable conversation or thread state on a Worker.
_Avoid_: Session, chat

**Turn**:
A single execution cycle of a Harness from an incoming prompt or wake until the Harness yields or is stopped.
_Avoid_: Run, job

**Worktree**:
The per-Issue `git worktree` checkout on a Worker. Reserves "workspace" strictly for Linear's workspace.
_Avoid_: Workspace

**Repo**:
A GitHub repository configured in the Coordinator's catalog. Reserves "project" strictly for Linear's Project.
_Avoid_: Project

**Dotfiles Overlay**:
A read-only Git repository or subdirectory symlinked into a Worktree via `dotlink`.
_Avoid_: Worktreeinclude, dotfiles repo

**Merge Policy**:
A Repo's configured strategy for landing changes (`pr` or `direct-push`).
_Avoid_: Mode, landing mode
