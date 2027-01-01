# Foregent — Architecture

Foregent is a minimal, code-configured, Linear-driven multi-agent coding system written in Go (`module github.com/jimpo/foregent`). A stateless central **Coordinator** in Kubernetes receives Linear and GitHub webhooks and dispatches work over outbound WebSockets to connected **Workers**, which manage isolated git **Worktrees** and drive CLI coding **Harnesses** (`agy`, `claude`, `codex`, `pi`) programmatically.

This is a live design document. Canonical domain terminology lives in [GLOSSARY.md](GLOSSARY.md), and key irreversible trade-offs live in [docs/adr/](docs/adr/).

---

## 1. Motivation & Lineage

Foregent V3 distills practical lessons from running Foregent V2 alongside alternative agent orchestrators:

- **Foregent V2** (`jimpo/foregent`, Python/FastAPI) proved the value of a minimal webhook proxy where the worker machine is the security boundary, multiple agents share build caches (`sccache`) and repo clones, parked work yields CPU slots with wake-before-fork scheduling, PR review webhooks are debounced, `push` to `main` wakes only conflicting PRs, and project rules live in `FOREGENT.md`. Its pain points were coupling webhook ingress directly to the execution box (requiring `cloudflared`), relying on `herdr` TUI screen-scraping (which forced parked processes to stay alive in RAM and fought interactive trust dialogs), `jj` secondary workspaces lacking `.git` (breaking `git`, `gh`, and build scripts), and maintaining per-harness MCP configs. Coding agents bootstrapping V3 can consult `jimpo/foregent` for battle-tested webhook parsing, GraphQL mergeability queries, and worker prompt phrasing.
- **Cyrus** (`ceedaragents/cyrus`) demonstrated how good Linear's native **Agent API** (`actor=app` OAuth app with `app:assignable` and `app:mentionable`, `AgentSessionEvent`, and streaming `AgentActivity` updates) is as the primary user interface—eliminating paid bot seats and custom task-management UIs—as well as clean Repo routing, `[harness=...]`/`[model=...]` description tags, and programmatic runner streaming. Foregent deliberately diverges from Cyrus by replacing `cloudflared` + HTTP relays with a K8s-native Coordinator + outbound WebSocket Workers, dropping MCP servers in favor of CLIs (`gh`, `linearis`), keeping built-in worker instructions minimal rather than shipping a large multi-skill framework, and managing all configuration in code rather than through a web UI.
- **Optio** highlighted what to avoid: click-driven web UIs for configuring environments, uploading skills, and directing tasks. Foregent treats Linear as the only task interface (any future web UI is strictly for read-only observability) and manages environments and Repo policies entirely in code.
- **Google Agent Substrate (forward-looking):** Today's Workers are long-lived devboxes sharing `sccache` and local git clones. The Coordinator/Worker split and stateless Coordinator design intentionally keep the door open for running ephemeral Kubernetes task Workers (e.g., Agent Substrate) speaking the exact same outbound Worker protocol later.

---

## 2. Design Principles

1. **The Worker host or container is the security boundary.** Harnesses run unattended with full local tool permissions inside the Worker (no per-harness sandboxing). Long-lived Coordinator secrets (`LINEAR_CLIENT_SECRET`, `GITHUB_APP_PRIVATE_KEY`, webhook HMAC secrets, `WORKER_TOKENS`) never leave the Coordinator; Workers receive short-lived per-Turn `LINEAR_API_TOKEN` (`Bearer <app_token>`) and `GITHUB_TOKEN` (GitHub App installation token with 45–60 min runway) plus auto-discovered bot git author identity.
2. **Stateless Coordinator, Linear as source of truth** ([ADR-0001](docs/adr/0001-stateless-coordinator.md)). The Coordinator has no database. Linear holds Issue, `AgentSession`, and activity truth; Workers hold local Worktrees and Harness Threads and announce them on WebSocket connect.
3. **Git Worktrees over GitHub Repos** ([ADR-0002](docs/adr/0002-git-worktrees-over-jj.md)). Every configured Repo is hosted on GitHub. Workers isolate Issues in `git worktree` checkouts and enforce linear, rebase-based history by convention.
4. **CLIs over MCP servers** ([ADR-0003](docs/adr/0003-clis-over-mcp.md)). Agents use `gh` and `linearis` on `PATH` instead of Linear, GitHub, or Foregent MCP servers—avoiding token bloat and per-harness MCP config drift.
5. **Programmatic Harnesses over TUI multiplexing** ([ADR-0004](docs/adr/0004-programmatic-harnesses-over-herdr.md)). All four Harnesses are driven through their native streaming JSON/RPC protocols, enabling live Linear `AgentActivity` timelines, mid-Turn steering, clean `stop` interruption, and turn-based exit-and-resume.
6. **Hub-and-spoke communication.** The Coordinator and Linear are the hubs; Workers are spokes. A Harness may spawn internal subagents freely inside its Worktree, while cross-Issue or cross-Repo work decomposes into Linear sub-issues routed back through Linear and the Coordinator.
7. **Layered configuration-as-code.**
   - *Machine/container provisioning* (Nix Home Manager today; container images on K8s later): installs `foregent`, `git`, `gh`, `linearis`, `dotlink`, `sccache`, toolchains, Harnesses, shared skills (`foregent-worker` linked by `deploy/nix/worker-module.nix`, `gh`, `linearis`), and Worker credentials.
   - *Coordinator TOML config* (Git / K8s ConfigMap): Repo catalog, routing rules, `Merge Policy`, default Harness/Model, `Dotfiles Overlay` sources, `setup_cmd`/`teardown_cmd`, and `worker_tags`.
   - *Per-Repo overlays (`dotlink` + `FOREGENT.md`)*: read-only per-Repo rules, `.agents/rules`, and skills symlinked into every Worktree automatically.

---

## 3. System Topology

```
                 Linear / GitHub (webhooks)
                            │ HTTPS (HMAC-verified)
                            ▼
┌──────────────────────────────────────────────────────────┐
│  foregent coordinator (Kubernetes Deployment, stateless) │
│  • POST /webhooks/linear, POST /webhooks/github          │
│  • Linear OAuth & GitHub App installation token caches   │
│  • Repo/Harness routing & Linear select elicitations     │
│  • Per-Issue 5s debounce, Worktree lock & wake-first Q   │
│  • Normalized event → Linear AgentActivity streamer      │
│  • GET /ws/worker (WSS hub), /healthz, /api/status       │
└───────────────────────────▲──────────────────────────────┘
                            │ Outbound WSS (Bearer auth)
         ┌──────────────────┴──────────────────┐
         ▼                                     ▼
┌─────────────────────────────────┐  ┌───────────────────────────┐
│ foregent worker (sticky devbox) │  │ future K8s worker         │
│ • git repo cache & worktrees    │  │ (ephemeral / Agent        │
│ • read-only dotfiles + dotlink  │  │  Substrate, same protocol)│
│ • Harness adapters:             │  └───────────────────────────┘
│   agy / claude / codex / pi     │
│ • local sessions.json & logs/   │
└─────────────────────────────────┘
```

---

## 4. Domain Model & State Ownership

### 4.1 Cardinality

- **1 Repo → N Issues** (single Repo per Issue; multi-Repo work decomposes into sub-issues).
- **1 Issue → 1 Worktree** (keyed by Issue identifier, e.g., `JIM-42`, checked out on Linear's `issue.gitBranchName`). Turns targeting the same Issue are serialized across its single Worktree so two Harnesses never mutate files or git metadata concurrently.
- **1 Issue → N Sessions** (each Linear `AgentSession` on an Issue—whether from delegation or a separate `@mention` comment thread—is a distinct **Session**).
- **1 Session → 1 Harness Thread** (each Linear `AgentSession` maintains its own resumable Harness Thread on the Worker, keeping side `@mention` threads isolated from the main implementation context and allowing cross-Harness `@mentions` on the same Worktree).
- **Primary Session**: The Issue's delegated Session receives Issue-level wakes (GitHub PR events, Issue title/description updates, and sub-issue completions), falling back to the Issue's most recent Session if none was delegated.

### 4.2 State Ownership

| Owner | Holds | Durability |
|---|---|---|
| **Linear** | Issue truth, workflow state, `issue.parent`, `AgentSession`s, full `AgentActivity` history | Authoritative external persistence |
| **Coordinator** | Connected Workers, active/queued Turns, per-Issue debounce timers, in-memory Linear OAuth & GitHub App token caches, Issue→Worker affinity map | In-memory only (rebuilt from Worker `register` handshakes) |
| **Worker** | Cloned Repos, read-only Dotfiles Overlays, per-Issue Worktrees, Harness Thread files, `<work_root>/sessions.json`, `<work_root>/logs/<issue>/<turn>.jsonl`, unacknowledged Turn frames | Local disk |

### 4.3 Restarts & Disconnects

- **Coordinator rollout/restart:** Workers keep running in-flight Turns uninterrupted, keep all unacknowledged `turn_event`/`turn_done` frames until the Coordinator sends `ack {turn_id, seq}` (dropping only `EventThought` and `EventActionStart` frames if the bounded buffer fills, never `turn_done`), reconnect with exponential backoff, and include both their local `sessions.json` table (with `delegated`, `created_at`, `active_turn_id`) and unacknowledged frames inline inside `register`. The Coordinator reconciles `register` + unacked frames atomically, rebuilds Issue→Worker affinity, holds events for unknown Sessions for a 60s startup grace window while Workers reconnect, re-sends any in-flight `start_turn` missing from `register` (Worker deduplicates by `turn_id`), and queries Linear for the state of reported Issues to clean up any that became terminal while offline.
- **Worker restart / disconnect:** At Worker startup, any stale `active_turn_id` in `sessions.json` (whose Harness process died with the old Worker) is turned into an unacknowledged `turn_done(failed)` so Issues never stay permanently locked. While a Worker is disconnected, the Coordinator posts an ephemeral Linear `thought` (`Worker offline; queued until reconnect`) and holds follow-up events (and pending `stop_turn` commands) until that Worker reconnects. (Ephemeral K8s Worker failover is deferred until ephemeral Workers exist.)

---

## 5. End-to-End Flows

### 5.1 Linear Authentication & Inbound Webhooks

- **Authentication (`client_credentials`):** The Coordinator holds static `LINEAR_CLIENT_ID` and `LINEAR_CLIENT_SECRET` env vars, requests an `actor=app` Bearer token via `POST https://api.linear.app/oauth/token` (`grant_type=client_credentials`), caches it in memory, and refreshes proactively at least 1 day before its 30-day expiry (or on HTTP 401, coalescing concurrent refreshes) so injected Turn tokens outlive any Turn.
- **Webhook verification & timing (`POST /webhooks/linear`):** Verify `Linear-Signature` (HMAC-SHA256 over raw request bytes using `LINEAR_WEBHOOK_SECRET`), reject ancient/future `webhookTimestamp` values (permitting Linear's retry window up to 7 hours while rejecting stale/replayed requests outside it), and deduplicate via a bounded ring buffer (`256` recent entries keyed on both the verified HMAC signature and `Linear-Delivery`). Enqueue verified events and return `200` immediately (well inside Linear's 5s response timeout), performing GraphQL hydration asynchronously and posting the initial ephemeral `thought` immediately (inside Linear's 10s first-activity window).
- **Self-event filtering:** Filter own-actor events (`viewer.id`) **only** for `Issue.update` title/description edits. Never filter `AgentSessionEvent`, terminal `Issue.update` state transitions, or `Issue.remove`, because agents use the app token to mark `direct-push` Issues `Done` and to delegate child Issues.
- **Event handling:**
  - `AgentSessionEvent` (`created`):
    - Post an immediate ephemeral `thought` before GraphQL hydration.
    - Distinguish delegation from `@mention` (note Linear's quirk from Cyrus: Linear populates `agentSession.comment.body` on delegation with `"This thread is for an agent session"`).
    - On **delegation**, move the Issue to the team's first `started` workflow state (e.g., `In Progress`) *only* if its current state type is `triage`, `backlog`, or `unstarted`. Never overwrite `In Review` or `Done`, and do not change workflow state on pure `@mention` triggers.
    - Resolve Repo, Harness, and Model (§5.2) and enqueue the initial Turn.
  - `AgentSessionEvent` (`prompted`):
    - If `agentActivity.signal == "stop"` (or body is `stop`), clear queued prompts/debounced wakes for that Session and send `stop_turn` immediately (or queue it for reconnect if the Worker is offline).
    - If the Session has no Repo bound yet (stateless `select` elicitation), match the reply against configured Repo names; if matched, bind and dispatch, otherwise re-elicit.
    - Otherwise deliver the reply to the Session (steering via `steer_turn` if active, or resuming its Harness Thread).
  - `Issue` (`update`):
    - If `title` or `description` changed (`updatedFrom`) and actor is not the app's own `viewer.id`, enqueue a 5-second debounced `<issue_update>` diff to the Issue's Primary Session.
    - If `stateId` moved into a terminal state (`completed` or `canceled`):
      - If authored by the app itself while a Turn is active (e.g., `direct-push` marking `Done` before ending its Turn), mark `cleanup_pending` and run `cleanup_issue` after `turn_done` (with a safety timeout) so the final `response` is not lost.
      - If authored by a human, stop all active Turns immediately, wait for `turn_done` + activity flush, then send `cleanup_issue`.
      - If the Issue has a `parent` with an active Primary Session, wake that parent (§5.6).
  - `AppUserNotification` (`issueUnassignedFromYou`) and `Issue` (`remove`): stop all active Turns on the Issue, flush activities, and send `cleanup_issue`.

### 5.2 Routing, Scheduling & Mid-Turn Steering

- **Repo resolution precedence:**
  1. Existing Issue binding (sticky—never switch Repos mid-Issue).
  2. Issue description tag: `[repo=<name>]` or `[repo=<name>#<baseBranch>]`.
  3. Coordinator TOML routing rules: Linear `labels` → Linear `projects` → Linear `teams` → catch-all Repo (if only one Repo is configured).
  4. Fallback: post a Linear `elicitation` (`signal: select`) listing configured Repos; handled statelessly when the user's `prompted` reply arrives.
- **Harness & Model resolution precedence:**
  1. Issue description tags: `[harness=<name>]`, `[model=<id>]`.
  2. Per-Repo `default_harness` and `default_models[harness]` (or `default_model` only when using that Repo's `default_harness`).
  3. Global `default_harness` and `default_models[harness]` (or `default_model` only when using the global `default_harness`). If no default model applies to the resolved Harness, omit `--model`.
- **Worker selection (Issue→Worker affinity):**
  - Any Turn on an Issue already owned by a Worker routes to that same Worker (so a Worktree is never duplicated across Workers). If that Worker does not advertise the requested Harness, post a Linear `error` activity.
  - New Issues filter connected Workers matching the Repo's `worker_tags` and requested `harness`, then pick the **least-loaded Worker** (most free `max_concurrent_runs` slots), breaking ties toward Workers that already have the Repo cloned locally.
- **Queueing & Wake-Before-Fork:**
  - When all eligible Workers are at capacity, post an ephemeral Linear `thought` (`Queued — waiting for an available worker slot`) and hold the dispatch in memory.
  - Follow-ups/wakes for existing Sessions take priority over brand-new Issues ("wake before fork"), preserving FIFO order within each tier. The scheduler scans past queued items waiting on a busy Issue Worktree lock so they never head-of-line block unrelated Issues.
- **Steering vs. Serialization:**
  - If a Linear `prompted` reply—or a debounced GitHub wake / `<issue_update>` for the Primary Session—arrives while that **same Session** is mid-Turn, the Coordinator sends `steer_turn` with a `steer_id`. The Worker answers `steer_result {turn_id, steer_id, accepted}`. If `accepted` is false (or the Turn ends before `steer_result`), the Coordinator automatically enqueues the message as a follow-up Turn.
  - If a **different Session** on the same Issue (e.g., a side `@mention`) wants to run while another Session holds the Issue's Worktree, it waits in the Issue's per-Worktree queue until the active Turn finishes.

### 5.3 Linear Activity Streaming

The Coordinator owns lifecycle activities (initial acknowledgment, repo `select` elicitation, queued/offline notices, stop/crash fallbacks, and the final `response`/`error` on `turn_done`), while the Worker runs a periodic (~30s, configurable) summarizer over the main agent's normalized event stream using headless Claude Haiku (`claude -p --no-session-persistence --safe-mode --tools "" --model haiku`, falling back to a deterministic plain-English 1-liner if the CLI fails, times out, or is set to `none`) and emits `turn_event` (`kind: "thought", ephemeral: true`) frames. Meanwhile, the lead agent updates Linear's native `AgentSession` checklist via `foregent worker plan` (`agentSessionUpdate`) and posts high-signal `thought`/`elicitation` updates (surprising findings, key decisions, course-corrections, or human blocks—not routine milestones) via `foregent worker activity` (`FOREGENT_LINEAR_SESSION_ID` + `LINEAR_API_TOKEN`), as documented in `skills/foregent-worker/SKILL.md`. Ephemeral summary `thought` frames stream as best-effort coalesced ephemeral `thought` activities (dropping queued ephemeral items when a durable activity arrives), whereas raw Harness `action_start`, `action_end`, and non-ephemeral `thought` events are **not** mirrored to Linear (the Coordinator acks and drops them so Workers drain unacked buffers, and full raw JSONL logs stay on disk in `<work_root>/logs/`).

Before posting an ephemeral `thought` or a normal-completion `response` on `turn_done`, the Coordinator checks `agentSession.status` in Linear on the Session's serialized drain goroutine and skips posting if the Session is awaiting input (so an agent-posted `elicitation` is never clobbered even if an in-flight ephemeral summary raced with it; if the status check fails, ephemeral thoughts are skipped while final `response` falls back to posting):

| Source | Linear `AgentActivity` / `AgentSession` |
|---|---|
| Queued / Starting / Offline | `thought` (`ephemeral: true`) |
| Lead agent via `foregent worker plan` | `agentSessionUpdate` (`plan` checklist) |
| Lead agent via `foregent worker activity` | `thought` (optional `ephemeral`), `elicitation`, `error` |
| `turn_event` (`thought`, `ephemeral: true`) | `thought` (`ephemeral: true`, coalesced; skipped if `awaitingInput`) |
| `turn_event` (`action_start` / `action_end` / non-ephemeral `thought`) | Acked and dropped (logged locally in Worker JSONL; summarized on Worker) |
| `turn_done` (`completed`) with `final_text` | `response` (skipped if the Session is awaiting input) |
| `turn_done` (`interrupted`, e.g., `stop`) | `response` (`Stopped.`) |
| `error` / `turn_done` (`failed`) | `error` |
| Ambiguous Repo routing | `elicitation` (`signal: select`, `options: [...]`) |

### 5.4 GitHub Inbound Webhooks

- **Verification (`POST /webhooks/github`):** Verify `X-Hub-Signature-256` against `GITHUB_WEBHOOK_SECRET` (HMAC-SHA256 over raw bytes). Answer `401` on bad signature, `503` if secret unset, `400` on invalid JSON, `200` on all accepted or ignored deliveries.
- **GitHub App authentication:** The Coordinator holds `GITHUB_APP_ID` and `GITHUB_APP_PRIVATE_KEY` (or `GITHUB_APP_PRIVATE_KEY_FILE`), mints short-lived RS256 App JWTs, auto-discovers the App's bot identity (`<slug>[bot]` and `<user_id>+<slug>[bot]@users.noreply.github.com`) at startup via `GET /app` and `GET /users/<slug>[bot]`, and caches per-owner installation tokens (`POST /app/installations/{id}/access_tokens`, auto-discovered via `GET /app/installations` or pinned with `GITHUB_INSTALLATION_ID`). Installation tokens are refreshed proactively whenever `< 45m` remains (so every Turn gets 45–60 min of runway) and on HTTP 401.
- **PR → Issue matching:** Require the PR's head repository (`pull_request.head.repo.full_name`, or `workflow_run.head_repository.full_name`) to match the configured Repo (never accept fork PRs). Match the Issue's stored `branchName` exactly first; otherwise, use only the first Linear Issue key in the PR's head branch name (scoped to tracked Issues in that Repo, so a branch like `jim/jim-100-follow-up-to-jim-42` never wakes `JIM-42`). For `issue_comment` (whose payload omits the head branch and head repo), perform one read-only `GET /repos/{owner}/{name}/pulls/{number}` using the Repo owner's GitHub App installation token (only after passing cheap filters: `issue.pull_request` present and sender allowed) and verify `head.repo.full_name` matches the configured Repo.
- **Trust boundary & loop prevention:**
  - Always drop events authored by the GitHub App's auto-discovered bot login (`<slug>[bot]`), **except** `workflow_run` (where GitHub attributes CI runs triggered by the bot's push to the bot).
  - For PR reviews, inline review comments, conversation comments, review thread updates, and PR title/body edits, allow only repository collaborators (`author_association` in `OWNER`, `MEMBER`, `COLLABORATOR`) plus usernames explicitly listed in `allowed_github_bots` (global or per-Repo). Drop untrusted external accounts.
- **Handled events (all 5-second debounced per Issue before waking the Primary Session):**
  - **PR feedback:** `pull_request_review` (submitted/edited/dismissed), `pull_request_review_comment` (created/edited), `pull_request_review_thread` (resolved/unresolved), `issue_comment` on PRs (created/edited).
  - **PR lifecycle:** `pull_request` (closed without merge, reopened, converted to/from draft, ready for review, base changed, title/body edited, dequeued). A merged PR relies on Linear's GitHub integration moving the Issue to `Done` to trigger teardown; a closed-unmerged PR wakes the Primary Session.
  - **CI (`workflow_run`, `action: completed`):** Skip green/neutral/skipped runs—wake **only on failures** (`failure`, `timed_out`, `action_required`). Drop stale failures where `workflow_run.head_sha` does not match the attached PR's current `head.sha`.
  - **Merge conflicts (`push` to Repo's `default_branch`):** Find active Issues in that Repo with `merge_policy = "pr"`. Run one GraphQL query (with up to 3 retries a few seconds apart while GitHub resolves `UNKNOWN` mergeability) checking `mergeable` and `mergeStateStatus` on open PRs targeting `default_branch`. Wake **only** Primary Sessions whose PR is `CONFLICTING`/`DIRTY`. Issues with no open PR (e.g., delegating parent supervisors) are skipped.

### 5.5 Landing Policies

Configured per Repo via `merge_policy` and communicated to the agent in the initial Turn prompt:

- **`pr` (default):** Fetch and rebase onto `origin/<base_branch>` (never merge commits; falling back to `origin/<default_branch>` if `origin/<base_branch>` does not exist yet), push `issue.gitBranchName`, open or update a PR via `gh pr create` (passing `--base <base_branch>` when non-default), and end the Turn. On review/CI/conflict wakes, address the feedback, reply on the exact GitHub thread/comment where the reviewer wrote, force-push with lease after rebasing, and end the Turn.
- **`direct-push`:** Fetch and rebase onto `origin/<default_branch>`, run verification, push directly via `git push origin HEAD:<default_branch>`. If a concurrent agent moved `origin/<default_branch>` first (GitHub rejects non-fast-forward), fetch, rebase, re-verify, and push again. Once pushed, mark the Linear Issue `Done` via `linearis issues update` and end the Turn.

### 5.6 Sub-Issue Delegation

Workers decompose large or multi-Repo work using `linearis` directly—no Foregent MCP tool required:

1. Parent agent creates child Issues with `linearis issues create --team <TEAM> --parent-ticket <PARENT> --delegate "$FOREGENT_LINEAR_USER_ID"` (passing `--assignee "$FOREGENT_LINEAR_ASSIGNEE_ID"` when set, plus standalone descriptions and optional `[repo=...]` / `[harness=...]` / `[model=...]` tags, per `skills/foregent-worker/SKILL.md`), then ends its Turn.
2. Linear fires `AgentSessionEvent (created)` for each delegated child; the Coordinator routes and dispatches them via normal rules (enabling cross-Repo and cross-Harness delegation).
3. When a child Issue transitions to `Done` or `Canceled` (`Issue.update`), the Coordinator checks `issue.parent`. If the parent has a Primary Session, it delivers a 5-second debounced wake naming the child key, its final state (`Done` vs. `Canceled`), and any linked PR URL.

### 5.7 Worktree, `Dotfiles Overlay` & Hook Lifecycle

Managed entirely by the Worker under `<work_root>` (protected by a per-Repo-clone mutex around `git fetch`, `git worktree`, and `.dotfiles` updates, and cancellable on `stop_turn`):

1. **Main Repo cache (`<work_root>/repos/<owner>/<repo>`):** Clone on first use (using the per-Turn GitHub App installation token injected via `GIT_CONFIG_*`), then `git fetch origin --prune`, `git worktree prune`, and sync the main checkout to `origin/<default_branch>` before Worktree creation. If `prek.toml`, `.pre-commit-config.yaml`, or `.pre-commit-config.yml` is present at the repo root, `prek` is available on `PATH`, and no Git hooks are already installed in the repo, the Worker runs `prek install --allow-missing-config` in the main clone (sharing hooks across all Worktrees while allowing commits on older branches that predate the config).
2. **Worktree creation (`<work_root>/worktrees/<owner>/<repo>/<ISSUE-KEY>`):**
   - Reuse the existing Worktree if already present on disk *and* its setup previously succeeded.
   - Otherwise, if the local branch `<branchName>` already exists (e.g., preserved across cleanup), check it out into the Worktree and attempt a fast-forward to `origin/<branchName>`.
   - Otherwise, if `origin/<branchName>` exists on GitHub, create the Worktree tracking `origin/<branchName>`.
   - Otherwise, branch `branchName` from `origin/<baseBranch>`, resolving `baseBranch` as: `[repo=name#<base>]` description tag → parent Issue's `gitBranchName` (if it exists on `origin`) → Repo's `default_branch`.
3. **`Dotfiles Overlay` (`dotlink`):** If the Repo config defines `dotfiles = { repo, path }`:
   - Clone or refresh `<work_root>/dotfiles/<owner>/<dotfiles-repo>` (read-only `git fetch && git reset --hard origin/<default>`).
   - Point `<mainRepo>/.dotfiles` at the clone root (or `<clone>/<path>` when a shared dotfiles repo holds per-Repo subdirectories).
   - Run `dotlink apply --current <worktree>`.
   - **Fail loud & clean:** Any failure cloning the overlay or running `dotlink apply` removes a freshly created Worktree (so the next Turn retries setup), aborts Turn startup, and reports a Linear `error` activity.
4. **Lifecycle hooks (Coordinator TOML only):** Run optional `setup_cmd` (with a timeout and the per-Turn `GITHUB_TOKEN` + `GIT_CONFIG_*` auth overrides) once on fresh Worktree creation (immediately after `dotlink apply`), removing the fresh Worktree and reporting a Linear `error` activity on failure. Run optional `teardown_cmd` (with a timeout, without GitHub credentials) before `git worktree remove --force` on `cleanup_issue` (leaving the local branch intact to preserve unpushed commits). The Worker refuses `cleanup_issue` while a Harness process is alive in that Worktree. Arbitrary in-repo setup scripts are never auto-executed.

---

## 6. Coordinator ↔ Worker Protocol

Workers open an outbound WebSocket to `GET /ws/worker` with `Authorization: Bearer <worker_token>` (with an explicit read limit, e.g., 4 MiB, well above large prompts and `register` payloads). Both sides use WebSocket ping/pong heartbeats; Workers reconnect automatically with bounded exponential backoff. Outbound frames per connection are serialized through a single writer goroutine appended to under the Coordinator lock, and each connection carries a monotonic generation ID so stale close handlers never evict a newer connection.

All frames are JSON objects with a `type` discriminator:

| Direction | `type` | Key Fields |
|---|---|---|
| Worker → Coordinator | `register` | `worker_id`, `tags[]`, `max_concurrent_runs`, `harnesses[]`, `cloned_repos[]`, `sessions[]` (`linear_session_id`, `issue_key`, `repo`, `harness`, `model`, `branch_name`, `base_branch`, `harness_session_id`, `delegated`, `created_at`, `active_turn_id?`), `unacked_events[]`, `unacked_done[]` |
| Worker → Coordinator | `turn_event` | `linear_session_id`, `turn_id`, `seq`, `kind` (`thought` \| `action_start` \| `action_end` \| `error`), `ephemeral?`, `tool_name?`, `tool_call_id?`, `parameter?`, `body?` |
| Worker → Coordinator | `turn_done` | `linear_session_id`, `turn_id`, `seq`, `harness_session_id`, `status` (`completed` \| `interrupted` \| `failed`), `final_text?`, `error?` |
| Worker → Coordinator | `steer_result` | `linear_session_id`, `turn_id`, `steer_id`, `accepted` |
| Coordinator → Worker | `ack` | `turn_id`, `seq` |
| Coordinator → Worker | `start_turn` | `linear_session_id`, `turn_id`, `issue_key`, `is_initial`, `delegated`, `prompt`, `repo_spec` (`name`, `github`, `default_branch`, `merge_policy`, `dotfiles?`, `setup_cmd?`, `teardown_cmd?`), `branch_name`, `base_branch`, `harness`, `model`, `resume_session_id?`, `env` (`LINEAR_API_TOKEN`, `FOREGENT_LINEAR_USER_ID`, `FOREGENT_LINEAR_SESSION_ID`, `FOREGENT_LINEAR_ASSIGNEE_ID?`, `GITHUB_TOKEN`, `GIT_AUTHOR_NAME`, `GIT_AUTHOR_EMAIL`, `GIT_COMMITTER_NAME`, `GIT_COMMITTER_EMAIL`), `dotfiles_token?` |
| Coordinator → Worker | `steer_turn` | `linear_session_id`, `turn_id`, `steer_id`, `message` |
| Coordinator → Worker | `stop_turn` | `linear_session_id`, `turn_id` |
| Coordinator → Worker | `cleanup_issue` | `issue_key`, `repo_github`, `teardown_cmd?` |

---

## 7. Harness Seam & Prompting

### 7.1 Adapter Interface

Every Harness implements one Go interface on the Worker (running each Harness in its own process group so `Stop` signals the entire subprocess tree, with `bufio.Reader` for unbounded JSON line lengths):

```go
type Harness interface {
    Name() string
    Start(ctx context.Context, req RunRequest, emit func(NormalizedEvent)) (RunHandle, error)
}

type RunHandle interface {
    Steer(ctx context.Context, message string) error
    Stop(ctx context.Context) error
    Wait() (RunResult, error) // harnessSessionID, finalText, err
}
```

### 7.2 Target Harnesses

| Harness | Command & Protocol | Resume | Steer | Stop |
|---|---|---|---|---|
| **`agy`** | `agy acp --stdio --dangerously-skip-permissions` (generic ACP JSON-RPC 2.0 over stdio; `session/set_model`, `session/update`, auto-approves `session/request_permission`) | `session/resume` (or `session/load` with replay suppression) | Concurrent `session/prompt` (mid-Turn steer; resolves prior prompt early on `agy acp`) | `session/cancel` notification + `SIGINT` to process group |
| **`claude`** | `claude -p --input-format stream-json --output-format stream-json --verbose --permission-mode bypassPermissions [--model ...]` | `--resume <id>` | Write NDJSON `user` message to stdin (closes stdin at first `result` and reads stdout to exit; cancels exit grace timer on follow-up turns or active subagents) | `SIGINT` to process group / close stdin |
| **`codex`** | `codex app-server` (JSON-RPC over stdio; `approvalPolicy: "never"`, `sandbox: "danger-full-access"`, answers all server requests) | `thread/resume` | `turn/steer` (with `expectedTurnId`) | `turn/interrupt` |
| **`pi`** | `pi --mode rpc --approve [--model ...]` (JSON-lines over stdio; waits for `agent_settled`) | `--session <id>` / `--session-id <id>` | `{"type":"steer","message":...}` | `{"type":"abort"}` |

Each adapter is backed by an opt-in contract test (`//go:build contract`) against the installed local binary to guard against upstream CLI protocol drift.

### 7.3 Prompt Assembly & Turn Environment

- **No runtime mutation of `~/.claude/skills` or `~/.agents/skills`:** Worker boxes managed with Nix Home Manager often mount skill directories as read-only Nix store symlinks. Foregent never writes into user skill directories at runtime; instead, `deploy/nix/worker-module.nix` declaratively links `skills/foregent-worker` into `~/.agents/skills/foregent-worker`.
- **Initial Turn prompt:** The Coordinator assembles a compact, uniform prompt containing:
  1. `<foregent_instructions>` — hard invariants and dynamic per-Turn context only: read `FOREGENT.md` first (which wins over defaults), follow the `foregent-worker` and `implement` skills if available, maintain linear rebase-based history on the issue branch, land per `merge_policy` (`pr` vs. `direct-push`, rebasing onto `base_branch`), never emit `file://` links or local worktree paths (use full GitHub blob URLs `https://github.com/<owner>/<repo>/blob/<ref>/<path>` when linking is genuinely useful), and never leak credentials. Worker-specific CLI and communication etiquette (`foregent worker plan`, high-signal `foregent worker activity` usage, issue state transitions, replying where humans wrote, and sub-issue decomposition) lives in `skills/foregent-worker/SKILL.md`.
  2. `<repo_context>` — Repo name, GitHub slug, `default_branch`, `merge_policy`, `branch_name`, `base_branch`.
  3. `<linear_issue>` — pre-hydrated snapshot (identifier, team key, title, description, state, assignee, labels, URL, parent/children, recent threaded comments, attachment URLs, Linear workspace/team `guidance`, and trigger type: delegated vs. `@mention` + triggering comment).
- **Follow-up / Wake prompts:** Minimal structured payload naming `Source` (Linear reply, GitHub PR review/comment, GitHub CI failure, `default_branch` conflict, sub-issue closed, or Issue edit), `Actor`, `Link`, and content.
- **Turn environment:** Inherits Worker environment (`SCCACHE_DIR`, `RUSTC_WRAPPER`, Harness auth) plus per-Turn overrides from the Coordinator: `LINEAR_API_TOKEN="Bearer <app_token>"` (which `linearis`, `foregent worker activity`, and `foregent worker plan` pass verbatim for GraphQL calls; signed attachment URLs are preferred for downloads because `linearis files download` prepends `Bearer `), `FOREGENT_LINEAR_USER_ID` (the app's `viewer.id`), `FOREGENT_LINEAR_SESSION_ID` (the active Linear `AgentSession` ID), optional `FOREGENT_LINEAR_ASSIGNEE_ID` (the Issue's human assignee ID when assigned to a non-app user), `GITHUB_TOKEN` (per-owner GitHub App installation token with 45–60 min runway), and git commit identity (`GIT_AUTHOR_NAME`, `GIT_COMMITTER_NAME`, `GIT_AUTHOR_EMAIL`, `GIT_COMMITTER_EMAIL` set from the App's `<slug>[bot]` and `<user_id>+<slug>[bot]@users.noreply.github.com`). The Worker also appends a `GIT_CONFIG_*` `http.https://github.com/.extraHeader` entry for `GITHUB_TOKEN` so both `git push`/`git fetch` and `gh` authenticate automatically without host-level git credentials.

---

## 8. Configuration, Observability & Deployment

### 8.1 Binary Surface

Single production Go binary (`foregent`):
- `foregent coordinator --config /etc/foregent/config.toml [--listen :8080] [--log-level info]`
- `foregent worker --coordinator wss://... --work-root ~/.foregent --max-concurrent-runs 3 [--tags devbox,rust] [--summary-interval 30s] [--summary-cli claude] [--summary-model haiku] [--log-level info]`
- `foregent worker activity [--ephemeral] <thought|elicitation|error> [body]`
- `foregent worker plan (--done|--in-progress|--pending|--canceled <step>)... | -`

Plus a separate dev/test CLI (`cmd/foregent-sim`) not bundled in the production binary.

### 8.2 Coordinator TOML Config

Loaded once at Coordinator startup (reload via K8s rollout / restart):

```toml
default_harness = "agy"
allowed_github_bots = []
debounce_seconds = 5

[default_models]
agy = "gemini-4-neon-high"
claude = "sonnet"
codex = "gpt-6.2-sol"

[repos.foregent]
github = "jimpo/foregent"
default_branch = "main"
merge_policy = "pr" # "pr" | "direct-push"
default_harness = "agy"
worker_tags = ["devbox"]
setup_cmd = ""
teardown_cmd = ""

[repos.foregent.default_models]
agy = "gemini-4-neon-high"

[repos.foregent.routing]
teams = []
projects = ["Foregent"]
labels = ["foregent"]

[repos.foregent.dotfiles]
repo = "jimpo/dotfiles"
path = "foregent" # optional subdirectory within a shared dotfiles repo
```

### 8.3 Environment Variables

- **Coordinator:** `LINEAR_CLIENT_ID`, `LINEAR_CLIENT_SECRET`, `LINEAR_WEBHOOK_SECRET`, `GITHUB_APP_ID`, `GITHUB_APP_PRIVATE_KEY` (or `GITHUB_APP_PRIVATE_KEY_FILE`), optional `GITHUB_INSTALLATION_ID`, `GITHUB_WEBHOOK_SECRET`, `WORKER_TOKENS` (static Bearer token(s) for Worker WebSocket auth), `STATUS_TOKEN` (optional Bearer token for `/api/status`), optional `FOREGENT_LOG_LEVEL` (`debug`, `info`, `warn`, `error`, default `info`; overridden by `--log-level`), and optional `LINEAR_API_URL` / `GITHUB_API_URL` overrides for testing (`internal/sim`).
- **Worker:** `FOREGENT_WORKER_TOKEN`, optional `FOREGENT_LOG_LEVEL` (`debug`, `info`, `warn`, `error`, default `info`; overridden by `--log-level`), Harness credentials/logins, `SCCACHE_DIR` / `RUSTC_WRAPPER` (GitHub installation tokens and git author identity arrive per-Turn from the Coordinator).

### 8.4 Worker Disk Layout

```
<work_root>/
├── repos/<owner>/<repo>/            # main git clone (+ .dotfiles symlink)
├── dotfiles/<owner>/<dotfiles>/     # read-only Dotfiles Overlay clone
├── worktrees/<owner>/<repo>/<KEY>/  # per-Issue git worktree
├── logs/<KEY>/<turn-id>.jsonl       # raw per-Turn Harness stream logs
└── sessions.json                    # atomic JSON map of local Sessions & Harness Threads
```

### 8.5 Observability & Deployment

- **Coordinator endpoints:**
  - `GET /healthz` — unauthenticated liveness/readiness probe for Kubernetes.
  - `GET /api/status` — Bearer-protected (or cluster-internal) JSON snapshot reporting connected Workers (ID, tags, harnesses, active/max slots), active and queued Sessions, and timestamps of the last authentic Linear and GitHub webhook deliveries. Designed to back a lightweight read-only SPA later.
- **Kubernetes Deployment (Coordinator):** Single stateless Pod (`replicas: 1`, `strategy: Recreate` so rollouts never split Workers and webhooks across two Pods) + ConfigMap for `config.toml` + read-only Secret for env vars + Ingress with TLS termination for `/webhooks/linear`, `/webhooks/github`, and `/ws/worker`.
- **Devbox Worker:** Managed via Nix Home Manager (`deploy/nix/worker-module.nix`, which runs the systemd user unit and links `skills/foregent-worker` into `~/.agents/skills/foregent-worker`) with `dotlink`, `gh`, `linearis`, `sccache`, and the four Harnesses provisioned on `PATH`.

---

## 9. Testing & Verification Strategy

End-to-end tests against live Linear and GitHub are brittle, slow, pollute real workspaces, and cannot deterministically exercise inbound webhooks, token expiry, or Coordinator restarts. Foregent avoids live-service workflow tests and instead verifies the system across four layers, adopting the local test-drive workflow of Cyrus's `f1` while keeping the Coordinator free of mock-only code paths:

| Layer | How It Runs | Real Components | Fake / Stubbed | What It Proves |
|---|---|---|---|---|
| **1. Unit tests** | `go test ./...` (default, offline) | Pure Go packages + captured real webhook fixtures (`testdata/webhooks/`) | HTTP / clock | HMAC/timestamp/dedupe, routing & tag precedence, wake-before-fork queue, per-Issue Worktree lock, 5s debounce, 1-behind Activity buffer, GitHub trust filters, prompt assembly, atomic `sessions.json` |
| **2. Wire-level E2E (`internal/sim`)** | `go test ./...` (default, offline) | Unmodified **Coordinator**, **Worker**, local bare `git` repos (`git worktree`, `dotlink`, hooks) | **`internal/sim`** Linear/GitHub HTTP server + scriptable fake **Harness** | Full stack over real HTTP/HMAC/GraphQL/WebSocket: OAuth token refresh, delegation→`In Progress`, `select` elicitation, Activity streaming, mid-Turn steer, `stop`, Coordinator restart & Worker `register` replay, sticky/ephemeral reconnect, GitHub PR/CI/conflict wakes, sub-issue parent wakes, terminal cleanup |
| **3. Local test-drive (`cmd/foregent-sim`)** | Manual or agent-driven (`go run ./cmd/foregent-sim`) | Unmodified **Coordinator**, **Worker**, local bare `git` repos, real **Harness** (`agy` / `claude` / `codex` / `pi`) | **`internal/sim`** Linear/GitHub HTTP server | Cyrus `f1`-style local drives with zero Linear/GitHub noise: create Issues, delegate/`@mention`, reply, `stop`, trigger synthetic GitHub events, and inspect exact streamed Linear `AgentActivity` timelines and Worktree commits |
| **4. Opt-in contract tests** | `go test -tags=contract ./...` (opt-in) | Real local **Harness** CLIs; env-gated real Linear & GitHub APIs | None | Guards against upstream Harness JSON/RPC drift (`agy`, `claude`, `codex`, `pi`) and pins real Linear/GitHub GraphQL & OAuth schemas (including `client_credentials` private-team access and `linearis` Bearer forwarding) |

### Why Wire-Level `internal/sim` Instead of a `platform: "cli"` Mode

Cyrus's `f1` swaps out Linear with an in-memory `CLIIssueTrackerService` (`platform: "cli"`), which is great for local test-drives with real harnesses but bypasses real webhook HMAC verification, payload parsing, OAuth, and GraphQL serialization. Because Foregent's Coordinator interacts with Linear and GitHub strictly over HTTP, `internal/sim` implements their minimal wire endpoints (`POST /oauth/token`, Linear `POST /graphql`, GitHub PR REST + `POST /graphql`) and delivers real HMAC-signed webhooks to `POST /webhooks/linear` and `POST /webhooks/github`:

- **Zero mock branches in production code:** The Coordinator only accepts optional base-URL overrides (`LINEAR_API_URL`, `GITHUB_API_URL`, defaulting to the real APIs), and the Worker uses standard git URL rewriting (`GIT_CONFIG_*`) to clone local bare test Repos over `file://`.
- **One simulator powers both CI and interactive drives:** `go test ./...` uses `internal/sim` in-process with a fake Harness for fast deterministic E2E coverage, while `cmd/foregent-sim` wraps the exact same package with a small CLI (`issue create`, `delegate`, `mention`, `reply`, `stop`, `activities`, `github review|ci-fail|push-main`, `state`) to test-drive real Harnesses locally without bundling test tooling into the `foregent` binary.
- **Keep contract tests thin and surgical:** Live Linear/GitHub tests (`//go:build contract`, env-gated like Foregent V2's `test_linear_integration.py`) only validate auth, GraphQL query/mutation shapes, and real CLI protocols—never full multi-turn orchestration against live Linear.

---

## 10. Explicit Non-Goals (For Now)

- **Web UI for directing tasks:** Linear is the task UI; any future SPA is observability-only.
- **`pr-automerge` Merge Policy:** Only `pr` and `direct-push` for now (`pr-automerge` can be added later as a Repo policy).
- **Multi-Repo single Issues:** Handle cross-Repo changes by delegating Linear sub-issues.
- **MCP servers & `herdr` TUI sessions:** Replaced by CLIs and programmatic Harness streaming.
- **Per-Turn Linear token revocation / Coordinator API proxy:** Credentials remain inside the Worker sandbox for now; a Coordinator proxy can be introduced later if stricter sandbox isolation is needed.
- **Live TOML hot-reload & boot-time Linear queue reconciliation:** Coordinator rollouts are zero-disruption for running Workers, keeping the Coordinator minimal.
