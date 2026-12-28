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

1. **The Worker host or container is the security boundary.** Harnesses run unattended with full local tool permissions inside the Worker (no per-harness sandboxing). Long-lived Coordinator secrets (`LINEAR_CLIENT_SECRET`, webhook HMAC secrets, `WORKER_TOKENS`) never leave the Coordinator; Workers hold `GITHUB_TOKEN` (the agentic GitHub bot account) and receive per-Turn `LINEAR_API_TOKEN` (`Bearer <app_token>`).
2. **Stateless Coordinator, Linear as source of truth** ([ADR-0001](docs/adr/0001-stateless-coordinator.md)). The Coordinator has no database. Linear holds Issue, `AgentSession`, and activity truth; Workers hold local Worktrees and Harness Threads and announce them on WebSocket connect.
3. **Git Worktrees over GitHub Repos** ([ADR-0002](docs/adr/0002-git-worktrees-over-jj.md)). Every configured Repo is hosted on GitHub. Workers isolate Issues in `git worktree` checkouts and enforce linear, rebase-based history by convention.
4. **CLIs over MCP servers** ([ADR-0003](docs/adr/0003-clis-over-mcp.md)). Agents use `gh` and `linearis` on `PATH` instead of Linear, GitHub, or Foregent MCP servers—avoiding token bloat and per-harness MCP config drift.
5. **Programmatic Harnesses over TUI multiplexing** ([ADR-0004](docs/adr/0004-programmatic-harnesses-over-herdr.md)). All four Harnesses are driven through their native streaming JSON/RPC protocols, enabling live Linear `AgentActivity` timelines, mid-Turn steering, clean `stop` interruption, and turn-based exit-and-resume.
6. **Hub-and-spoke communication.** The Coordinator and Linear are the hubs; Workers are spokes. A Harness may spawn internal subagents freely inside its Worktree, while cross-Issue or cross-Repo work decomposes into Linear sub-issues routed back through Linear and the Coordinator.
7. **Layered configuration-as-code.**
   - *Machine/container provisioning* (Nix Home Manager today; container images on K8s later): installs `foregent`, `git`, `gh`, `linearis`, `dotlink`, `sccache`, toolchains, Harnesses, shared skills (`gh`, `linearis`), git bot identity, and Worker credentials.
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
│  • Linear OAuth client_credentials token cache           │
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
| **Coordinator** | Connected Workers, active/queued Turns, per-Issue debounce timers, pending `select` elicitations, in-memory `client_credentials` token cache, Session→Worker affinity map | In-memory only (rebuilt from Worker `register` handshakes) |
| **Worker** | Cloned Repos, read-only Dotfiles Overlays, per-Issue Worktrees, Harness Thread files, `<work_root>/sessions.json`, `<work_root>/logs/<issue>/<turn>.jsonl` | Local disk (or ephemeral pod filesystem for stateless K8s Workers) |

### 4.3 Restarts, Disconnects & Failover

- **Coordinator rollout/restart:** Workers keep running in-flight Turns uninterrupted, buffer outgoing `turn_event` messages briefly in memory during the reconnect window, reconnect with exponential backoff, and send their full local `sessions.json` table (including active Turn markers) in `register`. The Coordinator rebuilds Session affinity immediately and resumes streaming activities to Linear. Queued-but-unstarted dispatches that existed only in Coordinator RAM are not scanned from Linear on boot; nudging or re-prompting in Linear re-triggers them.
- **Worker disconnect (`sticky` vs. `ephemeral`):**
  - **Sticky Workers** (default for devboxes): if the Worker owning a Session disconnects, the Coordinator posts an ephemeral Linear `thought` (`Worker offline; queued until reconnect`) and holds follow-up events until that Worker reconnects rather than discarding its Harness Thread and local Worktree.
  - **Ephemeral Workers** (future K8s pods): if a Session's Worker disappears, the Coordinator fails over immediately to another eligible Worker, which checks out `origin/<branchName>` and starts a fresh Harness Thread seeded with the Issue snapshot and discussion history.

---

## 5. End-to-End Flows

### 5.1 Linear Authentication & Inbound Webhooks

- **Authentication (`client_credentials`):** The Coordinator holds static `LINEAR_CLIENT_ID` and `LINEAR_CLIENT_SECRET` env vars, requests an `actor=app` Bearer token via `POST https://api.linear.app/oauth/token` (`grant_type=client_credentials`), caches it in memory, and refreshes proactively before expiry or on HTTP 401 (coalescing concurrent refreshes).
- **Webhook verification (`POST /webhooks/linear`):** Verify `Linear-Signature` (HMAC-SHA256 over raw request bytes using `LINEAR_WEBHOOK_SECRET`), reject `webhookTimestamp` outside ±60 seconds (`400`), and drop duplicate signatures via a bounded ring buffer (`256` recent signatures). Always answer `200` for valid but irrelevant events so Linear does not retry noise. Ignore events authored by the Foregent OAuth app's own actor ID to prevent self-wake loops.
- **Event handling:**
  - `AgentSessionEvent` (`created`):
    - Distinguish delegation from `@mention` (note Linear's quirk from Cyrus: Linear populates `agentSession.comment.body` on delegation with `"This thread is for an agent session"`).
    - On **delegation**, move the Issue to the team's first `started` workflow state (e.g., `In Progress`) *only* if its current state type is `triage`, `backlog`, or `unstarted`. Never overwrite `In Review` or `Done`, and do not change workflow state on pure `@mention` triggers.
    - Resolve Repo, Harness, and Model (§5.2) and enqueue the initial Turn.
  - `AgentSessionEvent` (`prompted`):
    - If `agentActivity.signal == "stop"` (or body is `stop`), send `stop_turn` to the active Worker immediately.
    - If the Session is awaiting a Repo `select` elicitation, bind the chosen Repo and proceed to initial Turn dispatch.
    - Otherwise deliver the reply to the Session (steering mid-Turn if active, or resuming its Harness Thread).
  - `Issue` (`update`):
    - If `title` or `description` changed (`updatedFrom`), enqueue a 5-second debounced `<issue_update>` diff to the Issue's Primary Session.
    - If `stateId` moved into a terminal state (`completed` or `canceled`): (a) stop all active Turns on that Issue and send `cleanup_issue` to tear down its Worktree; and (b) if the Issue has a `parent` with an active Primary Session, wake that parent (§5.6).
  - `AppUserNotification` (`issueUnassignedFromYou`) and `Issue` (`remove`): stop all active Turns on the Issue and send `cleanup_issue`.

### 5.2 Routing, Scheduling & Mid-Turn Steering

- **Repo resolution precedence:**
  1. Existing Session/Issue binding (sticky—never switch Repos mid-Issue).
  2. Issue description tag: `[repo=<name>]` or `[repo=<name>#<baseBranch>]`.
  3. Coordinator TOML routing rules: Linear `labels` → Linear `projects` → Linear `teams` → catch-all Repo (if only one Repo is configured).
  4. Fallback: post a Linear `elicitation` (`signal: select`) listing configured Repos and pause until the user's `prompted` reply selects one.
- **Harness & Model resolution precedence:**
  1. Issue description tags: `[harness=<name>]`, `[model=<id>]`.
  2. Per-Repo `default_harness` / `default_model` in Coordinator TOML.
  3. Global `default_harness` / `default_model` in Coordinator TOML.
- **Worker selection:**
  - Follow-up Turns route to the Worker holding the Session's Worktree/Harness Thread (respecting `sticky` vs. `ephemeral` policy).
  - New Issues filter connected Workers matching the Repo's `worker_tags` and requested `harness`, then pick the **least-loaded Worker** (most free `max_concurrent_runs` slots), breaking ties toward Workers that already have the Repo cloned locally.
- **Queueing & Wake-Before-Fork:**
  - When all eligible Workers are at capacity, post an ephemeral Linear `thought` (`Queued — waiting for an available worker slot`) and hold the dispatch in memory.
  - Follow-ups/wakes for existing Sessions take priority over brand-new Issues ("wake before fork"), preserving FIFO order within each tier.
- **Mid-Turn Steering vs. Serialization:**
  - If a Linear `prompted` reply—or a debounced GitHub wake / `<issue_update>` for the Primary Session—arrives while that **same Session** is mid-Turn, the Coordinator sends `steer_turn` to inject it immediately into the running Harness (falling back to a queued follow-up Turn if steering fails or races with Turn completion).
  - If a **different Session** on the same Issue (e.g., a side `@mention`) wants to run while another Session holds the Issue's Worktree, it waits in the Issue's per-Worktree queue until the active Turn finishes.

### 5.3 Linear Activity Streaming

The Coordinator serializes `createAgentActivity` calls per Session so tool completions never overtake tool starts:

| Normalized Worker Event | Linear `AgentActivity` |
|---|---|
| Queued / Starting / Offline | `thought` (`ephemeral: true`) |
| `action_start` (tool call begun) | `action` (`ephemeral: true`, tool name + parameter summary) |
| `action_end` (tool call finished) | `action` (`ephemeral: false`, tool name + parameter + output truncated to ~500 chars) |
| `thought` / non-final assistant `text` | `thought` (1-behind buffered so the final assistant message is never duplicated) |
| Final Turn assistant `text` | `response` |
| `error` (Harness crash, `dotlink` failure, git error) | `error` |
| Ambiguous Repo routing | `elicitation` (`signal: select`, `options: [...]`) |

### 5.4 GitHub Inbound Webhooks

- **Verification (`POST /webhooks/github`):** Verify `X-Hub-Signature-256` against `GITHUB_WEBHOOK_SECRET` (HMAC-SHA256 over raw bytes). Answer `401` on bad signature, `503` if secret unset, `400` on invalid JSON, `200` on all accepted or ignored deliveries.
- **PR → Issue matching:** Extract the Linear Issue key from the PR's head branch name (`issue.gitBranchName`). For `issue_comment` (whose payload omits the head branch), perform one read-only `GET /repos/{owner}/{name}/pulls/{number}` using the Coordinator's read-only `GITHUB_TOKEN` (only after passing cheap filters: `issue.pull_request` present and sender allowed).
- **Trust boundary & loop prevention:**
  - Always drop events authored by `github_bot_username`, **except** `workflow_run` (where GitHub attributes CI runs triggered by the bot's push to the bot).
  - For PR reviews, inline review comments, conversation comments, and review thread updates, allow only repository collaborators (`author_association` in `OWNER`, `MEMBER`, `COLLABORATOR`) plus usernames explicitly listed in `allowed_github_bots` (global or per-Repo). Drop comments from untrusted external accounts.
- **Handled events (all 5-second debounced per Issue before waking the Primary Session):**
  - **PR feedback:** `pull_request_review` (submitted/edited/dismissed), `pull_request_review_comment` (created/edited), `pull_request_review_thread` (resolved/unresolved), `issue_comment` on PRs (created/edited).
  - **PR lifecycle:** `pull_request` (closed without merge, reopened, converted to/from draft, ready for review, base changed, title/body edited, dequeued). A merged PR relies on Linear's GitHub integration moving the Issue to `Done` to trigger teardown; a closed-unmerged PR wakes the Primary Session.
  - **CI (`workflow_run`, `action: completed`):** Skip green/neutral/skipped runs—wake **only on failures** (`failure`, `timed_out`, `action_required`). Drop stale failures where `workflow_run.head_sha` does not match the attached PR's current `head.sha`.
  - **Merge conflicts (`push` to Repo's `default_branch`):** Find active Issues in that Repo with `merge_policy = "pr"`. Run one GraphQL query (with up to 3 retries a few seconds apart while GitHub resolves `UNKNOWN` mergeability) checking `mergeable` and `mergeStateStatus` on open PRs targeting `default_branch`. Wake **only** Primary Sessions whose PR is `CONFLICTING`/`DIRTY`. Issues with no open PR (e.g., delegating parent supervisors) are skipped.

### 5.5 Landing Policies

Configured per Repo via `merge_policy` and communicated to the agent in the initial Turn prompt:

- **`pr` (default):** Fetch and rebase onto `origin/<default_branch>` (never merge commits), push `issue.gitBranchName`, open or update a PR via `gh pr create`, and end the Turn. On review/CI/conflict wakes, address the feedback, reply on the exact GitHub thread/comment where the reviewer wrote, force-push with lease after rebasing, and end the Turn.
- **`direct-push`:** Fetch and rebase onto `origin/<default_branch>`, run verification, push directly via `git push origin HEAD:<default_branch>`. If a concurrent agent moved `origin/<default_branch>` first (GitHub rejects non-fast-forward), fetch, rebase, re-verify, and push again. Once pushed, mark the Linear Issue `Done` via `linearis issues update` and end the Turn.

### 5.6 Sub-Issue Delegation

Workers decompose large or multi-Repo work using `linearis` directly—no Foregent MCP tool required:

1. Parent agent creates child Issues with `linearis issues create --parent-ticket <PARENT> --delegate "$FOREGENT_LINEAR_APP_ID"` (plus standalone descriptions and optional `[repo=...]` / `[harness=...]` / `[model=...]` tags), then ends its Turn.
2. Linear fires `AgentSessionEvent (created)` for each delegated child; the Coordinator routes and dispatches them via normal rules (enabling cross-Repo and cross-Harness delegation).
3. When a child Issue transitions to `Done` or `Canceled` (`Issue.update`), the Coordinator checks `issue.parent`. If the parent has a Primary Session, it delivers a 5-second debounced wake naming the child key, its final state (`Done` vs. `Canceled`), and any linked PR URL.

### 5.7 Worktree, `Dotfiles Overlay` & Hook Lifecycle

Managed entirely by the Worker under `<work_root>`:

1. **Main Repo cache (`<work_root>/repos/<owner>/<repo>`):** Clone on first use (using `GITHUB_TOKEN`), then `git fetch origin --prune` before Worktree creation.
2. **Worktree creation (`<work_root>/worktrees/<owner>/<repo>/<ISSUE-KEY>`):**
   - Reuse the existing Worktree if already present on disk.
   - Otherwise, if `origin/<branchName>` already exists on GitHub, create the Worktree tracking `origin/<branchName>`.
   - Otherwise, branch `branchName` from `origin/<baseBranch>`, resolving `baseBranch` as: `[repo=name#<base>]` description tag → parent Issue's `gitBranchName` (if it exists on `origin`) → Repo's `default_branch`.
3. **`Dotfiles Overlay` (`dotlink`):** If the Repo config defines `dotfiles = { repo, path }`:
   - Clone or refresh `<work_root>/dotfiles/<owner>/<dotfiles-repo>` (read-only `git fetch && git reset --hard origin/<default>`).
   - Point `<mainRepo>/.dotfiles` at the clone root (or `<clone>/<path>` when a shared dotfiles repo holds per-Repo subdirectories).
   - Run `dotlink apply --current <worktree>`.
   - **Fail loud:** Any failure cloning the overlay or running `dotlink apply` aborts Turn startup and reports a Linear `error` activity.
4. **Lifecycle hooks (Coordinator TOML only):** Run optional `setup_cmd` once on fresh Worktree creation (immediately after `dotlink apply`), streaming failures as Linear `error` activities. Run optional `teardown_cmd` before `git worktree remove --force` on `cleanup_issue`. Arbitrary in-repo setup scripts are never auto-executed.

---

## 6. Coordinator ↔ Worker Protocol

Workers open an outbound WebSocket to `GET /ws/worker` with `Authorization: Bearer <worker_token>`. Both sides use WebSocket ping/pong heartbeats; Workers reconnect automatically with bounded exponential backoff.

All frames are JSON objects with a `type` discriminator:

| Direction | `type` | Key Fields |
|---|---|---|
| Worker → Coordinator | `register` | `worker_id`, `tags[]`, `sticky`, `max_concurrent_runs`, `harnesses[]`, `cloned_repos[]`, `sessions[]` (`linear_session_id`, `issue_key`, `repo`, `harness`, `harness_session_id`, `active_turn_id?`) |
| Worker → Coordinator | `turn_event` | `linear_session_id`, `turn_id`, `seq`, `kind` (`thought` \| `action_start` \| `action_end` \| `text` \| `error`), `tool_name?`, `tool_call_id?`, `parameter?`, `body?` |
| Worker → Coordinator | `turn_done` | `linear_session_id`, `turn_id`, `harness_session_id`, `status` (`completed` \| `interrupted` \| `failed`), `error?` |
| Coordinator → Worker | `start_turn` | `linear_session_id`, `turn_id`, `issue_key`, `is_initial`, `prompt`, `repo_spec` (`name`, `github`, `default_branch`, `merge_policy`, `dotfiles?`, `setup_cmd?`, `teardown_cmd?`), `branch_name`, `base_branch`, `harness`, `model`, `resume_session_id?`, `env` (`LINEAR_API_TOKEN`, `FOREGENT_LINEAR_APP_ID`) |
| Coordinator → Worker | `steer_turn` | `linear_session_id`, `turn_id`, `message` |
| Coordinator → Worker | `stop_turn` | `linear_session_id`, `turn_id` |
| Coordinator → Worker | `cleanup_issue` | `issue_key`, `repo_github` |

---

## 7. Harness Seam & Prompting

### 7.1 Adapter Interface

Every Harness implements one Go interface on the Worker:

```go
type Harness interface {
    Name() string
    Start(ctx context.Context, req RunRequest, emit func(NormalizedEvent)) (RunHandle, error)
}

type RunHandle interface {
    Steer(ctx context.Context, message string) error
    Stop(ctx context.Context) error
    Wait() (RunResult, error) // harnessSessionID, err
}
```

### 7.2 Target Harnesses

| Harness | Command & Protocol | Resume | Mid-Turn Steer | Stop |
|---|---|---|---|---|
| **`agy`** | `agy -p --input-format stream-json --output-format stream-json --dangerously-skip-permissions [--model ...]` | `--resume <id>` | Write NDJSON user message to stdin | `SIGINT` / close stdin |
| **`claude`** | `claude -p --input-format stream-json --output-format stream-json --verbose --permission-mode bypassPermissions [--model ...]` | `--resume <id>` | Write NDJSON `user` message to stdin | `SIGINT` / close stdin |
| **`codex`** | `codex app-server` (JSON-RPC over stdio) | `thread/resume` | `turn/steer` | `turn/interrupt` |
| **`pi`** | `pi --mode rpc [--model ...]` (JSON-lines over stdio) | `--session <id>` / `--session-id <id>` | `{"type":"steer","message":...}` | `{"type":"abort"}` |

Each adapter should be backed by a real contract test against the installed local binary to guard against upstream CLI protocol drift.

### 7.3 Prompt Assembly & Turn Environment

- **No mutation of `~/.claude/skills` or `~/.agents/skills`:** Worker boxes managed with Nix Home Manager often mount skill directories as read-only Nix store symlinks. Foregent never writes into user skill directories.
- **Initial Turn prompt:** The Coordinator assembles a compact, uniform prompt containing:
  1. `<foregent_instructions>` — minimal lifecycle rules: read `FOREGENT.md` first (which wins over defaults), maintain linear rebase-based history on `issue.gitBranchName`, land per `merge_policy` (`pr` vs. `direct-push`), reply where humans wrote (`gh` for PR threads, `linearis` for Linear discussions), use `linearis` with `--parent-ticket` and `--delegate "$FOREGENT_LINEAR_APP_ID"` for sub-issues, and never leak credentials.
  2. `<repo_context>` — Repo name, GitHub slug, `default_branch`, `merge_policy`, `branch_name`, `base_branch`.
  3. `<linear_issue>` — pre-hydrated snapshot (identifier, title, description, state, labels, URL, parent/children, recent threaded comments, attachment URLs for on-demand `linearis files download`, Linear workspace/team `guidance`, and trigger type: delegated vs. `@mention` + triggering comment).
- **Follow-up / Wake prompts:** Minimal structured payload naming `Source` (Linear reply, GitHub PR review/comment, GitHub CI failure, `default_branch` conflict, sub-issue closed, or Issue edit), `Actor`, `Link`, and content.
- **Turn environment:** Inherits Worker environment (`GITHUB_TOKEN`, `SCCACHE_DIR`, `RUSTC_WRAPPER`, git bot identity, Harness auth) plus per-Turn overrides from the Coordinator: `LINEAR_API_TOKEN="Bearer <app_token>"` (which `linearis` passes verbatim as the `Authorization` header) and `FOREGENT_LINEAR_APP_ID`.

---

## 8. Configuration, Observability & Deployment

### 8.1 Binary Surface

Single Go binary (`foregent`):
- `foregent coordinator --config /etc/foregent/config.toml`
- `foregent worker --coordinator wss://... --work-root ~/.foregent --max-concurrent-runs 3 [--sticky=true] [--tags devbox,rust]`

### 8.2 Coordinator TOML Config

Loaded once at Coordinator startup (reload via K8s rollout / restart):

```toml
default_harness = "agy"
default_model = "gemini-4-neon-high"
github_bot_username = "my-agent-bot"
allowed_github_bots = []
debounce_seconds = 5

[repos.foregent]
github = "jimpo/foregent"
default_branch = "main"
merge_policy = "pr" # "pr" | "direct-push"
default_harness = "agy"
default_model = ""
worker_tags = ["devbox"]
setup_cmd = ""
teardown_cmd = ""

[repos.foregent.routing]
teams = []
projects = ["Foregent"]
labels = ["foregent"]

[repos.foregent.dotfiles]
repo = "jimpo/dotfiles"
path = "foregent" # optional subdirectory within a shared dotfiles repo
```

### 8.3 Environment Variables

- **Coordinator:** `LINEAR_CLIENT_ID`, `LINEAR_CLIENT_SECRET`, `LINEAR_WEBHOOK_SECRET`, `GITHUB_WEBHOOK_SECRET`, `GITHUB_TOKEN` (read-only PR/mergeability lookups), `WORKER_TOKENS` (static Bearer token(s) for Worker WebSocket auth), `STATUS_TOKEN` (optional Bearer token for `/api/status`).
- **Worker:** `FOREGENT_WORKER_TOKEN`, `GITHUB_TOKEN` (read/write for agentic GitHub bot), Harness credentials/logins, `SCCACHE_DIR` / `RUSTC_WRAPPER`, git author identity.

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
- **Kubernetes Deployment (Coordinator):** Single stateless Pod (Deployment + ConfigMap for `config.toml` + read-only Secret for env vars + Ingress with TLS termination for `/webhooks/linear`, `/webhooks/github`, and `/ws/worker`).
- **Devbox Worker:** Managed via Nix Home Manager / systemd user unit with `dotlink`, `gh`, `linearis`, `sccache`, and the four Harnesses provisioned on `PATH`.

---

## 9. Explicit Non-Goals (For Now)

- **Web UI for directing tasks:** Linear is the task UI; any future SPA is observability-only.
- **`pr-automerge` Merge Policy:** Only `pr` and `direct-push` for now (`pr-automerge` can be added later as a Repo policy).
- **Multi-Repo single Issues:** Handle cross-Repo changes by delegating Linear sub-issues.
- **MCP servers & `herdr` TUI sessions:** Replaced by CLIs and programmatic Harness streaming.
- **Per-Turn Linear token revocation / Coordinator API proxy:** Credentials remain inside the Worker sandbox for now; a Coordinator proxy can be introduced later if stricter sandbox isolation is needed.
- **Live TOML hot-reload & boot-time Linear queue reconciliation:** Coordinator rollouts are zero-disruption for running Workers, keeping the Coordinator minimal.
