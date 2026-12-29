# Setting Up Linear & GitHub Apps for Foregent

Foregent authenticates headlessly as an app in both **Linear** (`client_credentials`, `actor=app`) and **GitHub** (GitHub App installation tokens). Workers hold no static Linear or GitHub credentials—the Coordinator mints and injects per-Turn tokens automatically.

Assume your Coordinator is exposed over HTTPS at `https://foregent.example.com`.

---

## 1. Create the Linear OAuth Application

1. In Linear, go to **Settings → Administration → API → Applications** (or **Settings → My Account → API → Applications** depending on workspace role) and click **New OAuth application**.
2. Fill in the basics:
   - **Application name:** e.g. `Foregent` (this is the `@mention` / delegate identity in Linear).
   - **Developer name / URL / Description:** anything descriptive.
   - **Icon:** optional avatar shown on agent activities.
   - **Callback URLs:** add any placeholder HTTPS URL (e.g. `https://foregent.example.com/oauth/callback`) if Linear requires one; Foregent uses `grant_type=client_credentials`, not an interactive callback.
3. Enable **Client credentials** (`client_credentials` grant) and **Agent** / app-actor capabilities (`actor=app`):
   - Foregent requests scopes: `read,write,app:assignable,app:mentionable`.
   - Ensure the app is enabled for your workspace/teams (including private teams if you want Foregent to work on private-team issues).
   - You do **not** need to set Linear's GitHub username field for Foregent; Foregent discovers its GitHub bot login directly from the GitHub App API.
4. Enable **Webhooks** on the application:
   - **Webhook URL:** `https://foregent.example.com/webhooks/linear`
   - **Event categories to enable:**
     - **Agent session events** (`AgentSessionEvent`) — delegation, `@mention`, follow-up replies, and `stop` signals.
     - **Issues** (`Issue`) — title/description edits, terminal `Done`/`Canceled` cleanup, deletion, and sub-issue parent wakes.
     - **App user notifications** (`AppUserNotification`) — `issueUnassignedFromYou` teardown.
5. Save and record:
   - `LINEAR_CLIENT_ID`
   - `LINEAR_CLIENT_SECRET`
   - `LINEAR_WEBHOOK_SECRET` (Webhook signing secret)

### Recommended: Linear's Built-in GitHub Integration
Enable Linear's native **GitHub integration** (**Settings → Integrations → GitHub**) so merging a PR automatically transitions its Linear Issue to `Done`. Foregent relies on that `Done` transition to trigger Worktree cleanup (it intentionally ignores `pull_request.closed` with `merged: true`).

---

## 2. Create & Install the GitHub App

Using a GitHub App gives agents a distinct `<slug>[bot]` identity (so you can natively Approve / Request Changes on their PRs and Foregent prevents self-reply webhook loops automatically), grants access to all your private repos in one install without per-repo collaborator invites, and delivers webhooks for every installed repo from one place.

1. In GitHub, go to **Settings → Developer settings → GitHub Apps → New GitHub App** (under your personal account or organization).
2. Fill in the basics:
   - **GitHub App name:** e.g. `Foregent` (its URL slug determines the bot identity `<slug>[bot]`, e.g. `foregent[bot]`, which Foregent auto-discovers via `GET /app`).
   - **Homepage URL:** your repo or Coordinator URL (e.g. `https://github.com/<you>/foregent`).
   - **Callback URL / Device flow / Setup URL:** leave blank / unchecked (not used).
   - **Webhook:**
     - Check **Active**.
     - **Webhook URL:** `https://foregent.example.com/webhooks/github`
     - **Webhook secret:** generate a strong random secret (e.g. `openssl rand -hex 32`) → save as `GITHUB_WEBHOOK_SECRET`.
3. Set **Repository permissions**:

   | Permission | Access | Why |
   |---|---|---|
   | **Contents** | **Read & write** | `git clone`/`fetch`/`push`, branches, and GraphQL repository queries |
   | **Pull requests** | **Read & write** | `gh pr create`/`edit`/`comment`, PR metadata, and mergeability queries |
   | **Issues** | **Read & write** | PR conversation comments (`issue_comment` API and webhook) |
   | **Actions** | **Read-only** | Subscribe to `workflow_run` webhooks and inspect failing CI logs (`gh run view`) |
   | **Checks** | **Read-only** | *(Recommended)* Lets agents inspect check runs via `gh pr checks` |
   | **Metadata** | **Read-only** | Required automatically by GitHub |
   | **Workflows** | **Read & write** | *(Optional)* Only needed if you want agents to edit `.github/workflows/*.yml` |

   *(Organization permissions and Account permissions can all stay **No access**.)*

4. Under **Subscribe to events**, check these 7 events:
   - **Push** (`push`) — detects merge conflicts on open PRs when `default_branch` advances
   - **Workflow run** (`workflow_run`) — wakes on failed/timed-out CI runs
   - **Pull request** (`pull_request`) — closed without merge, reopened, draft/ready, edited, dequeued
   - **Pull request review** (`pull_request_review`) — submitted, edited, dismissed
   - **Pull request review comment** (`pull_request_review_comment`) — inline review comments
   - **Pull request review thread** (`pull_request_review_thread`) — resolved/unresolved threads
   - **Issue comment** (`issue_comment`) — PR conversation comments
5. Under **Where can this GitHub App be installed?**, choose **Only on this account**.
6. Click **Create GitHub App**, then on the App settings page:
   - Copy the numeric **App ID** → `GITHUB_APP_ID`.
   - Under **Private keys**, click **Generate a private key** to download the `.pem` file → `GITHUB_APP_PRIVATE_KEY` (PEM contents) or `GITHUB_APP_PRIVATE_KEY_FILE` (file path).
7. Go to **Install App** in the left sidebar and install it on your account:
   - Choose **All repositories** (recommended—covers all current and future private repos and any private dotfiles overlay repo under that account) or **Only select repositories**.
   - You do **not** need `GITHUB_INSTALLATION_ID` unless you want to force one specific installation; Foregent auto-discovers installation IDs per repo owner via `GET /app/installations`.

---

## 3. Wire Secrets into Foregent

### Coordinator Environment / Kubernetes Secret
See [deploy/k8s/secret.example.yaml](../deploy/k8s/secret.example.yaml):

| Variable | Required | Source |
|---|---|---|
| `LINEAR_CLIENT_ID` | Yes | Linear OAuth app |
| `LINEAR_CLIENT_SECRET` | Yes | Linear OAuth app |
| `LINEAR_WEBHOOK_SECRET` | Yes | Linear OAuth app webhook signing secret |
| `GITHUB_APP_ID` | Yes (with GitHub) | GitHub App numeric App ID |
| `GITHUB_APP_PRIVATE_KEY` | Yes* | GitHub App `.pem` contents (real newlines or `\n` escapes) |
| `GITHUB_APP_PRIVATE_KEY_FILE` | Yes* | Alternative to `GITHUB_APP_PRIVATE_KEY`: path to `.pem` file |
| `GITHUB_WEBHOOK_SECRET` | If receiving GH webhooks | GitHub App webhook secret |
| `GITHUB_INSTALLATION_ID` | No | Optional override; otherwise auto-discovered per repo owner |
| `WORKER_TOKENS` | Yes | Comma-separated random Bearer tokens shared with Workers |
| `STATUS_TOKEN` | No | Optional Bearer token for `GET /api/status` |

\* Set one of `GITHUB_APP_PRIVATE_KEY` or `GITHUB_APP_PRIVATE_KEY_FILE`.

### Worker Environment
Workers only need `FOREGENT_WORKER_TOKEN` (matching one entry in `WORKER_TOKENS`) plus Harness logins/API keys and optional build cache vars (`SCCACHE_DIR`, `RUSTC_WRAPPER`). No static `GITHUB_TOKEN`, `LINEAR_API_TOKEN`, or git author config is needed on Workers—the Coordinator injects fresh per-Turn tokens and the App's `<slug>[bot]` git author identity on every Turn.

---

## 4. Verify Credentials with Contract Tests

Before deploying, validate both apps against the live APIs using the opt-in contract tests:

```bash
# Verify Linear client_credentials OAuth + GraphQL viewer/team access
LINEAR_CLIENT_ID=... LINEAR_CLIENT_SECRET=... \
  go test -tags=contract -v ./internal/linear

# Verify GitHub App RS256 JWT, bot identity discovery, installation token, and GraphQL query
GITHUB_APP_ID=... GITHUB_APP_PRIVATE_KEY_FILE=/path/to/app.pem GITHUB_TEST_REPO=<owner>/<repo> \
  go test -tags=contract -v ./internal/github
```
