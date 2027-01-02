# Foregent

Foregent is a minimal, code-configured, Linear-driven multi-agent coding system written in Go (`module github.com/jimpo/foregent`). A stateless **Coordinator** receives Linear and GitHub webhooks and dispatches work over outbound WebSockets to connected **Workers**, which manage isolated `git worktree` checkouts and drive CLI coding **Harnesses** (`agy`, `claude`, `codex`, `pi`) programmatically.

- Architecture & protocol spec: [ARCHITECTURE.md](ARCHITECTURE.md)
- Linear & GitHub App setup: [docs/SETUP.md](docs/SETUP.md)
- Canonical domain terminology: [GLOSSARY.md](GLOSSARY.md)
- Architectural decisions: [docs/adr/](docs/adr/)

## Build

If you use Nix (or don't have Go on `PATH`), enter the dev shell defined in [flake.nix](flake.nix) with `nix develop` (or prefix commands with `nix develop -c ...`):

```bash
go build -o bin/foregent ./cmd/foregent
```

## Run

### Coordinator

```bash
export LINEAR_CLIENT_ID=...
export LINEAR_CLIENT_SECRET=...
export LINEAR_WEBHOOK_SECRET=...
export GITHUB_APP_ID=...               # GitHub App numeric ID (required when GITHUB_WEBHOOK_SECRET is set)
export GITHUB_APP_PRIVATE_KEY_FILE=... # path to App .pem file (or set GITHUB_APP_PRIVATE_KEY PEM contents)
export GITHUB_WEBHOOK_SECRET=...       # optional inbound GitHub webhook HMAC secret
# export GITHUB_INSTALLATION_ID=...    # optional override; otherwise auto-discovered per repo owner
export WORKER_TOKENS=...               # comma-separated static Bearer tokens (required)
export STATUS_TOKEN=...                # optional Bearer token for GET /api/status
# export FOREGENT_LOG_LEVEL=info       # optional log level (debug, info, warn, error); overridden by --log-level

./bin/foregent coordinator --config deploy/config.example.toml --listen :8080
```

### Worker

```bash
export FOREGENT_WORKER_TOKEN=...   # scrubbed from env before spawning Harnesses
# export FOREGENT_LOG_LEVEL=info   # optional log level (debug, info, warn, error); overridden by --log-level
# GitHub installation tokens and git author identity are injected per-Turn by the Coordinator.

./bin/foregent worker \
  --coordinator wss://foregent.example.com/ws/worker \
  --work-root ~/.foregent \
  --max-concurrent-runs 3 \
  --tags devbox
```

### Status

Inspect connected Workers and active/idle Sessions from a Coordinator's `GET /api/status` endpoint:

```bash
export FOREGENT_COORDINATOR_URL=https://foregent.example.com # or wss://.../ws/worker
export FOREGENT_ADMIN_TOKEN=...                              # optional; matches Coordinator's STATUS_TOKEN

./bin/foregent status                 # connected Workers and Sessions
./bin/foregent status -v              # include Coordinator queue & webhook timestamps
./bin/foregent status --json          # raw /api/status JSON payload
```

`--coordinator` and `--token` flags override `FOREGENT_COORDINATOR_URL` and `FOREGENT_ADMIN_TOKEN`.

## Local Test-Drive (`foregent-sim`)

Drive the unmodified Coordinator + Worker locally against an in-process wire-level Linear/GitHub simulator (`internal/sim`) with zero external API calls:

```bash
# Instant zero-cost smoke drive (built-in echo Harness)
go run ./cmd/foregent-sim --harness echo

# Drive a real local Harness (agy, claude, codex, or pi)
go run ./cmd/foregent-sim --harness claude
```

## Testing

```bash
# Unit tests + wire-level Coordinator/Worker/GitHub/Linear E2E suite (offline)
go test -race -count=1 ./...

# Opt-in live contract tests against installed local Harness binaries & APIs
go test -tags=contract -v ./internal/harness ./internal/linear ./internal/github
```

### Pre-commit Hooks

Install the repo's [prek](https://prek.j178.dev/) hooks ([prek.toml](prek.toml)) to run `gofmt` and `go vet` on commit:

```bash
prek install
```

If `go` / `gofmt` are only available via the Nix dev shell, commit from inside `nix develop` or with `nix develop -c git commit ...`.

## Deployment

- **Container image:** [deploy/Dockerfile](deploy/Dockerfile) builds a minimal distroless static image for the **Coordinator** (`cmd/foregent` only, non-root UID `65532`, `linux/amd64` + `linux/arm64`). [.github/workflows/ci.yml](.github/workflows/ci.yml) runs `gofmt`, `go vet`, and `go test -race` on pull requests (and as a reusable workflow), while [.github/workflows/release.yml](.github/workflows/release.yml) calls `ci.yml` on pushes to `main` before building and pushing `ghcr.io/<owner>/<repo>:sha-<commit>` and `:latest`. To build locally from the repository root:
  ```bash
  docker build -f deploy/Dockerfile -t ghcr.io/jimpo/foregent:v0.1.0 .
  docker push ghcr.io/jimpo/foregent:v0.1.0
  ```
- **Kubernetes Coordinator:** [deploy/k8s/coordinator.yaml](deploy/k8s/coordinator.yaml) (`replicas: 1`, `strategy: Recreate`), [deploy/k8s/secret.example.yaml](deploy/k8s/secret.example.yaml), and [deploy/config.example.toml](deploy/config.example.toml).
- **Devbox Worker (Nix Home Manager):** [flake.nix](flake.nix) exports `packages.<system>.default` and `homeManagerModules.foregent-worker` ([deploy/nix/worker-module.nix](deploy/nix/worker-module.nix)). Run `sudo loginctl enable-linger <user>` on the devbox so the systemd user service starts at boot and stays alive after SSH logout.
