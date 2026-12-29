# Programmatic Harness Driving Instead of `herdr` TUI Multiplexing

Workers drive `agy`, `claude`, `codex`, and `pi` programmatically via their structured streaming JSON/RPC interfaces rather than launching interactive TUIs inside `herdr`.

## Considered Options

- **`herdr` terminal multiplexing** (Foregent V2): provides SSH-attachable live TUI panes, but depends on screen-scraping agent states, requires keeping parked agent processes alive in RAM (`MAX_AGENTS` vs `MAX_ACTIVE`), breaks on interactive workspace-trust modals, and cannot stream structured tool/thought activities to Linear's Agent API.

## Consequences

- Workers stream normalized tool starts/completions, thoughts, final responses, and errors directly to Linear's `AgentActivity` timeline, and support follow-up steering (mid-Turn for `agy` ACP/`codex`/`pi`; queued at sub-turn boundary for `claude` `stream-json`) and clean `stop` interruption across all four Harnesses.
- Idle Sessions exit their Harness process and resume their Harness Thread from disk on the next event, removing RAM pressure for parked PRs and aligning cleanly with future ephemeral Kubernetes workers (e.g., Agent Substrate).
- Operators observe live progress in Linear (and via Coordinator status / Worker JSONL logs) rather than attaching to interactive terminal panes.
