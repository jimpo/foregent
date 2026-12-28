# CLIs (`gh`, `linearis`) Instead of MCP Servers

Agents interact with GitHub and Linear exclusively through the `gh` and `linearis` CLIs on `PATH` rather than MCP servers, and Foregent exposes no custom lifecycle MCP server of its own.

## Considered Options

- **Linear, GitHub, and custom Foregent MCP servers** (Foregent V2 and Cyrus): requires rendering and maintaining per-harness MCP configs across `agy`, `claude`, `codex`, and `pi`, inflates every Turn's context window with tool schemas, and couples agents to a bridge-hosted MCP endpoint.

## Consequences

- Zero per-harness MCP provisioning; Harnesses only need shell execution and the `gh`/`linearis` skills installed in the Worker environment.
- Turn-based execution and Linear terminal-state webhooks replace V2's `report_blocked` and `complete_task` MCP tools; sub-issue delegation uses `linearis issues create --parent-ticket ... --delegate ...`.
- The Coordinator injects `"Bearer <app_token>"` into each Turn's `LINEAR_API_TOKEN` environment variable (which `linearis` forwards verbatim as the `Authorization` header), keeping personal Linear API keys off Workers and attributing agent writes to the Foregent OAuth app.
