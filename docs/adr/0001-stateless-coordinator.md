# Stateless Coordinator with Worker-Reported Session State

The Coordinator keeps no database. It authenticates to Linear via OAuth `client_credentials` (caching the app-actor Bearer token in memory and re-requesting it on restart or expiry), and reconstructs Session-to-Worker affinity from the `register` handshake each Worker sends on WebSocket connect.

## Considered Options

- **Postgres or SQLite on the Coordinator**: adds operational state, migrations, and PVC/backup management for a single-operator K8s Deployment.
- **Linear OAuth `authorization_code` with refresh-token persistence**: requires either a PVC or K8s Secret write permissions to store rotating refresh tokens.
- **Boot-time Linear reconciliation for queued Sessions**: scans Linear for unstarted `AgentSession`s on startup, adding polling complexity and duplicate-dispatch edge cases.

## Consequences

- Coordinator K8s rollouts are zero-disruption for in-flight Turns (Workers keep running, buffer events briefly, and re-register on reconnect).
- Queued-but-unstarted dispatches held only in Coordinator RAM are lost if the Coordinator pod crashes mid-queue; recovering them requires nudging or re-triggering in Linear.
- `client_credentials` grants access to public Linear teams by default; private team access must be verified against Linear's workspace permissions (and if unsupported, would require falling back to an `authorization_code` token store).
