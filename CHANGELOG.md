# Changelog

All notable changes to `dsh-sync-center` will be documented in this file.

## [2.0.0] - 2026-12-28

First public open-source release.

### Added
- **Multi-node Hub-and-Spoke architecture**: one public coordinator server (`role: "hub"`) connecting any number of desktop/laptop/server child nodes (`role: "node"`) via direct public HTTP(S)/WebSocket URL or optional SSH tunnel.
- **Hub relay & per-node isolation**: relays RPC, history chunks, stream frames, workspace updates, and state changes across connected nodes; disconnecting one node clears only that node's running state without affecting other online nodes.
- **Visual UI configuration (zero hardcoding)**: native DSH Plugin Settings panel (`settings.section` under **Plugin Settings**) plus a **节点与配置** tab inside Sync Center to configure role, `instanceId`, `displayName`, folder badge label & color (`blue` / `teal` / `purple` / `amber` / `rose`), connection mode, Hub URL, random token generation, one-click child-node parameter copy, and workspace delete lock.
- **Token reveal & copy**: eye toggle inside the Settings panel backed by DSH's owner-authenticated same-origin API (`reveal_token`).
- **Offline failover execution**: sending a message in a session whose owning host is offline automatically switches execution to the sender's machine, closes any dangling turn/tool events, rolls back on pre-flight errors, and reconciles ownership conflict-free on reconnect via `(ownerEpoch, ownerChangedAt)` with incremental catch-up from `takeoverBaseSeq`.
- **Cloud & desktop folder badges + preserved rename**: dynamic colored badges with cloud/desktop SVG icons; preserves native right-click workspace rename and broadcasts changes across nodes.
- **DSH version compatibility gating**: evaluates `engines.dsh` semver ranges before installing synced plugins so incompatible packages are skipped cleanly with an explicit warning.
- **DSH `0.4.0` workspace v3 compatibility**: `workspacePathOf()` resolves workspace directory paths across both `0.3.x` and `0.4.x` storage schemas.
- **Resource & model sync**: shared & host-scoped memory, cross-platform skills with path rewriting, third-party `llm-pi-ai` API models (preserving local loopback endpoints), installed plugins, and read-only mirrored schedules.
- **Portable test suite**: `npm test` covering semver gating, Hub relay, per-node offline isolation, and offline failover/reconnect handoff.
