# Changelog

All notable changes to `dsh-sync-center` will be documented in this file.

## [2.0.1] - 2026-12-29

### Added
- **Interactive user-question & approval popup sync**: hooks `userQuestions.dispatch` and `approval.decide` on the owning host and mirrors active popups (`prompt.open` / `prompt.close`) in real time across all connected Hub & Node hosts, including Hub relay, manifest hydration on reconnect, and `continued` timed questions.
- **Cross-host answering UI**: renders a native-styled interactive prompt card directly inside the remote session dock supporting single/multi-question pagination, single/multi-select options, option descriptions, plan/scope details, free-text answers, skip, and `allowed-once` / `rejected` approval decisions. Answering on either host resolves the tool call immediately and dismisses the popup on all other hosts.
- **Headless host support**: when a headless host has no local answerer (`NO_PROVIDER` for questions or `'unavailable'` for approvals) while a remote peer is online, it waits for the remote answer instead of failing closed.
- **Header badge indicator**: shows `待回答 · <host>` / `待审批 · <host>` with a pulsing amber dot while an interactive popup is pending.
- **Portable test coverage**: added `test/prompt-sync.test.mjs` covering remote answering, local-first answering, headless `NO_PROVIDER`, approval allow/reject/unavailable, and offline cleanup.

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
