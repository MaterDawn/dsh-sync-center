# Changelog

All notable changes to `dsh-sync-center` will be documented in this file.

## [2.0.2] - 2026-12-29

### Added
- **Native schedule UI projection (P0-1)**: registers `sidebar.session.row.leading` (clock icon), `sidebar.session.row.hover` (frequency & next run time), and `conversation.session.header.utilities` (remote schedule popover with Run/Pause actions) using compact schedules delivered inside `/state?lite=1`.
- **Sidebar pending-interaction bridge (P0-2)**: registers remote active popups into DSH's `uiSession.registerPendingInteraction()` so mirrored sidebar rows natively show amber dot + `待回答` / `待审批` / `计划待审`.
- **Session Agent Preset sync (P0-3)**: preserves `agent-preset/selected` in `compactEvent` and session summaries, passing `agentPreset` when creating mirror sessions and syncing mismatches on existing mirrors.
- **Session read/unread/failed status sync (P0-4)**: hooks `sessionStatus.mark` and `turn/end`, merges state monotonically without echo loops, and prevents false unread dots after historical mirror replay.
- **Unarchive & archive-all sync (P1-5)**: hooks `workspaceController.unarchiveSession` and `archiveAllSessions` with cross-node RPC (`task.unarchive`, `folder.archiveAll`) and manifest reconciliation.
- **Layout order sync (P1-6)**: syncs workspace drag order (`insertBefore`), in-workspace session drag order (`insertSessionBefore`), and pin ordering (`layout.pinOrder`).
- **Running subagent count sync (P1-7)**: propagates `runningSubagentCount` and `runningSubagentIds` across nodes and marks remote running child subagents in `isRemoteSessionRunning()` and native client state.
- **Global `AGENTS.md` sync (P2-8)**: toggleable sync for `~/.dsh/AGENTS.md` with empty-content protection and automatic rotating backups (keeps 3 newest) before overwriting.
- **Global default & auxiliary model sync (P2-9)**: toggleable sync for `agentDefaultModel` and `auxiliaryModel` preferences across connected nodes.
- **Portable test coverage**: added `test/v202-full-sync.test.mjs` covering all 9 features.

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
