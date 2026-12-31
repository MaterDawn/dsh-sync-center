# Changelog

All notable changes to `dsh-sync-center` will be documented in this file.

## [2.2.11] - 2026-12-31

### Fixed
- **Prevent duplicate proxy workspaces caused by synthetic `*:unfiled` folders**: `proxyDirForFolder()` now filters real remote folders (`workspaceId && path && !isProxy`) instead of counting `*:unfiled`, pins already-bound proxy folders and the primary remote folder to the legacy directory (`remote-workspaces/<hostId>`), and keeps secondary real workspaces in per-workspace directories.
- **Auto-prune empty duplicate proxy workspaces**: `ensureProxyWorkspaces()` now automatically removes empty orphaned proxy workspaces (`sessionIds.length === 0`) belonging to active remote hosts and deletes their empty directories.

## [2.2.10] - 2026-12-30

### Changed
- **Make turn model pill completely non-interactive**: moved `.dsh-sync-turn-model-pill` outside the `<button class="dsh-sync-turn-proc">` into a static sibling inside a `.dsh-sync-turn-proc-row` flex container, set `cursor: default`, and removed pill hover/transition rules so clicking or hovering the pill has zero reaction while the left status label remains collapsible.

## [2.2.9] - 2026-12-30

### Fixed & Changed
- **Align turn model pill display name and effort with composer**: read `modelDirectories.catalogState.getSnapshot().value.groups` (matching `@deepseek-ai/dsh-client-ui-model-selection`'s `ModelCatalogState` shape), trigger `readCatalog()` automatically when empty, and look up advertised effort names (falling back to `'Medium'` instead of `'Med'`).
- **Move model pill beside turn status label**: removed `margin-left: auto` and locked `.dsh-sync-turn-proc-left` width (`flex: 0 0 auto`) so the pill renders immediately next to `已完成，用时 ... ⌄` / `处理失败` / `已停止`.
- **Strengthen pill visual styling**: bumped typography (`12px` / `font-weight: 600`), icon stroke weight (`1.55`), subtle brand/semantic tinted borders & backgrounds (including hover emphasis and error/stopped tones), and soft elevation shadow while staying consistent with DSH theme tokens.

## [2.2.8] - 2026-12-30

### Fixed
- **Fix Cordis lifecycle injection and reactive hooks for per-turn model pill**:
  - Deferred `dsh-sync:model-trace` and `dsh-sync:turn-model` registration via `ctx.inject(['uiConversation'], ...)` instead of synchronous `ctx.get('uiConversation')` during `apply(ctx)`.
  - Added reactive `modelCatalogStore` wired through `ctx.inject(['modelDirectories'], ...)` so friendly model names update whenever the model catalog finishes loading.
  - Updated `TurnProcessWithModelView` to call `props.useTurnData('dsh-sync:turn-model')` and `props.useProjection('modelSelection')` reactively before falling back to `turn.data` and session projection snapshots.
  - Logged registration/injection errors with `console.warn` instead of swallowing them silently.

## [2.2.7] - 2026-12-30

### Fixed
- **Fix turn model pill not rendering on settled turns**:
  - Changed `conversation.chat.node` (`key: 'turn-process'`) registration from `priority: 10` to `priority: -10` so `TurnProcessWithModelView` shadows the built-in `TurnProcessNodeView` (`priority: 0`, lowest priority wins).
  - Unified `dsh-sync:turn-model` location data key from `'dsh-sync-turn-model'` to `'dsh-sync:turn-model'` to satisfy `ConversationAssembler`'s `data.key === context.kind` assertion.

## [2.2.6] - 2026-12-30

### Added
- **Per-turn AI model pill on every answer header**: tracks the active model per turn via `dsh-sync:model-trace` and `dsh-sync:turn-model` (reading `model/selection`, `request/header`, `request/context`, and `assistant/message.request`, with fallback to `modelSelection` projection), and renders a frosted pill aligned to the right of every settled `turn-process` bar — regardless of whether the turn succeeded (`已完成，用时 ...`), failed (`处理失败`, red accent), or stopped (`已停止`, amber accent). Displays friendly catalog name + reasoning effort badge with full `provider · model · effort` tooltip, adapting cleanly on mobile screens.

## [2.2.5] - 2026-12-30

### Fixed
- **Prevent `SessionFormatError: system/message requires a protected first surface head` on mirror sessions**: brand-new mirror sessions now seed a protected `system/message` head (`surfaceOp: 'append'`, matching an open `turn`/`step`) before their first surface event (`user/message`, `developer/message`, `assistant/message`, or `tool/result`), so DSH v3/v4 log validation stays valid even if a local turn later executes on the session. Existing mirrors whose first surface event is already a non-system message are left untouched.
- **Stop `@deepseek-ai/dsh-session-auto-resume` from mis-resuming mirror sessions**: added `pruneMirrorAutoResumeMarkers()` (run on startup and dispose) to remove remote mirror IDs from `storages/session_auto_resume.json` (`tables.running`) and dismiss pending auto-resume entries for mirror sessions.
- **Thorough corrupt-mirror auto-healing**: `removeMirrorSessionDirs()` now also deletes `storages/session_projcache/sessions/<id>.json`, and `installNativeRouteHooks()` wraps `sessionQuery.observeSession` to auto-heal and retry once if a mirror session fails to load with `corrupt` or `SessionFormatError`.

## [2.2.4] - 2026-12-29

### Fixed
- **Forward mirror-side `permission/preset` switches to owning host**: DSH 0.4's composer permission picker submits `/permission <preset>` directly instead of calling `permissionPresets.setPreset`. Added a `permission/preset` listener in the mirror branch of `onSessionEvent` (guarded by `materializingSessions` and `applyingPermissionSessions` to prevent feedback loops) so permission changes on a mirror immediately invoke `task.setPermission` on the owning host and update `summary.permissionPreset`. Also flushed the durable session log after `setPermissionOnLocal`.
- **Keep system notices out of session previews**: `previewFromEvent` now ignores non-human `user/message` events (`source.kind !== 'user'`), preventing `[model changed: ...]` and context injection notices from overwriting the real conversation preview in `RemoteDock` and session lists.

## [2.2.3] - 2026-12-29

### Fixed
- **Fix stale sidebar red dot after server restart / reconnect**: `waitForUi` and `handleSseStream` now emit `{ reset: true, cursor: uiSeq }` when a reconnecting browser presents `cursor > uiSeq` (e.g. after a server restart resets `uiSeq` to `0`).
- **Keep sidebar trigger and Sync Center modal state aligned**: added `syncStore.ingestState(state)`, triggered a `refreshState()` immediately before re-entering the SSE loop after any disconnect, and had `Overlay` write fetched `/state` payloads back into `syncStore` (tracking `lastStoreVersionRef` to avoid redundant refreshes).

## [2.2.2] - 2026-12-29

### Fixed
- **Permission preset parity (`完全权限` / `工作区内修改`)**: tracked and synced `summary.permissionPreset` across owning and mirror hosts, broadcast `session.upsert` on `permission/preset`, and added `findPermissionPresetInEvents` + `ensureMirrorPermissionPreset` (invoked on both early-return and end-of-replay paths in `_materializeRemoteSessionInner` using `_dshSyncBypass: true`).
- **Compaction & slash-command sync**: added `command/run`, `command/done`, `compaction/start`, `compaction/summary`, and `compaction/end` to `KEEP_EVENT_TYPES` and `compactEvent` (stripping heavy `summary`/`rawOutput`/`shadowedSeqs` down to counts). Replayed `command/run` + `command/done` verbatim (deduplicating `commandId` and omitting unmapped `sourceEventSeq`), and safely projected auto-compactions into log-only `command/run` + `command/done` events without risking `SessionFormatError` on local `shadowedSeqs`.
- **Footer stats & context occupancy ring parity**: added `request/context` (`{ provider, model, contextWindow }`) sync (replayed strictly inside an open turn, plus lazy injection before `assistant/message` when missing), added `extractFirstTokenTime()` to preserve a single lightweight `text-chunks` first-token timestamp in `assistant/message.data.stream` for accurate `tok/s`, and preserved original `ev.time` on `assistant/message`, `tool/call`, `tool/result`, `step/end`, `command/*`, `request/context`, and metadata events (widening future clock-skew tolerance to 60s).

## [2.2.1] - 2026-12-29

### Fixed
- **Preserve failed turns (`处理失败` / `本轮运行失败`) during mirror sync**: fixed `_materializeRemoteSessionInner` prematurely closing newly-opened turns when DSH 0.4 emits `turn/start` → `step/start` before the human `user/message`, which had silently dropped subsequent `turn/end { reason: { kind: 'error' } }` events. Also added a safeguard so error `turn/end` events arriving with no open turn still synthesize a `turn/start` → `turn/end (error)` pair.
- **Sync `failed` / `lastError` & guard context-injection events**: tracked `summary.failed` and `summary.lastError` across `onSessionEvent`, `handleRemoteSessionEvent`, and `handleRemoteSessionUpsert`; prevented non-human `user/message` context injections (`runtime-context`, `time-context`, `agent-instructions`) from flipping remote `running` or overwriting `preview`.
- **Remote dock failure badge**: `RemoteDock` now shows a red indicator dot, `处理失败` badge, and `本轮运行失败 · <error>` message instead of `已完成 · ...` when the remote turn errored.

## [2.2.0] - 2026-12-29

### Added
- **Editable `~/.dsh/AGENTS.md` and shared memories**: click the `全局工作指令` card (or its `编辑` button) or any `shared/*.md` item to edit Markdown directly inside the Sync Center, with automatic rotating backups (keeps 3 newest) and instant cross-node broadcast.
- **Adaptive cross-platform memory sync & controls**: added `detectMemoryAdaptation()` to automatically classify adaptable memories (`IDENTITY`, `SOUL`, `USER`, `MEMORY`, `DOMAIN-NOTES`, `*_memory.md`) as cross-platform and inject them into `buildMemoryPrompt()` (deduplicated by hash, default budget raised to `12000` chars). Added one-click `✓ 全平台 / 仅来源端` toggle buttons on memory list items, a 4-mode `<select>` (`自动适配` / `全平台同步` / `仅来源主机` / `不注入上下文`) in the preview pane, a `同步自适应记忆` toolbar button, and live `memory.override` sync across nodes.
- **Offline node memory cleanup**: `remove_node` now removes orphaned `hosts/<nodeId>` memory entries alongside proxy workspaces.

## [2.1.3] - 2026-12-29

### Changed
- **Unified `节点名称` field**: merged `显示名称` and `文件夹角标文案` into a single `节点名称` input with live pill preview so host names, status bars, node cards, and sidebar folder badges always stay in sync.
- **Respect explicit custom labels**: stopped forcing explicit `'电脑'` labels back to `'PC'`; automatic `PC` / `PC1` / `PC2` numbering now applies strictly to nodes using `PC` (case-insensitive) or empty default labels.
- **Zero-disconnect metadata saves**: `save_config` only restarts tunnels/sockets when connection parameters (`role`, `instanceId`, `connectionMode`, `hubOrigin`, `tunnel`, or `token`) actually change. Renaming a node or changing its color pushes live `hello` and `workspace.upsert` frames over the existing open WebSocket without dropping the link.

## [2.1.2] - 2026-12-29

### Fixed
- **Prevent accidental identity overwrite when toggling switches**: `toggleInstantPref` now sends only `{ action: 'save_config', [key]: value }` instead of the entire unsaved form draft.
- **Stop role switch from mutating `instanceId` or setting Hub `hubOrigin`**: switching between `Hub` and `Node` now preserves `instanceId`, clears `hubOrigin` when configured as `Hub`, and warns if the user manually edits `instanceId`.
- **Migrate local folders & sessions on `save_config` and notify peers**: changing `badgeLabel`, `displayName`, or `instanceId` updates local folder metadata, re-keys local folders/sessions on ID change (removing orphan `oldId` records), and broadcasts updated `hello` + `workspace.upsert` frames immediately.
- **Prefer live/local folder on badge title collision**: `decorateWorkspaceFolders` now prioritizes local > online > non-empty folders so stale offline entries cannot override active badges.

### Added
- **Remove stale offline nodes**: added `remove_node` action and a `移除` button on offline remote node cards to clean up decommissioned nodes and their proxy folders.

## [2.1.1] - 2026-12-29

### Changed
- **Native DSH Settings modal redesign**: rebuilt the Sync Center overlay to match DSH's native `SettingsRoot` / `Modal` design system (`920×740` centered 2-column CSS Grid with `204px` left navigation rail, crisp 16×16 outline SVG icons, `--dsh-frame-overlay-top` titlebar clearance with separate `.dsh-sync-mask` scrim, live status/RTT/topology/`立即同步` in the rail footer, minimal `54px` right header with native `28×28` close icon, full-width right content cards eliminating empty space, monochrome primary buttons, and responsive `< 768px` horizontal navigation strip).
- **Plugin description wrapping**: removed clipping on plugin cards by allowing full wrapped display (`overflow-wrap: anywhere`) inside `.dsh-sync-schedule`.
- **Automatic `PC` badge label & numbering**: standardized default desktop badge labels from `电脑` to uppercase `PC` via `resolveNodeBadgeLabels()`, automatically numbering multiple PC nodes deterministically as `PC1`, `PC2`, ... across node cards and folder badges while preserving custom labels.
- **Role-switch draft follow**: switching between Hub and Node in `节点与配置` now remembers per-role drafts and updates identity/endpoint defaults automatically without losing previous edits.
- **Official-matching sidebar trigger**: aligned the `同步中心` sidebar footer button geometry, hover fill, and active background with native DSH sidebar items, placing the live status dot neatly on the right.
- **Mobile master-detail & status footer**: on viewports `<= 767px`, `记忆` and `技能` switch cleanly between full-height list and preview (with `← 返回列表`), hiding the redundant modal header title to prevent truncation and anchoring a compact status/sync footer bar at the bottom.

### Fixed
- **npm plugin `engines.dsh` hash propagation**: included `pkgMeta.engines.dsh` in npm plugin hashing in `lib/sync-center.js` so local `engines.dsh` compatibility adjustments immediately propagate across nodes.

## [2.1.0] - 2026-12-29

### Added
- **Context-injection & reasoning sync**: preserves `append`-surface non-user `user/message` context injections (`agent-instructions` / `~/.dsh/AGENTS.md`, `runtime-context`, `time-context`, `session-reference`, `skill-invocation`, `schedule`) and `developer/message` across hosts without closing open turns or overwriting `summary.preview`, and surfaces live `思考 · ...` summaries in the compact dock.
- **SSE real-time UI stream**: adds `GET /dsh-sync/api/stream` (`text/event-stream` with keepalive & replay) with transparent fallback to `/events` long-polling.
- **50ms stream micro-batch coalescing**: merges consecutive `text-delta` and `reasoning-delta` frames within 50ms while flushing immediately on `end` or tool calls.
- **Adaptive gzip frame compression**: capability-negotiated via `hello.caps.gz`; compresses outbound frames `> 4 KB` with level-1 gzip (`{ __gz }`) when smaller and transparently inflates on receipt, tracking `bytesSaved`.
- **Partitioned digest handshake**: exchanges deterministic section digests (`memory`, `skills`, `models`, `plugins`, `schedules`) in `hello` and `manifest`.
- **Heartbeat RTT & connection diagnostics**: measures real `rttMs` via timestamped WebSocket `ping`/`pong`, exposes live latency/plugin version/bytes saved in UI, and adds `test_connection` probe button.
- **Split dirty-flag persistence & folder broadcast dedup**: tracks `dirtyState` / `dirtySessions` independently and skips unchanged `workspace.upsert` broadcasts.
- **Selective `useSyncStore(selector)` hooks**: prevents unrelated sidebar clock icons from re-rendering on streaming tokens.
- **Premium UI redesign**: sticky bottom unsaved-changes bar spanning Identity & Connection cards, instant-save modern Toggle Switches for boolean prefs, balanced 2-row Card 1 grid, responsive non-clipping header/tab bar, live `● 已连接 · <N>ms` pill with transfer stats tooltip, HTTPS/WSS suggestion banner, and node RTT/version/uptime cards.
- **Portable test coverage**: added `test/v210-perf-context-ui.test.mjs`.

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
