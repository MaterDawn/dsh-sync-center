# dsh-sync-center

**English** | [简体中文](./README.zh.md)

A **Multi-Node Hub-and-Spoke real-time sync plugin** for [DeepSeek Harness (DSH)](https://github.com/deepseek-ai/deepseek-harness): run **1 public coordinator server (`Hub`)** and connect **N desktops, laptops, or servers (`Nodes`)** over direct HTTP(S)/WebSocket (or optional SSH tunnel) — with zero hardcoded IPs, paths, or tokens.

![Multi-node Hub-and-Spoke sync overview](docs/preview.svg)

## Why Use This? (Pain Points Solved)

If you use DeepSeek Harness across more than one machine (e.g., home PC, office laptop, cloud Linux server, and mobile browser), you hit five everyday frustrations:

1. **Fragmented sessions across machines** — tasks started on your desktop are invisible from your phone or cloud web UI.
2. **One public IP, many computers behind NAT** — exposing every home/office PC is risky and maintaining N SSH tunnels is painful.
3. **Sleeping/offline PC blocks your conversation** — you want to keep talking to a session even when the machine that started it goes offline.
4. **Duplicated setup everywhere** — skills, shared memory, third-party API models, and plugins drift out of sync across Windows/Linux/macOS and desktop/mobile screens.
5. **Hard to tell which machine owns which folder** — you want clear visual host badges without breaking native folder renaming.

`dsh-sync-center` solves all five out of the box with a single installable bundle and a native UI Settings page.

---

## Architecture & How It Works

```mermaid
flowchart LR
  subgraph Nodes["Child Nodes (NAT / Local Network)"]
    A["PC Home (role: node)<br/>Windows · desktop"]
    B["Office Laptop (role: node)<br/>macOS / Windows"]
    C["GPU Rig (role: node)<br/>Linux"]
  end
  Hub["Public Coordinator Server (role: hub)<br/>Linux · Web UI / Mobile"]
  A <-->|"WSS/WS + Bearer Token"| Hub
  B <-->|"WSS/WS + Bearer Token"| Hub
  C <-->|"WSS/WS + Bearer Token"| Hub
```

- **Hub-and-Spoke relay**: Child nodes only need outbound access to the Hub's public URL (`/dsh-sync/link`). The Hub maintains the live topology, fans out session/workspace/resource updates, and relays targeted RPCs, history chunks, and token-by-token stream frames between any pair of nodes.
- **Folder = Execution Host**: Each remote workspace appears as a proxy workspace folder with a colored cloud/desktop badge. Sending a task or follow-up inside a folder transparently routes it (including model selection, permission preset, images, and file attachments) to the owning node while streaming progress back frame-by-frame.
- **Per-Node Online Isolation**: Each node's health is tracked independently. If Node A drops offline, only Node A's running spinners/timers are cleared after a short grace period (`peerOfflineGraceMs: 5000`); Node B keeps running uninterrupted.
- **Offline Failover & Conflict-Free Reconnect**: If you send a message inside a session whose owning host is offline, execution automatically switches to the sender's machine:
  1. Dangling open turns/tool calls from the dropped host are cleanly closed (`reason: "abandoned"`) so DSH's strict event validator stays happy.
  2. Ownership advances with `(ownerEpoch, ownerChangedAt)` and records `takeoverBaseSeq`.
  3. If pre-flight submission fails before any event is appended (e.g., no model selected), ownership rolls back cleanly.
  4. When the offline node reconnects, it yields ownership to the higher epoch and fetches **only** post-takeover events (`seq > takeoverBaseSeq`) — no split-brain, no duplicate turns.
- **Zero-Trust Token Model**: Every host-to-host WebSocket link and `/dsh-sync/metrics` request requires `Authorization: Bearer <token>` using timing-safe comparison (`crypto.timingSafeEqual`). The token is stored exclusively in DSH's credential store (`$DSH_HOME/.credentials.yaml`), never in plaintext `config.json`.

---

## Feature Matrix

| Capability | Behavior |
| --- | --- |
| **Session list & frame streaming** | Merges sessions from all nodes into one sidebar, pushing durable events and live assistant stream frames (`start` / `chunk` / `end`). |
| **Compact / Frame dock** | Native composer stays 100% untouched (models, permissions, `/`, `@`, images, files). A slim dock above the composer toggles **简略 (compact)** vs **按帧 (live frames)**. |
| **Colored folder badges + rename** | Dynamic cloud/desktop SVG badges in 5 colors (`blue`, `teal`, `purple`, `amber`, `rose`). Preserves native right-click **Rename** and broadcasts renames to all nodes. |
| **Offline failover execution** | Seamlessly continues offline sessions on the machine you are typing from, with automatic ownership reconciliation on reconnect. |
| **Attachments (images & files)** | On-demand attachment sync and inline forwarding for cross-host prompts. |
| **Memory** | `shared/` memory syncs bidirectionally and injects into context; `hosts/<nodeId>/` stays isolated per machine. |
| **Cross-platform skills** | Syncs text skill assets to `$DSH_HOME/skills` with platform path rewriting; native skills are never shadowed. |
| **Third-party API models** | Syncs `llm-pi-ai` provider configs and credentials while preserving local loopback (`127.0.0.1` / `localhost`) endpoints per host. |
| **Plugin sync & version gate** | Syncs installed plugins across hosts with OS/surface/viewport adaptation and `engines.dsh` semver compatibility gating before auto-install. |
| **Mirrored schedules & clock icon** | Created and executed once on the owner host; peer nodes project active remote schedules directly into sidebar clock icons (`sidebar.session.row.leading`), hover cards, and a header popover with Run/Pause actions. |
| **Interactive popup & sidebar badge sync** | Mirrors live `ask_user_question` and `approval` popups bidirectionally with interactive cards, plus native sidebar `待回答` / `待审批` / `计划待审` status via `uiSession.registerPendingInteraction()`. |
| **Session mode, read state & order** | Syncs `agentPreset` (`standard` / `ptc`), read/unread/failed status (without false unread dots on replay), `unarchiveSession` / `archiveAllSessions`, drag ordering, pin order, and running subagent counts. |
| **Global `AGENTS.md` & model prefs** | Toggleable sync for `~/.dsh/AGENTS.md` (empty-write guard + rotating backups) and global `agentDefaultModel` / `auxiliaryModel` preferences. |
| **Context injections & live thinking** | Syncs `agent-instructions` (`~/.dsh/AGENTS.md`), `runtime-context`, `time-context`, `session-reference`, `skill-invocation`, and `developer/message` in-place, and shows live `思考 · ...` summaries in compact mode. |
| **High-efficiency transport (v2.1.0)** | SSE push (`GET /dsh-sync/api/stream`) with `/events` fallback, 50ms delta micro-batching, adaptive level-1 gzip (`> 4 KB`), partitioned digest handshakes, heartbeat RTT (`ms`), split dirty-flag persistence, and selective `useSyncStore(selector)` rendering. |
| **UI configuration** | Built into **Plugin Settings** (`settings.section`) and the **节点与配置** tab inside Sync Center — with sticky unsaved-changes bar, instant-save toggle switches, `测试连通` probe, HTTPS/WSS suggestion, live RTT/version node cards, eye toggle to reveal/copy tokens, and onboarding snippet copy. |

---

## Quick Start

### 1. Install on Hub and Nodes

```bash
# Desktop / Node profile
dsh plugin --profile desktop add https://github.com/MaterDawn/dsh-sync-center.git

# Headless Linux server (Web profile)
dsh plugin --profile web add https://github.com/MaterDawn/dsh-sync-center.git
```

Or install from a local clone:

```bash
git clone https://github.com/MaterDawn/dsh-sync-center.git
dsh plugin --profile desktop add file:/path/to/dsh-sync-center
```

Restart DSH once after installing.

### 2. Configure the Public Hub (`role: "hub"`)

Open **Plugin Settings → DSH Sync Center** (or click **同步中心 → 节点与配置** in the sidebar footer):

1. Set **Role** to **公网总协调服务器 (Hub)**.
2. Fill in unique **Node ID** (e.g., `hub`), **Display Name**, **Badge Label**, and **Badge Color**.
3. Set **Public Hub URL** (e.g., `https://your-server.example/dsh` or `https://your-server.example`).
4. Click **生成随机 Token**, save the token, then click **保存并应用**.
5. Click **一键复制子节点接入参数** to copy the onboarding snippet.

### 3. Configure Each Child Node (`role: "node"`)

On each desktop, laptop, or secondary server:

1. Open **Plugin Settings → DSH Sync Center**.
2. Set **Role** to **子节点主机 (Node)** and give it a unique **Node ID** (e.g., `home-pc`, `office-mac`).
3. Choose **Connection Mode**:
   - **Public Direct IP / URL (`direct`, recommended)**: paste the Hub URL.
   - **SSH Tunnel (`ssh-tunnel`, optional)**: fill in SSH host alias and forward ports.
4. Paste the shared Token from the Hub and click **保存并应用**.

The new node appears in the Hub's **Connected Nodes** list within seconds.

---

## Reverse Proxy Setup (Bearer Passthrough)

If your Hub sits behind a login-protected reverse proxy or gateway, allow requests carrying `Authorization: Bearer <token>` to bypass the browser cookie redirect **only** for these two endpoints (DSH itself performs timing-safe Bearer verification):

- `/dsh-sync/link` (WebSocket upgrade required)
- `/dsh-sync/metrics` (HTTP GET)

### Nginx example (mounted under `/dsh/`)

```nginx
location ~ ^/dsh/dsh-sync/(link|metrics)$ {
    proxy_pass http://127.0.0.1:3080/dsh-sync/$1;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_set_header Host $host;
    proxy_set_header Authorization $http_authorization;
    proxy_read_timeout 3600s;
}
```

### Caddy example (mounted at root)

```caddyfile
reverse_proxy 127.0.0.1:3080
```

> Caddy forwards `Upgrade` and `Authorization` headers natively. If you add auth middleware, exclude `/dsh-sync/link` and `/dsh-sync/metrics` when `Authorization: Bearer *` is present.

---

## Security & Privacy

- **Credentials**: Shared token lives only in `$DSH_HOME/.credentials.yaml` under `refs.DSH_SYNC_TOKEN`. It is never written to `config.json`.
- **Browser boundary**: The Web UI uses DSH's same-origin owner-authenticated API. The eye toggle calls `reveal_token` strictly over that authenticated API.
- **Data hygiene**: Large binary assets and oversized skill files are excluded from sync according to configurable limits in `$DSH_HOME/dsh-sync/config.json`.
- **Compatibility guard**: `engines.dsh` is evaluated before installing synced plugins to prevent version-mismatch boot failures.

---

## Diagnostics & Testing

```bash
# Run built-in unit tests (semver gate, Hub relay, per-node isolation, offline failover)
npm test

# Inspect live metrics (requires Bearer token)
curl -H "Authorization: Bearer <token>" https://your-server.example/dsh/dsh-sync/metrics
```

The `/dsh-sync/metrics` endpoint returns `role`, `online`, `nodes[]` (with `badgeLabel`, `badgeColor`, `dshVersion`, `online`), frame/stream/event counters, and `counts` for sessions, folders, memory, skills, plugins, models, schedules, and history sync state.

See [docs/OPERATIONS.md](./docs/OPERATIONS.md) for deployment checklists, troubleshooting, and developer smoke scripts.

---

## Compatibility

- Requires DeepSeek Harness `>=0.2.0` (tested on `0.3.0-rc.5` and `0.4.0-rc.1`, including DSH `0.4.0` `storages/workspace.json` v3).
- Zero external runtime npm dependencies (`ws` is vendored in `vendor/ws`).
- Supports Windows, Linux, and macOS hosts in mixed topologies.

## License

[MIT](./LICENSE) © 2026 MaterDawn
