# dsh-sync-center

[English](./README.md) | **简体中文**

面向 [DeepSeek Harness (DSH)](https://github.com/deepseek-ai/deepseek-harness) 的**多节点 Hub-and-Spoke 实时同步插件**：用 **1 台公网总协调服务器（Hub）** 纳管 **任意数量的电脑/主机子节点（Node）**，支持公网 HTTP(S)/WebSocket 直连（或可选 SSH 隧道），**全 UI 可视化配置，零硬编码 IP/路径/Token**。

![多节点 Hub-and-Spoke 实时同步示意](docs/preview.svg)

## 解决什么痛点？

如果你同时在多台设备上使用 DSH（家里台式机、公司笔记本、云端 Linux 服务器、手机浏览器），通常会遇到这些问题：

1. **会话分散，手机/网页看不到桌面任务** — 不同主机各自为政，外出时无法查看家里正在跑的任务进度。
2. **公网 IP 只有一个，内网电脑难直连** — 为每台电脑开公网端口不安全，维护多条 SSH 隧道又极其繁琐。
3. **目标电脑关机/休眠，对话被卡死** — 希望即使原执行主机离线，也能直接在当前设备把这段对话继续下去。
4. **技能、记忆、模型、插件重复折腾** — 多端配置容易漂移，且 Windows / Linux / 桌面宽屏 / 手机窄屏适配需求不同。
5. **分不清文件夹跑在哪台机器上** — 想要清晰的云端/电脑角标区分归属，同时保留原生右键重命名能力。

`dsh-sync-center` 将以上能力打包成一个零外部依赖的可分发插件，装上即可在原生设置页完成配网。

---

## 架构与工作原理

```mermaid
flowchart LR
  subgraph Nodes["子节点主机（无需公网 IP）"]
    A["家里 Windows（role: node）<br/>桌面端"]
    B["公司笔记本（role: node）<br/>macOS / Windows"]
    C["Linux 算力机（role: node）<br/>无头主机"]
  end
  Hub["公网总协调服务器（role: hub）<br/>Linux · 网页 / 手机端入口"]
  A <-->|"WSS/WS + Bearer Token"| Hub
  B <-->|"WSS/WS + Bearer Token"| Hub
  C <-->|"WSS/WS + Bearer Token"| Hub
```

- **Hub-and-Spoke 中心转发**：子节点只需主动出站连接 Hub 的公网地址（`/dsh-sync/link`）。Hub 维护在线拓扑，汇总广播会话/工作区/资源变更，并按目标节点中转 RPC、历史分片与流式帧。
- **文件夹即执行主机**：远端工作区会在本机显示为带彩色云端/电脑角标的代理文件夹。在某个文件夹里新建任务或继续对话，插件会透明地把请求（含所选模型、权限档位、图片与文件附件）路由给归属主机执行，并实时回传输出帧。
- **按节点独立在线态**：每个节点单独维护在线状态与离线宽限期（默认 `5000ms`）。某一子节点掉线只会清理该节点的运行中转圈/计时，不会影响其他在线节点。
- **离线自动接管 & 重连无冲突交接**：当某个会话的归属主机离线时，你在当前设备直接发消息即可继续执行：
  1. 自动闭合原主机断连前未完结的轮次与工具调用（`reason: "abandoned"`），避免触发 DSH 事件校验报错。
  2. 递增 `ownerEpoch`、记录 `ownerChangedAt` 与 `takeoverBaseSeq`，将归属权切换至发送端本机。
  3. 若本机提交在落盘前就失败（例如尚未选择模型），自动回滚归属状态。
  4. 原主机重连后，按 `(ownerEpoch, ownerChangedAt)` 自动让出归属权，并从 `takeoverBaseSeq` 开始**增量拉取**接管后的新事件，无脑裂、不重复。
- **凭据安全**：节点间 WebSocket 链路与 `/dsh-sync/metrics` 强制校验 `Authorization: Bearer <token>`（`timingSafeEqual` 定时安全比较）。Token 仅存放在 DSH 凭据库 `$DSH_HOME/.credentials.yaml`，绝不写入明文 `config.json`。

---

## 核心功能

| 模块 | 行为说明 |
| --- | --- |
| **会话列表与帧级流同步** | 多节点会话合并展示，实时推送落盘事件与模型流帧（`start` / `chunk` / `end`），回答生成中即可同步看到思考、工具调用与正文。 |
| **简略 / 按帧状态栏** | 100% 保留原生输入框（模型、权限、`/`、`@`、图片、任意文件）；输入框上方状态栏可一键切换「简略 / 按帧」。 |
| **彩色云端/电脑角标 + 重命名** | 支持 `blue` / `teal` / `purple` / `amber` / `rose` 五色与云朵/显示器图标；默认保留原生右键 **重命名** 并自动广播同步到所有节点。 |
| **离线自动接管继续执行** | 目标主机离线时发送消息自动切换至本机继续执行，顶部徽章提示「已接管 · <本机名>」。 |
| **图片与文件附件** | 跨主机发送支持内联转发，历史会话附件按需拉取缓存。 |
| **记忆同步** | `shared/` 共享记忆双向实时同步并注入上下文；`hosts/<nodeId>/` 按主机隔离，不覆盖原生记忆。 |
| **跨平台技能同步** | 文本技能资产同步至 `$DSH_HOME/skills` 并自动重写路径；不覆盖本机原有技能，平台不兼容时自动跳过。 |
| **第三方 API 模型同步** | 双向同步 `cordis.patch.yml` 中的 `llm-pi-ai` 提供方及凭据，自动保留各端 `127.0.0.1` / `localhost` 本机回环地址不互覆。 |
| **已安装插件同步 & 版本拦截** | 按系统/形态/分辨率自适应启停，并在自动安装前校验 `engines.dsh` semver 范围，不兼容插件自动跳过并提示原因。 |
| **定时任务镜像与侧边栏时钟图标** | 定时任务仅在所属主机创建并执行一次；对端将活跃远端任务原生投影到左侧会话时钟图标、悬浮卡及会话头部弹窗（支持立即运行/暂停）。 |
| **交互弹窗与侧边栏状态同步** | 双向实时同步提问（`ask_user_question`）与审批（`approval`）弹窗，并通过 `uiSession.registerPendingInteraction()` 原生点亮左侧「待回答 / 待审批 / 计划待审」。 |
| **运行模式、已读状态与排序** | 同步会话 `agentPreset`（标准模式 / PTC 模式）、已读/未读/失败标记（历史回放不误报未读）、取消归档与批量归档、拖拽顺序、置顶顺序及子代理运行数。 |
| **全局 `AGENTS.md` 与默认/辅助模型** | 可开关同步 `~/.dsh/AGENTS.md`（空内容保护 + 覆盖前自动保留 3 份备份）及全局默认模型 / 辅助模型偏好。 |
| **上下文注入与实时思考** | 原位同步 `~/.dsh/AGENTS.md`、`runtime-context`、`time-context`、`session-reference`、`skill-invocation` 及 `developer/message`，并在简略状态栏实时显示 `思考 · ...` 摘要。 |
| **高效连通引擎（v2.1.0）** | SSE 持久推送（`/dsh-sync/api/stream`，自动降级 `/events`）、50ms 流帧微批合并、`> 4 KB` 自适应 gzip 压缩、分区 digest 增量握手、心跳 RTT（ms）、分离脏标记落盘及 `useSyncStore(selector)` 细粒度订阅。 |
| **全 UI 可视化配置** | 集成到 **插件 → 设置** 与同步中心 **节点与配置** 标签页，配备吸底未保存提示条、开关项即时生效、一键「测试连通」、HTTPS/WSS 安全提示、节点 RTT/版本/在线时长卡片、小眼睛查看/复制 Token 及一键复制子节点参数。 |

---

## 快速上手

### 1. 在 Hub 和各子节点安装

```bash
# 桌面端 / 子节点（desktop profile）
dsh plugin --profile desktop add https://github.com/MaterDawn/dsh-sync-center.git

# 公网 Linux 服务器（web profile）
dsh plugin --profile web add https://github.com/MaterDawn/dsh-sync-center.git
```

也可以从本地克隆安装：

```bash
git clone https://github.com/MaterDawn/dsh-sync-center.git
dsh plugin --profile desktop add file:/path/to/dsh-sync-center
```

安装完成后重启一次 DSH。

### 2. 配置公网 Hub（`role: "hub"`）

打开 **插件 → DSH 多节点同步中心 → 设置**（或侧边栏底部 **同步中心 → 节点与配置**）：

1. 节点角色选择 **公网总协调服务器 (Hub)**。
2. 填写唯一的 **节点 ID**（例如 `hub`）、**显示名称**、**文件夹角标文案** 和 **角标颜色**。
3. 填写 **对外公网地址**（例如 `https://your-server.example/dsh`）。
4. 点击 **生成随机 Token** → 复制保存 → 点击 **保存并应用**。
5. 可点击 **一键复制子节点接入参数**。

### 3. 接入子节点主机（`role: "node"`）

在每一台需要接入的电脑或服务器上：

1. 打开 **插件 → DSH 多节点同步中心 → 设置**。
2. 角色选择 **子节点主机 (Node)**，填写唯一 **节点 ID**（例如 `home-pc`、`office-mac`）。
3. 选择 **连接模式**：
   - **公网直连 IP / URL（`direct`，推荐）**：填入 Hub 公网地址。
   - **SSH 隧道（`ssh-tunnel`，可选）**：填写 SSH 主机别名与转发端口。
4. 粘贴与 Hub 一致的共享 Token，点击 **保存并应用**。

几秒内即可在 Hub 的 **已接入节点** 列表中看到新节点上线。

---

## 反向代理配置（Bearer 透传）

如果你的 Hub 前置了带登录页重定向的反向代理/网关，请**仅**对携带 `Authorization: Bearer <token>` 的以下两个路径放行登录重定向（交由 DSH 自身校验 Token）：

- `/dsh-sync/link`（需透传 WebSocket Upgrade）
- `/dsh-sync/metrics`（HTTP GET）

### Nginx 示例（挂载在 `/dsh/` 前缀下）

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

### Caddy 示例

```caddyfile
reverse_proxy 127.0.0.1:3080
```

> 若在 Caddy 上启用了认证中间件，请在存在 `Authorization: Bearer *` 时放行 `/dsh-sync/link` 与 `/dsh-sync/metrics`。

---

## 安全模型与诊断

- **凭据隔离**：Token 仅存储在 `$DSH_HOME/.credentials.yaml` 的 `refs.DSH_SYNC_TOKEN`，不会落入明文 `config.json`。
- **界面鉴权**：浏览器 UI 仅走 DSH 同源所有者鉴权接口；小眼睛查看 Token 接口（`reveal_token`）同样受该鉴权保护。
- **体积可控**：二进制与超大技能文件按 `$DSH_HOME/dsh-sync/config.json` 中的上限跳过同步。
- **兼容拦截**：插件同步安装前校验 `engines.dsh`，避免不兼容版本拖垮启动。

```bash
# 运行内置单元测试（semver 兼容拦截、Hub 转发、单节点离线隔离、离线接管与交接）
npm test

# 查看实时诊断指标（需 Bearer Token）
curl -H "Authorization: Bearer <token>" https://your-server.example/dsh/dsh-sync/metrics
```

更多运维细节、环境变量调试脚本与排障方法见 [docs/OPERATIONS.md](./docs/OPERATIONS.md)。

---

## 兼容性

- 要求 DeepSeek Harness `>=0.2.0`（已实测 `0.3.0-rc.5` 与 `0.4.0-rc.1`，兼容 `0.4.0` 的 `storages/workspace.json` v3 结构）。
- 零外部运行时依赖（`ws` 已内置于 `vendor/ws`）。
- 支持 Windows、Linux 与 macOS 混合组网。

## 开源协议

[MIT](./LICENSE) © 2026 MaterDawn
