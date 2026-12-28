# 运维与部署指南（v2.0.0）

`dsh-sync-center` 采用 **1 台公网总协调服务器（Hub）+ N 台子节点主机（Node）** 架构。
所有节点安装同一个插件包，日常参数直接在界面中配置，无需手工编辑代码。

## 1. 接入模式

### 推荐：公网直连模式（`connectionMode: "direct"`）

只需 Hub 节点具备公网 HTTP/HTTPS 访问入口（无需为每台电脑维护 SSH 隧道）：

- Hub 节点设置：
  - `role`: `hub`
  - `publicHubUrl`: 例如 `https://your-server.example/dsh`（若无子路径前缀则为 `https://your-server.example`）
- 子节点设置：
  - `role`: `node`
  - `connectionMode`: `direct`
  - `hubOrigin`: 填入 Hub 的公网地址
  - 粘贴与 Hub 一致的共享 Token

若 Hub 前置了带登录重定向的反向代理/网关，请仅对携带 `Authorization: Bearer ...` 的以下两个路径放行（透传到 DSH 自身进行定时安全校验）：

- `/dsh-sync/link`（若有前缀则为 `/<prefix>/dsh-sync/link`，需支持 WebSocket Upgrade）
- `/dsh-sync/metrics`（若有前缀则为 `/<prefix>/dsh-sync/metrics`）

### 可选：SSH 隧道模式（`connectionMode: "ssh-tunnel"`）

若 Hub 仅监听内网/回环端口，可在子节点将连接模式切换为 **SSH 隧道**，并在界面填写 SSH 主机别名、本地转发端口、远端 DSH 端口与反向端口；插件会随 DSH 启停自动维护隧道并在断线后指数退避重连。

## 2. 共享 Token 凭据

Hub 与所有子节点必须在各自 `$DSH_HOME/.credentials.yaml` 的 `refs` 下配置相同的 Token（默认键名 `DSH_SYNC_TOKEN`）：

- **界面操作（推荐）**：在 **插件 → DSH 多节点同步中心 → 设置** 或 **同步中心 → 节点与配置** 中点击 **生成随机 Token** 并保存；点击输入框右侧 **小眼睛** 可随时查看并复制当前 Token（走 DSH 同源所有者鉴权接口）。
- **命令行工具**：
  - 生成：`node tools/gen-token.mjs token.tmp`
  - 写入：`node tools/set-ref.mjs <credentials.yaml 路径> DSH_SYNC_TOKEN`（从 stdin 读取，自动备份）
- **明文安全**：Token 绝不会写入 `config.json`，也不会下发给未鉴权的浏览器页面。

## 3. 安装与升级

### 桌面端 / Linux 节点（CLI）

```bash
dsh plugin --profile desktop add https://github.com/MaterDawn/dsh-sync-center.git
# 或本地源码目录
dsh plugin --profile desktop add file:/path/to/dsh-sync-center
```

服务端 Web profile（例）：

```bash
dsh plugin --profile web add file:/path/to/dsh-sync-center
systemctl restart dsh-web.service
```

> **服务端自动重启提示**：若配置了 `systemd` `.path` 监听自动重启服务，请监听外层 `package.json`（如 `/opt/dsh/package.json`），**不要**监听 `node_modules/@deepseek-ai/dsh/package.json`，否则 `npm install` 刚开始写入时就会提前触发重启并中断解压。

## 4. 自检与诊断

```bash
# 运行内置单元测试（多节点 Hub 转发、离线接管、semver 兼容拦截）
npm test

# 诊断接口（需 Bearer Token）
curl -H "Authorization: Bearer <token>" https://your-server.example/dsh/dsh-sync/metrics
```

开发者脚本（均通过环境变量读取地址与节点名，无硬编码）：

```bash
# 双向任务烟雾测试
DSH_SYNC_LOCAL_ORIGIN=http://127.0.0.1:3080 DSH_SYNC_HUB_ORIGIN=http://127.0.0.1:3081 node tools/sync-smoke.mjs

# 定时任务镜像烟雾测试
DSH_SYNC_LOCAL_ORIGIN=http://127.0.0.1:3080 DSH_SYNC_HUB_ORIGIN=http://127.0.0.1:3081 node tools/schedule-smoke.mjs

# 单次 RPC 调试
DSH_SYNC_HUB_ORIGIN=http://127.0.0.1:3081 node tools/rpc-call.mjs hub task.cancel '{"sessionId":"..."}'
```

## 5. 状态目录说明

| 路径 | 说明 |
| --- | --- |
| `$DSH_HOME/dsh-sync/config.json` | 角色、节点身份、角标样式、连接模式、上限配置 |
| `$DSH_HOME/dsh-sync/state.json` | 节点列表缓存、工作区文件夹、插件/模型/定时任务元数据 |
| `$DSH_HOME/dsh-sync/sessions.json` | 多节点合并会话索引（含离线接管 `ownerEpoch`） |
| `$DSH_HOME/dsh-sync/sessions/*.jsonl` | 精简事件缓存（用于秒开渲染与增量同步） |
| `$DSH_HOME/dsh-sync/memory/` | `shared/` 共享记忆与 `hosts/<nodeId>/` 专属记忆 |
| `$DSH_HOME/dsh-sync/skills/` | 跨端同步的技能文本资产 |
| `$DSH_HOME/dsh-sync/plugins/` | 同步的第三方/自研插件源码缓存 |

## 6. 常见状态排查

- **`token-missing`**：`$DSH_HOME/.credentials.yaml` 的 `refs` 下缺少 `DSH_SYNC_TOKEN` 或值为空。
- **`reconnecting` + `lastError`**：Hub 地址不可达、反向代理拦截了 `/dsh-sync/link` WebSocket 升级、或两端 Token 不一致（返回 401）。
- **某插件提示「DSH 版本不兼容」**：插件 `package.json` 中的 `engines.dsh` 不满足当前运行的 DSH 版本，同步中心会自动跳过安装以避免启动崩溃。
- **离线会话接管后显示「已接管」**：目标主机离线时发送消息会自动切换至本机继续执行；原主机重连后会依据 `ownerEpoch` 和平让出归属权，仅增量同步接管后的新消息。
