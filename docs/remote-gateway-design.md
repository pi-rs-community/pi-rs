# Pie 远程客户端模式与 iOS 支持整体设计方案

## 1. 背景与目标

当前 Pie（工程名 `PiCode`）是一个纯 macOS 原生应用（[README.md](file:///Users/bytedance/Documents/pi-rs-community/Pie/README.md#L3-L12)、[project.pbxproj](file:///Users/bytedance/Documents/pi-rs-community/Pie/PiCode.xcodeproj/project.pbxproj#L296-L300)），在本地通过 `Foundation.Process` 拉起 `pi --mode rpc` 子进程，并直接调用本地 `git` / `gh` / PTY / 文件系统完成工作台能力。

由于 iOS 沙盒无法在本地创建外部 CLI 子进程或托管本地开发环境，要支持 iOS / iPadOS，同时让 macOS Pie 也能连接远程 Linux/Mac 开发机，必须引入 **远程客户端模式**。

### 1.1 核心设计目标

1. **宿主机统一单入口**：由 `pi-daemon` 作为宿主机唯一的常驻守护进程，统一托管**交互式编程会话**和**后台 Always-On 会话**，避免用户维护两套常驻服务、两套配对凭据和割裂的会话视图。
2. **连接与会话解耦**：客户端仅负责 `attach / detach`；iOS 切后台挂起或网络切换（Wi-Fi ↔ 5G）时，远端 Agent 继续执行，重连后精确补发缺失事件，挂起的审批和弹窗不丢失。
3. **协议最大复用**：WebSocket 实时流内层直接复用现有 `pi-rpc` JSON 协议帧，保留 `pi-rs` 的 v4 JSONL 为单一事实源，避免另起一套平行协议或重型事件数据库。
4. **原生跨平台复用**：从 Pie 中抽离零 `AppKit` 依赖的共享 Swift Package **`PieCore`**，并复用近万行零 `AppKit` 依赖的 `WKWebView` 120Hz Transcript 渲染管线（[TranscriptWebPayload.swift](file:///Users/bytedance/Documents/pi-rs-community/Pie/PiCode/Features/Conversation/TranscriptWebPayload.swift)、[TranscriptWebTemplate.swift](file:///Users/bytedance/Documents/pi-rs-community/Pie/PiCode/Features/Conversation/TranscriptWebTemplate.swift)）。
5. **安全默认闭环**：借鉴 `pingdotgg/t3code` 的实战模式——扫码配对 + 设备级 Scope Token + 一次性短时 `ws-ticket` 换票 + 多路由自动切换 + 宿主机项目根目录白名单。

### 1.2 明确非目标（一期范围边界）

- 不在 iOS 本地运行 `pi-rs`、`git` 或 PTY 进程。
- 一期不自建托管云中继 Broker（如 `t3code` 的 T3 Connect）；但协议与路由模型原生预留 `relay` 路由位，一期支持 **局域网 Bonjour + Tailscale + 自备 HTTPS / Cloudflare Tunnel**。
- 不将 `pi-rs` 重写成全量 SQLite Event Sourcing 数据库；保留 v4 JSONL 持久化 + 网关内存 `seq` 环形缓冲。
- iOS 端一期不硬搬重桌面组件：`CodeEditSourceEditor` 多标签编辑器、内置 `WKWebView` Developer Browser + Element Picker、`MenuBarExtra`、本地 CLI 安装器。

---

## 2. 总体架构与执行边界

```mermaid
flowchart TD
    subgraph Clients["Clients (Apple Platforms)"]
        IOS["PieIOS App (SwiftUI + UIKit + WKWebView)"]
        MAC["PieMac App (SwiftUI + AppKit + WKWebView)"]
        CORE["PieCore Swift Package (Zero AppKit/UIKit)"]
        SUP["RemoteConnectionSupervisor (Multi-Route + Foreground Probe)"]
        BACKEND["WorkspaceBackend + AgentRuntime Protocols"]
        LOCAL["LocalMacBackend (macOS Local Process/FS)"]
        REMOTE["RemoteHostBackend (HTTPS REST + WSS Multiplex)"]
        IOS --> CORE
        MAC --> CORE
        CORE --> BACKEND
        BACKEND --> LOCAL
        BACKEND --> REMOTE
        REMOTE --> SUP
    end

    subgraph Transport["Network Routes (Same HostDescriptor)"]
        NET["LAN Bonjour TLS / Tailscale / HTTPS Tunnel"]
    end

    subgraph Daemon["Remote Host: pi-daemon (Single Long-Running Process)"]
        GW["Remote Gateway (axum HTTPS + WSS)"]
        AUTH["Auth & Pairing (Device Token + One-Time WS Ticket + Scopes)"]
        REG["Unified SessionRegistry (Lease + Idle Eviction)"]
        INT["InteractiveSessionManager (Standard pi-coding + pi-rpc + RingBuffer)"]
        BG["DaemonSessionRunner (Existing Always-On / Feishu / Timer / Dream)"]
        WSAPI["Workspace Services (Sessions / Git / Checkpoints / Files / Blobs)"]
        STORE["v4 JSONL Sessions + daemon/state.db + Worktrees"]

        GW --> AUTH
        GW --> REG
        GW --> WSAPI
        REG --> INT
        REG --> BG
        INT --> STORE
        BG --> STORE
        WSAPI --> STORE
    end

    SUP -->|"HTTPS + WSS"| NET
    NET --> GW
```

### 执行边界原则（Execution Boundary）

严格遵守宿主机与客户端的职责隔离：

| 归属 | 持有数据与能力 | 约束 |
| --- | --- | --- |
| **宿主机 `pi-daemon`** | `Session` 内存实例与生命周期、Provider 凭据与 OAuth、本地文件系统、Git / Worktree / Checkpoint、权限审批状态、v4 JSONL、`state.db` | 唯一事实源；所有工具执行和文件读写都在宿主机完成 |
| **客户端 `PieCore` + 平台壳** | Host 列表与路由偏好、Keychain 中的 `device_token`、草稿（`DraftStore`）、UI 布局/主题、活跃会话的视图投影缓存 | 纯表现与交互层；**绝不**把客户端本机文件系统路径或凭据混入远端执行环境 |

---

## 3. `pi-rs` 服务端设计：统一 `pi-daemon` 双轨宿主

### 3.1 Crate 依赖与模块布局

[domains/daemon/README.md](file:///Users/bytedance/Documents/pi-rs-community/pi-rs/domains/daemon/README.md#L24) 明确规定 `pi-coding` 不得反向依赖 `pi-daemon` 或 `pi-daemon-kernel`。新模块的落位完全遵守现有依赖 DAG：

```text
pi-rs/
├── crates/pi-rpc/
│   ├── src/output.rs               # 放开内存通道/AsyncWrite 输出（现有 #[cfg(test)] Destination::Writer 泛化）
│   └── src/ui.rs                   # 新增 pub fn RpcConnection::from_io / from_channels，供进程内调用
├── domains/daemon/kernel/
│   └── src/storage/schema.rs       # state.db SCHEMA_VERSION 5 -> 6：新增 remote_devices 表
├── domains/daemon/
│   ├── Cargo.toml                  # 新增依赖：pi-rpc, axum (带 ws feature), rustls/rcgen (局域网自签 TLS)
│   └── src/
│       ├── host/                   # 保留现有 Background DaemonSessionRunner（Feishu/Timer/Signal/Dream）
│       ├── interactive/ (新增)      # SessionRegistry + InteractiveSessionManager + SessionBroadcastHub
│       └── remote/      (新增)      # axum Remote Gateway（Auth/WS Multiplex/REST Workspace API/mDNS）
└── apps/pi-cli/
    └── src/commands/daemon.rs      # 扩展 CLI：--remote 启动项、设备配对二维码、已配对设备列表/吊销
```

### 3.2 `crates/pi-rpc` 最小化泛化

目前 [output.rs](file:///Users/bytedance/Documents/pi-rs-community/pi-rs/crates/pi-rpc/src/output.rs#L38-L45) 已存在 `Destination::Writer(Box<dyn AsyncWrite + Unpin + Send>)`（仅标注了 `#[cfg(test)]`），且 [ui.rs](file:///Users/bytedance/Documents/pi-rs-community/pi-rs/crates/pi-rpc/src/ui.rs#L403-L424) 中 `RpcConnection::with_reader` 本身就接受任意 `AsyncBufRead`。

只需做约 40 行改造：
1. 在 `output.rs` 新增 `Destination::Channel(mpsc::UnboundedSender<Vec<u8>>)`（或取消 `Destination::Writer` 的 `#[cfg(test)]` 限制）；
2. 在 `RpcConnection` 暴露 `pub fn from_channels(inbound: mpsc::UnboundedReceiver<Vec<u8>>, outbound: mpsc::UnboundedSender<Vec<u8>>) -> Self`（或 `from_io`）；
3. 增加可选配置 `keep_alive_on_disconnect` / 由外部显式 `AbortSignal` 驱动退出，避免客户端 WS 断开时触发 stdio EOF 逻辑直接销毁 `Session`；
4. 暴露 `RpcUiBridge::pending_requests_snapshot()`，用于在重连 `snapshot` 时下发当前仍未回答的 `extension_ui_request` 与 `permission_request`。

### 3.3 `pi-daemon` 内部双轨会话池与统一租约

不能把交互式会话直接塞进现有的 [DaemonSessionRunner](file:///Users/bytedance/Documents/pi-rs-community/pi-rs/domains/daemon/src/host/mod.rs#L214-L260)，因为后台会话挂了 `DaemonSessionPlugin`（改写 system prompt、去掉静态 `<cwd>`、注入 `<daemon_runtime>` / `outbox_send`）且只转发截断到 400 字符的 `DaemonLiveEvent`（[host_impl.rs](file:///Users/bytedance/Documents/pi-rs-community/pi-rs/domains/daemon/src/host/host_impl.rs#L83-L156)）。

因此在 `pi-daemon` 内部建立统一的 **`SessionRegistry`**，下挂两条会话轨道：

| 对比项 | `InteractiveProfile`（新增） | `BackgroundProfile`（现有） |
| --- | --- | --- |
| **创建方式** | 标准 `pi_coding::ProductSessionFactory`（保留完整 `cwd`、多根 workspace、项目 trust、项目级 MCP/Skills/JS Extensions） | `DaemonSessionRunner`（挂载 `DaemonSessionPlugin`、`tool_fence`、`ManagedWorktreeService`） |
| **驱动方式** | 客户端经 WS 发送完整 `pi-rpc` 命令（`prompt`/`steer`/`follow_up`/`abort`/`navigate_tree`/`fork`/`compact`/`bash` 等） | `DurableInbox` 排队触发（飞书、Timer、Signal、Dream） |
| **事件协议** | 完整 `pi-rpc` 事件帧（流式文本、思考、完整工具流式输出、`extension_ui_request`、`permission_request`） | `DaemonLiveEvent` + `PendingApproval`（远程网关同时支持下发完整消息与未决审批） |
| **空闲回收** | 无客户端订阅且空闲超过 TTL（如 30 分钟，可配置）时释放内存实例，保留 v4 JSONL | 现有 `DEFAULT_DAEMON_SESSION_IDLE_TTL`（5 分钟） |

#### 统一租约（Session Lease）与流转状态机

同一 `session_id` 在 `pi-daemon` 内存中永远最多只持有一个 `Session` 实例，防止多端或本地进程并发写坏同一份 JSONL：

```mermaid
stateDiagram-v2
    [*] --> OnDisk: "v4 JSONL only (Not Loaded)"
    OnDisk --> InteractiveActive: "Remote Pie open/create session"
    OnDisk --> BackgroundActive: "Feishu / Timer / Signal claim"
    InteractiveActive --> InteractiveActive: "Multi-Client Attach / Detach (Keep Running)"
    InteractiveActive --> OnDisk: "Idle TTL expired or ReleaseSessionLease"
    BackgroundActive --> InteractiveActive: "Takeover to Interactive (Release BG Lease -> Open Interactive)"
    BackgroundActive --> OnDisk: "Idle TTL expired or pi attach --takeover"
    OnDisk --> LocalCliOwned: "Local terminal pi --resume"
    LocalCliOwned --> OnDisk: "Local CLI exits"
```

> [!IMPORTANT]
> **多端并发仲裁**：当 Mac 远程 Pie 与 iPhone Pie 同时附着同一个 `InteractiveActive` 会话时，所有订阅客户端都会收到同一份按 `seq` 广播的事件流；写命令（`prompt`/`steer`/`abort`/审批答复）按到达顺序串行进入 `pi-rpc` 通道。首个答复某条 `permission_request` 或 `extension_ui_request` 的客户端胜出，网关随即向其他客户端广播该请求已解决（`interaction_resolved`），自动关闭其余设备上的弹窗。

### 3.4 `state.db` Schema v6 扩展

在 [schema.rs](file:///Users/bytedance/Documents/pi-rs-community/pi-rs/domains/daemon/kernel/src/storage/schema.rs#L6) 中升级 `SCHEMA_VERSION = 6`，复用现有 `pairing_codes`（约定 `channel_id = "remote-device"`），新增设备凭据表：

```sql
CREATE TABLE IF NOT EXISTS remote_devices (
    device_id TEXT PRIMARY KEY,
    device_name TEXT NOT NULL,
    platform TEXT NOT NULL CHECK (platform IN ('ios', 'ipados', 'macos', 'cli', 'other')),
    role TEXT NOT NULL CHECK (role IN ('owner', 'approver', 'observer')),
    scopes_json TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,      -- SHA-256(device_token)，数据库绝不存明文 Token
    created_at_ms INTEGER NOT NULL,
    last_used_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,       -- 默认 30 天滑动续期
    revoked_at_ms INTEGER
);

CREATE INDEX IF NOT EXISTS idx_remote_devices_active
    ON remote_devices(revoked_at_ms, expires_at_ms);
```

短时一次性 `ws_ticket` 仅存内存 `DashMap / Mutex<HashMap>`（30 秒 TTL，消费即删，daemon 重启自动失效），不落盘。

---

## 4. Remote Gateway Protocol v1（线协议契约）

### 4.1 认证、配对与方法级 Scope

本地 `<agent_dir>/daemon/daemon.sock` 继续仅服务本机 CLI（依赖 `0700` OS 权限）；Remote Gateway 作为独立开关的 HTTPS/WSS 监听端口，**所有非配对兑换端点均强制鉴权**。

#### 配对 + 换票 + 建连时序

```mermaid
sequenceDiagram
    participant CLI as Host CLI (pi daemon pair)
    participant Host as pi-daemon Remote Gateway
    participant App as Pie Client (iOS / macOS)

    CLI->>Host: Request one-time pairing code (daemon.sock)
    Host-->>CLI: 6-digit code + QR payload (hostId, routes, certPin, code, ttl=10m)
    Note over CLI,App: User scans QR code or enters 6-digit code in Pie
    App->>Host: POST /v1/auth/pair/redeem (code, deviceName, platform)
    Host-->>App: 200 OK (deviceId, deviceToken, scopes, HostDescriptor)
    Note over App: Store deviceToken + certPin in Keychain

    App->>Host: POST /v1/auth/ws-ticket (Authorization: Bearer deviceToken)
    Host-->>App: 200 OK (ticket, expiresInSec=30)
    App->>Host: WSS /v1/ws (First frame auth or Sec-WebSocket-Protocol ticket)
    Host-->>App: auth_ok (hostId, serverVersion, grantedScopes)
```

> [!TIP]
> **为什么采用 `/v1/auth/ws-ticket`（借鉴 `t3code`）？**
> 避免把长期 `deviceToken` 放进 WebSocket URL Query 参数（容易被反向代理、Tunnel 或系统网络日志记录泄漏）。`ws_ticket` 30 秒过期且一次性消耗，泄漏风险极低。

#### 细粒度 Scope 模型（连接鉴权 ≠ 全部权限）

| Scope | 允许能力 | `observer` | `approver` | `owner` |
| --- | --- | :---: | :---: | :---: |
| `host:read` | 读取 Host 信息、项目/工作区/会话列表、预算 | ✓ | ✓ | ✓ |
| `session:read` | 订阅会话实时流、读取历史消息与分支树 | ✓ | ✓ | ✓ |
| `approval:decide` | 响应权限审批与 `extension_ui_request` | ✗ | ✓ | ✓ |
| `session:write` | 新建/打开/删除会话、`prompt`/`steer`/`follow_up`/`abort`/`compact`/`fork`/`bash` | ✗ | ✗ | ✓ |
| `git:read` / `files:read` | 查看 Git 状态/Diff/Checkpoint/文件树与文件内容 | ✓ | ✓ | ✓ |
| `git:write` / `files:write` | Stage/Revert Hunk、Commit、创建 Worktree、恢复 Checkpoint | ✗ | ✗ | ✓ |
| `permission:mode` | 修改权限模式（如切到 `Bypass`） | ✗ | ✗ | ✓（需二次确认） |
| `admin:pair` | 生成新配对码、吊销其他设备 | ✗ | ✗ | 仅本机 CLI / 显式确认 |

### 4.2 REST API 清单（低频查询、大载荷与文件/Git 服务）

| 分组 | 端点 | 用途 |
| --- | --- | --- |
| **Host & Auth** | `GET /v1/host/info` | Host ID、主机名、OS、`pi-rs` 版本、支持能力位（`capabilities`） |
| | `POST /v1/auth/pair/redeem` | 用一次性配对码兑换 `deviceToken` 与最新 `HostDescriptor` |
| | `POST /v1/auth/ws-ticket` | 换取 30s 一次性 WS 建连票据 |
| | `GET/DELETE /v1/auth/devices[/:id]` | 查看/吊销已配对设备 |
| **Projects & Sessions** | `GET /v1/projects` | 扫描并返回项目分组与命名 Workspace Preset（替代本地 `SessionIndex`） |
| | `GET /v1/sessions` | 统一会话列表（含 `profile: interactive \| background`、`isRunning`、`pendingApprovals`、`updatedAt`） |
| | `POST /v1/sessions` | 在指定项目/Workspace/Worktree 中新建交互会话，返回 `sessionId` |
| | `DELETE /v1/sessions/:id` | 删除会话文件（若活跃先释放租约） |
| | `POST /v1/sessions/:id/takeover` | 将 `background` 会话无缝转为 `interactive` 会话 |
| **Git & Checkpoints** | `GET /v1/workspaces/:id/git/status` | 分支、工作区/暂存区变更文件清单与统计 |
| | `GET /v1/workspaces/:id/git/diff` | 支持 `scope=uncommitted\|staged\|branch\|turn&file=...`，带字节上限与截断标记 |
| | `POST /v1/workspaces/:id/git/hunk` | Stage / Unstage / Revert 单个 hunk |
| | `POST /v1/workspaces/:id/git/commit` | 提交变更 |
| | `GET/POST /v1/workspaces/:id/worktrees` | 列出 / 创建隔离 Git Worktree |
| | `GET/POST /v1/sessions/:id/checkpoints[/restore]` | 查看 Turn Checkpoints 与恢复（保留 Undo 快照） |
| **Files & Blobs** | `GET /v1/workspaces/:id/files/tree` | 目录树浏览（受项目根路径白名单 + symlink canonicalize 校验） |
| | `GET /v1/workspaces/:id/files/content` | 按行范围/大小上限读取文件内容 |
| | `GET /v1/workspaces/:id/files/search` | `@file` 模糊补全搜索 |
| | `POST /v1/blobs` / `GET /v1/blobs/:id` | 图片/附件二进制上传与下载（避免 base64 塞入 WS 帧） |
| **Controls & Daemon** | `GET /v1/approvals` | 聚合待审批列表（跨所有交互与后台会话） |
| | `GET /v1/budget` / `GET/PUT /v1/trust` | 预算看板与项目 Trust 查询/授权 |
| | `GET /v1/models` | 可用模型目录与思考等级元数据 |

### 4.3 WebSocket 多路复用与 `epoch + seq` 断线补发协议

单条 `WSS /v1/ws` 连接支持同时订阅多个会话，开启 `permessage-deflate` 压缩。

#### 客户端 → 服务端帧

```json
// 1. 订阅并请求增量补发（或首次全量快照）
{
  "type": "subscribe",
  "reqId": "c1",
  "sessionId": "sess_01...",
  "epoch": 3,                 // 首次订阅可为 null
  "fromSeqExclusive": 1042    // 借鉴 t3code replayEvents(fromSequenceExclusive)
}

// 2. 发送标准 pi-rpc 命令（内层 command 与 pi-rpc 完全一致）
{
  "type": "rpc_command",
  "reqId": "c2",
  "sessionId": "sess_01...",
  "command": {
    "type": "prompt",
    "message": "修一下 auth 单测",
    "blobIds": ["blob_9f..."]
  }
}

// 3. 响应权限审批 / Extension UI 弹窗（无需等待 RPC response）
{
  "type": "rpc_raw",
  "sessionId": "sess_01...",
  "payload": {
    "type": "permission_response",
    "id": "perm_12",
    "decision": "allow_once"
  }
}

// 4. 后台会话审批决策（兼容 pi-daemon PendingApproval）
{
  "type": "daemon_approval",
  "reqId": "c3",
  "approvalId": "appr_88",
  "action": "approve",        // approve | approve_session | reject | revise
  "note": null
}

// 5. 心跳与前景探活
{ "type": "ping", "ts": 1797956400000 }
```

#### 服务端 → 客户端帧

```json
// 场景 A：epoch 一致且 fromSeqExclusive 仍在内存 Ring Buffer 内 → 增量补发
{
  "type": "subscribed_replay",
  "reqId": "c1",
  "sessionId": "sess_01...",
  "epoch": 3,
  "replayedCount": 14,
  "currentSeq": 1056
}
// 紧接着按序发送 seq=1043..=1056 的 rpc_event 帧

// 场景 B：首次订阅、daemon 重启(epoch 变化)或滑出 Ring Buffer → 快照同步
{
  "type": "subscribed_snapshot",
  "reqId": "c1",
  "sessionId": "sess_01...",
  "profile": "interactive",
  "epoch": 4,
  "seq": 120,
  "snapshot": {
    "state": { /* pi-rpc get_state */ },
    "messages": [ /* 最近一页或完整消息 */ ],
    "pendingPermissions": [ /* 未决权限请求 */ ],
    "pendingExtensionUI": [ /* 未决 UI 弹窗 */ ],
    "pendingDaemonApprovals": [ /* 后台审批 */ ]
  }
}

// 实时事件广播（payload 100% 透传 pi-rpc 事件格式）
{
  "type": "rpc_event",
  "sessionId": "sess_01...",
  "epoch": 4,
  "seq": 121,
  "payload": { /* 标准 PiEvent JSON */ }
}

// 交互已被其他设备处理（同步关闭当前设备弹窗）
{
  "type": "interaction_resolved",
  "sessionId": "sess_01...",
  "interactionId": "perm_12",
  "resolvedByDevice": "MacBook Pro"
}
```

#### 移动端带宽与背压策略
- **Ring Buffer 容量**：每活跃会话默认保留最近 `2000` 条事件或 `8 MB` 上限，超限自动淘汰旧事件并令过旧游标走 `subscribed_snapshot`。
- **高频输出合并**：对工具流式输出（`tool_execution_update`）在网关侧做 `30–50ms` 窗口合并，单帧最大 `256 KB`，超大日志截断并给出 REST 拉取指针。
- **单客户端慢消费保护**：每个 WS 连接维护有界发送队列；若某个移动端连接持续阻塞超过阈值，服务端主动断开该连接（不影响远端 Session 及其他连接），客户端恢复后重连补发。

---

## 5. 多路由网络发现（`HostDescriptor`）

借鉴 `t3code` 的 `EnvironmentDescriptor` 思路，一个逻辑宿主机（由宿主机首次启动生成的稳定 `hostId` 标识）可挂多条路由，客户端自动按优先级选择并无缝切换：

```swift
struct HostDescriptor: Identifiable, Codable, Hashable, Sendable {
    var id: String                     // hostId (宿主机持久化 UUID)
    var displayName: String            // 如 "MacBook Pro (Home)" / "Linux Devbox"
    var certSPKIFingerprint: String?   // 局域网自签 TLS 证书指纹 Pin
    var routes: [HostRoute]            // 按优先级排序
    var capabilities: HostCapabilities
}

struct HostRoute: Identifiable, Codable, Hashable, Sendable {
    enum Kind: String, Codable, Sendable {
        case lanBonjour     // 同局域网 mDNS (_pie-daemon._tcp.) 自动解析
        case lanDirect      // 局域网固定 IP:Port
        case tailscale      // Tailscale / WireGuard 私有网 IP / MagicDNS
        case httpsCustom    // 自建反代 / Cloudflare Tunnel (https://...)
        case relay          // 预留：未来托管中继扩展位
    }
    var id: UUID
    var kind: Kind
    var baseURL: URL
    var priority: Int
}
```

- **局域网零配置 TLS**：`pi-daemon` 开启 remote 时自动生成宿主机专属自签 TLS 证书（存 `<agent_dir>/daemon/remote-tls/`，`0600` 权限），并将其 SPKI SHA-256 指纹编码进配对二维码；iOS / macOS 的 `URLSessionDelegate` 对该 `hostId` 做 Pinning 校验，无需公网域名即可全链路加密。
- **跨网自动回退**：同 Wi-Fi 下优先直连 `lanBonjour`；走出门切换 5G 后，`NWPathMonitor` 检测到网络切换，`RemoteConnectionSupervisor` 在同一 `hostId` 下自动切到 `tailscale` 或 `httpsCustom`，UI 上当前会话、草稿与滚动位置零中断。

---

## 6. 客户端重构：`PieCore` 抽取与平台分层

### 6.1 现有 `Pie` 代码可复用资产盘点

基于对 `Pie/PiCode/` 的实际依赖扫描，底层基础非常利于抽离：

| 目录 / 文件 | 规模 | `AppKit` / `Process` 现状 | 迁入 `PieCore` 改造量 |
| --- | --- | --- | --- |
| `PiCode/Models/` | 34 个文件 | **0 个 `AppKit`**，0 个 `Process` | **直接迁入** |
| `PiCode/Harness/` | 12 个文件 | **0 个 `AppKit`**；仅 [AgentRuntime.swift](file:///Users/bytedance/Documents/pi-rs-community/Pie/PiCode/Harness/AgentRuntime.swift#L28) 用了 `Process.TerminationReason` | 极小（替换退出原因枚举；本地安装发现留 `PieMac`） |
| [TranscriptWebPayload.swift](file:///Users/bytedance/Documents/pi-rs-community/Pie/PiCode/Features/Conversation/TranscriptWebPayload.swift) | 3,455 行 | **0 个 `AppKit`**（纯 `Foundation` DTO + O(1) 增量 Diff 引擎） | **直接迁入** |
| [TranscriptWebTemplate.swift](file:///Users/bytedance/Documents/pi-rs-community/Pie/PiCode/Features/Conversation/TranscriptWebTemplate.swift) | 6,353 行 | **0 个 `AppKit`**（自包含 HTML/CSS/JS 渲染模板） | **直接迁入**（补移动端 safe-area / touch CSS） |
| `PiCode/Services/` | 41 个文件 | 仅 3 个文件 import `AppKit`，但 15+ 个文件调用本地 `Process` / `FileManager` | 按协议抽离为 `LocalMacBackend` 与 `RemoteHostBackend` |
| [PiSessionController.swift](file:///Users/bytedance/Documents/pi-rs-community/Pie/PiCode/Features/Session/PiSessionController.swift) | 核心会话控制器 | 当前直接实例化 `GitStatusService`、`GitCheckpointService`、`ProjectTrustService` | 改为构造注入 `WorkspaceBackend`，即可跨 macOS/iOS 共享 |
| [AppState.swift](file:///Users/bytedance/Documents/pi-rs-community/Pie/PiCode/App/AppState.swift) | 3,621 行 | 强耦合 `AppKit`、`NSSavePanel`、多窗口 `AppSceneRouter`、`TerminalSessionManager`、`BrowserSessionManager` | 拆分为跨平台 `WorkspaceStore`（放入 `PieCore`）+ macOS 桌面协调壳 `DesktopAppState` |

### 6.2 `PieCore` 核心协议设计

#### 1) 平台无关的 `AgentRuntime` 与连接状态

```swift
enum RuntimeDisconnectReason: Equatable, Sendable {
    case normalExit(Int32)
    case hostStopped
    case networkLost(String)
    case authRevoked
    case leaseReleased
}

enum RuntimeConnectionState: Equatable, Sendable {
    case disconnected
    case connecting
    case syncingSnapshot
    case live(epoch: UInt64, seq: UInt64)
    case reconnecting(attempt: Int, reason: String)
}

protocol AgentRuntime: AnyObject, Sendable {
    var descriptor: HarnessDescriptor { get }
    var onEvent: ((PiEvent, JSONValue) -> Void)? { get set }
    var onConnectionStateChanged: ((RuntimeConnectionState) -> Void)? { get set }
    var onDisconnect: ((RuntimeDisconnectReason) -> Void)? { get set }
    var onProtocolError: ((String) -> Void)? { get set }
    var onPayloadRecord: ((String) -> Void)? { get set }
    var recordsPayloads: Bool { get set }

    func prepare() async
    func start() async throws
    func stop()
    func send(_ command: RPCCommand, timeout: TimeInterval) async throws -> RPCResponse
    func sendRaw(_ payload: JSONValue)
}
```

- macOS 本地继续由 [PiRPCClient.swift](file:///Users/bytedance/Documents/pi-rs-community/Pie/PiCode/Services/PiRPCClient.swift) 实现（封装 `PiProcess`）；
- 远程模式由新增的 `RemotePiRPCClient` 实现，内部绑定 `RemoteConnectionSupervisor` 上的一个 `sessionId` 多路复用通道，维护本地 `(epoch, lastSeq)` 游标，在断线重连时自动完成 `replay` 或触发 `PiSessionController` 状态快照对齐。

#### 2) 统一 `WorkspaceBackend` 抽象

```swift
struct HostCapabilities: OptionSet, Sendable, Hashable {
    let rawValue: Int
    static let localFilesystem      = Self(rawValue: 1 << 0) // Finder / VS Code / NSSavePanel
    static let embeddedPTY          = Self(rawValue: 1 << 1)
    static let developerBrowser     = Self(rawValue: 1 << 2)
    static let gitWrite             = Self(rawValue: 1 << 3)
    static let worktrees            = Self(rawValue: 1 << 4)
    static let turnCheckpoints      = Self(rawValue: 1 << 5)
    static let daemonBackgroundSync = Self(rawValue: 1 << 6)
}

protocol WorkspaceBackend: AnyObject, Sendable {
    var hostID: String { get }
    var capabilities: HostCapabilities { get }

    func listProjectsAndSessions() async throws -> (projects: [ProjectGroup], workspaces: [WorkspacePreset])
    func createSession(_ request: CreateSessionRequest) async throws -> SessionRef
    func deleteSession(_ ref: SessionRef) async throws
    func makeRuntime(for context: AgentRuntimeLaunchContext) -> any AgentRuntime

    func gitStatus(workspaceID: String) async throws -> GitWorkspaceStatus
    func gitDiff(workspaceID: String, query: GitDiffQuery) async throws -> GitDiffPayload
    func applyGitHunk(workspaceID: String, action: GitHunkAction) async throws
    func listCheckpoints(sessionID: String) async throws -> [TurnCheckpointRecord]
    func restoreCheckpoint(sessionID: String, checkpointID: String) async throws

    func listFiles(workspaceID: String, path: String) async throws -> [RemoteFileEntry]
    func readFile(workspaceID: String, path: String, range: ClosedRange<Int>?) async throws -> FileContentSlice
    func searchFiles(workspaceID: String, query: String) async throws -> [String]
    func uploadBlob(data: Data, mimeType: String) async throws -> String

    func listPendingApprovals() async throws -> [UnifiedPendingApproval]
    func resolveDaemonApproval(id: String, action: DaemonApprovalAction) async throws
}
```

#### 3) 移动端抗断线心脏：`RemoteConnectionSupervisor`

直接吸收 `t3code` 的 `packages/client-runtime/src/connection/supervisor.ts` 经验，放入 `PieCore` 供 iOS 与 macOS 共用：

1. **状态机**：`idle → resolvingRoute → mintingTicket → connectingWS → live → probing → reconnecting → authRequired`。
2. **对抗 iOS 假活 Socket**：
   - 监听 `scenePhase == .active`（App 从后台恢复前台）后，立刻对活跃 WS 发一次带超时（`1.5s`）的 `ping`；
   - 超时不回包 → **不等系统 TCP 超时**，立即强制取消旧 `URLSessionWebSocketTask`，重新换取 `ws-ticket` 建连并对所有已打开会话发送 `subscribe(epoch, fromSeqExclusive)`。
3. **网络切换联动**：订阅 `NWPathMonitor`，当接口从 Wi-Fi 变为蜂窝（或反之）时自动按优先级重新探测 `HostDescriptor.routes`。
4. **结构化诊断与手动重试**：向 UI 暴露清晰的诊断状态（例如「设备 Token 已吊销，请重新扫码」「宿主机不可达，已尝试 LAN 与 Tailscale」）以及 `retryNow()` 按钮。

### 6.3 Swift Package / Xcode Target 组织

```text
Pie/
├── Packages/
│   └── PieCore/                    # Swift Package (platforms: [.macOS(.v27), .iOS(.v27)])
│       ├── Sources/PieCore/
│       │   ├── Models/             # 迁移自 PiCode/Models + 新增 Host/Remote DTO
│       │   ├── Protocol/           # RemoteGatewayClient (REST) + RemoteConnectionSupervisor (WS)
│       │   ├── Runtime/            # AgentRuntime + RemotePiRPCClient + WorkspaceBackend
│       │   ├── Session/            # PiSessionController + TranscriptBuilder + TranscriptWebPayload/Template
│       │   └── Store/              # WorkspaceStore (多 Host / 项目 / 会话 / 审批聚合状态)
│       └── Tests/PieCoreTests/     # 协议解析、epoch+seq 断线补发、Supervisor 状态机单测
├── PiCode/                         # macOS App Target (依赖 PieCore + 现有 AppKit/STTextView/CodeEdit)
└── PiCodeIOS/ (新增)               # iOS & iPadOS App Target (依赖 PieCore + UIKit WKWebView 封装)
```

---

## 7. iOS / iPadOS 原生客户端产品与交互设计

### 7.1 导航骨架

- **iPhone（紧凑宽度）**：3 级 `NavigationStack`
  1. **Host & 项目首页**：顶部 Host 切换胶囊（带实时连接绿点/重连状态 + 待审批红点汇总）→ 按项目分组的活跃会话与最近会话列表（区分交互式会话与后台 Daemon 会话图标）；
  2. **会话对话页**：顶栏显示项目/分支/连接状态/Diff 入口按钮 → 中部全屏 `TranscriptWebViewIOS`（120Hz 滚动）→ 底部原生浮动 Composer；
  3. **次级工作面（Native Sheet）**：Diff Review、权限审批 / Extension UI 弹窗、文件只读预览、模型/思考等级与 Host 管理。
- **iPad（常规宽度）**：`NavigationSplitView` 双栏/三栏（侧边栏：Host + 项目/会话；主栏：对话流；可选右栏：Diff / 文件预览），完整支持外接键盘快捷键（`⌘N` 新会话、`⌘L` 聚焦输入、`⌘.` 中止、`⌘K` 压缩）。

### 7.2 关键界面设计

| 界面 | 移动端专属优化 |
| --- | --- |
| **扫码配对引导** | 调用系统相机扫 `pi daemon pair` 生成的二维码 → 自动提取 `routes`、`certPin`、`code` 完成配对 → 一键进入项目列表；同时提供手动输入地址 + 6 位码兜底 |
| **TranscriptWebViewIOS** | 薄封装 `UIViewRepresentable` 加载共享 `TranscriptWebTemplate`，适配底部键盘弹起、safe-area、长按复制/引用回复、点击代码块全屏查看、点击文件链接打开只读预览 Sheet |
| **原生 Composer** | 顶部工具条提供快捷 `/` 命令、`@file` 搜索、相册/拍照上传（先调 `/v1/blobs`）、模型与思考等级胶囊；Agent 运行中突出显示 **Steering（插话）** 与 **Stop** 按钮；支持系统语音听写 |
| **审批交互（最高优先级）** | 无论在哪个页面，有待审批项时顶栏/底部弹出高对比度原生 Sheet：清晰展示工具名、命令/文件摘要、风险等级，提供「仅本次允许 / 本会话允许 / 拒绝（可附原因）」，一键处理并立即同步到其他设备 |
| **轻量 Diff & Checkpoint** | 文件变更摘要列表（`+N / -M`）→ 点击进入 Unified 单栏高亮 Diff → 支持点击某行写批注并直接发回主对话让 Agent 修改；支持查看 Turn Checkpoints 并一键恢复 |

### 7.3 后台通知策略

iOS 切后台后无法长期保活 WebSocket，任务完成或等待审批的触达分两阶段解决：
- **一期（零云端依赖）**：直接复用 `pi-daemon` 已有的渠道通知能力（例如已配好的飞书通道 / Webhook）发送提醒，用户在通知里看到状态后切回 Pie iOS（带 Universal Link / `pie://session/<hostId>/<sessionId>` 直达）。
- **二期（原生推送）**：引入极轻量的无状态 APNs 转发服务（仅转发加密的“有新审批/任务完成”唤醒载荷，不接触对话正文或代码内容），在 iOS 锁屏直接弹出「允许 / 拒绝」快捷操作通知。

---

## 8. 安全模型与核心风险防线

| 风险场景 | 防御设计 |
| --- | --- |
| **公网暴露高危控制面** | Remote Gateway 默认关闭；开启时默认绑定 `127.0.0.1` 或 Tailscale/局域网接口，配对必须由宿主机终端显式触发，配对码 10 分钟过期且 5 次失败自动作废 |
| **Token 在日志或代理中泄漏** | `device_token` 仅走 HTTPS `Authorization` Header 换取 30s 一次性 `ws_ticket`；服务端数据库仅存 `SHA-256(token)`，支持 30 天不活跃过期与按设备即时吊销 |
| **局域网中间人劫持** | 宿主机自签 TLS 证书 + 二维码携带 SPKI 指纹，客户端强制证书 Pinning |
| **文件 / Git 接口路径穿越** | 所有 `/v1/workspaces/:id/files` 与 `git` 接口必须基于已注册工作区根路径执行 `canonicalize()` 边界校验，拒绝跳出根目录的符号链接与 `..` 路径 |
| **多端或本地进程并发写坏 JSONL** | 由 `pi-daemon` `SessionRegistry` 强制单 `session_id` 单内存实例租约；终端接管必须走 `ReleaseSessionLease` |
| **iOS 切后台导致“假活”卡死或丢消息** | `RemoteConnectionSupervisor` 回到前台 1.5s 主动探活销毁死连接 + 重连带 `(epoch, fromSeqExclusive)` 增量补发或全量快照兜底；待审批请求常驻 Host 内存不随断线取消 |

---

## 9. 分阶段实施路线与验收标准

按照 **“先协议与服务端 → 再拆 `PieCore` 在 macOS 验证远程 → 再出 iOS App → 最后多端接力深化”** 的节奏推进，每一阶段都有独立可验收产出：

### Phase 0：契约冻结与 `pi-rpc` 通道泛化
- **范围**：
  - 冻结 Remote Gateway Protocol v1 JSON Schema（REST + WS 信封 + 错误码）。
  - 改造 `pi-rs/crates/pi-rpc`：暴露 `RpcConnection::from_channels`、`RpcUiBridge::pending_requests_snapshot()` 与显式停止信号。
- **验收**：`cargo test -p pi-rpc` 通过，补充内存 channel 驱动 `pi-rpc` 全生命周期与断连不断 Session 的单测。

### Phase 1：`pi-daemon` 双轨会话池 + Remote Gateway v1
- **范围**：
  - `pi-daemon-kernel` 升级 `state.db` 到 v6（`remote_devices` 表）并实现 `ws-ticket` 与 Scope 鉴权中间件。
  - `domains/daemon/src/interactive/` 实现 `SessionRegistry`、`InteractiveSessionManager`、`SessionBroadcastHub`（`epoch + seq` Ring Buffer）。
  - `domains/daemon/src/remote/` 实现 `axum` HTTPS/WSS 网关（配对、WS 多路复用、Projects/Sessions/Git/Files/Blobs/Approvals REST）及 Bonjour 广播。
  - `apps/pi-cli` 增加 `pi daemon start --remote`、`pi daemon pair --device`、`pi daemon devices list|revoke`。
- **验收**：通过 Rust 集成测试模拟两客户端并发附着同一会话、中途断线重连补发（命中缓冲 + 溢出回退快照两种分支）、后台会话 `takeover`、路径穿越拦截、Token 吊销踢下线。

### Phase 2：`PieCore` 抽取 + macOS Pie 跑通远程模式
- **范围**：
  - 新建 `Pie/Packages/PieCore`，迁移 `Models/`、`Harness/`、`TranscriptWebPayload`、`TranscriptWebTemplate`、`PiSessionController` 核心状态机。
  - 完成 `AgentRuntime` 去 `Process.TerminationReason` 改造、实现 `WorkspaceBackend` 协议、`RemoteConnectionSupervisor` 和 `RemoteHostBackend`。
  - macOS Pie 保留 `LocalMacBackend` 默认体验，在侧边栏/设置中支持「添加远程 Host（扫码/配对码）」，可在本地与远程宿主机间无缝切换。
- **验收**：macOS Pie 连接另一台 Mac 或 Linux 主机的 `pi-daemon`，完成完整对话、工具流式展示、权限审批、Diff 查看、Turn Checkpoint 恢复，以及拔网线/切 Wi-Fi 后 3 秒内自动恢复不断会话。

### Phase 3：`PieIOS` 原生 Target MVP（iPhone + iPad）
- **范围**：
  - Xcode 新增 `PiCodeIOS` Target（依赖 `PieCore`），实现 `TranscriptWebViewIOS`（`UIViewRepresentable`）。
  - 交付核心闭环：扫码配对、多路由自动回退（LAN ↔ Tailscale）、项目/会话浏览（含后台 Daemon 会话）、实时对话与 Steering/Abort、图片上传、原生权限审批与 Extension UI Sheet、Unified 轻量 Diff 查看与批注。
- **验收**：真机 iPhone 在 Wi-Fi 下配对宿主机 Mac，发起长任务后锁屏切 5G 回到 App，对话流自动补齐、权限审批弹窗完整保留且点击审批后远端继续执行完成。

### Phase 4：多端协同与体验深化
- **范围**：
  - macOS Pie 支持可选 **Managed Daemon Mode**（本机默认接入本地 `pi-daemon`，实现 Mac 写一半合盖、iPhone 无缝接力同一会话）。
  - iPad 三栏布局与外接键盘快捷键打磨。
  - 推送通知增强（APNs 轻唤醒网关）及按需远程 PTY 二进制流通道（`WSS /v1/pty/:id`）。

---

## 10. 待确认决策点

在进入编码阶段前，只需确认以下 3 个偏好：

1. **宿主机默认远程监听策略**：是否默认以「局域网 Bonjour + Tailscale」为主（自签 TLS + 二维码指纹 Pin），同时支持手动填 HTTPS 反代 URL？
2. **macOS 本地模式节奏**：Phase 2 先保持现有 `LocalMacBackend` 直连本地 `pi --mode rpc` 零破坏，等稳定后再在 Phase 4 推出可选的 macOS Managed Daemon Mode，是否符合预期？
3. **落盘位置**：这份设计方案是否需要同步归档到 `pi-rs/docs/` 或 `Pie/docs/superpowers/specs/` 纳入 Git 追踪？
