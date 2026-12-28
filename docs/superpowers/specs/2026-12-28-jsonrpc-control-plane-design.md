# Pi Unified JSON-RPC 2.0 Control Plane Design

**Status:** Draft for Review (Breaking Upgrade Allowed)  
**Scope:** `pi-rs` (`crates/pi-rpc`, `crates/pi-tui-runtime`, `domains/daemon`, `apps/pi-cli`, `specs/`, `packages/rpc-types`) & `pi-code` (`src/rpc_v2.rs` → `src/jsonrpc.rs`, `crates/host`)

---

## 1. 背景与目标

当前 `pi-rs` + `pi-code` 技术栈在进程间与跨设备通信上存在 **多套功能重叠的自定义 JSON 信封**：

1. **`pi-rpc` v2**（[schema.rs](file:///path/to/workspace/pi-rs/crates/pi-rpc/src/schema.rs)）：`{"frame": "request" | "response" | "event", ...}`，`result` 暴露了 Rust `serde` 外部枚举 `{"Ok": ...} | {"Err": ...}`，且 `ui_request` / `permission_request` 采用「伪事件 + 无回执请求」模式。
2. **`daemon.sock` 本地 IPC**（[protocol.rs](file:///path/to/workspace/pi-rs/domains/daemon/src/runtime/ipc/protocol.rs#L251-L355)）：独立的 `IpcRequest` / `IpcResponse`，导致 [server.rs](file:///path/to/workspace/pi-rs/domains/daemon/src/runtime/ipc/server.rs#L67-L75) 必须在首行靠反序列化试探盲猜协议。
3. **远程网关 `/v1/ws`**（[protocol.rs](file:///path/to/workspace/pi-rs/domains/daemon/src/remote/protocol.rs#L406-L543)）：`WsClientFrame` / `WsServerFrame` 在 `RpcResponse` / `RpcEvent` 外又包了一层 `reqId` 信封，并在 [ws.rs](file:///path/to/workspace/pi-rs/domains/daemon/src/remote/ws.rs#L332-L348) 做双协议分流。
4. **`pi-code` 远端守护进程**（[daemon.rs](file:///path/to/workspace/pi-code/crates/host/src/daemon.rs)）：手写前缀分类器转发 `pi-rpc` 帧。

> [!IMPORTANT]
> 本方案利用允许破坏性更新的窗口，将 **stdio 控制面、`daemon.sock` 本地多会话 IPC、`WSS /v1/ws` 远程多设备网关** 彻底收敛为 **唯一一套严格遵循 JSON-RPC 2.0 规范的双向协议**，一次性消除双协议嗅探、无回执反调、无版本握手以及 Rust `Result` 序列化泄漏问题。

### Goals
- **单一线协议**：`stdio`、`daemon.sock`、`WSS /v1/ws` 共享同一套 JSON-RPC 2.0 Schema（由 Rust `schemars` 单一真源生成 `specs/jsonrpc-v1.schema.json` 与 `packages/rpc-types/index.d.ts`）。
- **标准双向请求（Bidirectional JSON-RPC）**：审批（`permission/request`）与扩展 UI（`ui/request`）升级为真正的 **Server → Client Request**，客户端返回标准 JSON-RPC Response，配套 `$/cancelRequest` 解决多端竞态与超时取消。
- **强制 `initialize` 握手**：连接首帧显式协商协议版本、运行模式（`stdio` / `daemon` / `gateway`）、认证票据与能力集，废除 `pi --help` 文本探测与 socket 首行盲猜。
- **无损保留 `pi-rs` 核心优势**：流式通知保留 `(sessionId, epoch, seq)` 线性化重同步游标，热路径 delta（`textDelta` / `thinkingDelta` / `toolCallDelta`）保留零 `serde_json::Value` 分配直出字节。
- **补齐会话生命周期方法**：原生提供 `session/list`、`session/getSummary`、`session/delete`、`session/search`，为 `pi-code` 彻底摆脱客户端直连 `sessions.db` 铺平道路。

### Non-Goals
- **不替代 `crates/pi-acp`**：[lib.rs](file:///path/to/workspace/pi-rs/crates/pi-acp/src/lib.rs) 继续作为面向外部通用编辑器（Zed 等）的 ACP 标准适配层；本协议是 Pi 自家全能力控制面协议（Native Control Plane）。
- **不支持 JSON-RPC Batch Array（`[...]`）**：流式 NDJSON / WebSocket Text Frame 仅接受顶层 JSON Object，收到 Array 直接返回 `-32600 Invalid Request`，保证流式顺序语义简单确定。

---

## 2. 架构路线对比（Approaches）

| 路线 | 做法 | 收益 | 代价 / 风险 |
|---|---|---|---|
| **A. 全栈控制面统一 + 保留 `--mode rpc` v1 隔离层（推荐）** | 删除 `RpcWireEnvelope` (v2)、`IpcRequest`、`WsClientFrame`；`stdio (--mode jsonrpc)`、`daemon.sock`、`/v1/ws` 全部统一为 JSON-RPC 2.0；仅保留 `v1_compat.rs` 服务 `--mode rpc` | 控制面彻底大一统，同时不破坏外部旧版 Pi JS 脚本和 28 场景 [rpc-conformance.md](file:///path/to/workspace/pi-rs/docs/rpc-conformance.md) 基线 | 保留 `v1_compat.rs` 约 1 个独立适配模块 |
| **B. 彻底净空（连 `--mode rpc` v1 一并删除）** | 在 A 基础上连 `v1_compat.rs` 一并移除，`--mode rpc` 直接就是 JSON-RPC 2.0 | `crates/pi-rpc` 代码最精简，彻底告别历史包袱 | 所有依赖旧版扁平 JSON `--mode rpc` 的外部脚本/评测夹具全部断代 |
| **C. 仅替换 `RpcWireEnvelope` 外壳** | 只把 `rpc-v2` 改成 JSON-RPC 2.0，`daemon.sock` 和 `/v1/ws` 维持原状 | 初期改动文件少 | 未解决双协议嗅探和二次包装的核心复杂度，性价比最低 |

```mermaid
flowchart LR
    subgraph Clients["Clients"]
        GUI["pi-code (GPUI)"]
        TUI["pi attach (TUI)"]
        CLI["pi daemon / approve CLI"]
        WEB["Remote Web / Mobile"]
    end

    subgraph Transports["Unified JSON-RPC 2.0 Framing"]
        STDIO["stdio NDJSON"]
        SOCK["daemon.sock NDJSON"]
        WSS["WSS /v1/ws Text Frames"]
    end

    subgraph Core["pi-rs Runtime"]
        DISP["pi-rpc JSON-RPC 2.0 Router"]
        SESS["SessionManager & SqliteSessionRepo"]
        DAEM["Daemon Supervisor (Dream / Worktree / Signals)"]
    end

    GUI --> STDIO
    GUI -. "next: multi-session" .-> SOCK
    TUI --> SOCK
    TUI --> WSS
    CLI --> SOCK
    WEB --> WSS

    STDIO --> DISP
    SOCK --> DISP
    WSS --> DISP

    DISP --> SESS
    DISP --> DAEM
```

---

## 3. 线协议规范（Wire Specification）

### 3.1 四种基础帧形态

所有帧严格携带 `"jsonrpc": "2.0"`，在 `stdio` 与 `daemon.sock` 上以 `\n` 分隔（NDJSON，单行上限 16 MiB），在 `/v1/ws` 上为一帧一 `WsMessage::Text`。

| 帧类型 | 方向 | 判别特征 | 示例结构 |
|---|---|---|---|
| **Request** | Client ↔ Server（双向） | 含 `method` + 含 `id` (`string \| u64`，禁止请求使用 `null`) | `{"jsonrpc":"2.0","id":"c-1","method":"turn/prompt","params":{"sessionId":"...","message":"hi"}}` |
| **Success Response** | Client ↔ Server（双向） | 无 `method` + 含 `id` + 含 `result` | `{"jsonrpc":"2.0","id":"c-1","result":{}}` |
| **Error Response** | Client ↔ Server（双向） | 无 `method` + 含 `id` (`string \| u64 \| null`) + 含 `error` | `{"jsonrpc":"2.0","id":"c-1","error":{"code":-32002,"message":"Session leased","data":{"code":"session_leased"}}}` |
| **Notification** | Client ↔ Server（双向） | 含 `method` + 无 `id` | `{"jsonrpc":"2.0","method":"stream/textDelta","params":{"sessionId":"...","epoch":1,"seq":42,"streamId":"s1","contentIndex":0,"delta":"Hello"}}` |

> [!TIP]
> **双向路由零冲突**：同一条全双工连接上，Client 与 Server 各自独立生成出站 `id`（例如客户端 `"c-1"` / `1`，服务端 `"s-1"`）。接收端只需看帧中是否存在 `"method"` 字段：有 `"method"` 走请求/通知处理器；无 `"method"` 则去本端的 `outbound_pending` Map 中按 `id` 唤醒 `oneshot::Sender`，两端 ID 空间天然隔离。

---

### 3.2 连接握手（`initialize` → `initialized`）

除 `initialize` 外，未完成握手的连接收到任何其他方法统一返回 `-32000` (`not_initialized`)。

```mermaid
sequenceDiagram
    participant C as "Client (pi-code / pi attach / Remote)"
    participant S as "Server (pi stdio / pi-daemon / Gateway)"

    C->>S: Request id=1 method="initialize" {protocolVersion: 1, clientInfo, capabilities, auth?}
    S-->>C: Response id=1 {protocolVersion: 1, serverInfo, runtimeMode: "stdio"|"daemon"|"gateway", defaultSessionId?, capabilities}
    C--)S: Notification method="initialized" {}
```

- **`stdio` 单会话模式**：`initialize` 响应直接返回当前绑定的 `defaultSessionId` 与初始快照摘要，客户端在后续 `session/*`、`turn/*` 请求中可省略 `sessionId`（或显式传入校验）。
- **`daemon` / `gateway` 多会话模式**：`defaultSessionId` 为 `null`，所有会话级方法必须显式携带 `params.sessionId`。

---

### 3.3 双向反调与多端取消（`permission/request`、`ui/request`、`$/cancelRequest`）

彻底替代原 v2 中无回执的 `ui_response` / `permission_response`：

```mermaid
sequenceDiagram
    participant S as "Server (Session Runtime)"
    participant A as "Client A (Desktop pi-code)"
    participant B as "Client B (Mobile WebSocket)"

    S->>A: Request id="srv-9" method="permission/request" {sessionId, toolName, summary, payload}
    S->>B: Request id="srv-9" method="permission/request" {sessionId, toolName, summary, payload}
    A-->>S: Response id="srv-9" result={decision: "allow_once"}
    S--)B: Notification method="$/cancelRequest" {id: "srv-9", reason: "resolved_elsewhere", resolvedBy: "device-A"}
    B-->>S: Error id="srv-9" error={code: -32800, message: "Request cancelled"} (若在途碰撞则服务端静默忽略)
```

- **断连兜底**：当唯一持有交互权限的客户端断开（如 `stdio` EOF）时，`RpcUiBridge` 自动将所有未决 Server Request 按 `Cancelled` / `Deny` 结算，唤醒阻塞中的工具协程，杜绝协程泄漏。
- **单向 UI 通知**：无需用户回答的状态更新（`status`、`widget`、`editorText`、`notify`、`notice`）不再混入 `ui/request`，独立拆为标准 Notification `ui/notify`，职责彻底分离。

---

### 3.4 流式事件与 `(sessionId, epoch, seq)` 线性化游标

所有与会话状态演进相关的 Server → Client Notification，其 `params` 统一继承 `SequencedSessionParams` 头部：

```json
{
  "jsonrpc": "2.0",
  "method": "stream/textDelta",
  "params": {
    "sessionId": "01a2bb0d-2731-77df-ba69-0bc71c6a29c4",
    "epoch": 1,
    "seq": 108,
    "streamId": "msg-4",
    "contentIndex": 0,
    "delta": "fn main() {"
  }
}
```

- **热路径零分配序列化**：将现行 `encode_event_frame_ndjson` 直接改造为 `encode_notification_ndjson`，对 `stream/textDelta`、`stream/thinkingDelta`、`stream/toolCallDelta` 直接借用 `&str` 写入 `Vec<u8>`，零 `serde_json::Value` 中间树开销。
- **断线追赶与快照重同步**：
  - `session/subscribe { sessionId, epoch?, fromSeqExclusive? }`：
    - 若 `epoch` 匹配且 `EventRingBuffer` 未覆盖 `fromSeqExclusive`，返回 `{ mode: "replay", epoch, currentSeq, replayedCount }` 并按序重放缺失的通知帧；
    - 若首次订阅或游标已落后于环形缓冲区窗口，返回 `{ mode: "snapshot", epoch, seq, snapshot }`；
  - 运行中若慢客户端队列溢出，推送 `session/snapshotResync` 通知重置客户端状态机。

---

### 3.5 错误码映射表

| JSON-RPC `error.code` | `error.data.code` | 含义（对应原 `RpcErrorCode` / `DaemonError`） |
|---:|---|---|
| `-32700` | `"parse_error"` | 非法 JSON 或超长帧 |
| `-32600` | `"invalid_request"` | 非顶层 Object、缺少 `"jsonrpc":"2.0"`、非法 `id` |
| `-32601` | `"method_not_found"` | 未知方法，或在 `stdio` 单会话模式下调用了 `daemon/*` 专属方法 |
| `-32602` | `"invalid_params"` | 参数字段缺失、类型不匹配或路径越界 |
| `-32603` | `"internal_error"` | 运行时内部异常 |
| `-32800` | `"request_cancelled"` | 被 `$/cancelRequest` 或 `turn/abort` 取消 |
| `-32000` | `"not_initialized"` | 完成 `initialize` 握手前调用业务方法 |
| `-32001` | `"session_not_found"` | 目标 `sessionId` / locator 不存在 |
| `-32002` | `"session_leased"` | 会话正被其他进程/设备持有写入租约（`data.holder` 带详情） |
| `-32003` | `"permission_denied"` | 权限不足、未信任项目或设备 Scope 受限 |
| `-32004` | `"busy"` | 会话正在执行冲突操作（如流式生成中切换分支） |

---

## 4. 完整方法命名空间总览（Method Catalog）

将原 `RpcCommand`（44 个）、`IpcRequest`（22 个）、`WsClientFrame`（7 个）合并整理为 7 个清晰命名空间，同时补齐 GUI 所需的会话管理方法：

| 命名空间 | Client → Server 方法 | 说明 |
|---|---|---|
| **Lifecycle** | `initialize`, `initialized` (notif), `ping`, `$/cancelRequest` (notif) | 握手、保活、双向请求取消 |
| **`session/*`** | `session/list`, `session/getSummary`, `session/create`, `session/open`, `session/switch`, `session/new`, `session/delete`, `session/search`, `session/subscribe`, `session/unsubscribe`, `session/releaseLease`, `session/getState`, `session/setName`, `session/getMessages`, `session/getEntries`, `session/getRuns`, `session/getStats`, `session/getInspect`, `session/getCommands`, `session/getLastAssistantText`, `session/exportHtml`, `session/compact`, `session/setAutoCompaction`, `session/setAutoRetry`, `session/abortRetry`, `session/resumeInterrupted`, `session/abandonInterrupted` | 会话全生命周期与持久化查询（含新增 `delete` / `search` / `getSummary`） |
| **`turn/*`** | `turn/prompt`, `turn/steer`, `turn/followUp`, `turn/abort`, `turn/clearQueue`, `turn/setSteeringMode`, `turn/setFollowUpMode`, `turn/suspend`, `turn/continueSuspended`, `turn/continueStopped`, `turn/bash`, `turn/abortBash` | 对话轮次执行、插话队列、挂起恢复与内联命令 |
| **`model/*`** | `model/list`, `model/set`, `model/cycle`, `model/listThinkingLevels`, `model/setThinkingLevel`, `model/cycleThinkingLevel` | 模型与推理档位切换 |
| **`tree/*`** | `tree/get`, `tree/navigate`, `tree/fork`, `tree/clone`, `tree/getForkMessages`, `tree/setLabel` | 会话树跳转、分支与标签 |
| **`permission/*`** | `permission/getMode`, `permission/setMode`, `permission/getRules`, `permission/addRule`, `permission/removeRule` | 权限模式与规则桶读写 |
| **`daemon/*`** | `daemon/status`, `daemon/reload`, `daemon/stop`, `daemon/handoff`, `daemon/approve`, `daemon/reject`, `daemon/revise`, `daemon/pair`, `daemon/listDevices`, `daemon/revokeDevice`, `daemon/listWorktrees`, `daemon/pruneWorktrees`, `daemon/listSignals`, `daemon/setSignalPaused`, `daemon/dreamTrigger`, `daemon/dreamStatus`, `daemon/dreamApply`, `daemon/dreamDiscard`, `daemon/dreamHistory`, `daemon/dreamRollback` | 原 `IpcRequest` 全部收编，不再维护第二套 socket 协议 |
| **`workspace/*`** | `workspace/gitStatus`, `workspace/gitDiff`, `workspace/gitBranches`, `workspace/gitBranchChanges`, `workspace/gitHunk`, `workspace/gitCommit`, `workspace/gitWorktrees`, `workspace/fileTree`, `workspace/fileContent`, `workspace/fileSearch` | 多端共享的工作区 Git 与文件能力（与 HTTP REST 共享同一 Service 层） |

| Server → Client 方法 | 类型 | 说明 |
|---|---|---|
| `permission/request` | **Server Request** | 工具权限审批（客户端回 `{ decision: "allow_once" \| "allow_session" \| "allow_always" \| "deny" \| "dismiss" \| "revise", ... }`） |
| `ui/request` | **Server Request** | 扩展模态交互（`select` / `confirm` / `input` / `editor`） |
| `$/cancelRequest` | Notification | 取消在途双向请求 |
| `ui/notify` | Notification | 非阻塞 UI 通知（`status` / `widget` / `editorText` / `notify` / `notice`） |
| `stream/start`, `stream/textStart`, `stream/textDelta`, `stream/textEnd`, `stream/thinkingStart`, `stream/thinkingDelta`, `stream/thinkingEnd`, `stream/toolCallStart`, `stream/toolCallDelta`, `stream/toolCallEnd` | Notification | 零 `Value` 热路径流式块事件 |
| `turn/agentStart`, `turn/agentEnd`, `turn/agentSettled`, `turn/start`, `turn/end`, `turn/messageStart`, `turn/messageEnd`, `turn/queueUpdated`, `turn/bashDelta` | Notification | 轮次与消息生命周期 |
| `tool/start`, `tool/update`, `tool/end` | Notification | 工具执行进度与结果 |
| `session/infoChanged`, `session/thinkingLevelChanged`, `session/permissionModeChanged`, `session/generationChanged`, `session/compactionStart`, `session/compactionEnd`, `session/autoRetryStart`, `session/autoRetryEnd`, `session/suspendRequested`, `session/suspended`, `session/runStarted`, `session/runFinished`, `session/snapshotResync`, `session/closed`, `session/extensionError` | Notification | 会话级状态变更（顺手修复原 `set_permission_mode` 裸发非信封事件的遗留特例） |

---

## 5. 分阶段破坏性迁移路线（Rollout Tranches）

1. **Tranche 1：`crates/pi-rpc` JSON-RPC 2.0 核心与 Codegen**
   - 新增 `jsonrpc` 强类型信封、错误码、双向请求 Multiplexer 与 `initialize` 状态机，替换 `schema.rs` 中的 `RpcWireEnvelope`；
   - 更新 `codegen.rs` 导出 `specs/jsonrpc-v1.schema.json` 与 `packages/rpc-types/index.d.ts`；
   - 修复 `set_permission_mode` 旁路裸帧，统一走 `session/permissionModeChanged` Notification。
2. **Tranche 2：`pi-daemon`（`daemon.sock` + `/v1/ws`）与 `pi-tui-runtime` (`pi attach`) 大一统**
   - 删除 `domains/daemon/src/runtime/ipc/protocol.rs` 的 `IpcRequest`/`IpcResponse` 双协议首行盲猜，所有 `pi daemon ...` / `pi approve` CLI 子命令与 `RpcClientSessionPort` 统一走 JSON-RPC 2.0；
   - 删除 `domains/daemon/src/remote/protocol.rs` 的 `WsClientFrame`/`WsServerFrame` 二次包装，`/v1/ws` 直接承载 JSON-RPC 2.0 Text Frames。
3. **Tranche 3：`pi-code` 与 `pi-gpui-host` 切换**
   - 将 `pi-code/src/rpc_v2.rs` 替换为 `src/jsonrpc.rs`（增加 `initialize` 握手，删除 `pi --help` 字符串嗅探，把 `ui_response`/`permission_response` 改为标准 JSON-RPC Response）；
   - 更新 `pi-code/crates/host/src/daemon.rs` 的流式前缀分类器适配 JSON-RPC 2.0 Notification 方法名。
4. **Tranche 4（可选进阶）：`pi-code` 接入 `pi-daemon` 多会话池**
   - `pi-code` 从「每标签页一个 stdio 子进程 + 客户端直读 `sessions.db`」平滑切换为复用本地 `daemon.sock`，直接通过 `session/list`、`session/subscribe`、`session/delete`、`session/search` 驱动全部 UI。
