# `pi-rs` 中断任务安全重放编排（Opt-in Safe Replay）总体架构设计（C1–C3）

- **日期**：2026-12-14
- **状态**：Approved
- **覆盖范围**：
  - **Tranche C1（核心主干）**：`crates/pi-core`、`crates/pi-plugin`、`crates/pi-agent`、`crates/pi-session-store`、`crates/pi-session`、`crates/pi-rpc`、`domains/coding`（内置只读工具幂等标注）、`domains/daemon`（崩溃重认领无损续跑）、`apps/pi-cli`（TUI `/continue` 与 CLI `--resume-run`）
  - **Tranche C2（延迟响应兑现）**：`crates/pi-plugin`（`Provider` deferred 契约）、`crates/pi-provider`（`HttpTransport::get`）、`crates/pi-test-support`（`ScriptedProvider` deferred 桩）、`plugins/providers/pi-plugin-openai`（Responses API Background Mode 轮询与取消）
  - **Tranche C3（Codemode 确定性重放）**：`domains/coding/plugins/features/pi-plugin-codemode`（`rquickjs` 虚拟时钟与种子 PRNG、插件侧暂存子调用账本、重放分叉检测）
- **兼容性分类**：`pi-rs` 架构里程碑演进（对齐上游实验包 `legacy/pi/packages/durable` 的核心安全重放语义，同时 100% 保持 Pi v4 `.jsonl` 格式向后/向前兼容、保持 `open_session` 默认零 I/O 静态安全不变量、保持 `legacy/pi/packages/coding-agent` v3 RPC 协议兼容）。

---

## 1. 背景与意图（Intent & Why）

在真实研发与 7×24 常驻分身（`pi-daemon`）场景中，Agent 运行可能因进程崩溃、机器休眠断网、系统 OOM、`pi daemon reload`/版本升级重启或终端意外关闭而在半途中断。

目前 `pi-rs` 的中断处理停留在**“账本已预埋、打开即静态关单”**的状态：
1. **底层账本已就绪但未接通执行编排**：`crates/pi-session-store` 的 Pi v4 协议与 `reduce_lane_state()` 已经完整实现了 `StepAttempt`、`ToolStarted { effective_args, result_entry_id, replay }`、`StopReason::Deferred`（`DeferredHandle`）的校验与还原，但 `crates/pi-session` 在实时运行中尚未写入 `StepAttempt` 与 `ToolStarted`，且 `recover_interrupted_state()` 在 `open_session` 时会无条件追加 `OperationFinished { outcome: Aborted }`。
2. **交互式与守护进程体验断点**：
   - **TUI / CLI 侧**：会话一打开就把中断的 Operation 关死，悬空 `toolCall` 在 `.jsonl` 中永远缺失配对的持久化 `ToolResult`（仅靠 `provider_messages()` 每次在内存临时塞入合成报错），用户哪怕只是并行读了几个文件被中断，也必须手动再敲一句“继续”重跑整轮。
   - **`pi-daemon` 侧**：守护进程崩溃重启后，`DurableInbox::recover_orphaned_claims` 会将孤儿事件标记 `recovered_from_crash = true` 重新投递给 `DaemonSessionRunner`；由于会话不知如何续跑未闭合的 Run，宿主会再次调用 `session.prompt(...)` **重复追加一条一模一样的 User Message**，且无法复用中断前已完成的工具结果。
   - **长耗时推理与复合脚本痛点**：针对单次耗时数分钟的后台推理请求（如 OpenAI Responses `background: true`），连接断开后重发请求会导致服务端双倍执行与双倍扣费；针对内部串联了十几次工具调用的 `codemode` 脚本，中断后若盲目重跑会重复触发已完成子调用的副作用，若完全不重跑则丢失全部前置只读分析进度。

本设计的目标是：**在不引入重型外部状态机、不破坏 Pi v4 JSONL 兼容性、且绝不削弱 `open_session` 默认零副作用安全边界的前提下**，落地覆盖 **工具级安全重放（C1）、Provider 延迟响应兑现（C2）、Codemode 确定性子调用账本重放（C3）** 的完整 Opt-in Safe Replay 体系。

---

## 2. 目标、非目标与反目标（Goals, Non-Goals & Anti-Goals）

### Goals
1. **两阶段中断恢复状态机（Two-Phase Pending Recovery，C1）**：
   - `open_session` / `/resume` / `--continue` 保持 **100% 零网络请求、零工具执行**；仅幂等提交已确认的 `pending_writes`，并将未闭合的 Operation 保留为只读可观测的 `PendingRecovery` 状态。
   - 提供显式 **`resume_interrupted(options)`** 与 **`abandon_interrupted()`** 两条收敛路径：显式恢复时原位接管未闭合 `run_id` 继续完成剩余批次与后续模型回合；用户直接发新消息、切分支或手动压缩时，准入门禁自动先执行 `abandon_interrupted()`，为未决 `toolCall` 正式落盘 `interrupted` `ToolResult` 并闭合旧 Run，彻底消灭永久悬空的 `toolCall`。
2. **双端确认的 `ToolReplay::Safe` 工具重放与 Crash-Loop 熔断（C1）**：
   - 工具默认一律为 `ToolReplay::Never`；仅当 `ToolStarted` 落盘快照中的 `replay == Safe` **且** 当前 Generation 注册表中同名工具的 `replay_policy() == Safe` 双重满足时，才在 `resume_interrupted` 中自动重跑该未决工具。
   - 任意一端为 `Never`（或工具已不存在）时，**绝不重跑 `execute()`**，直接落盘明确的 `is_error: true` 中断 `ToolResult`，交由下一轮 LLM 自行检查现场决定补救动作。
   - 内置 `restart_limit`（默认连续 5 次未推进新条目即熔断），防止引发进程 OOM/Panic 的请求或 `Safe` 工具造成无限重启死循环。
3. **CLI / TUI / RPC / `pi-daemon` 全链路打通（C1）**：
   - TUI 展示中断恢复提示条并支持 `/continue` 一键续跑；CLI 新增显式 `--resume-run`；RPC 暴露状态与控制命令；
   - `pi-daemon` 在处理 `recovered_from_crash == true` 的非审批事件时，若会话存在 `PendingRecovery` 则自动调用 `resume_interrupted()` 无损接续，消除重复插入 User Message 的缺陷。
4. **Provider 延迟响应轮询兑现与取消（Deferred Redemption，C2）**：
   - 在 `pi-plugin::Provider` 扩展带默认实现的 `supports_deferred`、`fetch_deferred`、`cancel_deferred`；
   - 支持 `StopReason::Deferred` + `DeferredHandle` 的在线退避轮询、跨进程重启后的 `resume_interrupted` 原句柄续轮询（零重发请求、零双倍计费），以及 `abort()` / `abandon_interrupted()` 时的远端 `cancel_deferred`；
   - 交付 `ScriptedProvider` 确定性测试支持与 `pi-plugin-openai` Responses API `background: true`（`POST /v1/responses` → `GET /v1/responses/{id}` → `POST /v1/responses/{id}/cancel`）生产实现。
5. **Codemode 确定性沙箱与子调用账本重放（C3）**：
   - 在 `pi-plugin-codemode` 的原生 `rquickjs` 沙箱中注入种子 PRNG（Mulberry32 `Math.random`）、单调虚拟时钟与 UTC `Date` 归一化，移除 GC 时机可观测全局对象，并校验沙箱指纹（`sandbox_fingerprint`）；
   - 通过插件侧暂存账本（`CodemodeReplayStore`）按序记录每次嵌套 `tools.*` / `models.*` 调用的入参摘要与结算结果：重放时已完成子调用直接从账本喂回结果（零重复执行），中断时正在飞行的子调用严格遵守该子工具自身的 `ToolReplay` 策略，脚本路径一旦偏离账本立即触发 `ReplayDivergence` fail-closed 报错；外层 `codemode` 结算后立即清理暂存账本，零 `.jsonl` 主会话体积膨胀。

### Non-Goals
- **不升级会话文件大版本（不搞 Pi v5）**：全部复用现有 Pi v4 JSONL 语法与 `SessionMutation` 四元组（`entry` / `record` / `lane` / `fact`）。
- **不在 `pi-session-store` / `pi-session` 引入通用 `TaskGraph`、`park/signal` 或 `NestedCallDoc` 文档引擎**：后台休眠等待、外部信号唤醒与人工审批挂起已由 `domains/daemon` 的五大原语轻量闭环，不在核心 Session 层重复建设第二套常驻调度器。
- **不在普通 `open_session`、`/resume` 或不带 `--resume-run` 的 `pi --continue` 中自动触发网络或工具执行**。
- **不支持任意 Node/NAPI JS 扩展内部内存闭包状态的跨崩溃恢复**：JS 扩展注册的工具默认固定为 `ToolReplay::Never`。

### Anti-Goals（红线）
- **绝不重跑任何未通过双端 `Safe` 校验的工具（无论是顶层工具调用，还是 `codemode` 内部的嵌套子调用）**。
- **绝不破坏旧版 `pi-rs` v4 解码器兼容性**：新增的恢复计数标记不得引入旧版 v4 `codec.rs` 无法识别的 `LaneRecordType` 变体。
- **绝不在恢复/重放路径绕过安全边界**：`pi-daemon` 崩溃续跑时，原有的 `UnattendedPolicy`、`SignalExecutionPolicy` 权限天花板、`BudgetService` 预算闸口及工作区只读/Worktree 围栏必须 100% 保持生效。
- **绝不双倍累加 Token 与费用（Usage）**：无论是 `DeferredFetch` 轮询还是 `codemode` 子调用重放，同一笔模型/工具消耗在 `SessionStats` 与 `BudgetService` 中只能计费一次。
- **绝不把 `codemode` 几十次中间子调用的大段原始输出永久塞进主会话 `.jsonl`**。

---

## 3. 架构约束（Constraints）

1. **向内依赖有向无环图（由 `crates/pi/tests/dependency_graph.rs` 强校验）**：
   - 将 `ToolReplay`（`Never` | `Safe`）下沉为 `crates/pi-core` 的基础值类型，`crates/pi-plugin`、`crates/pi-session-store` 与 `crates/pi-telemetry` 统一复用/重导出 `pi_core::ToolReplay`；
   - `crates/pi-session-store` 维持 **100% 零磁盘、零 `tokio`、零 `std::fs`**；
   - `domains/coding/plugins/features/pi-plugin-codemode` 不反向耦合 `pi-session-jsonl`，通过抽象 `CodemodeReplayStore` 端口和 `ToolContext.session.session_file()` 解耦暂存存储。
2. **严格遵守 `validate_record_log` 与 `reduce_lane_operation` 既有不变量（`crates/pi-session-store/src/reducer.rs`）**：
   - **`ToolStarted` 唯一性**：`validate_tool_start` 要求同一 `(assistant_entry_id, tool_index)` 最多只能有一条 `LaneRecordEntry::ToolStarted`（代表跨过准备期、即将进入 `execute()` 的持久化 Intent）。重跑 `Safe` 工具时**必须复用**既有 `ToolStarted` 中的 `effective_args` 与预分配 `result_entry_id`，严禁写入第二条重复的 `ToolStarted`。
   - **`StepAttempt` 连续性**：同一未完成 `StepKind` 的重试必须递增 `attempt`（`1, 2, ...`）；`Compaction` 与 `BranchSummary` 重试必须保持同一预分配 `result_entry_id` 与 `compaction_reason`。
   - **`newest_own_entry` 保真**：`reduce_lane_operation` 通过 `own_entries.last()` 识别当前是否处于 `StopReason::Deferred`。因此，在未闭合 Run 恢复期间记录连续重启次数时，**严禁向会话树追加 `SessionEntry::Custom`**（否则会覆盖 `own_entries.last()` 导致 `deferred` 句柄丢失），必须使用不进入条目树的 `LaneRecord`。
3. **原生动态库 ABI 稳定性（ABI 45）与 Legacy Conformance 保真**：
   - `Tool::replay_policy` 与 `Provider::{supports_deferred, fetch_deferred, cancel_deferred}` 均提供默认实现；保持 `NATIVE_PLUGIN_ABI_VERSION = 45` 与 `CHANNEL_PLUGIN_ABI_VERSION = 5` C 符号不变，由 `pi-plugin` 现有的编译期 `PLUGIN_ABI_FINGERPRINT` 自动拦截未重编的跨版本 `cdylib`。
   - `StepAttempt`、`ToolStarted` 与恢复计数 `Usage(Adjustment)` 均属于 Pi v4 存储层内部 `LaneRecord`，不向 Pi v3 RPC 或 `--json` 产品事件流额外投射冗余帧，确保现有 47 场景 / 851 单元的 Legacy Pi Core Conformance 100% 零退化。

---

## 4. 方案比选（Approaches Considered）

| 方案 | 核心做法 | 优势 | 劣势 / 淘汰原因 |
| --- | --- | --- | --- |
| **路线 1（选定方案）：Pi v4 两阶段延迟闭合（Pending Recovery）+ 默认 Trait 扩展 + 插件内聚 Codemode 暂存账本** | `open_session` 只提交 `pending_writes` 并保留只读 `PendingRecovery` 快照；显式 `resume_interrupted()` 原位接管原 `run_id` 完成 `DeferredHandle` 轮询、`Safe` 工具重放、`Never` 工具错误落盘及后续回合；任何非恢复新操作在准入前自动 `abandon_interrupted()` 补齐错误 `ToolResult` 并写 `OperationFinished::Aborted`；`Codemode` 确定性账本置于独立暂存区并在结算后自清理 | 1. 零 JSONL Schema 破坏，完美契合现有 `reduce_lane_state()`；<br>2. 兼容“TUI 先打开看历史，再决定 `/continue` 还是直接发新指令”的真实交互流；<br>3. 无论恢复还是放弃，都彻底消灭悬空 `toolCall`；<br>4. 主 `.jsonl` 零体积污染，核心 crate 保持精简 | 需补齐 `pi-session` 实时 `StepAttempt` / `ToolStarted` 落盘，并在新操作准入口统一收口 `abandon_if_pending` 门禁 |
| **路线 2：维持 `open_session` 立即写死 `Aborted`，恢复时另起新 `OperationStarted` 补偿** | `open_session` 照旧立即关闭旧 Run；恢复时开新 `run_id` 补跑工具并把 `ToolResult` 挂在旧 Assistant 条目后 | `open_session` 无需引入 `PendingRecovery` 中间态 | 违反 `validate_record_log` 中 `ToolStarted`/`StepAttempt` 归属原活跃 `run_id` 的校验规则；Run 已 `Aborted` 后再轮询 `DeferredHandle` 语义矛盾，且跨崩溃 `restart_limit` 难以闭合 |
| **路线 3：全量移植上游 `pi-durable`（升级 Pi v5 存储，内置通用 `TaskGraph` / `NestedCallDoc` / `park`）** | 将 `AgentLoop` 彻底改写为基于持久化 Phase 检查点的通用任务图调度器 | 与上游实验包 `pi-durable` 结构完全同构 | 违背 Pi v4 存储兼容红线；与 `domains/daemon` 既有五大原语严重重叠，使核心运行时与存储层复杂度成倍膨胀 |

---

## 5. 详细架构设计（C1 → C2 → C3）

```mermaid
stateDiagram-v2
    [*] --> OpenSession: open_session()
    OpenSession --> Settled: 无未闭合 Operation
    OpenSession --> PendingRecovery: 检测到未闭合 Operation<br/>(提交 pending_writes，0 网络/工具 I/O)

    PendingRecovery --> Abandoning: 用户发新 Prompt / compact / tree / fork<br/>或显式 abandon_interrupted()
    Abandoning --> Settled: best-effort cancel_deferred +<br/>未决工具落盘 interrupted ToolResult +<br/>未消费输入转 NextRun + OperationFinished(Aborted)

    PendingRecovery --> Resuming: 显式 resume_interrupted()<br/>(TUI /continue | CLI --resume-run | Daemon crash recovery)
    Resuming --> CircuitBroken: consecutive_restarts >= restart_limit (5)
    CircuitBroken --> Settled: 落盘 restart_limit 错误 + OperationFinished(Failed)

    Resuming --> DeferredPolling: 阶段 = DeferredPoll (C2)
    Resuming --> ToolBatchRecovery: 阶段 = ToolBatch (C1 / C3)
    Resuming --> ModelStepRecovery: 阶段 = ModelStep / Compaction / Navigation (C1)

    DeferredPolling --> ToolBatchRecovery: fetch_deferred 返回 ToolUse
    DeferredPolling --> Settled: fetch_deferred 返回最终回答 + OperationFinished(Completed)
    ToolBatchRecovery --> ModelStepRecovery: 已完成跳过 / 双端 Safe 重跑 / Never 落盘报错<br/>全部配齐且未 terminate
    ToolBatchRecovery --> Settled: 任一结果触发 terminate + OperationFinished(Completed)
    ModelStepRecovery --> Settled: 正常完成后续 AgentLoop + OperationFinished(Completed)
```

---

### 5.1 Tranche C1：Pi v4 中断恢复编排器与 `ToolReplay::Safe` 双端重放

#### 5.1.1 基础类型与工具幂等契约（`pi-core` & `pi-plugin`）

1. **`pi_core::ToolReplay`**：
   ```rust
   #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
   #[serde(rename_all = "snake_case")]
   pub enum ToolReplay {
       #[default]
       Never,
       Safe,
   }
   ```
   `pi-session-store` 与 `pi-plugin` 直接 `pub use pi_core::ToolReplay;`；`pi-telemetry` 统一对齐该枚举表示。
2. **`pi_plugin::Tool` & `ToolInfo` 扩展**：
   - `Tool` trait 新增默认方法：
     ```rust
     /// Declares whether an invocation interrupted after `ToolStarted` intent
     /// may be automatically re-executed during explicit `resume_interrupted()`.
     /// Defaults to `ToolReplay::Never` (fail-closed).
     fn replay_policy(&self) -> ToolReplay {
         ToolReplay::Never
     }
     ```
   - `ScopedTool` 实现 `replay_policy(&self)`：仅当 `self.allowed` 为 `true` 时委托 `self.inner.replay_policy()`，否则返回 `ToolReplay::Never`。
   - `ToolInfo` 增加 `pub replay: ToolReplay` 字段（注册冻结时由 `tool.replay_policy()` 填充），使 `ToolContext::nested_tools()` 的消费方（如 `Codemode`）无需持有 `Arc<dyn Tool>` 即可查询子工具当前的重放策略。
3. **内置与扩展工具幂等分类表**：
   - **`ToolReplay::Safe`（严格限于纯本地或纯内存查询、无外部写副作用的工具）**：
     - `pi-plugin-read`（`read`）
     - `pi-plugin-grep`（`grep`）
     - `pi-plugin-find`（`find`）
     - `pi-plugin-ls`（`ls`）
     - `pi-plugin-tool-search`（`tool_search`）
     - `pi-plugin-codemode`（`codemode`，**仅在 C3 落盘账本可用时返回 `Safe`**；在 C1/C2 阶段及无持久化会话下保持 `Never`）
   - **`ToolReplay::Never`（默认，含所有潜在外部状态变更或跨进程副作用工具）**：
     - 本地变更与命令执行：`write`、`edit`、`hashline_edit`、`bash`、`powershell`
     - 编排与会话/记忆/守护进程动作：`subagents`、`schedule`、`session_transfer`、`wiki_note_save`、`skill_manage`、`checkpoint_save`、`outbox_send`、`workspace_enter`、`escalate_to_owner`、`channel_thread_context`
     - 动态外部工具：`pi-plugin-mcp` 注册的所有 MCP 工具、`pi-js-plugin` 注册的所有 JS/TS 扩展工具。

#### 5.1.2 运行时实时 v4 账本写入（`pi-agent` & `pi-session`）

为了使崩溃后的 `reduce_lane_operation` 拥有精确的恢复锚点，补齐两处实时落盘切点：

1. **模型请求前落盘 `StepAttempt`**：
   - 在 `AgentSession` 驱动的每次主会话模型调用（`StepKind::Assistant`、自动/手动 `StepKind::Compaction`、`/tree` `StepKind::BranchSummary`）发起网络传输**之前**，预先生成 `result_entry_id`（对于重试序列，`Compaction`/`BranchSummary` 复用首次预分配的 `result_entry_id`，`Assistant` 为当前 attempt 预分配 `result_entry_id`），向 `SessionStore` 追加 `LaneRecordEntry::StepAttempt { run_id, step, attempt, result_entry_id, compaction_reason }`。
   - 当该次调用产生持久化条目（Assistant `message_end`、`CompactionEntry` 或 `BranchSummaryEntry`）时，使用该 `result_entry_id` 写入 `SessionStore`，使 `reduce_lane_operation` 中的 `entries_by_id.contains_key(result_entry_id)` 自动将该 Step 判定为已闭合。
   - *注*：未落盘的新会话（Deferred `SessionStore`）保持现有规则——这些记录先缓存在内存 `SessionStore` 中，直到首个用户/助手 `message_end` 才一次性物化文件（进程在首条消息落盘前退出本就无文件可恢复）。
2. **工具跨越准备期后、执行前落盘 `ToolStarted`**：
   - 在 `pi-agent` 定义轻量可选回调接口 `ToolIntentSink`（无会话的纯内存 `Agent` 默认传空实现，零存储耦合；`pi-session` 注入绑定当前 `(run_id, assistant_entry_id)` 的实现）：
     ```rust
     pub struct ToolExecutionIntent {
         pub tool_index: usize,
         pub tool_call_id: ToolCallId,
         pub tool_name: String,
         pub effective_args: Arc<RawValue>,
         pub replay: ToolReplay,
     }
     ```
   - 在 `ToolScheduler::prepare_call` 中：
     - 若工具不存在、参数校验失败、或 `tool_call` 插件钩子返回 `block = true`（包括 `pi-daemon` `ApprovalGatePlugin` 拦截落盘的 `terminate: true` 审批挂起结果）：属于**未进入 `execute()` 的 `Immediate` 结果**，不写 `ToolStarted`，直接落盘 `ToolResultMessage`（`derive_tool_batch` 的 `blocked_result` 分支已原生支持匹配无 `ToolStarted` 的已落盘 `ToolResult`）。
     - 若 `prepare_arguments`、`tool_call` 钩子参数改写及二次 `validate_arguments` 全部通过：在调用 `tool.execute(...)` **之前**，调用 `ToolIntentSink::record_tool_started(intent)` 同步分配 `result_entry_id` 并向 `SessionStore` 落盘 `LaneRecordEntry::ToolStarted`；工具执行完毕并通过 `tool_result` 钩子后，使用该 `result_entry_id` 落盘 `ToolResultMessage`。
   - **并行与串行批次差异**：
     - 并行批次（`execute_parallel`）：按源码顺序完成全部调用的准备与 `ToolStarted` 落盘后并发启动 `execute`；
     - 串行批次（`execute_sequential`）：逐个完成准备 → `ToolStarted` → `execute` → `ToolResult` 落盘。若崩溃在第 `k` 个工具，第 `k+1..N` 个工具尚无 `ToolStarted`，精确反映“从未启动过”。

#### 5.1.3 两阶段 `PendingRecovery`、重启计数与门禁收敛（`pi-session-store` & `pi-session`）

1. **兼容旧版 v4 的持久化连续重启计数（Crash-Loop Breaker）**：
   - 为严格遵守“不修改 `LaneRecordType` 闭集、不污染 `own_entries.last()`、不扭曲计费统计”三项约束，`pi-session-store` 封装两个类型化辅助方法：
     - `store.record_recovery_attempt(run_id: &str, anchor_seq: u64, attempt: u32)`：追加一条 `SessionUsage::default()`（全 0 token / 0.0 cost）的 `LaneRecordEntry::Usage(UsageRecord { usage: zero, attribution: UsageAttribution::Adjustment { run_id: Some(run_id), entry_id: None, details: Some({"piRs.recoveryAttempt": {"anchorSeq": anchor_seq, "attempt": attempt}}) } })` 并立即 `sync_data`。
     - `store.consecutive_recovery_attempts(run_id: &str, current_anchor_seq: u64) -> u32`：扫描该 `run_id` 下匹配当前 `current_anchor_seq`（即该 Run 当前最大已落盘 `SessionRecord.seq`，无自有条目时为 `OperationStarted.seq`）的恢复尝试次数。一旦恢复执行成功落盘了任何新 `SessionRecord`（例如完成了 1 个工具结果或 1 个模型回合），`current_anchor_seq` 前移，新锚点上的连续失败计数自然归零（完全对齐上游 `pi-durable` “提交新状态即重置重启计数”的语义）。
2. **阶段 1：`open_session` 静态还原（零副作用）**：
   - `SessionRecoveryPlan::prepare` 运行 `reduce_lane_operation`：
     - 若无未闭合 Operation：走现有快速路径，仅恢复 `NextRun` 队列。
     - 若存在未闭合 Operation：
       1. 幂等补写 `pending_writes`（已确认的 `WriteDeferred`）；
       2. 重新计算一次最新的 `LaneOperationState`（及当前 `anchor_seq` 上的 `consecutive_restarts`），构造内存态 `PendingSessionRecovery` 保存在 `AgentSession` 中，并通过 `AgentSession::pending_recovery()` 与 `AgentSessionSnapshot.pending_recovery` 对外暴露只读摘要 `PendingRecoverySummary`；
       3. **不在 `open_session` 中写入 `OperationFinished`，也不提前拆解属于该未闭合 Run 的 `missing_initial_messages` / `pending_steer` / `pending_follow_up`**，保持现场可原位恢复。
3. **阶段 2A：`abandon_interrupted()`（放弃恢复并干净收尾）**：
   - **触发条件与非破坏性边界（架构决策）**：
     - **触发 `abandon_interrupted()`**：前端显式调用 `session.abandon_interrupted().await`，或在 `pending_recovery.is_some()` 时进入任何**推进或分叉会话历史的写操作**（`prompt*`、`deliver_message`、`run_next_queued`、`compact`、分支切换 `navigate_tree`、`fork` / `clone`——确保分叉出的子会话不会继承悬空的未闭合 `toolCall`）。
     - **不触发 `abandon_interrupted()`（完整保留磁盘待恢复现场）**：`/reload`（热重载 Generation 时通过 `SessionTarget::Reuse` 原样保留 `PendingRecovery`，允许用户先修好 `models.json`/插件配置再执行 `/continue`）、直接 `/quit` 退出 TUI、`close` 卸载空闲会话、切换到其他会话（`/resume` 另一会话）以及 `pi doctor` 等只读检查。
   - **执行步骤（幂等、同一 Activity 互斥锁内完成）**：
     1. 若 `operation.deferred` 存在且当前 Generation 注册了对应 Provider，触发带 3 秒超时的 best-effort `cancel_deferred`（超时或报错仅记录 `PluginDiagnostic`，不阻断后续本地收尾）；
     2. 若 `operation.tool_batch` 存在未决调用（`!call.result_exists`）：按 `tool_index` 顺序逐条落盘 `ToolResultMessage { is_error: true }`：
        - 若 `call.started.is_some()`：使用其预分配 `result_entry_id`，正文为 `"Tool \"{name}\" was interrupted before recording a result and may have partially run. Continue without assuming it succeeded."`；
        - 若 `call.started.is_none()`：分配新条目 ID，正文为 `"Tool \"{name}\" was not executed because the previous run was interrupted."`；
     3. 将 `missing_initial_messages` 与未消费的 `pending_steer` / `pending_follow_up` 按现有 `RecoveredQueue::recover` 规则落盘转入 `NextRun` 队列，确保用户此前排队的消息不丢失（若触发 `abandon` 的是用户直接提交新 Prompt，恢复出的旧队列项留在 `NextRun` 供用户查看或 `/clear` 清理，不抢占当前新 Prompt）；
     4. 追加 `LaneRecordEntry::OperationFinished { run_id, outcome: OperationOutcome::Aborted, error: Some(OperationError { code: "interrupted", message: "operation was interrupted before completion" }) }`；
     5. 通知清理该 `run_id` 关联的插件侧暂存状态（如 C3 的 Codemode 暂存账本），清空内存 `pending_recovery` 并广播 `AgentSessionSnapshot` 更新。
4. **阶段 2B：`resume_interrupted(options: ReplayOptions)`（显式安全重放与续跑）**：
   - `ReplayOptions`：`{ pub restart_limit: u32 /* 默认 5 */ }`。
   - **执行步骤**：
     1. 获取 `ActivityPhase::Running` 门禁，取出 `PendingSessionRecovery`；若无待恢复任务，直接返回 `Ok(ResumeOutcome::NothingToResume)`。
     2. **熔断判定**：读取 `consecutive = store.consecutive_recovery_attempts(&run_id, anchor_seq)`。若 `consecutive >= options.restart_limit`：
        - 为所有未决 `ToolCall` 落盘 `is_error: true` 结果（注明 `restart_limit` 熔断）；
        - 追加 `OperationFinished { run_id, outcome: OperationOutcome::Failed, error: Some({ code: "restart_limit", message: format!("interrupted operation exceeded restart limit ({})", options.restart_limit) }) }`；
        - 返回 `Ok(ResumeOutcome::CircuitBroken { attempts: consecutive })`。
     3. **预写重启计数**：调用 `store.record_recovery_attempt(&run_id, anchor_seq, consecutive + 1)`（先落盘计数，再跑可能崩溃的代码）。
     4. **恢复排队输入与运行上下文**：将 `pending_steer` 与 `pending_follow_up` 重新装载进 `Activity` 与 `Agent` 实时队列；按 `OperationIntent` 类型分支执行：
        - **`OperationIntent::Compaction` / `OperationIntent::Navigation`**：若目标条目已落盘则直接写 `OperationFinished::Completed`；否则递增 `StepAttempt` 重新执行摘要请求并落盘结果与 `OperationFinished::Completed`。
        - **`OperationIntent::Run`**：
          - 若 `missing_initial_messages` 非空（崩溃在 `OperationStarted` 之后、首条用户消息落盘之前）：按预分配 `ProvisionedEntry` 补写初始消息条目。
          - **分支 ①：存在 `operation.deferred`（`StopReason::Deferred`）** → 进入 **5.2 节（C2）** 的 `poll_deferred_until_settled` 流程，拿到最终 `AssistantMessage` 后若含 `ToolCall` 则继续走下方工具调度与 `AgentLoop`。
          - **分支 ②：存在未闭合 `tool_batch`（`tool_batch.unresolved == true`）**：
            - 按 `tool_index` 顺序收集完整批次结果：
              - `call.result_exists == true`：直接从 `own_entries` 读取已落盘 `ToolResultMessage`（保留其 `terminate` 与 `added_tool_names` 增量）；
              - `call.result_exists == false` 且 `call.started == Some(started_record)`：
                - 检查双端策略：`started_record.replay == ToolReplay::Safe` **且** 当前 Generation `registries.tool(&call.name)` 存在且 `tool.replay_policy() == ToolReplay::Safe`：
                  - **双端 `Safe`**：先用已固化的 `effective_args` 调用 `PluginDriver::tool_call` 做**只读安全门禁重验**（忽略钩子对参数的二次改写，但严格尊重 `block` / `terminate`——确保重启期间若用户收紧了 `permissions.deny`、信号围栏或触发了 `BudgetService` 熔断，依然 fail-closed 拦截！）；若放行则调用 `tool.execute(context, id, effective_args, updates)` → 过 `tool_result` 钩子 → 用预分配 `started_record.result_entry_id` 落盘 `ToolResultMessage`；
                  - **非双端 `Safe`**：**不调用 `tool.execute`**，直接生成 `ToolResult::error(format!("Tool \"{}\" was interrupted and may have partially run. Inspect current state before retrying.", call.name))`，经过 `tool_result` 钩子后用预分配 `started_record.result_entry_id` 落盘 `ToolResultMessage`；
              - `call.result_exists == false` 且 `call.started == None`（崩溃前从未启动过的调用）：
                - 若此前结果未触发全批次 `terminate` 且未被用户 `abort()`：按正常新工具调用走完整 `prepare_call` → 落盘 `ToolStarted` → `execute` → 落盘 `ToolResultMessage`；
                - 若已取消或已决定终止：落盘 `aborted` 错误 `ToolResultMessage`。
            - 批次闭合后：触发 `turn_end` 钩子；若批次结果为 `terminate == true`，直接写入 `OperationFinished::Completed` 结束本次恢复；否则进入下一步模型回合循环。
          - **分支 ③：进入 `AgentLoop` 后续回合（或原本就中断在 `ModelStep`）**：
            - 从当前已修复闭合的分支上下文出发（自动跳过任何历史 `StopReason::Aborted | Error` 残片，继承 `overflow_recovery_used` 状态与下一个递增 `StepAttempt`），复用正常 `AgentSession` 回合循环直至模型给出最终回答并写入 `OperationFinished::Completed`。

#### 5.1.4 前端与宿主接入契约（CLI / TUI / RPC / `pi-daemon`）

1. **TUI (`apps/pi-cli`)**：
   - 当 `snapshot.pending_recovery` 为 `Some(summary)` 时，在编辑器上方状态提示区渲染非侵入式恢复横幅（展示未闭合阶段、未决工具名及哪些将自动安全重跑 vs 标记中断）；
   - 新增内置斜杠命令 `/continue`（自动补全可见）：存在 `pending_recovery` 时调用 `session.resume_interrupted(ReplayOptions::default())`；无待恢复运行但存在 `NextRun` 排队项时可提示或消费队列，否则给出清晰无待恢复任务提示；
   - 用户忽略提示直接输入任何普通文本回车：由 `prompt_with_streaming_behavior_and_receipt` 入口自动先调 `abandon_interrupted()` 再启动新回合。
2. **CLI (`apps/pi-cli`)**：
   - `pi --continue` / `pi --resume` 保持只读打开行为不变；
   - 新增 `--resume-run` 标志：与 `--continue` 或 `--session <id|path>` 组合使用时，在会话打开后若存在 `pending_recovery` 则立即执行 `resume_interrupted`（在 `--print` / `--json` 模式下跑完直接输出结果并以对应状态码退出）。
3. **RPC (`crates/pi-rpc`)**：
   - `get_state` 响应新增可选 `pendingRecovery` JSON 对象；
   - 新增 `resume_interrupted` 与 `abandon_interrupted` 两条请求命令，复用同一 `SessionEventObserver` 顺序流式输出恢复过程中的工具与模型事件。
4. **`pi-daemon` (`domains/daemon`)**：
   - 在 `DaemonSessionRunner::execute_claim`（`domains/daemon/src/host/host_impl.rs`）中，获取线程绑定的 `cached.session` 并挂好 `UnattendedPolicy` / `SignalExecutionPolicy` / `RunOutboxContext` 之后：
     - 若 `claim.recovered_from_crash && !has_approval_decision && cached.session.current().pending_recovery().is_some()`：
       - 直接调用 `cached.session.current().resume_interrupted(ReplayOptions::default()).await`；
       - 若返回 `ResumeOutcome::CircuitBroken`，向 `DurableOutbox` 投递一条明确的任务连续崩溃熔断告警并正常结算 `InboxClaim`（不再无限重试该毒丸事件）；
     - 其余情况（非崩溃重认领、人工审批恢复 `has_approval_decision`、或崩溃发生在 `OperationStarted` 落盘之前导致 `pending_recovery().is_none()`）保持现有 `session.prompt(session_input)` 路径不变。

---

### 5.2 Tranche C2：Provider `DeferredHandle` 延迟响应轮询与取消

#### 5.2.1 `Provider` 与 `HttpTransport` 接口扩展

1. **`crates/pi-plugin/src/provider.rs`**：
   - `ProviderRequest` 增加 `pub deferred: bool`（默认 `false`）；
   - `Provider` trait 增加三个默认方法：
     ```rust
     fn supports_deferred(&self) -> bool {
         false
     }

     async fn fetch_deferred(
         &self,
         model: &ModelSpec,
         handle: &DeferredHandle,
         headers: BTreeMap<String, String>,
         context: ProviderCallContext,
         signal: AbortSignal,
     ) -> Result<ProviderStream, ProviderError> {
         let _ = (model, handle, headers, context, signal);
         Err(ProviderError::Protocol(format!(
             "provider {} does not support deferred responses",
             self.id()
         )))
     }

     async fn cancel_deferred(
         &self,
         model: &ModelSpec,
         handle: &DeferredHandle,
         headers: BTreeMap<String, String>,
         context: ProviderCallContext,
         signal: AbortSignal,
     ) -> Result<(), ProviderError> {
         let _ = (model, handle, headers, context, signal);
         Ok(())
     }
     ```
   - **路由与目录包装层透传（`pi-provider-catalog` / `pi-plugin-models`）**：托管 `models.json` 自定义路由、OAuth 自动刷新与 `!command` 动态凭据的包装 `Provider`，在目标协议为 `openai-responses` 时同步透传 `supports_deferred`、`fetch_deferred` 与 `cancel_deferred`，每次轮询/取消均在请求期实时解析凭据与自定义 Header，**严禁将任何密钥或 Bearer Token 序列化进持久化的 `DeferredHandle.data`**。
2. **`crates/pi-provider/src/transport.rs`**：
   - `HttpTransport` 新增 `async fn get(&self, url: &str, headers: &BTreeMap<String, String>, signal: AbortSignal) -> Result<HttpResponse, TransportError>` 及配套 `get_with_provider_hooks(...)`，确保轮询请求完整经过 `before_provider_headers` 与 `after_provider_response` 观测与鉴权刷新链路。

#### 5.2.2 `StopReason::Deferred` 在线轮询与跨重启兑现编排

1. **首次收到 `StopReason::Deferred`**：
   - 当 `Provider::stream` 产出的 `AssistantMessage` 满足 `stop_reason == StopReason::Deferred` 时，校验 `message.deferred.is_some()`（若缺失 `DeferredHandle` 则归类为 `ProviderError::Protocol`）；
   - 使用当前 `StepAttempt` 的 `result_entry_id` 将该占位 `AssistantMessage` 落盘到 `SessionStore`（`projection.rs` 已保证 `StopReason::Deferred` 在构建后续 LLM `messages` 时自动隐身；`reducer.rs` 自动将其识别为 `operation.deferred`）。
2. **轮询状态机（在线与 `resume_interrupted` 共享 `poll_deferred_until_settled`）**：
   - 轮询间隔：优先采用服务端返回的 `handle.poll_after_ms`（夹紧在 `[500ms, 30_000ms]` 区间，缺省 `2_000ms`，连续仍处于 `Deferred` 时按 `1.5x` 温和退避至上限 `15_000ms`）；
   - 等待期间完全监听会话 `AbortSignal`：
     - **用户主动 `abort()`**：立即取消当前等待并 best-effort 调用 `provider.cancel_deferred(...)`，随后写入 `OperationFinished::Aborted`；
     - **进程被杀 / 宿主退出**：占位 `AssistantMessage` 已在磁盘上，无额外脏状态；下次 `resume_interrupted()` 启动时直接携带 `handle` 调用 `provider.fetch_deferred(...)`；
   - **轮询结果分类**：
     - **句柄过期检查**：若 `handle.expires_at` 为 `Some(expires_at_ms)` 且当前时间 `now_ms() >= expires_at_ms`，不再发网络轮询，直接以超时过期 `StopReason::Error` 收敛闭合；
     - 仍为 `StopReason::Deferred`（服务端 `queued` / `in_progress`）：若返回了更新后的 `poll_after_ms` 则更新本地等待间隔，不重复追加相同占位条目，进入下一轮等待；
     - 瞬态网络/5xx/429 错误：复用会话 `AutoRetrySettings` 退避重试（不新建 `POST` 请求，继续轮询同一 `handle`）；重试耗尽则落盘 `StopReason::Error` 并按失败结束；
     - 终态 `AssistantMessage`（`Stop` / `ToolUse` / `Length` / `Error`）：分配新条目 ID 将终态 `AssistantMessage` 追加落盘（此时 `own_entries.last()` 变为终态条目，`operation.deferred` 自动解除！）。
   - **计费去重规则**：终态 `AssistantMessage` 自带完整 `Usage`（由条目统计自然汇总，`BudgetService` 在终态 `message_end` 扣减一次）；占位 `Deferred` 条目的 `usage` 固定为 0，轮询过程不重复叠加 `UsageRecord`，严格保证零双倍计费。

#### 5.2.3 OpenAI Responses Background Mode 与 `ScriptedProvider` 落地

1. **`pi-plugin-openai`（`responses.rs`）**：
   - **触发条件**：`request.deferred == true` 或模型配置/请求 `sampling_params` 中显式指定 `"background": true`；
   - **发起请求**：在 `/v1/responses` 请求 JSON 中设置 `"background": true` 与 `"store": true`（OpenAI Background Mode 协议强制要求 `store: true`）；当响应 JSON 或首帧 SSE 返回 `status: "queued" | "in_progress"` 时，收束流并产出 `StreamEvent::Done { reason: StopReason::Deferred, deferred: Some(DeferredHandle { provider, model_id, api: "openai-responses", id: resp_id, poll_after_ms: Some(2000) }) }`；
   - **`fetch_deferred`**：请求 `GET {base_url}/responses/{url_encode(handle.id)}`（`Accept: application/json`），复用 `responses` 现有输出块解析器（文本、签名推理块、`function_call` 工具调用、用量统计）：
     - `status == "queued" | "in_progress"` → 返回 `StopReason::Deferred`；
     - `status == "completed" | "incomplete"` → 映射为 `Stop` / `ToolUse` / `Length` 终态 `AssistantMessage`；
     - `status == "failed" | "cancelled"` → 映射为 `StopReason::Error` / `Aborted`；
   - **`cancel_deferred`**：请求 `POST {base_url}/responses/{url_encode(handle.id)}/cancel`。
2. **`pi-test-support::ScriptedProvider`**：
   - 新增 `ScriptedStep::Deferred { id, poll_responses: Vec<ScriptedDeferredPoll> }` 与 `cancelled_deferred_ids()` 检查器，使 C2 全链路（在线轮询、崩溃重启跨实例续轮询、放弃恢复自动取消、轮询 5xx 重试与 `restart_limit` 熔断）均可在毫秒级纯离线单元测试中 100% 确定性验证。

---

### 5.3 Tranche C3：`pi-plugin-codemode` 确定性沙箱与子调用账本重放

#### 5.3.1 原生 `rquickjs` 确定性执行环境（`vm.rs` & `prelude.js`）

在 `prelude.js` 执行 `lockdown()` 冻结全局原型链**之前**，根据宿主传入的确定性上下文 `{ seed: u32, startedAtMs: i64 }` 完成四项改造：
1. **确定性 PRNG（`Math.random`）**：使用与上游 `packages/codemode` 一致的 **Mulberry32** 算法，以 `seed` 初始化状态替换 `Math.random`，保证每次重放随机数序列逐位一致。
2. **单调虚拟时钟与 UTC 归一化（`Date` & `performance`）**：
   - 维护闭包变量 `virtualNowMs = startedAtMs`；宿主每次通过 `settle(id, ok, payload, propertiesJson, settledNowMs)` 向 VM 交付第 `seq` 个调用结果时，先更新 `virtualNowMs = Math.max(virtualNowMs, settledNowMs)`；
   - 包装 `globalThis.Date` 构造函数与 `Date.now()`：无参构造与 `Date.now()` 读取 `virtualNowMs`；将 `Date.prototype.getTimezoneOffset` 固定返回 `0`，并将 `getFullYear`/`getMonth`/`getDate`/`getDay`/`getHours`/`getMinutes`/`getSeconds`/`getMilliseconds` 及其 `set*` / `toString` / `toDateString` / `toTimeString` 统一代理到 UTC 实现，消除跨时区或夏令时切换导致的脚本分支漂移；
   - 若存在 `globalThis.performance`，其 `now()` 返回 `virtualNowMs - startedAtMs`。
3. **屏蔽 GC 非确定性**：在 `lockdown()` 前 `delete globalThis.WeakRef; delete globalThis.FinalizationRegistry;`。
4. **沙箱指纹（`sandbox_fingerprint`）**：
   - 计算 `sha256("pi-rs-codemode-det-v1" || PRELUDE_SOURCE || env!("CARGO_PKG_VERSION") || options.models)`；
   - 写入重放账本头部，重放前若发现指纹不匹配（二进制升级改动了 `prelude.js` 或开关了 `models.*`），拒绝盲目重放，直接以明确的中断诊断失败返回。

#### 5.3.2 插件侧暂存重放账本（`CodemodeReplayStore`）

1. **存储端口抽象**：
   ```rust
   pub trait CodemodeReplayStore: Send + Sync {
       fn open_or_create(&self, key: &CodemodeReplayKey) -> Result<Box<dyn CodemodeReplayLog>, ToolError>;
       fn remove(&self, key: &CodemodeReplayKey) -> Result<(), ToolError>;
   }
   ```
   - `CodemodeReplayKey`：`{ session_id: String, run_id: String, tool_call_id: String }`。
   - **默认文件后端（`FileCodemodeReplayStore`）**：当 `context.session.session_file()` 返回 `Some(session_jsonl_path)` 时启用，存储在同目录隐藏子目录 `<session_dir>/.codemode-replay/<session_id>_<tool_call_id>.jsonl`（目录 `0700`，文件 `0600`，`O_NOFOLLOW` 防软链，每条记录写后 `sync_data`）。
   - **无文件/内存会话回退**：当 `session_file()` 为 `None` 且宿主未注入自定义 `CodemodeReplayStore` 时，不写暂存文件（进程退出后内存会话本身也不存在跨进程重放需求）。
   - **自动清理与惰性 GC**：
     - `CodemodeTool::execute` 正常产出 `ToolResult` 返回前（无论脚本成功或报错），同步调用 `replay_store.remove(&key)` 删除暂存文件；
     - 打开 `.codemode-replay/` 目录时，顺带异步清理修改时间超过 7 天、或对应会话文件已不存在/已闭合的孤儿 `.jsonl` 暂存文件。
2. **账本记录结构（逐行 JSONL，冻结初始目录/KV 快照并支持 `Promise.all` / `Promise.race` 并发乱序完成）**：
   - `Header`（首次启动 VM 前一次性冻结 `tools` / `namespaces` / `globals` 目录快照与初始 `store` KV 快照，确保重启前后即使外部 MCP 服务增删工具，`ALL_TOOLS`、`searchTools()`、`describeTool()` 与 `load()` 在脚本首行观察到的初始状态仍 100% 一致）：
     `{ "kind": "header", "version": 1, "codeSha256": "...", "fingerprint": "...", "seed": 12345, "startedAtMs": 1765710000000, "timeoutMs": 30000, "toolsSnapshot": [...], "namespacesSnapshot": [...], "globalsSnapshot": [...], "storeSnapshot": { ... } }`
   - `Admitted`（涵盖全部 `call` 与 `global` 桥接请求——在宿主执行**之前**按 VM 单调 `requestId` 落盘）：
     `{ "kind": "admitted", "requestId": 1, "callKind": "call", "name": "read", "argsSha256": "...", "replay": "safe" }`
   - `Settled`（按宿主 `FuturesUnordered` 实际向 VM 投递结果的先后顺序 `deliverySeq` 落盘，并记录投递前 VM 已发出的总请求高水位 `issuedBeforeDelivery`）：
     `{ "kind": "settled", "deliverySeq": 0, "requestId": 2, "issuedBeforeDelivery": 2, "nowMs": 1765710000045, "reply": { "ok": true, "payload": "..." }, "callRecord": { ... }, "usage": { ... } }`

#### 5.3.3 确定性重放与分叉（Divergence）检测流程

当 `CodemodeTool` 被 `resume_interrupted()` 重新调用且 `CodemodeReplayStore` 中已存在匹配 `(session_id, run_id, tool_call_id)` 的非空账本时：
1. **头部校验与快照注入**：核对 `codeSha256 == sha256(input.code)` 且 `fingerprint == current_fingerprint`；任一不匹配则删除旧账本并以 `"Codemode script could not be safely replayed because sandbox or source changed across restart"` 错误结果返回。校验通过后，将 `Header` 中冻结的 `toolsSnapshot`、`namespacesSnapshot`、`globalsSnapshot` 与 `storeSnapshot`（而非重启后的最新实时目录）注入 `prelude.js` 构造初始全局视图。
2. **按序重放已结算前缀（Replaying Mode）**：
   - 用 `Header` 中的 `(seed, startedAtMs)` 启动 VM（**架构决策**：每次恢复尝试重新给予脚本声明的 `source.timeout` 执行窗口，防止笔记本合盖休眠数小时后唤醒因挂钟跳变立即误判超时；死循环仍由单次运行超时与 `restart_limit` 双重兜底）；
   - **双队列精确对齐（兼容 `Promise.all` 并发）**：
     - VM 每发出一个请求 `req`，按 `req.id` 对比账本中对应 `Admitted(requestId == req.id)` 的 `(callKind, name, argsSha256)`；一旦不一致，或发出账本中不存在的早发请求（超出下一条待投递 `Settled.issuedBeforeDelivery`），或脚本在消费完所有 `Settled` 记录前提前 `done` 退出 → 立即判定为 **`ReplayDivergence`**，中止 VM 且不执行任何外部调用，返回附带已完成子调用摘要的错误 `ToolResult`；
     - 每当 VM 已发出的匹配请求数达到当前待投递 `Settled[deliverySeq].issuedBeforeDelivery` 时：**完全跳过宿主工具/模型/目录调用**，按 `deliverySeq` 顺序将记录的 `reply` 与 `nowMs` 投递给 VM（使 `Promise.all` / `Promise.race` 微任务唤醒顺序与崩溃前 100% 一致），并将 `callRecord` 与 `usage` 累加至本次外层汇总视图（重放阶段绝不再次调用 `context.record_usage`，随最终外层 `ToolResult` 一次性提交，确保不丢账、不双计）；
   - **处理崩溃瞬间的飞行中请求（仅有 `Admitted`、无对应 `Settled`）**：
     - 当所有已记录的 `Settled` 均投递完毕后，对账本中剩余已 `Admitted` 但未 `Settled` 的飞行中请求逐一按策略收敛：
       - 若 `admitted.replay == ToolReplay::Safe`（纯目录查询 `discovery` 默认 `Safe`；计费推理 `models.*` 统一标为 `ToolReplay::Never` 以免重复扣费）且当前 `Catalog` 中该子工具仍为 `ToolReplay::Safe`：向宿主真实发起该子调用，拿到结果后补写 `Settled` 记录并投递给 VM；
       - 否则（子工具为 `ToolReplay::Never`，如 `tools.bash` / `tools.write` / `models.*`）：**绝不重跑该子调用**，构造失败 `reply = Err("Nested tool \"<name>\" was interrupted by process termination and may have partially run")` 写入 `Settled` 并投递给 VM。
3. **无缝切回实时模式（Live Mode）**：当账本内所有历史记录均被精确消费后，解除 `Replaying` 标记，后续脚本新发出的调用按正常流程写 `Admitted` → 调宿主执行 → 写 `Settled`，直至脚本结束提交 `store()` 变更并删除暂存账本。

---

## 6. 留给实施者的裁量空间（What's Left to the Builder）

以下细节不影响外部契约与安全边界，交由各阶段实施计划与编码者就地裁量：
1. `AgentSessionSnapshot` 与 TUI 横幅的具体文案排版、颜色语义槽位（`StyleColor::Semantic`）及 `/continue` 补全描述措辞；
2. `ToolIntentSink` 在 `pi-agent` 与 `pi-session` 之间的内部模块放置位置（构造函数注入或 `AgentRunOptions` 每轮注入）；
3. `poll_deferred_until_settled` 退避曲线的抖动（jitter）比例及内部辅助结构体命名；
4. `.codemode-replay/` 孤儿暂存文件惰性 GC 的触发频次（如每次 `CodemodePlugin` 首个调用或每次启动扫描一次，单次最多扫描 64 个文件）。

---

## 7. 分阶段验收标准（Acceptance Criteria）

### Tranche C1 验收标准
- `open_session` 打开任意崩溃残留的 v4 `.jsonl`（含未决 `StepAttempt`、部分完成的并行/串行 `ToolStarted`、未消费 `Steer`/`FollowUp` 队列）时：**0 次 Provider 调用、0 次 `Tool::execute` 调用**，且 `session.pending_recovery()` 精确返回未闭合阶段与工具列表。
- 在 `pending_recovery().is_some()` 状态下直接调用 `session.prompt("新问题")`：旧 Run 自动追加未决工具的 `interrupted` `ToolResult` 与 `OperationFinished::Aborted`，新回合上下文中无悬空 `toolCall` 且无需依赖内存合成补丁。
- 调用 `session.resume_interrupted()`：
  - 已落盘 `ToolResult` 的工具调用执行次数保持为 `1`（不重跑）；
  - 双端 `ToolReplay::Safe`（如 `read`/`grep`）的未完成工具自动重跑（总执行次数变为 `2`）并落盘真实结果，且重启后若 `permissions.deny` 新增拦截规则能 fail-closed 阻断；
  - 任一端 `ToolReplay::Never`（如 `bash`/`write`）的已启动未完成工具执行次数保持为 `1`（绝不重跑），落盘 `is_error: true` 的 `interrupted` `ToolResult` 后自动推进下一轮 LLM 请求；
  - 串行批次中尚未 `ToolStarted` 的后续工具在恢复后正常启动执行；
  - 连续模拟崩溃达 `restart_limit`（5 次）未推进锚点时，第 6 次调用立即触发 `CircuitBroken` 闭合为 `Failed`，不调用工具或模型；
  - 生成的 v4 `.jsonl` 可被无新代码的旧版 v4 解码器完整解析（`UsageAttribution::Adjustment` 兼容测试）。
- `pi-daemon` 在 `recovered_from_crash == true` 唤醒时，对已写 `OperationStarted` 的中断会话调用 `resume_interrupted()` 接续，不再重复插入第二条相同 User Message。

### Tranche C2 验收标准
- `ScriptedProvider` 返回 `StopReason::Deferred` 后模拟宿主崩溃丢弃会话实例；重新打开并调用 `resume_interrupted()` 时，`Provider::stream` 调用次数保持 `1`，仅调用 `Provider::fetch_deferred` 直至返回终态回答，且 `SessionStats` / `BudgetService` 仅计费 1 次。
- 在 `Deferred` 等待中调用 `abort()` 或 `abandon_interrupted()` 时，`Provider::cancel_deferred` 被准确调用 1 次。
- `pi-plugin-openai` Responses 适配器在本地 Mock HTTP 服务下完整跑通 `POST /v1/responses`（`"background": true, "store": true`）→ `queued` → `in_progress` → `GET /v1/responses/{id}` `completed`（含推理块与 `function_call`）及 `/cancel` 全路径。

### Tranche C3 验收标准
- 含 `Math.random()`、`Date.now()`、`new Date().getHours()`/`getTimezoneOffset()` 的 `codemode` 脚本在不同 `TZ` 环境变量下重放产生 100% 一致的调用序列。
- 脚本串联 `read`（已完成）→ `write`（已完成）→ `grep`（飞行中崩溃）→ `ls`（未执行）：崩溃后 `resume_interrupted()` 重跑 `codemode` 时，已完成的 `read` 与 `write` **均直接从暂存账本返回结果（宿主执行次数保持 `1`，绝不二次写文件）**，飞行中的 `grep`（`Safe`）重跑补齐结果，后续 `ls` 正常实时执行，最终 `store()` 落盘且 `.codemode-replay/` 暂存文件被自动删除。
- 若飞行中崩溃的子调用是 `bash` 或 `write`（`Never`）：重放时该子调用**绝不二次执行**，VM 收到明确的中断异常。
- 若篡改暂存账本或模拟非确定性分叉，立即触发 `ReplayDivergence` 错误且不向宿主发出任何分叉后的工具调用。
