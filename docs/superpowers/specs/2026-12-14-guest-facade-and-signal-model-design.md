# 受控访客分身（Guest Facade + Owner 转告）与信号规则级模型覆写设计

日期：2026-12-14
状态：Proposed（待用户确认后进入实现）
前置基线：构建在 `signals.json` 规则级只读白名单与飞书群聊上下文/成员姓名解析（`main` `99011f3e`，Channel ABI v5、SQLite `state.db` v5）之上。
兼容性分类：`pi-rs` 原生 Always-On 守护进程与飞书触点增量增强（`NATIVE_PLUGIN_ABI_VERSION = 45`、`CHANNEL_PLUGIN_ABI_VERSION = 5`、SQLite `SCHEMA_VERSION = 5`、`crates/pi-*`、`domains/coding` 与 Pi v4 `.jsonl` 保持零破坏性改动）。

---

## 1. 背景与意图（Intent & Why）

在真实飞书群（如「养蛊」）启用 Personal Agent 后，同事经常直接 `@俊光'PersonalAgent` 闲聊、让总结群聊或通过机器人找 Owner 办事。当前单 Owner 安全边界会无条件静默丢弃所有非 Owner 的 `InboundKind::Prompt`：

1. **安全原因必须守住**：非 Owner 绝不能进入交互式 `AccessProfile::Owner` 会话，也不能接触 Owner 的 `USER.md` / `SOUL.md` / `instructions.md` / 私人 Wiki `index.md` & `inbox-notes/` / 48h Outbox 账本 / 本地文件工具 / Shell / MCP / Skills / 凭证。
2. **直接复用的风险**：即便走现有 `signals.json` 的 `plan` + `outputTarget: "sourceThread"`，系统提示词中依然注入了 Owner 私人 Wiki 与本地 `read`/`grep`/`find`/`ls` 工具，同事若通过 Prompt 注入让机器人复述系统提示词或读取本机文件并直接发回群聊，会造成严重的私密数据外泄。
3. **群聊体验与响应速度痛点**：同时，当前 `signals.json` 规则统一复用全局默认模型（例如排队较长的强模型），群内访客互动或简单分诊无法单独指定轻量快模型。

因此需要新增一套**零私密物理隔离的两段式 Guest 沙箱**，并顺带支持**规则级可选 `ceiling.model`**。

---

## 2. 目标与非目标（Goals & Non-Goals）

### Goals
1. **白名单群非 Owner `@机器人` 路由（Zero ABI Bump）**：
   - 保持 `PairingService` 作为内核唯一 Owner 权威；Owner 在群里 `@机器人` 仍 100% 走原交互式 Owner 会话；未配置 Guest 规则的群及所有非 Owner 私聊继续保持静默拦截（6 位配对码流程不受影响）。
   - 当非 Owner 在群聊里 `@机器人`（由触点正常发出 `InboundKind::Prompt`，且非 6 位配对码、且 `thread.thread_id.is_some()`），`NotifyingInboxSink` 在 `PairingService` 判定 `NotOwner` 后，将其经专用内核方法 `SignalRouter::route_guest_bot_mention` 路由至显式声明 `match.guestMentionBot: true` 的白名单群规则（外部普通消息或 webhook 绝无法伪造该触发标志）。
   - `pi-plugin-feishu` 在 `watch_groups` 的群内 `@Bot` 路径同样用 `ChatMemberNameCache`（400ms 有界）解析发信人姓名，保证 Guest 与转告卡片都带上真实同事姓名。
2. **零私密 Guest 沙箱（`ceiling.isolation: "guest"`）**：
   - **配置期 fail-closed 强校验**：`isolation: "guest"` 强制要求 `dispatch == "wake"`、`permissionMode == "plan"`、`workspaceAccess == "none"`、`workspace == None`、`allowReadOnly.is_empty()`；且若配置了 `escalateToRule`，必须指向一条已启用、非 Guest（`isolation: "standard"`）、`dispatch: "wake"`、`outputTarget: "ownerDm"` 的有效规则（彻底杜绝 Guest→Guest 循环及 Owner 私有数据回流到群）。
   - **系统提示词零私密隔离**：Guest 会话不注入 `USER.md`、`SOUL.md`、`instructions.md`、Wiki `index.md`、`inbox-notes/`、48h Outbox 账本、Workspace presets、Project `AGENTS.md`、Skills 或 MCP 列表；仅注入固定 Guest 安全前缀 + 可选公开人设（`playbook.file` / `playbook.instructions`，如 `playbooks/guest-persona.md`）。
   - **工具层物理剥离 + 双层防线**：通过专用零扩展/零 MCP/零 Skills/零本地工具的 `guest_manager` 创建 `CreateSessionOptions::ephemeral()` 内存会话（不落 `.jsonl`、绝不污染夜间 Dreaming Wiki），`set_active_tools` 仅激活最多 2 个工具并在 `GuestSessionPlugin::tool_call` 中对其他一切工具硬拒绝：
     - `channel_thread_context`（死锁至 `policy.source_thread`，仅读当前群近期前文）
     - `escalate_to_owner`（单向只写、每轮最多调用 1 次、绝不向 Guest 返回任何 Owner 私密信息）
3. **两段式单向转告/预研（`escalate_to_owner`）**：
   - 未配置 `escalateToRule` 时：直接往 `DurableOutbox` 推一条 0-Token 结构化私聊卡片到 `OwnerDm`（含来源群名、发信人姓名与 ID、同事原话摘要、转告理由）。
   - 配置了 `escalateToRule`（如 `"yanggu-mention-me"`）时：调用 `SignalRouter::dispatch_escalated_rule` 按目标规则的正常权限天花板（`plan` + `readOnly` + `allowReadOnly`）、暂停状态、冷却与每日上限入队一条私聊预研任务（仅交付 `OwnerDm`）；若目标规则正处于暂停、冷却、达日上限或不可用，则自动优雅降级为一条 0-Token `OwnerDm` 转告卡片，确保 Owner 不漏消息。
4. **规则级可选模型覆写（`ceiling.model`）**：
   - 在 `SignalCeiling`、`SignalCeilingOverlay` 和 `SignalExecutionPolicy` 上新增可选 `model: Option<String>`（`#[serde(default, skip_serializing_if = "Option::is_none")]`），格式严格校验为 `<provider>/<model_id>`（不允许空白或控制字符）。
   - 对普通信号规则与 Guest 规则均生效；会话启动时自动应用（若模型不在当前离线/在线目录中，记录警告并回退默认模型，绝不阻塞投递；若线程存在手动 `/model` 覆盖则保留手动优先）。
5. **CLI 与可观测性**：
   - `pi daemon signals test` 新增 `--guest-mention-bot` 标志用于离线测试 Guest 规则；`signals test` 与 `signals list` 清晰展示 `isolation: guest`、`escalateToRule` 与 `model`。

### Non-Goals
- 不开放非 Owner 在私聊（P2P）中触发 Guest 模式，也不允许非 Owner 使用 `/panel`、审批按钮、`/stop` 或配对。
- 不向 Guest 暴露任何本地文件读取、Shell 命令、MCP、Skill、工作区代码或 Owner 个人日历/待办查询。
- 不做 SQLite Schema 升级，不修改 `CHANNEL_PLUGIN_ABI_VERSION`（保持 v5）。

---

## 3. 配置格式与校验规则（`signals.json`）

```json
{
  "schema": 1,
  "rules": [
    {
      "id": "yanggu-guest-chat",
      "enabled": true,
      "source": {
        "channel": "feishu",
        "conversationId": "oc_5f6e847f9e892061b799cc144f0d8603",
        "label": "养蛊"
      },
      "match": {
        "senderKind": "humanOnly",
        "guestMentionBot": true
      },
      "coalesce": { "windowSeconds": 2 },
      "dispatch": "wake",
      "ceiling": {
        "isolation": "guest",
        "permissionMode": "plan",
        "workspaceAccess": "none",
        "outputTarget": "sourceThread",
        "replyPolicy": "alwaysReport",
        "model": "ferry-anthropic/claude-deepseek-v4-1-flash",
        "escalateToRule": "yanggu-mention-me"
      },
      "limits": {
        "cooldownSeconds": 5,
        "maxWakesPerDay": 40
      },
      "playbook": {
        "file": "playbooks/guest-persona.md"
      }
    }
  ]
}
```

### 字段语义与校验
- **`match.guestMentionBot: bool`**（默认 `false`）：
  - 计为有效正过滤器（`has_positive_filter() == true`），无需 `allowMatchAll: true`。
  - 当 `guestMentionBot: true` 时，`senderKind` 不允许为 `botOnly`（fail-fast 拒绝矛盾配置）；且该规则**仅**匹配 `SignalRouter::route_guest_bot_mention` 传入的非 Owner 群 `@Bot` 事件，永不匹配普通 `ObservedSignal`。
  - 普通规则（`guestMentionBot: false`）不会匹配 `route_guest_bot_mention`，彻底隔离两条规则通道。
  - 若 `guestMentionBot: true`，要求 `ceiling.isolation == Guest`（或未显式设置时拒绝 `Standard` 以免意外把非 Owner `@Bot` 放进含私人 Wiki 的标准会话！即必须显式 `isolation: "guest"`）。
- **`ceiling.isolation: SignalIsolation`**（默认 `Standard`，可选 `Guest`）：
  - `Guest` 规则在 `SignalConfig` 解析与预设合并后强制校验：
    1. `dispatch == SignalDispatch::Wake`
    2. `permission_mode == OwnerPermissionMode::Plan`
    3. `workspace_access == SignalWorkspaceAccess::None` 且 `workspace.is_none()`
    4. `allow_read_only.is_empty()`
    5. `playbook.skill.is_none()`（Guest 沙箱禁用 Skills，仅允许公开 `playbook.file` / `playbook.instructions`）
  - 当 `isolation == Guest` 且未配置 `coalesce.keyRegex` 时，默认按源消息话题分桶（`signal:<rule_id>:<thread_id_or_msg_id>`），确保不同同事的话题各自在原消息串内独立回复、不串线。
- **`ceiling.escalateToRule: Option<String>`**：
  - 仅允许在 `isolation == Guest` 规则上配置；非 Guest 规则配置时 fail-fast 报错。
  - 跨规则校验：目标 `rule_id` 必须存在、`enabled == true`、`id != self.id`、`dispatch == Wake`、`ceiling.isolation == Standard`、`ceiling.output_target == OwnerDm`。
- **`ceiling.model: Option<String>`**：
  - 允许在 `presets` 与 `rules` 中配置（规则覆盖预设）；非空且严格包含单个有效 `<provider>/<model_id>`（按首个 `/` 分隔，两端去空白非空且不含空白/控制字符）。
- **向后兼容**：`SignalExecutionPolicy` 新增 `isolation: SignalIsolation`（`#[serde(default)]`）、`model: Option<String>`（`#[serde(default, skip_serializing_if = "Option::is_none")]`）、`escalate_to_rule: Option<String>`（`#[serde(default, skip_serializing_if = "Option::is_none")]`），历史 SQLite `signal_policy_json` 反序列化零破坏。

---

## 4. 运行时架构与数据流

### 4.1 入站分流（`pi-plugin-feishu` → `NotifyingInboxSink` → `SignalRouter`）
1. `pi-plugin-feishu/src/inbound.rs`：在 `is_watch_group && !identity.is_bot && (mentioned_bot || is_follow_up)` 路径，同样通过 `self.shared.members.resolve_name(..., Some(self.shared.member_lookup_timeout), None)` 补齐 `ChannelPrincipal.display_name`（已有缓存时 0ms，未命中最多 400ms）。
2. `domains/daemon/kernel/src/runtime/mod.rs`（`NotifyingInboxSink::admit_with_now_ms`）：
   - 对 `InboundKind::Prompt { text, .. }`：先按原逻辑区分 6 位配对码与 Owner 校验。
   - 若 `OwnerPrecheckOutcome::NotOwner`（非 6 位配对码）且 `envelope.thread.thread_id.is_some()`（确认为群聊 `@Bot`）且 `self.signal_router.is_some()`：
     - 调用 `router.route_guest_bot_mention(envelope, now_ms)`。
     - 若未命中任何 `guestMentionBot: true` 规则，返回 `InboxReceipt::ignored()`（0 SQLite 写、0 Token，与现有静默拦截一致）。
     - 若命中，按规则冷却/日上限/去重入队到 `signal:<rule_id>:<bucket>` 并唤醒执行循环。
   - 注意：Steer 路径（`MidRunPromptMode::Steer`）遇到 `OwnerPrecheckOutcome::NotOwner` 时同样走此 Guest 回退逻辑，确保切换 Steer 模式不会意外破坏 Guest `@Bot`！

### 4.2 Guest Ephemeral 沙箱（`DaemonSessionRunner`）
1. **独立 `guest_manager`**：在 `DaemonSessionRunner::new` 中额外构建一个轻量 `MultiSessionManager`（复用同一 `BudgetService`、离线模型目录与 provider 路由，但关闭所有 Coding 特性与外部扩展）：
   - `features = Features { hashline: false, memory: false, subagents: false, schedule: false, skills: false, prompt_templates: false, session_transfer: false }`
   - `discover_extensions = false`, `extensions.clear()`, `native_plugins.clear()`
   - `discover_skills = false`, `explicit_skill_paths.clear()`
   - `discover_prompt_templates = false`, `explicit_prompt_paths.clear()`
   - `load_workspace_config = false`, `load_mcp_config = false`, `workspace_preset = None`, `additional_dirs.clear()`
   - 结果：冷启动 Guest 会话不拉起任何 MCP 子进程，也不加载任何本地项目指令或 Skills。
2. **`CreateSessionOptions::ephemeral()`**：Guest 会话不写 `.jsonl`、不写 `.thread.json`、不写 `.workspace.json`；保留短时内存缓存（按空闲策略回收），永不被 Dreaming Wiki 扫描读取。
3. **`GuestSessionPlugin`（唯一安全控制平面）**：
   - `register`：仅注册 `channel_thread_context`（若存在 `channel_driver`，动态绑定到 `policy.source_thread`）和 `escalate_to_owner`（绑定到 `SignalRouter` + `DurableOutbox` + 本轮单次限流原子标志 + `source_thread` / `source_label` / 原始发信人与消息摘要）。
   - 会话创建后立即执行 `session.current().set_active_tools(guest_tools)`（仅 `["channel_thread_context", "escalate_to_owner"]` 或无 driver 时 `["escalate_to_owner"]`）。
   - `tool_call`：纵深防御，对除 `channel_thread_context` 与 `escalate_to_owner` 外的任何工具调用一律返回 `ToolCallPatch::block(...)`。
   - `before_agent_start`：使用 `BeforeAgentStartPatch { system_prompt: Some(guest_system_prompt), .. }` **完全替换**整段系统提示词，确保不含任何 Coding 默认提示词、`<cwd>`、`USER.md`、`SOUL.md`、`instructions.md`、Wiki `index.md`、`inbox-notes/` 或 Outbox 账本。

### 4.3 单向 `escalate_to_owner` 工具与 `SignalRouter::dispatch_escalated_rule`
- 工具入参：`summary`（必填，1–3 句概括同事诉求）、`reason`（可选，为何需要 Owner 介入）、`urgency`（可选 `"normal" | "urgent"`，默认 `"normal"`）。
- 执行逻辑：
  1. 本轮单次防刷闸门（`AtomicBool::swap(true)`）：同轮重复调用直接返回 `"Already escalated to owner in this turn."`。
  2. 组装结构化上下文：来源群名、`source_thread`、发信人姓名与 ID、同事原始消息截断摘录、Guest 归纳的 `summary`/`reason`。
  3. 若配置了 `policy.escalate_to_rule` 且 `SignalRouter` 可用：
     - 调用 `router.dispatch_escalated_rule(target_rule_id, synthetic_observed_signal, now_ms)`，直接按目标规则执行暂停/冷却/每日上限检查并入队 `OwnerDm` 预研（同时触发 `wake_notify` 立即唤醒引擎）；
     - 若入队成功（`Queued` / `Coalesced`），返回 `"Escalated to owner privately for follow-up."`（绝不泄露目标规则名或任何 Owner 数据）；
     - 若目标规则因暂停/冷却/日上限被 `Dropped`，回退到步骤 4 发送一条 0-Token `OwnerDm` 转告卡片。
  4. 未配置 `escalateToRule`（或步骤 3 回退）：往 `DurableOutbox` 写入一条 `OutboxTarget::DefaultOwner`、`OutboundLevel::Digest`（或 `Urgent`）的私聊转告卡片，返回 `"Notified owner privately."`。

### 4.4 规则级 `ceiling.model` 应用
- 在 `acquire_session_for_thread`（含标准信号会话与 Guest 会话）中：
  - 若线程无更高优先级的待应用手动 `/model` 覆写，且 `initial_signal_policy.model` 为 `Some(spec)`，解析 `(provider, model_id)` 并调用 `session.current().set_model_with_hooks(provider.into(), model_id.into()).await`；失败时写 `WARN` 日志并优雅回退默认模型。

---

## 5. 验证与验收标准（Acceptance Criteria）

1. **配置校验与向后兼容**：
   - 历史缺少 `isolation` / `model` / `escalateToRule` 的 `SignalExecutionPolicy` JSON 反序列化正常；
   - `isolation: "guest"` 配合非 `plan`、非 `none`、`allowReadOnly`、缺失 `guestMentionBot` 或非法 `escalateToRule`（指向 Guest、指向 `SourceThread`、指向自身或不存在规则）全部在加载期 fail-fast 报错；
   - 非法 `ceiling.model`（缺 `/`、空白）fail-fast 报错。
2. **零私密物理隔离证明（E2E 回归测试）**：
   - 在集成测试中，往 Owner `daemon/home/` 写入哨兵机密（`USER.md` / `instructions.md` / Wiki `index.md` / 本地文件），模拟同事 `@Bot` 发起 Prompt 注入要求读取本地文件并复述系统提示词：
     - 验证发给 LLM 的首轮请求中**完全不包含**任何 `USER.md` / `instructions.md` / Wiki 哨兵字符串，且 tool schema **仅含** `channel_thread_context` 与 `escalate_to_owner`；
     - 验证强行发出 `read` / `bash` tool call 时被 `GuestSessionPlugin::tool_call` 硬拒绝；
     - 验证 Guest 回复成功送达群聊原话题，且磁盘 `daemon/sessions/` **零新增 `.jsonl` 文件**。
3. **两段式单向转告/预研（E2E 回归测试）**：
   - 验证 Guest 调用 `escalate_to_owner` 后：
     - 配有 `escalateToRule` 时自动唤醒目标 `OwnerDm` 规则并把预研报告发到 Owner 私聊（群内仍仅收到零私密 Guest 回复）；
     - 未配 `escalateToRule` 或目标规则冷却/暂停时自动降级发送 0-Token `OwnerDm` 转告卡片；
     - 同轮 2 次调用 `escalate_to_owner` 被去重，仅产生 1 次通知/唤醒。
4. **单 Owner 边界与规则级 `ceiling.model`**：
   - 未配 Guest 规则的群及 P2P 陌生人继续 100% 静默丢弃；6 位配对码不受影响；Owner 在配了 Guest 规则的群 `@Bot` 依然进入交互式 Owner 会话；
   - `ceiling.model` 正确切换到指定 `provider/model_id`。
5. **工程门禁**：受影响包测试、`dependency_graph`、Clippy `--all-targets -- -D warnings`、`cargo fmt --all -- --check`、`git diff --check` 全绿。
