# Signal 规则级只读白名单与飞书群聊上下文/发信人姓名增强设计

日期：2026-12-14  
状态：Approved（用户已确认方案 A 细化设计）  
前置基线：构建在 Project B（[2026-12-12-proactive-signal-router-design.md](2026-12-12-proactive-signal-router-design.md)，Channel ABI v5、SQLite `state.db` v5、`SignalRouter` 与飞书纯 WS `watch_groups`）之上。  
兼容性分类：`pi-rs` 原生 Always-On 守护进程与飞书触点插件增量增强（`NATIVE_PLUGIN_ABI_VERSION = 45`、`CHANNEL_PLUGIN_ABI_VERSION = 5`、SQLite `SCHEMA_VERSION = 5`、`crates/pi-*`、`domains/coding` 与 Pi v4 `.jsonl` 保持零改动）。

---

## 1. 背景与意图（Intent & Why）

在真实飞书群（`@陈俊光` 个人协同场景）实战验证 Project B 时，暴露出三处直接制约 Personal Agent 可用性的具体缺口：

1. **外部只读查询被一刀切拦截**：信号唤醒为了防止私聊宽规则外泄，强制屏蔽全局 `settings.json` 的 `permissions.allow`，且 `signals.json` 仅支持 `extraDeny`/`extraAsk`。结果在 `plan` 模式下，像 `lark-cli calendar +agenda`（查日程）、`lark-cli task +get-my-tasks`（查待办）、`bytedcli` 只读查询等无副作用外部 CLI 一律被硬拒绝；即使切到 `default`/`auto`，每次查询仍会暂停并弹私聊审批卡。
2. **普通群顶层消息无法回溯群聊前文**：`pi-plugin-feishu/src/thread_context.rs` 虽然已经一次拉取了 50 条同群消息，但当非话题群顶层发言触发信号（`thread_id = om_<message_id>`）时，过滤逻辑仅保留 `message_id == root_filter || root_id == root_filter || parent_id == root_filter`，把其余 49 条背景聊天全部丢弃，导致 `channel_thread_context` 永远只返回触发消息本身 1 条。
3. **发信人缺少显示名**：`wakeup_prompt.rs`（`<untrusted_signal sender="...">`）与 `ChannelThreadContextTool` 均已支持渲染 `ChannelPrincipal.display_name`，但 `pi-plugin-feishu` 目前仅填充了裸 `open_id`（`ou_xxx`），模型分不清问话人身份，回复被迫过度保守。

本设计的目标是在**不升任何 ABI、不改 SQLite Schema、不削弱既有安全红线**的前提下，一次补齐这三项实战能力。

---

## 2. 目标、非目标与反目标（Goals, Non-Goals & Anti-Goals）

### Goals
- **`signals.json` 规则级只读白名单（`ceiling.allowReadOnly`）**：
  - 在 `SignalCeiling`、`SignalCeilingOverlay`（含 `presets` 复用，规则与 preset 取并集）及 `SignalExecutionPolicy` 新增可选字段 `allowReadOnly: Vec<String>`（`#[serde(default, skip_serializing_if = "Vec::is_empty")]`，兼容旧持久化 JSON）。
  - 加载期 fail-fast 严格校验：复用 `PermissionRule` 语法，仅允许具体前缀的 `Bash(...)`、只读文件规则（`Read`/`Grep`/`Find`/`Ls`）或具体外部/MCP 工具；直接拒载写/高危内置工具、宽通配（`*`、`mcp__*`、`Bash`、`Bash(*)`）、含复合 Shell 符号/重定向的模式及通用 Shell 解释器（`sh`/`bash`/`zsh`/`dash`/`fish`/`env`/`exec`/`eval`/`xargs`）。
  - 运行期严格位于宪章文件保护、全局 `deny`、规则 `extraDeny`/`extraAsk`、非 Worktree 写围栏、`wiki_note_save` 禁写、全局 `ask` 以及内置高危护栏（`detect_builtin_high_risk`）**之后**，以 `RuleMatchMode::Allow`（fail-closed 拦截复合操作符、`$(...)` 与非 `/dev/null` 重定向）匹配，并在 `plan`/`default`/`auto` 模式下均生效；全局 `settings.json` `permissions.allow` 仍保持隔离不透传。
  - 在信号唤醒提示词（`wakeup_prompt.rs`）与 `pi daemon signals test` / `list` 中清晰展示生效的 `allowReadOnly`。
- **飞书普通群顶层消息前文回溯（`thread_context.rs`）**：
  - 保持现有单次 `GET /open-apis/im/v1/messages?container_id_type=chat&page_size=50` 请求不变（零额外接口与权限）。
  - 当 `thread_id` 为 `om_...` 且按楼内过滤仅命中唯一一条独立顶层消息（`message_id == root_filter && root_id.is_none() && parent_id.is_none()`）时，自动回退从同一批群历史中返回该消息及之前最多 `limit` 条按时间正序排列的群消息；真正的多条回复楼与 `omt_*` 话题楼保持楼内精确过滤不变。
- **飞书发信人姓名缓存与填充（`pi-plugin-feishu`）**：
  - 新增轻量内存 `ChatMemberNameCache`（按 `chat_id` 缓存，10 分钟 TTL、最多 64 群），同时被动收集消息/历史中的 `mentions[].id.open_id -> name` 并按需拉取 `GET /open-apis/im/v1/chats/:chat_id/members?member_id_type=open_id&page_size=100`（最多 2 页）。
  - `inbound.rs` WS 路径读取缓存（未命中时加 `400ms` 超时保护 3s ACK）；`thread_context.rs` 路径补齐历史消息说话人姓名；缺失群成员权限（`403`/`99991671`/`99991672`/`99991679`）时负缓存并平滑降级回 `ou_xxx`。
- **文档与本机实战切换**：同步更新 `docs/architecture.md`、`apps/pi-cli/README.md`，并在本机重编安装后将 `test-group-mention-me` 切回 `plan` + `allowReadOnly` 验证。

### Non-Goals
- 不升级 `NATIVE_PLUGIN_ABI_VERSION`（保持 `45`）、`CHANNEL_PLUGIN_ABI_VERSION`（保持 `5`）或 SQLite `SCHEMA_VERSION`（保持 `5`）。
- 不把全局 `settings.json` 的 `permissions.allow` 透传给信号唤醒，也不在信号唤醒中开放 `DaemonLlmRiskClassifier` 自动放行任意 `bash`。
- 不新增 `mentionedIds` / `excludeSenderIds` 匹配字段，也不新增定时任务自动写 Wiki（留待后续按需演进）。

### Anti-Goals（红线）
- **绝不允许 `allowReadOnly` 绕过宪章文件保护（`instructions.md`/`signals.json`/`playbooks/**`/`wiki-store`）、`deny`/`ask`、高危护栏（`rm -rf`/`git push`/凭据路径）或非 Worktree 写围栏**。
- **绝不允许 `Bash(lark-cli calendar +agenda *)` 匹配拼接了 `&&`/`|`/`;`/`$(...)` 或输出重定向的注入命令**。
- **绝不允许成员姓名查询阻塞飞书 3 秒 WS ACK，或在无群成员读权限时导致入站消息或 `channel_thread_context` 报错失败**。

---

## 3. 架构约束（Constraints）

1. 严格维持 `AGENTS.md` 与 `crates/pi/tests/dependency_graph.rs` 依赖边界：`pi-daemon-kernel` 零 `pi-coding`/`pi-plugin-feishu` 依赖；`pi-plugin-feishu` 生产依赖保持仅依赖 `pi-plugin`。
2. `SignalCeiling`、`SignalCeilingOverlay` 与 `SignalExecutionPolicy` 新增字段全部带 `#[serde(default, skip_serializing_if = "Vec::is_empty")]`，保证已落盘在 SQLite `inbox_events` / `pending_approvals` 中的既有 JSON 记录 100% 反序列化兼容。
3. 飞书成员姓名缓存只存于内存（不落盘、不写日志中的敏感信息），且对失败/缺权限做有界 TTL 负缓存避免重复打飞书限流。

---

## 4. 方案比选（Approaches Considered）

| 方案 | 核心做法 | 优势 | 取舍 |
| --- | --- | --- | --- |
| **方案 A（已选定）：规则级只读白名单 + 飞书群前文回退与成员名缓存 + 剧本升级** | 在 `signals.json` 新增严格校验的 `ceiling.allowReadOnly`；在 `pi-plugin-feishu` 复用既有 50 条群历史做单条顶层消息回退并增加带负缓存的 `ChatMemberNameCache` | 零 ABI/SQLite 破坏；`plan` 模式下即可安全免审批查询日历/待办/内部 CLI；一次性解决权限、群前文与发信人姓名三个真机痛点 | 需要改动 `pi-daemon-kernel`、`pi-daemon`、`pi-plugin-feishu` 与 `pi-cli` 并重编本地 `pi` |
| **方案 B：零代码改用 `default`/`auto` 审批流** | 不改 Rust 代码，规则切 `default`/`auto` 并靠私聊审批卡逐次放行 `lark-cli` | 零代码改动即可试用 | 每次只读查日历/待办都要手动点审批；群前文和发信人姓名仍缺失 |
| **方案 C：信号唤醒开放 `DaemonLlmRiskClassifier` 动态放行 `bash`** | 让便宜模型临时判断外部信号触发的 `bash` 是否只读 | 无需配置命令前缀 | 面对外部群 Prompt 注入，非确定性 LLM 放行 Shell 的安全保证显著弱于确定性前缀白名单，且增加额外调用延迟 |

---

## 5. 关键设计决策（Decided How）

1. **`allowReadOnly` 验证与求值顺序**：
   - `SignalCeiling` / `SignalCeilingOverlay` / `SignalExecutionPolicy` 增加 `pub allow_read_only: Vec<String>`（JSON 字段 `allowReadOnly`）。
   - 加载期校验 `validate_signal_allow_readonly_rules`：解析为 `PermissionRule`，禁止写/特权内置工具、宽通配、无前缀 `Bash`/`PowerShell`、带未引号复合运算符/命令替换/非 `/dev/null` 重定向的模式，以及通用 Shell 解释器首词（`sh`/`bash`/`zsh`/`dash`/`fish`/`pwsh`/`powershell`/`cmd`/`env`/`exec`/`eval`/`xargs`）。
   - `UnattendedPolicy::evaluate` 在 Step 6（`detect_builtin_high_risk`）之后、Step 7（`Plan`/模式回退）之前新增 **Step 6b**：当 `self.signal_policy` 存在且 `sig.allow_read_only` 以 `RuleMatchMode::Allow` 命中 `(tool, canonical_args)` 时直接返回 `PolicyDecision::Allow`（同时在 `Plan` 模式下同样放行，但绝不放行任何写文件工具或高危命令）。
2. **飞书普通群顶层消息前文回退**：
   - `fetch_thread_context_with_members` 在 `filter_root_id = Some(root_filter)`（非 `omt_`）分支中，同步维护未按 `root_id` 过滤的同群有效消息流（`ByCreateTimeDesc` 顺序）；
   - 当找到 `root_filter` 且 `root_id.is_none() && parent_id.is_none()` 时，记录其锚点位置；若循环结束时楼内匹配 `collected.len() == 1` 且该唯一项即此独立顶层锚点，则从锚点起向旧方向截取最多 `limit` 条群消息并反转为时间正序返回；若扫描到锚点后已累积足够 `limit` 条锚点及更早消息且尚未发现任何回复（`ByCreateTimeDesc` 下更早页不可能存在对锚点的回复），提前终止翻页减少无效 API 请求。
3. **飞书群成员姓名缓存（`ChatMemberNameCache`）**：
   - 位于 `domains/daemon/plugins/channels/pi-plugin-feishu/src/members.rs`，由 `FeishuChannelPlugin` 创建并共享给 `FeishuInboundRouter` 与 `thread_context`。
   - 缓存结构：每 `chat_id` 记录 `names: HashMap<String, String>`、`fetched_at: Option<Instant>`、`permission_denied_until: Option<Instant>`，TTL 10 分钟，容量上限 64 群（LRU/FIFO 淘汰）。
   - `record_mentions(&self, chat_id, mentions)` 零开销写入被动观测到的 `open_id -> name`；未命中时调用 `GET /open-apis/im/v1/chats/:chat_id/members?member_id_type=open_id&page_size=100`（最多 2 页）；遇到 `403` / `99991671` / `99991672` / `99991679` 设置负缓存 10 分钟并静默返回 `None`。
   - `inbound.rs` 对 `ObservedSignal` 仅在缓存未命中时以 `400ms` 超时尝试补齐，超期直接回退裸 `open_id` 绝不影响 3s ACK。

---

## 6. 留给实施阶段决定的细节（Left to the Builder）

- `ChatMemberNameCache` 内部锁与淘汰队列的具体实现细节及单元测试可注入 TTL/超时辅助；
- `pi daemon signals list` / `test` 中展示 `allowReadOnly` 摘要时的终端缩进与排版细节；
- `allowReadOnly` 中 MCP 工具前缀校验的具体辅助函数拆分方式（只要满足禁止 `*` 和 `mcp__*`、放行 `mcp__<concrete_server>__*`）。

---

## 7. 验收标准（Acceptance Criteria）

1. **AC #1（`signals.json` `allowReadOnly` 校验与合并）**：
   - `preset` 与 `rule` 的 `allowReadOnly` 正确取并集且保留去重顺序；
   - `Write`、`Edit`、`Codemode`、`Schedule`、`OutboxSend`、`WikiNoteSave`、`*`、`mcp__*`、`Bash`、`Bash(*)`、`Bash(sh *)`、`Bash(lark-cli calendar +agenda * && id)` 均在 `signals.json` 加载期被 fail-fast 拒绝；
   - 旧版不含 `allowReadOnly` 字段的 `SignalExecutionPolicy` JSON 可无缝反序列化。
2. **AC #2（运行期权限优先级与防绕过）**：
   - `plan` + `allowReadOnly: ["Bash(lark-cli calendar +agenda *)"]` 规则下，`lark-cli calendar +agenda --days 1` 自动放行；`lark-cli calendar +create`、`lark-cli calendar +agenda && whoami`、`lark-cli calendar +agenda $(cat ~/.ssh/id_rsa)`、`lark-cli calendar +agenda > /tmp/x`、以及携带 `.env`/`~/.ssh` 的高危命令均被拦截；
   - 规则同时配 `extraDeny` / `extraAsk` 或命中全局 `permissions.deny` / `ask` 时，限制规则始终优先于 `allowReadOnly`；全局 `settings.json` `permissions.allow` 仍对信号唤醒无效。
3. **AC #3（飞书普通群前文回退与楼内隔离）**：
   - 普通群独立顶层消息（无回复）调用 `fetch_thread_context(limit = 5)` 返回该消息及之前最多 5 条同群消息（按时间正序），且不再多翻无效历史页；
   - 带多条回复的 `om_*` 线程与 `omt_*` 话题群仍严格只返回楼内消息；
   - 锚点消息不存在时返回空列表而非误返回无关消息。
4. **AC #4（飞书发信人姓名缓存与降级）**：
   - Mock 飞书群成员接口返回 `ou_alice -> 爱丽丝` 时，`ObservedSignal.sender.display_name` 与 `ThreadContextMessage.sender.display_name` 均正确填充 `"爱丽丝"`（且后续同群消息命中缓存 0 额外请求）；
   - 当群成员接口返回 `403`/`99991672` 或超时超过 400ms 时，平滑降级为 `display_name = None`（保留 `ou_xxx`），WS ACK 与 `channel_thread_context` 均成功且后续请求命中负缓存不再重复触发报错。
5. **AC #5（端到端、CLI 与文档门禁）**：
   - `domains/daemon/tests/daemon_signals.rs`、`pi-plugin-feishu` Mock E2E、`pi daemon signals test/list` 测试全绿；
   - `docs/architecture.md`、`apps/pi-cli/README.md` 同步更新；`cargo fmt --all -- --check`、受影响包测试与 Clippy、以及 `git diff --check` 全绿。
