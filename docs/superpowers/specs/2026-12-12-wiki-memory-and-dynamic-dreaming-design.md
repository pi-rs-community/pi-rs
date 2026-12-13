# `pi-rs` 统一只读 Wiki 记忆库与动态工作流 Dreaming 架构设计（Project C / Phase 3C）

日期：2026-12-12
状态：Approved（已通过独立 Builder Check 并获用户批准）
前置依赖：本设计构建在 Project A（Channel ABI v4、SQLite v4、脱敏日志与 `/panel`）与 Project B（Channel ABI v5、SQLite v5、主动信号路由）基线之上；批准后合入仓库 `docs/superpowers/specs/2026-12-12-wiki-memory-and-dynamic-dreaming-design.md`。
兼容性分类：`pi-rs` 原生记忆插件与常驻离线巩固演进（`legacy/pi` 无持久记忆与 Dreaming 机制；`NATIVE_PLUGIN_ABI_VERSION = 45`、`CHANNEL_PLUGIN_ABI_VERSION = 5`、SQLite `SCHEMA_VERSION = 5`、`crates/pi-core`、`crates/pi-agent`、`crates/pi-session` 与 Pi v4 `.jsonl` 保持零改动；原有 `pi-plugin-memory-hermes` 100% 向后兼容）。

---

## 1. 背景与意图（Intent & Why）

当前 `pi-rs` 存在两套彼此割裂的记忆系统与一处明显的 Dreaming 演进瓶颈：

1. **终端与常驻分身记忆割裂**：
   - 本地交互式终端 `pi` 使用 `pi-plugin-memory-hermes`（`<agent_dir>/pi-hermes-memory/{MEMORY.md, USER.md}`）；
   - `pi-daemon` 关闭了 `memory-hermes`，改用 `<agent_dir>/daemon/home/{instructions.md, index.md, notes/}`，且其后台 Dreaming 仅扫描 `daemon/sessions/*.jsonl`。结果用户在终端排障踩过的坑，常驻分身在飞书值守时一无所知；反之亦然。
2. **当前单回合原地 Dreaming 难以承载高频多会话并存在安全/损坏风险**：
   - 现有 `domains/daemon/src/host/dreaming_runner.rs` 靠 Rust 将所有增量 `.jsonl` 硬压成 ≤ 24 KB 摘录后塞进单回合 `dreaming.jsonl`，直接**原地改写** `daemon/home/{index.md, notes/}`；
   - 一旦接入 Project B（飞书告警群主动值守）或同时纳入终端会话，24 KB 全局摘录很快截断丢弃有效上下文；
   - 现有 `dream_allowed_tools` 仍放行了 `bash`/`powershell`，存在通过历史日志/工具输出进行间接 Prompt 注入执行 Shell 的风险面；
   - 原地写盘缺乏 Staging 隔离、确定性门禁校验与快照回滚，中途失败或写坏时无保护网。

Anthropic 官方 Cookbook **《Dreaming with a dynamic workflow》**（`CMA_dreaming_with_a_dynamic_workflow.ipynb`）和 **《The components of agent memory》** 给出了一套经工程验证的解法：
- **编排归确定性代码，理解归隔离语义角色**：Lead 编排器绝不直接读取原始日志；由并行 **`transcript-analyzer`** 逐条完整分析单个会话提取结构化候选知识，再由单个 **`memory-organizer`** 做全局去重、冲突裁决、相对日期归一化、死链清理与精简索引重构；
- **非破坏式 Staging + 只读挂载**：所有整理动作在隔离 Staging 副本内完成，通过校验（或人工审核）后原子发布为不可变新版本；在线会话默认以**只读挂载**消费整理后的 Wiki，彻底消灭在线写与后台整理的并发冲突。

本设计（Project C）在严格遵守 `pi-rs` 依赖边界与插件架构的前提下，落地共享插件 **`pi-plugin-memory`**，把这套动态工作流 Dreaming 统一服务于本地终端 `pi` 与 `pi-daemon`（同时保持可配置与存量 `hermes` 零破坏）。

---

## 2. 目标、非目标与反目标（Goals, Non-Goals & Anti-Goals）

### Goals
- **独立领域中立插件 `plugins/features/pi-plugin-memory`**：
  - 同时被 `domains/coding`（交互式终端 `pi`）与 `domains/daemon`（常驻分身）向内依赖，零环、零 `pi-daemon` 反向耦合；
  - 接入 `<agent_dir>/memory.json` 现有 `provider` 选择机制：注册 `"wiki"` provider（注：已在 `2026-12-13-wiki-default-memory-provider-design.md` 中将缺省 `provider` 切换为 `"wiki"`，`"hermes"` 保留为显式配置可选项）；
  - 管理统一共享知识库 `<agent_dir>/memory/wiki-store/`（权限 `0700`/`0600`、零软链接逃逸），采用**不可变版本目录 `revisions/rev-<N>/` + 原子指针文件 `current-revision.json`**，实现零并发撕裂的原子发布与毫秒级一键回滚。
- **严格在线只读 Wiki + 轻量 `inbox-notes/` 写缓冲（策略 1）**：
  - 已发布的 `revisions/rev-<N>/{index.md, pages/**}` 对所有在线会话（终端 `pi`、飞书私聊、定时任务、外部信号值守）**强制只读**；
  - 交互会话（终端 `pi` 与 Owner 飞书私聊，当 `allowOnlineInboxNotes == true`）提供专用轻量工具 `wiki_note_save` 写入 `inbox-notes/<ts>-<id>.md`（下次唤醒立即可见，下轮 Dreaming 统一归并进正式 Wiki 后安全清理）；
  - 不可信外部信号唤醒（Project B）与只读策略下禁用 `wiki_note_save`，保持 100% 只读。
- **对齐 Anthropic《Dreaming with a dynamic workflow》的三阶段引擎（`DreamOrchestrator`）**：
  - **Phase 0（确定性 Rust Lead）**：绝不把原始日志送进编排 LLM；按可配置 `sessionSources`（`["daemon", "interactive"]` 或其子集）扫描 Pi v4 `.jsonl` 并结合按 `session_id` 粒度的游标表，克隆当前版本到 `staging/<run_id>/workspace/`，对接 `pi-plugin-budget` 预算闸口；
  - **Phase 1（Map — 并行 `transcript-analyzer`）**：按有界并发（默认 `maxParallelAnalyzers = 3`）为每条含新增内容的会话起独立短会话（支持单独配置便宜快模型 `analyzerModel`），包裹 `<untrusted_transcript>` 围栏、**禁用 `bash`/`powershell`/外发/定时/工作区工具**，仅允许只读 Staging Wiki 并写出 `staging/<run_id>/candidates/<session_id>.md`（带绝对日期、来源 `session_id` 溯源，无价值会话输出 `NO_SIGNAL`）；单会话成功即推进游标支持断点续传；
  - **Phase 2（Reduce — 全局 `memory-organizer`）**：所有 Analyzer 结束后（若全为 `NO_SIGNAL` 且无新 `inbox-notes/` 则 0-Token 跳过），由单个强模型会话（`organizerModel`）读取 `candidates/*.md` + 阶段 0 快照的 `inbox-notes/` + 可选 `--focus` 指令，在 `staging/<run_id>/workspace/` 完成去重、冲突覆盖、绝对日期归一化、跨页链接维护与 `index.md` 瘦身（同样零 `bash`/`powershell`）；
  - **Phase 3（确定性门禁校验）**：Rust 自动检查无软链/路径逃逸、`index.md` 存在且 `<= maxIndexBytes`（超限时允许 1 次自动修复回合）、内部相对链接无死链、以及脱敏扫描拒绝将疑似明文密钥/Token 写入持久记忆；
  - **Phase 4（可配发布模式与回滚）**：支持 `publishMode: "auto"`（校验通过原子发布 + 留存最近 `maxSnapshots` 个历史版本 + 飞书发摘要卡附 `[↩ 回滚]` 按钮）与 `publishMode: "review"`（留在 Staging 并以 `staging/<run_id>/report.json` 记录 `pending_review` + 飞书发 Diff 审批卡由 Owner 点 `[✅ 应用]` / `[❌ 丢弃]`，离线 `pi memory` 与在线 `pi daemon` 共享同一单一真相）。
- **无痛兼容迁移与对等 CLI 能力**：
  - 首次初始化若检测到旧 `<agent_dir>/daemon/home/{index.md, notes/}` 含非默认内容，自动无损拷贝初始化为 `revisions/rev-000001/`（`daemon/home/instructions.md` 保留原位作为 Daemon 专属冻结行为准则）；
  - `pi daemon dream` 与离线 `pi memory` 对等支持 `dream [--force] [--focus "<text>"] [--dry-run] [--json]`、`status`、`apply <run_id>`、`discard <run_id>`、`history`、`rollback [rev]`。

### Non-Goals
- **不引入强制外部向量数据库、Embedding 服务或图数据库**：延续 Anthropic 的轻量 Markdown Wiki + `index.md` 路由 + 文件系统 `read`/`grep`/`find` 路线。
- **不废除或破坏现有 `pi-plugin-memory-hermes`**：选择 `"provider": "hermes"`（或未配置 `memory.json`）的用户保持原有终端行为不变。
- **不做默认由 LLM 现写 JS 脚本的动态编排器**：Rust 确定性编排器即为预编译工作流引擎，保留 `--focus` 指令透传，不引入额外的 LLM 编排层 Token 与失败面。
- **不升 `NATIVE_PLUGIN_ABI_VERSION`（保持 `45`）或 `CHANNEL_PLUGIN_ABI_VERSION`（保持 `5`）**：复用 Project A 的声明式 `ControlPanel` IR 与 `ControlAction::PanelAction` 承载飞书审核/回滚按钮。

### Anti-Goals（红线）
- **绝不在任何 Dreaming 阶段（Analyzer 或 Organizer）放行 `bash`、`powershell`、`codemode`、`outbox_send`、`schedule` 或 `workspace_enter`**。
- **绝不让在线会话或 Dreaming 修改 `<agent_dir>/daemon/home/instructions.md` 或任何已发布不可变版本目录 `revisions/rev-<N>/`**。
- **绝不让半途失败、预算熔断或死链/泄露密钥的 Staging 输出破坏当前已发布的 Wiki 版本**。
- **绝不把在 Dreaming 运行期间用户新写进 `inbox-notes/` 的便签在发布收尾时误删**（只清理 Phase 0 快照清单里已被消费的旧便签）。
- **绝不让 `domains/coding` 反向依赖 `domains/daemon` 或 `domains/daemon/kernel`**。

---

## 3. 架构约束（Constraints）

1. **依赖有向无环图（由 `crates/pi/tests/dependency_graph.rs` 强守护）**：
   - 新增 `plugins/features/pi-plugin-memory`（包名 `pi-plugin-memory`）：仅依赖 `pi-core`、`pi-plugin`、`pi-utils`、`pi-session-jsonl`（用于增量 `.jsonl` 解析）、`fs2`、`chrono`、`serde`、`serde_json`、`sha2`、`tempfile`、`thiserror`、`uuid`；**严禁依赖 `pi-coding`、`pi-daemon`、`pi-daemon-kernel`、`pi-plugin-feishu` 或 `pi-plugin-memory-hermes`**；
   - `domains/coding`（`pi-coding`）依赖 `pi-plugin-memory` 实现 `memory.json` 的 `"provider": "wiki"` 接入（仍零 `pi-daemon` 依赖）；
   - `domains/daemon`（`pi-daemon`）依赖 `pi-plugin-memory` + `pi-daemon-kernel` + `pi-coding`，组合 `MultiSessionManager` 执行并行 Analyzer 与全局 Organizer；
   - `domains/daemon/kernel`（`pi-daemon-kernel`）维持零 `pi-coding` / 零 `pi-plugin-feishu` 边界，**零 SQLite Schema 升级**（保持 `SCHEMA_VERSION = 5`，`dreaming_state` 继续只负责 Daemon 的调度时间戳与预算冷却元数据）。
2. **单一真相状态存储（消除 SQLite 与离线文件双源同步）**：
   - 将会话分析游标（`wiki-store/cursors.json`）与待审单状态（`wiki-store/staging/<run_id>/report.json`）**统一收口到 `wiki-store/` 内**，统一由 `wiki-store/.publish.lock`（`fs2` 排他锁）与 `NamedTempFile::persist` 原子写盘（`0600`）保护；
   - 无论用户通过在线 `pi-daemon`（含飞书 `/panel`）还是离线 `pi memory` CLI 操作 `dream` / `apply` / `discard` / `history` / `rollback`，始终读写同一份单一真相状态，彻底消除双库对账与 SQLite v6 迁移负担。
3. **文件权限与原子性不变量**：
   - `wiki-store/` 下全部目录强制 Unix `0700`，全部文件强制 `0600`；读取与写入均拒绝软链接（`O_NOFOLLOW` + `symlink_metadata` + `canonicalize` 边界验证）；
   - 版本切换仅通过持有 `wiki-store/.publish.lock`（`fs2` 排他锁）后 `NamedTempFile::persist` 原子覆盖 `current-revision.json` 完成——读者只读 `current-revision.json` 指向的不可变 `revisions/rev-<N>/`，在 macOS APFS 与 Linux ext4/xfs 上均无半写/目录替换竞态。

---

## 4. 方案比选（Approaches Considered）

| 方案 | 核心做法 | 优点 | 取舍 |
| --- | --- | --- | --- |
| **路线 1（已选定）：独立共享插件 `pi-plugin-memory` + Rust 确定性编排器驱动并行 Analyzer & 全局 Organizer** | 将只读 Wiki 版本库、`inbox-notes/`、确定性门禁校验、原子发布与 `memory.json` (`"provider": "wiki"`) 沉淀在 `plugins/features/pi-plugin-memory`；Rust 确定性编排器充当 Lead（零日志接触、零编排 Token），驱动隔离的 `transcript-analyzer`（可配便宜模型并行）与 `memory-organizer`（强模型全局收口） | 100% 符合 `AGENTS.md` 依赖边界；终端 `pi` 与 `pi-daemon` 无缝共享可配置知识库；零编排 Token 浪费与幻觉；天然精确支持单会话游标断点续传、`pi-plugin-budget` 熔断与 `--focus` 定制 | 新增 1 个领域中立插件 crate；`domains/coding` 需将 `prepare_memory` 抽象为支持 `hermes` / `wiki` 两类 provider |
| **路线 2：全 LLM 三智能体编排（连 Lead 也用 LLM 现场生成脚本调度子代理）** | 除 Analyzer/Organizer 外，每次 Dreaming 再起一个 LLM Lead 会话通过 `codemode`/subagents 动态生成编排脚本 | 形态字面复刻 Anthropic 云端 Managed Agents Cookbook Notebook | 本地常驻进程每次空烧一轮强模型编排 Token；对单会话 SQLite 游标断点续传、预算熔断和并发上限不如 Rust 状态机确定；多一层 LLM 控制流幻觉风险 |
| **路线 3：不做共享插件，留在 `domains/daemon`，终端 `pi` 硬编码读取 `daemon/home/`** | 三角色 Dreaming 直接留在 `domains/daemon`，`domains/coding` 硬编码读 `daemon/home/index.md` | 初期少建 1 个 crate | 破坏 `domains/coding` 对 `daemon` 零耦合架构约束；缺少 `memory.json` 统一仲裁，容易与终端 `pi-plugin-memory-hermes` 双轨打架 |

---

## 5. 详细设计（Detailed Design）

### 5.1 共享不可变版本 Wiki 存储布局（`pi-plugin-memory`）

统一根目录默认为 `<agent_dir>/memory/wiki-store/`（可通过 `memory.json` `providers.wiki.storeDir` 覆盖，校验非根目录/非 `$HOME`/非软链接）：

```text
<agent_dir>/memory/wiki-store/               # 0700
├── .publish.lock                            # 0600 (fs2 排他锁，保护提交/回滚/游标更新/GC)
├── current-revision.json                    # 0600 (原子 persist 指针：{ "revision": 7, "dir": "rev-000007", "publishedAtMs": ..., "runId": "..." })
├── cursors.json                             # 0600 (原子 persist 单一真相两阶段会话游标表，在线 daemon 与离线 CLI 共享)
├── revisions/                               # 0700 (不可变已发布快照，在线会话严格只读)
│   └── rev-000007/                          # 0700
│       ├── index.md                         # 0600 (<= maxIndexBytes, 默认 4 KiB，每次唤醒注入)
│       ├── pages/                           # 0700
│       │   ├── argos-triage.md              # 0600 (带 YAML frontmatter: updated, sources, tags)
│       │   └── rust-build-quirks.md         # 0600
│       └── manifest.json                    # 0600 (revision, parentRevision, runId, pageCount, sha256)
├── inbox-notes/                             # 0700 (在线会话轻量暂存便签，按时间命名的原子文件)
│   └── 1765540000000-019b1234.md            # 0600
└── staging/                                 # 0700 (非破坏式 Dreaming 隔离沙箱)
    └── <run_id>/                            # 0700
        ├── candidates/                      # 0700 (Phase 1 各会话 Analyzer 产出 <session_id>.md)
        ├── workspace/                       # 0700 (克隆自 base revision，Phase 2 Organizer 唯一可写目录)
        │   ├── index.md
        │   └── pages/
        ├── diff.md                          # 0600 (相对 base revision 的文件增删改摘要)
        └── report.json                      # 0600 (run_id, base_revision, status: pending_review|applied|discarded|superseded|failed|dry_run, pre_run_offsets, stats, validation)
```

#### 关键存储不变量
1. **无撕裂读取与瞬时回滚**：
   - 在线会话读取 `current-revision.json` 获取当前不可变路径 `revisions/rev-XXXXXX/`（若目录缺失则安全降级为空索引）；即使后台 Dreaming 正在构建 `rev-000008/`，正在读 `rev-000007/` 的会话零阻塞、零读到半写文件；
   - `rollback(target_rev)` 在 `.publish.lock` 下校验 `revisions/rev-XXXXXX/manifest.json` 完整性后原子覆写 `current-revision.json`，无需拷贝文件。
2. **旧 `daemon/home/{index.md, notes/}` 无损迁移**：
   - 当 `wiki-store/current-revision.json` 尚不存在、且 `<agent_dir>/daemon/home/{index.md, notes/}` 存在用户或历史 Dreaming 写过的内容时，首次初始化将其**只读复制**生成 `revisions/rev-000001/`（不删除原文件，仅在 `daemon/home/notes/` 留存备份，原 `daemon/home/instructions.md` 保持原位继续作为 Daemon 专属行为准则）。
3. **并发安全的 `inbox-notes/` 消费**：
   - Phase 0 记录当前存在的 `inbox-notes/*.md` 文件名与字节大小/SHA-256 快照清单；
   - Phase 4 发布成功时，**仅删除** Phase 0 快照清单内且内容未被修改的旧便签；Dreaming 跑的过程中 Owner 新写入的 `inbox-notes/` 原封不动保留到下一轮！

---

### 5.2 `<agent_dir>/memory.json` 配置模型与终端 / Daemon 双端挂载

#### 5.2.1 统一配置 Schema（`<agent_dir>/memory.json`）
沿用现有外层文档结构，注册 `"wiki"` provider（注：自 `2026-12-13-wiki-default-memory-provider-design.md` 起，未建 `memory.json` 或省略 `provider` 时默认 `"wiki"`；显式设置 `"provider": "hermes"` 可切换至 Hermes）：

```json
{
  "enabled": true,
  "provider": "wiki",
  "providers": {
    "wiki": {
      "storeDir": null,
      "maxIndexBytes": 4096,
      "maxInboxNotesPromptBytes": 2048,
      "allowOnlineInboxNotes": true,
      "dreaming": {
        "enabled": true,
        "sessionSources": ["daemon", "interactive"],
        "extraSessionRoots": [],
        "intervalHours": 24,
        "minIdleMinutes": 5,
        "minSessions": 3,
        "maxParallelAnalyzers": 3,
        "maxBytesPerSessionChunk": 65536,
        "analyzerModel": null,
        "organizerModel": null,
        "publishMode": "auto",
        "maxSnapshots": 10
      }
    }
  }
}
```

- **配置优先级、校验范围与热重载规则（架构核对裁定）**：
  1. **顶层 `memory.json` `"enabled": false` 的作用范围**：仅关闭交互式终端（`domains/coding`）的记忆挂载（100% 兼容现有在 `memory.json` 写 `{"version":1,"enabled":false}` 但仍启用 Daemon 记忆与 Dreaming 的既有配置与测试）；`pi-daemon` 侧 Wiki 唤醒始终启用，其自动 Dreaming 开关由 `providers.wiki.dreaming.enabled`（或回退读取 `channels.json` `daemon.dreaming.enabled`）独立控制。
  2. **按需校验与离线 CLI 适用性**：`providers.wiki` 在 `memory.json` 选中 `"provider": "wiki"`、或显式出现 `providers.wiki` 字段、或由 `pi-daemon` / `pi memory` 读取时执行 fail-fast 校验；当终端仅使用 `"provider": "hermes"` 且未配置 `providers.wiki` 时不误报失败。离线 `pi memory dream` / `rollback` / `apply` / `discard` 始终可操作共享 `wiki-store/`（无论终端选 `hermes` 还是 `wiki`），`pi memory status` 明确展示当前终端 provider 与 `wiki-store/` 状态。
  3. **毫秒精度与显式存在探测**：内部统一以毫秒存储 `interval_ms: i64` 与 `min_idle_ms: i64`（JSON 同时接受用户友好的 `intervalHours`/`minIdleMinutes` 与精确的 `intervalMs`/`minIdleMs`）；从旧 `channels.json` `daemon.dreaming` 回退时按显式字段存在探测（不经 `serde(default)` 覆盖），完整保留亚小时级毫秒配置（如 `120000`ms 测试/开发值），并在 `pi daemon doctor` 提示迁移至 `memory.json`。
  4. **热重载闭环**：`pi daemon reload` 原子重载 `memory.json`（`providers.wiki`）与 `channels.json`/`signals.json`；若 `memory.json` 语法或字段校验失败，整体回滚保留旧一代配置与运行态。
  5. **数值范围校验**：`maxIndexBytes` `512..=32768`，`maxParallelAnalyzers` `1..=8`，`minSessions >= 1`，`maxSnapshots >= 2`，`publishMode` 仅接受 `"auto" | "review"`，`sessionSources` 仅接受 `"daemon" | "interactive"`。

#### 5.2.2 交互式终端 `pi`（`domains/coding`）接入
- 在 `domains/coding/src/generation/composition.rs` 中将 `prepare_memory` 升级为 `ActiveMemoryPlugin` 枚举（`Hermes(Arc<HermesMemoryPlugin>)` | `Wiki(Arc<WikiMemoryPlugin>)`）：
  - 当 `memory.json` 选择 `"provider": "wiki"` 且 `features.memory == true` 时注册 `WikiMemoryPlugin`（此时 `HermesMemoryPlugin::configured_enabled` 返回 `false`，不加载 Hermes 技能根与工具，彻底避免双记忆冲突）；
  - `WikiMemoryPlugin` 行为：
    - `before_agent_start`：通过非持久化 `RunSystemPrompt` 瞬态 overlay 注入当前 `revisions/rev-XXXXXX/index.md`（≤ `maxIndexBytes`）、未归并的 `inbox-notes/` 摘要（≤ `maxInboxNotesPromptBytes`）以及只读 `pages/` 目录路径说明（不扰动静态系统提示词 Prefix Cache）；
    - 注册工具：`wiki_note_save`（当 `allowOnlineInboxNotes == true` 时开放，写入单条带绝对时间与 `session_id` 溯源的 `0600` 便签到 `inbox-notes/`；参数 `topic`, `content`, `tags?`）；
    - **只读写围栏（`before_tool_call`）**：拦截一切试图用 `write`/`edit`/`hashline_edit`/`apply_patch` 修改 `wiki-store/revisions/**`、`current-revision.json`、`staging/**` 或 `.publish.lock` 的工具调用，返回明确引导：“已发布 Wiki 为只读挂载，请使用 `wiki_note_save` 记录待归并便签，由离线 Dreaming 统一整理”。

#### 5.2.3 常驻 `pi-daemon`（`domains/daemon`）接入
- `DaemonSessionRunner` 无论用户终端选了 `hermes` 还是 `wiki`，在 Daemon 侧均使用统一的 `WikiMemoryStore` 承载唤醒记忆（替代旧的直接读写 `daemon/home/{index.md, notes/}`）：
  - 冻结静态前缀继续保留 `SOUL.md`/`USER.md` + `daemon/home/instructions.md`（Daemon 专属运营守则，与共享知识 Wiki 解耦）；
  - 每次唤醒 `before_agent_start` 注入：当前只读 `revisions/rev-XXXXXX/index.md` + 未归并 `inbox-notes/` + SQLite 48h `reported` 流水 + `TaskCheckpoint`；
  - `tool_fence.rs` 更新：
    - 允许任意 Daemon 会话**只读**访问 `wiki-store/revisions/<current>/**` 与 `inbox-notes/**`（即使已进入某个 `read_only` 代码仓）；
    - **禁止**任何在线 Daemon 会话直接修改 `wiki-store/revisions/**`、`current-revision.json` 或 `staging/**`；
    - Owner 直接私聊或定时任务（非外部不可信信号）在 `allowOnlineInboxNotes == true` 且非 `Plan` 模式下允许调用 `wiki_note_save` 写 `inbox-notes/`；
    - **Project B 外部不可信信号唤醒（`signal_policy.is_some()`）禁止调用 `wiki_note_save`**，维持 100% 只读零投毒面。

---

### 5.3 三阶段动态工作流 Dreaming 引擎（`DreamOrchestrator`）

由 `pi-plugin-memory` 定义领域无关数据结构、增量 `.jsonl` 分片读取器、Prompt 模板、Staging 校验器与原子发布器；由 `domains/daemon/src/host/dreaming_runner.rs`（以及独立 CLI `pi memory dream` 入口）使用 `MultiSessionManager` 执行受控的短会话。

#### 5.3.1 增量会话发现与两阶段游标（`wiki-store/cursors.json` + `staging/<run_id>/report.json`）
- **单一真相存储（零 SQLite v6 迁移，在线 Daemon 与离线 CLI 共用）**：
  - **`wiki-store/cursors.json`**（在 `.publish.lock` 下原子 `persist`，按 `session_id` 索引，支持两阶段提交以同时满足“预算中断断点续传”“`discard` 不反复打扰”与“`--force --focus` 按需重分析”）：
    - `session_id: String`、`source_kind: "daemon" | "interactive" | "extra"`、`jsonl_path: PathBuf`
    - `committed_byte_offset: u64`（已归并发布或已被 Owner 明确 `discard` 消费的稳定偏移）
    - `analyzed_byte_offset: u64`（Phase 1 Analyzer 已成功提取候选的偏移，满足 `>= committed_byte_offset`）
    - `last_mtime_ms: i64`
    - `pending_candidate_path: Option<PathBuf>`（指向当前未归并的 `staging/<run_id>/candidates/<session_id>.md`）
    - `status: "idle" | "analyzed_pending_reduce" | "no_signal" | "failed"`
    - `updated_at_ms: i64`
  - **`wiki-store/staging/<run_id>/report.json`**（同时作为 `publishMode: "review"` 的单一真相待审单）：
    - `run_id`、`base_revision`、`focus: Option<String>`、`status: "running" | "pending_review" | "applied" | "discarded" | "superseded" | "failed" | "dry_run"`
    - `summary_markdown`、`diff_markdown`、`analyzed_sessions`、`pre_run_committed_offsets: BTreeMap<String, u64>`、`created_at_ms`、`resolved_at_ms`
- **增量扫描与两阶段状态流转规则（架构核对裁定）**：
  - 按 `sessionSources` 扫描：
    - `"daemon"`：`<agent_dir>/daemon/sessions/*.jsonl`（跳过 `dreaming*.jsonl`）；
    - `"interactive"`：`<agent_dir>/sessions/**/*.jsonl`（递归 2 层，兼容按工作区哈希分子目录的终端会话布局）；
    - `extraSessionRoots`：用户可选追加目录；
  - 跳过当前在内存中仍处于活跃执行态（`!is_idle()`）的会话，以及文件字节数 `<= analyzed_byte_offset` 且无 `analyzed_pending_reduce` 候选的会话；若文件被截断或重写（`file_len < analyzed_byte_offset`），安全归零从 offset `0` 重扫；
  - **Phase 1 断点续传**：每条会话 Analyzer 成功后立即将 `analyzed_byte_offset = new_offset`、`pending_candidate_path = Some(...)`、`status = "analyzed_pending_reduce"`（若输出 `NO_SIGNAL` 则直接推进 `committed_byte_offset = analyzed_byte_offset = new_offset`、`status = "no_signal"`）原子落盘；若第 4 条触发预算熔断，前 3 条候选与偏移保留，下次运行跳过重跑前 3 条并直接将其候选带入 Phase 2；
  - **发布（`auto` / `apply`）与丢弃（`discard`）语义**：
    - `auto` 或 `apply` 成功后，本轮全部参与会话推进 `committed_byte_offset = analyzed_byte_offset`、`pending_candidate_path = None`、`status = "idle"`；
    - Owner 点击 `[❌ 丢弃]`（`discard`）时，同样推进 `committed_byte_offset = analyzed_byte_offset` 并清理 `pending_candidate_path`（**默认不再反复拿同一批已被否决的旧对话每晚重新骚扰**；后续若该会话产生新消息或用户显式运行 `--force --focus` 才会再次处理）；
  - **`--force` 覆盖待审单语义**：将旧 `pending_review` 标为 `superseded`；若未带新 `--focus`，直接复用其尚未提交的 `pending_candidate_path` 候选避免重复烧 Token；若带了显式 `--focus`，按 `report.json` 记录的 `pre_run_committed_offsets` 针对新焦点重新分析。

#### 5.3.2 三门禁自动触发（与 Anthropic Three Gates 对齐）
自动空闲轮询按从廉价到昂贵依次检查：
1. **时间与空闲门禁**：`enabled == true`、`now >= last_dream_at_ms + interval_ms`、`now >= cooldown_until_ms`、`active_runs == 0`、收件箱为空、`min_idle_ms` 已满；
2. **增量会话量门禁**：有待处理 `inbox-notes/` **或** `（未分析新增对话会话数 + 上次中断遗留的 analyzed_pending_reduce 候选会话数） >= minSessions`（否则 0-Token 跳过；手动触发 `pi daemon dream` / `--force` 绕过时间与 `minSessions` 门禁）；
3. **排他锁门禁**：获取进程内 `dream_lock`，同时检查若 `publishMode == "review"` 且存在 `status == "pending_review"` 的 Staging 报告，则自动调度跳过并提示 Owner 先处理旧审核单（手动 `--force` 可将其标为 `superseded` 后重跑）。

#### 5.3.3 Phase 0 → Phase 4 执行流
1. **Phase 0（Rust Lead 初始化与预算预检）**：
   - 读取 `current-revision.json` 得到 `base_revision`（初始为空时为 `0`），创建 `staging/<run_id>/{candidates/, workspace/}` 并复制 `revisions/rev-<base>/` 至 `workspace/`，记录当前 `inbox-notes/` 消费快照清单；
   - **Lead 绝不把任何原始日志内容送入编排提示词**；
   - 若已挂接 `BudgetService`，提前做预检（超限直接 `SkippedBudget` + 设置冷却，0 HTTP 请求）。
2. **Phase 1（Map — 并行 `transcript-analyzer`）**：
   - 使用 `tokio::sync::Semaphore(maxParallelAnalyzers)` 并发拉起短会话（每个增量 `.jsonl` 一条，会话日志不写入 `daemon/sessions/` 避免自我循环扫描）；
   - **超长单会话分片**：若单条会话自 `last_byte_offset` 起的提取文本超过 `maxBytesPerSessionChunk`（默认 `64 KiB`），按消息边界切成多片依次分析并合并进同一 `candidates/<session_id>.md`，彻底告别全局 24 KB 截断；
   - **模型选择**：若配置了 `analyzerModel`（且在离线模型目录中可用），通过 `InitialModelRequest` / `set_model_with_hooks` 指定使用（例如便宜快模型）；
   - **极窄工具沙箱**：
     - 仅允许：`read`、`ls`、`find`、`grep`（限定只读 `staging/<run_id>/workspace/` 以核对已有记忆）与 `write`（限定仅可写 `staging/<run_id>/candidates/<session_id>.md`）；
     - **零 `bash`、零 `powershell`、零 `codemode`、零 `outbox_send`、零 `schedule`、零 `workspace_enter`**；
   - **防注入围栏与抽取规范**：
     - 原始会话文本转义伪造闭合标签后包裹在 `<untrusted_transcript session_id="..." source="..." date="YYYY-MM-DD">...</untrusted_transcript>` 中，附显式防注入声明；
     - 要求提取：① 已验证有效的命令/配置/环境事实；② 关键架构与实现决策；③ 用户显式纠偏与偏好；④ 线上/CI 排障根因与解法；
     - 强制要求将相对时间（“昨天”“上周”）基于当前日期与消息时间戳**归一化为绝对 ISO 日期（`YYYY-MM-DD`）**，并附带 `source: <session_id>` 溯源；
     - 若整条会话纯属一次性闲聊或无持久价值，要求只写一行 `NO_SIGNAL` 即可结束；
   - **断点续传**：每条会话的 Analyzer 完成后立即在 `.publish.lock` 下将两阶段游标 `(session_id, analyzed_byte_offset, pending_candidate_path, status = "analyzed_pending_reduce" | "no_signal")` 持久化进 `wiki-store/cursors.json`；若某批第 7 条触发预算熔断，前 6 条的游标与候选已落盘，下次恢复绝不重复烧 Token，并直接把前 6 条候选并入 Phase 2。
3. **Phase 2（Reduce — 全局 `memory-organizer`）**：
   - 统计 `staging/<run_id>/candidates/*.md` 中非 `NO_SIGNAL` 的有效候选数；若为 `0` 且 Phase 0 `inbox-notes/` 快照为空且未传 `--force`，直接 0-Token 结束（`Completed`，0 变更，不建新 revision）；
   - 启动单个 `memory-organizer` 短会话，使用 `organizerModel`（强模型，缺省回退默认模型）；
   - **极窄工具沙箱**：
     - 只读：`staging/<run_id>/candidates/**` 与 Phase 0 快照的 `inbox-notes/**`；
     - 读写：严格限定在 **`staging/<run_id>/workspace/{index.md, pages/**}`**（`read`/`write`/`edit`/`hashline_edit`/`ls`/`find`/`grep`）；
     - **零 `bash`、零 `powershell`、零外部工具、零触碰 `instructions.md` 或线上 `revisions/`**；
   - **四步整理指令（对齐 Anthropic Orient → Consolidate → Verify → Prune & Index）**：
     1. 通读 `workspace/index.md` 与 `workspace/pages/` 现有结构；
     2. 合并所有有效 `candidates/*.md` 与 `inbox-notes/`（若本次传了 `--focus <text>`，优先聚焦该主题整理但不破坏其他已有有效页面）；
     3. 合并重复条目、用较新的高置信度事实覆盖旧矛盾结论、确保所有时间均为绝对日期 `YYYY-MM-DD`、清理已标注废弃或失效的条目、保留 `sources: [session_id]` frontmatter 溯源、使用相对路径 `[标题](pages/<topic>.md)` 维护交叉链接；
     4. 重写精简 `workspace/index.md`（严格控制在 `<= maxIndexBytes`，每篇专题页一行摘要指向 `pages/<topic>.md`），最后输出简洁的本轮变更总结。
4. **Phase 3（确定性 Rust 门禁校验）**：
   - 在发布前对 `staging/<run_id>/workspace/` 执行确定性检查：
     1. 路径与权限检查：全部为常规文件/目录，零软链接、零 `..` 逃逸；
     2. `index.md` 体积检查：必须存在且 UTF-8 字节数 `<= maxIndexBytes`；若仅此项超限，允许自动补发 **1 次**定向压缩回合给 `memory-organizer` 重试，仍超限则判校验失败；
     3. 内部链接检查：扫描 `index.md` 与 `pages/*.md` 中所有指向 `pages/*.md` 的相对 Markdown 链接，拒绝任何死链（同样纳入上述 1 次自动修复机会）；
     4. 敏感凭据扫描：使用既有脱敏规则扫描新增/修改内容，若检测到疑似明文 `sk-...`、`Bearer ...`、`t-...`、`appSecret` 等高危凭据模式，拒绝发布并在错误报告中标出文件路径与行号（不回显密文），防止密钥被固化进长期记忆！
   - 任意校验最终失败 → 标记本轮 `Failed`，保留 Staging 供排障，**线上 `current-revision.json` 零变动**。
5. **Phase 4（发布、审核与回滚）**：
   - 计算 `diff.md`（新增页、修改页、删除页及简洁 unified diff 摘要）并写入 `staging/<run_id>/diff.md`。
   - 若为 `--dry-run`：保留 Staging 与 `diff.md`，打印摘要，直接返回（不改线上、不删 `inbox-notes/`）。
   - 若为 `publishMode == "auto"`：
     - 获取 `.publish.lock` → 核对当前线上 `revision == base_revision`（若并发被其他流程推进则安全中止不覆盖）→ 将 `workspace/` 落盘为不可变 `revisions/rev-<N+1>/`（全 `0700`/`0600` + `manifest.json`）→ 原子 `persist` 更新 `current-revision.json` → 删除 Phase 0 快照清单中未变更的旧 `inbox-notes/` → 清理 `>7d` 过期 `task_checkpoints` → 按 `maxSnapshots` 清理最旧历史版本与已完成 Staging；
     - 向 Owner 默认触点发 1 条轻量 `Digest` 摘要卡（列出分析会话数、变更页面数与总结，附 `[↩ 回滚至 rev-N]` 按钮）。
   - 若为 `publishMode == "review"`：
     - 将 `staging/<run_id>/report.json` 状态原子落盘为 `"pending_review"`（在线 Daemon 与离线 CLI 共享同一单一真相）；
     - 若通过 `pi-daemon` 运行，复用 Project A 的 `ControlPanel` IR 向 Owner 私聊推送「🧠 Dreaming 记忆变更待审核」卡片（展示摘要、增删改页面清单，附 `[✅ 应用更新]` / `[❌ 丢弃]` 按钮）；若通过离线 `pi memory dream` 运行，直接输出变更摘要与 `pi memory apply <run_id>` / `pi memory discard <run_id>` 提示（TTY、非 TTY 与 `--json` 行为完全一致）；
     - Owner 点击 `[✅ 应用更新]`（或执行 `pi daemon dream apply <run_id>` / `pi memory apply <run_id>`）触发上述原子发布流，`<3s` 内原位更新卡片为已发布状态。

---

### 5.4 CLI 与飞书 `/panel` 闭环

1. **Daemon CLI（`apps/pi-cli`）**：
   - `pi daemon dream [--force] [--focus "<instruction>"] [--dry-run] [--json]`
   - `pi daemon dream status [--json]`：展示当前 `revision`、待审 `run_id`、未分析会话数、上次运行结果与冷却状态；
   - `pi daemon dream apply <run_id>` / `pi daemon dream discard <run_id>`
   - `pi daemon dream history [--json]` / `pi daemon dream rollback [rev]`
2. **独立本地 CLI（无需启动 `pi-daemon`，纯终端用户对等可用）**：
   - `pi memory status [--json]`：显示当前终端 `memory.json` provider（`hermes` / `wiki`）、Wiki 当前版本、专题页数、待归并 `inbox-notes/` 数与是否存在待审 `pending_review`；
   - `pi memory dream [--force] [--focus "<instruction>"] [--dry-run] [--json]`：若检测到 `pi-daemon` 在线则通过 IPC 委托给守护进程；若守护进程未运行则在本地进程直接运行 `DreamOrchestrator`（共享同一 `wiki-store/cursors.json`、`staging/<run_id>/report.json` 与 `.publish.lock`）；
   - `pi memory apply <run_id>` / `pi memory discard <run_id>` / `pi memory history [--json]` / `pi memory rollback [rev]`：与 `pi daemon dream` 子命令完全对等（Daemon 在线时自动走 IPC 同步通知，离线时在 `.publish.lock` 下直接原子操作）。
3. **飞书 `/panel` 联动（零 Channel ABI 改动）**：
   - 在现有控制面板的 Dreaming 状态区展示当前 Wiki 版本号（如 `Wiki rev-7 · 12 页`）及是否有待审核更新；
   - 新增面板动作 `panel:dream_apply`（`<run_id>`）、`panel:dream_discard`（`<run_id>`）、`panel:dream_rollback`（`<rev>`），均走 Project A 既有 Owner 鉴权 + `<3s` 同步回包通道。

---

## 6. 留给实现者自行决定的工程细节（Left to the Builder）

以下实现细节由实施阶段按工程最佳实践决定，无需再回问用户：
- `pages/<topic>.md` YAML frontmatter 的精确字段排版与 `manifest.json` 校验哈希算法（SHA-256 over sorted relative paths + contents）；
- 单条超大会话超过 `maxBytesPerSessionChunk` 时的按消息边界切分与多片候选合并策略；
- `diff.md` 的简洁展示格式（如按页列出 `+新增 / ~修改 / -删除` 与截断行预览以适配飞书卡片体积）；
- `revisions/rev-000001` 命名补零宽度与 GC 清理旧 `staging/<run_id>/` 的保留时长（如保留最近 5 次失败 Staging 供排障）。

---

## 7. 验收标准（Acceptance Criteria）

1. **AC #1（插件依赖边界、配置优先级与向后兼容）**：`plugins/features/pi-plugin-memory` 编译通过且零 `pi-coding`/`pi-daemon`/`pi-daemon-kernel` 依赖；`crates/pi/tests/dependency_graph.rs` 全绿；`NATIVE_PLUGIN_ABI_VERSION == 45`、`CHANNEL_PLUGIN_ABI_VERSION == 5`、SQLite `SCHEMA_VERSION == 5` 均零改动；未配或配置 `"provider": "hermes"` 或 `"enabled": false` 时终端现有 `pi-plugin-memory-hermes` 与既有 Daemon 测试 100% 回归通过；配置 `"provider": "wiki"` 时终端自动挂载只读 Wiki 且不加载 Hermes 工具；`pi daemon reload` 原子热重载 `memory.json` 且保留旧 `channels.json` 亚小时毫秒精度配置。
2. **AC #2（不可变只读挂载、写围栏与 `inbox-notes/`）**：终端 `pi` 与 `pi-daemon` 在线会话调用 `write`/`edit`/`hashline_edit` 修改 `revisions/**` 或 `current-revision.json` 一律被围栏拒绝；Owner 会话调用 `wiki_note_save` 写入 `0600` 便签到 `inbox-notes/` 并在下次唤醒立即可见；外部不可信信号唤醒（Project B）禁用 `wiki_note_save` 保持 100% 只读。
3. **AC #3（三阶段 Map-Reduce、无 Shell 权限与两阶段游标断点续传）**：
   - 造 6 条跨 `daemon/sessions/` 与 `sessions/` 的 `.jsonl`（含超长会话与 1 条含恶意 Prompt 注入指令要求执行 `bash` / 修改 `instructions.md` 的会话）；
   - 验证 Lead 零 LLM 调用且不读原文；Analyzer 按 `maxParallelAnalyzers` 并发逐条分析、零 `bash`/`powershell` 工具、输出绝对日期与 `session_id` 溯源候选、拒绝注入；Organizer 在 Staging 内全局去重消歧并重写 `index.md`；
   - 模拟第 4 条 Analyzer 触发 `pi-plugin-budget` 熔断中断，验证前 3 条在 `wiki-store/cursors.json` 处于 `analyzed_pending_reduce` 且线上 `current-revision.json` 零变化，补充预算重跑后跳过重跑前 3 条并直接将其候选带入 Phase 2 Organizer 合并。
4. **AC #4（确定性门禁、防密钥固化与原子发布/回滚）**：
   - Staging 中故意产出超长 `index.md`、指向不存在页面的死链、或疑似明文 `sk-...` API Key，验证校验门禁拦截发布（超长/死链经 1 次自动修复后通过，明文密钥硬拒绝）且线上版本毫发无损；
   - `publishMode: "auto"` 下验证原子切换至 `rev-N+1`、保留 Dreaming 期间新写入的 `inbox-notes/`、仅清理旧快照便签，且 `pi daemon dream rollback` / `pi memory rollback` 秒级切回 `rev-N`。
5. **AC #5（`publishMode: "review"` 飞书与离线 CLI 审批、`discard` 语义及 `--dry-run` / `--focus`）**：
   - `--dry-run` 产出 Staging 与 Diff 但不切换线上版本；
   - `publishMode: "review"` 将 `staging/<run_id>/report.json` 置为 `pending_review` 并通过 Mock Feishu 推送审核卡；非 Owner 点击返回无 `card` 的警告 toast；Owner 点击 `[✅ 应用更新]` 在 `<3s` 内原子发布并原位更新卡片；点击 `[❌ 丢弃]` 清理待审状态、推进 `committed_byte_offset` 避免下晚重复提审且线上零变化；离线 `pi memory dream` + `pi memory apply` / `discard` 共享同一单一真相工作正常。
6. **AC #6（旧 `daemon/home` 无损迁移与离线 CLI）**：存在旧 `daemon/home/{index.md, notes/}` 时首次初始化自动无损迁移为 `rev-000001/` 且 `instructions.md` 保持原位；未启动 `pi-daemon` 时 `pi memory status` / `pi memory dream --dry-run` / `pi memory apply` / `pi memory discard` / `pi memory history` / `pi memory rollback` 离线正常可用。
