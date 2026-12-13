# `memory.json` 默认 Provider 切换为 `wiki` 设计简稿

日期：2026-12-13
状态：Approved（用户已确认）
关联基线：`docs/superpowers/specs/2026-12-12-wiki-memory-and-dynamic-dreaming-design.md`

## 1. 背景与意图（Intent & Why）

当前 `pi-rs` 在未创建 `<agent_dir>/memory.json` 或省略 `"provider"` 字段时，终端侧默认回退到 `"hermes"`（`pi-plugin-memory-hermes`），而常驻守护进程 `pi-daemon` 固定使用共享只读 Wiki（`pi-plugin-memory`，`<agent_dir>/memory/wiki-store/`）。这导致用户在开启终端记忆特性（`features.memory: true`）后，开箱默认进入 Hermes 而非与 Daemon 共享的 Wiki 记忆库。

本次改动将记忆系统的**缺省 Provider 统一从 `"hermes"` 切换为 `"wiki"`**，使终端开启 `features.memory` 后无需额外配置 `memory.json` 即可与 `pi-daemon` 共享同一套 Wiki 知识库与三阶段 Dreaming 引擎；`hermes` 保留为显式配置 `"provider": "hermes"` 启用的可选引擎。

## 2. 目标、非目标与反目标（Goals, Non-Goals & Anti-Goals）

- **Goals**：
  1. `<agent_dir>/memory.json` 不存在或省略 `"provider"` 时，`pi-plugin-memory` 与 `pi-plugin-memory-hermes` 统一解析缺省 `provider = "wiki"`。
  2. `pi-settings` 中 `FeatureSettings::default().memory` 维持 `false`（保持未开启 `features.memory` 时与 `legacy/pi` 纯核心默认工具集一致）。
  3. 终端 TUI 空闲 `auto_dream_tick`、`/dream status` 与 `pi memory status` 严格感知有效 `features.memory`：仅在 `features.memory == true`（且 `memory.json` `enabled == true`、`provider == "wiki"`、`dreaming.enabled == true`）时才自动触发后台 Coding Auto-Dream；手动 `/dream` 与 `pi memory` 子命令仍随时可用。
  4. 同步更新存量假定空/缺失 `memory.json` 为 Hermes 的测试 fixture，新增缺省挂载 `WikiMemoryPlugin` 与 `features.memory = false` 不误触发 Auto-Dream 的回归测试，并同步架构与 CLI 文档。
- **Non-Goals**：
  - 不把 `FeatureSettings::default().memory` 改为 `true`；
  - 不删减或改变显式配置 `"provider": "hermes"` 时的任何 `pi-plugin-memory-hermes` 功能；
  - 不改动 `pi-daemon` 运行行为、插件/Channel ABI 或 SQLite Schema。
- **Anti-Goals**：
  - 严禁在 `features.memory == false` 时，因无 `memory.json` 默认解析为 `"wiki"` 而在 TUI 空闲时静默启动后台 Auto-Dream 消耗 Token；
  - 严禁 `pi-plugin-memory` 与 `pi-plugin-memory-hermes` 对同一份 `memory.json` 产生分裂判定（如运行时挂了 Wiki，但 `desktop_skill_library` 仍把 `HermesMemoryPlugin::configured_enabled` 判为 `true` 并加载 Hermes 托管技能根）。

## 3. 架构约束（Constraints）

- 保持现有包依赖边界（`crates/pi/tests/dependency_graph.rs` 全绿，`pi-plugin-memory` 与 `pi-plugin-memory-hermes` 互不依赖）。
- `ProjectTrust` 对仓库 `.hermes/skills` 的保守信任探测（`has_trust_requiring_project_skills`）保持与记忆开关解耦不变。
- 已显式书写 `"provider": "hermes"` 或 `"enabled": false` 的既有 `memory.json` 行为 100% 保持不变。

## 4. 方案对比（Approaches）

- **路径 1（已选定）：全局统一 `memory.json` 缺省契约为 `"wiki"` + TUI Auto-Dream 联动 `features.memory`**
  - `pi-plugin-memory` 与 `pi-plugin-memory-hermes` 同步将 `memory.json` 缺省 `provider` 改为 `"wiki"`，`HermesMemoryPlugin::prepare` 遇到 `"wiki"` 对称返回 `Ok(None)`（未知 provider 仍报 `InvalidOptions`），同时在 TUI Auto-Dream 增加有效 `features.memory` 门控。
  - *取舍*：需要为专门测 Hermes 的存量测试显式补上 `"provider": "hermes"`，但保证全局单一配置真相、零跨包语义分裂。
- **路径 2（未选）：仅在 `pi-plugin-memory` 改默认 `"wiki"`，`pi-plugin-memory-hermes` 内部保留默认 `"hermes"`**
  - *放弃原因*：同一份缺失的 `memory.json` 在两个 crate 内结论相反，会导致 `HermesMemoryPlugin::configured_enabled` 误判为开启并污染技能库视图与 SDK 直调语义。

## 5. 关键设计决策（Decided How）

1. **统一配置缺省值**：
   - `plugins/features/pi-plugin-memory/src/config.rs`：`RawMemoryConfigDocument::default().provider` 改为 `WIKI_MEMORY_PROVIDER_ID`（`"wiki"`），无 `memory.json` 时 `load_memory_profile_for_terminal` 直接产出默认 `WikiMemoryConfig`。
   - `domains/coding/plugins/features/pi-plugin-memory-hermes/src/preparation.rs`（及 `config.rs` profile 读取）：`MemoryConfigDocument::default().provider` 改为 `"wiki"`；`HermesMemoryPlugin::configured_enabled` 仅在 `document.enabled && document.provider == "hermes"` 时返回 `true`；`HermesMemoryPlugin::prepare` 在 `!document.enabled || document.provider == "wiki"` 时返回 `Ok(None)`，其余非 `"hermes"` 值返回未知 provider 错误。
2. **TUI Auto-Dream 与状态展示对齐 `features.memory`**：
   - `apps/pi-cli/src/tui` 的 `auto_dream_tick` 轮询前校验当前有效 `features.memory`（结合 `Config.features.memory` 与 `SettingsManager` 的 `features.memory`）：为 `false` 时直接跳过后台 Auto-Dream；
   - `/dream status`（及 `pi memory status`）在 `features.memory == false` 时如实展示终端记忆特性未启用（Auto-Dream 为 `manual only`，并提示开启 `features.memory`），避免在未开启记忆插件时误报 `coding auto-dream enabled`。

## 6. 留给实施阶段决定的细节（Left to the Builder）

- TUI 中读取有效 `features.memory` 传给 `evaluate_coding_auto_dream_readiness` 与 `format_status_action` 的具体函数签名组织；
- `/dream status` 与 `pi memory status` 状态提示文案的措辞微调；
- 存量 Hermes 单元测试与 Coding 集成测试 fixture 补充 `"provider": "hermes"` 的具体抽取形式。
