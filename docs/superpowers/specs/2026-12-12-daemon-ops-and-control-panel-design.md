# `pi-daemon` 7×24 常驻运维与交互式控制面板架构设计（Project A / Phase 3A）

日期：2026-12-12  
状态：Approved（已通过独立 Builder Check 并获用户批准）  
兼容性分类：`pi-rs` 原生 Always-On 守护进程与触点插件系统演进（`legacy/pi` 无守护进程与外部触点控制面板；`crates/pi-core`、`crates/pi-agent`、`crates/pi-session`、`domains/coding/settings` 与 Pi v4 `.jsonl` 会话格式保持零改动；仅在 `domains/coding` 导出一个只读、离线、无 MCP 启动的轻量模型目录快照 helper）。

---

## 1. 背景与意图（Intent & Why）

截至 `main`（`63839401`），`pi-rs` 已经完整交付了单机单主个人研发分身的全部核心能力：独立 `domains/daemon` 五大原语底座、纯 Rust 飞书原生插件 `pi-plugin-feishu`、Claude Code 风格正交权限模式（`OwnerPermissionMode`）、跨进程预算熔断门禁（`pi-plugin-budget`）以及极简唤醒记忆与 24h 空闲 Dreaming。

但要让 `pi-daemon` 真正 **7×24 同时稳定跑在 macOS 笔记本和公司 Linux 开发机上**，并在人离开电脑后只靠手机飞书即可掌控全局，目前存在四处明显的生产缺口：

1. **缺少 OS 级开机自启与断网/休眠快恢复**：
   - 重启 Mac、合盖唤醒或 Linux 开发机重启/SSH 断开后，`pi-daemon` 需要手动重新拉起；
   - `pi-plugin-feishu/src/ws_client.rs` 当前仅依赖 `std::time::Instant` 与 120s/240s 心跳超时。macOS 上 `Instant` 在系统休眠期间暂停计时，合盖唤醒或切换 Wi-Fi 后，僵死的 TCP/WebSocket 连接可能静默卡住 **2–4 分钟**才触发重连。
2. **缺少脱敏运行日志、轮转与一键自检**：
   - `<agent_dir>/daemon/daemon.log` 仅以追加模式打开且无大小轮转；`pi-plugin-feishu`、`OutboxDispatcher`、`Dreaming` 与 `DaemonEngine` 几乎不向 `daemon.log` 输出运行态事件，线上排障只能查 SQLite 或抓 socket；
   - 缺少 `pi daemon logs` 与 `pi daemon doctor` 诊断命令。
3. **缺少手机端零 Token 交互式控制能力**：
   - 飞书内当前仅有 `/stop` 与 `/adopt <session_id>` 两个控制动作。外出时需要查看运行状态、预算余额、切换权限档位（如应急切 `bypass` 或收紧到 `plan`）、切模型、切工作区、查看待审批/定时任务或手动触发 Dreaming，仍需回终端操作；
   - 如果把这些管理能力做成普通 Agent Tool 走 LLM，不仅每次查状态都要等模型排队、消耗 Token，而且在 `pi-plugin-budget` 100% 熔断或模型网关异常时会彻底失联。
4. **手机端手打命令体验门槛高**：
   - 用户明确希望在飞书里使用**原生交互式控制面板**（点按钮切换权限档位/刷新/触发 Dreaming，用下拉框选模型和工作区，原位刷新当前卡片不刷屏），同时保留直接输入 `/status`、`/mode`、`/model` 等斜杠快捷键的能力。

本设计（Project A）先将 **7×24 常驻运维 + 飞书原生交互控制面板** 彻底打牢；后续独立项目（Project B）再基于这套可观测、可常驻、可手机操控的底座接入 CI / Argos / Codebase MR 等主动研发信号源闭环。

---

## 2. 目标、非目标与反目标（Goals, Non-Goals & Anti-Goals）

### Goals
- **双平台 OS 服务托管（macOS `launchd` + Linux `systemd --user`）**：
  - 在 `apps/pi-cli` 提供 `pi daemon service install / uninstall / start / restart / status [--json]`；
  - macOS 生成并管理用户级 LaunchAgent（`~/Library/LaunchAgents/...plist`），Linux 生成并管理用户级 `systemd --user` 服务（`~/.config/systemd/user/...service`）并在 `Linger=no` 时给出明确的 `loginctl enable-linger` 提示；
  - `pi daemon stop` 正常退出（exit 0）后服务保持停止不反复拉起，异常崩溃自动拉起，且不可重试的致命配置/存储/路径错误（exit `64`/`75`/`77`/`78`）不会陷入无限重启死循环；支持多 `--agent-dir` 实例不冲突；
  - 已安装 OS 服务时，`pi daemon start` 自动委托给 OS 服务拉起（避免脱离托管）；`service install` 若检测到已有未托管 daemon 运行，先通过 IPC 优雅停止再接管。
- **休眠/切网秒级长连接自恢复**：
  - 在 `pi-plugin-feishu/src/ws_client.rs` 增加基于 `SystemTime` 墙钟跳变的休眠唤醒探测（如 5s 巡检发现墙钟前跳 > 15s 立即发探测 ping）与 ping 后短超时（15s 内未收到 pong 立即断链重连并重新拉取 `/callback/ws/endpoint`），将唤醒/切网恢复延迟从 240s 压到 5–15s。
- **统一脱敏结构化日志、轮转与自检**：
  - 在 `pi-plugin::channel`（Channel ABI v4）提供领域中立的 `ChannelRuntimeContext::log(level, component, message)`，所有内置与外部 `cdylib` 触点插件共享宿主日志通道；
  - 在 `domains/daemon/kernel` 实现单进程托管的 `DaemonLogWriter`：按大小自动轮转（默认 10 MiB × 3 个归档文件，全 `0600`，拒绝软链接），统一脱敏过滤（绝不泄露 `app_secret`、`tenant_access_token`、Bearer Token、API Key 及用户对话正文）；
  - 提供 `pi daemon logs [-n <lines>] [-f|--follow]`（支持跨轮转跟踪）与 `pi daemon doctor [--online] [--json]`（本地权限/配置/SQLite/预算/模型/OS 服务/运行态全检 + 可选 `--online` 飞书连通性探针）。
- **Channel ABI v4 与零 Token 交互式控制面板**：
  - 将 `CHANNEL_PLUGIN_ABI_VERSION` 从当前 `main` 上的 `3` 升至 `4`（保持 `NATIVE_PLUGIN_ABI_VERSION = 45` 不变），新增渠道中立的 `ControlPanel` 声明式卡片 IR、`ControlAction::Command` / `ControlAction::PanelAction`、`InboxReceipt.sync_reply` 与 `OutboundDelivery.control_panel`；
  - Owner 在飞书发送 `/panel` 或 `/status` 唤出「Pi 控制面板」Schema 2.0 交互卡片（也支持直接发送 `/mode`、`/model`、`/workspace`、`/budget`、`/dream`、`/approvals`、`/jobs`、`/help`）；
  - 支持 Owner 从飞书点选切换到**任意** `OwnerPermissionMode`（`plan`、`default`、`acceptEdits`、`auto`、`dontAsk`、`bypass`），默认作为**运行时覆盖**（重启或 `pi daemon reload` 恢复 `channels.json` / `settings.json` 配置默认值，并在面板中明确标注）；
  - 支持下拉框切换当前会话线程模型（通过 `set_model_with_hooks` 写入 Pi v4 `.jsonl`）、下拉框切换/清空预设工作区、原位查看预算详情 / 定时任务与待审批详情、原位刷新状态及触发后台 Dreaming；
  - 所有控制指令与面板点击均在宿主层零 Token 执行，`<3s` 同步回包原位刷新卡片，不启动 CardKit 流式卡片，且在模型排队或 `pi-plugin-budget` 100% 熔断时照常可用。

### Non-Goals
- **不做主动研发信号源插件（Argos / Bits CI / Codebase MR 触发器与自动修复流）**：留作后续独立设计（Project B）。
- **不做系统级 root daemon（`/Library/LaunchDaemons` 或系统级 `/etc/systemd/system`）**：只托管当前登录用户的 `LaunchAgent` 与 `systemd --user`。
- **不做远程 SSH / 容器执行环境（`ExecutionEnv`）**：执行仍在本机与托管 Git Worktree。
- **不在手机控制面板里实现修改 `budget.json` 金额、编辑 `channels.json` 密钥或直接执行任意 Shell 命令**：预算修改与凭据管理仍留在本机 `/budget` 与 `0600` 配置文件中。
- **不新增 `pi-plugin::Plugin` / `ProviderPlugin` Hook**：保持 `NATIVE_PLUGIN_ABI_VERSION = 45` 不变，不改动 `crates/pi-core`、`crates/pi-agent`、`crates/pi-session`、`domains/coding/settings`（`domains/coding` 仅导出一个离线只读模型目录快照 helper 供冷启动控制面板与 `doctor` 复用）。

### Anti-Goals（红线）
- **绝不把飞书特定 JSON 结构或字段名（如 `select_static`、`behaviors`、`open_id`）渗入 `crates/pi-plugin` 或 `domains/daemon/kernel`**。
- **绝不在控制面板点击回调里阻塞超过飞书 3 秒 WS ACK 上限**（耗时操作如 Dreaming 必须异步触发并立即返回同步 toast + 更新面板）。
- **绝不在 `launchd` plist、`systemd` unit、`daemon.log`、`doctor` 输出或控制面板卡片中泄露任何明文密钥/Token**（禁止在 service 文件中写入 `--webhook-secret` 或 `FEISHU_APP_SECRET` 明文）。
- **绝不允许非 Owner 通过点击历史控制面板卡片修改权限模式、模型、工作区或触发 Dreaming**（非 Owner 点击必须返回无 `card` 字段的警告 toast）。
- **绝不在某线程已有运行中 LLM 任务时强行竞态修改该线程的活动模型或工作区状态**（必须明确提示等待完成或先 `/stop`）。

---

## 3. 架构约束（Constraints）

1. **严格维持 `AGENTS.md` 与 `crates/pi/tests/dependency_graph.rs` 依赖边界**：
   - `crates/pi-plugin` 仅新增领域中立、零网络/厂商依赖的值类型与 `ChannelRuntimeContext::log` 接口；
   - `domains/daemon/kernel` 严禁依赖 `pi-coding`、`pi-plugin-feishu` 或 `pi-plugin-budget`；
   - `domains/daemon/plugins/channels/pi-plugin-feishu` 生产 `[dependencies]` 严禁依赖 `pi-daemon`、`pi-daemon-kernel` 或 `pi-coding`（继续只依赖 `pi-plugin`）；
   - `apps/pi-cli` 保持薄 CLI 壳层，不内置飞书卡片拼装逻辑；`doctor --online` 通过 `pi-plugin-feishu` 暴露的受控诊断函数执行飞书连通性探针。
2. **Channel ABI 演进规则**：
   - `CHANNEL_PLUGIN_ABI_VERSION` 从当前 `main` 的 `3`（`crates/pi-plugin/src/native.rs`）升级为 `4`（`NATIVE_PLUGIN_ABI_VERSION` 保持 `45`），保证宿主拒绝旧版 v3 `cdylib` 避免内存布局错配；
   - 同步更新 `crates/pi-plugin/docs/native.md`、ABI 单元测试（含 `abi_layout.rs`）以及 `domains/daemon/plugins/channels/pi-plugin-feishu/examples/feishu_cdylib.rs` 验证编译。
3. **离线只读模型目录查询边界（设计裁定）**：
   - 在 `domains/coding` 导出轻量、纯离线、零 MCP 启动且零网络请求的 `load_offline_model_catalog(&Config)`（复用于 `models.json`、`auth.json`、`~/.codex` 与 Radius `models-store.json`），使 `domains/daemon` 在空缓存或所有会话因 `idle_ttl` 休眠淘汰后仍能在 `<50ms` 内填充完整模型下拉列表并支撑 `pi daemon doctor`；不改动 `domains/coding` 现有运行时或设置模型。
4. **SQLite `state.db` 前向兼容迁移**：
   - `SCHEMA_VERSION` 从 `3` 升级为 `4`，以幂等 `ALTER TABLE outbox_items ADD COLUMN control_panel_json TEXT` 迁移，旧版 `state.db` 无缝升级不丢数据。
5. **文件权限与安全不变量**：
   - `daemon.log` 及轮转归档 `daemon.log.1..3` 强制 `0600`（Unix），禁止跟随软链接；
   - `launchd` plist 与 `systemd --user` unit 文件权限 `0600`（拒绝向符号链接路径写入），绝不把 secret 写入服务定义文件。

---

## 4. 方案比选（Approaches Considered）

| 方案 | 核心做法 | 优点 | 取舍 |
| --- | --- | --- | --- |
| **路线 1：宿主零-Token 斜杠拦截（零 ABI 改动）** | 不升 Channel ABI；所有管理指令在 `domains/daemon` 宿主层按文本命令解析并返回纯 Markdown 卡片 | 零 ABI 改动，实现最轻 | 手机端需记忆并手动拼写命令与长模型 ID，点选体验差 |
| **路线 2（已选定）：Channel ABI v4 + 声明式 `ControlPanel` IR + 飞书原生交互控制面板** | 升 `CHANNEL_PLUGIN_ABI_VERSION = 4`（自 `main` 的 v3 演进），在 `pi-plugin::channel` 新增厂商中立的 `ControlPanel` IR、`PanelAction`/`Command` 与同步 `InboxReceipt.sync_reply`；飞书将其渲染为 Schema 2.0 按钮组 + `select_static` 下拉卡片并在 `<3s` 内原位刷新；同时保留文本斜杠快捷键 | 手机端纯点击即可切权限/切模型/切工作区/刷状态/看预算/触发 Dreaming，不刷屏、零 Token、预算熔断时照常可用；契约保持厂商中立，未来企微/Slack 触点可直接复用 | 需升 Channel ABI 至 v4（同步重编 `feishu-cdylib`），并在 `pi-plugin-feishu` 增加 `ControlPanel` 渲染与回调映射 |
| **路线 3：仅做 OS 运维壳层，手机控制做成 Agent Tool 走 LLM** | 不写控制命令层，靠自然语言调用管理 Tool | 无需记命令 | 看状态/余额也要等模型排队并烧 Token；预算 100% 熔断或模型网关异常时彻底失去远程控制入口 |

**选定结论**：用户明确选定 **路线 2**，优先手机端免打字、原位刷新的零 Token 交互操控体验，同时保持 `crates/pi-plugin` 100% 厂商中立。

---

## 5. 详细设计（Detailed Design）

### 5.1 `pi-plugin::channel` Channel ABI v4 扩展（`crates/pi-plugin`）

将 `CHANNEL_PLUGIN_ABI_VERSION` 从当前 `main` 的 `3` 升至 `4`，全部新增字段均带 `#[serde(default, skip_serializing_if = ...)]` 保持 JSON 线协议向后兼容：

1. **能力声明扩展 (`ChannelCapabilities`)**：
   - 新增 `pub control_panel: bool`（默认 `false`；`pi-plugin-feishu` 声明 `true`）。
2. **控制动作扩展 (`ControlAction`)**：
   ```rust
   pub enum ControlAction {
       Interrupt,
       Steer { text: String },
       AdoptSession { session_id: String },
       /// 文本斜杠命令（如 `/panel`、`/status`、`/mode auto`、`/model ...`）。
       Command { command: String },
       /// 交互式控制面板按钮或下拉选择器回调。
       PanelAction {
           action_id: String,
           #[serde(default, skip_serializing_if = "Option::is_none")]
           value: Option<String>,
       },
   }
   ```
3. **声明式控制面板 IR（渠道无关，零飞书专有字段）**：
   - `ControlPanel`：
     - `title: String`、`badge: Option<String>`、`summary_markdown: String`
     - `rows: Vec<ControlPanelRow>`：
       - `ControlPanelRow::Buttons { label: Option<String>, buttons: Vec<ControlPanelButton> }`（`action_id`、`value: Option<String>`、`label`、`style: OutboundButtonStyle`、`active: bool`）
       - `ControlPanelRow::Select { action_id: String, label: Option<String>, placeholder: String, selected_value: Option<String>, options: Vec<ControlSelectOption> }`（`label`、`value`）
   - `ControlToast { level: ControlToastLevel, message: String }`（`Info | Success | Warning | Error`）
   - `ControlReply { toast: Option<ControlToast>, updated_panel: Option<ControlPanel>, fallback_markdown: Option<String> }`
4. **同步回包与出站承载**：
   - `InboxReceipt` 新增 `pub sync_reply: Option<ControlReply>`（默认 `None`）；
   - `OutboundDelivery` 新增 `pub control_panel: Option<ControlPanel>`（默认 `None`；发送控制面板时 `body` 同步填充完整 Markdown 文本供不支持交互面板的渠道降级展示）。
5. **通用触点脱敏日志通道（`ChannelRuntimeContext`）**：
   - 新增 `ChannelLogLevel`（`Error | Warn | Info | Debug`）与 `ChannelLogSink` trait；
   - `ChannelRuntimeContext` 新增 `pub fn log(&self, level: ChannelLogLevel, component: &str, message: &str)`（未注入 sink 时安全 no-op，不污染单测 stdout/stderr）。

---

### 5.2 统一脱敏日志轮转、`logs` 与 `doctor`

#### 5.2.1 `DaemonLogWriter`（`domains/daemon/kernel/src/storage/log_writer.rs`）
- **单写者模型（消除父子进程轮转竞争）**：
  - `pi daemon run`（不论由 `launchd`、`systemd`、`pi daemon start` 还是前台直接运行）在进程内初始化全局 `DaemonLogWriter`，独占打开并轮转 `<agent_dir>/daemon/daemon.log`；
  - `pi daemon start` 仅在拉起子进程时将子进程的 `stderr` 接到受限管道用于捕捉启动前 panic/early-exit 报错并转写给用户；一旦 `daemon.sock` 就绪即释放句柄，避免与 `DaemonLogWriter` 竞争文件轮转。
- **轮转与权限策略**：
  - 单文件上限 `10 MiB`，保留最近 `3` 份归档（`daemon.log.1`、`daemon.log.2`、`daemon.log.3`）；
  - 每次创建/轮转前校验非软链接并强制设置 Unix `0600` 权限；
  - 输出格式：`2026-12-12T06:00:00Z [INFO] [feishu.ws] connected (service_id=101, ping=120s)`；
  - **强制脱敏层**：构造日志写入器时支持注册已知密钥集合（如 `app_secret`、`webhook_secret`），同时内置通用正则/模式擦除（`Bearer <token>`、`cli_...` 后的 secret 参数、`t-...` 飞书 `tenant_access_token`、`sk-...` API key），且业务埋点禁止打印用户 Prompt 与模型回复正文。
- **关键埋点清单**：
  - `daemon.lifecycle`：启动、停止、generation reload 成功/失败回滚、supervisor 重启退避；
  - `feishu.ws`：`/callback/ws/endpoint` 建连、休眠墙钟跳变探测、ping 15s 超时断链重连、优雅 drain；
  - `feishu.outbound`：CardKit 降级至 `PATCH`、限流重试（`429`/`99991400`）、`230071`/`230072` 回退、永久失败错误码；
  - `daemon.outbox` / `daemon.dream` / `daemon.control`：投递重试/死信、Dreaming 触发/0-Token 跳过/预算冷却/完成、Owner 权限模式切换与控制动作审计。

#### 5.2.2 `pi daemon logs` 与 `pi daemon doctor`（`apps/pi-cli`）
- **`pi daemon logs [-n <lines>] [-f|--follow]`**：
  - 默认输出最后 100 行；`-f` 轮询监听 `<agent_dir>/daemon/daemon.log`，通过比较文件 inode 与字节偏移自动感知日志轮转或截断并无缝续读。
- **`pi daemon doctor [--online] [--json]`**：
  - 默认离线模式（零网络请求、1 秒内完成），逐项输出 `PASS` / `WARN` / `FAIL` 与可执行修复提示：
    1. 目录与文件权限：`<agent_dir>/daemon/` (`0700`)、`daemon/home/` (`0700`)、`daemon.log` (`0600`)；
    2. `channels.json`：存在性、非软链接、`0600` 权限、JSON 合法性、`appSecret` / `appSecretEnv` 可解析性（绝不回显明文）；
    3. `state.db`：可打开、SQLite `PRAGMA quick_check`、schema 版本与已配对 Owner 列表；
    4. `budget.json` / `budget.db`：若配置了预算门禁，检查配置合法性与当前周期使用率（`>= 80%` 给 `WARN`，`>= 100%` 给 `WARN` 提示已熔断）；
    5. 模型配置：`models.json` 与默认模型是否可用；
    6. OS 服务托管状态：对应平台 `launchd` / `systemd --user` 单元是否已安装、指向的二进制路径是否存在且匹配当前 `pi`、Linux 下 `Linger` 是否开启；
    7. 运行态进程：`daemon.sock` 连通性、PID、Uptime、活跃 Channels、待处理审批与死信数；
  - **`--online` 可选探针**：调用 `pi-plugin-feishu::probe_connectivity(&options)`（脱敏）依次校验 `POST /open-apis/auth/v3/tenant_access_token/internal`、`GET /open-apis/bot/v3/info` 与 `POST /callback/ws/endpoint`，报告延迟、获得的 `bot_open_id` 及缺失权限提示。

---

### 5.3 双平台 OS 服务托管与休眠/断网快速重连

#### 5.3.1 `pi daemon service install / uninstall / start / restart / status [--json]`（`apps/pi-cli`）
- **实例标识隔离**：
  - 默认 `<agent_dir>`（`~/.pi/agent`）使用规范名称：macOS `io.pi-rs.daemon`（`~/Library/LaunchAgents/io.pi-rs.daemon.plist`），Linux `pi-daemon.service`（`~/.config/systemd/user/pi-daemon.service`）；
  - 非默认 `--agent-dir` 自动追加基于规范化路径的 8 位短哈希后缀（`io.pi-rs.daemon.<hash>` / `pi-daemon-<hash>.service`），支持同机隔离多实例且不互相覆盖。
- **与 `pi daemon start` / `stop` 及已有进程的衔接（设计裁定）**：
  - `service install` 若检测到目标 `<agent_dir>` 上已有未托管的 `pi-daemon` 正在运行，先通过 IPC（`DaemonIpcClient::stop`）优雅停止旧进程并等待 `daemon.lock` 释放，再启动 OS 服务，避免 `AlreadyRunning (75)` 冲突；
  - 一旦检测到对应 `<agent_dir>` 已安装 OS 服务，`pi daemon start` 自动委托给 `launchctl kickstart`（macOS）或 `systemctl --user start`（Linux）拉起托管实例（同时提供 `--direct` 仅用于排障直启），防止 `pi daemon stop` 后再跑 `pi daemon start` 留下不受 OS 托管的游离进程；
  - 同步提供 `pi daemon service start` / `pi daemon service restart` 显式运维命令。
- **致命退出码防死循环策略（`64` / `75` / `77` / `78`，设计裁定）**：
  - **Linux `systemd --user`**：在 `[Service]` 写入 `RestartPreventExitStatus=64 75 77 78`，致命配置/路径/锁/存储错误立即停机不循环拉起；
  - **macOS `launchd`**：由于 `launchd` 不支持按退出码排除，生成的 plist 传入内部标记 `--service-managed` 并配置 `ThrottleInterval = 30`；在 `--service-managed` 模式下，当 `run_supervisor_with_options` 返回不可重试致命退出（`64`/`75`/`77`/`78`）时，先将脱敏错误写入 `daemon.log` 与 `<agent_dir>/daemon/service-error.txt`（`0600`，下次成功启动时自动清理），再以退出码 `0` 退出使 `KeepAlive = { SuccessfulExit = false }` 干净停机；`pi daemon service status` 与 `pi daemon doctor` 读取并高亮展示 `service-error.txt`。异常崩溃/panic（非 0 / 信号）仍由 `launchd` 自动重启。
- **macOS `launchd` LaunchAgent 规范**：
  - `ProgramArguments`：`[<current_exe_canonical>, "--agent-dir", <agent_dir>, "daemon", "run", "--service-managed"]`（如指定 `--permission-mode` 或 `--idle-ttl-ms` 则按参数传入）；
  - `RunAtLoad = true`、`ThrottleInterval = 30`、`KeepAlive = { SuccessfulExit = false }`；
  - `EnvironmentVariables`：仅捕获非敏感基础环境（`PATH`、`HOME`、`LANG`、`PI_AGENT_DIR`），**绝不把 `FEISHU_APP_SECRET`、`PI_DAEMON_WEBHOOK_SECRET` 或任何 `*_API_KEY` 写入 plist**；若检测到用户正依赖环境变量提供飞书密钥，安装时打印明确提示建议改为 `0600` `channels.json`；
  - 使用 `launchctl bootout gui/<uid>/<label>`（幂等忽略未加载）+ `launchctl bootstrap gui/<uid> <plist_path>` 生效；`uninstall` 执行 `bootout` 并删除 plist。
- **Linux `systemd --user` 规范**：
  - `[Unit]`：`Description=pi-rs Always-On Daemon`、`After=network-online.target`、`Wants=network-online.target`；
  - `[Service]`：`Type=simple`、`ExecStart=<escaped_args>`、`Restart=on-failure`、`RestartSec=3`、`RestartPreventExitStatus=64 75 77 78`、`Environment=PATH=...`、`Environment=PI_AGENT_DIR=...`（同样绝不写入明文密钥）；
  - `[Install]`：`WantedBy=default.target`；
  - `install` 执行 `systemctl --user daemon-reload` + `systemctl --user enable --now <unit>`，并探测 `loginctl show-user <user> -p Linger`：若为 `Linger=no`，打印警告及可执行命令 `loginctl enable-linger <user>`（避免 SSH 退出后用户级 systemd 停止守护进程）；
  - 若当前 Linux 环境无运行中的 `systemd --user` D-Bus（如极简容器），优雅写入 unit 文件并输出手工启用说明而不 panic。

#### 5.3.2 飞书 WebSocket 休眠唤醒与切网秒级重连（`ws_client.rs`）
- 在 `run_ws_session` 中新增两个轻量保护机制：
  1. **墙钟跳变检测（应对 macOS 合盖休眠 `Instant` 暂停）**：
     - 维护 `last_wall_clock: SystemTime` 与 `wake_check_interval = 5s`；每次 5s 检查若 `SystemTime::now().duration_since(last_wall_clock)` 超过 `15s`（即实际经过时间比 5s tick 多出 > 10s，说明主机曾休眠/挂起），立刻触发一次主动探测 `ping` 并进入短超时等待，记录 `[WARN] [feishu.ws] wall-clock jump detected; probing connection`。
  2. **Ping 后短超时判死（应对切 Wi-Fi / NAT 静默断链）**：
     - 每次发送 `FRAME_METHOD_CONTROL` `ping` 后，立即可选记录 `pong_deadline = Instant::now() + min(15s, ping_interval)`；
     - 若在 `pong_deadline` 前收到 `pong`（或任意有效数据帧），清除 `pong_deadline` 并刷新 `stale_deadline`；若超时仍未收到 `pong`，不等完整 `2 * PingInterval`（240s），直接断开并重新调用 `/callback/ws/endpoint` 建连。
  - **测试覆盖**：单元测试注入可调 `wake_check_interval` / `pong_timeout` 验证 15s（测试中缩短为 100ms）无 pong 即重连且重拉 endpoint URL。

---

### 5.4 宿主控制派发与交互式控制面板状态机

#### 5.4.1 同步零-Token 路由路径（`domains/daemon/kernel` + `domains/daemon`）
1. **入站识别**：
   - 在 `pi-plugin-feishu/src/inbound.rs` 中，识别 `text`/`post` 里的控制指令前缀（`/panel`、`/status`、`/mode`、`/model`、`/workspace`、`/budget`、`/dream`、`/approvals`、`/jobs`、`/help`，大小写不敏感，带参数如 `/mode bypass`、`/model openai/gpt-5`、`/workspace pi-rs`、`/dream force`）映射为 `InboundKind::Control { action: ControlAction::Command { command } }`；
   - 在 `handle_card_action_trigger` 中新增 `kind == "panel"` 分支：提取 `action_id` 与 `value`（`select_static` 优先取 `event.action.option`，`button` 取 `action_value["value"]`），映射为 `InboundKind::Control { action: ControlAction::PanelAction { action_id, value } }`；
   - 保持对 `/stop` → `ControlAction::Interrupt` 与 `/adopt <id>` → `ControlAction::AdoptSession` 的原快路径不变。
2. **Owner 强鉴权与同步执行（`NotifyingInboxSink::admit`）**：
   - 收到 `ControlAction::Command` 或 `ControlAction::PanelAction` 时，**先在 `PairingService` 校验 Owner 身份**；非 Owner 直接返回 `Ok(InboxReceipt::ignored())`（零状态变更，飞书仅回警告 toast、不带 `card`）；
   - Owner 校验通过后，**不入队 `inbox_events` 也不等待活跃会话租约**，直接调用 `DaemonSessionHost::handle_control_action(&thread, action, now_ms)`（外包 `2.5s` 超时保护飞书 3s ACK 红线）：
     - 若为 `PanelAction`：将 `ControlReply` 放入 `InboxReceipt.sync_reply` 同步返回，飞书立即以 `{ "toast", "card" }` 在 `<3s` 内原位刷新当前卡片；
     - 若为 `Command`：将 `ControlReply` 构造为 `OutboundDelivery`（`level: OutboundLevel::DirectReply`，`body = fallback_markdown`，`control_panel = updated_panel`）直接写入 Outbox 并立即唤醒 `OutboxDispatcher` 投递单张卡片（不产生流式卡片）。
   - **幂等保护**：复用 `InboundEnvelope.dedupe_key` 做轻量内存 TTL 去重（60s），避免飞书网络抖动重推导致同一控制命令执行两次或发两张面板卡片。

#### 5.4.2 面板动作与并发安全规则（`domains/daemon/src/host/control_panel.rs`）
定义紧凑的 `action_id` 协议（渠道无关）：

| `action_id` | 触发来源 | 行为与并发/持久规则 |
| --- | --- | --- |
| `panel:refresh` / `/panel` / `/status` | 按钮或斜杠 | 拼装主面板快照（运行时长、channel gen、权限模式含是否运行时覆盖、当前线程模型、当前工作区、预算概要、Dreaming 状态、待审批与定时任务计数）。 |
| `panel:view`（`value`: `main` \| `budget` \| `jobs_approvals`） | 按钮或 `/budget` `/jobs` `/approvals` | 原位切换当前卡片的视图：主面板 / 预算详情（周期上限、滑动窗口、按 provider 明细，零敏感密钥） / 定时任务与待审批列表（含 `[← 返回主面板]` 按钮）。 |
| `panel:mode`（`value`: `plan` \| `default` \| `acceptEdits` \| `auto` \| `dontAsk` \| `bypass`） | 按钮或 `/mode [m]` | 更新共享 `permission_config` 的 `mode` 为**运行时覆盖**（内存生效，立即影响所有活跃与新建会话；`pi daemon reload` 或重启后恢复 `channels.json` / `settings.json` 配置默认值）。面板标注 `（运行时）` 徽标；不带参数 `/mode` 直接打开主面板。 |
| `panel:model`（`value`: `<provider>/<model_id>`） | 下拉框或 `/model [p/m]` | 校验目标模型存在于离线模型目录（`load_offline_model_catalog`）中。若该线程当前有运行中任务（`!is_idle`），拒绝修改并返回警告 toast（`"当前会话正在执行任务，请等待完成或先 /stop 后再切换模型"`）；若该线程有**内存缓存中的空闲会话**，立即调用 `set_model_with_hooks` 切换并写入 `.jsonl`；若该线程尚未建会话或已被 `idle_ttl` 淘汰落盘（休眠态，设计裁定），**不**在 2.5s 回调内冷启动 MCP/会话，而是写入线程级待生效模型覆盖并在面板立即显示，于下次唤醒加载会话时自动调用 `set_model_with_hooks` 持久化进 `.jsonl`。 |
| `panel:workspace`（`value`: `<preset_name>` \| `__clear__`） | 下拉框或 `/workspace [name]` | 若线程当前有运行中任务，拒绝并返回警告 toast；若空闲，校验 preset 存在（或清空绑定），更新当前线程会话的 `DaemonSessionState` 工作区绑定（默认只读模式进入，具体写隔离仍由 `workspace_enter(isolated_worktree)` 与权限模式把关）。 |
| `panel:dream`（`value`: `auto` \| `force`） | 按钮或 `/dream [force]` | `<100ms` 快速预检：若已有 Dreaming 在跑返回 info toast；若非 force 且无增量会话活动，0-Token 立即返回跳过提示；否则后台 `tokio::spawn` 执行 `run_dream`，`<100ms` 返回同步 toast `"🧠 已启动后台 Dreaming 整理"` + 面板更新，完成后向当前线程发送简洁摘要。 |
| `/help` | 斜杠命令 | 返回可用指令清单卡片（含打开 `/panel` 的提示）。 |

- **下拉选项上限与排序**：
  - 模型下拉（飞书 `select_static` 上限 100 项）：按「当前线程模型 → `settings.json` `scopedModels` → 其他可用目录模型」去重排序，最多取前 **60** 项（超过时在下拉说明或提示中告知可用 `/model <provider>/<id>` 精确指定）；
  - 工作区下拉：列出 `workspaces.json` + `extra_presets` 前 **60** 项，并在末尾附带 `清除工作区绑定`（`__clear__`）选项。
- **只读任务查询**：在 `pi-plugin-schedule` 新增只读导出函数 `pub fn list_jobs(store_dir: &Path) -> Result<Vec<Job>>`（不获取任务执行锁），供控制面板和 `doctor` 安全读取定时任务列表。

#### 5.4.3 飞书 Schema 2.0 面板渲染（`pi-plugin-feishu/src/cards.rs`）
- `build_control_panel_card_json(thread: &ThreadKey, panel: &ControlPanel) -> Value`：
  - `schema: "2.0"`、`config: { wide_screen_mode: true, update_multi: true }`；
  - `header`：标题 + 状态徽标；
  - `body.elements`：
    - `markdown` 摘要区；
    - `Buttons` 行：使用 Schema 2.0 `column_set`（或换行分排，每排最多 3 个按钮适配手机窄屏防挤压），当前 `active == true` 的按钮使用 `type: "primary"` + `✓ ` 前缀高亮，每个按钮带 `behaviors: [{ "type": "callback", "value": { "kind": "panel", "action_id": ..., "value": ..., "channel_id": ..., "conversation_id": ..., "thread_id"?: ... } }]`；
    - `Select` 行：可选 `markdown` 标签 + Schema 2.0 `select_static`（`placeholder`、`initial_option`、`options: [{ text: plain_text, value }]`、`behaviors: [{ "type": "callback", "value": { "kind": "panel", "action_id": ..., "channel_id": ..., "conversation_id": ..., "thread_id"?: ... } }]`）。
- **回包契约**：`inbound.rs` 收到 `InboxReceipt { sync_reply: Some(reply) }` 时，若 `reply.updated_panel` 为 `Some(panel)` 则返回 `{ "toast": ..., "card": { "type": "raw", "data": build_control_panel_card_json(&thread, &panel) } }`；若仅返回 `toast`（如并发忙拒或 Dreaming 跳过），仅返回 `{ "toast": ... }` 保持原卡片完整。

---

## 6. 留给实现者自行决定的工程细节（Left to the Builder）

以下实现细节无需再向用户确认，由实施阶段按工程最佳实践决定：
- `launchd` plist 的 XML 转义辅助与 `systemd` unit 的 shell-quoting 转义实现细节（需补完整单元测试覆盖含空格路径）；
- `DaemonLogWriter` 内部缓冲/锁粒度与脱敏正则/子串替换的精确实现；
- 控制面板按钮在 `column_set` 中按 3 列分排的具体视觉间距与图标选择；
- `ControlPanel` 60 秒内存去重缓存的数据结构与淘汰容量；
- 宿主内待生效的“未建会话线程模型/工作区覆盖”的存储位置（内存 map 或轻量 sidecar，按最小复杂度决定）。

---

## 7. 验收标准（Acceptance Criteria）

1. **AC #1（Channel ABI v4 与依赖边界）**：`CHANNEL_PLUGIN_ABI_VERSION == 4`、`NATIVE_PLUGIN_ABI_VERSION == 45`；`feishu-cdylib` 可编译并导出 v4 描述符，宿主拒绝 v3 旧产物；`crates/pi/tests/dependency_graph.rs` 全绿；`pi-plugin-feishu` 生产依赖零 `pi-daemon`/`pi-coding`。
2. **AC #2（双平台 OS 服务托管）**：`pi daemon service install / start / restart / status / uninstall` 在 macOS plist（含 `--service-managed` + `ThrottleInterval` + 致命退出写入 `service-error.txt` 并以 0 退出防死循环）与 Linux `systemd --user`（含 `RestartPreventExitStatus=64 75 77 78` 与 `Linger=no` 提示）模板生成、多 `--agent-dir` 哈希隔离、`service install` 接管已有进程、`pi daemon start` 委托托管服务、绝不写入明文密钥均有单元测试覆盖。
3. **AC #3（休眠/切网快速重连）**：Mock WS 测试证明墙钟跳变与 ping 后短超时（未收到 pong）均会提前断链重连并重新请求 `/callback/ws/endpoint`，无需等待完整 `2 * PingInterval`。
4. **AC #4（脱敏轮转日志、`logs` 与 `doctor`）**：`DaemonLogWriter` 按阈值轮转最多 3 份归档且全 `0600`、对 `app_secret`/`tenant_access_token`/`Bearer` 100% 脱敏；`pi daemon logs -f` 跨轮转不中断；`pi daemon doctor --json` 离线检查覆盖 7 项诊断项且 `--online` 针对 Mock 飞书服务器返回连通性与 `bot_open_id`。
5. **AC #5（飞书交互控制面板端到端）**：离线 Mock Feishu E2E 证明：
   - Owner 发 `/panel` 收到 Schema 2.0 交互卡片（含权限按钮组、模型与工作区 `select_static`、刷新/Dream/预算/任务按钮），零 LLM 调用；
   - 点击 `[Bypass]` / `[Auto]` 按钮在 `<3s` 内返回同步 toast + 原位更新后的面板卡片，后续工具执行立即按新权限档位生效，且 `pi daemon reload` 后恢复配置默认档位；
   - 通过 `select_static` 切换模型与工作区在 `<3s` 内原位生效；线程运行中点击切换模型/工作区返回警告 toast 且不破坏在途任务；
   - 预算 100% 熔断状态下 `/panel`、`/budget` 和点击 `[💰 预算详情]` 仍正常秒回；
   - 点击 `[🧠 立即 Dream]` 在 `<3s` 内返回同步回包不阻塞 WS ACK；
   - 非 Owner 点击任意控制面板按钮/下拉框返回无 `card` 字段的警告 toast 且零状态变更。
