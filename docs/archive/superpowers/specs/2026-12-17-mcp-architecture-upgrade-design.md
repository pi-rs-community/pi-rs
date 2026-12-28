# MCP 架构升级设计：`crates/pi-mcp` + `plugins/features/pi-plugin-mcp`

## 1. 背景与动机

当前工作区中的 MCP 相关代码分布在两个 feature plugin crate 中：

- `plugins/features/pi-plugin-mcp`：既包含底层的 MCP 协议/传输/OAuth/配置/连接监督与工具投影（`runtime`、`auth`、`config`、`supervisor`、`projection`），又包含产品层的 `McpLibrary`、`/mcp` 交互命令和 `pi-plugin-tool-search` 联动（`product`）。
- `plugins/features/pi-plugin-mcp-session`：本身并未实现 `pi_plugin::Plugin`，仅承载 `pi-plugin-mcp` 接入 `pi-session` / `pi-provider` / `pi-js-plugin` 的会话级编排胶水（连接池按 `LiveRuntimeScopeId` 隔离、凭据快照与新鲜度检测、JS 扩展动态挂载注册表、`prepare_programmatic_mcp`）。

这一结构导致了两处与 `pi-rs` 架构原则（依赖向内、职责归属单一）相悖的问题：

1. **依赖倒挂**：核心层 `crates/pi-acp` 和 `domains/daemon` 反向依赖了 `plugins/features/pi-plugin-mcp`，而它们实际只需要底层的 `McpToolSet`、传输与 OAuth 抽象。
2. **命名与职责错位**：真正承担“基础 MCP 库”角色的代码藏在 `plugins/features/pi-plugin-mcp` 里，而 `plugins/features/pi-plugin-mcp-session` 挂在 `plugins/features/` 下却不是一个插件，目前也仅有 `domains/coding` 消费。

## 2. 目标、非目标与反目标

### 目标
- 将纯 MCP 协议、传输、OAuth、配置解析、连接监督与工具/资源投影下沉到核心层 `crates/pi-mcp`，彻底消除 `crates/` 反向依赖 `plugins/features/` 的问题。
- 将 `plugins/features/pi-plugin-mcp` 聚焦为完整的 **Pi MCP 产品插件与会话集成层**，吸收原 `pi-plugin-mcp-session` 的全部会话编排能力。
- 删除 `plugins/features/pi-plugin-mcp-session`，减少 workspace 中的胶水 crate 数量。
- 保持所有用户可见行为、Pi v4 会话格式、MCP 协议一致性、热重载语义与测试覆盖 100% 不退化。

### 非目标
- 不改变 MCP 协议实现、传输层行为、OAuth 流程或 `/mcp` 命令交互语义。
- 不改变 `McpLibrary` 的磁盘 `mcp.json` 读写格式、trust 决策规则或 JS 扩展 `registerMcpServer` 语义。
- 不在本次重构中向 `crates/pi`（domain-neutral SDK）新增面向用户的 MCP 高层 API。

### 反目标
- **禁止**在 `crates/pi-mcp` 中引入对 `plugins/features/*`（包括 `pi-plugin-tool-search`）、`pi-session`、`pi-provider` 或 `pi-js-plugin` 的任何依赖。
- **禁止**保留兼容别名、弃用垫片或 `pi-plugin-mcp-session` 空壳 re-export（遵循 `AGENTS.md` Breaking changes 原则，同步更新所有工作区调用方与文档）。

## 3. 备选方案与取舍

| 方案 | 结构 | 权衡 | 结论 |
| --- | --- | --- | --- |
| **方案 A（采用）** | `crates/pi-mcp`（核心协议/传输/OAuth/配置/监督/工具投影） + `plugins/features/pi-plugin-mcp`（`/mcp` 产品插件 + `McpLibrary` + 原 `mcp-session` 会话编排），删除 `pi-plugin-mcp-session` | 需调整 5~6 个 crate 的依赖与导入，并解除 `projection` 对 `pi-plugin-tool-search` 的直接耦合；换来严格单向依赖 DAG、更少的 crate 和最贴合职责的分层 | **采用** |
| 方案 B | `crates/pi-mcp`（零 `pi-plugin` 依赖的纯协议） + `pi-plugin-mcp` + 保留/改名 `pi-mcp-session` | `crates/pi-acp` 依赖 `McpToolSet`（实现 `Plugin`），若 `McpToolSet` 不在 `pi-mcp`，`pi-acp` 仍需反向依赖插件层，且三个 crate 更碎 | 放弃 |
| 方案 C | 维持 `pi-plugin-mcp` 不动，将 `pi-plugin-mcp-session` 收编进 `domains/coding` | 改动最小，但无法解决 `crates/pi-acp` 反向依赖 `plugins/features/` 和 `pi-plugin-mcp` 角色混杂的问题 | 放弃 |

## 4. 目标架构与职责边界

### 4.1 依赖拓扑（严格单向 DAG）

```text
pi-core, pi-plugin (contracts), pi-shell
                │
                ▼
         crates/pi-mcp
        /       │       \
       ▼        ▼        ▼
   pi-acp    daemon   plugins/features/pi-plugin-mcp
                      (依赖 pi-mcp + pi-plugin-tool-search + pi-session
                       + pi-provider + pi-provider-catalog + pi-js-plugin)
                         │               │
                         ▼               ▼
                   domains/coding    apps/pi-cli
```

### 4.2 `crates/pi-mcp`（新建核心 crate）

- **定位**：domain-neutral、session-agnostic 的 MCP 核心库，封装协议、传输、OAuth、配置模型、连接监督与 `pi_plugin::Tool` / `McpToolSet` 投影。
- **包含模块**（迁自原 `plugins/features/pi-plugin-mcp/src/`）：
  - `runtime`：JSON-RPC 编解码、wire、`peer`/`service`/`subscription`/`discovery`、Streamable HTTP & stdio `transport`、`http_client`、`diagnostics`。
  - `auth`：`McpClientAuth`、`McpOAuthCredentialStore`、`McpCredentialRepository`（内存/文件实现）、`McpProviderTokenResolver`、`McpCredentialWatch`、`McpOAuthHost` / `login` / `refresh`（`rmcp` 仅用于 OAuth 发现/注册/换票）。
  - `config`：`mcp.json` 文档解析、静态校验、环境变量引用展开、`McpExposure` 策略与配置路径模型。
  - `supervisor`：`McpSupervisor`、`McpGenerationReadiness`、弱引用租约、懒重连与连接槽管理。
  - `projection`：`McpToolSet`、`McpServerConfig`、`McpTransport`、`McpToolDescriptor`、资源工具、结果投影、命名与输出 schema，以及原 `product/directory.rs`（纯 `mcp_servers` prompt 段落渲染与 `BeforeAgentStartPatch` 辅助，迁为 `projection::directory`）。
- **解耦要点**：
  - 移除 `projection/client/tools.rs` 对 `pi_plugin_tool_search::tool_search_tool()` 的硬编码依赖。`McpToolSet::plugin()` 只注册 MCP 工具与资源工具；暴露 `McpToolSet::needs_tool_search(&self) -> bool`（以及按需的 `plugin_with_tool_search` 或由上层 `McpProductPlugin` 在 `register()` 中按开关注册 `pi_plugin_tool_search::tool_search_tool()`）。
  - 向 `pi-plugin-mcp` 暴露必要的构建/监督公开接口（如 `projection`、`supervisor`、`config`、`auth`、`directory` 的最小稳定表面），使 `pi-plugin-mcp` 通过正常公开 API 构建 `McpLibrary` 与 `McpProductPlugin`。

### 4.3 `plugins/features/pi-plugin-mcp`（重构为完整插件与会话集成层）

- **定位**：Pi 的第一方 MCP Feature Plugin，统一负责产品层管理（`McpLibrary`、`/mcp` 命令、`tool_search` 联动）以及 Session/Generation 生命周期编排。
- **包含模块**：
  - `library`（原 `product/library`）：`McpLibrary`、`McpScope`、`McpDocument`、`McpServerDefinition`、`McpExtensionServerDefinition`、`McpInspection`、`McpServerReport`、`McpServerState`、`PreparedMcpGeneration` 等。
  - `plugin`（原 `product/plugin`）：`McpProductPlugin`、`/mcp` 交互命令与补全、`register()` 中在 `register_tool_search && needs_tool_search` 时注册 `pi_plugin_tool_search::tool_search_tool()`。
  - `session`（原 `plugins/features/pi-plugin-mcp-session/src/`）：
    - `auth`：`McpCredentialSnapshot`、`RadiusGatewayLookup`、`build_mcp_client_auth`、`programmatic_mcp_client_auth`。
    - `cache`：`McpSessionCache`、`McpToolSelectionBinding`。
    - `dynamic`：`DynamicMcpRegistry`、`DynamicMcpCandidate`、`DynamicMcpPreparation`。
    - `prepare`：`PreparedMcpSessionGeneration`、`ProgrammaticMcpInput`、`filtered_restored_mcp_selection`、`prepare_programmatic_mcp`、`supervise_mcp_library`。
- **导出策略**：crate root 导出产品层与 session 编排层符号；底层 MCP 核心类型由调用方直接从 `pi_mcp` 导入（不做多余的兼容 re-export）。

### 4.4 删除 `plugins/features/pi-plugin-mcp-session`

- 删除目录 `plugins/features/pi-plugin-mcp-session/`。
- 从根 `Cargo.toml` 的 `workspace.members` 和 `workspace.dependencies` 中移除 `pi-plugin-mcp-session`，新增 `crates/pi-mcp` 和 `pi-mcp`。

### 4.5 工作区调用方与文档调整

| 包/文件 | 变更 |
| --- | --- |
| `crates/pi-acp` | 依赖改为 `pi-mcp`（移除 `pi-plugin-mcp`）；更新导入路径 `pi_plugin_mcp::` → `pi_mcp::` |
| `domains/daemon` | 依赖改为 `pi-mcp`（移除 `pi-plugin-mcp`）；更新导入路径 `pi_plugin_mcp::` → `pi_mcp::` |
| `apps/pi-cli` | 新增 `pi-mcp` 依赖（OAuth host / credential store / transport / exposure 等核心类型），保留 `pi-plugin-mcp`（用于 `McpLibrary` 与 `pi mcp` 管理命令） |
| `domains/coding` | 移除 `pi-plugin-mcp-session` 依赖，新增 `pi-mcp` 依赖（核心类型），保留 `pi-plugin-mcp`（`McpLibrary` + 原 `mcp-session` 会话编排符号） |
| `packages/pi/test/release.test.ts` | 更新 workspace crate 清单（移除 `pi-plugin-mcp-session`，按清单规则补齐 `pi-mcp`） |
| `docs/architecture.md`、`README.md`、`README.zh-CN.md`、`domains/coding/README.md`、`packages/pi/docs/coding.md` | 更新架构说明、依赖图和 crate 职责表，记录从单 crate 演进为 `crates/pi-mcp` + `plugins/features/pi-plugin-mcp` 的决策 |

## 5. 留给实施阶段的细节决策

- `crates/pi-mcp` 向 `pi-plugin-mcp` 暴露的内部模块可见性（例如 `config::policy`、`projection` 内部构造器、测试辅助等）以最小公开面为原则，避免把纯内部实现细节泛化为不稳定公共 API。
- 原 `plugins/features/pi-plugin-mcp/tests/` 中的集成测试按测试对象拆分：协议/传输/OAuth/工具投影/资源测试迁至 `crates/pi-mcp/tests/`，涉及 `McpLibrary` / `/mcp` / `tool_search` / session 编排的测试留在 `plugins/features/pi-plugin-mcp/tests/`。
- 完成后需运行完整 workspace 门禁（`cargo fmt --all -- --check`、`cargo test --workspace`、`cargo clippy --workspace --all-targets -- -D warnings`、`git diff --check` 以及 `packages/pi` 相关测试）。
