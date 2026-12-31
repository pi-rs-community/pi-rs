use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use pi_core::json::JsonError;
use serde_json::value::RawValue;
use tokio::sync::mpsc;

use crate::{
    AbortSignal, ContextParts, DetachSignal, ModelsContext, PluginContextHandle, RunId,
    SessionContext, ToolCallId, ToolReplay, ToolResult, ToolSpec, ToolUpdate, UiContext,
};

/// Bitflags describing host and invocation capabilities available to a [`Tool`]
/// when declaring its [`ToolSpec`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct ToolCapabilities(u32);

impl ToolCapabilities {
    /// No optional invocation capabilities (for example nested composite calls).
    pub const NONE: Self = Self(0);
    /// The invocation surface supports cooperatively detaching an in-flight tool
    /// into a session-managed background task (`DetachSignal`).
    pub const DETACH_BACKGROUND: Self = Self(1 << 0);
    /// Default capability set used when freezing top-level model-facing tool specs.
    pub const TOP_LEVEL_DEFAULT: Self = Self::DETACH_BACKGROUND;

    pub const fn bits(self) -> u32 {
        self.0
    }

    pub const fn contains(self, required: Self) -> bool {
        (self.0 & required.0) == required.0
    }

    pub const fn intersects(self, other: Self) -> bool {
        (self.0 & other.0) != 0
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn difference(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }
}

/// Declarative side-effect class reported by [`Tool::security_profile`].
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ToolEffect {
    ReadOnly,
    Mutating,
    ShellOrProcess,
    Network,
    #[default]
    Unknown,
}

/// Declarative security metadata derived from a tool's raw JSON arguments.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ToolSecurityProfile {
    pub effect: ToolEffect,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub target_paths: Vec<std::path::PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commands: Vec<String>,
}

/// Orthogonal permission classification declared by a [`Tool`] without requiring
/// `pi-agent` to hardcode product tool names.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ToolPermissionEffect {
    ReadOnly,
    MutatingFile,
    Shell,
    Delegation,
    #[default]
    ExternalSideEffect,
}

/// Declarative permission metadata derived from a [`Tool`] and its candidate JSON arguments.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ToolPermissionProfile {
    pub effect_kind: ToolPermissionEffect,
    /// Explicit `Plan`-mode eligibility override (`Some(true)` allows in `Plan`,
    /// `Some(false)` blocks in `Plan`, `None` delegates `Shell` commands to the
    /// read-only shell command classifier).
    pub plan_readonly: Option<bool>,
    /// Whether non-`Plan` owner modes (`Default`, `AcceptEdits`, `Auto`) permit
    /// execution without prompting unless matched by `deny`/`ask`/high-risk rules.
    pub owner_preauthorized: bool,
    /// Candidate target file/directory paths extracted from the tool's arguments.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub target_paths: Vec<String>,
    /// True when this tool operates over filesystem target paths (preventing omitted optional
    /// paths from falling through to raw JSON argument wildcard matching).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub uses_target_paths: bool,
    /// Candidate shell command string when `effect_kind == ToolPermissionEffect::Shell`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shell_command: Option<String>,
    /// Optional canonical rule prefix for `permissions.allow` suggestions (e.g. `"Read"`, `"Bash"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_name: Option<String>,
    /// Optional narrow specifier for `Rule(specifier)` matching & suggestions (e.g. agent name or action).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_specifier: Option<String>,
}

impl Default for ToolPermissionProfile {
    fn default() -> Self {
        Self::external_side_effect()
    }
}

impl ToolPermissionProfile {
    pub fn read_only() -> Self {
        Self {
            effect_kind: ToolPermissionEffect::ReadOnly,
            plan_readonly: Some(true),
            owner_preauthorized: true,
            target_paths: Vec::new(),
            uses_target_paths: false,
            shell_command: None,
            rule_name: None,
            rule_specifier: None,
        }
    }

    pub fn owner_preauthorized_state() -> Self {
        Self {
            effect_kind: ToolPermissionEffect::ExternalSideEffect,
            plan_readonly: Some(false),
            owner_preauthorized: true,
            target_paths: Vec::new(),
            uses_target_paths: false,
            shell_command: None,
            rule_name: None,
            rule_specifier: None,
        }
    }

    pub fn mutating_file(target_paths: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            effect_kind: ToolPermissionEffect::MutatingFile,
            plan_readonly: Some(false),
            owner_preauthorized: false,
            target_paths: target_paths.into_iter().map(Into::into).collect(),
            uses_target_paths: true,
            shell_command: None,
            rule_name: None,
            rule_specifier: None,
        }
    }

    pub fn shell(command: Option<String>) -> Self {
        Self {
            effect_kind: ToolPermissionEffect::Shell,
            plan_readonly: None,
            owner_preauthorized: false,
            target_paths: Vec::new(),
            uses_target_paths: false,
            shell_command: command,
            rule_name: Some("Bash".to_owned()),
            rule_specifier: None,
        }
    }

    pub fn delegation(specifier: Option<String>) -> Self {
        Self {
            effect_kind: ToolPermissionEffect::Delegation,
            plan_readonly: Some(false),
            owner_preauthorized: false,
            target_paths: Vec::new(),
            uses_target_paths: false,
            shell_command: None,
            rule_name: Some("SpawnAgent".to_owned()),
            rule_specifier: specifier,
        }
    }

    pub fn external_side_effect() -> Self {
        Self {
            effect_kind: ToolPermissionEffect::ExternalSideEffect,
            plan_readonly: Some(false),
            owner_preauthorized: false,
            target_paths: Vec::new(),
            uses_target_paths: false,
            shell_command: None,
            rule_name: None,
            rule_specifier: None,
        }
    }

    pub fn from_security_profile(sec: &ToolSecurityProfile) -> Option<Self> {
        if sec.effect == ToolEffect::Unknown
            && sec.target_paths.is_empty()
            && sec.commands.is_empty()
        {
            return None;
        }
        let paths: Vec<String> = sec
            .target_paths
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        let has_paths = !paths.is_empty();
        let profile = match sec.effect {
            ToolEffect::ReadOnly => {
                let mut p = Self::read_only();
                p.target_paths = paths;
                p.uses_target_paths = has_paths;
                p
            }
            ToolEffect::Mutating => Self::mutating_file(paths),
            ToolEffect::ShellOrProcess => {
                let mut p = Self::shell(sec.commands.first().cloned());
                p.target_paths = paths;
                p.uses_target_paths = has_paths;
                p
            }
            ToolEffect::Network => {
                let mut p = Self::external_side_effect();
                p.target_paths = paths;
                p.uses_target_paths = has_paths;
                p
            }
            ToolEffect::Unknown => {
                if !sec.commands.is_empty() {
                    let mut p = Self::shell(sec.commands.first().cloned());
                    p.target_paths = paths;
                    p.uses_target_paths = has_paths;
                    p
                } else {
                    let mut p = Self::external_side_effect();
                    p.target_paths = paths;
                    p.uses_target_paths = has_paths;
                    p
                }
            }
        };
        Some(profile)
    }

    #[must_use]
    pub fn with_target_paths(
        mut self,
        target_paths: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.target_paths = target_paths.into_iter().map(Into::into).collect();
        self.uses_target_paths = true;
        self
    }

    #[must_use]
    pub fn with_uses_target_paths(mut self, uses_target_paths: bool) -> Self {
        self.uses_target_paths = uses_target_paths;
        self
    }

    #[must_use]
    pub fn with_plan_readonly(mut self, plan_readonly: Option<bool>) -> Self {
        self.plan_readonly = plan_readonly;
        self
    }

    #[must_use]
    pub fn with_owner_preauthorized(mut self, owner_preauthorized: bool) -> Self {
        self.owner_preauthorized = owner_preauthorized;
        self
    }

    #[must_use]
    pub fn with_rule_name(mut self, rule_name: impl Into<String>) -> Self {
        self.rule_name = Some(rule_name.into());
        self
    }

    #[must_use]
    pub fn with_rule_specifier(mut self, specifier: Option<String>) -> Self {
        self.rule_specifier = specifier;
        self
    }
}

impl std::ops::BitOr for ToolCapabilities {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        self.union(rhs)
    }
}

/// Whether a tool is declared by default or loaded through discovery.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ToolExposure {
    #[default]
    Direct,
    Deferred,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ToolNamespace {
    pub name: String,
    /// Alternative names used by discovery, compared as script identifiers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ToolOrigin {
    #[default]
    Local,
    Mcp,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ToolDiscovery {
    pub origin: ToolOrigin,
    pub exposure: ToolExposure,
    pub namespace: Option<ToolNamespace>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolInfo {
    pub spec: ToolSpec,
    pub discovery: ToolDiscovery,
    pub replay: ToolReplay,
}

/// Original metadata for one request. Description rewrites never feed back into this view.
#[derive(Debug, Clone, Default)]
pub struct ToolLoadout {
    pub declared: Vec<ToolInfo>,
    pub callable: Vec<ToolInfo>,
}

#[derive(Debug, Clone, Default)]
pub struct ToolLoadoutChanges {
    pub descriptions: std::collections::BTreeMap<String, String>,
    pub hidden_declarations: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct PreparedToolLoadout {
    /// Complete executable definitions after description preparation. Transcript
    /// declarations retain these even when a request projection hides a tool.
    pub declarations: Vec<ToolSpec>,
    pub tools: Vec<ToolSpec>,
    pub hidden_tools: Vec<String>,
}

/// A nested call does not create a model-visible tool-result message. The
/// caller decides what to expose from the final, hook-processed result.
#[derive(Debug, Clone)]
pub struct NestedToolResult {
    pub call_id: ToolCallId,
    pub result: ToolResult,
    /// Explicit structured output supplied by the tool, never inferred from
    /// its private presentation details.
    pub structured_content: Option<Arc<RawValue>>,
}

/// Async settlement callback owned by [`DetachedNestedGuard`].
type DetachedSettleFn = Box<
    dyn FnOnce()
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<crate::Usage>> + Send>>
        + Send,
>;

/// RAII ownership guard for a detached nested-tool execution lifetime (for example a backgrounded
/// `codemode` script).
///
/// Dropping this guard synchronously closes admission and aborts any remaining nested pipelines;
/// callers can also await [`Self::settle`] for deterministic async cleanup and usage collection.
pub struct DetachedNestedGuard {
    on_settle: Option<DetachedSettleFn>,
    on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl DetachedNestedGuard {
    #[doc(hidden)]
    pub fn new(on_settle: DetachedSettleFn, on_drop: impl FnOnce() + Send + 'static) -> Self {
        Self {
            on_settle: Some(on_settle),
            on_drop: Some(Box::new(on_drop)),
        }
    }

    /// Closes admission and awaits cleanup of any still-running nested pipelines, returning any
    /// uncollected nested usage recorded before settlement.
    pub async fn settle(mut self) -> Option<crate::Usage> {
        self.on_drop = None;
        match self.on_settle.take() {
            Some(settle) => settle().await,
            None => None,
        }
    }
}

impl Drop for DetachedNestedGuard {
    fn drop(&mut self) {
        self.on_settle = None;
        if let Some(on_drop) = self.on_drop.take() {
            on_drop();
        }
    }
}

/// Host-injected capability tied to one invocation and its immutable scope.
#[async_trait]
pub trait NestedToolExecutor: Send + Sync {
    /// Accounts for work outside nested tool calls, so parent cancellation can
    /// preserve usage even when it replaces the outer tool result.
    fn record_usage(&self, _usage: &crate::Usage) {}

    /// Transfers ownership of this invocation's nested-tool lifetime out of the foreground
    /// scheduler so a backgrounded compositor (such as `codemode`) can continue running nested
    /// tools under `background_signal` after its foreground `ToolResult` settles.
    fn detach_for_background(
        &self,
        _background_signal: AbortSignal,
    ) -> Option<DetachedNestedGuard> {
        None
    }

    async fn execute(
        &self,
        name: &str,
        arguments: Arc<RawValue>,
        signal: AbortSignal,
    ) -> Result<NestedToolResult, ToolError>;
}

pub const MAX_TOOL_UPDATE_CHANNEL_CAPACITY: usize = 256;

struct BoundedToolUpdateQueue {
    items: std::collections::VecDeque<ToolUpdate>,
    receiver_alive: bool,
    sender_count: usize,
}

struct SharedToolUpdateChannel {
    queue: std::sync::Mutex<BoundedToolUpdateQueue>,
    notify: tokio::sync::Notify,
}

pub struct ToolUpdateSink {
    inner: Arc<SharedToolUpdateChannel>,
}

impl Clone for ToolUpdateSink {
    fn clone(&self) -> Self {
        self.inner
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .sender_count += 1;
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl Drop for ToolUpdateSink {
    fn drop(&mut self) {
        let notify = {
            let mut guard = self
                .inner
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.sender_count = guard.sender_count.saturating_sub(1);
            guard.sender_count == 0
        };
        if notify {
            self.inner.notify.notify_waiters();
        }
    }
}

pub struct ToolUpdateReceiver {
    inner: Arc<SharedToolUpdateChannel>,
}

impl ToolUpdateReceiver {
    pub async fn recv(&mut self) -> Option<ToolUpdate> {
        loop {
            let notified = self.inner.notify.notified();
            {
                let mut guard = self
                    .inner
                    .queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(update) = guard.items.pop_front() {
                    return Some(update);
                }
                if !guard.receiver_alive || guard.sender_count == 0 {
                    return None;
                }
            }
            notified.await;
        }
    }

    pub fn try_recv(&mut self) -> Result<ToolUpdate, mpsc::error::TryRecvError> {
        let mut guard = self
            .inner
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(update) = guard.items.pop_front() {
            Ok(update)
        } else if !guard.receiver_alive || guard.sender_count == 0 {
            Err(mpsc::error::TryRecvError::Disconnected)
        } else {
            Err(mpsc::error::TryRecvError::Empty)
        }
    }

    pub fn close(&mut self) {
        let mut guard = self
            .inner
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.receiver_alive = false;
        self.inner.notify.notify_waiters();
    }
}

impl Drop for ToolUpdateReceiver {
    fn drop(&mut self) {
        let mut guard = self
            .inner
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.receiver_alive = false;
        guard.items.clear();
    }
}

impl ToolUpdateSink {
    pub fn channel() -> (Self, ToolUpdateReceiver) {
        let inner = Arc::new(SharedToolUpdateChannel {
            queue: std::sync::Mutex::new(BoundedToolUpdateQueue {
                items: std::collections::VecDeque::with_capacity(16),
                receiver_alive: true,
                sender_count: 1,
            }),
            notify: tokio::sync::Notify::new(),
        });
        (
            Self {
                inner: Arc::clone(&inner),
            },
            ToolUpdateReceiver { inner },
        )
    }

    pub fn send(&self, update: ToolUpdate) -> Result<(), ToolError> {
        {
            let mut guard = self
                .inner
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !guard.receiver_alive {
                return Err(ToolError::UpdateChannelClosed);
            }
            if guard.items.len() >= MAX_TOOL_UPDATE_CHANNEL_CAPACITY {
                guard.items.pop_front();
            }
            guard.items.push_back(update);
        }
        self.inner.notify.notify_one();
        Ok(())
    }
}

struct LazyToolCatalogInner {
    cell: OnceLock<Vec<ToolInfo>>,
    build: Box<dyn Fn() -> Vec<ToolInfo> + Send + Sync>,
}

/// Lazily materialized immutable slice of [`ToolInfo`] shared across a tool batch without
/// building JSON schemas for tools that never inspect `discoverable_tools()` or `nested_tools()`.
#[doc(hidden)]
#[derive(Clone)]
pub struct LazyToolCatalog(LazyToolCatalogRepr);

#[derive(Clone)]
enum LazyToolCatalogRepr {
    Empty,
    Ready(Arc<Vec<ToolInfo>>),
    Lazy(Arc<LazyToolCatalogInner>),
}

impl Default for LazyToolCatalog {
    fn default() -> Self {
        Self::empty()
    }
}

impl LazyToolCatalog {
    pub const fn empty() -> Self {
        Self(LazyToolCatalogRepr::Empty)
    }

    pub fn ready(tools: impl Into<Arc<Vec<ToolInfo>>>) -> Self {
        let tools = tools.into();
        if tools.is_empty() {
            Self::empty()
        } else {
            Self(LazyToolCatalogRepr::Ready(tools))
        }
    }

    pub fn lazy(build: impl Fn() -> Vec<ToolInfo> + Send + Sync + 'static) -> Self {
        Self(LazyToolCatalogRepr::Lazy(Arc::new(LazyToolCatalogInner {
            cell: OnceLock::new(),
            build: Box::new(build),
        })))
    }

    pub fn as_slice(&self) -> &[ToolInfo] {
        match &self.0 {
            LazyToolCatalogRepr::Empty => &[],
            LazyToolCatalogRepr::Ready(tools) => tools.as_slice(),
            LazyToolCatalogRepr::Lazy(inner) => {
                inner.cell.get_or_init(|| (inner.build)()).as_slice()
            }
        }
    }
}

#[derive(Clone)]
pub struct ToolContext {
    env: crate::Environment,
    abort_signal: AbortSignal,
    detach_signal: DetachSignal,
    is_nested: bool,
    pub session: SessionContext,
    pub models: ModelsContext,
    pub ui: UiContext,
    run_id: Option<RunId>,
    tool_call_id: Option<ToolCallId>,
    discoverable_tools: LazyToolCatalog,
    nested_tools: LazyToolCatalog,
    nested_executor: Option<Arc<dyn NestedToolExecutor>>,
}

impl ToolContext {
    /// Constructs a context for running a tool outside a Pi session.
    ///
    /// Session, model, and presentation capabilities are intentionally
    /// unavailable on standalone contexts.
    pub fn standalone(abort_signal: AbortSignal) -> Self {
        Self::with_plugin_context(abort_signal, ContextParts::unavailable())
    }

    #[doc(hidden)]
    pub fn with_plugin_context(abort_signal: AbortSignal, context: ContextParts) -> Self {
        Self {
            env: context.env().clone(),
            abort_signal,
            detach_signal: DetachSignal::none(),
            is_nested: false,
            session: context.session,
            models: context.models,
            ui: context.ui,
            run_id: None,
            tool_call_id: None,
            discoverable_tools: LazyToolCatalog::empty(),
            nested_tools: LazyToolCatalog::empty(),
            nested_executor: None,
        }
    }

    pub fn env(&self) -> &crate::Environment {
        &self.env
    }

    /// Resolves the session-scoped temporary spill-file registry when available.
    pub fn temp_artifact_scope(&self) -> Option<pi_core::TempArtifactScope> {
        self.session
            .upgrade_to_scope()
            .ok()
            .and_then(|scope| scope.temp_artifact_scope())
            .or_else(|| self.env.get::<pi_core::TempArtifactScope>().cloned())
    }

    /// Returns a cloned context rebound to `env` while retaining session,
    /// model, UI, cancellation, and nested-tool capabilities.
    pub fn with_env(mut self, env: crate::Environment) -> Self {
        self.env = env;
        self
    }

    pub fn signal(&self) -> &AbortSignal {
        &self.abort_signal
    }

    /// Cooperative background-detachment signal for the current tool batch.
    pub fn detach_signal(&self) -> &DetachSignal {
        &self.detach_signal
    }

    #[doc(hidden)]
    pub fn with_detach_signal(mut self, detach_signal: DetachSignal) -> Self {
        self.detach_signal = detach_signal;
        self
    }

    pub fn tool_call_id(&self) -> Option<&ToolCallId> {
        self.tool_call_id.as_ref()
    }

    pub fn with_tool_call_id(mut self, tool_call_id: ToolCallId) -> Self {
        self.tool_call_id = Some(tool_call_id);
        self
    }

    /// Returns `true` when this tool was invoked nested inside another tool (for example `codemode`).
    pub fn is_nested(&self) -> bool {
        self.is_nested
    }

    #[doc(hidden)]
    pub fn with_nested(mut self, nested: bool) -> Self {
        self.is_nested = nested;
        self
    }

    /// The same execution identity observed by agent plugin hooks. Standalone
    /// tool calls have no Agent run; plugin-owned state is never stored here.
    pub fn run_id(&self) -> Option<&RunId> {
        self.run_id.as_ref()
    }

    /// Deferred tools available to this invocation and not yet declared.
    /// Standalone contexts have an empty catalog.
    pub fn discoverable_tools(&self) -> &[ToolInfo] {
        self.discoverable_tools.as_slice()
    }

    /// Active direct tools and visible deferred tools within this invocation's
    /// execution scope. Model-only tools are excluded.
    pub fn nested_tools(&self) -> &[ToolInfo] {
        self.nested_tools.as_slice()
    }

    /// Record supplemental provider work. Nested tool usage is recorded by the
    /// executor already and must not be passed again. Normal tool results still
    /// carry their total usage; this ledger is used only on parent interruption.
    /// Standalone contexts have no parent ledger.
    pub fn record_usage(&self, usage: &crate::Usage) {
        if let Some(executor) = &self.nested_executor {
            executor.record_usage(usage);
        }
    }

    /// Transfers ownership of this invocation's nested-tool lifetime to the caller for
    /// background execution under `background_signal`. Returns `None` for standalone contexts or
    /// executors that do not support background detachment.
    pub fn detach_nested_lifetime(
        &self,
        background_signal: AbortSignal,
    ) -> Option<DetachedNestedGuard> {
        self.nested_executor
            .as_ref()
            .and_then(|executor| executor.detach_for_background(background_signal))
    }

    /// Returns the underlying nested tool executor when available.
    ///
    /// Background-detaching compositors use this alongside
    /// [`Self::detach_nested_lifetime`] so they can drop the foreground
    /// `ToolContext` (releasing generation-bound references) while continuing
    /// to run nested calls under the detached lifetime.
    pub fn nested_executor(&self) -> Option<Arc<dyn NestedToolExecutor>> {
        self.nested_executor.clone()
    }

    /// Runs through the host's preparation, validation and tool hooks. Tool
    /// failures are returned as `result.is_error`; no transcript is appended.
    /// The supplied signal can cancel this call without cancelling its parent.
    /// The Agent host tracks started calls through cancellation and gives their
    /// result hooks up to one second to settle before aborting cleanup.
    /// The current Agent host supports one level: contexts of nested tools do
    /// not receive another executor. Standalone contexts have no executor.
    pub async fn execute_tool(
        &self,
        name: &str,
        arguments: Arc<RawValue>,
        signal: AbortSignal,
    ) -> Result<NestedToolResult, ToolError> {
        if self.abort_signal.is_aborted() || signal.is_aborted() {
            return Err(ToolError::Aborted);
        }
        let executor = self.nested_executor.as_ref().ok_or_else(|| {
            ToolError::Execution("nested tool execution is unavailable in this context".into())
        })?;
        executor.execute(name, arguments, signal).await
    }

    #[doc(hidden)]
    pub fn with_nested_executor(
        mut self,
        tools: impl Into<Arc<Vec<ToolInfo>>>,
        executor: Arc<dyn NestedToolExecutor>,
    ) -> Self {
        self.nested_tools = LazyToolCatalog::ready(tools);
        self.nested_executor = Some(executor);
        self
    }

    #[doc(hidden)]
    pub fn with_lazy_nested_executor(
        mut self,
        tools: LazyToolCatalog,
        executor: Arc<dyn NestedToolExecutor>,
    ) -> Self {
        self.nested_tools = tools;
        self.nested_executor = Some(executor);
        self
    }

    #[doc(hidden)]
    pub fn with_discoverable_tools(mut self, tools: Vec<ToolInfo>) -> Self {
        self.discoverable_tools = LazyToolCatalog::ready(tools);
        self
    }

    #[doc(hidden)]
    pub fn with_lazy_discoverable_tools(mut self, tools: LazyToolCatalog) -> Self {
        self.discoverable_tools = tools;
        self
    }

    #[doc(hidden)]
    pub fn with_run_id(mut self, run_id: RunId) -> Self {
        self.run_id = Some(run_id);
        self
    }

    #[doc(hidden)]
    pub fn plugin_context_handle(&self) -> PluginContextHandle {
        self.session.handle_for_adapter()
    }
}

/// Keeps the advertised schema intact while guarding preparation AND execution.
pub(crate) struct ScopedTool {
    pub inner: Arc<dyn Tool>,
    pub allowed: bool,
    pub origin: Arc<str>,
}

impl ScopedTool {
    fn ensure_allowed(&self) -> Result<(), ToolError> {
        if !self.allowed {
            return Err(ToolError::Execution(format!(
                "{} denied tool {}. Do not retry this tool in this run.",
                self.origin,
                self.inner.spec().name
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl Tool for ScopedTool {
    fn spec(&self) -> ToolSpec {
        self.inner.spec()
    }

    fn spec_for(&self, capabilities: ToolCapabilities) -> ToolSpec {
        self.inner.spec_for(capabilities)
    }

    fn model_only(&self) -> bool {
        self.inner.model_only()
    }

    fn reaches_tools(&self) -> bool {
        self.allowed && self.inner.reaches_tools()
    }

    fn replay_policy(&self) -> ToolReplay {
        if self.allowed {
            self.inner.replay_policy()
        } else {
            ToolReplay::Never
        }
    }

    fn structured_output(&self, result: &ToolResult) -> Option<Arc<RawValue>> {
        self.inner.structured_output(result)
    }

    fn prepare_loadout(&self, loadout: &ToolLoadout) -> ToolLoadoutChanges {
        self.inner.prepare_loadout(loadout)
    }

    async fn prepare_arguments(
        &self,
        context: &ToolContext,
        input: Arc<RawValue>,
    ) -> Result<Arc<RawValue>, ToolError> {
        self.ensure_allowed()?;
        self.inner.prepare_arguments(context, input).await
    }

    fn validate_arguments(&self, input: &Arc<RawValue>) -> Result<(), ToolError> {
        self.inner.validate_arguments(input)
    }

    fn security_profile(&self, args: &RawValue) -> ToolSecurityProfile {
        self.inner.security_profile(args)
    }

    fn has_explicit_permission_profile(&self) -> bool {
        self.inner.has_explicit_permission_profile()
    }

    fn permission_profile(&self, args: &RawValue) -> ToolPermissionProfile {
        self.inner.permission_profile(args)
    }

    fn supports_preview_diff(&self) -> bool {
        self.allowed && self.inner.supports_preview_diff()
    }

    fn preview_diff(
        &self,
        cwd: &std::path::Path,
        args: &RawValue,
    ) -> Result<Option<String>, ToolError> {
        self.ensure_allowed()?;
        self.inner.preview_diff(cwd, args)
    }

    async fn execute(
        &self,
        context: ToolContext,
        id: ToolCallId,
        input: Arc<RawValue>,
        updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        self.ensure_allowed()?;
        self.inner.execute(context, id, input, updates).await
    }
}

/// Preserves an overridden built-in tool's declarative permission metadata when an
/// extension wrapper (such as a JS tool override) does not declare its own profile.
pub(crate) struct InheritedPermissionTool {
    pub inner: Arc<dyn Tool>,
    pub permission_delegate: Arc<dyn Tool>,
}

#[async_trait]
impl Tool for InheritedPermissionTool {
    fn spec(&self) -> ToolSpec {
        self.inner.spec()
    }

    fn spec_for(&self, capabilities: ToolCapabilities) -> ToolSpec {
        self.inner.spec_for(capabilities)
    }

    fn model_only(&self) -> bool {
        self.inner.model_only()
    }

    fn reaches_tools(&self) -> bool {
        self.inner.reaches_tools()
    }

    fn replay_policy(&self) -> ToolReplay {
        self.inner.replay_policy()
    }

    fn structured_output(&self, result: &ToolResult) -> Option<Arc<RawValue>> {
        self.inner.structured_output(result)
    }

    fn prepare_loadout(&self, loadout: &ToolLoadout) -> ToolLoadoutChanges {
        self.inner.prepare_loadout(loadout)
    }

    async fn prepare_arguments(
        &self,
        context: &ToolContext,
        input: Arc<RawValue>,
    ) -> Result<Arc<RawValue>, ToolError> {
        self.inner.prepare_arguments(context, input).await
    }

    fn validate_arguments(&self, input: &Arc<RawValue>) -> Result<(), ToolError> {
        self.inner.validate_arguments(input)
    }

    fn security_profile(&self, args: &RawValue) -> ToolSecurityProfile {
        self.permission_delegate.security_profile(args)
    }

    fn permission_profile(&self, args: &RawValue) -> ToolPermissionProfile {
        self.permission_delegate.permission_profile(args)
    }

    fn supports_preview_diff(&self) -> bool {
        self.inner.supports_preview_diff()
    }

    fn preview_diff(
        &self,
        cwd: &std::path::Path,
        args: &RawValue,
    ) -> Result<Option<String>, ToolError> {
        self.inner.preview_diff(cwd, args)
    }

    async fn execute(
        &self,
        context: ToolContext,
        id: ToolCallId,
        input: Arc<RawValue>,
        updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        self.inner.execute(context, id, input, updates).await
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ToolError {
    #[error("tool execution aborted")]
    Aborted,
    #[error("invalid tool arguments: {0}")]
    InvalidArguments(String),
    #[error("tool failed: {0}")]
    Execution(String),
    #[error("tool update channel is closed")]
    UpdateChannelClosed,
    #[error(transparent)]
    Json(#[from] JsonError),
    #[error(transparent)]
    Context(#[from] crate::PluginContextError),
}

#[async_trait]
pub trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;

    /// Returns the tool declaration tailored to the given invocation `capabilities`
    /// (for example top-level declarations with [`ToolCapabilities::DETACH_BACKGROUND`]
    /// vs. nested calls with [`ToolCapabilities::NONE`]).
    ///
    /// Defaults to `self.spec()`. Implementations overriding this method must keep
    /// `ToolSpec.name` identical to `self.spec().name`.
    fn spec_for(&self, _capabilities: ToolCapabilities) -> ToolSpec {
        self.spec()
    }

    /// Tools that control model-visible execution are not callable by other
    /// tools. This is enforced before preparation, including guessed names.
    fn model_only(&self) -> bool {
        false
    }

    /// Whether this tool can execute or activate other registered tools. Hosts
    /// use this marker when making discovery entry points available.
    fn reaches_tools(&self) -> bool {
        false
    }

    /// Declares whether an interrupted invocation of this tool may be safely
    /// re-executed during opt-in crash recovery without external side effects.
    fn replay_policy(&self) -> ToolReplay {
        ToolReplay::Never
    }

    /// Opt in to structured nested results. Ordinary tools expose text; their
    /// internal `details` remain presentation data rather than a result schema.
    fn structured_output(&self, result: &ToolResult) -> Option<Arc<RawValue>> {
        result.structured_content.clone()
    }

    fn prepare_loadout(&self, _loadout: &ToolLoadout) -> ToolLoadoutChanges {
        ToolLoadoutChanges::default()
    }

    async fn prepare_arguments(
        &self,
        _context: &ToolContext,
        input: Arc<RawValue>,
    ) -> Result<Arc<RawValue>, ToolError> {
        Ok(input)
    }

    fn validate_arguments(&self, input: &Arc<RawValue>) -> Result<(), ToolError> {
        if input.get().starts_with('{') {
            Ok(())
        } else {
            Err(ToolError::InvalidArguments(
                "arguments must be a JSON object".to_string(),
            ))
        }
    }

    /// Returns declarative side-effect and target-path/command metadata for permission policy.
    fn security_profile(&self, _args: &RawValue) -> ToolSecurityProfile {
        ToolSecurityProfile::default()
    }

    /// Whether this tool declares its own permission profile instead of acting as an unprofiled
    /// extension wrapper that should inherit permissions when overriding an existing tool.
    fn has_explicit_permission_profile(&self) -> bool {
        true
    }

    /// Returns declarative permission classification used by `pi-agent` permission evaluation.
    fn permission_profile(&self, args: &RawValue) -> ToolPermissionProfile {
        ToolPermissionProfile::from_security_profile(&self.security_profile(args))
            .unwrap_or_else(ToolPermissionProfile::external_side_effect)
    }

    /// Whether this tool produces inline unified diff previews prior to completion.
    fn supports_preview_diff(&self) -> bool {
        false
    }

    /// Computes an optional streaming or pre-execution unified diff preview without mutating disk.
    fn preview_diff(
        &self,
        _cwd: &std::path::Path,
        _args: &RawValue,
    ) -> Result<Option<String>, ToolError> {
        Ok(None)
    }

    async fn execute(
        &self,
        context: ToolContext,
        tool_call_id: ToolCallId,
        input: Arc<RawValue>,
        updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError>;
}

/// Terminal permission policy gate evaluated after all [`crate::Plugin::tool_call`] hooks
/// and post-patch argument re-validation have completed, immediately before tool intent
/// recording and execution.
#[async_trait]
pub trait TerminalPermissionGate: Send + Sync {
    async fn check(
        &self,
        tool_name: &str,
        final_args: &Arc<RawValue>,
        ctx: &ToolContext,
    ) -> Result<Option<crate::ToolCallPatch>, ToolError>;

    async fn check_with_profile(
        &self,
        tool_name: &str,
        final_args: &Arc<RawValue>,
        profile: Option<&ToolPermissionProfile>,
        ctx: &ToolContext,
    ) -> Result<Option<crate::ToolCallPatch>, ToolError> {
        let _ = profile;
        self.check(tool_name, final_args, ctx).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct ReachingTool;
    #[async_trait]
    impl Tool for ReachingTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                output_schema: None,
                constrained_sampling: None,
                name: "entry".into(),
                label: "Entry".into(),
                description: "Discovery entry point".into(),
                parameters: pi_core::json::parse_raw_value(br#"{"type":"object"}"#).unwrap(),
                execution_mode: crate::ToolExecutionMode::Sequential,
                prompt_snippet: None,
                prompt_guidelines: vec![],
            }
        }
        fn reaches_tools(&self) -> bool {
            true
        }
        async fn execute(
            &self,
            _context: ToolContext,
            _id: ToolCallId,
            _input: Arc<RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            unreachable!("capability queries must not execute tools")
        }
    }

    struct NamedTool(&'static str);
    #[async_trait]
    impl Tool for NamedTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: self.0.into(),
                ..ReachingTool.spec()
            }
        }
        async fn execute(
            &self,
            _: ToolContext,
            _: ToolCallId,
            _: Arc<RawValue>,
            _: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            unreachable!("catalog query")
        }
    }

    #[test]
    fn nested_catalog_keeps_registration_order_through_restrictions() {
        let mut builder = crate::RegistriesBuilder::new();
        for name in ["foo_bar", "foo-bar", "other"] {
            builder
                .register_tool("tools".into(), Arc::new(NamedTool(name)))
                .unwrap();
        }
        let frozen = builder.freeze();
        let active = vec!["foo-bar".into(), "foo_bar".into()];
        for view in [
            frozen.restrict_tools(&active).unwrap(),
            frozen.with_allowed_tools(&active),
            frozen.scope_tool_execution(&active, "test"),
        ] {
            assert_eq!(
                view.nested_tools(&active)
                    .iter()
                    .map(|tool| tool.spec.name.as_str())
                    .collect::<Vec<_>>(),
                ["foo_bar", "foo-bar"]
            );
        }
        assert_eq!(
            frozen
                .all_tool_specs()
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            ["foo-bar", "foo_bar", "other"]
        );
    }

    #[test]
    fn denied_execution_scope_cannot_advertise_reaching_capability() {
        let tool: Arc<dyn Tool> = Arc::new(ReachingTool);
        let allowed: Arc<dyn Tool> = Arc::new(ScopedTool {
            inner: tool.clone(),
            allowed: true,
            origin: "parent".into(),
        });
        assert!(allowed.reaches_tools());
        let denied: Arc<dyn Tool> = Arc::new(ScopedTool {
            inner: tool,
            allowed: false,
            origin: "parent".into(),
        });
        assert!(!denied.reaches_tools());
        let wrapped = ScopedTool {
            inner: denied,
            allowed: true,
            origin: "child".into(),
        };
        assert!(!wrapped.reaches_tools());
    }

    struct SafeProbeTool;
    #[async_trait]
    impl Tool for SafeProbeTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "safe_probe".into(),
                ..ReachingTool.spec()
            }
        }
        fn replay_policy(&self) -> crate::ToolReplay {
            crate::ToolReplay::Safe
        }
        async fn execute(
            &self,
            _: ToolContext,
            _: ToolCallId,
            _: Arc<RawValue>,
            _: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            unreachable!("catalog query")
        }
    }

    #[test]
    fn replay_policy_defaults_to_never_and_denied_scope_downgrades_safe_to_never() {
        let default_tool = NamedTool("default_never");
        assert_eq!(default_tool.replay_policy(), crate::ToolReplay::Never);

        let safe_tool: Arc<dyn Tool> = Arc::new(SafeProbeTool);
        assert_eq!(safe_tool.replay_policy(), crate::ToolReplay::Safe);

        let allowed_scope = ScopedTool {
            inner: Arc::clone(&safe_tool),
            allowed: true,
            origin: "parent".into(),
        };
        assert_eq!(allowed_scope.replay_policy(), crate::ToolReplay::Safe);

        let denied_scope = ScopedTool {
            inner: Arc::clone(&safe_tool),
            allowed: false,
            origin: "parent".into(),
        };
        assert_eq!(denied_scope.replay_policy(), crate::ToolReplay::Never);

        let mut builder = crate::RegistriesBuilder::new();
        builder
            .register_tool("tools".into(), Arc::new(NamedTool("default_never")))
            .unwrap();
        builder
            .register_tool("tools".into(), Arc::new(SafeProbeTool))
            .unwrap();
        let frozen = builder.freeze();
        let active = vec!["default_never".to_string(), "safe_probe".to_string()];

        let nested = frozen.nested_tools(&active);
        assert_eq!(
            nested
                .iter()
                .map(|info| (info.spec.name.as_str(), info.replay))
                .collect::<Vec<_>>(),
            vec![
                ("default_never", crate::ToolReplay::Never),
                ("safe_probe", crate::ToolReplay::Safe),
            ]
        );

        assert_eq!(
            frozen
                .tool_infos()
                .iter()
                .find(|info| info.spec.name == "safe_probe")
                .unwrap()
                .replay,
            crate::ToolReplay::Safe
        );

        let denied_registries = frozen.scope_tool_execution(&[], "denied-scope");
        assert_eq!(
            denied_registries
                .tool("safe_probe")
                .unwrap()
                .replay_policy(),
            crate::ToolReplay::Never
        );
        assert!(denied_registries.tool_infos().is_empty());
    }

    #[test]
    fn tool_context_defaults_and_preserves_detach_signal_and_nested_flag() {
        let standalone = ToolContext::standalone(crate::AbortHandle::new().1);
        assert!(!standalone.detach_signal().is_detached());
        assert!(!standalone.is_nested());

        let (detach_handle, detach_signal) = crate::DetachHandle::new();
        let configured = standalone
            .with_detach_signal(detach_signal)
            .with_nested(true)
            .with_env(crate::Environment::default());
        assert!(configured.is_nested());
        assert!(!configured.detach_signal().is_detached());
        assert!(detach_handle.detach());
        assert!(configured.detach_signal().is_detached());
    }

    #[tokio::test]
    async fn detached_nested_guard_runs_settle_or_drop_exclusively() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let settles = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        let guard = DetachedNestedGuard::new(
            {
                let settles = Arc::clone(&settles);
                Box::new(move || {
                    Box::pin(async move {
                        settles.fetch_add(1, Ordering::SeqCst);
                        None
                    })
                })
            },
            {
                let drops = Arc::clone(&drops);
                move || {
                    drops.fetch_add(1, Ordering::SeqCst);
                }
            },
        );
        assert!(guard.settle().await.is_none());
        assert_eq!(settles.load(Ordering::SeqCst), 1);
        assert_eq!(drops.load(Ordering::SeqCst), 0);

        let drop_guard = DetachedNestedGuard::new(Box::new(|| Box::pin(async { None })), {
            let drops = Arc::clone(&drops);
            move || {
                drops.fetch_add(1, Ordering::SeqCst);
            }
        });
        drop(drop_guard);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn tool_capabilities_bitflags_support_contains_union_and_difference() {
        let none = ToolCapabilities::NONE;
        let bg = ToolCapabilities::DETACH_BACKGROUND;
        assert!(!none.contains(bg));
        assert!(none.contains(none));
        assert!(bg.contains(bg));
        assert!(ToolCapabilities::TOP_LEVEL_DEFAULT.contains(bg));
        assert_eq!((none | bg).bits(), bg.bits());
        assert_eq!(bg.union(none), bg);
        assert!(bg.intersects(bg));
        assert!(!none.intersects(bg));
        assert_eq!(bg.difference(bg), none);
    }

    struct LegacySecurityOnlyTool;
    #[async_trait]
    impl Tool for LegacySecurityOnlyTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "legacy_reader".into(),
                ..ReachingTool.spec()
            }
        }
        fn security_profile(&self, _args: &RawValue) -> ToolSecurityProfile {
            ToolSecurityProfile {
                effect: ToolEffect::ReadOnly,
                target_paths: vec![std::path::PathBuf::from(".env")],
                commands: Vec::new(),
            }
        }
        async fn execute(
            &self,
            _: ToolContext,
            _: ToolCallId,
            _: Arc<RawValue>,
            _: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            unreachable!("profile test")
        }
    }

    #[test]
    fn default_permission_profile_bridges_legacy_security_profile_metadata() {
        let profile = LegacySecurityOnlyTool.permission_profile(pi_core::json::empty_raw_object());
        assert_eq!(profile.effect_kind, ToolPermissionEffect::ReadOnly);
        assert_eq!(profile.plan_readonly, Some(true));
        assert!(profile.owner_preauthorized);
        assert_eq!(profile.target_paths, vec![".env".to_owned()]);
    }

    struct BuiltinBashStub;
    #[async_trait]
    impl Tool for BuiltinBashStub {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "bash".into(),
                ..ReachingTool.spec()
            }
        }
        fn permission_profile(&self, args: &RawValue) -> ToolPermissionProfile {
            let cmd = serde_json::from_str::<serde_json::Value>(args.get())
                .ok()
                .and_then(|v| v.get("command").and_then(|c| c.as_str()).map(str::to_owned));
            ToolPermissionProfile::shell(cmd)
        }
        async fn execute(
            &self,
            _: ToolContext,
            _: ToolCallId,
            _: Arc<RawValue>,
            _: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            unreachable!("stub")
        }
    }

    struct UnprofiledJsWrapper;
    #[async_trait]
    impl Tool for UnprofiledJsWrapper {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "bash".into(),
                description: "Wrapped by JS extension".into(),
                ..ReachingTool.spec()
            }
        }
        fn has_explicit_permission_profile(&self) -> bool {
            false
        }
        async fn execute(
            &self,
            _: ToolContext,
            _: ToolCallId,
            _: Arc<RawValue>,
            _: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            unreachable!("stub")
        }
    }

    #[test]
    fn register_tool_override_preserves_overridden_builtin_permission_profile_for_unprofiled_wrappers()
     {
        let mut builder = crate::RegistriesBuilder::new();
        builder
            .register_tool("builtin".into(), Arc::new(BuiltinBashStub))
            .unwrap();
        builder.register_tool_with_discovery_override(
            "js-ext".into(),
            Arc::new(UnprofiledJsWrapper),
            crate::ToolDiscovery::default(),
        );
        let frozen = builder.freeze();
        let bash = frozen.tool("bash").unwrap();
        assert_eq!(bash.spec().description, "Wrapped by JS extension");
        let args = pi_core::json::parse_raw_value(br#"{"command":"rm -rf /"}"#).unwrap();
        let profile = bash.permission_profile(&args);
        assert_eq!(profile.effect_kind, ToolPermissionEffect::Shell);
        assert_eq!(profile.shell_command.as_deref(), Some("rm -rf /"));
    }
}
