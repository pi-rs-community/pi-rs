#![deny(unsafe_op_in_unsafe_fn)]

use std::sync::Arc;

use crate::{Plugin, ProviderPlugin};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
pub use serde_json::Value as PluginOptionsValue;

/// Version of the trusted Rust-ABI plugin contract.
///
/// ABI 52 binds managed session submissions to an explicit Stop boundary.
/// ABI 51 adds capability-tailored tool declarations (`ToolCapabilities`, `Tool::spec_for`,
/// and `FrozenRegistries::nested_tool_spec`) so base tools own their capability-gated schemas
/// bottom-up without coupling composite callers.
/// ABI 50 adds `SessionUsageAdjustment`, `SessionContext::{usage, usage_adjustments}`,
/// `IsolatedSessionHandle::usage`, and `SessionContextAccess::{session_usage,
/// session_usage_adjustments, isolated_session_usage}` for canonical session/child
/// billed-usage inspection and crash-recovery usage reconciliation.
/// ABI 49 adds cooperative task suspension primitives (`SuspendHandle`, `SuspendSignal`,
/// `SuspendReason`, `SuspendKind`, `ToolCallSuspend`, `ToolCallPatch::suspend`,
/// `ActivityStatus::{Suspending, Suspended}`, `IsolatedSessionStop`,
/// `EphemeralSessionStatus::Suspended`, and `SessionContextAccess::{suspend,
/// suspend_isolated_session, suspend_isolated_session_turn, continue_isolated_session}`),
/// plus cooperative tool-detachment primitives (`DetachHandle`, `DetachSignal`,
/// `ToolContext::{detach_signal, is_nested, detach_nested_lifetime}`, `DetachedNestedGuard`,
/// `NestedToolExecutor::detach_for_background`, and reload-surviving `ScopeContext` /
/// `ScopeContextAccess` / `SessionContextAccess::upgrade_to_scope`).
/// ABI 48 compacts core wire/event enums (`StreamEvent`, `SessionEntry`, `Message`, `ContentBlock`,
/// `AgentEvent`, `ModelSpec`, `ToolResult`) via `Box`/`Arc` boxing of cold/large variants, adds O(1)
/// `AssistantStreamView::{usage, content_block}` read accessors, and freezes `Arc<ToolSpec>` /
/// `TranscriptEntry` version fields for zero-copy streaming and incremental TUI layout.
/// ABI 47 makes all journal-mutating `SessionContextAccess` / `SessionContext` /
/// `CommandSessionContext` / `IsolatedSessionHandle` and `ModelsContextAccess::set_thinking_level`
/// capabilities asynchronous (`async fn`) so plugin writes await durable async journal commits.
/// ABI 46 adds `Provider::classify_error` (provider-owned context-overflow / transient
/// failure classification) and removes `is_retryable_provider_error_message`.
/// ABI 45 added daemon-level `ChannelPlugin` support (`NativePluginKind::Channel = 3`,
/// `CHANNEL_PLUGIN_ABI_VERSION`, `NativePluginDescriptorV1::channel_abi_version`, and
/// the channel constructor).
/// ABI 44 exposes `SessionContext::context_budget()` and `SessionContext::pending_messages()`
/// on the domain-neutral session capability surface.
/// ABI 43 removes `PluginSettingsStore` from `PrepareContext`, `CommandContext`, and `CoreError`
/// so `pi-plugin` stays free of host settings persistence concepts; plugins that persist settings
/// inject their own optional store adapter at construction/host wiring time.
/// ABI 42 trims legacy Ratatui-specific IR variants from [`crate::Presentation`], extends
/// [`NativePluginDescriptorV1`] with layout-invariant `ratatui_abi_version` and
/// `ratatui_fingerprint` fields, and adds the companion dual-handle Ratatui constructor for
/// `#[pi_plugin::native_plugin(ratatui)]` libraries.
/// ABI 41 extended the semantic [`crate::Presentation`] IR.
/// ABI 40 adds frontend-agnostic semantic [`crate::Presentation`] IR, composable
/// [`crate::ToolPresenter`]/[`crate::MessagePresenter`] middleware registration on
/// `RegisterContext`, plugin-published [`crate::ActivitySnapshot`]s on `SessionContext`, and
/// read-only [`crate::IsolatedSessionHandle::subscribe_progress`].
/// ABI 39 replaces hardcoded `WorkspaceSpec`/`cwd`/`agent_dir`/`project_trusted`
/// on `PrepareContext` and callback contexts with the domain-neutral [`crate::Environment`],
/// removes `workspace` from `NewSessionOptions`, and exposes session metadata/wire fields
/// through `SessionContext`.
/// ABI 38 adds custom-entry receipts, custom-message isolated delivery, intended session paths,
/// isolated-session reattachment, and shared record views on `SessionContext`.
/// ABI 37 uses shared `RawValue` ownership across the public tool, plugin, provider, prompt,
/// session, and UI contracts.
/// ABI 36 adds request-local prompt state, tool loadout preparation, and typed sampling/output contracts.
/// ABI 35 adds typed system history and provider-native thinking-level metadata.
/// ABI 34 shares context/boundary snapshots and supports ordered context hook batches.
/// ABI 33 adds correlated custom mouse events/results and retained component identities.
/// ABI 32 adds overlay placement, visibility, focus release and region layout snapshots.
/// ABI 31 adds plugin-drawn Custom content and its CustomInput interaction.
/// ABI 30 separates surface lifecycle, product presentation and host-operation commands behind
/// one typed UI transport envelope.
/// ABI 29 replaces preformatted plugin frames with Rust-owned declarative components and semantic events.
/// ABI 28 adds terminal operations, application actions, graphics, transcript renders and host
/// operations to the generation-scoped extension UI surface contract.
/// ABI 27 supplies frontend region geometry to the upstream extension UI compositor.
/// ABI 26 adds generation-scoped extension UI surfaces and retirement cleanup.
/// ABI 25 adds actionable session boundaries, context edits and retained entry provenance.
/// ABI 24 moves native contracts into pi-plugin and consolidates host management.
/// ABI 23 shares PluginError and typed diagnostics across Agent and Session hooks.
/// ABI 22 unifies Agent and Session plugins and uses the shared prepare factory contract.
/// ABI 21 adds bounded recent-turn inheritance to isolated-session forks.
/// ABI 20 adds persistent isolated-session turns, messaging and follow-ups.
/// ABI 18 adds aggregate usage to managed isolated-session outcomes. ABI 17 adds
/// explicit fresh/fork initialization to isolated-session options.
/// ABI 16 adds detached provider usage/call accounting and the session usage
/// recording capability. ABI 15 replaces core tool-run state with a run identity and explicit
/// invocation-private Agent plugins for ephemeral Agents.
/// ABI 14 adds detached context compaction, transient execution provenance,
/// and typed invocation-local tool state. ABI 13 adds inherited fork prompts/history, invocation-local observations,
/// guarded dispatch, and input budgets. ABI 12 adds bounded ephemeral sessions to the generation-bound session
/// capability. ABI 11 adds tool-free direct completion to the generation-bound session
/// capability. ABI 10 adds inherited model, thinking, and active-tool selection for fresh
/// isolated sessions. ABI 9 added independently running sessions to the
/// generation-bound session context. ABI 8 added asynchronous semantic
/// confirmation to the UI context.
/// ABI 7 replaced cumulative message-update snapshots with a shared live stream
/// handle plus one compact [`pi_core::StreamEvent`] delta. ABI 6 shared immutable
/// cumulative partials; ABI 5 added the generation-bound Pi product context and
/// tool argument preparation.
/// Hosts must reject older artifacts before resolving their Rust-ABI
/// constructors.
pub const NATIVE_PLUGIN_ABI_VERSION: u32 = 52;
/// Ratatui companion plugin ABI version.
///
/// ABI 7 adds durable run projections (`TranscriptRunSummary`, `TranscriptRunOutcome`),
/// `TranscriptEntryMeta::{entry_id, run_id, tool_started_at_ms, text_phase}`,
/// `TuiLifecycleEvent::RunsSynced`, and durable run context on `SessionLoaded` / `AgentSettled`.
/// ABI 6 adds `TuiLifecycleEvent::UsageRecorded` so TUI plugins (such as statuslines)
/// observe live out-of-band usage adjustments without waiting for the next assistant turn.
/// ABI 5 adds `ActivityStatus::{Suspending, Suspended}` to `TuiLayoutEnv::activities`.
/// ABI 4 adds declarative scrollable viewports (`TuiScrollRegion`, `ScrollClipMeta`,
/// `ScrollClippedView`), `RenderedView::scroll_regions`, `RenderedBlock::scroll_regions`,
/// `TuiLayoutEnv::expanded_tool_max_lines`, `TuiHost::{scroll_offset, clip_scrollable_view}`,
/// `chrome::clip_scrollable_view_with_offset`, and `TuiEffect::ResetScroll`.
/// ABI 3 adds `TuiOverlayUpdate::{CompleteWithEffect, CancelWithEffect}`, `TuiOverlay::{handle_paste,
/// hover_cursor}` + `area: Rect` on `handle_key`, `PopoverOutsideClick`, declarative `TuiSpotHover`,
/// `TuiRegionWidget::{revision, drain_effects}`, `TuiRepaintHandle`, `ratatui::chrome`, panic
/// boundaries across registry dispatch, and `PROFILE`/`OPT_LEVEL`/`DEBUG` fingerprint coverage;
/// removes redundant `TuiLayoutEnv::cwd` and unused `hovered_spot` fields.
/// ABI 2 added interactive region pointer/lifecycle callbacks (`TuiRegionWidget::{hover_cursor,
/// handle_mouse, on_tui_event}`), anchored popover overlays (`TuiOverlayPlacement`),
/// `TuiEditorHint`, `TuiHost::extension_statuses`, and additional `TuiEffect` host actions
/// (`OpenUrl`, `RunCommand`, `RequestRepaintAfterMs`).
pub const RATATUI_PLUGIN_ABI_VERSION: u32 = 7;
/// Daemon touchpoint channel plugin ABI version.
///
/// ABI 5 adds [`crate::channel::InboundKind::ObservedSignal`] for passive channel-observed signals.
/// ABI 4 adds [`crate::channel::ControlPanel`] declarative control panel IR,
/// [`crate::channel::ControlAction::Command`] and [`crate::channel::ControlAction::PanelAction`],
/// [`crate::channel::InboxReceipt::sync_reply`], [`crate::channel::OutboundDelivery::control_panel`],
/// [`crate::channel::ChannelCapabilities::control_panel`], and the domain-neutral
/// [`crate::channel::ChannelLogSink`] / [`crate::channel::ChannelRuntimeContext::log`] log sink.
/// ABI 3 adds [`crate::channel::ApprovalAction::ApproveForSession`] for session-scoped tool
/// approvals.
/// ABI 2 adds channel-neutral outbound attachments (`OutboundAttachment`, `OutboundAttachmentKind`,
/// and `OutboundDelivery::attachments`).
pub const CHANNEL_PLUGIN_ABI_VERSION: u32 = 5;
pub const BUILD_FINGERPRINT: &str = env!("PI_PLUGIN_BUILD_FINGERPRINT");
/// Exact Ratatui ABI build fingerprint when `feature = "ratatui"` is enabled; empty otherwise.
pub const RATATUI_BUILD_FINGERPRINT: &str = env!("PI_PLUGIN_RATATUI_FINGERPRINT");

/// Compile-time FNV-1a layout signature over the `ratatui-core` types that cross the native
/// `cdylib` ABI boundary (`Buffer`, `Cell`, `Style`, `Color`, `Modifier`, `Line`, `Span`, `Rect`).
///
/// Guards against accidental feature-unification drift (for example `ratatui-core/underline-color`)
/// between a standalone plugin `cdylib` and its host binary. Zero when `feature = "ratatui"` is off.
#[cfg(feature = "ratatui")]
pub const RATATUI_LAYOUT_HASH: u64 = {
    const fn mix(mut h: u64, value: usize) -> u64 {
        let bytes = (value as u64).to_le_bytes();
        let mut i = 0;
        while i < bytes.len() {
            h ^= bytes[i] as u64;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
            i += 1;
        }
        h
    }
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    h = mix(h, core::mem::size_of::<ratatui_core::buffer::Buffer>());
    h = mix(h, core::mem::align_of::<ratatui_core::buffer::Buffer>());
    h = mix(h, core::mem::size_of::<ratatui_core::buffer::Cell>());
    h = mix(h, core::mem::align_of::<ratatui_core::buffer::Cell>());
    h = mix(h, core::mem::size_of::<ratatui_core::style::Style>());
    h = mix(h, core::mem::align_of::<ratatui_core::style::Style>());
    h = mix(h, core::mem::size_of::<ratatui_core::style::Color>());
    h = mix(h, core::mem::align_of::<ratatui_core::style::Color>());
    h = mix(h, core::mem::size_of::<ratatui_core::style::Modifier>());
    h = mix(h, core::mem::align_of::<ratatui_core::style::Modifier>());
    h = mix(h, core::mem::size_of::<ratatui_core::text::Line<'static>>());
    h = mix(
        h,
        core::mem::align_of::<ratatui_core::text::Line<'static>>(),
    );
    h = mix(h, core::mem::size_of::<ratatui_core::text::Span<'static>>());
    h = mix(
        h,
        core::mem::align_of::<ratatui_core::text::Span<'static>>(),
    );
    h = mix(h, core::mem::size_of::<ratatui_core::layout::Rect>());
    h = mix(h, core::mem::align_of::<ratatui_core::layout::Rect>());
    if h == 0 { 1 } else { h }
};

#[cfg(not(feature = "ratatui"))]
pub const RATATUI_LAYOUT_HASH: u64 = 0;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum NativePluginKind {
    Plugin = 1,
    Provider = 2,
    Channel = 3,
}

impl NativePluginKind {
    pub fn from_u32(value: u32) -> Option<Self> {
        match value {
            1 => Some(Self::Plugin),
            2 => Some(Self::Provider),
            3 => Some(Self::Channel),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct NativeBytes {
    pub ptr: *const u8,
    pub len: usize,
}

// SAFETY: `NativeBytes` values in plugin descriptors only point at immutable
// static byte strings generated by the export macros.
unsafe impl Send for NativeBytes {}
// SAFETY: See the `Send` implementation above.
unsafe impl Sync for NativeBytes {}

impl NativeBytes {
    pub const fn from_static(bytes: &'static [u8]) -> Self {
        Self {
            ptr: bytes.as_ptr(),
            len: bytes.len(),
        }
    }

    /// # Safety
    ///
    /// The pointer must remain valid for `len` bytes for the returned lifetime.
    pub unsafe fn as_slice<'a>(self) -> &'a [u8] {
        // SAFETY: The caller guarantees the descriptor storage is valid.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct NativePluginDescriptorV1 {
    pub abi_version: u32,
    pub kind: u32,
    pub id: NativeBytes,
    pub version: NativeBytes,
    pub build_fingerprint: NativeBytes,
    /// Non-zero (`RATATUI_PLUGIN_ABI_VERSION`) when the library exports `pi_plugin_create_tui_v52`;
    /// `0` for non-Ratatui plugins. Always present to keep descriptor layout identical across features.
    pub ratatui_abi_version: u32,
    /// Exact Ratatui ABI build fingerprint when `ratatui_abi_version != 0`; empty otherwise.
    pub ratatui_fingerprint: NativeBytes,
    /// Layout signature over `ratatui-core` ABI-crossing types when `ratatui_abi_version != 0`;
    /// `0` otherwise. Always present to keep descriptor layout identical across features.
    pub ratatui_layout_hash: u64,
    /// Non-zero (`CHANNEL_PLUGIN_ABI_VERSION`) when `kind == NativePluginKind::Channel as u32`
    /// and the library exports `pi_channel_plugin_create_v52`; `0` otherwise.
    /// Always present to keep descriptor layout identical across features.
    pub channel_abi_version: u32,
}

// SAFETY: Every pointer field follows the same immutable-static invariant as
// `NativeBytes`.
unsafe impl Send for NativePluginDescriptorV1 {}
// SAFETY: See the `Send` implementation above.
unsafe impl Sync for NativePluginDescriptorV1 {}

pub type PluginDescriptorFnV1 = unsafe extern "C" fn() -> *const NativePluginDescriptorV1;
pub type PluginOptionsSchemaFnV1 = unsafe fn() -> String;

pub type PluginCreateV52 =
    fn(&PrepareContext, &PluginOptionsValue) -> Result<Option<Arc<dyn Plugin>>, PrepareError>;

#[cfg(feature = "ratatui")]
pub type PluginCreateTuiV52 =
    fn(
        &PrepareContext,
        &PluginOptionsValue,
    ) -> Result<Option<(Arc<dyn Plugin>, Arc<dyn crate::ratatui::TuiPlugin>)>, PrepareError>;

pub type ProviderPluginCreateV52 = fn(
    &PrepareContext,
    &PluginOptionsValue,
) -> Result<Option<Arc<dyn ProviderPlugin>>, PrepareError>;

#[cfg(feature = "channel")]
pub type ChannelPluginCreateV52 =
    fn(
        &PrepareContext,
        &PluginOptionsValue,
    ) -> Result<Option<Arc<dyn crate::channel::ChannelPlugin>>, PrepareError>;

use crate::{PrepareContext, PrepareError};

pub fn decode_plugin_options<T: DeserializeOwned>(
    options: &PluginOptionsValue,
) -> Result<T, PrepareError> {
    serde_json::from_value(options.clone())
        .map_err(|error| PrepareError::InvalidOptions(error.to_string()))
}

pub fn ensure_empty_plugin_options(options: &PluginOptionsValue) -> Result<(), PrepareError> {
    if options.is_null() || options.as_object().is_some_and(serde_json::Map::is_empty) {
        Ok(())
    } else {
        Err(PrepareError::InvalidOptions(
            "this plugin does not accept options".to_string(),
        ))
    }
}

pub fn plugin_options_schema<T: JsonSchema>() -> String {
    serde_json::to_string(&schemars::schema_for!(T))
        .expect("a generated plugin options schema must serialize")
}

pub fn empty_plugin_options_schema() -> String {
    r#"{"type":"object","additionalProperties":false}"#.to_string()
}

#[cfg(all(test, feature = "ratatui"))]
mod tests {
    use super::RATATUI_PLUGIN_ABI_VERSION;

    #[test]
    fn build_rs_ratatui_abi_matches_constant() {
        assert_eq!(
            env!("PI_PLUGIN_RATATUI_ABI_EXPECTED"),
            RATATUI_PLUGIN_ABI_VERSION.to_string()
        );
    }
}
