//! Transcript layout middleware, widget renderers, lifecycle events, and reusable host services.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use ratatui_core::style::Color;
use ratatui_core::text::Line;

use serde_json::value::RawValue;

use crate::{
    ActivityLookup, AgentEvent, Environment, PresentationDensity, PresentationIconSet,
    SessionEntryView, ToolCallId,
};

use super::{
    DiffRenderRequest, MarkdownOpts, ScrollClippedView, TuiEffect, TuiScrollRegion, TuiSpot,
    TuiSpotEvent, TuiTheme,
};

/// Pre-parsed, zero-copy-shared tool call arguments (`Arc<RawValue>` + pre-parsed `Arc<Value>`).
///
/// Eliminates repeated per-frame `serde_json::from_str` over pretty-printed argument strings
/// across `pi-cli`, `pi-tui-runtime`, and `pi-plugin-tidy`.
#[derive(Debug, Clone)]
pub struct SharedToolArgs {
    raw: Arc<RawValue>,
    parsed: Arc<serde_json::Value>,
}

impl PartialEq for SharedToolArgs {
    fn eq(&self, other: &Self) -> bool {
        self.raw.get() == other.raw.get()
    }
}

impl Eq for SharedToolArgs {}

impl SharedToolArgs {
    pub fn from_raw(raw: Arc<RawValue>) -> Self {
        let parsed = serde_json::from_str::<serde_json::Value>(raw.get())
            .unwrap_or_else(|_| serde_json::Value::Object(serde_json::Map::new()));
        Self {
            raw,
            parsed: Arc::new(parsed),
        }
    }

    pub fn from_json_str(text: &str) -> Option<Self> {
        let raw = RawValue::from_string(text.to_owned()).ok()?;
        let parsed = serde_json::from_str::<serde_json::Value>(raw.get()).ok()?;
        Some(Self {
            raw: Arc::from(raw),
            parsed: Arc::new(parsed),
        })
    }

    pub fn from_value(value: serde_json::Value) -> Self {
        let raw = serde_json::value::to_raw_value(&value)
            .unwrap_or_else(|_| RawValue::from_string("{}".to_owned()).expect("valid json"));
        Self {
            raw: Arc::from(raw),
            parsed: Arc::new(value),
        }
    }

    pub fn raw(&self) -> &Arc<RawValue> {
        &self.raw
    }

    pub fn value(&self) -> &serde_json::Value {
        &self.parsed
    }

    pub fn as_str(&self) -> &str {
        self.raw.get()
    }
}

/// Assistant text/thinking segment matching the host's transcript model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TranscriptAssistantSegment {
    Thinking(Arc<str>),
    Text(Arc<str>),
}

/// Execution state of a tool entry in the transcript.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TranscriptToolState {
    Pending,
    Running,
    Succeeded,
    Failed(String),
}

/// Execution state of a user shell command entry in the transcript.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TranscriptShellState {
    Running,
    Finished {
        exit_code: Option<i32>,
        cancelled: bool,
        timed_out: bool,
        truncated: bool,
    },
    Failed(String),
}

/// Semantic variant of one transcript entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TranscriptEntryKind {
    User {
        text: Arc<str>,
    },
    Notice {
        text: Arc<str>,
    },
    Custom {
        entry: Arc<serde_json::Value>,
        fallback: Arc<str>,
        is_message: bool,
    },
    Assistant {
        text: Arc<str>,
        thinking: Arc<str>,
        segments: Vec<TranscriptAssistantSegment>,
        streaming: bool,
        error: Option<Arc<str>>,
    },
    Tool {
        id: ToolCallId,
        name: String,
        detail: Option<Arc<str>>,
        input: Option<SharedToolArgs>,
        output: Option<Arc<str>>,
        render_result: Option<Arc<serde_json::Value>>,
        state: TranscriptToolState,
        /// Wall-clock elapsed time since the tool started executing (if currently running).
        started_elapsed_ms: Option<u64>,
        /// Effective expansion state for this tool entry.
        expanded: bool,
        /// Optional streaming diff preview before tool completion (e.g. `edit` / `hashline_edit`).
        preview_diff: Option<Arc<str>>,
        /// True when a JS extension or custom surface override owns this tool's presentation.
        has_extension_override: bool,
    },
    Shell {
        command: Arc<str>,
        output: Arc<str>,
        excluded_from_context: bool,
        state: TranscriptShellState,
    },
    CompactionSummary {
        tokens_before: u64,
        summary: Arc<str>,
    },
    BranchSummary {
        summary: Arc<str>,
    },
    SkillInvocation {
        name: Arc<str>,
        content: Arc<str>,
    },
}

/// Lifecycle status of a durable conversation run exposed to Ratatui plugins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TranscriptRunOutcome {
    Running,
    Completed,
    Aborted,
    Failed,
    Declined,
}

/// Read-only projection of one durable conversation run reconstructed from the session journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptRunSummary {
    pub run_id: String,
    pub started_at_ms: i64,
    pub finished_at_ms: Option<i64>,
    pub outcome: TranscriptRunOutcome,
    pub entry_ids: Vec<String>,
    /// Durable tool execution start timestamps (ms since Unix epoch) keyed by `tool_call_id`.
    pub tool_start_times: BTreeMap<String, i64>,
}

/// Auxiliary metadata tracked per transcript entry (timestamps, model, usage, run ownership, error flags).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct TranscriptEntryMeta {
    pub timestamp_ms: Option<i64>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub duration_ms: Option<u64>,
    pub output_tokens: Option<u64>,
    pub stop_reason: Option<String>,
    pub has_tool_calls: bool,
    pub is_error: bool,
    pub expanded: bool,
    pub skill_has_trailing_user: bool,
    pub message_key: Option<String>,
    /// Durable session entry ID when backed by a persisted session record.
    pub entry_id: Option<String>,
    /// Durable conversation run ID owning this entry, when known.
    pub run_id: Option<String>,
    /// Durable tool execution start timestamp (ms since Unix epoch) for `Tool` entries.
    pub tool_started_at_ms: Option<i64>,
    /// Normalized semantic phase of assistant text (`Commentary` vs `FinalAnswer`), when known.
    pub text_phase: Option<pi_core::TextPhase>,
}

/// Read-only view of one transcript item handed to Ratatui plugins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptEntry {
    pub index: usize,
    /// Monotonic version of the item's semantic payload (`0` when unversioned in synthetic tests).
    pub item_version: u64,
    /// Monotonic version of the item's metadata/override state (`0` when unversioned).
    pub meta_version: u64,
    pub kind: TranscriptEntryKind,
    pub meta: TranscriptEntryMeta,
}

/// Styled Ratatui lines plus interactive spots and line backgrounds produced by a renderer.
#[derive(Clone, Default)]
pub struct RenderedView {
    pub lines: Vec<Line<'static>>,
    pub spots: Vec<TuiSpot>,
    pub scroll_regions: Vec<TuiScrollRegion>,
    pub background_spans: Vec<(usize, usize, Color)>,
    /// Opaque host-owned media attachments (OSC 8 hyperlinks, Kitty images) preserved across wrappers.
    #[doc(hidden)]
    pub host_attachments: Option<Arc<dyn Any + Send + Sync>>,
}

impl std::fmt::Debug for RenderedView {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RenderedView")
            .field("lines_len", &self.lines.len())
            .field("spots_len", &self.spots.len())
            .field("scroll_regions_len", &self.scroll_regions.len())
            .field("background_spans_len", &self.background_spans.len())
            .finish()
    }
}

impl RenderedView {
    pub fn from_lines(lines: Vec<Line<'static>>) -> Self {
        Self {
            lines,
            spots: Vec::new(),
            scroll_regions: Vec::new(),
            background_spans: Vec::new(),
            host_attachments: None,
        }
    }
}

/// One laid-out block in the scrollable transcript.
#[derive(Clone)]
pub struct RenderedBlock {
    pub transcript_index: Option<usize>,
    pub extension_index: Option<usize>,
    pub group_key: Option<String>,
    pub lines: Arc<Vec<Line<'static>>>,
    pub spots: Arc<Vec<TuiSpot>>,
    pub scroll_regions: Arc<Vec<TuiScrollRegion>>,
    pub background_spans: Arc<Vec<(usize, usize, Color)>>,
    pub is_prompt_boundary: bool,
    pub working: bool,
    /// Optional explicit blank-line gap inserted above this block (`None` uses host default gap).
    pub gap_before: Option<usize>,
    /// Opaque host-owned media attachments (OSC 8 hyperlinks, Kitty images) preserved across wrappers.
    #[doc(hidden)]
    pub host_attachments: Option<Arc<dyn Any + Send + Sync>>,
}

impl std::fmt::Debug for RenderedBlock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RenderedBlock")
            .field("transcript_index", &self.transcript_index)
            .field("group_key", &self.group_key)
            .field("lines_len", &self.lines.len())
            .field("spots_len", &self.spots.len())
            .field("scroll_regions_len", &self.scroll_regions.len())
            .field("gap_before", &self.gap_before)
            .finish()
    }
}

impl RenderedBlock {
    pub fn from_view(transcript_index: Option<usize>, view: RenderedView) -> Self {
        Self {
            transcript_index,
            extension_index: None,
            group_key: None,
            lines: Arc::new(view.lines),
            spots: Arc::new(view.spots),
            scroll_regions: Arc::new(view.scroll_regions),
            background_spans: Arc::new(view.background_spans),
            is_prompt_boundary: false,
            working: false,
            gap_before: None,
            host_attachments: view.host_attachments,
        }
    }
}

/// Result of laying out the transcript through the [`TranscriptMiddleware`] chain.
#[derive(Debug, Clone, Default)]
pub struct TranscriptLayout {
    pub blocks: Vec<RenderedBlock>,
    /// Optional delay in milliseconds before the host should schedule a follow-up repaint
    /// (e.g. live running-row reveal delay, sliding thinking preview tick, or copied-chip flash).
    pub next_repaint_in_ms: Option<u64>,
}

/// Host-computed live session metrics exposed to Ratatui plugins on [`TuiLayoutEnv`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TuiSessionMetrics {
    pub usage: pi_core::Usage,
    pub cache_hit_rate: Option<f64>,
    pub context_tokens: Option<u64>,
    pub context_window: Option<u64>,
    pub git_branch: Option<String>,
    pub session_name: Option<String>,
    pub workspace_preset: Option<String>,
    pub thinking_level: Option<pi_core::ThinkingLevel>,
    /// Authoritative host queue count (`Some(0)` clears stale plugin-cached counts).
    pub queued_count: Option<usize>,
}

/// Read-only layout environment passed to [`TranscriptMiddleware`], widget renderers, and regions.
pub struct TuiLayoutEnv<'a> {
    pub width: usize,
    pub pad: usize,
    pub tools_expanded: bool,
    pub hide_thinking: bool,
    pub is_running: bool,
    pub animation_frame: usize,
    pub now_ms: i64,
    pub activities: &'a dyn ActivityLookup,
    pub density: PresentationDensity,
    pub icon_set: PresentationIconSet,
    pub active_provider: &'a str,
    pub active_model: &'a str,
    pub expand_hint: &'a str,
    pub code_block_indent: &'a str,
    pub hyperlinks: bool,
    pub show_images: bool,
    /// Effective maximum visible body lines for expanded tools (`None` = unlimited).
    pub expanded_tool_max_lines: Option<usize>,
    pub metrics: TuiSessionMetrics,
    pub env: &'a Environment,
}

impl TuiLayoutEnv<'_> {
    /// Extracts the execution directory from domain metadata on [`Self::env`] when present,
    /// keeping `pi-plugin` strictly domain-neutral without a hardcoded `cwd` field.
    pub fn cwd(&self) -> Option<String> {
        if let Ok(Some(workspace)) = self.env.metadata::<serde_json::Value>("pi-rs.workspace")
            && let Some(dir) = workspace
                .get("executionDir")
                .and_then(serde_json::Value::as_str)
            && !dir.is_empty()
        {
            return Some(dir.to_string());
        }
        if let Ok(Some(cwd)) = self.env.metadata::<String>("cwd")
            && !cwd.is_empty()
        {
            return Some(cwd);
        }
        None
    }
}

/// Coordinate transform applied to opaque host-owned media attachments
/// (OSC 8 hyperlinks, inline images) when a plugin trims, clips, indents,
/// or frames a host-rendered [`RenderedView`] or [`RenderedBlock`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AttachmentTransform {
    /// Number of leading rows dropped from the source view before placement.
    pub skip_rows: usize,
    /// Optional maximum number of body rows kept after `skip_rows` (e.g. truncation).
    pub max_rows: Option<usize>,
    /// Optional maximum body column width kept before `col_offset` (e.g. frame clipping).
    pub max_cols: Option<usize>,
    /// Row offset added to each kept attachment in the destination block.
    pub row_offset: usize,
    /// Column offset added to each kept attachment in the destination block.
    pub col_offset: usize,
}

/// Reusable rendering services exposed by the host TUI to Ratatui plugins.
///
/// Every method signature uses [`ratatui_core`] types exclusively for cross-ABI invariance.
pub trait TuiHost {
    fn theme(&self) -> &dyn TuiTheme;

    /// Renders a single transcript entry at `width` using the host's width-aware per-item cache
    /// (hitting O(1) cached renders for both full viewport width and narrowed rail widths).
    fn render_entry_default(&self, index: usize, width: usize) -> Option<RenderedBlock>;

    /// Renders a tool entry's body at `width` (optionally unframed for nested/expanded tool rows).
    fn render_tool_body(
        &self,
        index: usize,
        width: usize,
        expanded: bool,
        unframed: bool,
    ) -> Option<RenderedView>;

    /// Renders Markdown with the active host theme and (optionally) registered [`super::MarkdownMiddleware`].
    fn render_markdown(&self, source: &str, opts: MarkdownOpts<'_>) -> RenderedView;

    /// Renders a unified or side-by-side split diff using the host's diff engine.
    fn render_diff(&self, req: DiffRenderRequest<'_>) -> Option<Vec<Line<'static>>>;

    /// Syntax-highlights source code in `lang` using the host's theme palette.
    fn highlight_code(&self, lang: &str, source: &str) -> Vec<Line<'static>>;

    /// Renders a LaTeX math expression into Unicode preview lines (or styled raw lines when `render_math` is false).
    fn render_latex(&self, source: &str, render_math: bool, width: usize) -> Vec<Line<'static>>;

    /// Optional status badges contributed by other UI extensions in the host (e.g. JS extensions).
    fn extension_statuses(&self) -> Vec<(String, String)> {
        Vec::new()
    }

    /// Shifts, trims, and clips opaque host-owned media attachments (OSC 8 hyperlinks, inline
    /// images) to stay aligned after a plugin wraps or crops a host-rendered view.
    fn transform_attachments(
        &self,
        attachments: Option<Arc<dyn Any + Send + Sync>>,
        transform: AttachmentTransform,
    ) -> Option<Arc<dyn Any + Send + Sync>> {
        let _ = transform;
        attachments
    }

    /// Merges multiple opaque host-owned media attachment bundles (already transformed into
    /// shared block coordinates) into one bundle.
    fn merge_attachments(
        &self,
        attachments: Vec<Arc<dyn Any + Send + Sync>>,
    ) -> Option<Arc<dyn Any + Send + Sync>> {
        attachments.into_iter().next()
    }

    /// Returns the host-tracked scroll offset for a scrollable viewport key (`0` by default).
    fn scroll_offset(&self, key: u64) -> usize {
        let _ = key;
        0
    }

    /// Clips `view` to at most `max_lines` visible rows using the host's stored `scroll_offset(key)`,
    /// appending a slim right-edge scrollbar and recording a [`TuiScrollRegion`] when overflowing.
    fn clip_scrollable_view(
        &self,
        key: u64,
        view: RenderedView,
        width: usize,
        max_lines: usize,
    ) -> ScrollClippedView {
        let offset = self.scroll_offset(key);
        super::chrome::clip_scrollable_view_with_offset(
            key,
            view,
            width,
            max_lines,
            offset,
            self.theme(),
            |att, transform| self.transform_attachments(att, transform),
        )
    }
}

/// Reason for a host-level TUI reset event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TuiResetReason {
    NewSession,
    Resume,
    Clear,
    ToolsExpandToggled(bool),
}

/// Full session and agent lifecycle events forwarded to [`TranscriptMiddleware::on_tui_event`].
pub enum TuiLifecycleEvent<'a> {
    /// Live streaming agent event (`MessageStart`, `MessageUpdate`, `MessageEnd`, `ToolExecutionStart`, etc.).
    Agent(&'a AgentEvent),
    /// Emitted when a session run settles (including abort/error outcomes), paired with current entries
    /// and optional durable run metadata projected from the session journal.
    AgentSettled {
        aborted: bool,
        run_id: Option<&'a str>,
        run: Option<&'a TranscriptRunSummary>,
        entries: &'a [TranscriptEntry],
    },
    /// Emitted when a new session entry is appended (including delayed background custom entries).
    EntryAppended {
        entry: &'a SessionEntryView,
        entries: &'a [TranscriptEntry],
    },
    /// Emitted when a session history is loaded or resumed.
    SessionLoaded {
        session_entries: &'a [SessionEntryView],
        runs: &'a [TranscriptRunSummary],
        entries: &'a [TranscriptEntry],
    },
    /// Emitted when durable conversation run projections are synchronized (for example after tree changes).
    RunsSynced { runs: &'a [TranscriptRunSummary] },
    /// Emitted when out-of-band provider usage (for example from a subagent or
    /// background task) is committed to the session usage ledger.
    UsageRecorded(&'a crate::Usage),
    /// Emitted when the TUI resets view state or toggles global expansion.
    Reset(TuiResetReason),
}

/// Next-handler continuation for [`TranscriptMiddleware::layout`].
pub type NextTranscriptLayout<'a> =
    &'a dyn Fn(&[TranscriptEntry], &TuiLayoutEnv<'_>, &dyn TuiHost) -> TranscriptLayout;

/// Composable middleware over the entire scrollable transcript layout.
///
/// Stock Pi layout is the innermost `next` handler; plugins wrap, group, frame, fold,
/// reorder, or filter blocks arbitrarily while preserving O(1) scroll cache hits via
/// [`Self::state_revision`].
pub trait TranscriptMiddleware: Send + Sync {
    fn layout(
        &self,
        entries: &[TranscriptEntry],
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
        next: NextTranscriptLayout<'_>,
    ) -> TranscriptLayout;

    /// Monotonic revision counter bumped whenever plugin-owned UI state changes
    /// (toggled fold/group/turn, live settings preview edit, copied-chip flash).
    fn state_revision(&self) -> u64 {
        0
    }

    /// Optional extra cache stamp contributed to one transcript item's per-item cache key.
    fn item_dynamic_stamp(
        &self,
        _entries: &[TranscriptEntry],
        _index: usize,
        _env: &TuiLayoutEnv<'_>,
    ) -> Option<u64> {
        None
    }

    /// Handles a click or interaction on a [`TuiSpot`] owned by this plugin.
    fn on_spot_event(
        &self,
        _spot: &TuiSpot,
        _event: TuiSpotEvent,
        _entries: &[TranscriptEntry],
        _env: &TuiLayoutEnv<'_>,
    ) -> TuiEffect {
        TuiEffect::None
    }

    /// Receives live agent, settled-turn, appended-entry, session-load, and reset lifecycle events.
    fn on_tui_event(&self, _event: TuiLifecycleEvent<'_>, _now_ms: i64) {}

    /// Drains any queued host effects produced during [`Self::on_tui_event`].
    fn drain_effects(&self) -> Vec<TuiEffect> {
        Vec::new()
    }
}

/// Next-handler continuation for [`ToolWidgetRenderer::render_tool`].
pub type NextToolWidget<'a> = &'a dyn Fn(
    &TranscriptEntry,
    usize,
    bool,
    bool,
    &TuiLayoutEnv<'_>,
    &dyn TuiHost,
) -> Option<RenderedView>;

/// Composable direct-Ratatui renderer for one tool transcript item.
pub trait ToolWidgetRenderer: Send + Sync {
    fn revision(&self) -> u64 {
        0
    }

    fn matches(&self, _tool_name: &str) -> bool {
        true
    }

    #[allow(clippy::too_many_arguments)]
    fn render_tool(
        &self,
        entry: &TranscriptEntry,
        width: usize,
        expanded: bool,
        unframed: bool,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
        next: NextToolWidget<'_>,
    ) -> Option<RenderedView>;
}

/// Next-handler continuation for [`MessageWidgetRenderer::render_message`].
pub type NextMessageWidget<'a> =
    &'a dyn Fn(&TranscriptEntry, usize, &TuiLayoutEnv<'_>, &dyn TuiHost) -> Option<RenderedView>;

/// Composable direct-Ratatui renderer for one non-tool transcript message item.
pub trait MessageWidgetRenderer: Send + Sync {
    fn revision(&self) -> u64 {
        0
    }

    fn render_message(
        &self,
        entry: &TranscriptEntry,
        width: usize,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
        next: NextMessageWidget<'_>,
    ) -> Option<RenderedView>;
}
