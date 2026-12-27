//! Companion [`TuiPlugin`] lifecycle, [`TuiRegisterContext`], [`TuiOverlayLauncher`],
//! and immutable generation-local [`TuiRegistry`].

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use ratatui_core::buffer::Buffer;
use ratatui_core::layout::Rect;
use ratatui_core::text::Span;

use crate::{
    AbortSignal, FrozenRegistries, PluginContextError, PluginContextResult, PluginId,
    RegistriesBuilder, Result,
};

use super::{
    ErasedTuiOverlay, MarkdownContext, MarkdownMiddleware, MessageWidgetRenderer,
    NextMessageWidget, NextToolWidget, NextTranscriptLayout, RenderedView, ToolWidgetRenderer,
    TranscriptEntry, TranscriptLayout, TranscriptMiddleware, TuiCopyFilter, TuiCopyRange,
    TuiCursor, TuiEditorHint, TuiEffect, TuiHost, TuiLayoutEnv, TuiLifecycleEvent, TuiMouseEvent,
    TuiOverlay, TuiRegionPlacement, TuiRegionWidget, TuiSpot, TuiSpotEvent, erase_tui_overlay,
};

/// Feature-independent extension slot key used to store [`TuiRegistry`] inside [`FrozenRegistries`].
pub const TUI_REGISTRY_SLOT: &str = "pi.tui.registry.v1";

/// Host bridge accepting type-erased interactive overlays and async repaint notifications from
/// Ratatui plugins.
pub trait TuiOverlayHost: Send + Sync {
    fn open_overlay(
        &self,
        overlay: Box<dyn ErasedTuiOverlay>,
        signal: AbortSignal,
    ) -> PluginContextResult<()>;

    /// Wakes the host TUI event loop to schedule a repaint (for example after an async probe
    /// updates a [`TuiRegionWidget`]). Safe to call from any thread or Tokio task.
    fn request_repaint(&self) {}
}

/// Cloneable repaint waker handed to Ratatui plugins via [`TuiRegisterContext::repaint_handle`]
/// or [`TuiOverlayLauncher::repaint_handle`].
#[derive(Clone)]
pub struct TuiRepaintHandle {
    host: Arc<dyn TuiOverlayHost>,
}

impl Default for TuiRepaintHandle {
    fn default() -> Self {
        Self::noop()
    }
}

impl std::fmt::Debug for TuiRepaintHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("TuiRepaintHandle").finish()
    }
}

impl TuiRepaintHandle {
    pub fn noop() -> Self {
        Self {
            host: Arc::new(UnavailableTuiOverlayHost),
        }
    }

    pub fn request_repaint(&self) {
        self.host.request_repaint();
    }
}

/// Default no-op overlay host used when running outside an interactive TUI.
#[derive(Debug, Default)]
struct UnavailableTuiOverlayHost;

impl TuiOverlayHost for UnavailableTuiOverlayHost {
    fn open_overlay(
        &self,
        mut overlay: Box<dyn ErasedTuiOverlay>,
        _signal: AbortSignal,
    ) -> PluginContextResult<()> {
        overlay.cancel();
        Err(PluginContextError::Unavailable(
            "interactive TUI overlay host is unavailable".to_string(),
        ))
    }
}

/// Cloneable async overlay launcher handed to Ratatui plugins during [`TuiPlugin::register_tui`].
///
/// Plugins store this handle inside their slash commands (or background callbacks) to open an
/// interactive [`TuiOverlay`] and await its typed output without altering [`crate::UiContextAccess`]
/// or depending on `pi-session`.
#[derive(Clone)]
pub struct TuiOverlayLauncher {
    host: Arc<dyn TuiOverlayHost>,
    available: bool,
}

impl Default for TuiOverlayLauncher {
    fn default() -> Self {
        Self::unavailable()
    }
}

impl std::fmt::Debug for TuiOverlayLauncher {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TuiOverlayLauncher")
            .field("available", &self.available)
            .finish()
    }
}

impl TuiOverlayLauncher {
    pub fn new(host: Arc<dyn TuiOverlayHost>) -> Self {
        Self {
            host,
            available: true,
        }
    }

    pub fn unavailable() -> Self {
        Self {
            host: Arc::new(UnavailableTuiOverlayHost),
            available: false,
        }
    }

    pub fn is_available(&self) -> bool {
        self.available
    }

    /// Wakes the host TUI event loop so updated plugin regions/chrome repaint promptly.
    pub fn request_repaint(&self) {
        self.host.request_repaint();
    }

    /// Returns a lightweight cloneable repaint handle for background tasks and region widgets.
    pub fn repaint_handle(&self) -> TuiRepaintHandle {
        TuiRepaintHandle {
            host: Arc::clone(&self.host),
        }
    }

    /// Opens `overlay` inside the host TUI without awaiting its completion (fire-and-forget).
    ///
    /// Safe to call synchronously from Ratatui event handlers across native `cdylib` boundaries
    /// without spawning a Tokio task or worker thread.
    pub fn open_overlay<O: TuiOverlay>(
        &self,
        overlay: O,
        signal: AbortSignal,
    ) -> PluginContextResult<()> {
        if !self.available {
            return Err(PluginContextError::Unavailable(
                "interactive TUI overlay host is unavailable".to_string(),
            ));
        }
        if signal.is_aborted() {
            return Ok(());
        }
        let (erased, _rx) = erase_tui_overlay(overlay);
        self.host.open_overlay(erased, signal)
    }

    /// Opens `overlay` inside the host TUI and awaits its typed completion or cancellation (`None`).
    pub async fn run_overlay<O: TuiOverlay>(
        &self,
        overlay: O,
        signal: AbortSignal,
    ) -> PluginContextResult<Option<O::Output>> {
        if !self.available {
            return Err(PluginContextError::Unavailable(
                "interactive TUI overlay host is unavailable".to_string(),
            ));
        }
        if signal.is_aborted() {
            return Ok(None);
        }
        let (erased, rx) = erase_tui_overlay(overlay);
        self.host.open_overlay(erased, signal.clone())?;
        let cancelled = signal.wait();
        futures::pin_mut!(rx, cancelled);
        match futures::future::select(rx, cancelled).await {
            futures::future::Either::Left((result, _)) => Ok(result.ok().flatten()),
            futures::future::Either::Right(((), _)) => Ok(None),
        }
    }
}

/// Opt-in companion trait implemented alongside [`crate::Plugin`] by Ratatui-enabled plugins.
///
/// Keeping TUI registration on a separate trait preserves 100% byte-identical layout and vtable
/// compatibility for [`crate::Plugin`] and [`crate::RegisterContext`] across feature sets.
pub trait TuiPlugin: Send + Sync {
    fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> Result<()>;
}

/// Registration context passed to [`TuiPlugin::register_tui`] while building one generation.
pub struct TuiRegisterContext<'a> {
    owner: PluginId,
    overlay_launcher: TuiOverlayLauncher,
    builder: &'a mut TuiRegistryBuilder,
}

impl<'a> TuiRegisterContext<'a> {
    pub fn new(
        owner: PluginId,
        overlay_launcher: TuiOverlayLauncher,
        builder: &'a mut TuiRegistryBuilder,
    ) -> Self {
        Self {
            owner,
            overlay_launcher,
            builder,
        }
    }

    pub fn plugin_id(&self) -> &PluginId {
        &self.owner
    }

    pub fn overlay_launcher(&self) -> TuiOverlayLauncher {
        self.overlay_launcher.clone()
    }

    pub fn repaint_handle(&self) -> TuiRepaintHandle {
        self.overlay_launcher.repaint_handle()
    }

    pub fn register_transcript_middleware(&mut self, middleware: Arc<dyn TranscriptMiddleware>) {
        self.builder
            .transcript_middlewares
            .push((self.owner.clone(), middleware));
    }

    pub fn register_tool_widget_renderer(&mut self, renderer: Arc<dyn ToolWidgetRenderer>) {
        self.builder
            .tool_renderers
            .push((self.owner.clone(), renderer));
    }

    pub fn register_message_widget_renderer(&mut self, renderer: Arc<dyn MessageWidgetRenderer>) {
        self.builder
            .message_renderers
            .push((self.owner.clone(), renderer));
    }

    pub fn register_markdown_middleware(&mut self, middleware: Arc<dyn MarkdownMiddleware>) {
        self.builder
            .markdown_middlewares
            .push((self.owner.clone(), middleware));
    }

    pub fn register_copy_filter(&mut self, filter: Arc<dyn TuiCopyFilter>) {
        self.builder.copy_filters.push((self.owner.clone(), filter));
    }

    pub fn register_tui_region(&mut self, region: Arc<dyn TuiRegionWidget>) {
        self.builder.regions.push((self.owner.clone(), region));
    }

    pub fn register_editor_hint(&mut self, hint: Arc<dyn TuiEditorHint>) {
        self.builder.editor_hints.push((self.owner.clone(), hint));
    }
}

/// Mutable builder collecting TUI registrations while a generation is prepared.
#[derive(Default)]
pub struct TuiRegistryBuilder {
    transcript_middlewares: Vec<(PluginId, Arc<dyn TranscriptMiddleware>)>,
    tool_renderers: Vec<(PluginId, Arc<dyn ToolWidgetRenderer>)>,
    message_renderers: Vec<(PluginId, Arc<dyn MessageWidgetRenderer>)>,
    markdown_middlewares: Vec<(PluginId, Arc<dyn MarkdownMiddleware>)>,
    copy_filters: Vec<(PluginId, Arc<dyn TuiCopyFilter>)>,
    regions: Vec<(PluginId, Arc<dyn TuiRegionWidget>)>,
    editor_hints: Vec<(PluginId, Arc<dyn TuiEditorHint>)>,
}

impl TuiRegistryBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_plugin(
        &mut self,
        owner: PluginId,
        plugin: &dyn TuiPlugin,
        overlay_launcher: TuiOverlayLauncher,
    ) -> Result<()> {
        let mut ctx = TuiRegisterContext::new(owner, overlay_launcher, self);
        plugin.register_tui(&mut ctx)
    }

    pub fn freeze(self) -> TuiRegistry {
        TuiRegistry {
            transcript_middlewares: self.transcript_middlewares.into(),
            tool_renderers: self.tool_renderers.into(),
            message_renderers: self.message_renderers.into(),
            markdown_middlewares: self.markdown_middlewares.into(),
            copy_filters: self.copy_filters.into(),
            regions: self.regions.into(),
            editor_hints: self.editor_hints.into(),
        }
    }

    /// Freezes and installs this registry into the feature-independent extension store on
    /// [`RegistriesBuilder`].
    pub fn install_into(self, registries: &mut RegistriesBuilder) {
        let frozen = Arc::new(self.freeze());
        registries.register_extension(PluginId::new("pi-tui"), TUI_REGISTRY_SLOT, frozen);
    }
}

/// Immutable, generation-local registry of Ratatui plugin extensions.
#[derive(Default)]
pub struct TuiRegistry {
    transcript_middlewares: Arc<[(PluginId, Arc<dyn TranscriptMiddleware>)]>,
    tool_renderers: Arc<[(PluginId, Arc<dyn ToolWidgetRenderer>)]>,
    message_renderers: Arc<[(PluginId, Arc<dyn MessageWidgetRenderer>)]>,
    markdown_middlewares: Arc<[(PluginId, Arc<dyn MarkdownMiddleware>)]>,
    copy_filters: Arc<[(PluginId, Arc<dyn TuiCopyFilter>)]>,
    regions: Arc<[(PluginId, Arc<dyn TuiRegionWidget>)]>,
    editor_hints: Arc<[(PluginId, Arc<dyn TuiEditorHint>)]>,
}

impl std::fmt::Debug for TuiRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TuiRegistry")
            .field("transcript_middlewares", &self.transcript_middlewares.len())
            .field("tool_renderers", &self.tool_renderers.len())
            .field("message_renderers", &self.message_renderers.len())
            .field("markdown_middlewares", &self.markdown_middlewares.len())
            .field("copy_filters", &self.copy_filters.len())
            .field("regions", &self.regions.len())
            .field("editor_hints", &self.editor_hints.len())
            .finish()
    }
}

impl TuiRegistry {
    pub fn is_empty(&self) -> bool {
        self.transcript_middlewares.is_empty()
            && self.tool_renderers.is_empty()
            && self.message_renderers.is_empty()
            && self.markdown_middlewares.is_empty()
            && self.copy_filters.is_empty()
            && self.regions.is_empty()
            && self.editor_hints.is_empty()
    }

    pub fn has_transcript_middleware(&self) -> bool {
        !self.transcript_middlewares.is_empty()
    }

    pub fn has_markdown_middleware(&self) -> bool {
        !self.markdown_middlewares.is_empty()
    }

    pub fn has_tool_widget_renderers(&self) -> bool {
        !self.tool_renderers.is_empty()
    }

    pub fn has_message_widget_renderers(&self) -> bool {
        !self.message_renderers.is_empty()
    }

    pub fn markdown_middlewares(&self) -> Vec<Arc<dyn MarkdownMiddleware>> {
        self.markdown_middlewares
            .iter()
            .map(|(_, mw)| Arc::clone(mw))
            .collect()
    }

    /// Revision hash across transcript-affecting middlewares and renderers ONLY
    /// (`TranscriptMiddleware`, `MarkdownMiddleware`, `ToolWidgetRenderer`, `MessageWidgetRenderer`).
    ///
    /// Excluded from region/chrome-only ticks so footer probes or popovers never invalidate
    /// the host's transcript layout cache.
    pub fn transcript_revision(&self) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        for (owner, mw) in self.transcript_middlewares.iter() {
            owner.hash(&mut hasher);
            let rev = catch_unwind(AssertUnwindSafe(|| mw.state_revision())).unwrap_or(0);
            rev.hash(&mut hasher);
        }
        for (owner, mw) in self.markdown_middlewares.iter() {
            owner.hash(&mut hasher);
            let rev = catch_unwind(AssertUnwindSafe(|| mw.revision())).unwrap_or(0);
            rev.hash(&mut hasher);
        }
        for (owner, r) in self.tool_renderers.iter() {
            owner.hash(&mut hasher);
            let rev = catch_unwind(AssertUnwindSafe(|| r.revision())).unwrap_or(0);
            rev.hash(&mut hasher);
        }
        for (owner, r) in self.message_renderers.iter() {
            owner.hash(&mut hasher);
            let rev = catch_unwind(AssertUnwindSafe(|| r.revision())).unwrap_or(0);
            rev.hash(&mut hasher);
        }
        hasher.finish()
    }

    /// Revision hash across per-item renderers ONLY (`MarkdownMiddleware`, `ToolWidgetRenderer`,
    /// `MessageWidgetRenderer`), excluding [`TranscriptMiddleware::state_revision`].
    ///
    /// Allows transcript-level layout interactions (turn/group folding, appended custom entries)
    /// to re-run middleware orchestration without wiping per-item render caches.
    pub fn item_render_revision(&self) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        for (owner, mw) in self.markdown_middlewares.iter() {
            owner.hash(&mut hasher);
            let rev = catch_unwind(AssertUnwindSafe(|| mw.revision())).unwrap_or(0);
            rev.hash(&mut hasher);
        }
        for (owner, r) in self.tool_renderers.iter() {
            owner.hash(&mut hasher);
            let rev = catch_unwind(AssertUnwindSafe(|| r.revision())).unwrap_or(0);
            rev.hash(&mut hasher);
        }
        for (owner, r) in self.message_renderers.iter() {
            owner.hash(&mut hasher);
            let rev = catch_unwind(AssertUnwindSafe(|| r.revision())).unwrap_or(0);
            rev.hash(&mut hasher);
        }
        hasher.finish()
    }

    /// Revision hash across [`MarkdownMiddleware`]s ONLY (for streaming Markdown caches).
    pub fn markdown_revision(&self) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        for (owner, mw) in self.markdown_middlewares.iter() {
            owner.hash(&mut hasher);
            let rev = catch_unwind(AssertUnwindSafe(|| mw.revision())).unwrap_or(0);
            rev.hash(&mut hasher);
        }
        hasher.finish()
    }

    /// Revision hash across registered [`TuiRegionWidget`]s (chrome/header/footer/editor bars).
    pub fn region_revision(&self) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        for (owner, region) in self.regions.iter() {
            owner.hash(&mut hasher);
            let rev = catch_unwind(AssertUnwindSafe(|| region.revision())).unwrap_or(0);
            rev.hash(&mut hasher);
        }
        hasher.finish()
    }

    /// Combined revision hash across all registered TUI middlewares, renderers, and regions.
    pub fn combined_revision(&self) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        self.transcript_revision().hash(&mut hasher);
        self.region_revision().hash(&mut hasher);
        hasher.finish()
    }

    /// Combines optional per-item cache stamps across all registered transcript middlewares.
    pub fn item_dynamic_stamp(
        &self,
        entries: &[TranscriptEntry],
        index: usize,
        env: &TuiLayoutEnv<'_>,
    ) -> Option<u64> {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        let mut any = false;
        for (owner, mw) in self.transcript_middlewares.iter() {
            if let Ok(Some(stamp)) = catch_unwind(AssertUnwindSafe(|| {
                mw.item_dynamic_stamp(entries, index, env)
            })) {
                owner.hash(&mut hasher);
                stamp.hash(&mut hasher);
                any = true;
            }
        }
        any.then(|| hasher.finish().max(1))
    }

    /// Executes the composable [`TranscriptMiddleware`] chain around `stock_next`.
    ///
    /// Later-registered plugins form outer wrappers (invoked first, delegating inward to `next`).
    /// Panics inside a plugin middleware are caught so they degrade gracefully to `next` instead
    /// of unwinding across a native `cdylib` boundary.
    pub fn run_transcript_middleware(
        &self,
        entries: &[TranscriptEntry],
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
        stock_next: NextTranscriptLayout<'_>,
    ) -> TranscriptLayout {
        fn run_slice(
            slice: &[(PluginId, Arc<dyn TranscriptMiddleware>)],
            entries: &[TranscriptEntry],
            env: &TuiLayoutEnv<'_>,
            host: &dyn TuiHost,
            stock_next: NextTranscriptLayout<'_>,
        ) -> TranscriptLayout {
            let Some(((_, outer), rest)) = slice.split_last() else {
                return stock_next(entries, env, host);
            };
            let next = |entries: &[TranscriptEntry], env: &TuiLayoutEnv<'_>, host: &dyn TuiHost| {
                run_slice(rest, entries, env, host, stock_next)
            };
            catch_unwind(AssertUnwindSafe(|| outer.layout(entries, env, host, &next)))
                .unwrap_or_else(|_| run_slice(rest, entries, env, host, stock_next))
        }

        run_slice(&self.transcript_middlewares, entries, env, host, stock_next)
    }

    /// Executes the composable [`ToolWidgetRenderer`] chain around `stock_next`.
    #[allow(clippy::too_many_arguments)]
    pub fn render_tool_widget(
        &self,
        entry: &TranscriptEntry,
        tool_name: &str,
        width: usize,
        expanded: bool,
        unframed: bool,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
        stock_next: NextToolWidget<'_>,
    ) -> Option<RenderedView> {
        fn run_slice(
            slice: &[(PluginId, Arc<dyn ToolWidgetRenderer>)],
            entry: &TranscriptEntry,
            tool_name: &str,
            width: usize,
            expanded: bool,
            unframed: bool,
            env: &TuiLayoutEnv<'_>,
            host: &dyn TuiHost,
            stock_next: NextToolWidget<'_>,
        ) -> Option<RenderedView> {
            let Some(((_, outer), rest)) = slice.split_last() else {
                return stock_next(entry, width, expanded, unframed, env, host);
            };
            let matched =
                catch_unwind(AssertUnwindSafe(|| outer.matches(tool_name))).unwrap_or(false);
            if !matched {
                return run_slice(
                    rest, entry, tool_name, width, expanded, unframed, env, host, stock_next,
                );
            }
            let next = |entry: &TranscriptEntry,
                        width: usize,
                        expanded: bool,
                        unframed: bool,
                        env: &TuiLayoutEnv<'_>,
                        host: &dyn TuiHost| {
                run_slice(
                    rest, entry, tool_name, width, expanded, unframed, env, host, stock_next,
                )
            };
            catch_unwind(AssertUnwindSafe(|| {
                outer.render_tool(entry, width, expanded, unframed, env, host, &next)
            }))
            .unwrap_or_else(|_| {
                run_slice(
                    rest, entry, tool_name, width, expanded, unframed, env, host, stock_next,
                )
            })
        }

        run_slice(
            &self.tool_renderers,
            entry,
            tool_name,
            width,
            expanded,
            unframed,
            env,
            host,
            stock_next,
        )
    }

    /// Executes the composable [`MessageWidgetRenderer`] chain around `stock_next`.
    pub fn render_message_widget(
        &self,
        entry: &TranscriptEntry,
        width: usize,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
        stock_next: NextMessageWidget<'_>,
    ) -> Option<RenderedView> {
        fn run_slice(
            slice: &[(PluginId, Arc<dyn MessageWidgetRenderer>)],
            entry: &TranscriptEntry,
            width: usize,
            env: &TuiLayoutEnv<'_>,
            host: &dyn TuiHost,
            stock_next: NextMessageWidget<'_>,
        ) -> Option<RenderedView> {
            let Some(((_, outer), rest)) = slice.split_last() else {
                return stock_next(entry, width, env, host);
            };
            let next = |entry: &TranscriptEntry,
                        width: usize,
                        env: &TuiLayoutEnv<'_>,
                        host: &dyn TuiHost| {
                run_slice(rest, entry, width, env, host, stock_next)
            };
            catch_unwind(AssertUnwindSafe(|| {
                outer.render_message(entry, width, env, host, &next)
            }))
            .unwrap_or_else(|_| run_slice(rest, entry, width, env, host, stock_next))
        }

        run_slice(&self.message_renderers, entry, width, env, host, stock_next)
    }

    /// Runs [`MarkdownMiddleware::preprocess`] in registration order.
    pub fn preprocess_markdown(&self, source: &str, ctx: &MarkdownContext<'_>) -> Option<String> {
        let mut current: Option<String> = None;
        for (_, mw) in self.markdown_middlewares.iter() {
            let input = current.as_deref().unwrap_or(source);
            if let Ok(Some(updated)) = catch_unwind(AssertUnwindSafe(|| mw.preprocess(input, ctx)))
            {
                current = Some(updated);
            }
        }
        current
    }

    /// Runs [`MarkdownMiddleware::transform_inline`] in registration order.
    pub fn transform_markdown_inline(
        &self,
        mut spans: Vec<Span<'static>>,
        ctx: &MarkdownContext<'_>,
    ) -> Vec<Span<'static>> {
        for (_, mw) in self.markdown_middlewares.iter() {
            let backup = spans.clone();
            spans = catch_unwind(AssertUnwindSafe(|| mw.transform_inline(spans, ctx)))
                .unwrap_or(backup);
        }
        spans
    }

    /// Runs [`MarkdownMiddleware::render_code_block`] (outermost/latest plugin wins).
    pub fn render_markdown_code_block(
        &self,
        lang: &str,
        code: &str,
        ctx: &MarkdownContext<'_>,
        host: &dyn TuiHost,
    ) -> Option<RenderedView> {
        for (_, mw) in self.markdown_middlewares.iter().rev() {
            if let Ok(Some(view)) = catch_unwind(AssertUnwindSafe(|| {
                mw.render_code_block(lang, code, ctx, host)
            })) {
                return Some(view);
            }
        }
        None
    }

    /// Runs [`MarkdownMiddleware::decorate_blockquote`] in registration order.
    pub fn decorate_markdown_blockquote(
        &self,
        quote_text: &str,
        mut rendered: RenderedView,
        ctx: &MarkdownContext<'_>,
        host: &dyn TuiHost,
    ) -> RenderedView {
        for (_, mw) in self.markdown_middlewares.iter() {
            let backup = rendered.clone();
            rendered = catch_unwind(AssertUnwindSafe(|| {
                mw.decorate_blockquote(quote_text, rendered, ctx, host)
            }))
            .unwrap_or(backup);
        }
        rendered
    }

    /// Dispatches a [`TuiSpot`] interaction to its owning middleware(s).
    pub fn dispatch_spot_event(
        &self,
        spot: &TuiSpot,
        event: TuiSpotEvent,
        entries: &[TranscriptEntry],
        env: &TuiLayoutEnv<'_>,
    ) -> TuiEffect {
        let mut effects = Vec::new();
        for (owner, mw) in self.transcript_middlewares.iter().rev() {
            if owner == &spot.owner
                && let Ok(effect) = catch_unwind(AssertUnwindSafe(|| {
                    mw.on_spot_event(spot, event, entries, env)
                }))
                && !effect.is_none()
            {
                effects.push(effect);
            }
        }
        TuiEffect::batch(effects)
    }

    /// Broadcasts a lifecycle event to every registered [`TranscriptMiddleware`] and
    /// [`TuiRegionWidget`], draining any resulting [`TuiEffect`]s.
    pub fn dispatch_tui_event(&self, event: TuiLifecycleEvent<'_>, now_ms: i64) -> Vec<TuiEffect> {
        let clone_event = || match &event {
            TuiLifecycleEvent::Agent(e) => TuiLifecycleEvent::Agent(e),
            TuiLifecycleEvent::AgentSettled {
                aborted,
                run_id,
                run,
                entries,
            } => TuiLifecycleEvent::AgentSettled {
                aborted: *aborted,
                run_id: *run_id,
                run: *run,
                entries,
            },
            TuiLifecycleEvent::EntryAppended { entry, entries } => {
                TuiLifecycleEvent::EntryAppended { entry, entries }
            }
            TuiLifecycleEvent::SessionLoaded {
                session_entries,
                runs,
                entries,
            } => TuiLifecycleEvent::SessionLoaded {
                session_entries,
                runs,
                entries,
            },
            TuiLifecycleEvent::RunsSynced { runs } => TuiLifecycleEvent::RunsSynced { runs },
            TuiLifecycleEvent::UsageRecorded(usage) => TuiLifecycleEvent::UsageRecorded(usage),
            TuiLifecycleEvent::Reset(reason) => TuiLifecycleEvent::Reset(*reason),
        };
        let mut effects = Vec::new();
        for (_, mw) in self.transcript_middlewares.iter() {
            let _ = catch_unwind(AssertUnwindSafe(|| mw.on_tui_event(clone_event(), now_ms)));
            if let Ok(drained) = catch_unwind(AssertUnwindSafe(|| mw.drain_effects())) {
                effects.extend(drained);
            }
        }
        for (_, region) in self.regions.iter() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                region.on_tui_event(clone_event(), now_ms);
            }));
            if let Ok(drained) = catch_unwind(AssertUnwindSafe(|| region.drain_effects())) {
                effects.extend(drained);
            }
        }
        effects
    }

    pub fn has_tui_event_listeners(&self) -> bool {
        !self.transcript_middlewares.is_empty() || !self.regions.is_empty()
    }

    /// Collects non-empty top-border editor hints from all registered [`TuiEditorHint`] providers.
    pub fn editor_hints(&self, env: &TuiLayoutEnv<'_>, host: &dyn TuiHost) -> Vec<String> {
        self.editor_hints
            .iter()
            .filter_map(|(_, provider)| {
                catch_unwind(AssertUnwindSafe(|| provider.hint(env, host)))
                    .ok()
                    .flatten()
            })
            .filter(|text| !text.trim().is_empty())
            .collect()
    }

    pub fn has_editor_hints(&self) -> bool {
        !self.editor_hints.is_empty()
    }

    /// Runs registered [`TuiCopyFilter`]s in registration order over copied screen text.
    pub fn apply_copy_filters(
        &self,
        text: &str,
        screen_rows: &[&str],
        range: TuiCopyRange,
    ) -> String {
        let mut current = text.to_string();
        for (_, filter) in self.copy_filters.iter() {
            if let Ok(Some(updated)) = catch_unwind(AssertUnwindSafe(|| {
                filter.filter_copy(&current, screen_rows, range)
            })) {
                current = updated;
            }
        }
        current
    }

    /// Safe panic-bounded wrapper for [`TuiRegionWidget::desired_height`].
    pub fn region_desired_height(
        region: &dyn TuiRegionWidget,
        width: u16,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
    ) -> u16 {
        catch_unwind(AssertUnwindSafe(|| region.desired_height(width, env, host))).unwrap_or(0)
    }

    /// Safe panic-bounded wrapper for [`TuiRegionWidget::render`].
    pub fn region_render(
        region: &dyn TuiRegionWidget,
        area: Rect,
        buf: &mut Buffer,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
    ) {
        let _ = catch_unwind(AssertUnwindSafe(|| region.render(area, buf, env, host)));
    }

    /// Safe panic-bounded wrapper for [`TuiRegionWidget::hover_cursor`].
    pub fn region_hover_cursor(
        region: &dyn TuiRegionWidget,
        col: u16,
        row: u16,
        area: Rect,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
    ) -> TuiCursor {
        catch_unwind(AssertUnwindSafe(|| {
            region.hover_cursor(col, row, area, env, host)
        }))
        .unwrap_or(TuiCursor::Default)
    }

    /// Safe panic-bounded wrapper for [`TuiRegionWidget::handle_mouse`].
    pub fn region_handle_mouse(
        region: &dyn TuiRegionWidget,
        mouse: TuiMouseEvent,
        area: Rect,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
    ) -> TuiEffect {
        catch_unwind(AssertUnwindSafe(|| {
            region.handle_mouse(mouse, area, env, host)
        }))
        .unwrap_or(TuiEffect::None)
    }

    /// Returns registered [`TuiRegionWidget`]s for `placement`, ordered by descending priority
    /// (preserving registration order on ties).
    pub fn regions_for(&self, placement: TuiRegionPlacement) -> Vec<Arc<dyn TuiRegionWidget>> {
        let mut matched = self
            .regions
            .iter()
            .enumerate()
            .filter(|(_, (_, region))| region.placement() == placement)
            .map(|(idx, (_, region))| (region.priority(), idx, Arc::clone(region)))
            .collect::<Vec<_>>();
        matched.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        matched.into_iter().map(|(_, _, region)| region).collect()
    }
}

/// Extension method exposing the frozen [`TuiRegistry`] on [`FrozenRegistries`].
pub trait TuiFrozenRegistriesExt {
    fn tui_registry(&self) -> Arc<TuiRegistry>;
}

impl TuiFrozenRegistriesExt for FrozenRegistries {
    /// Returns the generation's frozen [`TuiRegistry`] (or an empty registry if none was built).
    fn tui_registry(&self) -> Arc<TuiRegistry> {
        self.extension_for_slot::<TuiRegistry>(TUI_REGISTRY_SLOT)
            .unwrap_or_else(|| Arc::new(TuiRegistry::default()))
    }
}
