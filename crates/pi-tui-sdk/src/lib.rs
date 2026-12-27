#![forbid(unsafe_code)]

//! First-class Ratatui TUI Plugin SDK (`pi-tui-sdk`).
//!
//! Backed directly by `ratatui-core` + `ratatui-widgets` (zero `crossterm` or OS terminal I/O
//! dependencies). Every trait signature across plugin boundaries uses `ratatui-core` types only
//! (`Line`, `Span`, `Style`, `Color`, `Rect`, `Buffer`), while `widgets` re-exports
//! `ratatui-widgets` for direct widget rendering inside plugins.

extern crate self as pi_tui_sdk;

pub use pi_contract::{
    AbortHandle, AbortSignal, ActivityId, ActivityLookup, ActivitySnapshot, ActivityStatus,
    AgentEvent, CoreError, EmptyActivityLookup, Environment, FrameStyle, FrozenRegistries,
    MessagePresentationContext, MessagePresenter, NoticeLevel, PluginContextError,
    PluginContextResult, PluginId, Presentation, PresentationDensity, PresentationIconSet,
    PresentationPreferences, PresentationRegistry, RegistriesBuilder, Result, SemanticColor,
    SessionEntryView, StatusIcon, StyleColor, StyleModifiers, ToolCallId, ToolPresentationContext,
    ToolPresenter, TreeNode, UiComponent, UiComponentUpdate, UiComponentWaker, UiMouseButton,
    UiMouseEvent, UiMouseEventKind, Usage, ViewBlock, ViewLine, ViewSpan, ViewStyle,
};
pub use ratatui_core::widgets::{StatefulWidget, Widget};
pub use ratatui_core::{buffer, layout, style, symbols, text};
pub use ratatui_widgets as widgets;

/// Ratatui companion plugin ABI version (ABI 8 adds `TuiSessionMetrics` onto `TuiLayoutEnv`).
pub const RATATUI_PLUGIN_ABI_VERSION: u32 = 8;

/// Compile-time FNV-1a layout signature over the `ratatui-core` types crossing ABI boundaries.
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

pub mod chrome;
mod interaction;
mod markdown;
mod plugin;
mod theme;
mod transcript;

pub use interaction::{
    ErasedOverlayUpdate, ErasedTuiOverlay, PopoverOutsideClick, ScrollClipMeta, ScrollClippedView,
    TuiCopyFilter, TuiCopyRange, TuiCursor, TuiEditorHint, TuiEffect, TuiHoverBand, TuiKeyCode,
    TuiKeyEvent, TuiKeyModifiers, TuiMouseButton, TuiMouseEvent, TuiMouseEventKind, TuiOverlay,
    TuiOverlayPlacement, TuiOverlayUpdate, TuiRegionPlacement, TuiRegionWidget, TuiScrollRegion,
    TuiSpot, TuiSpotEvent, TuiSpotHover, TuiSpotKey, erase_tui_overlay,
};
pub use markdown::{DiffRenderRequest, MarkdownContext, MarkdownMiddleware, MarkdownOpts};
pub use plugin::{
    TUI_REGISTRY_SLOT, TuiFrozenRegistriesExt, TuiOverlayHost, TuiOverlayLauncher, TuiPlugin,
    TuiRegisterContext, TuiRegistry, TuiRegistryBuilder, TuiRepaintHandle,
};
pub use theme::{
    DefaultTuiTheme, ThemeBgToken, ThemeToken, TuiAppearance, TuiTheme, parse_hex_rgb,
    rgb_to_ansi256,
};
pub use transcript::{
    AttachmentTransform, MessageWidgetRenderer, NextMessageWidget, NextToolWidget,
    NextTranscriptLayout, RenderedBlock, RenderedView, SharedToolArgs, ToolWidgetRenderer,
    TranscriptAssistantSegment, TranscriptEntry, TranscriptEntryKind, TranscriptEntryMeta,
    TranscriptLayout, TranscriptMiddleware, TranscriptRunOutcome, TranscriptRunSummary,
    TranscriptShellState, TranscriptToolState, TuiHost, TuiLayoutEnv, TuiLifecycleEvent,
    TuiResetReason, TuiSessionMetrics,
};

pub mod ratatui {
    pub use crate::*;
}

/// Ergonomic imports for Ratatui TUI plugin authors.
pub mod prelude {
    pub use super::{
        AttachmentTransform, DiffRenderRequest, MarkdownContext, MarkdownMiddleware, MarkdownOpts,
        MessageWidgetRenderer, NextMessageWidget, NextToolWidget, NextTranscriptLayout,
        PopoverOutsideClick, RenderedBlock, RenderedView, ScrollClipMeta, ScrollClippedView,
        SharedToolArgs, StatefulWidget, ThemeBgToken, ThemeToken, ToolWidgetRenderer,
        TranscriptAssistantSegment, TranscriptEntry, TranscriptEntryKind, TranscriptEntryMeta,
        TranscriptLayout, TranscriptMiddleware, TranscriptRunOutcome, TranscriptRunSummary,
        TranscriptShellState, TranscriptToolState, TuiAppearance, TuiCopyFilter, TuiCopyRange,
        TuiCursor, TuiEditorHint, TuiEffect, TuiFrozenRegistriesExt, TuiHost, TuiHoverBand,
        TuiKeyCode, TuiKeyEvent, TuiKeyModifiers, TuiLayoutEnv, TuiLifecycleEvent, TuiMouseButton,
        TuiMouseEvent, TuiMouseEventKind, TuiOverlay, TuiOverlayLauncher, TuiOverlayPlacement,
        TuiOverlayUpdate, TuiPlugin, TuiRegionPlacement, TuiRegionWidget, TuiRegisterContext,
        TuiRepaintHandle, TuiResetReason, TuiScrollRegion, TuiSessionMetrics, TuiSpot,
        TuiSpotEvent, TuiSpotHover, TuiSpotKey, TuiTheme, Widget,
    };
    pub use ratatui_core::buffer::Buffer;
    pub use ratatui_core::layout::{Alignment, Constraint, Direction, Layout, Rect};
    pub use ratatui_core::style::{Color, Modifier, Style};
    pub use ratatui_core::text::{Line, Span, Text};
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    struct DemoOverlay {
        cancelled: Arc<AtomicBool>,
    }

    impl TuiOverlay for DemoOverlay {
        type Output = String;

        fn title(&self) -> &str {
            "demo"
        }

        fn desired_height(&self, _width: u16, max_height: u16) -> u16 {
            max_height.min(4)
        }

        fn render(&self, _area: layout::Rect, _buf: &mut buffer::Buffer, _host: &dyn TuiHost) {}

        fn handle_key(
            &mut self,
            key: TuiKeyEvent,
            _area: layout::Rect,
        ) -> TuiOverlayUpdate<Self::Output> {
            match key.code {
                TuiKeyCode::Enter => TuiOverlayUpdate::Complete("saved".to_string()),
                TuiKeyCode::Char('!') => TuiOverlayUpdate::CompleteWithEffect(
                    "saved-with-effect".to_string(),
                    TuiEffect::RunCommand("/reload".to_string()),
                ),
                TuiKeyCode::Esc => TuiOverlayUpdate::Cancel,
                _ => TuiOverlayUpdate::Ignored,
            }
        }

        fn on_cancel(&mut self) {
            self.cancelled.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn erased_overlay_completes_and_cancels_cleanly() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let (mut erased, mut rx) = erase_tui_overlay(DemoOverlay {
            cancelled: Arc::clone(&cancelled),
        });
        assert_eq!(
            erased.handle_key(
                TuiKeyEvent::plain(TuiKeyCode::Enter),
                layout::Rect::default()
            ),
            ErasedOverlayUpdate::Closed {
                effect: TuiEffect::None
            }
        );
        assert_eq!(rx.try_recv().unwrap(), Some("saved".to_string()));
        assert!(!cancelled.load(Ordering::SeqCst));

        let cancelled2 = Arc::new(AtomicBool::new(false));
        let (erased2, mut rx2) = erase_tui_overlay(DemoOverlay {
            cancelled: Arc::clone(&cancelled2),
        });
        drop(erased2);
        assert!(cancelled2.load(Ordering::SeqCst));
        assert_eq!(rx2.try_recv().unwrap(), None);
    }

    #[test]
    fn tui_registry_round_trips_through_frozen_registries_and_exposes_session_metrics() {
        struct BannerPlugin;
        impl TuiPlugin for BannerPlugin {
            fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> crate::Result<()> {
                struct Banner;
                impl TuiRegionWidget for Banner {
                    fn id(&self) -> &str {
                        "banner"
                    }
                    fn placement(&self) -> TuiRegionPlacement {
                        TuiRegionPlacement::Header
                    }
                    fn desired_height(
                        &self,
                        _width: u16,
                        env: &TuiLayoutEnv<'_>,
                        _host: &dyn TuiHost,
                    ) -> u16 {
                        u16::from(env.metrics.queued_count.unwrap_or(0) > 0) + 1
                    }
                    fn render(
                        &self,
                        _area: layout::Rect,
                        _buf: &mut buffer::Buffer,
                        _env: &TuiLayoutEnv<'_>,
                        _host: &dyn TuiHost,
                    ) {
                    }
                }
                ctx.register_tui_region(Arc::new(Banner));
                Ok(())
            }
        }

        let mut tui_builder = TuiRegistryBuilder::new();
        tui_builder
            .register_plugin(
                PluginId::new("banner"),
                &BannerPlugin,
                TuiOverlayLauncher::unavailable(),
            )
            .unwrap();
        let mut registries = RegistriesBuilder::new();
        tui_builder.install_into(&mut registries);
        let frozen = registries.freeze();
        let tui = frozen.tui_registry();
        assert_eq!(tui.regions_for(TuiRegionPlacement::Header).len(), 1);
        assert_eq!(
            tui.regions_for(TuiRegionPlacement::Header)[0].id(),
            "banner"
        );

        let metrics = TuiSessionMetrics {
            queued_count: Some(2),
            git_branch: Some("feat/pi-2.0".to_string()),
            ..Default::default()
        };
        assert_eq!(metrics.queued_count, Some(2));
        assert_eq!(metrics.git_branch.as_deref(), Some("feat/pi-2.0"));
    }
}
