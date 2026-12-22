//! First-class Ratatui TUI Plugin SDK (`features = ["ratatui"]`).
//!
//! Backed directly by `ratatui-core` + `ratatui-widgets` (zero `crossterm` or OS terminal I/O
//! dependencies). Every trait signature across plugin boundaries uses `ratatui-core` types only
//! (`Line`, `Span`, `Style`, `Color`, `Rect`, `Buffer`), while `widgets` re-exports
//! `ratatui-widgets` for direct widget rendering inside plugins.

pub use ratatui_core::widgets::{StatefulWidget, Widget};
pub use ratatui_core::{buffer, layout, style, symbols, text};
pub use ratatui_widgets as widgets;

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
    TUI_REGISTRY_SLOT, TuiOverlayHost, TuiOverlayLauncher, TuiPlugin, TuiRegisterContext,
    TuiRegistry, TuiRegistryBuilder, TuiRepaintHandle,
};
pub use theme::{
    DefaultTuiTheme, ThemeBgToken, ThemeToken, TuiAppearance, TuiTheme, parse_hex_rgb,
    rgb_to_ansi256,
};
pub use transcript::{
    AttachmentTransform, MessageWidgetRenderer, NextMessageWidget, NextToolWidget,
    NextTranscriptLayout, RenderedBlock, RenderedView, ToolWidgetRenderer,
    TranscriptAssistantSegment, TranscriptEntry, TranscriptEntryKind, TranscriptEntryMeta,
    TranscriptLayout, TranscriptMiddleware, TranscriptRunOutcome, TranscriptRunSummary,
    TranscriptShellState, TranscriptToolState, TuiHost, TuiLayoutEnv, TuiLifecycleEvent,
    TuiResetReason,
};

/// Ergonomic imports for Ratatui TUI plugin authors.
pub mod prelude {
    pub use super::{
        AttachmentTransform, DiffRenderRequest, MarkdownContext, MarkdownMiddleware, MarkdownOpts,
        MessageWidgetRenderer, NextMessageWidget, NextToolWidget, NextTranscriptLayout,
        PopoverOutsideClick, RenderedBlock, RenderedView, ScrollClipMeta, ScrollClippedView,
        StatefulWidget, ThemeBgToken, ThemeToken, ToolWidgetRenderer, TranscriptAssistantSegment,
        TranscriptEntry, TranscriptEntryKind, TranscriptEntryMeta, TranscriptLayout,
        TranscriptMiddleware, TranscriptRunOutcome, TranscriptRunSummary, TranscriptShellState,
        TranscriptToolState, TuiAppearance, TuiCopyFilter, TuiCopyRange, TuiCursor, TuiEditorHint,
        TuiEffect, TuiHost, TuiHoverBand, TuiKeyCode, TuiKeyEvent, TuiKeyModifiers, TuiLayoutEnv,
        TuiLifecycleEvent, TuiMouseButton, TuiMouseEvent, TuiMouseEventKind, TuiOverlay,
        TuiOverlayLauncher, TuiOverlayPlacement, TuiOverlayUpdate, TuiPlugin, TuiRegionPlacement,
        TuiRegionWidget, TuiRegisterContext, TuiRepaintHandle, TuiResetReason, TuiScrollRegion,
        TuiSpot, TuiSpotEvent, TuiSpotHover, TuiSpotKey, TuiTheme, Widget,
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
    use crate::{AbortHandle, PluginId, RegistriesBuilder};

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

        let cancelled_eff = Arc::new(AtomicBool::new(false));
        let (mut erased_eff, mut rx_eff) = erase_tui_overlay(DemoOverlay {
            cancelled: Arc::clone(&cancelled_eff),
        });
        assert_eq!(
            erased_eff.handle_key(
                TuiKeyEvent::plain(TuiKeyCode::Char('!')),
                layout::Rect::default()
            ),
            ErasedOverlayUpdate::Closed {
                effect: TuiEffect::RunCommand("/reload".to_string())
            }
        );
        assert_eq!(
            rx_eff.try_recv().unwrap(),
            Some("saved-with-effect".to_string())
        );
        assert!(!cancelled_eff.load(Ordering::SeqCst));

        let cancelled2 = Arc::new(AtomicBool::new(false));
        let (erased2, mut rx2) = erase_tui_overlay(DemoOverlay {
            cancelled: Arc::clone(&cancelled2),
        });
        drop(erased2);
        assert!(cancelled2.load(Ordering::SeqCst));
        assert_eq!(rx2.try_recv().unwrap(), None);
    }

    #[test]
    fn tui_registry_round_trips_through_frozen_registries() {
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
                        _env: &TuiLayoutEnv<'_>,
                        _host: &dyn TuiHost,
                    ) -> u16 {
                        1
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
    }

    #[tokio::test]
    async fn unavailable_overlay_launcher_fails_gracefully() {
        let (_handle, signal) = AbortHandle::new();
        let launcher = TuiOverlayLauncher::unavailable();
        let cancelled = Arc::new(AtomicBool::new(false));
        let res = launcher
            .run_overlay(
                DemoOverlay {
                    cancelled: Arc::clone(&cancelled),
                },
                signal,
            )
            .await;
        assert!(res.is_err());
    }

    #[test]
    fn popover_placement_and_region_lifecycle_dispatch_work_across_sdk() {
        struct PopoverOverlay;
        impl TuiOverlay for PopoverOverlay {
            type Output = ();
            fn title(&self) -> &str {
                "popover"
            }
            fn placement(&self) -> TuiOverlayPlacement {
                TuiOverlayPlacement::Popover {
                    anchor_x: 12,
                    anchor_y: 22,
                    max_width: 40,
                    max_height: 8,
                    outside_click: PopoverOutsideClick::DismissAndConsume,
                }
            }
            fn desired_height(&self, _width: u16, max_height: u16) -> u16 {
                max_height.min(4)
            }
            fn render(&self, _area: layout::Rect, _buf: &mut buffer::Buffer, _host: &dyn TuiHost) {}
            fn handle_key(
                &mut self,
                _key: TuiKeyEvent,
                _area: layout::Rect,
            ) -> TuiOverlayUpdate<()> {
                TuiOverlayUpdate::Cancel
            }
        }

        let (erased, _rx) = erase_tui_overlay(PopoverOverlay);
        assert_eq!(
            erased.placement(),
            TuiOverlayPlacement::Popover {
                anchor_x: 12,
                anchor_y: 22,
                max_width: 40,
                max_height: 8,
                outside_click: PopoverOutsideClick::DismissAndConsume,
            }
        );

        let saw_reset = Arc::new(AtomicBool::new(false));
        struct StatusRegion(Arc<AtomicBool>);
        impl TuiRegionWidget for StatusRegion {
            fn id(&self) -> &str {
                "status"
            }
            fn placement(&self) -> TuiRegionPlacement {
                TuiRegionPlacement::Footer
            }
            fn desired_height(
                &self,
                _width: u16,
                _env: &TuiLayoutEnv<'_>,
                _host: &dyn TuiHost,
            ) -> u16 {
                1
            }
            fn render(
                &self,
                _area: layout::Rect,
                _buf: &mut buffer::Buffer,
                _env: &TuiLayoutEnv<'_>,
                _host: &dyn TuiHost,
            ) {
            }
            fn on_tui_event(&self, event: TuiLifecycleEvent<'_>, _now_ms: i64) {
                if matches!(event, TuiLifecycleEvent::Reset(TuiResetReason::NewSession)) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
        }
        struct HintProvider;
        impl TuiEditorHint for HintProvider {
            fn id(&self) -> &str {
                "hint"
            }
            fn hint(&self, _env: &TuiLayoutEnv<'_>, _host: &dyn TuiHost) -> Option<String> {
                Some("ctrl+g editor".to_string())
            }
        }
        struct TestPlugin(Arc<AtomicBool>);
        impl TuiPlugin for TestPlugin {
            fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> crate::Result<()> {
                ctx.register_tui_region(Arc::new(StatusRegion(Arc::clone(&self.0))));
                ctx.register_editor_hint(Arc::new(HintProvider));
                Ok(())
            }
        }

        let mut builder = TuiRegistryBuilder::new();
        builder
            .register_plugin(
                PluginId::new("test-status"),
                &TestPlugin(Arc::clone(&saw_reset)),
                TuiOverlayLauncher::unavailable(),
            )
            .unwrap();
        let registry = builder.freeze();
        assert!(registry.has_tui_event_listeners());
        assert!(registry.has_editor_hints());
        let _ =
            registry.dispatch_tui_event(TuiLifecycleEvent::Reset(TuiResetReason::NewSession), 0);
        assert!(saw_reset.load(Ordering::SeqCst));
    }

    #[test]
    fn registry_catches_panics_and_splits_transcript_and_region_revisions() {
        struct PanickingMiddleware;
        impl TranscriptMiddleware for PanickingMiddleware {
            fn layout(
                &self,
                _entries: &[TranscriptEntry],
                _env: &TuiLayoutEnv<'_>,
                _host: &dyn TuiHost,
                _next: NextTranscriptLayout<'_>,
            ) -> TranscriptLayout {
                panic!("simulated cdylib panic");
            }
        }
        struct CountingRegion(std::sync::atomic::AtomicU64);
        impl TuiRegionWidget for CountingRegion {
            fn id(&self) -> &str {
                "counter"
            }
            fn placement(&self) -> TuiRegionPlacement {
                TuiRegionPlacement::Footer
            }
            fn revision(&self) -> u64 {
                self.0.load(Ordering::SeqCst)
            }
            fn desired_height(&self, _w: u16, _env: &TuiLayoutEnv<'_>, _host: &dyn TuiHost) -> u16 {
                1
            }
            fn render(
                &self,
                _area: layout::Rect,
                _buf: &mut buffer::Buffer,
                _env: &TuiLayoutEnv<'_>,
                _host: &dyn TuiHost,
            ) {
            }
            fn drain_effects(&self) -> Vec<TuiEffect> {
                vec![TuiEffect::Handled]
            }
        }
        struct PanicPlugin(Arc<CountingRegion>);
        impl TuiPlugin for PanicPlugin {
            fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> crate::Result<()> {
                ctx.register_transcript_middleware(Arc::new(PanickingMiddleware));
                let region: Arc<dyn TuiRegionWidget> = self.0.clone();
                ctx.register_tui_region(region);
                Ok(())
            }
        }

        let region = Arc::new(CountingRegion(std::sync::atomic::AtomicU64::new(1)));
        let mut builder = TuiRegistryBuilder::new();
        builder
            .register_plugin(
                PluginId::new("panic-test"),
                &PanicPlugin(Arc::clone(&region)),
                TuiOverlayLauncher::unavailable(),
            )
            .unwrap();
        let registry = builder.freeze();
        let t_rev_before = registry.transcript_revision();
        let r_rev_before = registry.region_revision();
        region.0.store(2, Ordering::SeqCst);
        assert_eq!(registry.transcript_revision(), t_rev_before);
        assert_ne!(registry.region_revision(), r_rev_before);

        let effects =
            registry.dispatch_tui_event(TuiLifecycleEvent::Reset(TuiResetReason::Clear), 0);
        assert_eq!(effects, vec![TuiEffect::Handled]);
    }
}
