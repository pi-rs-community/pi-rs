//! Starship-style clickable pill [`TuiRegionWidget`] footer and optional [`TuiEditorHint`].

mod layout;
mod pills;

use std::sync::Arc;

use pi_core::AbortHandle;
use pi_plugin::ratatui::buffer::Buffer;
use pi_plugin::ratatui::layout::Rect;
use pi_plugin::ratatui::style::Color;
use pi_plugin::ratatui::{
    TuiCursor, TuiEditorHint, TuiEffect, TuiHost, TuiLayoutEnv, TuiLifecycleEvent, TuiMouseButton,
    TuiMouseEvent, TuiMouseEventKind, TuiRegionPlacement, TuiRegionWidget,
};

use crate::config::{PillClickAction, StarlineIconMode, StarlineSegment};

use super::overlays::PillPopoverOverlay;
use super::state::StarlineUiState;

#[cfg(test)]
pub(crate) use layout::fit_pills_to_width;
#[cfg(test)]
pub(crate) use pills::RenderedPill;
pub(crate) use pills::format_compact_tokens;

/// Interactive Starship-style pill bar registered at [`TuiRegionPlacement::Footer`].
pub(crate) struct StarlineFooterRegion {
    ui_state: Arc<StarlineUiState>,
}

impl StarlineFooterRegion {
    pub(crate) fn new(ui_state: Arc<StarlineUiState>) -> Self {
        Self { ui_state }
    }
}

impl TuiRegionWidget for StarlineFooterRegion {
    fn id(&self) -> &str {
        "starline.footer"
    }

    fn placement(&self) -> TuiRegionPlacement {
        TuiRegionPlacement::Footer
    }

    fn desired_height(&self, width: u16, _env: &TuiLayoutEnv<'_>, _host: &dyn TuiHost) -> u16 {
        let cfg = self.ui_state.config();
        if !cfg.enabled || width == 0 { 0 } else { 1 }
    }

    fn render(&self, area: Rect, buf: &mut Buffer, env: &TuiLayoutEnv<'_>, host: &dyn TuiHost) {
        if area.is_empty() {
            return;
        }
        let cfg = self.ui_state.config();
        if !cfg.enabled {
            self.ui_state.set_pill_hits(Vec::new());
            return;
        }

        let runtime = self.ui_state.runtime();
        let cwd = env.cwd();
        let cwd_str = cwd.as_deref().unwrap_or("");
        if cfg.git_probe_enabled() {
            runtime.probes().maybe_refresh_git(cwd_str, false);
        }
        if cfg.runtime_probe_enabled() {
            runtime.probes().maybe_refresh_runtime(cwd_str);
        }

        let snap = runtime.snapshot();
        let theme = host.theme();
        let use_nerd = cfg.icon_mode == StarlineIconMode::Nerd && !theme.ascii_only();
        let pill_bg = theme
            .resolve_color("customMessageBg")
            .or_else(|| theme.resolve_color("selectedBg"))
            .unwrap_or(Color::Reset);
        let use_nerd_caps = use_nerd && pill_bg != Color::Reset;

        let pills = pills::build_pills(
            &self.ui_state,
            &cfg,
            env,
            &snap,
            host,
            use_nerd,
            use_nerd_caps,
        );
        let fitted = layout::fit_pills_to_width(pills, area.width.saturating_sub(1));
        let hits = layout::paint_pills(&fitted, area, buf, theme, pill_bg, use_nerd_caps);
        self.ui_state.set_pill_hits(hits);
    }

    fn hover_cursor(
        &self,
        local_x: u16,
        local_y: u16,
        _area: Rect,
        _env: &TuiLayoutEnv<'_>,
        _host: &dyn TuiHost,
    ) -> TuiCursor {
        if local_y != 0 {
            return TuiCursor::Default;
        }
        if self
            .ui_state
            .hit_at(local_x)
            .is_some_and(|hit| hit.clickable)
        {
            TuiCursor::Pointer
        } else {
            TuiCursor::Default
        }
    }

    fn handle_mouse(
        &self,
        mouse: TuiMouseEvent,
        _area: Rect,
        _env: &TuiLayoutEnv<'_>,
        _host: &dyn TuiHost,
    ) -> TuiEffect {
        if mouse.kind != TuiMouseEventKind::Press
            || mouse.button != TuiMouseButton::Left
            || mouse.y != 0
            || mouse.x < 0
        {
            return TuiEffect::None;
        }
        let Ok(local_x) = u16::try_from(mouse.x) else {
            return TuiEffect::None;
        };
        let Some(hit) = self.ui_state.hit_at(local_x) else {
            return TuiEffect::None;
        };
        if !hit.clickable {
            return TuiEffect::None;
        }

        match hit.segment.click_action() {
            PillClickAction::Command(cmd) => TuiEffect::RunCommand(cmd.to_string()),
            PillClickAction::Popover => {
                if let Some(launcher) = self.ui_state.launcher().filter(|l| l.is_available()) {
                    let (_abort, signal) = AbortHandle::new();
                    let anchor_rect = Rect::new(
                        hit.screen_x,
                        hit.screen_y,
                        hit.local_x_end.saturating_sub(hit.local_x_start).max(1),
                        1,
                    );
                    let popover = PillPopoverOverlay::new(
                        Arc::clone(&self.ui_state),
                        hit.segment,
                        hit.screen_x,
                        hit.screen_y,
                    )
                    .with_anchor_rect(anchor_rect);
                    if launcher.open_overlay(popover, signal).is_ok() {
                        return TuiEffect::Handled;
                    }
                }
                match hit.segment {
                    StarlineSegment::Model => TuiEffect::RunCommand("/model".to_string()),
                    StarlineSegment::Thinking => TuiEffect::RunCommand("/thinking".to_string()),
                    other => TuiEffect::RunCommand(format!("/starline {}", other.as_str())),
                }
            }
            PillClickAction::None => TuiEffect::None,
        }
    }

    fn revision(&self) -> u64 {
        self.ui_state.revision()
    }

    fn on_tui_event(&self, event: TuiLifecycleEvent<'_>, now_ms: i64) {
        self.ui_state.on_tui_event(&event, now_ms);
    }
}

/// Optional composer top-border hint contributed when `showEditorHint` is enabled.
pub(crate) struct StarlineEditorHint {
    ui_state: Arc<StarlineUiState>,
}

impl StarlineEditorHint {
    pub(crate) fn new(ui_state: Arc<StarlineUiState>) -> Self {
        Self { ui_state }
    }
}

impl TuiEditorHint for StarlineEditorHint {
    fn id(&self) -> &str {
        "starline.editor_hint"
    }

    fn hint(&self, _env: &TuiLayoutEnv<'_>, _host: &dyn TuiHost) -> Option<String> {
        let cfg = self.ui_state.config();
        if !cfg.enabled || !cfg.show_editor_hint {
            return None;
        }
        let snap = self.ui_state.runtime().snapshot();
        let mut parts = Vec::new();
        if let Some(pct) = snap.context_pct() {
            parts.push(format!("ctx {pct:.0}%"));
        }
        if let Some(tps) = snap.last_tps {
            parts.push(format!("{tps:.0} t/s"));
        }
        (!parts.is_empty()).then(|| parts.join(" · "))
    }
}
