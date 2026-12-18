//! TUI-specific interaction state layered atop [`crate::runtime_state::StarlineRuntimeState`].

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use pi_plugin::ratatui::{TuiLifecycleEvent, TuiOverlayLauncher, TuiResetReason};
use pi_plugin::{ActivitySnapshot, ActivityStatus};

use crate::config::{StarlineConfig, StarlineSegment};
use crate::runtime_state::StarlineRuntimeState;

/// Hit-box recorded for one painted pill on the footer bar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PillHitBox {
    pub(crate) segment: StarlineSegment,
    /// Inclusive local X offset within the footer `Rect`.
    pub(crate) local_x_start: u16,
    /// Exclusive local X offset within the footer `Rect`.
    pub(crate) local_x_end: u16,
    /// Absolute screen X start for popover anchoring.
    pub(crate) screen_x: u16,
    /// Absolute screen Y row for popover anchoring.
    pub(crate) screen_y: u16,
    pub(crate) clickable: bool,
}

/// Snapshot of one activity row captured during render for the unified Activities popover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ActivityRow {
    pub(crate) id: String,
    pub(crate) kind: String,
    pub(crate) label: String,
    pub(crate) status: ActivityStatus,
    pub(crate) elapsed_secs: Option<u64>,
    pub(crate) preview_tail: Option<String>,
    pub(crate) output_path: Option<String>,
    pub(crate) suspend_reason: Option<String>,
}

/// Shared UI state owned by one generation of [`crate::StarlinePlugin`].
pub(crate) struct StarlineUiState {
    launcher: RwLock<Option<TuiOverlayLauncher>>,
    tui_active: AtomicBool,
    revision: AtomicU64,
    runtime: Arc<StarlineRuntimeState>,
    activities: RwLock<Vec<ActivityRow>>,
    pill_hits: RwLock<Vec<PillHitBox>>,
}

impl StarlineUiState {
    pub(crate) fn new(runtime: Arc<StarlineRuntimeState>) -> Self {
        Self {
            launcher: RwLock::new(None),
            tui_active: AtomicBool::new(false),
            revision: AtomicU64::new(1),
            runtime,
            activities: RwLock::new(Vec::new()),
            pill_hits: RwLock::new(Vec::new()),
        }
    }

    pub(crate) fn runtime(&self) -> &Arc<StarlineRuntimeState> {
        &self.runtime
    }

    pub(crate) fn mark_tui_active(&self) {
        self.tui_active.store(true, Ordering::Release);
    }

    #[allow(dead_code)]
    pub(crate) fn is_tui_active(&self) -> bool {
        self.tui_active.load(Ordering::Acquire)
    }

    pub(crate) fn set_launcher(&self, launcher: TuiOverlayLauncher) {
        *self
            .launcher
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(launcher);
    }

    pub(crate) fn launcher(&self) -> Option<TuiOverlayLauncher> {
        self.launcher
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn config(&self) -> Arc<StarlineConfig> {
        self.runtime.config()
    }

    pub(crate) fn set_config(&self, next: StarlineConfig) {
        self.runtime.set_config(next);
    }

    pub(crate) fn bump_revision(&self) {
        self.revision.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn revision(&self) -> u64 {
        self.revision
            .load(Ordering::Relaxed)
            .wrapping_add(self.runtime.revision())
    }

    /// Synchronizes the cached activity list only when entries actually changed,
    /// avoiding per-frame allocations and write locks during steady-state rendering.
    pub(crate) fn sync_activities(&self, activities: &[&ActivitySnapshot], now_ms: i64) {
        let now_u64 = u64::try_from(now_ms.max(0)).ok();
        let elapsed_of = |a: &ActivitySnapshot| -> Option<u64> {
            let start = a.started_at_ms?;
            let end = if a.status.is_in_flight() {
                now_u64?
            } else {
                a.updated_at_ms.or(now_u64)?
            };
            Some(end.saturating_sub(start) / 1000)
        };

        let next_rows: Vec<ActivityRow> = activities
            .iter()
            .map(|a| {
                let label = a
                    .status_bar_label
                    .clone()
                    .or_else(|| a.status_bar_compact_label.clone())
                    .unwrap_or_else(|| a.id.to_string());
                let detail = a
                    .detail
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw.get()).ok());
                let preview_tail = detail
                    .as_ref()
                    .and_then(|d| d.get("previewTail"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let output_path = detail
                    .as_ref()
                    .and_then(|d| d.get("outputPath"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let extract_reason = |v: &serde_json::Value| -> Option<String> {
                    v.as_str()
                        .or_else(|| v.get("summary").and_then(serde_json::Value::as_str))
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                };
                let suspend_reason = detail.as_ref().and_then(|d| {
                    d.get("suspendReason")
                        .or_else(|| d.get("pauseReason"))
                        .or_else(|| d.get("reason"))
                        .and_then(extract_reason)
                        .or_else(|| {
                            (a.status == ActivityStatus::Suspended)
                                .then(|| {
                                    d.get("lastReport")
                                        .and_then(|r| r.get("summary"))
                                        .and_then(serde_json::Value::as_str)
                                        .map(str::trim)
                                        .filter(|s| !s.is_empty())
                                        .map(str::to_string)
                                })
                                .flatten()
                        })
                });
                ActivityRow {
                    id: a.id.as_str().to_string(),
                    kind: a.kind.clone(),
                    label,
                    status: a.status,
                    elapsed_secs: elapsed_of(a),
                    preview_tail,
                    output_path,
                    suspend_reason,
                }
            })
            .collect();

        {
            let guard = self
                .activities
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if *guard == next_rows {
                return;
            }
        }
        *self
            .activities
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = next_rows;
    }

    pub(crate) fn activities_snapshot(&self) -> Vec<ActivityRow> {
        self.activities
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn set_pill_hits(&self, hits: Vec<PillHitBox>) {
        {
            let guard = self
                .pill_hits
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if *guard == hits {
                return;
            }
        }
        *self
            .pill_hits
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = hits;
    }

    pub(crate) fn hit_at(&self, local_x: u16) -> Option<PillHitBox> {
        self.pill_hits
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .copied()
            .find(|hit| local_x >= hit.local_x_start && local_x < hit.local_x_end)
    }

    pub(crate) fn anchor_for_segment(&self, segment: StarlineSegment) -> (u16, u16) {
        let guard = self
            .pill_hits
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(hit) = guard.iter().find(|h| h.segment == segment) {
            return (hit.screen_x, hit.screen_y);
        }
        if let Some(first) = guard.first() {
            return (first.screen_x, first.screen_y);
        }
        (2, 20)
    }

    pub(crate) fn on_tui_event(&self, event: &TuiLifecycleEvent<'_>, _now_ms: i64) {
        match event {
            TuiLifecycleEvent::Reset(TuiResetReason::NewSession | TuiResetReason::Resume) => {
                self.runtime.reset_turn_history();
                self.bump_revision();
            }
            TuiLifecycleEvent::UsageRecorded(usage) => {
                self.runtime.on_usage_recorded(usage);
                self.bump_revision();
            }
            _ => {}
        }
    }
}
