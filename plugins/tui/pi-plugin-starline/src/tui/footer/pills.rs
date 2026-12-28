//! Pill data assembly, color resolution, and formatting helpers for [`super::StarlineFooterRegion`].

use std::path::Path;

use pi_tui_sdk::chrome::truncate_width;
use pi_tui_sdk::style::Color;
use pi_tui_sdk::{ThemeToken, TuiHost, TuiLayoutEnv, TuiTheme};
use unicode_width::UnicodeWidthStr;

use crate::config::{StarlineConfig, StarlineSegment};
use crate::runtime_state::StarlineSessionSnapshot;

use super::super::state::StarlineUiState;

const SPINNER: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

pub(crate) use pi_tui_kit::format::{format_compact_tokens, format_elapsed_secs as format_elapsed};

#[derive(Debug, Clone)]
pub(crate) struct RenderedPill {
    pub(crate) segment: StarlineSegment,
    pub(super) text: String,
    pub(super) accent: Color,
    pub(super) clickable: bool,
    pub(super) priority: u8,
    pub(super) width: u16,
}

impl RenderedPill {
    pub(crate) fn new(
        segment: StarlineSegment,
        text: String,
        accent: Color,
        use_nerd_caps: bool,
    ) -> Self {
        let width = pill_visual_width(&text, use_nerd_caps);
        Self {
            segment,
            text,
            accent,
            clickable: segment.is_clickable(),
            priority: segment.drop_priority(),
            width,
        }
    }
}

pub(super) fn pill_visual_width(text: &str, use_nerd_caps: bool) -> u16 {
    let text_w = UnicodeWidthStr::width(text);
    let chrome = if use_nerd_caps { 4 } else { 2 };
    u16::try_from(text_w.saturating_add(chrome)).unwrap_or(u16::MAX)
}

pub(super) fn context_threshold_token(pct: f64) -> ThemeToken {
    if pct >= 85.0 {
        ThemeToken::Error
    } else if pct >= 65.0 {
        ThemeToken::Warning
    } else {
        ThemeToken::Success
    }
}

pub(super) fn build_pills(
    ui_state: &StarlineUiState,
    cfg: &StarlineConfig,
    env: &TuiLayoutEnv<'_>,
    snap: &StarlineSessionSnapshot,
    host: &dyn TuiHost,
    use_nerd: bool,
    use_nerd_caps: bool,
) -> Vec<RenderedPill> {
    let theme = host.theme();
    let runtime = ui_state.runtime();
    let mut pills = Vec::with_capacity(cfg.segments.len());

    let activities = env.activities.all();
    ui_state.sync_activities(&activities, env.now_ms);
    let active_activities: Vec<_> = activities
        .iter()
        .copied()
        .filter(|a| a.status.is_in_flight())
        .collect();
    let active_activity_count = active_activities.len();
    let active_bg_task_count = active_activities
        .iter()
        .filter(|a| matches!(a.kind.as_str(), "shell" | "codemode"))
        .count();

    let active_model = if !env.active_model.is_empty() {
        env.active_model
    } else {
        snap.model.as_str()
    };

    for &segment in &cfg.segments {
        match segment {
            StarlineSegment::Model => {
                let icon = if env.is_running {
                    SPINNER[env.animation_frame % SPINNER.len()]
                } else if use_nerd {
                    "󰚩"
                } else {
                    "*"
                };
                let mut text = if active_model.is_empty() {
                    "model".to_string()
                } else {
                    format!("{icon} {active_model}")
                };
                if env.is_running
                    && let Some(started_ms) = snap.working_started_at_ms
                {
                    let secs = env.now_ms.saturating_sub(started_ms).max(0) as u64 / 1000;
                    text.push_str(&format!(" {}", format_elapsed(secs)));
                } else if !env.is_running
                    && !cfg.has_segment(StarlineSegment::Duration)
                    && let Some(dur_ms) = snap.last_turn_duration_ms
                    && dur_ms >= 1000
                {
                    text.push_str(&format!(" {}", format_elapsed(dur_ms / 1000)));
                }
                let accent = resolve_segment_color(cfg, segment, theme, ThemeToken::Accent);
                pills.push(RenderedPill::new(segment, text, accent, use_nerd_caps));
            }
            StarlineSegment::Thinking => {
                let level = env
                    .metrics
                    .thinking_level
                    .map(|lvl| lvl.as_str())
                    .unwrap_or_else(|| snap.thinking.trim());
                if !level.is_empty() && level != "off" {
                    let icon = if use_nerd { "󰔟 " } else { "~ " };
                    let token = match level {
                        "minimal" => ThemeToken::ThinkingMinimal,
                        "low" => ThemeToken::ThinkingLow,
                        "medium" => ThemeToken::ThinkingMedium,
                        "high" => ThemeToken::ThinkingHigh,
                        "xhigh" => ThemeToken::ThinkingXhigh,
                        "max" => ThemeToken::ThinkingMax,
                        _ => ThemeToken::ThinkingMedium,
                    };
                    let accent = resolve_segment_color(cfg, segment, theme, token);
                    pills.push(RenderedPill::new(
                        segment,
                        format!("{icon}{level}"),
                        accent,
                        use_nerd_caps,
                    ));
                }
            }
            StarlineSegment::Cwd => {
                let cwd = env.cwd();
                let dir = compact_cwd(cwd.as_deref().unwrap_or(""));
                let icon = if use_nerd { "󰉋 " } else { "" };
                let env_preset = env
                    .env
                    .metadata::<serde_json::Value>("pi-rs.workspace")
                    .ok()
                    .flatten()
                    .and_then(|v| {
                        v.get("preset")
                            .and_then(serde_json::Value::as_str)
                            .map(ToString::to_string)
                    });
                let preset = env
                    .metrics
                    .workspace_preset
                    .as_deref()
                    .or(env_preset.as_deref())
                    .or(snap.workspace_preset.as_deref())
                    .filter(|s| !s.is_empty())
                    .map(|p| format!(" [{p}]"))
                    .unwrap_or_default();
                let accent = resolve_segment_color(cfg, segment, theme, ThemeToken::MdHeading);
                pills.push(RenderedPill::new(
                    segment,
                    format!("{icon}{dir}{preset}"),
                    accent,
                    use_nerd_caps,
                ));
            }
            StarlineSegment::Git => {
                let cwd = env.cwd();
                let git_snap = runtime.probes().git_snapshot();
                let env_branch = env.metrics.git_branch.as_deref().filter(|b| !b.is_empty());
                let fast_branch = if env_branch.is_none()
                    && git_snap
                        .as_deref()
                        .and_then(|s| s.branch.as_deref())
                        .is_none()
                {
                    runtime.fast_git_branch(cwd.as_deref().unwrap_or(""))
                } else {
                    None
                };
                let branch = git_snap
                    .as_deref()
                    .and_then(|s| s.branch.as_deref())
                    .or(env_branch)
                    .or(fast_branch.as_deref())
                    .filter(|b| !b.is_empty());
                if let Some(branch) = branch {
                    let icon = if use_nerd { "󰘬 " } else { "git:" };
                    let mut text = format!("{icon}{branch}");
                    let mut dirty = false;
                    if let Some(git) = git_snap.as_deref() {
                        let dirty_n = git.dirty_count();
                        if dirty_n > 0 {
                            dirty = true;
                            text.push_str(&format!(" *{dirty_n}"));
                        }
                        if git.ahead > 0 {
                            text.push_str(&format!(" ↑{}", git.ahead));
                        }
                        if git.behind > 0 {
                            text.push_str(&format!(" ↓{}", git.behind));
                        }
                        if git.stashes > 0 {
                            text.push_str(&format!(" ≡{}", git.stashes));
                        }
                    }
                    let default_token = if dirty {
                        ThemeToken::Warning
                    } else {
                        ThemeToken::Success
                    };
                    let accent = resolve_segment_color(cfg, segment, theme, default_token);
                    pills.push(RenderedPill::new(segment, text, accent, use_nerd_caps));
                }
            }
            StarlineSegment::Runtime => {
                let runtime_snap = runtime.probes().runtime_snapshot();
                if let Some(rt) = runtime_snap.as_deref() {
                    let icon = if use_nerd {
                        match rt.kind {
                            "rust" => " ",
                            "node" => " ",
                            "bun" => " ",
                            "python" => " ",
                            "go" => " ",
                            "deno" => " ",
                            _ => "⚙ ",
                        }
                    } else {
                        ""
                    };
                    let text = match rt.version.as_deref() {
                        Some(ver) => format!("{icon}{} {ver}", rt.kind),
                        None => format!("{icon}{}", rt.kind),
                    };
                    let accent = resolve_segment_color(cfg, segment, theme, ThemeToken::SyntaxType);
                    pills.push(RenderedPill::new(segment, text, accent, use_nerd_caps));
                }
            }
            StarlineSegment::Context => {
                let icon = if use_nerd { "󰊚 " } else { "ctx " };
                let context_tokens = env.metrics.context_tokens.or(snap.context_tokens);
                let context_window = env.metrics.context_window.or(snap.context_window);
                let (text, default_token) = if snap.is_compacting {
                    ("ctx compacting…".to_string(), ThemeToken::Warning)
                } else if let (Some(tokens), Some(window)) = (context_tokens, context_window)
                    && window > 0
                {
                    let pct = (tokens as f64 / window as f64 * 100.0).min(999.0);
                    (format!("{icon}{pct:.0}%"), context_threshold_token(pct))
                } else if let Some(breakdown) = runtime.context_breakdown()
                    && breakdown.total > 0
                    && let Some(pct) = breakdown.percent()
                {
                    let pct = pct.min(999.0);
                    let prefix = if breakdown.measured.is_none() {
                        "~"
                    } else {
                        ""
                    };
                    (
                        format!("{icon}{prefix}{pct:.0}%"),
                        context_threshold_token(pct),
                    )
                } else {
                    (format!("{icon}--"), ThemeToken::Muted)
                };
                let accent = resolve_segment_color(cfg, segment, theme, default_token);
                pills.push(RenderedPill::new(segment, text, accent, use_nerd_caps));
            }
            StarlineSegment::Cost => {
                let usage =
                    if env.metrics.usage.cost.total > 0.0 || env.metrics.usage.total_tokens > 0 {
                        &env.metrics.usage
                    } else {
                        &snap.usage
                    };
                let cache_rate = env.metrics.cache_hit_rate.or(snap.latest_cache_hit_rate);
                if usage.cost.total > 0.0 || usage.total_tokens > 0 {
                    let mut text = if usage.cost.total > 0.0 {
                        format!("${:.3}", usage.cost.total)
                    } else {
                        format!(
                            "↑{} ↓{}",
                            format_compact_tokens(usage.input),
                            format_compact_tokens(usage.output)
                        )
                    };
                    if let Some(rate) = cache_rate
                        && (usage.cache_read > 0 || usage.cache_write > 0)
                    {
                        text.push_str(&format!(" · {rate:.0}%"));
                    }
                    let accent = resolve_segment_color(cfg, segment, theme, ThemeToken::Muted);
                    pills.push(RenderedPill::new(segment, text, accent, use_nerd_caps));
                }
            }
            StarlineSegment::Queue => {
                let count = env.metrics.queued_count.unwrap_or_else(|| {
                    let (queued_steering, queued_follow_up) = runtime.pending_messages();
                    queued_steering.len() + queued_follow_up.len()
                });
                if count > 0 {
                    let icon = if use_nerd { "󰇘 " } else { "Q:" };
                    let accent = resolve_segment_color(cfg, segment, theme, ThemeToken::Warning);
                    pills.push(RenderedPill::new(
                        segment,
                        format!("{icon}{count} queued"),
                        accent,
                        use_nerd_caps,
                    ));
                }
            }
            StarlineSegment::Subagents => {
                if active_activity_count > 0 {
                    let prefix = if active_bg_task_count == active_activity_count {
                        if use_nerd { "󰆍 " } else { "bg:" }
                    } else if active_bg_task_count > 0 {
                        if use_nerd { "󱜙 " } else { "tasks:" }
                    } else if use_nerd {
                        "󱜙 "
                    } else {
                        "agents:"
                    };
                    let accent =
                        resolve_segment_color(cfg, segment, theme, ThemeToken::BorderAccent);
                    pills.push(RenderedPill::new(
                        segment,
                        format!("{prefix}{active_activity_count}"),
                        accent,
                        use_nerd_caps,
                    ));
                }
            }
            StarlineSegment::Tps => {
                if let Some(tps) = snap.last_tps {
                    let icon = if use_nerd { "󰓅 " } else { "" };
                    let accent =
                        resolve_segment_color(cfg, segment, theme, ThemeToken::SyntaxNumber);
                    pills.push(RenderedPill::new(
                        segment,
                        format!("{icon}{tps:.0} t/s"),
                        accent,
                        use_nerd_caps,
                    ));
                }
            }
            StarlineSegment::Session => {
                if let Some(name) = env
                    .metrics
                    .session_name
                    .as_deref()
                    .or(snap.session_name.as_deref())
                    .filter(|s| !s.is_empty())
                {
                    let accent =
                        resolve_segment_color(cfg, segment, theme, ThemeToken::CustomMessageLabel);
                    pills.push(RenderedPill::new(
                        segment,
                        truncate_width(name, 18),
                        accent,
                        use_nerd_caps,
                    ));
                }
            }
            StarlineSegment::Duration => {
                if let Some(dur_ms) = snap.last_turn_duration_ms
                    && dur_ms >= 500
                {
                    let accent = resolve_segment_color(cfg, segment, theme, ThemeToken::Dim);
                    pills.push(RenderedPill::new(
                        segment,
                        format_elapsed(dur_ms / 1000),
                        accent,
                        use_nerd_caps,
                    ));
                }
            }
            StarlineSegment::ExtensionStatuses => {
                for (_, value) in host.extension_statuses() {
                    let trimmed = value.trim();
                    if !trimmed.is_empty() {
                        let accent = resolve_segment_color(cfg, segment, theme, ThemeToken::Dim);
                        pills.push(RenderedPill::new(
                            segment,
                            truncate_width(trimmed, 24),
                            accent,
                            use_nerd_caps,
                        ));
                    }
                }
            }
        }
    }

    pills
}

fn compact_cwd(cwd: &str) -> String {
    let path = Path::new(cwd);
    let mut parts: Vec<&str> = path
        .components()
        .filter_map(|c| c.as_os_str().to_str())
        .filter(|s| !s.is_empty() && *s != "/")
        .collect();
    if parts.len() > 2 {
        parts = parts[parts.len() - 2..].to_vec();
        format!("…/{}", parts.join("/"))
    } else if parts.is_empty() {
        cwd.to_string()
    } else {
        parts.join("/")
    }
}

fn resolve_segment_color(
    cfg: &StarlineConfig,
    segment: StarlineSegment,
    theme: &dyn TuiTheme,
    default_token: ThemeToken,
) -> Color {
    if let Some(spec) = cfg.color_override(segment)
        && let Some(resolved) = theme.resolve_color(spec)
    {
        return resolved;
    }
    theme.fg_color(default_token).unwrap_or(Color::Cyan)
}
