use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;

use pi_coding::{OfflineModelCatalogSnapshot, load_offline_model_catalog};
use pi_daemon_kernel::{
    DaemonControlContext, DaemonDreamReport, DaemonError, DreamOutcomeStatus, MidRunPromptMode,
    OutboxEnqueueRequest, OwnerPermissionMode, SignalDispatch, SignalRuleStatusSnapshot,
    redact_sensitive_text,
};
use pi_plugin::channel::{
    ChannelLogLevel, ControlAction, ControlPanel, ControlPanelButton, ControlPanelRow,
    ControlReply, ControlSelectOption, ControlToast, ControlToastLevel, OutboundButtonStyle,
    OutboundLevel, ThreadKey,
};
use pi_plugin_workspace::resolve_preset_spec;
use pi_session_jsonl::read_jsonl;

use super::DaemonSessionRunner;
use super::dreaming_runner::DreamRunRequest;
use super::workspace_tool::read_persisted_workspace_state;

const MAX_SELECT_OPTIONS: usize = 60;
const WORKSPACE_CLEAR_VALUE: &str = "__clear__";
const MAX_LISTED_ITEMS: usize = 20;
const MAX_SIGNAL_TOGGLE_BUTTONS: usize = 6;

const MODE_BUTTON_SPECS: [(&str, &str, OwnerPermissionMode); 6] = [
    ("plan", "Plan", OwnerPermissionMode::Plan),
    ("default", "Default", OwnerPermissionMode::Default),
    (
        "acceptEdits",
        "AcceptEdits",
        OwnerPermissionMode::AcceptEdits,
    ),
    ("auto", "Auto", OwnerPermissionMode::Auto),
    ("dontAsk", "DontAsk", OwnerPermissionMode::DontAsk),
    ("bypass", "Bypass", OwnerPermissionMode::Bypass),
];

const PROMPT_MODE_BUTTON_SPECS: [(&str, &str, MidRunPromptMode); 2] = [
    ("batch", "排队合批 (batch)", MidRunPromptMode::Batch),
    ("steer", "运行中插话 (steer)", MidRunPromptMode::Steer),
];

#[derive(Debug, Clone, PartialEq, Eq)]
enum ParsedSlashCommand {
    Panel { view: Option<String> },
    Mode { mode: Option<String> },
    SteerMode { mode: Option<String> },
    Model { target: Option<String> },
    Workspace { target: Option<String> },
    Budget,
    Dream { force: bool, focus: Option<String> },
    JobsApprovals,
    Signals,
    Help,
    Unknown { raw: String },
}

fn parse_slash_command(raw: &str) -> ParsedSlashCommand {
    let trimmed = raw.trim();
    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let head = parts.next().unwrap_or_default().to_ascii_lowercase();
    let rest = parts
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    match head.as_str() {
        "/panel" | "/status" => ParsedSlashCommand::Panel { view: rest },
        "/mode" => ParsedSlashCommand::Mode { mode: rest },
        "/steer-mode" => ParsedSlashCommand::SteerMode { mode: rest },
        "/model" => ParsedSlashCommand::Model { target: rest },
        "/workspace" => ParsedSlashCommand::Workspace { target: rest },
        "/budget" => ParsedSlashCommand::Budget,
        "/dream" => parse_dream_command_args(trimmed, rest.as_deref()),
        "/approvals" | "/jobs" => ParsedSlashCommand::JobsApprovals,
        "/signals" => ParsedSlashCommand::Signals,
        "/help" => ParsedSlashCommand::Help,
        _ => ParsedSlashCommand::Unknown {
            raw: trimmed.to_owned(),
        },
    }
}

fn parse_dream_command_args(raw: &str, rest: Option<&str>) -> ParsedSlashCommand {
    let Some(arg) = rest.map(str::trim).filter(|s| !s.is_empty()) else {
        return ParsedSlashCommand::Dream {
            force: false,
            focus: None,
        };
    };
    if arg.eq_ignore_ascii_case("force") {
        return ParsedSlashCommand::Dream {
            force: true,
            focus: None,
        };
    }
    let mut parts = arg.splitn(2, char::is_whitespace);
    let first = parts.next().unwrap_or("");
    let tail = parts.next().map(str::trim).filter(|s| !s.is_empty());
    if first.eq_ignore_ascii_case("focus") {
        if let Some(focus_text) = tail {
            return ParsedSlashCommand::Dream {
                force: false,
                focus: Some(focus_text.to_owned()),
            };
        }
        return ParsedSlashCommand::Unknown {
            raw: raw.to_owned(),
        };
    }
    if first.eq_ignore_ascii_case("force")
        && let Some(after_force) = tail
    {
        let mut sub = after_force.splitn(2, char::is_whitespace);
        let second = sub.next().unwrap_or("");
        let focus_tail = sub.next().map(str::trim).filter(|s| !s.is_empty());
        if second.eq_ignore_ascii_case("focus")
            && let Some(focus_text) = focus_tail
        {
            return ParsedSlashCommand::Dream {
                force: true,
                focus: Some(focus_text.to_owned()),
            };
        }
    }
    ParsedSlashCommand::Unknown {
        raw: raw.to_owned(),
    }
}

fn warning_reply(message: impl Into<String>) -> ControlReply {
    let msg = message.into();
    ControlReply {
        toast: Some(ControlToast {
            level: ControlToastLevel::Warning,
            message: msg.clone(),
        }),
        updated_panel: None,
        fallback_markdown: Some(msg),
    }
}

fn info_toast_only(toast_message: impl Into<String>, fallback: impl Into<String>) -> ControlReply {
    ControlReply {
        toast: Some(ControlToast {
            level: ControlToastLevel::Info,
            message: toast_message.into(),
        }),
        updated_panel: None,
        fallback_markdown: Some(fallback.into()),
    }
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    let mut chars = text.chars();
    let collected: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{collected}…")
    } else {
        collected
    }
}

fn format_duration_secs(total_secs: i64) -> String {
    let secs = total_secs.max(0);
    let days = secs / 86_400;
    let hours = (secs % 86_400) / 3_600;
    let mins = (secs % 3_600) / 60;
    let rem = secs % 60;
    if days > 0 {
        format!("{days}d {hours}h {mins}m")
    } else if hours > 0 {
        format!("{hours}h {mins}m {rem}s")
    } else if mins > 0 {
        format!("{mins}m {rem}s")
    } else {
        format!("{rem}s")
    }
}

fn format_relative_ms(target_ms: i64, now_ms: i64) -> String {
    let diff_secs = (target_ms - now_ms) / 1000;
    if diff_secs > 0 {
        format!("{} 后", format_duration_secs(diff_secs))
    } else if diff_secs < 0 {
        format!("{} 前", format_duration_secs(-diff_secs))
    } else {
        "刚刚".to_owned()
    }
}

fn format_schedule_kind(schedule: &pi_plugin_schedule::Schedule) -> String {
    match schedule {
        pi_plugin_schedule::Schedule::Once { .. } => "一次性".to_owned(),
        pi_plugin_schedule::Schedule::Interval { milliseconds } => {
            format!("每 {}", format_duration_secs((*milliseconds).max(0) / 1000))
        }
        pi_plugin_schedule::Schedule::Cron {
            expression,
            timezone,
        } => format!("cron `{expression}` ({timezone})"),
    }
}

fn resolve_catalog_model(
    catalog: &OfflineModelCatalogSnapshot,
    raw: &str,
) -> Result<(String, String), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("模型名称不能为空".to_owned());
    }
    if let Some((provider, model_id)) = trimmed.split_once('/') {
        let provider = provider.trim();
        let model_id = model_id.trim();
        if let Some(found) = catalog
            .entries
            .iter()
            .find(|entry| entry.provider == provider && entry.id == model_id)
        {
            return Ok((found.provider.clone(), found.id.clone()));
        }
        if let Some(found) = catalog.entries.iter().find(|entry| {
            entry.provider.eq_ignore_ascii_case(provider) && entry.id.eq_ignore_ascii_case(model_id)
        }) {
            return Ok((found.provider.clone(), found.id.clone()));
        }
        return Err(format!("未找到可用模型: {trimmed}"));
    }

    let matches: Vec<&pi_coding::OfflineModelCatalogEntry> = catalog
        .entries
        .iter()
        .filter(|entry| entry.id == trimmed || entry.id.eq_ignore_ascii_case(trimmed))
        .collect();
    match matches.as_slice() {
        [single] => Ok((single.provider.clone(), single.id.clone())),
        [] => Err(format!("未找到可用模型: {trimmed}")),
        _ => {
            let candidates = matches
                .iter()
                .take(5)
                .map(|m| m.full_id())
                .collect::<Vec<_>>()
                .join(", ");
            Err(format!(
                "模型名 `{trimmed}` 存在歧义，请使用 `<provider>/<model_id>` 指定（候选: {candidates}）"
            ))
        }
    }
}

fn build_model_select_options(
    catalog: &OfflineModelCatalogSnapshot,
    current_model: Option<&str>,
) -> Vec<ControlSelectOption> {
    let mut options = Vec::with_capacity(MAX_SELECT_OPTIONS);
    let mut seen = HashSet::new();

    let mut push_unique = |full_id: &str| {
        if options.len() >= MAX_SELECT_OPTIONS {
            return;
        }
        if seen.insert(full_id.to_owned()) {
            options.push(ControlSelectOption {
                label: truncate_chars(full_id, 96),
                value: full_id.to_owned(),
            });
        }
    };

    if let Some(current) = current_model.filter(|s| !s.trim().is_empty()) {
        push_unique(current);
    }
    for scoped in &catalog.scoped_models {
        push_unique(scoped);
    }
    for entry in &catalog.entries {
        push_unique(&entry.full_id());
    }
    options
}

fn build_workspace_select_options(
    presets: &std::collections::BTreeMap<String, pi_plugin_workspace::NamedWorkspacePreset>,
    current_workspace: Option<&str>,
) -> Vec<ControlSelectOption> {
    let max_presets = MAX_SELECT_OPTIONS.saturating_sub(1);
    let mut options = Vec::with_capacity(MAX_SELECT_OPTIONS);
    let mut seen = HashSet::new();

    let mut push_preset = |name: &str| {
        if options.len() >= max_presets {
            return;
        }
        if seen.insert(name.to_owned()) {
            options.push(ControlSelectOption {
                label: truncate_chars(name, 96),
                value: name.to_owned(),
            });
        }
    };

    if let Some(current) = current_workspace.filter(|s| !s.trim().is_empty()) {
        push_preset(current);
    }
    for name in presets.keys() {
        push_preset(name);
    }

    options.push(ControlSelectOption {
        label: "清除工作区绑定（返回个人主页）".to_owned(),
        value: WORKSPACE_CLEAR_VALUE.to_owned(),
    });
    options
}

fn render_dream_completion_summary(report: &DaemonDreamReport) -> String {
    let status_label = match report.status {
        DreamOutcomeStatus::Completed => "已完成记忆整理",
        DreamOutcomeStatus::PendingReview => "已生成待审阅提案，请确认应用或丢弃",
        DreamOutcomeStatus::DryRun => "已完成预演（未修改线上 Wiki）",
        DreamOutcomeStatus::SkippedNoActivity => "暂无新活动，已跳过",
        DreamOutcomeStatus::SkippedBudget => "受预算门禁限制已跳过",
        DreamOutcomeStatus::Failed => "执行失败",
    };
    let mut lines = vec![format!(
        "🧠 Dreaming {status_label}（审阅 {} 个增量会话，清理 {} 条过期检查点）",
        report.reviewed_sessions, report.pruned_checkpoints
    )];
    if let Some(ref summary) = report.summary {
        let clean = redact_sensitive_text(summary.trim(), &[]);
        if !clean.is_empty() {
            lines.push(truncate_chars(&clean, 800));
        }
    }
    lines.join("\n\n")
}

fn render_dream_outcome_message(
    outcome: Result<DaemonDreamReport, DaemonError>,
    log_sink: Option<&Arc<dyn pi_plugin::channel::ChannelLogSink>>,
) -> String {
    match outcome {
        Ok(report) => {
            if let Some(sink) = log_sink {
                sink.log(
                    ChannelLogLevel::Info,
                    "daemon.dream",
                    &format!(
                        "manual dream finished (status={:?}, reviewed_sessions={}, pruned_checkpoints={})",
                        report.status, report.reviewed_sessions, report.pruned_checkpoints
                    ),
                );
            }
            render_dream_completion_summary(&report)
        }
        Err(err) => {
            let redacted = redact_sensitive_text(&err.to_string(), &[]);
            if let Some(sink) = log_sink {
                sink.log(
                    ChannelLogLevel::Error,
                    "daemon.dream",
                    &format!("manual dream failed: {redacted}"),
                );
            }
            format!("🧠 Dreaming 执行失败: {redacted}")
        }
    }
}

impl DaemonSessionRunner {
    /// Handles a synchronous zero-Token control command or interactive panel callback.
    pub async fn handle_control_action(
        &self,
        thread: &ThreadKey,
        action: ControlAction,
        ctx: &DaemonControlContext,
        now_ms: i64,
    ) -> Result<ControlReply, DaemonError> {
        match action {
            ControlAction::Command { command } => {
                self.handle_control_command(thread, &command, ctx, now_ms)
                    .await
            }
            ControlAction::PanelAction { action_id, value } => {
                self.handle_panel_action(thread, &action_id, value.as_deref(), ctx, now_ms)
                    .await
            }
            ControlAction::Interrupt
            | ControlAction::Steer { .. }
            | ControlAction::AdoptSession { .. } => Ok(info_toast_only(
                "该指令由标准通道快路径处理",
                "请直接发送 `/stop`、`/adopt <session_id>` 或普通文本。",
            )),
        }
    }

    async fn handle_control_command(
        &self,
        thread: &ThreadKey,
        command: &str,
        ctx: &DaemonControlContext,
        now_ms: i64,
    ) -> Result<ControlReply, DaemonError> {
        match parse_slash_command(command) {
            ParsedSlashCommand::Panel { view } => match view.as_deref().map(str::to_ascii_lowercase).as_deref() {
                Some("budget") => self.build_budget_reply(thread, None),
                Some("jobs") | Some("approvals") | Some("jobs_approvals") => {
                    self.build_jobs_approvals_reply(now_ms, None)
                }
                Some("signals") => self.build_signals_reply(now_ms, None),
                _ => self.build_main_reply(thread, ctx, now_ms, None),
            },
            ParsedSlashCommand::Mode { mode: None } => self.build_main_reply(
                thread,
                ctx,
                now_ms,
                Some(ControlToast {
                    level: ControlToastLevel::Info,
                    message: "请在下方按钮切换权限模式，或使用 /mode <plan|default|acceptEdits|auto|dontAsk|bypass>".to_owned(),
                }),
            ),
            ParsedSlashCommand::Mode { mode: Some(raw_mode) } => {
                self.switch_permission_mode(thread, &raw_mode, ctx, now_ms)
            }
            ParsedSlashCommand::SteerMode { mode: None } => self.build_main_reply(
                thread,
                ctx,
                now_ms,
                Some(ControlToast {
                    level: ControlToastLevel::Info,
                    message: "请在下方按钮切换运行中消息模式，或使用 /steer-mode <batch|steer>；单次插话请直接发 /steer <内容>".to_owned(),
                }),
            ),
            ParsedSlashCommand::SteerMode {
                mode: Some(raw_mode),
            } => self.switch_mid_run_prompt_mode(thread, &raw_mode, ctx, now_ms),
            ParsedSlashCommand::Model { target: None } => self.build_main_reply(
                thread,
                ctx,
                now_ms,
                Some(ControlToast {
                    level: ControlToastLevel::Info,
                    message: "请在下拉框选择模型，或使用 /model <provider>/<model_id>".to_owned(),
                }),
            ),
            ParsedSlashCommand::Model { target: Some(raw_model) } => {
                self.switch_thread_model(thread, &raw_model, ctx, now_ms).await
            }
            ParsedSlashCommand::Workspace { target: None } => self.build_main_reply(
                thread,
                ctx,
                now_ms,
                Some(ControlToast {
                    level: ControlToastLevel::Info,
                    message: "请在下拉框选择工作区，或使用 /workspace <name|clear>".to_owned(),
                }),
            ),
            ParsedSlashCommand::Workspace { target: Some(raw_ws) } => {
                let target = if raw_ws.eq_ignore_ascii_case("clear")
                    || raw_ws == WORKSPACE_CLEAR_VALUE
                {
                    None
                } else {
                    Some(raw_ws.as_str())
                };
                self.switch_thread_workspace(thread, target, ctx, now_ms)
            }
            ParsedSlashCommand::Budget => self.build_budget_reply(thread, None),
            ParsedSlashCommand::Dream { force, focus } => {
                self.trigger_dream_action(thread, force, focus, ctx, now_ms)
            }
            ParsedSlashCommand::JobsApprovals => self.build_jobs_approvals_reply(now_ms, None),
            ParsedSlashCommand::Signals => self.build_signals_reply(now_ms, None),
            ParsedSlashCommand::Help => Ok(self.build_help_reply()),
            ParsedSlashCommand::Unknown { raw } => Ok(warning_reply(format!(
                "未知控制指令 `{raw}`；发送 `/help` 查看可用指令。"
            ))),
        }
    }

    async fn handle_panel_action(
        &self,
        thread: &ThreadKey,
        action_id: &str,
        value: Option<&str>,
        ctx: &DaemonControlContext,
        now_ms: i64,
    ) -> Result<ControlReply, DaemonError> {
        match action_id {
            "panel:refresh" => self.build_main_reply(
                thread,
                ctx,
                now_ms,
                Some(ControlToast {
                    level: ControlToastLevel::Info,
                    message: "面板状态已刷新".to_owned(),
                }),
            ),
            "panel:view" => match value.unwrap_or("main") {
                "main" => self.build_main_reply(thread, ctx, now_ms, None),
                "budget" => self.build_budget_reply(thread, None),
                "jobs_approvals" => self.build_jobs_approvals_reply(now_ms, None),
                "signals" => self.build_signals_reply(now_ms, None),
                other => Ok(warning_reply(format!("未知面板视图: {other}"))),
            },
            "panel:signal_toggle" => {
                let Some(rule_id) = value.map(str::trim).filter(|s| !s.is_empty()) else {
                    return Ok(warning_reply("缺少目标值守规则 ID"));
                };
                self.toggle_signal_rule_pause(thread, rule_id, now_ms)
            }
            "panel:mode" => {
                let Some(raw_mode) = value.map(str::trim).filter(|s| !s.is_empty()) else {
                    return Ok(warning_reply("缺少目标权限模式参数"));
                };
                self.switch_permission_mode(thread, raw_mode, ctx, now_ms)
            }
            "panel:prompt_mode" => {
                let Some(raw_mode) = value.map(str::trim).filter(|s| !s.is_empty()) else {
                    return Ok(warning_reply("缺少目标运行中消息模式参数"));
                };
                self.switch_mid_run_prompt_mode(thread, raw_mode, ctx, now_ms)
            }
            "panel:model" => {
                let Some(raw_model) = value.map(str::trim).filter(|s| !s.is_empty()) else {
                    return Ok(warning_reply("缺少目标模型参数"));
                };
                self.switch_thread_model(thread, raw_model, ctx, now_ms)
                    .await
            }
            "panel:workspace" => {
                let Some(raw_ws) = value.map(str::trim).filter(|s| !s.is_empty()) else {
                    return Ok(warning_reply("缺少目标工作区参数"));
                };
                let target = if raw_ws == WORKSPACE_CLEAR_VALUE {
                    None
                } else {
                    Some(raw_ws)
                };
                self.switch_thread_workspace(thread, target, ctx, now_ms)
            }
            "panel:dream" => {
                let force = match value.map(str::trim) {
                    None | Some("") | Some("auto") => false,
                    Some("force") => true,
                    Some(other) => {
                        return Ok(warning_reply(format!("未知 Dreaming 模式: {other}")));
                    }
                };
                self.trigger_dream_action(thread, force, None, ctx, now_ms)
            }
            action if action == "panel:dream_apply" || action.starts_with("panel:dream_apply:") => {
                let suffix = action.strip_prefix("panel:dream_apply:");
                let run_id = value
                    .or(suffix)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .or_else(|| {
                        self.wiki_dream_status()
                            .ok()
                            .and_then(|s| s.pending_review_run_id)
                    });
                let Some(run_id) = run_id else {
                    return Ok(warning_reply("当前没有待审阅的 Dreaming 记忆提案"));
                };
                match self.apply_dream_run(&run_id, now_ms).await {
                    Ok(res) => {
                        let rev_str = res
                            .revision
                            .map(|r| format!("rev-{r}"))
                            .unwrap_or_else(|| "最新版本".to_owned());
                        self.build_main_reply(
                            thread,
                            ctx,
                            now_ms,
                            Some(ControlToast {
                                level: ControlToastLevel::Success,
                                message: format!("✅ 已应用记忆提案并发布 Wiki {rev_str}"),
                            }),
                        )
                    }
                    Err(err) => Ok(warning_reply(format!(
                        "应用 Dreaming 提案失败: {}",
                        redact_sensitive_text(&err.to_string(), &[])
                    ))),
                }
            }
            action
                if action == "panel:dream_discard"
                    || action.starts_with("panel:dream_discard:") =>
            {
                let suffix = action.strip_prefix("panel:dream_discard:");
                let run_id = value
                    .or(suffix)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .or_else(|| {
                        self.wiki_dream_status()
                            .ok()
                            .and_then(|s| s.pending_review_run_id)
                    });
                let Some(run_id) = run_id else {
                    return Ok(warning_reply("当前没有待审阅的 Dreaming 记忆提案"));
                };
                match self.discard_dream_run(&run_id, now_ms).await {
                    Ok(_) => self.build_main_reply(
                        thread,
                        ctx,
                        now_ms,
                        Some(ControlToast {
                            level: ControlToastLevel::Info,
                            message: format!("已丢弃待审阅提案 `{run_id}`"),
                        }),
                    ),
                    Err(err) => Ok(warning_reply(format!(
                        "丢弃 Dreaming 提案失败: {}",
                        redact_sensitive_text(&err.to_string(), &[])
                    ))),
                }
            }
            action
                if action == "panel:dream_rollback"
                    || action.starts_with("panel:dream_rollback:") =>
            {
                let suffix = action.strip_prefix("panel:dream_rollback:");
                let raw_target = value.or(suffix).map(str::trim).filter(|s| !s.is_empty());
                let target_rev = match raw_target {
                    None => None,
                    Some(raw) => {
                        let digits = raw.strip_prefix("rev-").unwrap_or(raw);
                        match digits.parse::<u64>() {
                            Ok(rev) => Some(rev),
                            Err(_) => {
                                return Ok(warning_reply(format!("无效的目标版本号: {raw}")));
                            }
                        }
                    }
                };
                match self.rollback_wiki(target_rev, now_ms).await {
                    Ok(res) => {
                        let rev_str = res
                            .revision
                            .map(|r| format!("rev-{r}"))
                            .unwrap_or_else(|| "上一版本".to_owned());
                        self.build_main_reply(
                            thread,
                            ctx,
                            now_ms,
                            Some(ControlToast {
                                level: ControlToastLevel::Success,
                                message: format!("↩ 已回滚 Wiki 至 {rev_str}"),
                            }),
                        )
                    }
                    Err(err) => Ok(warning_reply(format!(
                        "回滚 Wiki 失败: {}",
                        redact_sensitive_text(&err.to_string(), &[])
                    ))),
                }
            }
            other => Ok(warning_reply(format!("不支持的面板操作: {other}"))),
        }
    }

    fn switch_permission_mode(
        &self,
        thread: &ThreadKey,
        raw_mode: &str,
        ctx: &DaemonControlContext,
        now_ms: i64,
    ) -> Result<ControlReply, DaemonError> {
        let mode = match OwnerPermissionMode::from_str(raw_mode) {
            Ok(mode) => mode,
            Err(err) => {
                self.log_event(
                    ChannelLogLevel::Warn,
                    "daemon.control",
                    &format!(
                        "rejected invalid permission mode `{raw_mode}` on thread={thread}: {err}"
                    ),
                );
                return Ok(warning_reply(err));
            }
        };
        self.set_runtime_permission_mode(mode);
        self.log_event(
            ChannelLogLevel::Info,
            "daemon.control",
            &format!(
                "switched runtime permission mode to `{}` on thread={thread}",
                mode.as_str()
            ),
        );
        self.build_main_reply(
            thread,
            ctx,
            now_ms,
            Some(ControlToast {
                level: ControlToastLevel::Success,
                message: format!("已切换运行时权限模式为 {}", mode.as_str()),
            }),
        )
    }

    fn switch_mid_run_prompt_mode(
        &self,
        thread: &ThreadKey,
        raw_mode: &str,
        ctx: &DaemonControlContext,
        now_ms: i64,
    ) -> Result<ControlReply, DaemonError> {
        let mode = match MidRunPromptMode::from_str(raw_mode) {
            Ok(mode) => mode,
            Err(err) => {
                self.log_event(
                    ChannelLogLevel::Warn,
                    "daemon.control",
                    &format!(
                        "rejected invalid mid-run prompt mode `{raw_mode}` on thread={thread}: {err}"
                    ),
                );
                return Ok(warning_reply(err));
            }
        };
        self.set_runtime_mid_run_prompt_mode(mode);
        self.log_event(
            ChannelLogLevel::Info,
            "daemon.control",
            &format!(
                "switched runtime mid-run prompt mode to `{}` on thread={thread}",
                mode.as_str()
            ),
        );
        let label = match mode {
            MidRunPromptMode::Batch => "排队合批 (batch)",
            MidRunPromptMode::Steer => "运行中插话 (steer)",
        };
        self.build_main_reply(
            thread,
            ctx,
            now_ms,
            Some(ControlToast {
                level: ControlToastLevel::Success,
                message: format!("已切换运行中消息模式为 {label}"),
            }),
        )
    }

    async fn switch_thread_model(
        &self,
        thread: &ThreadKey,
        raw_model: &str,
        ctx: &DaemonControlContext,
        now_ms: i64,
    ) -> Result<ControlReply, DaemonError> {
        let catalog = load_offline_model_catalog(&self.base_config);
        let (provider, model_id) = match resolve_catalog_model(&catalog, raw_model) {
            Ok(pair) => pair,
            Err(msg) => {
                self.log_event(
                    ChannelLogLevel::Warn,
                    "daemon.control",
                    &format!("rejected unknown model `{raw_model}` on thread={thread}"),
                );
                return Ok(warning_reply(msg));
            }
        };

        let thread_gate = self.thread_turn_gate(thread);
        let Ok(turn_guard) = thread_gate.try_lock_owned() else {
            self.log_event(
                ChannelLogLevel::Warn,
                "daemon.control",
                &format!(
                    "rejected model switch to `{provider}/{model_id}` while thread={thread} has an in-flight turn"
                ),
            );
            return Ok(warning_reply(
                "当前会话正在执行任务，请等待完成或先 /stop 后再切换模型",
            ));
        };

        let cached_entry = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned();

        let toast_message = if let Some(entry) = cached_entry {
            let current = entry.session.current();
            if !current.is_idle() {
                self.log_event(
                    ChannelLogLevel::Warn,
                    "daemon.control",
                    &format!("rejected model switch to `{provider}/{model_id}` while thread={thread} is busy"),
                );
                return Ok(warning_reply(
                    "当前会话正在执行任务，请等待完成或先 /stop 后再切换模型",
                ));
            }
            if let Err(err) = current
                .set_model_with_hooks(provider.clone().into(), model_id.clone().into())
                .await
            {
                self.log_event(
                    ChannelLogLevel::Warn,
                    "daemon.control",
                    &format!(
                        "failed model switch to `{provider}/{model_id}` on thread={thread}: {err}"
                    ),
                );
                return Ok(warning_reply(format!("切换模型失败: {err}")));
            }
            self.pending_model_overrides
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(thread);
            self.mark_thread_manual_model_override(thread, true);
            self.log_event(
                ChannelLogLevel::Info,
                "daemon.control",
                &format!("switched idle cached session model to `{provider}/{model_id}` on thread={thread}"),
            );
            format!("已切换模型为 {provider}/{model_id}")
        } else {
            self.pending_model_overrides
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(thread.clone(), (provider.clone(), model_id.clone()));
            self.log_event(
                ChannelLogLevel::Info,
                "daemon.control",
                &format!("recorded pending model override `{provider}/{model_id}` for cold thread={thread}"),
            );
            format!("已设定模型 {provider}/{model_id}（将在下次唤醒时生效）")
        };
        drop(turn_guard);

        self.build_main_reply_with_catalog(
            thread,
            ctx,
            now_ms,
            &catalog,
            Some(ControlToast {
                level: ControlToastLevel::Success,
                message: toast_message,
            }),
        )
    }

    fn switch_thread_workspace(
        &self,
        thread: &ThreadKey,
        preset_name: Option<&str>,
        ctx: &DaemonControlContext,
        now_ms: i64,
    ) -> Result<ControlReply, DaemonError> {
        let validated_name = if let Some(raw_name) = preset_name {
            let preset = match self.resolve_workspace_preset(raw_name) {
                Ok(preset) => preset,
                Err(err) => {
                    self.log_event(
                        ChannelLogLevel::Warn,
                        "daemon.control",
                        &format!(
                            "rejected unknown workspace `{raw_name}` on thread={thread}: {err}"
                        ),
                    );
                    return Ok(warning_reply(format!("工作区 `{raw_name}` 不存在: {err}")));
                }
            };
            if let Err(err) = resolve_preset_spec(&preset, &self.base_config.agent_dir) {
                self.log_event(
                    ChannelLogLevel::Warn,
                    "daemon.control",
                    &format!(
                        "rejected invalid workspace `{}` on thread={thread}: {err}",
                        preset.name
                    ),
                );
                return Ok(warning_reply(format!(
                    "工作区 `{}` 路径无效: {err}",
                    preset.name
                )));
            }
            Some(preset.name)
        } else {
            None
        };

        let thread_gate = self.thread_turn_gate(thread);
        let Ok(turn_guard) = thread_gate.try_lock_owned() else {
            self.log_event(
                ChannelLogLevel::Warn,
                "daemon.control",
                &format!("rejected workspace switch while thread={thread} has an in-flight turn"),
            );
            return Ok(warning_reply(
                "当前会话正在执行任务，请等待完成或先 /stop 后再切换工作区",
            ));
        };

        let cached_entry = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned();

        let toast_message = if let Some(entry) = cached_entry {
            if !entry.session.current().is_idle() {
                self.log_event(
                    ChannelLogLevel::Warn,
                    "daemon.control",
                    &format!("rejected workspace switch while thread={thread} is busy"),
                );
                return Ok(warning_reply(
                    "当前会话正在执行任务，请等待完成或先 /stop 后再切换工作区",
                ));
            }
            if let Err(err) = self.set_thread_workspace_readonly(thread, validated_name.as_deref())
            {
                return Ok(warning_reply(format!("切换工作区失败: {err}")));
            }
            self.pending_workspace_overrides
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(thread);
            match validated_name.as_deref() {
                Some(name) => {
                    self.log_event(
                        ChannelLogLevel::Info,
                        "daemon.control",
                        &format!("switched idle session workspace to `{name}` (read-only) on thread={thread}"),
                    );
                    format!("已只读进入工作区 {name}")
                }
                None => {
                    self.log_event(
                        ChannelLogLevel::Info,
                        "daemon.control",
                        &format!("cleared workspace binding on thread={thread}"),
                    );
                    "已清除工作区绑定，返回个人主页".to_owned()
                }
            }
        } else {
            self.pending_workspace_overrides
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(thread.clone(), validated_name.clone());
            match validated_name.as_deref() {
                Some(name) => {
                    self.log_event(
                        ChannelLogLevel::Info,
                        "daemon.control",
                        &format!("recorded pending workspace `{name}` for cold thread={thread}"),
                    );
                    format!("已设定工作区 {name}（将在下次唤醒时以只读模式生效）")
                }
                None => {
                    self.log_event(
                        ChannelLogLevel::Info,
                        "daemon.control",
                        &format!("recorded pending workspace clear for cold thread={thread}"),
                    );
                    "已清除工作区绑定（将在下次唤醒时生效）".to_owned()
                }
            }
        };
        drop(turn_guard);

        self.build_main_reply(
            thread,
            ctx,
            now_ms,
            Some(ControlToast {
                level: ControlToastLevel::Success,
                message: toast_message,
            }),
        )
    }

    fn trigger_dream_action(
        &self,
        thread: &ThreadKey,
        force: bool,
        focus: Option<String>,
        ctx: &DaemonControlContext,
        now_ms: i64,
    ) -> Result<ControlReply, DaemonError> {
        let Ok(owned_guard) = Arc::clone(&self.dream_lock).try_lock_owned() else {
            return Ok(info_toast_only(
                "Dreaming 正在后台运行中，请稍候",
                "Dreaming 正在后台运行中，完成后将向本会话发送整理摘要。",
            ));
        };

        let active_ids = self.active_busy_session_ids();
        if !force {
            let status = self.wiki_dream_status()?;
            let has_work = status.pending_inbox_notes > 0
                || status.unanalyzed_sessions > 0
                || status.analyzed_pending_reduce_sessions > 0;
            if !has_work {
                drop(owned_guard);
                self.log_event(
                    ChannelLogLevel::Info,
                    "daemon.dream",
                    "manual dream skipped (no incremental session activity or inbox notes)",
                );
                return Ok(info_toast_only(
                    "暂无新会话活动，已跳过 Dreaming（0 Token）",
                    "暂无新会话活动，已跳过 Dreaming（0 Token）。如需强制整理，请发送 `/dream force`。",
                ));
            }
        }

        let worker = self.dream_worker();
        let target_thread = thread.clone();
        self.log_event(
            ChannelLogLevel::Info,
            "daemon.dream",
            &format!("spawning background manual dream (force={force}) for thread={thread}"),
        );

        let dream_req = DreamRunRequest {
            force,
            focus,
            dry_run: false,
        };
        tokio::spawn(async move {
            let _guard = owned_guard;
            let outcome = worker.run_dream_locked(dream_req, now_ms, active_ids).await;
            let finished_ms = pi_utils::time::unix_timestamp_ms().max(now_ms);
            let message = render_dream_outcome_message(outcome, worker.log_sink.as_ref());
            let req =
                OutboxEnqueueRequest::to_thread(target_thread, OutboundLevel::DirectReply, message)
                    .with_title("🧠 Dreaming 整理结果");
            if let Err(err) = worker.outbox.enqueue(req, finished_ms)
                && let Some(ref sink) = worker.log_sink
            {
                sink.log(
                    ChannelLogLevel::Warn,
                    "daemon.dream",
                    &format!("failed enqueueing dream completion outbox summary: {err}"),
                );
            }
        });

        let mut reply = self.build_main_reply(
            thread,
            ctx,
            now_ms,
            Some(ControlToast {
                level: ControlToastLevel::Success,
                message: "🧠 已启动后台 Dreaming 整理".to_owned(),
            }),
        )?;
        reply.fallback_markdown =
            Some("🧠 已启动后台 Dreaming 整理，完成后将发送整理摘要。".to_owned());
        Ok(reply)
    }

    fn resolve_thread_current_model(
        &self,
        thread: &ThreadKey,
        catalog: &OfflineModelCatalogSnapshot,
    ) -> (Option<String>, bool) {
        if let Some((provider, model_id)) = self
            .pending_model_overrides
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned()
        {
            return (Some(format!("{provider}/{model_id}")), true);
        }

        if let Some(entry) = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned()
        {
            let state = entry.session.current().snapshot().agent;
            return (
                Some(format!("{}/{}", state.provider_id, state.model_id)),
                false,
            );
        }

        let jsonl_path = self.jsonl_path_for_thread(thread);
        if jsonl_path.is_file()
            && let Ok(doc) = read_jsonl(&jsonl_path)
            && let Ok(ctx) = doc.context()
            && let Some(model) = ctx.model
        {
            return (
                Some(format!("{}/{}", model.provider, model.model_id)),
                false,
            );
        }

        let default = catalog
            .default_provider
            .as_ref()
            .zip(catalog.default_model.as_ref())
            .map(|(p, m)| format!("{p}/{m}"));
        (default, false)
    }

    fn resolve_thread_current_workspace(&self, thread: &ThreadKey) -> (Option<String>, bool) {
        if let Some(pending) = self
            .pending_workspace_overrides
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned()
        {
            return (pending, true);
        }

        if let Some(entry) = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned()
        {
            return (
                entry
                    .standard_state()
                    .and_then(|s| s.active_workspace_name()),
                false,
            );
        }

        let sidecar = self.workspace_sidecar_path_for_thread(thread);
        if let Ok(Some(persisted)) = read_persisted_workspace_state(&sidecar) {
            return (Some(persisted.workspace_name), false);
        }

        (None, false)
    }

    fn build_main_reply(
        &self,
        thread: &ThreadKey,
        ctx: &DaemonControlContext,
        now_ms: i64,
        toast: Option<ControlToast>,
    ) -> Result<ControlReply, DaemonError> {
        let catalog = load_offline_model_catalog(&self.base_config);
        self.build_main_reply_with_catalog(thread, ctx, now_ms, &catalog, toast)
    }

    fn build_main_reply_with_catalog(
        &self,
        thread: &ThreadKey,
        ctx: &DaemonControlContext,
        now_ms: i64,
        catalog: &OfflineModelCatalogSnapshot,
        toast: Option<ControlToast>,
    ) -> Result<ControlReply, DaemonError> {
        let mode = self.permission_mode();
        let is_runtime_override = self.is_permission_mode_runtime_override();
        let badge = Some(if is_runtime_override {
            format!("{}（运行时）", mode.as_str())
        } else {
            format!("{}（配置默认）", mode.as_str())
        });

        let (current_model, model_pending) = self.resolve_thread_current_model(thread, catalog);
        let active_provider = current_model
            .as_deref()
            .and_then(|m| m.split_once('/').map(|(p, _)| p.to_owned()));
        let (current_workspace, ws_pending) = self.resolve_thread_current_workspace(thread);

        let presets = self.list_workspace_presets();
        let model_options = build_model_select_options(catalog, current_model.as_deref());
        let workspace_options =
            build_workspace_select_options(&presets, current_workspace.as_deref());

        let uptime = format_duration_secs((now_ms.saturating_sub(ctx.started_at_ms)) / 1000);
        let channels_display = if ctx.active_channels.is_empty() {
            "无".to_owned()
        } else {
            ctx.active_channels.join(", ")
        };
        let mode_display = if is_runtime_override {
            format!("`{}`（运行时）", mode.as_str())
        } else {
            format!("`{}`（配置默认）", mode.as_str())
        };
        let prompt_mode = self.mid_run_prompt_mode();
        let prompt_mode_label = match prompt_mode {
            MidRunPromptMode::Batch => "排队合批 (`batch`)",
            MidRunPromptMode::Steer => "运行中插话 (`steer`)",
        };
        let prompt_mode_origin = if self.is_mid_run_prompt_mode_runtime_override() {
            "运行时"
        } else {
            "配置默认"
        };
        let debounce_ms = self.prompt_debounce_ms();
        let prompt_mode_display = if debounce_ms > 0 {
            format!("{prompt_mode_label}（{prompt_mode_origin} · 防抖 `{debounce_ms}ms`）")
        } else {
            format!("{prompt_mode_label}（{prompt_mode_origin}）")
        };
        let classifier_cfg = self.permission_config().auto_classifier;
        let classifier_display = if classifier_cfg.enabled {
            match classifier_cfg
                .model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(model) => format!(
                    "已启用（`{model}` · 超时 `{}ms`）",
                    classifier_cfg.timeout_ms
                ),
                None => format!(
                    "已启用（会话默认模型 · 超时 `{}ms`）",
                    classifier_cfg.timeout_ms
                ),
            }
        } else {
            "未启用（仅静态硬护栏）".to_owned()
        };
        let model_display = match (&current_model, model_pending) {
            (Some(m), true) => format!("`{m}`（待生效）"),
            (Some(m), false) => format!("`{m}`"),
            (None, _) => "未配置".to_owned(),
        };
        let ws_display = match (&current_workspace, ws_pending) {
            (Some(w), true) => format!("`{w}`（只读·待生效）"),
            (Some(w), false) => format!("`{w}`（只读）"),
            (None, true) => "个人主页 (home)（待生效）".to_owned(),
            (None, false) => "个人主页 (home)".to_owned(),
        };

        let budget_summary = self
            .budget_service
            .footer_status_text(active_provider.as_deref())
            .map(|text| redact_sensitive_text(&text, &[]))
            .unwrap_or_else(|| "未启用".to_owned());

        let dream_running = self.dream_lock.try_lock().is_err();
        let dream_state = self.dreaming_scheduler.load_state()?;
        let wiki_status = self.wiki_dream_status().ok();
        let wiki_label = match wiki_status.as_ref() {
            Some(ws) => {
                let rev = ws.current_revision.unwrap_or(0);
                let mut label = format!("Wiki rev-{rev} · {} 页", ws.page_count);
                if ws.pending_inbox_notes > 0 {
                    label.push_str(&format!(" · 待合并便签 {}", ws.pending_inbox_notes));
                }
                if let Some(ref rid) = ws.pending_review_run_id {
                    label.push_str(&format!(" · ⏳ 待审阅提案 `{rid}`"));
                }
                label
            }
            None => "Wiki rev-0 · 0 页".to_owned(),
        };
        let dream_status_text = if dream_running {
            "运行中".to_owned()
        } else if dream_state.last_dream_at_ms > 0 {
            format!(
                "{}（{}）",
                dream_state.last_status,
                format_relative_ms(dream_state.last_dream_at_ms, now_ms)
            )
        } else {
            dream_state.last_status.clone()
        };
        let dream_display = format!("{wiki_label} · {dream_status_text}");

        let pending_count = self.approvals.list_pending_approvals(None, now_ms)?.len();
        let jobs = self.timer_source().list_all_jobs()?;
        let enabled_jobs = jobs.iter().filter(|job| job.enabled).count();
        let signal_statuses = match self.signal_router {
            Some(ref router) => router.list_rule_statuses(now_ms)?,
            None => Vec::new(),
        };
        let active_signals = signal_statuses
            .iter()
            .filter(|rule| rule.enabled && !rule.paused)
            .count();

        let mut summary_lines = vec![
            format!(
                "- **运行状态**：时长 `{uptime}` · 渠道代次 `v{}` · 触点 `{channels_display}`",
                ctx.channel_generation
            ),
            format!("- **权限模式**：{mode_display}"),
            format!("- **Auto 分类器**：{classifier_display}"),
            format!("- **运行中消息**：{prompt_mode_display}"),
            format!("- **当前模型**：{model_display}"),
            format!("- **当前工作区**：{ws_display}"),
            format!("- **预算概要**：{budget_summary}"),
            format!("- **Dreaming**：{dream_display}"),
            format!(
                "- **待审批 / 定时任务**：待审批 `{pending_count}` 项 · 定时任务 `{}` 项（启用 `{enabled_jobs}`）",
                jobs.len()
            ),
            format!(
                "- **值守规则**：共 `{}` 条（活跃 `{active_signals}`）",
                signal_statuses.len()
            ),
            format!(
                "- **队列**：Inbox 待处理 `{}` / 处理中 `{}` · Outbox 待投递 `{}` / 死信 `{}`",
                ctx.inbox_counts.pending,
                ctx.inbox_counts.claimed,
                ctx.outbox_counts.pending,
                ctx.outbox_counts.dead_letter
            ),
        ];
        if catalog.entries.len() > MAX_SELECT_OPTIONS {
            summary_lines.push(format!(
                "- *提示*：共 `{}` 个可用模型，下拉仅展示前 `{MAX_SELECT_OPTIONS}` 项；其余请发 `/model <provider>/<id>`。",
                catalog.entries.len()
            ));
        }

        let mode_buttons = MODE_BUTTON_SPECS
            .iter()
            .map(|(val, label, button_mode)| {
                let active = mode == *button_mode;
                let style = if active {
                    OutboundButtonStyle::Primary
                } else if *button_mode == OwnerPermissionMode::Bypass {
                    OutboundButtonStyle::Danger
                } else {
                    OutboundButtonStyle::Secondary
                };
                ControlPanelButton {
                    action_id: "panel:mode".to_owned(),
                    value: Some((*val).to_owned()),
                    label: (*label).to_owned(),
                    style,
                    active,
                }
            })
            .collect();

        let prompt_mode_buttons = PROMPT_MODE_BUTTON_SPECS
            .iter()
            .map(|(val, label, button_mode)| {
                let active = prompt_mode == *button_mode;
                ControlPanelButton {
                    action_id: "panel:prompt_mode".to_owned(),
                    value: Some((*val).to_owned()),
                    label: (*label).to_owned(),
                    style: if active {
                        OutboundButtonStyle::Primary
                    } else {
                        OutboundButtonStyle::Secondary
                    },
                    active,
                }
            })
            .collect();

        let utility_buttons = vec![
            ControlPanelButton {
                action_id: "panel:refresh".to_owned(),
                value: None,
                label: "🔄 刷新状态".to_owned(),
                style: OutboundButtonStyle::Secondary,
                active: false,
            },
            ControlPanelButton {
                action_id: "panel:dream".to_owned(),
                value: Some("auto".to_owned()),
                label: "🧠 立即 Dream".to_owned(),
                style: OutboundButtonStyle::Secondary,
                active: false,
            },
            ControlPanelButton {
                action_id: "panel:view".to_owned(),
                value: Some("budget".to_owned()),
                label: "💰 预算详情".to_owned(),
                style: OutboundButtonStyle::Secondary,
                active: false,
            },
            ControlPanelButton {
                action_id: "panel:view".to_owned(),
                value: Some("jobs_approvals".to_owned()),
                label: "📋 任务与审批".to_owned(),
                style: OutboundButtonStyle::Secondary,
                active: false,
            },
            ControlPanelButton {
                action_id: "panel:view".to_owned(),
                value: Some("signals".to_owned()),
                label: "📡 值守规则".to_owned(),
                style: OutboundButtonStyle::Secondary,
                active: false,
            },
        ];

        let summary_markdown = summary_lines.join("\n");
        let mut rows = vec![
            ControlPanelRow::Buttons {
                label: Some("权限模式".to_owned()),
                buttons: mode_buttons,
            },
            ControlPanelRow::Buttons {
                label: Some("运行中消息".to_owned()),
                buttons: prompt_mode_buttons,
            },
            ControlPanelRow::Select {
                action_id: "panel:model".to_owned(),
                label: Some("切换模型".to_owned()),
                placeholder: "选择会话模型".to_owned(),
                selected_value: current_model,
                options: model_options,
            },
            ControlPanelRow::Select {
                action_id: "panel:workspace".to_owned(),
                label: Some("切换工作区（只读进入）".to_owned()),
                placeholder: "选择工作区或恢复个人主页".to_owned(),
                selected_value: current_workspace,
                options: workspace_options,
            },
        ];
        if let Some(ref rid) = wiki_status
            .as_ref()
            .and_then(|s| s.pending_review_run_id.clone())
        {
            rows.push(ControlPanelRow::Buttons {
                label: Some("待审阅记忆提案".to_owned()),
                buttons: vec![
                    ControlPanelButton {
                        action_id: "panel:dream_apply".to_owned(),
                        value: Some(rid.clone()),
                        label: "✅ 应用更新".to_owned(),
                        style: OutboundButtonStyle::Primary,
                        active: false,
                    },
                    ControlPanelButton {
                        action_id: "panel:dream_discard".to_owned(),
                        value: Some(rid.clone()),
                        label: "❌ 丢弃".to_owned(),
                        style: OutboundButtonStyle::Danger,
                        active: false,
                    },
                ],
            });
        }
        rows.push(ControlPanelRow::Buttons {
            label: Some("快捷操作".to_owned()),
            buttons: utility_buttons,
        });
        let panel = ControlPanel {
            title: "🎛️ Pi 控制面板".to_owned(),
            badge,
            summary_markdown: summary_markdown.clone(),
            rows,
        };

        Ok(ControlReply {
            toast,
            fallback_markdown: Some(summary_markdown),
            updated_panel: Some(panel),
        })
    }

    fn build_budget_reply(
        &self,
        thread: &ThreadKey,
        toast: Option<ControlToast>,
    ) -> Result<ControlReply, DaemonError> {
        let catalog = load_offline_model_catalog(&self.base_config);
        let (current_model, _) = self.resolve_thread_current_model(thread, &catalog);
        let active_provider = current_model
            .as_deref()
            .and_then(|m| m.split_once('/').map(|(p, _)| p.to_owned()));

        let footer = self
            .budget_service
            .footer_status_text(active_provider.as_deref())
            .map(|text| redact_sensitive_text(&text, &[]));
        let badge = match footer.as_deref() {
            Some(text) if text.contains("[BLOCKED]") => Some("已熔断".to_owned()),
            Some(text) if text.contains("[!]") => Some("告警".to_owned()),
            Some(_) => Some("正常".to_owned()),
            None => Some("未启用".to_owned()),
        };

        let report_body = match self.budget_service.status_report() {
            Ok(report) => redact_sensitive_text(&report, &[]),
            Err(err) => redact_sensitive_text(&err, &[]),
        };
        let mut summary = String::new();
        if let Some(ref f) = footer {
            summary.push_str(&format!("**摘要**：`{f}`\n\n"));
        }
        summary.push_str(&report_body);

        let panel = ControlPanel {
            title: "💰 预算详情".to_owned(),
            badge,
            summary_markdown: summary.clone(),
            rows: vec![ControlPanelRow::Buttons {
                label: None,
                buttons: vec![
                    ControlPanelButton {
                        action_id: "panel:view".to_owned(),
                        value: Some("main".to_owned()),
                        label: "← 返回主面板".to_owned(),
                        style: OutboundButtonStyle::Primary,
                        active: false,
                    },
                    ControlPanelButton {
                        action_id: "panel:view".to_owned(),
                        value: Some("budget".to_owned()),
                        label: "🔄 刷新预算".to_owned(),
                        style: OutboundButtonStyle::Secondary,
                        active: false,
                    },
                ],
            }],
        };

        Ok(ControlReply {
            toast,
            fallback_markdown: Some(summary),
            updated_panel: Some(panel),
        })
    }

    fn build_jobs_approvals_reply(
        &self,
        now_ms: i64,
        toast: Option<ControlToast>,
    ) -> Result<ControlReply, DaemonError> {
        let pending = self.approvals.list_pending_approvals(None, now_ms)?;
        let jobs = self.timer_source().list_all_jobs()?;

        let mut lines = vec![format!("### 待审批事项（{}）", pending.len())];
        if pending.is_empty() {
            lines.push("- 暂无待审批事项".to_owned());
        } else {
            for appr in pending.iter().take(MAX_LISTED_ITEMS) {
                let clean_summary = truncate_chars(&redact_sensitive_text(&appr.summary, &[]), 120);
                let ws = appr.workspace.as_deref().unwrap_or("home");
                let expires = format_relative_ms(appr.expires_at_ms, now_ms);
                lines.push(format!(
                    "- `{}` · 工具 `{}` · 工作区 `{ws}` · {expires}过期\n  {clean_summary}",
                    appr.approval_id, appr.tool_name
                ));
            }
            if pending.len() > MAX_LISTED_ITEMS {
                lines.push(format!(
                    "- *另有 {} 项未展示*",
                    pending.len() - MAX_LISTED_ITEMS
                ));
            }
        }

        lines.push(String::new());
        lines.push(format!("### 定时任务（{}）", jobs.len()));
        if jobs.is_empty() {
            lines.push("- 暂无定时任务".to_owned());
        } else {
            for job in jobs.iter().take(MAX_LISTED_ITEMS) {
                let status = if job.enabled { "启用" } else { "已暂停" };
                let sched = format_schedule_kind(&job.schedule);
                let next_run = job
                    .next_run_at
                    .map(|at| format_relative_ms(at, now_ms))
                    .unwrap_or_else(|| "无".to_owned());
                let clean_prompt = truncate_chars(&redact_sensitive_text(&job.prompt, &[]), 80);
                lines.push(format!(
                    "- **{}**（`{}`）· {status} · {sched} · 下次 `{next_run}` · 已执行 `{}` 次\n  {clean_prompt}",
                    job.name, job.id, job.runs
                ));
            }
            if jobs.len() > MAX_LISTED_ITEMS {
                lines.push(format!(
                    "- *另有 {} 个任务未展示*",
                    jobs.len() - MAX_LISTED_ITEMS
                ));
            }
        }

        let summary = lines.join("\n");
        let panel = ControlPanel {
            title: "📋 定时任务与待审批".to_owned(),
            badge: Some(format!("待审批 {} · 任务 {}", pending.len(), jobs.len())),
            summary_markdown: summary.clone(),
            rows: vec![ControlPanelRow::Buttons {
                label: None,
                buttons: vec![
                    ControlPanelButton {
                        action_id: "panel:view".to_owned(),
                        value: Some("main".to_owned()),
                        label: "← 返回主面板".to_owned(),
                        style: OutboundButtonStyle::Primary,
                        active: false,
                    },
                    ControlPanelButton {
                        action_id: "panel:view".to_owned(),
                        value: Some("jobs_approvals".to_owned()),
                        label: "🔄 刷新列表".to_owned(),
                        style: OutboundButtonStyle::Secondary,
                        active: false,
                    },
                ],
            }],
        };

        Ok(ControlReply {
            toast,
            fallback_markdown: Some(summary),
            updated_panel: Some(panel),
        })
    }

    fn toggle_signal_rule_pause(
        &self,
        thread: &ThreadKey,
        rule_id: &str,
        now_ms: i64,
    ) -> Result<ControlReply, DaemonError> {
        let Some(ref router) = self.signal_router else {
            return Ok(warning_reply("当前守护进程未启用主动信号路由"));
        };
        let cfg = router.config_snapshot();
        if cfg.rule(rule_id).is_none() {
            self.log_event(
                ChannelLogLevel::Warn,
                "daemon.control",
                &format!("rejected signal toggle for unknown rule `{rule_id}` on thread={thread}"),
            );
            return Ok(warning_reply(format!(
                "未找到值守规则 `{rule_id}`（可能已在 signals.json 中移除）"
            )));
        }

        let currently_paused = self.signal_rules.is_paused(rule_id)?;
        let next_paused = !currently_paused;
        self.signal_rules.set_paused(rule_id, next_paused, now_ms)?;
        self.log_event(
            ChannelLogLevel::Info,
            "daemon.control",
            &format!(
                "{} signal rule `{rule_id}` via control panel on thread={thread}",
                if next_paused { "paused" } else { "resumed" }
            ),
        );
        let action_label = if next_paused {
            "已暂停"
        } else {
            "已恢复"
        };
        self.build_signals_reply(
            now_ms,
            Some(ControlToast {
                level: ControlToastLevel::Success,
                message: format!(
                    "{action_label}值守规则 `{rule_id}`（持久化于 SQLite，未修改 signals.json）"
                ),
            }),
        )
    }

    fn build_signals_reply(
        &self,
        now_ms: i64,
        toast: Option<ControlToast>,
    ) -> Result<ControlReply, DaemonError> {
        let statuses: Vec<SignalRuleStatusSnapshot> = match self.signal_router {
            Some(ref router) => router.list_rule_statuses(now_ms)?,
            None => Vec::new(),
        };

        let active_count = statuses
            .iter()
            .filter(|rule| rule.enabled && !rule.paused)
            .count();
        let paused_count = statuses.iter().filter(|rule| rule.paused).count();

        let mut lines = vec![format!(
            "### 主动信号值守规则（共 {} 条 · 运行中 {active_count} · 已暂停 {paused_count}）",
            statuses.len()
        )];

        if statuses.is_empty() {
            lines.push("- 暂未加载值守规则（可在 `<agent_dir>/signals.json` 配置后执行 `pi daemon reload`）".to_owned());
        } else {
            for rule in statuses.iter().take(MAX_LISTED_ITEMS) {
                let status_label = if !rule.enabled {
                    "已禁用"
                } else if rule.paused {
                    "已暂停"
                } else {
                    "运行中"
                };
                let dispatch_label = match rule.dispatch {
                    SignalDispatch::Forward => "forward (0-Token)",
                    SignalDispatch::Wake => "wake",
                };
                let clean_id = redact_sensitive_text(&rule.rule_id, &[]);
                let source_display = match rule.source.label.as_deref() {
                    Some(lbl) => format!(
                        "{}:{} ({})",
                        redact_sensitive_text(&rule.source.channel, &[]),
                        redact_sensitive_text(&rule.source.conversation_id, &[]),
                        truncate_chars(&redact_sensitive_text(lbl, &[]), 32)
                    ),
                    None => format!(
                        "{}:{}",
                        redact_sensitive_text(&rule.source.channel, &[]),
                        redact_sensitive_text(&rule.source.conversation_id, &[])
                    ),
                };
                let cooldown_display = if rule.cooldown_remaining_ms > 0 {
                    format!(
                        "冷却剩 {}",
                        format_duration_secs(rule.cooldown_remaining_ms.saturating_add(999) / 1000)
                    )
                } else if rule.limits.cooldown_seconds > 0 {
                    format!("冷却 {}s（就绪）", rule.limits.cooldown_seconds)
                } else {
                    "无冷却".to_owned()
                };
                let last_activity = rule
                    .last_matched_at_ms
                    .into_iter()
                    .chain(rule.last_triggered_at_ms)
                    .max()
                    .map(|ts| format_relative_ms(ts, now_ms))
                    .unwrap_or_else(|| "暂无命中".to_owned());

                lines.push(format!(
                    "- `{clean_id}` · {status_label} · `{dispatch_label}` · 上限 `{}` · 今日触发 `{}/{}` · {cooldown_display} · 最近 `{last_activity}`\n  来源：`{source_display}`",
                    rule.ceiling.permission_mode.as_str(),
                    rule.wakes_today,
                    rule.limits.max_wakes_per_day,
                ));
            }
            if statuses.len() > MAX_LISTED_ITEMS {
                lines.push(format!(
                    "- *另有 {} 条规则未展示，请使用 `pi daemon signals list` 查看全部*",
                    statuses.len() - MAX_LISTED_ITEMS
                ));
            }
        }

        let mut prioritized_indices: Vec<usize> = (0..statuses.len()).collect();
        prioritized_indices.sort_by_key(|&idx| {
            let rule = &statuses[idx];
            let latest_activity = rule
                .last_matched_at_ms
                .into_iter()
                .chain(rule.last_triggered_at_ms)
                .max()
                .unwrap_or(i64::MIN);
            (
                std::cmp::Reverse(rule.enabled),
                std::cmp::Reverse(latest_activity),
                idx,
            )
        });

        let toggle_buttons: Vec<ControlPanelButton> = prioritized_indices
            .into_iter()
            .take(MAX_SIGNAL_TOGGLE_BUTTONS)
            .map(|idx| {
                let rule = &statuses[idx];
                let short_id = truncate_chars(&redact_sensitive_text(&rule.rule_id, &[]), 20);
                if rule.paused {
                    ControlPanelButton {
                        action_id: "panel:signal_toggle".to_owned(),
                        value: Some(rule.rule_id.clone()),
                        label: format!("▶️ 恢复 {short_id}"),
                        style: OutboundButtonStyle::Primary,
                        active: true,
                    }
                } else {
                    ControlPanelButton {
                        action_id: "panel:signal_toggle".to_owned(),
                        value: Some(rule.rule_id.clone()),
                        label: format!("⏸ 暂停 {short_id}"),
                        style: OutboundButtonStyle::Secondary,
                        active: false,
                    }
                }
            })
            .collect();

        if statuses.len() > MAX_SIGNAL_TOGGLE_BUTTONS {
            lines.push(format!(
                "\n- *提示*：卡片快捷开关仅展示前 {MAX_SIGNAL_TOGGLE_BUTTONS} 条活跃/最近命中规则（共 {} 条）；管理全部规则请运行 `pi daemon signals list` / `pause` / `resume`。",
                statuses.len()
            ));
        }

        let mut rows = Vec::new();
        if !toggle_buttons.is_empty() {
            rows.push(ControlPanelRow::Buttons {
                label: Some("值守规则快速暂停/恢复".to_owned()),
                buttons: toggle_buttons,
            });
        }
        rows.push(ControlPanelRow::Buttons {
            label: None,
            buttons: vec![
                ControlPanelButton {
                    action_id: "panel:view".to_owned(),
                    value: Some("main".to_owned()),
                    label: "← 返回主面板".to_owned(),
                    style: OutboundButtonStyle::Primary,
                    active: false,
                },
                ControlPanelButton {
                    action_id: "panel:view".to_owned(),
                    value: Some("signals".to_owned()),
                    label: "🔄 刷新规则".to_owned(),
                    style: OutboundButtonStyle::Secondary,
                    active: false,
                },
            ],
        });

        let summary = lines.join("\n");
        let panel = ControlPanel {
            title: "📡 主动信号值守规则".to_owned(),
            badge: Some(format!("活跃 {active_count} · 暂停 {paused_count}")),
            summary_markdown: summary.clone(),
            rows,
        };

        Ok(ControlReply {
            toast,
            fallback_markdown: Some(summary),
            updated_panel: Some(panel),
        })
    }

    fn build_help_reply(&self) -> ControlReply {
        let help_markdown = [
            "零 Token 宿主控制指令（预算熔断或模型排队时仍可立即响应）：",
            "- `/panel` / `/status` — 打开交互式控制面板",
            "- `/mode [plan|default|acceptEdits|auto|dontAsk|bypass]` — 切换运行时权限模式",
            "- `/steer-mode [batch|steer]` — 切换运行中收到新消息时默认排队合批或实时插话",
            "- `/steer <内容>` — 单次向当前运行中的任务实时插话纠偏（空闲时自动入队）",
            "- `/model [<provider>/<model_id>]` — 切换当前线程模型",
            "- `/workspace [<name>|clear]` — 只读进入或清除当前工作区",
            "- `/budget` — 查看预算使用详情",
            "- `/dream [force]` — 触发后台 Dreaming 记忆整理",
            "- `/approvals` / `/jobs` — 查看待审批事项与定时任务",
            "- `/signals` — 查看并暂停/恢复主动信号值守规则",
            "- `/stop` — 中断当前正在执行的任务",
            "- `/adopt <session_id>` — 接管已有本机会话",
            "- `/help` — 显示本帮助信息",
        ]
        .join("\n");

        let panel = ControlPanel {
            title: "📖 Pi 控制指令帮助".to_owned(),
            badge: Some("零 Token".to_owned()),
            summary_markdown: help_markdown.clone(),
            rows: vec![ControlPanelRow::Buttons {
                label: None,
                buttons: vec![ControlPanelButton {
                    action_id: "panel:view".to_owned(),
                    value: Some("main".to_owned()),
                    label: "🎛️ 打开控制面板".to_owned(),
                    style: OutboundButtonStyle::Primary,
                    active: false,
                }],
            }],
        };

        ControlReply {
            toast: Some(ControlToast {
                level: ControlToastLevel::Info,
                message: "已返回指令帮助（可点击按钮打开 /panel）".to_owned(),
            }),
            updated_panel: Some(panel),
            fallback_markdown: Some(help_markdown),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use pi_daemon_kernel::DaemonError;
    use pi_plugin::channel::{ChannelLogLevel, ChannelLogSink};

    use super::render_dream_outcome_message;

    #[derive(Default)]
    struct CaptureSink {
        entries: Mutex<Vec<(ChannelLogLevel, String, String)>>,
    }

    impl ChannelLogSink for CaptureSink {
        fn log(&self, level: ChannelLogLevel, component: &str, message: &str) {
            self.entries
                .lock()
                .unwrap()
                .push((level, component.to_owned(), message.to_owned()));
        }
    }

    #[test]
    fn dream_failure_summary_and_logs_redact_sensitive_credentials() {
        let sink = Arc::new(CaptureSink::default());
        let sink_dyn: Arc<dyn ChannelLogSink> = Arc::clone(&sink) as Arc<dyn ChannelLogSink>;
        let err = DaemonError::TransientStorage(
            "upstream failure Authorization: Bearer tok-secret-999 api_key=my_secret_key_123 sk-supersecretvalue".to_owned(),
        );

        let message = render_dream_outcome_message(Err(err), Some(&sink_dyn));
        assert!(message.starts_with("🧠 Dreaming 执行失败: "));
        for secret in ["tok-secret-999", "my_secret_key_123", "sk-supersecretvalue"] {
            assert!(
                !message.contains(secret),
                "dream failure summary leaked {secret}: {message}"
            );
        }

        let logged = sink.entries.lock().unwrap();
        assert_eq!(logged.len(), 1);
        assert_eq!(logged[0].0, ChannelLogLevel::Error);
        assert_eq!(logged[0].1, "daemon.dream");
        for secret in ["tok-secret-999", "my_secret_key_123", "sk-supersecretvalue"] {
            assert!(
                !logged[0].2.contains(secret),
                "dream failure log leaked {secret}: {}",
                logged[0].2
            );
        }
    }
}
