//! Thin TUI `/dream` slash command parser, subcommand completions, Notice formatter, and
//! background Coding Auto-Dream wiring over `pi-plugin-memory` + `pi-coding` + `commands::memory`.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pi_coding::{Config, run_coding_auto_dream_with_lease};
use pi_daemon::{DaemonDreamReport, DreamOutcomeStatus, DreamingState};
use pi_plugin_memory::{
    DreamRunRequest, LocalAutoDreamLease, WIKI_MEMORY_PROVIDER_ID,
    evaluate_local_auto_dream_readiness, load_memory_profile_for_terminal,
};

use crate::commands::memory::{
    apply_memory_dream, discard_memory_dream, is_daemon_online, is_terminal_memory_feature_enabled,
    query_memory_history, query_memory_status, rollback_memory_wiki, trigger_memory_dream,
    unix_now_ms, wiki_output_to_report,
};

use super::slash_commands::CommandSuggestion;

pub(in crate::tui) const CODING_AUTO_DREAM_POLL_INTERVAL: Duration = Duration::from_secs(30);

const DREAM_SUBCOMMAND_COMPLETIONS: &[(&str, &str, Option<&str>, bool)] = &[
    (
        "status",
        "inspect Wiki revision, pending notes, and Dreaming state",
        None,
        true,
    ),
    (
        "dry-run",
        "preview Dreaming diff without publishing or advancing cursors",
        None,
        true,
    ),
    (
        "force",
        "bypass time/idle/minSessions gates and run Dreaming now",
        None,
        true,
    ),
    (
        "focus",
        "prioritize a specific topic during Dreaming",
        Some("<topic>"),
        false,
    ),
    (
        "apply",
        "apply and publish a pending_review Dreaming run",
        Some("[run_id]"),
        false,
    ),
    (
        "discard",
        "discard a pending_review Dreaming run",
        Some("[run_id]"),
        false,
    ),
    (
        "history",
        "list immutable Wiki revision history",
        None,
        true,
    ),
    (
        "rollback",
        "roll back Wiki pointer to previous or specified revision",
        Some("[rev]"),
        false,
    ),
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::tui) enum DreamSlashAction {
    Run(DreamRunRequest),
    Status,
    Apply { run_id: Option<String> },
    Discard { run_id: Option<String> },
    History,
    Rollback { target_revision: Option<u64> },
}

impl DreamSlashAction {
    pub(in crate::tui) fn in_progress_status(&self) -> &'static str {
        match self {
            Self::Run(req) if req.dry_run => "Dreaming (dry-run)…",
            Self::Run(_) => "Dreaming…",
            Self::Status => "Checking Wiki memory status…",
            Self::Apply { .. } => "Applying Wiki Dream…",
            Self::Discard { .. } => "Discarding Wiki Dream…",
            Self::History => "Loading Wiki revision history…",
            Self::Rollback { .. } => "Rolling back Wiki revision…",
        }
    }
}

#[derive(Debug)]
pub(in crate::tui) struct DreamCompleted {
    pub(in crate::tui) manual: bool,
    pub(in crate::tui) notice: Option<String>,
    pub(in crate::tui) status: Option<String>,
}

pub(in crate::tui) fn dream_usage() -> &'static str {
    "usage: /dream [status | dry-run | force | focus <topic> | apply [run_id] | discard [run_id] | history | rollback [rev]]"
}

pub(in crate::tui) fn dream_query(input: &str) -> Option<&str> {
    input
        .trim_start()
        .strip_prefix("/dream ")
        .map(str::trim_start)
}

pub(in crate::tui) fn dream_suggestions(query: &str) -> Vec<CommandSuggestion> {
    let lower = query.to_ascii_lowercase();
    if lower.contains(char::is_whitespace) {
        return Vec::new();
    }
    DREAM_SUBCOMMAND_COMPLETIONS
        .iter()
        .filter(|(name, _, _, _)| lower.is_empty() || name.starts_with(&lower))
        .map(|(name, desc, hint, apply_on_enter)| CommandSuggestion {
            invocation: format!("/dream {name}"),
            label: None,
            description: (*desc).to_owned(),
            argument_hint: hint.map(str::to_owned),
            apply_on_enter: *apply_on_enter,
        })
        .collect()
}

pub(in crate::tui) fn parse_dream_slash_command(args: &str) -> Result<DreamSlashAction, String> {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        return Ok(DreamSlashAction::Run(DreamRunRequest::default()));
    }

    let first_token = trimmed
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let rest_after_first = trimmed
        .split_once(char::is_whitespace)
        .map(|(_, rest)| rest.trim())
        .unwrap_or("");

    match first_token.as_str() {
        "status" => {
            if !rest_after_first.is_empty() {
                return Err("usage: /dream status".to_owned());
            }
            return Ok(DreamSlashAction::Status);
        }
        "history" => {
            if !rest_after_first.is_empty() {
                return Err("usage: /dream history".to_owned());
            }
            return Ok(DreamSlashAction::History);
        }
        "apply" => {
            let mut parts = rest_after_first.split_whitespace();
            let run_id = parts.next().map(str::to_owned);
            if parts.next().is_some() {
                return Err("usage: /dream apply [run_id]".to_owned());
            }
            return Ok(DreamSlashAction::Apply { run_id });
        }
        "discard" => {
            let mut parts = rest_after_first.split_whitespace();
            let run_id = parts.next().map(str::to_owned);
            if parts.next().is_some() {
                return Err("usage: /dream discard [run_id]".to_owned());
            }
            return Ok(DreamSlashAction::Discard { run_id });
        }
        "rollback" => {
            if rest_after_first.is_empty() {
                return Ok(DreamSlashAction::Rollback {
                    target_revision: None,
                });
            }
            let parts: Vec<&str> = rest_after_first.split_whitespace().collect();
            let raw_rev = match parts.as_slice() {
                [single] => *single,
                ["--to", rev] => *rev,
                _ => return Err("usage: /dream rollback [revision]".to_owned()),
            };
            let cleaned = raw_rev
                .strip_prefix("rev-")
                .or_else(|| raw_rev.strip_prefix("REV-"))
                .unwrap_or(raw_rev);
            let parsed = cleaned
                .parse::<u64>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| {
                    format!("invalid revision `{raw_rev}`; usage: /dream rollback [rev]")
                })?;
            return Ok(DreamSlashAction::Rollback {
                target_revision: Some(parsed),
            });
        }
        "help" | "-h" | "--help" => return Err(dream_usage().to_owned()),
        _ => {}
    }

    let mut force = false;
    let mut dry_run = false;
    let mut focus: Option<String> = None;
    let mut remaining = trimmed;

    while !remaining.is_empty() {
        let (tok, rest) = match remaining.split_once(char::is_whitespace) {
            Some((t, r)) => (t, r.trim_start()),
            None => (remaining, ""),
        };
        match tok.to_ascii_lowercase().as_str() {
            "force" | "--force" => {
                force = true;
                remaining = rest;
            }
            "dry-run" | "--dry-run" => {
                dry_run = true;
                remaining = rest;
            }
            "focus" | "--focus" => {
                let topic = rest.trim();
                if topic.is_empty() {
                    return Err("usage: /dream focus <topic>".to_owned());
                }
                focus = Some(topic.to_owned());
                break;
            }
            _ => {
                return Err(format!(
                    "unknown `/dream` argument `{tok}`\n{}",
                    dream_usage()
                ));
            }
        }
    }

    Ok(DreamSlashAction::Run(DreamRunRequest {
        force,
        focus,
        dry_run,
    }))
}

pub(in crate::tui) async fn execute_dream_slash_action(
    config: Config,
    action: DreamSlashAction,
    in_flight: Arc<AtomicBool>,
) -> DreamCompleted {
    let _in_flight_guard = InFlightResetGuard(in_flight);
    let now_ms = unix_now_ms();
    let agent_dir = config.agent_dir.clone();

    let res = match action {
        DreamSlashAction::Status => format_status_action(&config, now_ms).await,
        DreamSlashAction::History => format_history_action(&agent_dir, now_ms).await,
        DreamSlashAction::Apply { run_id } => {
            apply_memory_dream(&agent_dir, run_id.as_deref(), now_ms)
                .await
                .map(|r| (Some(r.message.clone()), r.message))
        }
        DreamSlashAction::Discard { run_id } => {
            discard_memory_dream(&agent_dir, run_id.as_deref(), now_ms)
                .await
                .map(|r| (Some(r.message.clone()), r.message))
        }
        DreamSlashAction::Rollback { target_revision } => {
            rollback_memory_wiki(&agent_dir, target_revision, now_ms)
                .await
                .map(|r| (Some(r.message.clone()), r.message))
        }
        DreamSlashAction::Run(req) => trigger_memory_dream(config, req, now_ms)
            .await
            .map(|rep| format_manual_dream_result(&rep)),
    };

    match res {
        Ok((notice, status)) => DreamCompleted {
            manual: true,
            notice,
            status: Some(status),
        },
        Err(err) => DreamCompleted {
            manual: true,
            notice: Some(format!("Wiki Dream error: {err}")),
            status: Some(format!("Error: {err}")),
        },
    }
}

pub(in crate::tui) async fn evaluate_coding_auto_dream_readiness(
    agent_dir: &Path,
    terminal_memory_feature_enabled: bool,
    active_session_ids: &BTreeSet<String>,
    idle_elapsed: Duration,
    now_ms: i64,
    daemon_online_override: Option<bool>,
) -> Result<Option<LocalAutoDreamLease>, String> {
    if !terminal_memory_feature_enabled {
        return Ok(None);
    }
    let daemon_online = match daemon_online_override {
        Some(v) => v,
        None => is_daemon_online(agent_dir).await,
    };
    if daemon_online {
        return Ok(None);
    }
    evaluate_local_auto_dream_readiness(agent_dir, active_session_ids, idle_elapsed, now_ms)
        .map_err(|e| e.to_string())
}

pub(in crate::tui) async fn run_background_coding_auto_dream(
    config: Config,
    active_session_ids: BTreeSet<String>,
    lease: LocalAutoDreamLease,
    in_flight: Arc<AtomicBool>,
) -> DreamCompleted {
    let _in_flight_guard = InFlightResetGuard(in_flight);
    let now_ms = unix_now_ms();
    match run_coding_auto_dream_with_lease(config, active_session_ids, lease, now_ms, unix_now_ms)
        .await
    {
        Ok(out) => {
            let report = wiki_output_to_report(out, DreamingState::default());
            DreamCompleted {
                manual: false,
                notice: format_background_dream_notice(&report),
                status: None,
            }
        }
        Err(_) => DreamCompleted {
            manual: false,
            notice: None,
            status: None,
        },
    }
}

struct InFlightResetGuard(Arc<AtomicBool>);

impl Drop for InFlightResetGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

async fn format_status_action(
    config: &Config,
    now_ms: i64,
) -> Result<(Option<String>, String), String> {
    let agent_dir = &config.agent_dir;
    let terminal_profile =
        load_memory_profile_for_terminal(agent_dir).map_err(|e| e.to_string())?;
    let feature_enabled = is_terminal_memory_feature_enabled(config);
    let (daemon_online, report) = query_memory_status(agent_dir, now_ms).await?;

    let rev_text = report
        .current_revision
        .map(|r| format!("rev-{r} ({} pages)", report.page_count))
        .unwrap_or_else(|| "uninitialized (0 pages)".to_owned());
    let pending_review = match report.pending_review_run_id.as_deref() {
        Some(id) => format!("{id} (run `/dream apply {id}` or `/dream discard {id}`)"),
        None => "none".to_owned(),
    };
    let provider_state_label = if !feature_enabled {
        "disabled — enable `features.memory`"
    } else if !terminal_profile.terminal_enabled {
        "disabled in memory.json"
    } else {
        "enabled"
    };
    let auto_dream_label = if daemon_online {
        "daemon-managed"
    } else if !feature_enabled {
        "manual only (enable `features.memory` in settings.json or `/features` for coding auto-dream)"
    } else if !terminal_profile.terminal_enabled {
        "manual only (enable `enabled: true` in memory.json for coding auto-dream)"
    } else if terminal_profile.provider != WIKI_MEMORY_PROVIDER_ID {
        "manual only (enable `provider: \"wiki\"` in memory.json for coding auto-dream)"
    } else if terminal_profile
        .wiki
        .as_ref()
        .is_some_and(|w| w.dreaming.enabled)
    {
        "coding auto-dream enabled"
    } else {
        "manual only (enable `providers.wiki.dreaming.enabled` in memory.json for coding auto-dream)"
    };

    let body = format!(
        "Wiki Memory & Dreaming Status\n\n\
         - Terminal provider: `{}` ({provider_state_label})\n\
         - Daemon: `{}` · Auto-dream: {auto_dream_label}\n\
         - Current Wiki: `{rev_text}`\n\
         - Publish mode: `{}`\n\
         - Pending inbox-notes: {}\n\
         - Unanalyzed sessions: {} (pending reduce: {})\n\
         - Pending review: {}",
        terminal_profile.provider,
        if daemon_online { "online" } else { "offline" },
        report.publish_mode,
        report.pending_inbox_notes,
        report.unanalyzed_sessions,
        report.analyzed_pending_reduce_sessions,
        pending_review,
    );
    Ok((Some(body), "Ready".to_owned()))
}

async fn format_history_action(
    agent_dir: &Path,
    now_ms: i64,
) -> Result<(Option<String>, String), String> {
    let (current_revision, revisions) = query_memory_history(agent_dir, now_ms).await?;
    if revisions.is_empty() {
        return Ok((
            Some("Wiki Revision History\n\nNo published Wiki revisions yet.".to_owned()),
            "Ready".to_owned(),
        ));
    }

    let mut out = String::from("Wiki Revision History\n\n");
    for rev in revisions.iter().take(15) {
        let marker = if current_revision == Some(rev.revision) {
            " *(current)*"
        } else {
            ""
        };
        let parent = rev
            .parent_revision
            .map(|p| format!(" ← rev-{p}"))
            .unwrap_or_default();
        let ts = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(rev.published_at_ms)
            .map(|dt| dt.format("%Y-%m-%d %H:%MZ").to_string())
            .unwrap_or_else(|| rev.published_at_ms.to_string());
        out.push_str(&format!(
            "- `rev-{}`{marker}{parent} · {} pages · run `{}` · {ts}\n",
            rev.revision, rev.page_count, rev.run_id,
        ));
    }
    Ok((Some(out.trim_end().to_owned()), "Ready".to_owned()))
}

fn format_manual_dream_result(report: &DaemonDreamReport) -> (Option<String>, String) {
    let mut lines = Vec::new();
    let status = match report.status {
        DreamOutcomeStatus::Completed => match report.published_revision {
            Some(rev) => {
                lines.push(format!(
                    "Wiki Dream Completed → `rev-{rev}` (reviewed {} session(s))",
                    report.reviewed_sessions
                ));
                format!("Wiki consolidated → rev-{rev}")
            }
            None => {
                lines.push(format!(
                    "Wiki Dream Completed (reviewed {} session(s); no Wiki changes)",
                    report.reviewed_sessions
                ));
                "Dreaming complete (no changes)".to_owned()
            }
        },
        DreamOutcomeStatus::PendingReview => {
            let run_id = report.run_id.as_deref().unwrap_or("<run_id>");
            lines.push(format!(
                "Wiki Dream Staged for Review (`{run_id}`, reviewed {} session(s))",
                report.reviewed_sessions
            ));
            lines.push(format!(
                "Run `/dream apply {run_id}` to publish or `/dream discard {run_id}` to discard."
            ));
            "Wiki Dream ready for review".to_owned()
        }
        DreamOutcomeStatus::DryRun => {
            lines.push(format!(
                "Wiki Dream Dry-Run Preview (reviewed {} session(s); live Wiki & cursors unchanged)",
                report.reviewed_sessions
            ));
            "Dreaming dry-run complete".to_owned()
        }
        DreamOutcomeStatus::SkippedNoActivity => {
            lines.push(
                "Wiki Dream Skipped: no unanalyzed sessions or pending inbox notes (use `/dream force` to run anyway)."
                    .to_owned(),
            );
            "Dreaming skipped (no new activity)".to_owned()
        }
        DreamOutcomeStatus::SkippedBudget => {
            lines.push("Wiki Dream Skipped: budget limit reached.".to_owned());
            "Dreaming skipped (budget)".to_owned()
        }
        DreamOutcomeStatus::Failed => {
            lines.push("Wiki Dream Failed.".to_owned());
            "Dreaming failed".to_owned()
        }
    };

    if let Some(summary) = report
        .summary
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        lines.push(String::new());
        lines.push(summary.to_owned());
    } else if let Some(diff) = report
        .diff_preview
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        lines.push(String::new());
        lines.push(diff.to_owned());
    }

    (Some(lines.join("\n")), status)
}

fn format_background_dream_notice(report: &DaemonDreamReport) -> Option<String> {
    match report.status {
        DreamOutcomeStatus::Completed => {
            let rev = report.published_revision?;
            let changed =
                report.added_pages.len() + report.modified_pages.len() + report.removed_pages.len();
            Some(format!(
                "Auto-Dream consolidated Wiki memory → `rev-{rev}` (reviewed {} session(s), {} page change(s); next prompt automatically uses `rev-{rev}`).",
                report.reviewed_sessions, changed
            ))
        }
        DreamOutcomeStatus::PendingReview => {
            let run_id = report.run_id.as_deref().unwrap_or("<run_id>");
            Some(format!(
                "Auto-Dream staged Wiki updates for review (`{run_id}`, reviewed {} session(s)).\nRun `/dream apply {run_id}` to publish or `/dream discard {run_id}` to discard.",
                report.reviewed_sessions
            ))
        }
        DreamOutcomeStatus::DryRun
        | DreamOutcomeStatus::SkippedNoActivity
        | DreamOutcomeStatus::SkippedBudget
        | DreamOutcomeStatus::Failed => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_plugin_memory::{
        StagingReport, StagingRunStatus, WikiMemoryConfig, WikiMemoryStore,
        atomic_write_private_file_0600, save_staging_report,
    };
    use serde_json::json;
    use std::fs;

    #[test]
    fn test_parse_dream_slash_command_variants_and_errors() {
        assert_eq!(
            parse_dream_slash_command("").unwrap(),
            DreamSlashAction::Run(DreamRunRequest::default())
        );
        assert_eq!(
            parse_dream_slash_command("status").unwrap(),
            DreamSlashAction::Status
        );
        assert_eq!(
            parse_dream_slash_command("history").unwrap(),
            DreamSlashAction::History
        );
        assert_eq!(
            parse_dream_slash_command("apply").unwrap(),
            DreamSlashAction::Apply { run_id: None }
        );
        assert_eq!(
            parse_dream_slash_command("apply dream-abc").unwrap(),
            DreamSlashAction::Apply {
                run_id: Some("dream-abc".to_owned())
            }
        );
        assert_eq!(
            parse_dream_slash_command("rollback rev-3").unwrap(),
            DreamSlashAction::Rollback {
                target_revision: Some(3)
            }
        );
        assert_eq!(
            parse_dream_slash_command("force dry-run focus Rust 并发锁").unwrap(),
            DreamSlashAction::Run(DreamRunRequest {
                force: true,
                dry_run: true,
                focus: Some("Rust 并发锁".to_owned()),
            })
        );
        assert!(parse_dream_slash_command("focus").is_err());
        assert!(parse_dream_slash_command("rollback 0").is_err());
        assert!(parse_dream_slash_command("bogus").is_err());
    }

    #[test]
    fn test_dream_suggestions_complete_subcommands() {
        let all = dream_suggestions("");
        assert_eq!(all.len(), DREAM_SUBCOMMAND_COMPLETIONS.len());
        let filtered = dream_suggestions("dr");
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].invocation, "/dream dry-run");
    }

    #[tokio::test]
    async fn test_coding_auto_dream_defers_when_daemon_online() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        fs::create_dir_all(agent_dir.join("sessions/proj")).unwrap();
        fs::write(
            agent_dir.join("memory.json"),
            json!({
                "version": 1,
                "enabled": true,
                "provider": "wiki",
                "providers": { "wiki": { "dreaming": { "enabled": true, "minSessions": 1, "minIdleMs": 100 } } }
            })
            .to_string(),
        )
        .unwrap();
        fs::write(
            agent_dir.join("sessions/proj/s1.jsonl"),
            format!(
                "{}\n{}\n",
                json!({"type":"session","version":4,"id":"s1","timestamp":"2025-06-21T00:00:00Z","cwd":&root}),
                json!({"type":"message","id":"m1","timestamp":"2025-06-21T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":"fact"}]}})
            ),
        )
        .unwrap();

        assert!(
            evaluate_coding_auto_dream_readiness(
                &agent_dir,
                true,
                &BTreeSet::new(),
                Duration::from_secs(10),
                1_750_000_000_000,
                Some(true),
            )
            .await
            .unwrap()
            .is_none()
        );
        assert!(
            evaluate_coding_auto_dream_readiness(
                &agent_dir,
                true,
                &BTreeSet::new(),
                Duration::from_secs(10),
                1_750_000_000_000,
                Some(false),
            )
            .await
            .unwrap()
            .is_some()
        );
    }

    #[tokio::test]
    async fn test_coding_auto_dream_requires_terminal_memory_feature_enabled() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        fs::create_dir_all(agent_dir.join("sessions/proj")).unwrap();
        // No `memory.json` on disk -> defaults to `"wiki"` (`minSessions = 3`).
        for sid in ["s1", "s2", "s3"] {
            fs::write(
                agent_dir.join(format!("sessions/proj/{sid}.jsonl")),
                format!(
                    "{}\n{}\n",
                    json!({"type":"session","version":4,"id":sid,"timestamp":"2025-06-21T00:00:00Z","cwd":&root}),
                    json!({"type":"message","id":"m1","timestamp":"2025-06-21T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":"fact"}]}})
                ),
            )
            .unwrap();
        }

        // `features.memory == false` MUST skip background Auto-Dream even though default provider is `"wiki"`.
        assert!(
            evaluate_coding_auto_dream_readiness(
                &agent_dir,
                false,
                &BTreeSet::new(),
                Duration::from_secs(600),
                1_750_000_000_000,
                Some(false),
            )
            .await
            .unwrap()
            .is_none()
        );
        // Once `features.memory == true`, default `"wiki"` passes all Three Gates with zero `memory.json`.
        assert!(
            evaluate_coding_auto_dream_readiness(
                &agent_dir,
                true,
                &BTreeSet::new(),
                Duration::from_secs(600),
                1_750_000_000_000,
                Some(false),
            )
            .await
            .unwrap()
            .is_some()
        );
    }

    #[tokio::test]
    async fn test_execute_dream_slash_action_offline_status_apply_history() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        fs::create_dir_all(&agent_dir).unwrap();

        // 0. Default (no `memory.json`, no `settings.json`): provider is `wiki`, gated by `features.memory`.
        let config = Config::new(root.clone(), agent_dir.clone());
        let flag = Arc::new(AtomicBool::new(true));
        let default_status =
            execute_dream_slash_action(config.clone(), DreamSlashAction::Status, flag).await;
        let default_text = default_status.notice.as_deref().unwrap_or("");
        assert!(
            default_text
                .contains("Terminal provider: `wiki` (disabled — enable `features.memory`)"),
            "unexpected status: {default_text}"
        );
        assert!(
            default_text.contains(
                "manual only (enable `features.memory` in settings.json or `/features` for coding auto-dream)"
            ),
            "unexpected status: {default_text}"
        );

        // Enabling `features.memory: true` in `settings.json` enables coding auto-dream with zero `memory.json`.
        fs::write(
            agent_dir.join("settings.json"),
            json!({ "features": { "memory": true } }).to_string(),
        )
        .unwrap();
        let flag = Arc::new(AtomicBool::new(true));
        let enabled_status =
            execute_dream_slash_action(config.clone(), DreamSlashAction::Status, flag).await;
        let enabled_text = enabled_status.notice.as_deref().unwrap_or("");
        assert!(
            enabled_text.contains("Terminal provider: `wiki` (enabled)"),
            "unexpected status: {enabled_text}"
        );
        assert!(
            enabled_text.contains("coding auto-dream enabled"),
            "unexpected status: {enabled_text}"
        );

        fs::write(
            agent_dir.join("memory.json"),
            json!({
                "version": 1,
                "enabled": true,
                "provider": "wiki",
                "providers": { "wiki": { "dreaming": { "publishMode": "review", "minSessions": 1 } } }
            })
            .to_string(),
        )
        .unwrap();

        let cfg = WikiMemoryConfig::default_for_agent_dir(&agent_dir).unwrap();
        let store = WikiMemoryStore::open(cfg).unwrap();
        let (base1, ws1, snap1) = store.prepare_staging_workspace("tui-run-1").unwrap();
        atomic_write_private_file_0600(&ws1.join("pages/tui.md"), b"# TUI\nDream command.\n")
            .unwrap();
        atomic_write_private_file_0600(
            &ws1.join("index.md"),
            b"# Memory Wiki Index\n- [TUI](pages/tui.md)\n",
        )
        .unwrap();
        save_staging_report(
            store.store_dir(),
            &StagingReport {
                run_id: "tui-run-1".to_owned(),
                base_revision: base1,
                published_revision: None,
                focus: None,
                status: StagingRunStatus::PendingReview,
                summary_markdown: Some("TUI staged".to_owned()),
                diff_markdown: None,
                added_pages: vec!["pages/tui.md".to_owned()],
                modified_pages: Vec::new(),
                removed_pages: Vec::new(),
                analyzed_sessions: Vec::new(),
                pre_run_committed_offsets: std::collections::BTreeMap::new(),
                inbox_snapshot: snap1,
                created_at_ms: 1_000,
                resolved_at_ms: None,
                error: None,
            },
        )
        .unwrap();

        let config = Config::new(root.clone(), agent_dir.clone());
        let flag = Arc::new(AtomicBool::new(true));
        let status_done =
            execute_dream_slash_action(config.clone(), DreamSlashAction::Status, Arc::clone(&flag))
                .await;
        assert!(!flag.load(Ordering::Acquire));
        assert!(
            status_done
                .notice
                .as_deref()
                .unwrap_or("")
                .contains("tui-run-1")
        );

        let flag = Arc::new(AtomicBool::new(true));
        let apply_done = execute_dream_slash_action(
            config.clone(),
            DreamSlashAction::Apply { run_id: None },
            Arc::clone(&flag),
        )
        .await;
        assert!(apply_done.notice.as_deref().unwrap_or("").contains("rev-1"));
        assert_eq!(store.current_revision().unwrap().unwrap().revision, 1);

        let flag = Arc::new(AtomicBool::new(true));
        let hist_done = execute_dream_slash_action(config, DreamSlashAction::History, flag).await;
        assert!(hist_done.notice.as_deref().unwrap_or("").contains("rev-1"));
    }

    #[tokio::test]
    async fn test_status_action_stays_lock_free_and_distinguishes_disabled_memory_and_dreaming_hints()
     {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        let project_dir = root.join("project");
        fs::create_dir_all(&agent_dir).unwrap();
        fs::create_dir_all(project_dir.join(".pi")).unwrap();
        fs::write(
            project_dir.join(".pi/settings.json"),
            json!({ "features": { "memory": true } }).to_string(),
        )
        .unwrap();

        // 1. Read-only `/dream status` on an untrusted project with `.pi/settings.json` must NOT
        //    create `trust.json.lock` as a side effect.
        let mut config = Config::new(project_dir.clone(), agent_dir.clone());
        let flag = Arc::new(AtomicBool::new(true));
        let untrusted_done =
            execute_dream_slash_action(config.clone(), DreamSlashAction::Status, flag).await;
        assert!(
            !agent_dir.join("trust.json.lock").exists(),
            "read-only status check must not create trust.json.lock"
        );
        assert!(
            untrusted_done
                .notice
                .as_deref()
                .unwrap_or("")
                .contains("disabled — enable `features.memory`")
        );

        // 2. With `features.memory: true` (via session trust override) and `memory.json` `enabled: false`,
        //    status must point to `enabled: true` rather than telling the user to set `provider: "wiki"`.
        config.trust_override = Some(true);
        fs::write(
            agent_dir.join("memory.json"),
            json!({ "version": 1, "enabled": false }).to_string(),
        )
        .unwrap();
        let flag = Arc::new(AtomicBool::new(true));
        let mem_disabled =
            execute_dream_slash_action(config.clone(), DreamSlashAction::Status, flag).await;
        let mem_disabled_text = mem_disabled.notice.as_deref().unwrap_or("");
        assert!(
            mem_disabled_text.contains(
                "manual only (enable `enabled: true` in memory.json for coding auto-dream)"
            ),
            "unexpected status: {mem_disabled_text}"
        );

        // 3. With `enabled: true`, `provider: "wiki"`, and `dreaming.enabled: false`, status must
        //    point to `providers.wiki.dreaming.enabled`.
        fs::write(
            agent_dir.join("memory.json"),
            json!({
                "version": 1,
                "enabled": true,
                "provider": "wiki",
                "providers": { "wiki": { "dreaming": { "enabled": false } } }
            })
            .to_string(),
        )
        .unwrap();
        let flag = Arc::new(AtomicBool::new(true));
        let dream_disabled =
            execute_dream_slash_action(config, DreamSlashAction::Status, flag).await;
        let dream_disabled_text = dream_disabled.notice.as_deref().unwrap_or("");
        assert!(
            dream_disabled_text.contains(
                "manual only (enable `providers.wiki.dreaming.enabled` in memory.json for coding auto-dream)"
            ),
            "unexpected status: {dream_disabled_text}"
        );
    }
}
