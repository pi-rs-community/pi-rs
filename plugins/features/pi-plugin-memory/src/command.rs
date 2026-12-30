//! Domain-neutral `/dream` slash command parser, completions, formatters, and [`pi_plugin::Command`].

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use pi_plugin::{
    Command, CommandContext, CommandError, CommandOutcome, CommandSpec, NoticeLevel, UiCompletion,
};
use serde_json::Value;

use crate::WikiMemoryError;
use crate::dream_ops::{DreamRunRequest, WikiDreamOutcomeStatus, WikiDreamRunOutput};
use crate::dreaming::{DreamExecutionHint, DreamService, DreamStatusSnapshot};
use crate::store::RevisionManifest;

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

/// Parsed `/dream` slash command action shared across `WikiMemoryPlugin` and external frontends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DreamCommandAction {
    Run(DreamRunRequest),
    Status,
    Apply { run_id: Option<String> },
    Discard { run_id: Option<String> },
    History,
    Rollback { target_revision: Option<u64> },
}

pub fn dream_command_usage() -> &'static str {
    "usage: /dream [status | dry-run | force | focus <topic> | apply [run_id] | discard [run_id] | history | rollback [rev]]"
}

pub fn parse_dream_command(args: &str) -> Result<DreamCommandAction, String> {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        return Ok(DreamCommandAction::Run(DreamRunRequest::default()));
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
            return Ok(DreamCommandAction::Status);
        }
        "history" => {
            if !rest_after_first.is_empty() {
                return Err("usage: /dream history".to_owned());
            }
            return Ok(DreamCommandAction::History);
        }
        "apply" => {
            let mut parts = rest_after_first.split_whitespace();
            let run_id = parts.next().map(str::to_owned);
            if parts.next().is_some() {
                return Err("usage: /dream apply [run_id]".to_owned());
            }
            return Ok(DreamCommandAction::Apply { run_id });
        }
        "discard" => {
            let mut parts = rest_after_first.split_whitespace();
            let run_id = parts.next().map(str::to_owned);
            if parts.next().is_some() {
                return Err("usage: /dream discard [run_id]".to_owned());
            }
            return Ok(DreamCommandAction::Discard { run_id });
        }
        "rollback" => {
            if rest_after_first.is_empty() {
                return Ok(DreamCommandAction::Rollback {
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
            return Ok(DreamCommandAction::Rollback {
                target_revision: Some(parsed),
            });
        }
        "help" | "-h" | "--help" => return Err(dream_command_usage().to_owned()),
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
                    dream_command_usage()
                ));
            }
        }
    }

    Ok(DreamCommandAction::Run(DreamRunRequest {
        force,
        focus,
        dry_run,
    }))
}

pub fn dream_command_completions() -> Vec<UiCompletion> {
    DREAM_SUBCOMMAND_COMPLETIONS
        .iter()
        .map(|(name, desc, hint, apply_on_enter)| {
            let value = if *apply_on_enter {
                (*name).to_string()
            } else {
                format!("{name} ")
            };
            let label = match hint {
                Some(h) => format!("{name} {h}"),
                None => (*name).to_string(),
            };
            UiCompletion {
                value,
                label,
                description: Some((*desc).to_string()),
            }
        })
        .collect()
}

pub fn format_dream_status(
    snapshot: &DreamStatusSnapshot,
    auto_dream_active: bool,
    dreaming_enabled: bool,
) -> String {
    let store = &snapshot.store;
    let rev_text = store
        .current_revision
        .map(|r| format!("rev-{r} ({} pages)", store.page_count))
        .unwrap_or_else(|| "uninitialized (0 pages)".to_owned());
    let pending_review = match store.pending_review_run_id.as_deref() {
        Some(id) => format!("{id} (run `/dream apply {id}` or `/dream discard {id}`)"),
        None => "none".to_owned(),
    };
    let auto_label = if auto_dream_active && dreaming_enabled {
        "enabled"
    } else if !dreaming_enabled {
        "disabled in memory.json"
    } else {
        "manual only"
    };
    format!(
        "Wiki Memory & Dreaming Status\n\n\
         - Auto-dream: {auto_label}\n\
         - Current Wiki: `{rev_text}`\n\
         - Publish mode: `{}`\n\
         - Last status: `{}`\n\
         - Pending inbox-notes: {}\n\
         - Unanalyzed sessions: {} (pending reduce: {})\n\
         - Pending review: {}",
        store.publish_mode.as_str(),
        snapshot.state.last_status,
        store.pending_inbox_notes,
        store.unanalyzed_sessions,
        store.analyzed_pending_reduce_sessions,
        pending_review,
    )
}

pub fn format_dream_history(
    current_revision: Option<u64>,
    revisions: &[RevisionManifest],
) -> String {
    if revisions.is_empty() {
        return "Wiki Revision History\n\nNo published Wiki revisions yet.".to_owned();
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
        let ts = jiff::Timestamp::from_millisecond(rev.published_at_ms)
            .ok()
            .map(|ts| {
                ts.to_zoned_datetime(jiff::tz::TimeZone::UTC)
                    .strftime("%Y-%m-%d %H:%MZ")
                    .to_string()
            })
            .unwrap_or_else(|| rev.published_at_ms.to_string());
        out.push_str(&format!(
            "- `rev-{}`{marker}{parent} · {} pages · run `{}` · {ts}\n",
            rev.revision, rev.page_count, rev.run_id,
        ));
    }
    out.trim_end().to_owned()
}

pub fn format_dream_run_result(output: &WikiDreamRunOutput) -> String {
    let mut lines = Vec::new();
    match output.status {
        WikiDreamOutcomeStatus::Completed => match output.published_revision {
            Some(rev) => lines.push(format!(
                "Wiki Dream Completed → `rev-{rev}` (reviewed {} session(s))",
                output.reviewed_sessions
            )),
            None => lines.push(format!(
                "Wiki Dream Completed (reviewed {} session(s); no Wiki changes)",
                output.reviewed_sessions
            )),
        },
        WikiDreamOutcomeStatus::PendingReview => {
            let run_id = output.run_id.as_deref().unwrap_or("<run_id>");
            lines.push(format!(
                "Wiki Dream Staged for Review (`{run_id}`, reviewed {} session(s))",
                output.reviewed_sessions
            ));
            lines.push(format!(
                "Run `/dream apply {run_id}` to publish or `/dream discard {run_id}` to discard."
            ));
        }
        WikiDreamOutcomeStatus::DryRun => {
            lines.push(format!(
                "Wiki Dream Dry-Run Preview (reviewed {} session(s); live Wiki & cursors unchanged)",
                output.reviewed_sessions
            ));
        }
        WikiDreamOutcomeStatus::SkippedNoActivity => {
            lines.push(
                "Wiki Dream Skipped: no unanalyzed sessions or pending inbox notes (use `/dream force` to run anyway)."
                    .to_owned(),
            );
        }
        WikiDreamOutcomeStatus::SkippedBudget => {
            lines.push("Wiki Dream Skipped: budget limit reached.".to_owned());
        }
        WikiDreamOutcomeStatus::Failed => {
            lines.push("Wiki Dream Failed.".to_owned());
        }
    }

    if let Some(summary) = output
        .summary
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        lines.push(String::new());
        lines.push(summary.to_owned());
    } else if let Some(diff) = output
        .diff_preview
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        lines.push(String::new());
        lines.push(diff.to_owned());
    }

    lines.join("\n")
}

pub fn format_auto_dream_notice(output: &WikiDreamRunOutput) -> Option<String> {
    match output.status {
        WikiDreamOutcomeStatus::Completed => {
            let rev = output.published_revision?;
            let changed =
                output.added_pages.len() + output.modified_pages.len() + output.removed_pages.len();
            Some(format!(
                "Auto-Dream consolidated Wiki memory → `rev-{rev}` (reviewed {} session(s), {} page change(s); next prompt automatically uses `rev-{rev}`).",
                output.reviewed_sessions, changed
            ))
        }
        WikiDreamOutcomeStatus::PendingReview => {
            let run_id = output.run_id.as_deref().unwrap_or("<run_id>");
            Some(format!(
                "Auto-Dream staged Wiki updates for review (`{run_id}`, reviewed {} session(s)).\nRun `/dream apply {run_id}` to publish or `/dream discard {run_id}` to discard.",
                output.reviewed_sessions
            ))
        }
        WikiDreamOutcomeStatus::DryRun
        | WikiDreamOutcomeStatus::SkippedNoActivity
        | WikiDreamOutcomeStatus::SkippedBudget
        | WikiDreamOutcomeStatus::Failed => None,
    }
}

pub(crate) fn extract_execution_hint_from_env(
    env: &pi_core::Environment,
    model: Option<pi_core::ModelSpec>,
) -> DreamExecutionHint {
    let cwd = env
        .metadata::<Value>("pi-rs.workspace")
        .ok()
        .flatten()
        .and_then(|ws| {
            ws.get("executionDir")
                .or_else(|| ws.get("cwd"))
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
        })
        .or_else(|| {
            env.metadata::<String>("cwd")
                .ok()
                .flatten()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
        });
    let workspace_preset = env
        .metadata::<String>("pi-rs.workspace-preset")
        .ok()
        .flatten()
        .filter(|s| !s.trim().is_empty());
    let project_trusted = env.metadata::<bool>("pi-rs.project-trusted").ok().flatten();
    let (active_provider, active_model) = match model {
        Some(spec) => (
            (!spec.provider.as_str().is_empty()).then(|| spec.provider.to_string()),
            (!spec.id.as_str().is_empty()).then(|| spec.id.to_string()),
        ),
        None => (None, None),
    };
    DreamExecutionHint {
        cwd,
        workspace_preset,
        project_trusted,
        active_provider,
        active_model,
    }
}

/// First-party `/dream` slash command registered by [`crate::WikiMemoryPlugin`].
pub struct DreamCommand {
    service: Arc<DreamService>,
    auto_dream_enabled: bool,
    on_wiki_changed: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl DreamCommand {
    pub fn new(service: Arc<DreamService>, auto_dream_enabled: bool) -> Self {
        Self {
            service,
            auto_dream_enabled,
            on_wiki_changed: None,
        }
    }

    pub fn with_on_wiki_changed(mut self, callback: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.on_wiki_changed = Some(callback);
        self
    }

    fn notify_wiki_changed(&self) {
        if let Some(callback) = &self.on_wiki_changed {
            callback();
        }
    }
}

#[async_trait]
impl Command for DreamCommand {
    fn spec(&self) -> CommandSpec {
        CommandSpec {
            name: "dream".to_string(),
            description: "inspect or run Wiki memory Dreaming".to_string(),
            argument_hint: Some(
                "[status|dry-run|force|focus|apply|discard|history|rollback]".to_string(),
            ),
        }
    }

    async fn execute(
        &self,
        context: CommandContext,
        arguments: String,
    ) -> Result<CommandOutcome, CommandError> {
        let action = parse_dream_command(&arguments).map_err(CommandError::InvalidArguments)?;
        let now_ms = pi_core::time::unix_timestamp_ms();
        let mut active_extra = BTreeSet::new();
        if let Ok(sid) = context.session.id()
            && !sid.trim().is_empty()
        {
            active_extra.insert(sid);
        }

        match action {
            DreamCommandAction::Status => match self.service.status(&active_extra) {
                Ok(snap) => {
                    let store = self.service.current_store();
                    let dreaming_enabled = self.service.current_dreaming_config(&store).enabled;
                    let text =
                        format_dream_status(&snap, self.auto_dream_enabled, dreaming_enabled);
                    let _ = context.ui.notify(NoticeLevel::Info, text);
                }
                Err(err) => {
                    let _ = context
                        .ui
                        .notify(NoticeLevel::Warning, format!("Wiki Dream error: {err}"));
                }
            },
            DreamCommandAction::History => match self.service.history() {
                Ok((current, revs)) => {
                    let text = format_dream_history(current, &revs);
                    let _ = context.ui.notify(NoticeLevel::Info, text);
                }
                Err(err) => {
                    let _ = context
                        .ui
                        .notify(NoticeLevel::Warning, format!("Wiki Dream error: {err}"));
                }
            },
            DreamCommandAction::Apply { run_id } => {
                match self.service.apply(run_id.as_deref(), now_ms).await {
                    Ok(res) => {
                        self.notify_wiki_changed();
                        let _ = context.ui.notify(NoticeLevel::Info, res.message);
                    }
                    Err(err) => {
                        let _ = context
                            .ui
                            .notify(NoticeLevel::Warning, format!("Wiki Dream error: {err}"));
                    }
                }
            }
            DreamCommandAction::Discard { run_id } => {
                match self.service.discard(run_id.as_deref(), now_ms).await {
                    Ok(res) => {
                        let _ = context.ui.notify(NoticeLevel::Info, res.message);
                    }
                    Err(err) => {
                        let _ = context
                            .ui
                            .notify(NoticeLevel::Warning, format!("Wiki Dream error: {err}"));
                    }
                }
            }
            DreamCommandAction::Rollback { target_revision } => {
                match self.service.rollback(target_revision, now_ms).await {
                    Ok(res) => {
                        self.notify_wiki_changed();
                        let _ = context.ui.notify(NoticeLevel::Info, res.message);
                    }
                    Err(err) => {
                        let _ = context
                            .ui
                            .notify(NoticeLevel::Warning, format!("Wiki Dream error: {err}"));
                    }
                }
            }
            DreamCommandAction::Run(req) => {
                let model = context.models.current().ok().flatten();
                let hint = extract_execution_hint_from_env(context.env(), model);
                match self
                    .service
                    .run(req, &hint, &active_extra, false, now_ms)
                    .await
                {
                    Ok(outcome) => {
                        self.notify_wiki_changed();
                        let text = format_dream_run_result(&outcome.output);
                        let _ = context.ui.notify(NoticeLevel::Info, text);
                    }
                    Err(WikiMemoryError::AlreadyRunning) => {
                        let _ = context
                            .ui
                            .notify(NoticeLevel::Warning, "Dreaming is already in progress");
                    }
                    Err(err) => {
                        let _ = context
                            .ui
                            .notify(NoticeLevel::Warning, format!("Wiki Dream error: {err}"));
                    }
                }
            }
        }

        Ok(CommandOutcome::Handled)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use pi_session::{Session, SessionGenerationOverlay};

    use super::*;
    use crate::config::WikiMemoryConfig;
    use crate::cursors::{StagingReport, StagingRunStatus, save_staging_report};
    use crate::dreaming::{DreamSessionHost, StaticDreamHostFactory};
    use crate::fs_guard::atomic_write_private_file_0600;
    use crate::store::WikiMemoryStore;

    struct NoopHost;

    #[async_trait]
    impl DreamSessionHost for NoopHost {
        async fn create_ephemeral_session(
            &self,
            _overlay: SessionGenerationOverlay,
            _workspace_dir: &Path,
        ) -> Result<Session, WikiMemoryError> {
            Err(WikiMemoryError::InvalidConfig("noop".to_owned()))
        }

        async fn close_session(&self, _session: &Session) {}

        async fn apply_optional_model(
            &self,
            _session: &Session,
            _configured_model: &str,
            _role_label: &str,
        ) {
        }
    }

    #[test]
    fn test_parse_dream_command_variants_and_errors() {
        assert_eq!(
            parse_dream_command("").unwrap(),
            DreamCommandAction::Run(DreamRunRequest::default())
        );
        assert_eq!(
            parse_dream_command("status").unwrap(),
            DreamCommandAction::Status
        );
        assert_eq!(
            parse_dream_command("history").unwrap(),
            DreamCommandAction::History
        );
        assert_eq!(
            parse_dream_command("apply").unwrap(),
            DreamCommandAction::Apply { run_id: None }
        );
        assert_eq!(
            parse_dream_command("apply dream-abc").unwrap(),
            DreamCommandAction::Apply {
                run_id: Some("dream-abc".to_owned())
            }
        );
        assert_eq!(
            parse_dream_command("rollback rev-3").unwrap(),
            DreamCommandAction::Rollback {
                target_revision: Some(3)
            }
        );
        assert_eq!(
            parse_dream_command("force dry-run focus Rust 并发锁").unwrap(),
            DreamCommandAction::Run(DreamRunRequest {
                force: true,
                dry_run: true,
                focus: Some("Rust 并发锁".to_owned()),
            })
        );
        assert!(parse_dream_command("focus").is_err());
        assert!(parse_dream_command("rollback 0").is_err());
        assert!(parse_dream_command("bogus").is_err());
    }

    #[test]
    fn test_dream_command_completions_filter() {
        let completions = pi_plugin::CommandCompletions {
            name: "dream".to_string(),
            items: dream_command_completions(),
        };
        assert_eq!(completions.items.len(), DREAM_SUBCOMMAND_COMPLETIONS.len());
        let filtered = completions.matching("dr");
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].value, "dry-run");
    }

    #[tokio::test]
    async fn test_dream_service_status_apply_history_and_rollback_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = WikiMemoryConfig::default_for_agent_dir(dir.path()).unwrap();
        let store = Arc::new(WikiMemoryStore::open(cfg).unwrap());
        let service = Arc::new(DreamService::new(
            dir.path(),
            Arc::clone(&store),
            Arc::new(StaticDreamHostFactory(Arc::new(NoopHost))),
        ));

        let (base1, ws1, snap1) = store.prepare_staging_workspace("run-1").unwrap();
        atomic_write_private_file_0600(&ws1.join("pages/note.md"), b"# Note\nHello.\n").unwrap();
        atomic_write_private_file_0600(
            &ws1.join("index.md"),
            b"# Wiki Index\n- [Note](pages/note.md)\n",
        )
        .unwrap();
        save_staging_report(
            store.store_dir(),
            &StagingReport {
                run_id: "run-1".to_owned(),
                base_revision: base1,
                published_revision: None,
                focus: None,
                status: StagingRunStatus::PendingReview,
                summary_markdown: Some("Staged update".to_owned()),
                diff_markdown: None,
                added_pages: vec!["pages/note.md".to_owned()],
                modified_pages: Vec::new(),
                removed_pages: Vec::new(),
                analyzed_sessions: Vec::new(),
                pre_run_committed_offsets: BTreeMap::new(),
                inbox_snapshot: snap1,
                created_at_ms: 1_000,
                resolved_at_ms: None,
                error: None,
            },
        )
        .unwrap();

        let status = service.status(&BTreeSet::new()).unwrap();
        let formatted_status = format_dream_status(&status, true, true);
        assert!(formatted_status.contains("run-1"));
        assert!(formatted_status.contains("Auto-dream: enabled"));

        let applied = service.apply(None, 2_000).await.unwrap();
        assert_eq!(applied.revision, Some(1));
        assert_eq!(store.current_revision().unwrap().unwrap().revision, 1);

        let (current, revs) = service.history().unwrap();
        let formatted_history = format_dream_history(current, &revs);
        assert!(formatted_history.contains("rev-1"));
        assert!(formatted_history.contains("*(current)*"));
    }
}
