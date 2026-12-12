use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::path::Path;

use pi_daemon::{
    DaemonDreamActionReport, DaemonDreamReport, DaemonDreamStatusReport, DaemonError,
    DaemonIpcClient, DaemonWikiRevisionSummary, DreamOutcomeStatus, DreamRunRequest, DreamingState,
    apply_staging_run_in_store, build_wiki_status_snapshot, discard_staging_run_in_store,
    rollback_wiki_in_store, run_offline_wiki_dream,
};
use pi_plugin_memory_wiki::{
    WikiMemoryStore, load_memory_profile_for_terminal, load_wiki_config_for_daemon,
};
use serde_json::json;

use crate::cli::{Cli, MemoryCommand, resolve_app_config};

use super::daemon::{format_ipc_error, resolve_agent_dir_only};

pub(crate) async fn run_memory(cli: &Cli, command: &MemoryCommand) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    match command {
        MemoryCommand::Status { json } => run_memory_status(&agent_dir, *json).await,
        MemoryCommand::Dream {
            force,
            focus,
            dry_run,
            json,
        } => run_memory_dream(cli, &agent_dir, *force, focus.as_deref(), *dry_run, *json).await,
        MemoryCommand::Apply { run_id, json } => run_memory_apply(&agent_dir, run_id, *json).await,
        MemoryCommand::Discard { run_id, json } => {
            run_memory_discard(&agent_dir, run_id, *json).await
        }
        MemoryCommand::History { json } => run_memory_history(&agent_dir, *json).await,
        MemoryCommand::Rollback {
            target_revision,
            json,
        } => run_memory_rollback(&agent_dir, *target_revision, *json).await,
    }
}

fn is_daemon_offline_error(err: &DaemonError) -> bool {
    match err {
        DaemonError::Io(io_err) => matches!(
            io_err.kind(),
            ErrorKind::NotFound | ErrorKind::ConnectionRefused | ErrorKind::ConnectionReset
        ),
        _ => false,
    }
}

fn open_local_wiki_store(agent_dir: &Path, now_ms: i64) -> Result<WikiMemoryStore, String> {
    let wiki_cfg = load_wiki_config_for_daemon(agent_dir, None).map_err(|e| e.to_string())?;
    let store = WikiMemoryStore::open(wiki_cfg).map_err(|e| e.to_string())?;
    let legacy_home = agent_dir.join("daemon").join("home");
    let _ = store.migrate_legacy_daemon_home_if_needed(&legacy_home, now_ms);
    Ok(store)
}

async fn run_memory_status(agent_dir: &Path, json_output: bool) -> Result<i32, String> {
    let terminal_profile =
        load_memory_profile_for_terminal(agent_dir).map_err(|e| e.to_string())?;
    let now_ms = unix_now_ms();
    let client = DaemonIpcClient::for_agent_dir(agent_dir);

    let (daemon_online, status): (bool, DaemonDreamStatusReport) = if client.socket_path().exists()
    {
        match client.dream_status().await {
            Ok(report) => (true, report),
            Err(err) if is_daemon_offline_error(&err) => {
                (false, compute_offline_status(agent_dir, now_ms)?)
            }
            Err(err) => return Err(format_ipc_error(agent_dir, err)),
        }
    } else {
        (false, compute_offline_status(agent_dir, now_ms)?)
    };

    if json_output {
        let payload = json!({
            "terminalEnabled": terminal_profile.terminal_enabled,
            "terminalProvider": terminal_profile.provider,
            "daemonOnline": daemon_online,
            "currentRevision": status.current_revision,
            "pageCount": status.page_count,
            "pendingInboxNotes": status.pending_inbox_notes,
            "pendingReviewRunId": status.pending_review_run_id,
            "pendingReviewSummary": status.pending_review_summary,
            "unanalyzedSessions": status.unanalyzed_sessions,
            "analyzedPendingReduceSessions": status.analyzed_pending_reduce_sessions,
            "publishMode": status.publish_mode,
            "dreaming": status.dreaming,
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Memory provider (terminal): {} ({})",
            terminal_profile.provider,
            if terminal_profile.terminal_enabled {
                "enabled"
            } else {
                "disabled"
            }
        );
        println!(
            "Daemon status:              {}",
            if daemon_online { "online" } else { "offline" }
        );
        print_daemon_dream_status_human(&status);
    }
    Ok(0)
}

fn compute_offline_status(
    agent_dir: &Path,
    now_ms: i64,
) -> Result<DaemonDreamStatusReport, String> {
    let store = open_local_wiki_store(agent_dir, now_ms)?;
    let snap = build_wiki_status_snapshot(
        agent_dir,
        &store,
        &BTreeSet::new(),
        DreamingState::default(),
    )
    .map_err(|e| e.to_string())?;
    Ok(DaemonDreamStatusReport {
        current_revision: snap.current_revision,
        page_count: snap.page_count,
        pending_inbox_notes: snap.pending_inbox_notes,
        pending_review_run_id: snap.pending_review_run_id,
        pending_review_summary: snap.pending_review_summary,
        unanalyzed_sessions: snap.unanalyzed_sessions,
        analyzed_pending_reduce_sessions: snap.analyzed_pending_reduce_sessions,
        publish_mode: snap.publish_mode.as_str().to_owned(),
        dreaming: snap.dreaming_state,
    })
}

async fn run_memory_dream(
    cli: &Cli,
    agent_dir: &Path,
    force: bool,
    focus: Option<&str>,
    dry_run: bool,
    json_output: bool,
) -> Result<i32, String> {
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    let report = if client.socket_path().exists() {
        match client
            .trigger_dream_with_options(force, focus.map(str::to_owned), dry_run)
            .await
        {
            Ok(rep) => rep,
            Err(err) if is_daemon_offline_error(&err) => {
                run_offline_dream_cli(cli, force, focus, dry_run).await?
            }
            Err(err) => return Err(format_ipc_error(agent_dir, err)),
        }
    } else {
        run_offline_dream_cli(cli, force, focus, dry_run).await?
    };

    print_dream_report(&report, json_output, "pi memory")?;
    Ok(if report.status == DreamOutcomeStatus::Failed {
        1
    } else {
        0
    })
}

async fn run_offline_dream_cli(
    cli: &Cli,
    force: bool,
    focus: Option<&str>,
    dry_run: bool,
) -> Result<DaemonDreamReport, String> {
    let config = resolve_app_config(cli)?;
    let now_ms = unix_now_ms();
    run_offline_wiki_dream(
        config,
        DreamRunRequest {
            force,
            focus: focus.map(str::to_owned),
            dry_run,
        },
        now_ms,
    )
    .await
    .map_err(|e| e.to_string())
}

async fn run_memory_apply(
    agent_dir: &Path,
    run_id: &str,
    json_output: bool,
) -> Result<i32, String> {
    let now_ms = unix_now_ms();
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    let res = if client.socket_path().exists() {
        match client.dream_apply(run_id).await {
            Ok(rep) => rep,
            Err(err) if is_daemon_offline_error(&err) => {
                let store = open_local_wiki_store(agent_dir, now_ms)?;
                let action = apply_staging_run_in_store(&store, run_id, now_ms)
                    .map_err(|e| e.to_string())?;
                DaemonDreamActionReport {
                    action: action.action,
                    run_id: action.run_id,
                    revision: action.revision,
                    message: action.message,
                }
            }
            Err(err) => return Err(format_ipc_error(agent_dir, err)),
        }
    } else {
        let store = open_local_wiki_store(agent_dir, now_ms)?;
        let action =
            apply_staging_run_in_store(&store, run_id, now_ms).map_err(|e| e.to_string())?;
        DaemonDreamActionReport {
            action: action.action,
            run_id: action.run_id,
            revision: action.revision,
            message: action.message,
        }
    };
    print_dream_action(&res, json_output)?;
    Ok(0)
}

async fn run_memory_discard(
    agent_dir: &Path,
    run_id: &str,
    json_output: bool,
) -> Result<i32, String> {
    let now_ms = unix_now_ms();
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    let res = if client.socket_path().exists() {
        match client.dream_discard(run_id).await {
            Ok(rep) => rep,
            Err(err) if is_daemon_offline_error(&err) => {
                let store = open_local_wiki_store(agent_dir, now_ms)?;
                let action = discard_staging_run_in_store(&store, run_id, now_ms)
                    .map_err(|e| e.to_string())?;
                DaemonDreamActionReport {
                    action: action.action,
                    run_id: action.run_id,
                    revision: action.revision,
                    message: action.message,
                }
            }
            Err(err) => return Err(format_ipc_error(agent_dir, err)),
        }
    } else {
        let store = open_local_wiki_store(agent_dir, now_ms)?;
        let action =
            discard_staging_run_in_store(&store, run_id, now_ms).map_err(|e| e.to_string())?;
        DaemonDreamActionReport {
            action: action.action,
            run_id: action.run_id,
            revision: action.revision,
            message: action.message,
        }
    };
    print_dream_action(&res, json_output)?;
    Ok(0)
}

async fn run_memory_history(agent_dir: &Path, json_output: bool) -> Result<i32, String> {
    let now_ms = unix_now_ms();
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    let revisions = if client.socket_path().exists() {
        match client.dream_history().await {
            Ok(revs) => revs,
            Err(err) if is_daemon_offline_error(&err) => load_offline_history(agent_dir, now_ms)?,
            Err(err) => return Err(format_ipc_error(agent_dir, err)),
        }
    } else {
        load_offline_history(agent_dir, now_ms)?
    };
    print_dream_history(&revisions, json_output)?;
    Ok(0)
}

fn load_offline_history(
    agent_dir: &Path,
    now_ms: i64,
) -> Result<Vec<DaemonWikiRevisionSummary>, String> {
    let store = open_local_wiki_store(agent_dir, now_ms)?;
    let manifests = store.list_revisions().map_err(|e| e.to_string())?;
    Ok(manifests
        .into_iter()
        .map(|m| DaemonWikiRevisionSummary {
            revision: m.revision,
            parent_revision: m.parent_revision,
            run_id: m.run_id,
            page_count: m.page_count,
            published_at_ms: m.published_at_ms,
            sha256: m.sha256,
        })
        .collect())
}

async fn run_memory_rollback(
    agent_dir: &Path,
    target_revision: Option<u64>,
    json_output: bool,
) -> Result<i32, String> {
    let now_ms = unix_now_ms();
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    let res = if client.socket_path().exists() {
        match client.dream_rollback(target_revision).await {
            Ok(rep) => rep,
            Err(err) if is_daemon_offline_error(&err) => {
                let store = open_local_wiki_store(agent_dir, now_ms)?;
                let action = rollback_wiki_in_store(&store, target_revision, now_ms)
                    .map_err(|e| e.to_string())?;
                DaemonDreamActionReport {
                    action: action.action,
                    run_id: action.run_id,
                    revision: action.revision,
                    message: action.message,
                }
            }
            Err(err) => return Err(format_ipc_error(agent_dir, err)),
        }
    } else {
        let store = open_local_wiki_store(agent_dir, now_ms)?;
        let action =
            rollback_wiki_in_store(&store, target_revision, now_ms).map_err(|e| e.to_string())?;
        DaemonDreamActionReport {
            action: action.action,
            run_id: action.run_id,
            revision: action.revision,
            message: action.message,
        }
    };
    print_dream_action(&res, json_output)?;
    Ok(0)
}

pub(super) fn print_dream_report(
    report: &DaemonDreamReport,
    json_output: bool,
    cmd_prefix: &str,
) -> Result<(), String> {
    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(report).map_err(|e| e.to_string())?
        );
        return Ok(());
    }
    let rev_hint = report
        .published_revision
        .map(|r| format!(" -> Wiki rev-{r}"))
        .unwrap_or_default();
    let run_hint = report
        .run_id
        .as_deref()
        .or(report.session_id.as_deref())
        .map(|id| format!(" (run {id})"))
        .unwrap_or_default();
    println!(
        "Dreaming {}{rev_hint}: reviewed {} session(s), pruned {} stale checkpoint(s){run_hint}.",
        report.status.as_str(),
        report.reviewed_sessions,
        report.pruned_checkpoints,
    );
    if let Some(ref summary) = report.summary {
        println!("  Summary: {summary}");
    }
    if report.status == DreamOutcomeStatus::PendingReview
        && let Some(ref run_id) = report.run_id
    {
        println!("  Next: run `{cmd_prefix} apply {run_id}` or `{cmd_prefix} discard {run_id}`.");
    }
    Ok(())
}

pub(super) fn print_daemon_dream_status_human(status: &DaemonDreamStatusReport) {
    let rev_str = status
        .current_revision
        .map(|r| format!("rev-{r}"))
        .unwrap_or_else(|| "none (rev-0)".to_owned());
    println!(
        "Wiki revision:              {rev_str} ({} page(s))",
        status.page_count
    );
    println!("Publish mode:               {}", status.publish_mode);
    println!("Pending inbox-notes:        {}", status.pending_inbox_notes);
    println!(
        "Session queue:              {} unanalyzed, {} analyzed-pending-reduce",
        status.unanalyzed_sessions, status.analyzed_pending_reduce_sessions
    );
    if let Some(ref rid) = status.pending_review_run_id {
        println!("Pending review proposal:    {rid}");
        if let Some(ref summary) = status.pending_review_summary {
            println!("  Preview: {summary}");
        }
    } else {
        println!("Pending review proposal:    none");
    }
    println!(
        "Last Dreaming status:       {}",
        status.dreaming.last_status
    );
}

pub(super) fn print_dream_action(
    res: &DaemonDreamActionReport,
    json_output: bool,
) -> Result<(), String> {
    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(res).map_err(|e| e.to_string())?
        );
    } else {
        println!("{}", res.message);
    }
    Ok(())
}

pub(super) fn print_dream_history(
    revisions: &[DaemonWikiRevisionSummary],
    json_output: bool,
) -> Result<(), String> {
    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({ "revisions": revisions }))
                .map_err(|e| e.to_string())?
        );
        return Ok(());
    }
    if revisions.is_empty() {
        println!("No published Wiki revisions yet.");
        return Ok(());
    }
    for rev in revisions {
        let parent = rev
            .parent_revision
            .map(|p| format!(" (parent rev-{p})"))
            .unwrap_or_default();
        println!(
            "rev-{}{parent}  pages={}  run={}  published_ms={}  sha256={}",
            rev.revision,
            rev.page_count,
            rev.run_id,
            rev.published_at_ms,
            &rev.sha256[..rev.sha256.len().min(12)]
        );
    }
    Ok(())
}

fn unix_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or(0)
}
