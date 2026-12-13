//! Shared online-IPC / local-plugin Wiki memory & Dreaming dispatcher plus `pi memory` CLI.

use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::path::Path;
use std::time::Duration;

use pi_coding::{Config as CodingConfig, run_coding_wiki_dream};
use pi_daemon::{
    DaemonDreamActionReport, DaemonDreamReport, DaemonDreamStatusReport, DaemonError,
    DaemonIpcClient, DaemonWikiRevisionSummary, DreamOutcomeStatus, DreamingState,
};
use pi_plugin_memory::{
    DreamRunRequest, WikiDreamOutcomeStatus, WikiDreamRunOutput, WikiMemoryStore,
    apply_staging_run, discard_staging_run, find_pending_review_report, inspect_wiki_store_status,
    load_local_dream_state, load_memory_profile_for_terminal, load_wiki_config_for_daemon,
    record_local_dream_outcome, rollback_wiki_revision, try_acquire_dream_run_lock,
};
use serde_json::json;

use crate::cli::{Cli, MemoryCommand, resolve_app_config};

use super::daemon::{format_ipc_error, resolve_agent_dir_only};

const DAEMON_PROBE_TIMEOUT: Duration = Duration::from_millis(500);

pub(crate) async fn run_memory(cli: &Cli, command: &MemoryCommand) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    match command {
        MemoryCommand::Status { json } => run_memory_status(cli, &agent_dir, *json).await,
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

pub(crate) async fn is_daemon_online(agent_dir: &Path) -> bool {
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    if !client.socket_path().exists() {
        return false;
    }
    matches!(
        tokio::time::timeout(DAEMON_PROBE_TIMEOUT, client.status()).await,
        Ok(Ok(_))
    )
}

pub(crate) async fn query_memory_status(
    agent_dir: &Path,
    now_ms: i64,
) -> Result<(bool, DaemonDreamStatusReport), String> {
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    if client.socket_path().exists() {
        match client.dream_status().await {
            Ok(report) => Ok((true, report)),
            Err(err) if is_daemon_offline_error(&err) => {
                Ok((false, compute_offline_status(agent_dir, now_ms)?))
            }
            Err(err) => Err(format_ipc_error(agent_dir, err)),
        }
    } else {
        Ok((false, compute_offline_status(agent_dir, now_ms)?))
    }
}

pub(crate) async fn query_memory_history(
    agent_dir: &Path,
    now_ms: i64,
) -> Result<(Option<u64>, Vec<DaemonWikiRevisionSummary>), String> {
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    if client.socket_path().exists() {
        match client.dream_history().await {
            Ok(revs) => {
                let current = client
                    .dream_status()
                    .await
                    .ok()
                    .and_then(|s| s.current_revision);
                Ok((current, revs))
            }
            Err(err) if is_daemon_offline_error(&err) => load_offline_history(agent_dir, now_ms),
            Err(err) => Err(format_ipc_error(agent_dir, err)),
        }
    } else {
        load_offline_history(agent_dir, now_ms)
    }
}

pub(crate) async fn apply_memory_dream(
    agent_dir: &Path,
    explicit_run_id: Option<&str>,
    now_ms: i64,
) -> Result<DaemonDreamActionReport, String> {
    let run_id = resolve_pending_review_run_id(agent_dir, explicit_run_id, now_ms).await?;
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    if client.socket_path().exists() {
        match client.dream_apply(&run_id).await {
            Ok(rep) => return Ok(rep),
            Err(err) if is_daemon_offline_error(&err) => {}
            Err(err) => return Err(format_ipc_error(agent_dir, err)),
        }
    }
    let store = open_local_wiki_store(agent_dir, now_ms)?;
    let action = apply_staging_run(&store, &run_id, now_ms).map_err(|e| e.to_string())?;
    record_local_dream_outcome(store.store_dir(), WikiDreamOutcomeStatus::Completed, now_ms);
    Ok(DaemonDreamActionReport {
        action: action.action,
        run_id: action.run_id,
        revision: action.revision,
        message: action.message,
    })
}

pub(crate) async fn discard_memory_dream(
    agent_dir: &Path,
    explicit_run_id: Option<&str>,
    now_ms: i64,
) -> Result<DaemonDreamActionReport, String> {
    let run_id = resolve_pending_review_run_id(agent_dir, explicit_run_id, now_ms).await?;
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    if client.socket_path().exists() {
        match client.dream_discard(&run_id).await {
            Ok(rep) => return Ok(rep),
            Err(err) if is_daemon_offline_error(&err) => {}
            Err(err) => return Err(format_ipc_error(agent_dir, err)),
        }
    }
    let store = open_local_wiki_store(agent_dir, now_ms)?;
    let action = discard_staging_run(&store, &run_id, now_ms).map_err(|e| e.to_string())?;
    Ok(DaemonDreamActionReport {
        action: action.action,
        run_id: action.run_id,
        revision: action.revision,
        message: action.message,
    })
}

pub(crate) async fn rollback_memory_wiki(
    agent_dir: &Path,
    target_revision: Option<u64>,
    now_ms: i64,
) -> Result<DaemonDreamActionReport, String> {
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    if client.socket_path().exists() {
        match client.dream_rollback(target_revision).await {
            Ok(rep) => return Ok(rep),
            Err(err) if is_daemon_offline_error(&err) => {}
            Err(err) => return Err(format_ipc_error(agent_dir, err)),
        }
    }
    let store = open_local_wiki_store(agent_dir, now_ms)?;
    let action =
        rollback_wiki_revision(&store, target_revision, now_ms).map_err(|e| e.to_string())?;
    Ok(DaemonDreamActionReport {
        action: action.action,
        run_id: action.run_id,
        revision: action.revision,
        message: action.message,
    })
}

pub(crate) async fn trigger_memory_dream(
    config: CodingConfig,
    req: DreamRunRequest,
    now_ms: i64,
) -> Result<DaemonDreamReport, String> {
    let agent_dir = config.agent_dir.clone();
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    if client.socket_path().exists() {
        match client
            .trigger_dream_with_options(req.force, req.focus.clone(), req.dry_run)
            .await
        {
            Ok(rep) => return Ok(rep),
            Err(err) if is_daemon_offline_error(&err) => {}
            Err(err) => return Err(format_ipc_error(&agent_dir, err)),
        }
    }

    let store = open_local_wiki_store(&agent_dir, now_ms)?;
    let store_dir = store.store_dir().to_path_buf();
    let Some(_lock) = try_acquire_dream_run_lock(&store_dir).map_err(|e| e.to_string())? else {
        return Err(
            "another Dreaming run is already in progress for this Wiki store; try again shortly"
                .to_owned(),
        );
    };
    let is_dry_run = req.dry_run;
    let out = run_coding_wiki_dream(config, req, BTreeSet::new(), now_ms)
        .await
        .map_err(|e| e.to_string())?;
    if !is_dry_run {
        record_local_dream_outcome(&store_dir, out.status, unix_now_ms());
    }
    let local_state = build_offline_dreaming_state(&store_dir);
    Ok(wiki_output_to_report(out, local_state))
}

pub(crate) fn wiki_output_to_report(
    out: WikiDreamRunOutput,
    state: DreamingState,
) -> DaemonDreamReport {
    let status = match out.status {
        WikiDreamOutcomeStatus::Completed => DreamOutcomeStatus::Completed,
        WikiDreamOutcomeStatus::PendingReview => DreamOutcomeStatus::PendingReview,
        WikiDreamOutcomeStatus::DryRun => DreamOutcomeStatus::DryRun,
        WikiDreamOutcomeStatus::SkippedNoActivity => DreamOutcomeStatus::SkippedNoActivity,
        WikiDreamOutcomeStatus::SkippedBudget => DreamOutcomeStatus::SkippedBudget,
        WikiDreamOutcomeStatus::Failed => DreamOutcomeStatus::Failed,
    };
    DaemonDreamReport {
        status,
        session_id: out.run_id.clone(),
        reviewed_sessions: out.reviewed_sessions,
        pruned_checkpoints: 0,
        summary: out.summary,
        state,
        run_id: out.run_id,
        published_revision: out.published_revision,
        diff_preview: out.diff_preview,
        added_pages: out.added_pages,
        modified_pages: out.modified_pages,
        removed_pages: out.removed_pages,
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

fn build_offline_dreaming_state(store_dir: &Path) -> DreamingState {
    let mut state = DreamingState::default();
    if let Ok(local) = load_local_dream_state(store_dir)
        && !local.last_status.is_empty()
    {
        state.last_dream_at_ms = local.last_completed_at_ms;
        state.last_status = local.last_status;
    }
    state
}

fn compute_offline_status(
    agent_dir: &Path,
    now_ms: i64,
) -> Result<DaemonDreamStatusReport, String> {
    let store = open_local_wiki_store(agent_dir, now_ms)?;
    let snap = inspect_wiki_store_status(agent_dir, &store, &BTreeSet::new())
        .map_err(|e| e.to_string())?;
    let dreaming = build_offline_dreaming_state(store.store_dir());
    Ok(DaemonDreamStatusReport {
        current_revision: snap.current_revision,
        page_count: snap.page_count,
        pending_inbox_notes: snap.pending_inbox_notes,
        pending_review_run_id: snap.pending_review_run_id,
        pending_review_summary: snap.pending_review_summary,
        unanalyzed_sessions: snap.unanalyzed_sessions,
        analyzed_pending_reduce_sessions: snap.analyzed_pending_reduce_sessions,
        publish_mode: snap.publish_mode.as_str().to_owned(),
        dreaming,
    })
}

fn load_offline_history(
    agent_dir: &Path,
    now_ms: i64,
) -> Result<(Option<u64>, Vec<DaemonWikiRevisionSummary>), String> {
    let store = open_local_wiki_store(agent_dir, now_ms)?;
    let current = store
        .current_revision()
        .map_err(|e| e.to_string())?
        .map(|p| p.revision);
    let manifests = store.list_revisions().map_err(|e| e.to_string())?;
    let revisions = manifests
        .into_iter()
        .map(|m| DaemonWikiRevisionSummary {
            revision: m.revision,
            parent_revision: m.parent_revision,
            run_id: m.run_id,
            page_count: m.page_count,
            published_at_ms: m.published_at_ms,
            sha256: m.sha256,
        })
        .collect();
    Ok((current, revisions))
}

async fn resolve_pending_review_run_id(
    agent_dir: &Path,
    explicit: Option<&str>,
    now_ms: i64,
) -> Result<String, String> {
    if let Some(id) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(id.to_owned());
    }
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    if client.socket_path().exists()
        && let Ok(status) = client.dream_status().await
    {
        return status
            .pending_review_run_id
            .ok_or_else(|| "no pending_review Dreaming run found".to_owned());
    }
    let store = open_local_wiki_store(agent_dir, now_ms)?;
    find_pending_review_report(store.store_dir())
        .map_err(|e| e.to_string())?
        .map(|rep| rep.run_id)
        .ok_or_else(|| "no pending_review Dreaming run found".to_owned())
}

pub(crate) fn is_terminal_memory_feature_enabled(config: &CodingConfig) -> bool {
    let settings = pi_settings::SettingsManager::new(&config.agent_dir);
    let initial = settings.load(&config.settings_context(false));
    let default_trust = initial.default_project_trust();
    let project_trusted = pi_coding::ProjectTrustService::new(
        &config.agent_dir,
        config.trust_override,
        false,
        default_trust,
    )
    .ok()
    .and_then(|(trust, _)| trust.evaluate_resource_access(&config.cwd).ok())
    .is_some_and(|eval| matches!(eval, pi_coding::ProjectTrustEvaluation::Known(true)));
    let snapshot = if project_trusted {
        settings.load(&config.settings_context(true))
    } else {
        initial
    };
    config.effective_features(snapshot.effective()).memory
}

async fn run_memory_status(cli: &Cli, agent_dir: &Path, json_output: bool) -> Result<i32, String> {
    let terminal_profile =
        load_memory_profile_for_terminal(agent_dir).map_err(|e| e.to_string())?;
    let feature_enabled = resolve_app_config(cli)
        .map(|cfg| is_terminal_memory_feature_enabled(&cfg))
        .unwrap_or(false);
    let effective_terminal_enabled = feature_enabled && terminal_profile.terminal_enabled;
    let now_ms = unix_now_ms();
    let (daemon_online, status) = query_memory_status(agent_dir, now_ms).await?;

    if json_output {
        let payload = json!({
            "terminalFeatureEnabled": feature_enabled,
            "terminalEnabled": effective_terminal_enabled,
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
        let state_label = if !feature_enabled {
            "disabled — enable `features.memory`"
        } else if !terminal_profile.terminal_enabled {
            "disabled in memory.json"
        } else {
            "enabled"
        };
        println!(
            "Memory provider (terminal): {} ({state_label})",
            terminal_profile.provider,
        );
        println!(
            "Daemon status:              {}",
            if daemon_online { "online" } else { "offline" }
        );
        print_daemon_dream_status_human(&status);
    }
    Ok(0)
}

async fn run_memory_dream(
    cli: &Cli,
    _agent_dir: &Path,
    force: bool,
    focus: Option<&str>,
    dry_run: bool,
    json_output: bool,
) -> Result<i32, String> {
    let config = resolve_app_config(cli)?;
    let now_ms = unix_now_ms();
    let report = trigger_memory_dream(
        config,
        DreamRunRequest {
            force,
            focus: focus.map(str::to_owned),
            dry_run,
        },
        now_ms,
    )
    .await?;

    print_dream_report(&report, json_output, "pi memory")?;
    Ok(if report.status == DreamOutcomeStatus::Failed {
        1
    } else {
        0
    })
}

async fn run_memory_apply(
    agent_dir: &Path,
    run_id: &str,
    json_output: bool,
) -> Result<i32, String> {
    let res = apply_memory_dream(agent_dir, Some(run_id), unix_now_ms()).await?;
    print_dream_action(&res, json_output)?;
    Ok(0)
}

async fn run_memory_discard(
    agent_dir: &Path,
    run_id: &str,
    json_output: bool,
) -> Result<i32, String> {
    let res = discard_memory_dream(agent_dir, Some(run_id), unix_now_ms()).await?;
    print_dream_action(&res, json_output)?;
    Ok(0)
}

async fn run_memory_history(agent_dir: &Path, json_output: bool) -> Result<i32, String> {
    let (_, revisions) = query_memory_history(agent_dir, unix_now_ms()).await?;
    print_dream_history(&revisions, json_output)?;
    Ok(0)
}

async fn run_memory_rollback(
    agent_dir: &Path,
    target_revision: Option<u64>,
    json_output: bool,
) -> Result<i32, String> {
    let res = rollback_memory_wiki(agent_dir, target_revision, unix_now_ms()).await?;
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

pub(crate) fn unix_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or(0)
}
