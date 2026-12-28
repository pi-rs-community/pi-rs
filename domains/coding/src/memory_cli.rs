//! Standalone local `pi memory` CLI operating directly on `WikiMemoryStore` and `DreamService`.
//!
//! Strictly decoupled from `pi-daemon` IPC: use `pi daemon dream ...` when explicitly targeting a
//! running background daemon process.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_plugin_memory::{
    DreamExecutionHint, DreamRunRequest, DreamService, DreamStatusSnapshot, RevisionManifest,
    WikiDreamActionResult, WikiDreamOutcomeStatus, WikiDreamRunOutput, WikiMemoryStore,
    load_memory_profile, load_wiki_memory_config,
};
use serde_json::json;

use crate::{Config as CodingConfig, build_coding_dream_service};

#[derive(Debug, Clone)]
pub enum MemoryAction {
    Status {
        json: bool,
    },
    Dream {
        force: bool,
        focus: Option<String>,
        dry_run: bool,
        json: bool,
    },
    Apply {
        run_id: String,
        json: bool,
    },
    Discard {
        run_id: String,
        json: bool,
    },
    History {
        json: bool,
    },
    Rollback {
        target_revision: Option<u64>,
        json: bool,
    },
}

pub async fn run_memory(
    agent_dir_override: Option<PathBuf>,
    resolved_config: Result<CodingConfig, String>,
    command: &MemoryAction,
) -> Result<i32, String> {
    let agent_dir = agent_dir_override
        .or_else(crate::default_agent_dir)
        .ok_or_else(|| "cannot determine agent directory; pass --agent-dir".to_owned())?;
    match command {
        MemoryAction::Status { json } => {
            run_memory_status(resolved_config.ok().as_ref(), &agent_dir, *json)
        }
        MemoryAction::Dream {
            force,
            focus,
            dry_run,
            json,
        } => run_memory_dream(resolved_config?, *force, focus.as_deref(), *dry_run, *json).await,
        MemoryAction::Apply { run_id, json } => {
            run_memory_apply(resolved_config.ok(), &agent_dir, run_id, *json).await
        }
        MemoryAction::Discard { run_id, json } => {
            run_memory_discard(resolved_config.ok(), &agent_dir, run_id, *json).await
        }
        MemoryAction::History { json } => run_memory_history(&agent_dir, *json),
        MemoryAction::Rollback {
            target_revision,
            json,
        } => run_memory_rollback(resolved_config.ok(), &agent_dir, *target_revision, *json).await,
    }
}

fn unix_timestamp_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn open_local_store(agent_dir: &Path) -> Result<Arc<WikiMemoryStore>, String> {
    let wiki_cfg = load_wiki_memory_config(agent_dir, None).map_err(|e| e.to_string())?;
    let store = WikiMemoryStore::open(wiki_cfg).map_err(|e| e.to_string())?;
    Ok(Arc::new(store))
}

fn build_local_service(config: CodingConfig) -> Result<Arc<DreamService>, String> {
    let store = open_local_store(&config.agent_dir)?;
    Ok(build_coding_dream_service(config, None, store))
}

fn is_memory_feature_enabled(config: &CodingConfig) -> bool {
    let settings = pi_settings::SettingsManager::new(&config.agent_dir);
    let initial = settings.load(&config.settings_context(false));
    let default_trust = initial.default_project_trust();
    let project_trusted = crate::ProjectTrustService::new(
        &config.agent_dir,
        config.trust_override,
        false,
        default_trust,
    )
    .ok()
    .and_then(|(trust, _)| trust.evaluate_resource_access(&config.cwd).ok())
    .is_some_and(|eval| matches!(eval, crate::ProjectTrustEvaluation::Known(true)));
    let snapshot = if project_trusted {
        settings.load(&config.settings_context(true))
    } else {
        initial
    };
    config.effective_features(snapshot.effective()).memory
}

fn run_memory_status(
    config: Option<&CodingConfig>,
    agent_dir: &Path,
    json_output: bool,
) -> Result<i32, String> {
    let profile = load_memory_profile(agent_dir).map_err(|e| e.to_string())?;
    let feature_enabled = config.is_some_and(is_memory_feature_enabled);
    let effective_enabled = feature_enabled && profile.enabled;
    let store = open_local_store(agent_dir)?;
    let status = DreamStatusSnapshot {
        store: pi_plugin_memory::inspect_wiki_store_status(agent_dir, &store, &BTreeSet::new())
            .map_err(|e| e.to_string())?,
        state: pi_plugin_memory::load_dream_state(store.store_dir()).map_err(|e| e.to_string())?,
    };

    if json_output {
        let payload = json!({
            "featureEnabled": feature_enabled,
            "enabled": effective_enabled,
            "provider": profile.provider,
            "currentRevision": status.store.current_revision,
            "pageCount": status.store.page_count,
            "pendingInboxNotes": status.store.pending_inbox_notes,
            "pendingReviewRunId": status.store.pending_review_run_id,
            "pendingReviewSummary": status.store.pending_review_summary,
            "unanalyzedSessions": status.store.unanalyzed_sessions,
            "analyzedPendingReduceSessions": status.store.analyzed_pending_reduce_sessions,
            "publishMode": status.store.publish_mode.as_str(),
            "dreaming": status.state,
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
        );
    } else {
        let state_label = if !feature_enabled {
            "disabled — enable `features.memory`"
        } else if !profile.enabled {
            "disabled in memory.json"
        } else {
            "enabled"
        };
        println!(
            "Memory provider:            {} ({state_label})",
            profile.provider
        );
        print_local_status_human(&status);
    }
    Ok(0)
}

async fn run_memory_dream(
    config: CodingConfig,
    force: bool,
    focus: Option<&str>,
    dry_run: bool,
    json_output: bool,
) -> Result<i32, String> {
    let service = build_local_service(config)?;
    let now_ms = unix_timestamp_ms();
    let outcome = service
        .run(
            DreamRunRequest {
                force,
                focus: focus.map(str::to_owned),
                dry_run,
            },
            &DreamExecutionHint::default(),
            &BTreeSet::new(),
            false,
            now_ms,
        )
        .await
        .map_err(|e| e.to_string())?;

    print_local_dream_output(&outcome.output, json_output)?;
    Ok(if outcome.output.status == WikiDreamOutcomeStatus::Failed {
        1
    } else {
        0
    })
}

async fn run_memory_apply(
    config: Option<CodingConfig>,
    agent_dir: &Path,
    run_id: &str,
    json_output: bool,
) -> Result<i32, String> {
    let config = config
        .unwrap_or_else(|| CodingConfig::new(agent_dir.to_path_buf(), agent_dir.to_path_buf()));
    let service = build_local_service(config)?;
    let res = service
        .apply(Some(run_id), unix_timestamp_ms())
        .await
        .map_err(|e| e.to_string())?;
    print_local_action(&res, json_output)?;
    Ok(0)
}

async fn run_memory_discard(
    config: Option<CodingConfig>,
    agent_dir: &Path,
    run_id: &str,
    json_output: bool,
) -> Result<i32, String> {
    let config = config
        .unwrap_or_else(|| CodingConfig::new(agent_dir.to_path_buf(), agent_dir.to_path_buf()));
    let service = build_local_service(config)?;
    let res = service
        .discard(Some(run_id), unix_timestamp_ms())
        .await
        .map_err(|e| e.to_string())?;
    print_local_action(&res, json_output)?;
    Ok(0)
}

fn run_memory_history(agent_dir: &Path, json_output: bool) -> Result<i32, String> {
    let store = open_local_store(agent_dir)?;
    let revisions = store.list_revisions().map_err(|e| e.to_string())?;
    print_local_history(&revisions, json_output)?;
    Ok(0)
}

async fn run_memory_rollback(
    config: Option<CodingConfig>,
    agent_dir: &Path,
    target_revision: Option<u64>,
    json_output: bool,
) -> Result<i32, String> {
    let config = config
        .unwrap_or_else(|| CodingConfig::new(agent_dir.to_path_buf(), agent_dir.to_path_buf()));
    let service = build_local_service(config)?;
    let res = service
        .rollback(target_revision, unix_timestamp_ms())
        .await
        .map_err(|e| e.to_string())?;
    print_local_action(&res, json_output)?;
    Ok(0)
}

fn print_local_dream_output(output: &WikiDreamRunOutput, json_output: bool) -> Result<(), String> {
    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(output).map_err(|e| e.to_string())?
        );
        return Ok(());
    }
    let rev_hint = output
        .published_revision
        .map(|r| format!(" -> Wiki rev-{r}"))
        .unwrap_or_default();
    let run_hint = output
        .run_id
        .as_deref()
        .map(|id| format!(" (run {id})"))
        .unwrap_or_default();
    println!(
        "Dreaming {}{rev_hint}: reviewed {} session(s){run_hint}.",
        output.status.as_str(),
        output.reviewed_sessions,
    );
    if let Some(ref summary) = output.summary {
        println!("  Summary: {summary}");
    }
    if output.status == WikiDreamOutcomeStatus::PendingReview
        && let Some(ref run_id) = output.run_id
    {
        println!("  Next: run `pi memory apply {run_id}` or `pi memory discard {run_id}`.");
    }
    Ok(())
}

fn print_local_status_human(status: &DreamStatusSnapshot) {
    let rev_str = status
        .store
        .current_revision
        .map(|r| format!("rev-{r}"))
        .unwrap_or_else(|| "none (rev-0)".to_owned());
    println!(
        "Wiki revision:              {rev_str} ({} page(s))",
        status.store.page_count
    );
    println!(
        "Publish mode:               {}",
        status.store.publish_mode.as_str()
    );
    println!(
        "Pending inbox-notes:        {}",
        status.store.pending_inbox_notes
    );
    println!(
        "Session queue:              {} unanalyzed, {} analyzed-pending-reduce",
        status.store.unanalyzed_sessions, status.store.analyzed_pending_reduce_sessions
    );
    if let Some(ref rid) = status.store.pending_review_run_id {
        println!("Pending review proposal:    {rid}");
        if let Some(ref summary) = status.store.pending_review_summary {
            println!("  Preview: {summary}");
        }
    } else {
        println!("Pending review proposal:    none");
    }
    println!("Last Dreaming status:       {}", status.state.last_status);
}

fn print_local_action(res: &WikiDreamActionResult, json_output: bool) -> Result<(), String> {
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

fn print_local_history(revisions: &[RevisionManifest], json_output: bool) -> Result<(), String> {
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
