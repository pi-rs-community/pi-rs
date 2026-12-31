use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::{DaemonIpcClient, DreamOutcomeStatus, RemoteDeviceRole};
use pi_plugin_memory::load_wiki_memory_config;
use serde_json::json;

use super::daemon::{format_ipc_error, parse_thread_key, resolve_agent_dir_only};
use super::{DaemonCliEnv, DaemonDevicesAction, DaemonDreamAction, DaemonWorktreeAction};

const STOP_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) async fn run_status(cli: &DaemonCliEnv, json_output: bool) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let status = client
        .status()
        .await
        .map_err(|err| format_ipc_error(&agent_dir, err))?;

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&status).map_err(|e| e.to_string())?
        );
    } else {
        println!("Daemon running (pid {})", status.pid);
        println!("  Socket:              {}", status.socket_path.display());
        println!("  Uptime:              {}s", status.uptime_ms / 1_000);
        println!(
            "  Channels (gen {}):    [{}]",
            status.channel_generation,
            status.active_channels.join(", ")
        );
        if let Some(mode) = status.permission_mode {
            if let Some(rules) = status.permission_rules
                && rules.total() > 0
            {
                println!(
                    "  Permissions:         {mode} (deny: {}, ask: {}, allow: {})",
                    rules.deny, rules.ask, rules.allow
                );
            } else {
                println!("  Permissions:         {mode}");
            }
        }
        if let Some(addr) = status.webhook_listen_addr {
            println!("  Webhook listener:    http://{addr}");
        }
        if let Some(ref rg) = status.remote_gateway {
            println!("  Remote gateway:      {}://{}", rg.scheme, rg.listen_addr);
            if !rg.routes.is_empty() {
                println!("  Remote routes:       {}", rg.routes.join(", "));
            }
            if let Some(ref pin) = rg.cert_spki_fingerprint {
                println!("  Remote TLS pin:      {pin}");
            }
        }
        println!(
            "  Inbox:               {} pending, {} running, {} completed",
            status.inbox.pending, status.inbox.claimed, status.inbox.completed
        );
        println!("  Pending approvals:   {}", status.pending_approvals);
        println!(
            "  In-memory sessions:  {}",
            status.active_in_memory_sessions
        );
        println!(
            "  Outbox:              {} pending, {} quiet-held, {} delivered, {} local-retained, {} dead-letter",
            status.outbox.pending,
            status.outbox.held_for_quiet_hours,
            status.outbox.delivered,
            status.outbox.local_retained,
            status.outbox.dead_letter
        );
        if let Some(ref dreaming) = status.dreaming {
            let last_at = format_dreaming_timestamp(dreaming.last_dream_at_ms);
            let notes_count = count_daemon_notes(&agent_dir);
            println!(
                "  Dreaming:            {} (last: {}, notes: {})",
                dreaming.last_status, last_at, notes_count
            );
        }
    }
    Ok(0)
}

fn format_dreaming_timestamp(ts_ms: i64) -> String {
    if ts_ms <= 0 {
        return "never".to_owned();
    }
    jiff::Timestamp::from_millisecond(ts_ms)
        .ok()
        .map(|ts| {
            ts.to_zoned_datetime(jiff::tz::TimeZone::UTC)
                .strftime("%Y-%m-%d %H:%MZ")
                .to_string()
        })
        .unwrap_or_else(|| ts_ms.to_string())
}

fn count_daemon_notes(agent_dir: &Path) -> usize {
    if let Ok(cfg) = load_wiki_memory_config(agent_dir, None)
        && let Ok(store) = pi_plugin_memory::WikiMemoryStore::open(cfg)
        && let Ok(Some(_)) = store.current_revision()
        && let Ok(pages) = store.current_page_count()
    {
        return pages;
    }
    let notes_dir = agent_dir.join("daemon").join("home").join("notes");
    count_markdown_files_recursive(&notes_dir)
}

fn count_markdown_files_recursive(dir: &Path) -> usize {
    let Ok(meta) = fs::symlink_metadata(dir) else {
        return 0;
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return 0;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    let mut count = 0_usize;
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(entry_meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if entry_meta.file_type().is_symlink() {
            continue;
        }
        if entry_meta.is_dir() {
            count += count_markdown_files_recursive(&path);
        } else if entry_meta.is_file() && path.extension().and_then(|e| e.to_str()) == Some("md") {
            count += 1;
        }
    }
    count
}

pub(super) async fn run_dream_command(
    cli: &DaemonCliEnv,
    subcommand: Option<&DaemonDreamAction>,
    force: bool,
    focus: Option<&str>,
    dry_run: bool,
    json_output: bool,
) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    match subcommand {
        None => {
            let report = client
                .trigger_dream_with_options(force, focus.map(str::to_owned), dry_run)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_daemon_dream_report(&report, json_output, "pi daemon dream")?;
            Ok(if report.status == DreamOutcomeStatus::Failed {
                1
            } else {
                0
            })
        }
        Some(DaemonDreamAction::Status { json }) => {
            let effective_json = *json || json_output;
            let status = client
                .dream_status()
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            if effective_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&status).map_err(|e| e.to_string())?
                );
            } else {
                print_daemon_dream_status_human(&status);
            }
            Ok(0)
        }
        Some(DaemonDreamAction::Apply { run_id, json }) => {
            let effective_json = *json || json_output;
            let res = client
                .dream_apply(run_id)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_daemon_dream_action(&res, effective_json)?;
            Ok(0)
        }
        Some(DaemonDreamAction::Discard { run_id, json }) => {
            let effective_json = *json || json_output;
            let res = client
                .dream_discard(run_id)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_daemon_dream_action(&res, effective_json)?;
            Ok(0)
        }
        Some(DaemonDreamAction::History { json }) => {
            let effective_json = *json || json_output;
            let revisions = client
                .dream_history()
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_daemon_dream_history(&revisions, effective_json)?;
            Ok(0)
        }
        Some(DaemonDreamAction::Rollback {
            target_revision,
            json,
        }) => {
            let effective_json = *json || json_output;
            let res = client
                .dream_rollback(*target_revision)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_daemon_dream_action(&res, effective_json)?;
            Ok(0)
        }
    }
}

fn print_daemon_dream_report(
    report: &crate::DaemonDreamReport,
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

fn print_daemon_dream_status_human(status: &crate::DaemonDreamStatusReport) {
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

fn print_daemon_dream_action(
    res: &crate::DaemonDreamActionReport,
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

fn print_daemon_dream_history(
    revisions: &[crate::DaemonWikiRevisionSummary],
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

pub(super) async fn run_stop(cli: &DaemonCliEnv, json_output: bool) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let sock_path = client.socket_path().to_path_buf();
    client
        .stop()
        .await
        .map_err(|err| format_ipc_error(&agent_dir, err))?;

    let deadline = Instant::now() + STOP_WAIT_TIMEOUT;
    while sock_path.exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "stopped": true,
                "socketPath": sock_path,
            }))
            .map_err(|e| e.to_string())?
        );
    } else {
        println!("Daemon stopped ({}).", sock_path.display());
    }
    Ok(0)
}

pub(super) async fn run_reload(cli: &DaemonCliEnv, json_output: bool) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let report = client
        .reload()
        .await
        .map_err(|err| format_ipc_error(&agent_dir, err))?;

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Reloaded channels -> generation {} ([{}])",
            report.channel_generation,
            report.active_channels.join(", ")
        );
        for diag in &report.diagnostics {
            println!("  warning: {diag}");
        }
    }
    Ok(0)
}

pub(super) async fn run_pair(
    cli: &DaemonCliEnv,
    channel_id: Option<&str>,
    device: bool,
    role: &str,
    allow_admin_pair: bool,
    list: bool,
    json_output: bool,
) -> Result<i32, String> {
    if allow_admin_pair && (!device || list) {
        return Err(
            "`--allow-admin-pair` requires `--device` (and cannot be combined with `--list`)"
                .to_owned(),
        );
    }

    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    if device {
        if list {
            return run_devices(cli, None, false, json_output).await;
        }
        let parsed_role = role
            .parse::<RemoteDeviceRole>()
            .map_err(|err| err.to_string())?;
        if allow_admin_pair && parsed_role != RemoteDeviceRole::Owner {
            return Err("`--allow-admin-pair` can only be granted to `--role owner`".to_owned());
        }
        let report = client
            .remote_pair_with_options(parsed_role, allow_admin_pair)
            .await
            .map_err(|err| format_ipc_error(&agent_dir, err))?;
        if json_output {
            println!(
                "{}",
                serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
            );
        } else {
            if let Some(qr) = super::qr::render_terminal_qr(&report.pairing_uri) {
                println!("{qr}");
            }
            println!(
                "Remote device pairing code (role `{}`): {}",
                report.role.as_str(),
                report.code
            );
            println!("  Host ID:     {}", report.host_id);
            if report.allow_admin_pair {
                println!("  Admin Pair:  enabled (`admin:pair` scope granted)");
            }
            println!("  Pairing URI: {}", report.pairing_uri);
            if let Some(ref gw) = report.remote_gateway {
                println!("  Gateway:     {}://{}", gw.scheme, gw.listen_addr);
                if let Some(ref pin) = gw.cert_spki_fingerprint {
                    println!("  TLS Pin:     {pin}");
                }
            } else {
                println!(
                    "  Note:        remote gateway is not listening (restart daemon with `--remote-addr <addr>`)."
                );
            }
            println!("  Valid for:   10 minutes (max 5 failed attempts).");
        }
        return Ok(0);
    }

    let effective_list = list || channel_id.is_none();
    let report = client
        .pair(channel_id.map(str::to_owned), effective_list)
        .await
        .map_err(|err| format_ipc_error(&agent_dir, err))?;

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else if let Some(ref code) = report.issued_code {
        let ch = report.channel_id.as_deref().unwrap_or("unknown");
        println!(
            "Pairing code for `{ch}`: {code} (valid for 10 minutes; send `{code}` from your owner account)."
        );
    } else {
        println!("Owner pairings ({}):", report.owner_pairings.len());
        for entry in &report.owner_pairings {
            println!(
                "  - {}: owner `{}` (thread `{}`)",
                entry.channel_id, entry.owner_user_id, entry.paired_thread
            );
        }
    }
    Ok(0)
}

pub(super) async fn run_devices(
    cli: &DaemonCliEnv,
    command: Option<&DaemonDevicesAction>,
    include_revoked: bool,
    json_output: bool,
) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    match command {
        None => {
            let devices = client
                .remote_devices_list(include_revoked)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_remote_devices(&devices, json_output)?;
            Ok(0)
        }
        Some(DaemonDevicesAction::List {
            include_revoked: sub_revoked,
            json: sub_json,
        }) => {
            let devices = client
                .remote_devices_list(*sub_revoked || include_revoked)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_remote_devices(&devices, *sub_json || json_output)?;
            Ok(0)
        }
        Some(DaemonDevicesAction::Revoke {
            device_id,
            json: sub_json,
        }) => {
            let revoked = client
                .remote_device_revoke(device_id)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            if *sub_json || json_output {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "deviceId": device_id,
                        "revoked": revoked,
                    }))
                    .map_err(|e| e.to_string())?
                );
            } else if revoked {
                println!("Revoked remote device `{device_id}`.");
            } else {
                println!("Remote device `{device_id}` was not active or not found.");
            }
            Ok(0)
        }
    }
}

fn print_remote_devices(
    devices: &[crate::RemoteDeviceRecord],
    json_output: bool,
) -> Result<(), String> {
    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({ "devices": devices }))
                .map_err(|e| e.to_string())?
        );
    } else if devices.is_empty() {
        println!("No paired remote devices.");
    } else {
        println!("Paired remote devices ({}):", devices.len());
        for dev in devices {
            let status = if dev.revoked_at_ms.is_some() {
                "revoked"
            } else {
                "active"
            };
            println!(
                "  - {}  {} ({}, role={}, {})",
                dev.device_id,
                dev.device_name,
                dev.platform.as_str(),
                dev.role.as_str(),
                status
            );
        }
    }
    Ok(())
}

pub(super) async fn run_handoff(
    cli: &DaemonCliEnv,
    session_id_or_path: &str,
    raw_thread: &str,
    json_output: bool,
) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let thread = parse_thread_key(raw_thread)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let report = client
        .handoff(session_id_or_path, thread)
        .await
        .map_err(|err| format_ipc_error(&agent_dir, err))?;

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Adopted session {} ({}) onto thread `{}`.",
            report.session_id,
            report.session_jsonl_path.display(),
            report.thread
        );
    }
    Ok(0)
}

pub(super) async fn run_worktree(
    cli: &DaemonCliEnv,
    subcommand: Option<&DaemonWorktreeAction>,
    top_json: bool,
) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    match subcommand {
        None => {
            let worktrees = client
                .worktree_list()
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_worktrees("Active managed worktrees", &worktrees, top_json)?;
        }
        Some(DaemonWorktreeAction::List { json }) => {
            let worktrees = client
                .worktree_list()
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_worktrees("Active managed worktrees", &worktrees, *json || top_json)?;
        }
        Some(DaemonWorktreeAction::Prune {
            max_idle_hours,
            max_idle_ms,
            json,
        }) => {
            let cutoff_ms = max_idle_ms.unwrap_or_else(|| {
                i64::try_from(max_idle_hours.saturating_mul(3_600_000)).unwrap_or(i64::MAX)
            });
            let pruned = client
                .worktree_prune(cutoff_ms)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_worktrees("Pruned clean idle worktrees", &pruned, *json || top_json)?;
        }
    }
    Ok(0)
}

fn print_worktrees(
    heading: &str,
    worktrees: &[crate::DaemonWorktreeInfo],
    json_output: bool,
) -> Result<(), String> {
    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(worktrees).map_err(|e| e.to_string())?
        );
    } else if worktrees.is_empty() {
        println!("{heading}: none.");
    } else {
        println!("{heading} ({}):", worktrees.len());
        for wt in worktrees {
            println!(
                "  - [{}] {} ({} @ {})",
                wt.workspace_name,
                wt.branch,
                wt.worktree_path.display(),
                wt.session_id
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn run_pair_rejects_allow_admin_pair_with_non_owner_role_before_ipc() {
        let dir = tempfile::tempdir().unwrap();
        let cli = DaemonCliEnv {
            agent_dir: Some(dir.path().join("agent")),
            ..DaemonCliEnv::default()
        };
        for role in ["observer", "approver"] {
            let err = run_pair(&cli, None, true, role, true, false, false)
                .await
                .expect_err("non-owner --allow-admin-pair must fail immediately");
            assert!(
                err.contains("owner"),
                "expected owner role requirement error for `{role}`, got: {err}"
            );
        }
    }
}
