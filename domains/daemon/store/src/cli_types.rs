//! Pure domain-neutral command data types shared between `pi-daemon-cli` (clap parser)
//! and `pi-daemon::cli_host` (server/ops/service/signals execution).

use std::net::SocketAddr;
use std::path::PathBuf;

/// Parsed daemon subcommand intent, decoupled from `clap` and `pi-cli`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaemonHostCommand {
    Start {
        webhook_addr: Option<SocketAddr>,
        webhook_secret: Option<String>,
        idle_ttl_ms: Option<u64>,
        permission_mode: Option<String>,
        remote_addr: Option<SocketAddr>,
        remote_tls_cert: Option<PathBuf>,
        remote_tls_key: Option<PathBuf>,
        remote_tls_auto: bool,
        remote_no_bonjour: bool,
        remote_routes: Vec<String>,
        remote_allow_roots: Vec<PathBuf>,
        direct: bool,
        json: bool,
    },
    Run {
        no_supervisor: bool,
        service_managed: bool,
        webhook_addr: Option<SocketAddr>,
        webhook_secret: Option<String>,
        idle_ttl_ms: Option<u64>,
        permission_mode: Option<String>,
        remote_addr: Option<SocketAddr>,
        remote_tls_cert: Option<PathBuf>,
        remote_tls_key: Option<PathBuf>,
        remote_tls_auto: bool,
        remote_no_bonjour: bool,
        remote_routes: Vec<String>,
        remote_allow_roots: Vec<PathBuf>,
    },
    Service {
        command: DaemonServiceAction,
    },
    Status {
        json: bool,
    },
    Stop {
        json: bool,
    },
    Reload {
        json: bool,
    },
    Pair {
        channel_id: Option<String>,
        device: bool,
        role: String,
        allow_admin_pair: bool,
        list: bool,
        json: bool,
    },
    Devices {
        command: Option<DaemonDevicesAction>,
        include_revoked: bool,
        json: bool,
    },
    Handoff {
        session: String,
        to: Option<String>,
        target_thread: Option<String>,
        json: bool,
    },
    Worktree {
        command: Option<DaemonWorktreeAction>,
        json: bool,
    },
    Dream {
        subcommand: Option<DaemonDreamAction>,
        force: bool,
        focus: Option<String>,
        dry_run: bool,
        json: bool,
    },
    Logs {
        lines: usize,
        follow: bool,
    },
    Doctor {
        online: bool,
        json: bool,
    },
    Signals {
        command: DaemonSignalsAction,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaemonDevicesAction {
    List { include_revoked: bool, json: bool },
    Revoke { device_id: String, json: bool },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaemonDreamAction {
    Status {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaemonSignalsAction {
    List {
        json: bool,
    },
    Test {
        rule_id: String,
        text: String,
        title: Option<String>,
        sender_bot: bool,
        sender_ids: Vec<String>,
        guest_mention_bot: bool,
        json: bool,
    },
    Pause {
        rule_id: String,
        json: bool,
    },
    Resume {
        rule_id: String,
        json: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaemonWorktreeAction {
    List {
        json: bool,
    },
    Prune {
        max_idle_hours: u64,
        max_idle_ms: Option<i64>,
        json: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaemonServiceAction {
    Install {
        permission_mode: Option<String>,
        idle_ttl_ms: Option<u64>,
        json: bool,
    },
    Uninstall {
        json: bool,
    },
    Start {
        json: bool,
    },
    Restart {
        json: bool,
    },
    Status {
        json: bool,
    },
}
