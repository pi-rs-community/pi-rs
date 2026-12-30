use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Subcommand;
use pi_daemon_store::{
    DaemonDevicesAction, DaemonDreamAction, DaemonHostCommand, DaemonServiceAction,
    DaemonSignalsAction, DaemonWorktreeAction,
};

#[derive(Debug, Clone, Subcommand)]
pub enum DaemonCommand {
    /// Spawn a detached background `pi daemon run` supervisor and wait for `daemon.sock` readiness.
    Start {
        /// Optional loopback bind address for the built-in `local-webhook` channel (e.g. `127.0.0.1:0`).
        #[arg(long, env = "PI_DAEMON_WEBHOOK_ADDR")]
        webhook_addr: Option<SocketAddr>,
        /// Optional Bearer token enabling the built-in `local-webhook` channel.
        #[arg(long, env = "PI_DAEMON_WEBHOOK_SECRET", hide_env_values = true)]
        webhook_secret: Option<String>,
        /// Override in-memory session idle eviction TTL in milliseconds (default: 300000 = 5m).
        #[arg(long, env = "PI_DAEMON_IDLE_TTL_MS")]
        idle_ttl_ms: Option<u64>,
        /// Owner permission mode (`default`, `accept-edits`, `auto`, `plan`, `dont-ask`, or `bypass`). Defaults to `settings.json` `permissions.defaultMode` or `auto`.
        #[arg(long, env = "PI_DAEMON_PERMISSION_MODE")]
        permission_mode: Option<String>,
        /// Optional bind address enabling the unified HTTPS/WSS Remote Gateway (e.g. `127.0.0.1:7432` or a Tailscale IP; disabled by default).
        #[arg(long, env = "PI_DAEMON_REMOTE_ADDR")]
        remote_addr: Option<SocketAddr>,
        /// Optional TLS certificate PEM path for native HTTPS/WSS on the Remote Gateway.
        #[arg(long, env = "PI_DAEMON_REMOTE_TLS_CERT")]
        remote_tls_cert: Option<PathBuf>,
        /// Optional TLS private key PEM path for native HTTPS/WSS on the Remote Gateway.
        #[arg(long, env = "PI_DAEMON_REMOTE_TLS_KEY")]
        remote_tls_key: Option<PathBuf>,
        /// Automatically generate and persist a self-signed ECDSA P-256 TLS certificate under `<agent-dir>/daemon/remote-tls/` for zero-config HTTPS/WSS with QR certificate pinning.
        #[arg(long, env = "PI_DAEMON_REMOTE_TLS_AUTO")]
        remote_tls_auto: bool,
        /// Disable LAN Bonjour / mDNS (`_pie-daemon._tcp`) advertisement when binding a non-loopback `--remote-addr`.
        #[arg(long, env = "PI_DAEMON_REMOTE_NO_BONJOUR")]
        remote_no_bonjour: bool,
        /// Advertised client route URLs embedded in remote pairing URIs (repeatable or comma-separated).
        #[arg(
            long = "remote-route",
            env = "PI_DAEMON_REMOTE_ROUTES",
            value_delimiter = ','
        )]
        remote_routes: Vec<String>,
        /// Optional workspace root directories allowed for remote clients (repeatable).
        #[arg(long = "remote-allow-root")]
        remote_allow_roots: Vec<PathBuf>,
        /// Bypass any installed OS service (`launchd` / `systemd --user`) and spawn a direct unmanaged daemon process.
        #[arg(long)]
        direct: bool,
        /// Render startup status as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Run the daemon supervisor and `daemon.sock` IPC loop in the foreground.
    Run {
        /// Disable crash-restart supervision and run a single worker attempt directly.
        #[arg(long)]
        no_supervisor: bool,
        /// Internal flag used by macOS launchd manifests so deterministic fatal exits record `service-error.txt` and exit `0`.
        #[arg(long, hide = true)]
        service_managed: bool,
        /// Optional loopback bind address for the built-in `local-webhook` channel (e.g. `127.0.0.1:0`).
        #[arg(long, env = "PI_DAEMON_WEBHOOK_ADDR")]
        webhook_addr: Option<SocketAddr>,
        /// Optional Bearer token enabling the built-in `local-webhook` channel.
        #[arg(long, env = "PI_DAEMON_WEBHOOK_SECRET", hide_env_values = true)]
        webhook_secret: Option<String>,
        /// Override in-memory session idle eviction TTL in milliseconds (default: 300000 = 5m).
        #[arg(long, env = "PI_DAEMON_IDLE_TTL_MS")]
        idle_ttl_ms: Option<u64>,
        /// Owner permission mode (`default`, `accept-edits`, `auto`, `plan`, `dont-ask`, or `bypass`). Defaults to `settings.json` `permissions.defaultMode` or `auto`.
        #[arg(long, env = "PI_DAEMON_PERMISSION_MODE")]
        permission_mode: Option<String>,
        /// Optional bind address enabling the unified HTTPS/WSS Remote Gateway (e.g. `127.0.0.1:7432`).
        #[arg(long, env = "PI_DAEMON_REMOTE_ADDR")]
        remote_addr: Option<SocketAddr>,
        /// Optional TLS certificate PEM path for native HTTPS/WSS on the Remote Gateway.
        #[arg(long, env = "PI_DAEMON_REMOTE_TLS_CERT")]
        remote_tls_cert: Option<PathBuf>,
        /// Optional TLS private key PEM path for native HTTPS/WSS on the Remote Gateway.
        #[arg(long, env = "PI_DAEMON_REMOTE_TLS_KEY")]
        remote_tls_key: Option<PathBuf>,
        /// Automatically generate and persist a self-signed ECDSA P-256 TLS certificate under `<agent-dir>/daemon/remote-tls/` for zero-config HTTPS/WSS with QR certificate pinning.
        #[arg(long, env = "PI_DAEMON_REMOTE_TLS_AUTO")]
        remote_tls_auto: bool,
        /// Disable LAN Bonjour / mDNS (`_pie-daemon._tcp`) advertisement when binding a non-loopback `--remote-addr`.
        #[arg(long, env = "PI_DAEMON_REMOTE_NO_BONJOUR")]
        remote_no_bonjour: bool,
        /// Advertised client route URLs embedded in remote pairing URIs (repeatable or comma-separated).
        #[arg(
            long = "remote-route",
            env = "PI_DAEMON_REMOTE_ROUTES",
            value_delimiter = ','
        )]
        remote_routes: Vec<String>,
        /// Optional workspace root directories allowed for remote clients (repeatable).
        #[arg(long = "remote-allow-root")]
        remote_allow_roots: Vec<PathBuf>,
    },
    /// Install, start, restart, inspect, or uninstall the OS user service (`launchd` / `systemd --user`).
    Service {
        #[command(subcommand)]
        command: DaemonServiceCommand,
    },
    /// Query health, queue depths, active channels, pending approvals, and cached sessions over `daemon.sock`.
    Status {
        /// Render status as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Gracefully drain and stop the running daemon over `daemon.sock`.
    Stop {
        /// Render stop confirmation as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Atomically reload `ChannelPlugin` generations over `daemon.sock` without dropping active sessions.
    Reload {
        /// Render reload report as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Issue a 6-digit owner pairing code (for an IM channel or `--device` remote client) or list existing pairings.
    Pair {
        /// Channel identifier (e.g. `feishu`, `local-webhook`). Omit with `--list` to inspect pairings, or pass `--device` for remote Pie clients.
        channel_id: Option<String>,
        /// Issue a 6-digit pairing code and `pie-pair://v1` URI for pairing a remote Pie (iOS/macOS) client.
        #[arg(long)]
        device: bool,
        /// Role assigned to the paired remote device when `--device` is set (`owner`, `approver`, or `observer`).
        #[arg(long, default_value = "owner")]
        role: String,
        /// Grant `admin:pair` scope to the paired remote device so it can issue pairing codes and revoke other devices remotely.
        #[arg(long)]
        allow_admin_pair: bool,
        /// List existing owner pairings without issuing a code.
        #[arg(long)]
        list: bool,
        /// Render pairing output as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// List or revoke paired remote Pie (iOS/macOS) devices.
    Devices {
        #[command(subcommand)]
        command: Option<DaemonDevicesCommand>,
        /// Include previously revoked devices when listing.
        #[arg(long)]
        include_revoked: bool,
        /// Render device output as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Adopt an existing local Pi v4 session onto an external touchpoint thread.
    Handoff {
        /// Session ID or `.jsonl` file path to adopt.
        session: String,
        /// Target thread (`<channel>:<conversation>[:<thread>]`).
        #[arg(long = "to", alias = "thread", value_name = "THREAD")]
        to: Option<String>,
        /// Positional target thread (`<channel>:<conversation>[:<thread>]`) when `--to` is omitted.
        target_thread: Option<String>,
        /// Render handoff report as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// List or prune daemon-managed isolated Git worktrees.
    Worktree {
        #[command(subcommand)]
        command: Option<DaemonWorktreeCommand>,
        /// Render worktree list as machine-readable JSON when no subcommand is given.
        #[arg(long)]
        json: bool,
    },
    /// Run or manage Wiki Dreaming memory consolidation passes over recent sessions.
    Dream {
        #[command(subcommand)]
        subcommand: Option<DaemonDreamSubcommand>,
        /// Run even when no new incremental session activity exists, or supersede an existing pending review run.
        #[arg(long)]
        force: bool,
        /// Optional topical focus directive passed to Phase 1 Analyzers and the Phase 2 Organizer.
        #[arg(long, value_name = "TEXT")]
        focus: Option<String>,
        /// Run full Map/Reduce + Phase 3 verification in Staging without publishing or advancing committed cursors.
        #[arg(long)]
        dry_run: bool,
        /// Render Dreaming report as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Tail `<agent-dir>/daemon/daemon.log`, following rotation when `-f` / `--follow` is passed.
    Logs {
        /// Number of trailing lines to print before exiting or following.
        #[arg(short = 'n', long, default_value_t = 100)]
        lines: usize,
        /// Stream newly appended log lines continuously across log rotations and truncations.
        #[arg(short = 'f', long)]
        follow: bool,
    },
    /// Diagnose daemon permissions, channels.json, signals.json, SQLite state.db, budget, models, OS service, and runtime status.
    Doctor {
        /// Run live online Feishu/Lark API and WebSocket endpoint connectivity probes.
        #[arg(long)]
        online: bool,
        /// Render the diagnostic report as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Inspect, offline-test, pause, or resume proactive signal routing rules (`<agent-dir>/signals.json`).
    Signals {
        #[command(subcommand)]
        command: DaemonSignalsCommand,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum DaemonDevicesCommand {
    /// List paired remote client devices.
    List {
        #[arg(long)]
        include_revoked: bool,
        #[arg(long)]
        json: bool,
    },
    /// Revoke a paired remote client device and immediately disconnect its active sockets.
    Revoke {
        device_id: String,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum DaemonDreamSubcommand {
    /// Inspect current Wiki revision, pending inbox-notes, pending review proposal, and cursor queue.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Atomically publish a staged `pending_review` Dreaming run into a new immutable Wiki revision.
    Apply {
        run_id: String,
        #[arg(long)]
        json: bool,
    },
    /// Discard a staged `pending_review` Dreaming run and advance committed cursors past it.
    Discard {
        run_id: String,
        #[arg(long)]
        json: bool,
    },
    /// List published immutable Wiki revisions (newest first).
    History {
        #[arg(long)]
        json: bool,
    },
    /// Atomically roll back `current-revision.json` to an earlier verified Wiki revision.
    Rollback {
        target_revision: Option<u64>,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum DaemonSignalsCommand {
    /// List loaded signal rules and their runtime trigger/pause status over `daemon.sock`.
    List {
        #[arg(long)]
        json: bool,
    },
    /// Offline-evaluate a rule in `<agent-dir>/signals.json` without network, DB writes, or LLM calls.
    Test {
        rule_id: String,
        #[arg(long)]
        text: String,
        #[arg(long)]
        title: Option<String>,
        #[arg(long)]
        sender_bot: bool,
        #[arg(long = "sender-id", value_name = "ID")]
        sender_ids: Vec<String>,
        #[arg(long = "guest-mention-bot")]
        guest_mention_bot: bool,
        #[arg(long)]
        json: bool,
    },
    /// Persist pause for a signal rule in SQLite via `daemon.sock` (without modifying `signals.json`).
    Pause {
        rule_id: String,
        #[arg(long)]
        json: bool,
    },
    /// Resume a paused signal rule via `daemon.sock`.
    Resume {
        rule_id: String,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum DaemonWorktreeCommand {
    /// List active daemon-managed Git worktrees.
    List {
        #[arg(long)]
        json: bool,
    },
    /// Remove clean idle daemon-managed Git worktrees while preserving dirty or unmerged branches.
    Prune {
        #[arg(long, default_value_t = 24)]
        max_idle_hours: u64,
        #[arg(long)]
        max_idle_ms: Option<i64>,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum DaemonServiceCommand {
    /// Install and start the user-level OS daemon service (`launchd` on macOS, `systemd --user` on Linux).
    Install {
        #[arg(long)]
        permission_mode: Option<String>,
        #[arg(long)]
        idle_ttl_ms: Option<u64>,
        #[arg(long)]
        json: bool,
    },
    /// Unload and remove the installed user-level OS daemon service.
    Uninstall {
        #[arg(long)]
        json: bool,
    },
    /// Start the installed OS daemon service and wait for `daemon.sock` readiness.
    Start {
        #[arg(long)]
        json: bool,
    },
    /// Restart the installed OS daemon service and wait for `daemon.sock` readiness.
    Restart {
        #[arg(long)]
        json: bool,
    },
    /// Inspect installed OS service state, binary match, Linux Linger status, and any fatal `service-error.txt`.
    Status {
        #[arg(long)]
        json: bool,
    },
}

impl From<&DaemonCommand> for DaemonHostCommand {
    fn from(cmd: &DaemonCommand) -> Self {
        match cmd {
            DaemonCommand::Start {
                webhook_addr,
                webhook_secret,
                idle_ttl_ms,
                permission_mode,
                remote_addr,
                remote_tls_cert,
                remote_tls_key,
                remote_tls_auto,
                remote_no_bonjour,
                remote_routes,
                remote_allow_roots,
                direct,
                json,
            } => Self::Start {
                webhook_addr: *webhook_addr,
                webhook_secret: webhook_secret.clone(),
                idle_ttl_ms: *idle_ttl_ms,
                permission_mode: permission_mode.clone(),
                remote_addr: *remote_addr,
                remote_tls_cert: remote_tls_cert.clone(),
                remote_tls_key: remote_tls_key.clone(),
                remote_tls_auto: *remote_tls_auto,
                remote_no_bonjour: *remote_no_bonjour,
                remote_routes: remote_routes.clone(),
                remote_allow_roots: remote_allow_roots.clone(),
                direct: *direct,
                json: *json,
            },
            DaemonCommand::Run {
                no_supervisor,
                service_managed,
                webhook_addr,
                webhook_secret,
                idle_ttl_ms,
                permission_mode,
                remote_addr,
                remote_tls_cert,
                remote_tls_key,
                remote_tls_auto,
                remote_no_bonjour,
                remote_routes,
                remote_allow_roots,
            } => Self::Run {
                no_supervisor: *no_supervisor,
                service_managed: *service_managed,
                webhook_addr: *webhook_addr,
                webhook_secret: webhook_secret.clone(),
                idle_ttl_ms: *idle_ttl_ms,
                permission_mode: permission_mode.clone(),
                remote_addr: *remote_addr,
                remote_tls_cert: remote_tls_cert.clone(),
                remote_tls_key: remote_tls_key.clone(),
                remote_tls_auto: *remote_tls_auto,
                remote_no_bonjour: *remote_no_bonjour,
                remote_routes: remote_routes.clone(),
                remote_allow_roots: remote_allow_roots.clone(),
            },
            DaemonCommand::Service { command } => Self::Service {
                command: match command {
                    DaemonServiceCommand::Install {
                        permission_mode,
                        idle_ttl_ms,
                        json,
                    } => DaemonServiceAction::Install {
                        permission_mode: permission_mode.clone(),
                        idle_ttl_ms: *idle_ttl_ms,
                        json: *json,
                    },
                    DaemonServiceCommand::Uninstall { json } => {
                        DaemonServiceAction::Uninstall { json: *json }
                    }
                    DaemonServiceCommand::Start { json } => {
                        DaemonServiceAction::Start { json: *json }
                    }
                    DaemonServiceCommand::Restart { json } => {
                        DaemonServiceAction::Restart { json: *json }
                    }
                    DaemonServiceCommand::Status { json } => {
                        DaemonServiceAction::Status { json: *json }
                    }
                },
            },
            DaemonCommand::Status { json } => Self::Status { json: *json },
            DaemonCommand::Stop { json } => Self::Stop { json: *json },
            DaemonCommand::Reload { json } => Self::Reload { json: *json },
            DaemonCommand::Pair {
                channel_id,
                device,
                role,
                allow_admin_pair,
                list,
                json,
            } => Self::Pair {
                channel_id: channel_id.clone(),
                device: *device,
                role: role.clone(),
                allow_admin_pair: *allow_admin_pair,
                list: *list,
                json: *json,
            },
            DaemonCommand::Devices {
                command,
                include_revoked,
                json,
            } => Self::Devices {
                command: command.as_ref().map(|sub| match sub {
                    DaemonDevicesCommand::List {
                        include_revoked,
                        json,
                    } => DaemonDevicesAction::List {
                        include_revoked: *include_revoked,
                        json: *json,
                    },
                    DaemonDevicesCommand::Revoke { device_id, json } => {
                        DaemonDevicesAction::Revoke {
                            device_id: device_id.clone(),
                            json: *json,
                        }
                    }
                }),
                include_revoked: *include_revoked,
                json: *json,
            },
            DaemonCommand::Handoff {
                session,
                to,
                target_thread,
                json,
            } => Self::Handoff {
                session: session.clone(),
                to: to.clone(),
                target_thread: target_thread.clone(),
                json: *json,
            },
            DaemonCommand::Worktree { command, json } => Self::Worktree {
                command: command.as_ref().map(|sub| match sub {
                    DaemonWorktreeCommand::List { json } => {
                        DaemonWorktreeAction::List { json: *json }
                    }
                    DaemonWorktreeCommand::Prune {
                        max_idle_hours,
                        max_idle_ms,
                        json,
                    } => DaemonWorktreeAction::Prune {
                        max_idle_hours: *max_idle_hours,
                        max_idle_ms: *max_idle_ms,
                        json: *json,
                    },
                }),
                json: *json,
            },
            DaemonCommand::Dream {
                subcommand,
                force,
                focus,
                dry_run,
                json,
            } => Self::Dream {
                subcommand: subcommand.as_ref().map(|sub| match sub {
                    DaemonDreamSubcommand::Status { json } => {
                        DaemonDreamAction::Status { json: *json }
                    }
                    DaemonDreamSubcommand::Apply { run_id, json } => DaemonDreamAction::Apply {
                        run_id: run_id.clone(),
                        json: *json,
                    },
                    DaemonDreamSubcommand::Discard { run_id, json } => DaemonDreamAction::Discard {
                        run_id: run_id.clone(),
                        json: *json,
                    },
                    DaemonDreamSubcommand::History { json } => {
                        DaemonDreamAction::History { json: *json }
                    }
                    DaemonDreamSubcommand::Rollback {
                        target_revision,
                        json,
                    } => DaemonDreamAction::Rollback {
                        target_revision: *target_revision,
                        json: *json,
                    },
                }),
                force: *force,
                focus: focus.clone(),
                dry_run: *dry_run,
                json: *json,
            },
            DaemonCommand::Logs { lines, follow } => Self::Logs {
                lines: *lines,
                follow: *follow,
            },
            DaemonCommand::Doctor { online, json } => Self::Doctor {
                online: *online,
                json: *json,
            },
            DaemonCommand::Signals { command } => Self::Signals {
                command: match command {
                    DaemonSignalsCommand::List { json } => {
                        DaemonSignalsAction::List { json: *json }
                    }
                    DaemonSignalsCommand::Test {
                        rule_id,
                        text,
                        title,
                        sender_bot,
                        sender_ids,
                        guest_mention_bot,
                        json,
                    } => DaemonSignalsAction::Test {
                        rule_id: rule_id.clone(),
                        text: text.clone(),
                        title: title.clone(),
                        sender_bot: *sender_bot,
                        sender_ids: sender_ids.clone(),
                        guest_mention_bot: *guest_mention_bot,
                        json: *json,
                    },
                    DaemonSignalsCommand::Pause { rule_id, json } => DaemonSignalsAction::Pause {
                        rule_id: rule_id.clone(),
                        json: *json,
                    },
                    DaemonSignalsCommand::Resume { rule_id, json } => DaemonSignalsAction::Resume {
                        rule_id: rule_id.clone(),
                        json: *json,
                    },
                },
            },
        }
    }
}
