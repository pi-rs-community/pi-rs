use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use pi_coding::load_offline_model_catalog;
use pi_daemon::{
    DaemonError, DaemonIpcClient, DaemonStore, SCHEMA_VERSION, SIGNALS_CONFIG_FILE_NAME,
    load_signals_config, redact_sensitive_text,
};
use pi_plugin::{AbortHandle, AbortSignal};
use pi_plugin_budget::{
    AgentDirSubscriptionClassifier, BudgetConfigStore, BudgetRule, BudgetService, BudgetStore,
    ConfigLoadState, FileBudgetConfigStore, InMemoryBudgetStore, ResolvedCycle, SqliteBudgetStore,
    SystemClock, resolve_rule_cycle, resolve_timezone,
};
use serde::Serialize;

use super::daemon::{
    CHANNELS_CONFIG_FILE_NAME, collect_known_secrets, load_channels_config, resolve_agent_dir_only,
    wait_for_termination_signal,
};
use super::daemon_service::inspect_service_status;
use crate::cli::{Cli, resolve_app_config};

const TAIL_CHUNK_BYTES: usize = 64 * 1024;
const MAX_TAIL_READ_BYTES: u64 = 16 * 1024 * 1024;
const FOLLOW_POLL_INTERVAL: Duration = Duration::from_millis(150);
const FOLLOW_SLEEP_STEP: Duration = Duration::from_millis(25);
const MAX_PENDING_LINE_BYTES: usize = 1024 * 1024;
const MAX_ROTATED_ARCHIVE_LOOKBACK: usize = 5;
const ONLINE_PROBE_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CheckLevel {
    Pass,
    Warn,
    Fail,
}

impl CheckLevel {
    fn label(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Warn => "WARN",
            Self::Fail => "FAIL",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DoctorCheck {
    pub(crate) id: &'static str,
    pub(crate) status: CheckLevel,
    pub(crate) summary: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) details: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DoctorReport {
    pub(crate) overall: CheckLevel,
    pub(crate) checks: Vec<DoctorCheck>,
}

pub(crate) async fn run_logs(cli: &Cli, lines: usize, follow: bool) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let log_path = agent_dir.join("daemon").join("daemon.log");

    if !follow {
        match fs::symlink_metadata(&log_path) {
            Err(err) if err.kind() == ErrorKind::NotFound => {
                eprintln!(
                    "No daemon log found at {} (daemon has not started yet).",
                    log_path.display()
                );
                return Ok(0);
            }
            Err(err) => {
                return Err(format!("failed inspecting {}: {err}", log_path.display()));
            }
            Ok(_) => {}
        }

        let tailed = read_last_n_lines(&log_path, lines)?;
        let mut stdout = std::io::stdout().lock();
        for line in tailed {
            if let Err(err) = writeln!(stdout, "{line}") {
                if err.kind() == ErrorKind::BrokenPipe {
                    return Ok(0);
                }
                return Err(format!("failed writing log output: {err}"));
            }
        }
        if let Err(err) = stdout.flush()
            && err.kind() != ErrorKind::BrokenPipe
        {
            return Err(format!("failed flushing log output: {err}"));
        }
        return Ok(0);
    }

    let (abort_handle, cancel_signal) = AbortHandle::new();
    let signal_task = tokio::spawn({
        let abort_handle = abort_handle.clone();
        async move {
            wait_for_termination_signal().await;
            abort_handle.abort();
        }
    });

    let follow_res = tokio::task::spawn_blocking(move || {
        let mut stdout = std::io::stdout().lock();
        follow_log_stream(&log_path, lines, &mut stdout, cancel_signal)
    })
    .await
    .map_err(|err| format!("log follow task failed: {err}"))?;

    abort_handle.abort();
    signal_task.abort();
    follow_res?;
    Ok(0)
}

pub(crate) async fn run_doctor(cli: &Cli, online: bool, json_output: bool) -> Result<i32, String> {
    let config = resolve_app_config(cli)?;
    let report = collect_doctor_report(&config, online).await;

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        print!("{}", render_doctor_report_text(&report));
    }

    Ok(if report.overall == CheckLevel::Fail {
        1
    } else {
        0
    })
}

fn try_open_readonly_nofollow(path: &Path) -> Result<Option<File>, String> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "refusing to read {}: symbolic links are not allowed",
                    path.display()
                ));
            }
            if !meta.is_file() {
                return Err(format!(
                    "refusing to read {}: expected a regular file",
                    path.display()
                ));
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(format!("failed inspecting {}: {err}", path.display())),
    }

    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
    }
    let file = match opts.open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(format!("failed opening {}: {err}", path.display())),
    };
    let opened_meta = file
        .metadata()
        .map_err(|err| format!("failed inspecting opened {}: {err}", path.display()))?;
    if !opened_meta.is_file() {
        return Err(format!(
            "refusing to read {}: expected a regular file",
            path.display()
        ));
    }
    Ok(Some(file))
}

pub(crate) fn read_last_n_lines(path: &Path, lines: usize) -> Result<Vec<String>, String> {
    let Some(mut file) = try_open_readonly_nofollow(path)? else {
        return Ok(Vec::new());
    };
    if lines == 0 {
        return Ok(Vec::new());
    }
    let len = file
        .metadata()
        .map_err(|err| format!("failed inspecting {}: {err}", path.display()))?
        .len();
    read_last_n_lines_within(&mut file, len, lines)
}

fn read_last_n_lines_within(
    file: &mut File,
    file_len: u64,
    lines: usize,
) -> Result<Vec<String>, String> {
    if file_len == 0 || lines == 0 {
        return Ok(Vec::new());
    }

    file.seek(SeekFrom::Start(file_len - 1))
        .map_err(|err| format!("failed seeking log tail: {err}"))?;
    let mut last_byte = [0_u8; 1];
    file.read_exact(&mut last_byte)
        .map_err(|err| format!("failed reading log tail byte: {err}"))?;
    let scan_end = if last_byte[0] == b'\n' {
        file_len - 1
    } else {
        file_len
    };
    if scan_end == 0 {
        return Ok(Vec::new());
    }

    let min_cursor = scan_end.saturating_sub(MAX_TAIL_READ_BYTES);
    let mut cursor = scan_end;
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut newline_count = 0usize;

    while cursor > min_cursor && newline_count < lines {
        let step = u64::try_from(TAIL_CHUNK_BYTES)
            .unwrap_or(u64::MAX)
            .min(cursor - min_cursor);
        let start = cursor - step;
        file.seek(SeekFrom::Start(start))
            .map_err(|err| format!("failed seeking log chunk: {err}"))?;
        let mut buf = vec![0_u8; usize::try_from(step).unwrap_or(TAIL_CHUNK_BYTES)];
        file.read_exact(&mut buf)
            .map_err(|err| format!("failed reading log chunk: {err}"))?;
        newline_count += buf.iter().filter(|&&b| b == b'\n').count();
        chunks.push(buf);
        cursor = start;
    }

    let total_len: usize = chunks.iter().map(Vec::len).sum();
    let mut combined = Vec::with_capacity(total_len);
    for chunk in chunks.into_iter().rev() {
        combined.extend_from_slice(&chunk);
    }

    let mut start_idx = 0usize;
    if newline_count >= lines {
        let mut seen = 0usize;
        for (idx, &byte) in combined.iter().enumerate().rev() {
            if byte == b'\n' {
                seen += 1;
                if seen == lines {
                    start_idx = idx + 1;
                    break;
                }
            }
        }
    }

    let out = combined[start_idx..]
        .split(|&b| b == b'\n')
        .map(|raw_line| {
            let trimmed = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
            String::from_utf8_lossy(trimmed).into_owned()
        })
        .collect();
    Ok(out)
}

struct FollowedFile {
    file: File,
    offset: u64,
    #[cfg(unix)]
    identity: (u64, u64),
    pending_line: Vec<u8>,
}

#[cfg(unix)]
fn unix_file_identity(meta: &fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    (meta.dev(), meta.ino())
}

fn write_log_line(out: &mut dyn Write, raw_line: &[u8]) -> Result<bool, String> {
    let trimmed = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
    let text = String::from_utf8_lossy(trimmed);
    match writeln!(out, "{text}") {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == ErrorKind::BrokenPipe => Ok(false),
        Err(err) => Err(format!("failed writing followed log line: {err}")),
    }
}

fn flush_out(out: &mut dyn Write) -> Result<bool, String> {
    match out.flush() {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == ErrorKind::BrokenPipe => Ok(false),
        Err(err) => Err(format!("failed flushing log output: {err}")),
    }
}

fn drain_followed_handle(state: &mut FollowedFile, out: &mut dyn Write) -> Result<bool, String> {
    let mut chunk = [0_u8; 8192];
    let mut wrote_any = false;

    loop {
        match state.file.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                state.offset = state.offset.saturating_add(n as u64);
                state.pending_line.extend_from_slice(&chunk[..n]);

                while let Some(pos) = state.pending_line.iter().position(|&b| b == b'\n') {
                    let line: Vec<u8> = state.pending_line.drain(..=pos).collect();
                    let line_body = &line[..line.len().saturating_sub(1)];
                    if !write_log_line(out, line_body)? {
                        return Ok(false);
                    }
                    wrote_any = true;
                }

                if state.pending_line.len() >= MAX_PENDING_LINE_BYTES {
                    let chunk_line = std::mem::take(&mut state.pending_line);
                    if !write_log_line(out, &chunk_line)? {
                        return Ok(false);
                    }
                    wrote_any = true;
                }
            }
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => return Err(format!("failed reading daemon log: {err}")),
        }
    }

    if wrote_any && !flush_out(out)? {
        return Ok(false);
    }
    Ok(true)
}

fn flush_pending_partial_line(
    state: &mut FollowedFile,
    out: &mut dyn Write,
) -> Result<bool, String> {
    if state.pending_line.is_empty() {
        return Ok(true);
    }
    let remainder = std::mem::take(&mut state.pending_line);
    if !write_log_line(out, &remainder)? {
        return Ok(false);
    }
    flush_out(out)
}

enum FollowOpen {
    Opened(FollowedFile),
    NotFound,
    BrokenPipe,
}

fn open_followed_at(
    path: &Path,
    emit_initial_lines: Option<usize>,
    out: &mut dyn Write,
) -> Result<FollowOpen, String> {
    let Some(mut file) = try_open_readonly_nofollow(path)? else {
        return Ok(FollowOpen::NotFound);
    };
    let meta = file
        .metadata()
        .map_err(|err| format!("failed inspecting {}: {err}", path.display()))?;
    let len = meta.len();

    let offset = if let Some(initial_lines) = emit_initial_lines {
        if initial_lines > 0 {
            let lines = read_last_n_lines_within(&mut file, len, initial_lines)?;
            for line in lines {
                match writeln!(out, "{line}") {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::BrokenPipe => {
                        return Ok(FollowOpen::BrokenPipe);
                    }
                    Err(err) => return Err(format!("failed writing initial log tail: {err}")),
                }
            }
            if !flush_out(out)? {
                return Ok(FollowOpen::BrokenPipe);
            }
        }
        file.seek(SeekFrom::Start(len))
            .map_err(|err| format!("failed seeking {}: {err}", path.display()))?;
        len
    } else {
        file.seek(SeekFrom::Start(0))
            .map_err(|err| format!("failed seeking {}: {err}", path.display()))?;
        0
    };

    Ok(FollowOpen::Opened(FollowedFile {
        file,
        offset,
        #[cfg(unix)]
        identity: unix_file_identity(&meta),
        pending_line: Vec::new(),
    }))
}

#[cfg(unix)]
fn rotated_archive_path(log_path: &Path, index: usize) -> std::path::PathBuf {
    let mut os = log_path.as_os_str().to_os_string();
    os.push(format!(".{index}"));
    std::path::PathBuf::from(os)
}

#[cfg(unix)]
fn drain_missed_rotated_archives(
    log_path: &Path,
    prior_identity: (u64, u64),
    out: &mut dyn Write,
) -> Result<bool, String> {
    let mut matched_index = None;
    for idx in 1..=MAX_ROTATED_ARCHIVE_LOOKBACK {
        let archive = rotated_archive_path(log_path, idx);
        let Ok(meta) = fs::symlink_metadata(&archive) else {
            continue;
        };
        if !meta.file_type().is_symlink()
            && meta.is_file()
            && unix_file_identity(&meta) == prior_identity
        {
            matched_index = Some(idx);
            break;
        }
    }

    let Some(k) = matched_index else {
        return Ok(true);
    };
    for idx in (1..k).rev() {
        let archive = rotated_archive_path(log_path, idx);
        match open_followed_at(&archive, None, out)? {
            FollowOpen::Opened(mut archived_state) => {
                if !drain_followed_handle(&mut archived_state, out)?
                    || !flush_pending_partial_line(&mut archived_state, out)?
                {
                    return Ok(false);
                }
            }
            FollowOpen::NotFound => {}
            FollowOpen::BrokenPipe => return Ok(false),
        }
    }
    Ok(true)
}

pub(crate) fn follow_log_stream(
    path: &Path,
    initial_lines: usize,
    out: &mut dyn Write,
    cancel: AbortSignal,
) -> Result<(), String> {
    let mut followed = match open_followed_at(path, Some(initial_lines), out)? {
        FollowOpen::Opened(file) => Some(file),
        FollowOpen::NotFound => None,
        FollowOpen::BrokenPipe => return Ok(()),
    };

    loop {
        if cancel.is_aborted() {
            if let Some(ref mut state) = followed {
                let _ = drain_followed_handle(state, out)?;
                let _ = flush_pending_partial_line(state, out)?;
            }
            return Ok(());
        }

        let mut slept = Duration::ZERO;
        while slept < FOLLOW_POLL_INTERVAL && !cancel.is_aborted() {
            let step = FOLLOW_SLEEP_STEP.min(FOLLOW_POLL_INTERVAL - slept);
            std::thread::sleep(step);
            slept += step;
        }

        match fs::symlink_metadata(path) {
            Ok(path_meta) => {
                if path_meta.file_type().is_symlink() {
                    return Err(format!(
                        "refusing to follow {}: symbolic links are not allowed",
                        path.display()
                    ));
                }
                if !path_meta.is_file() {
                    return Err(format!(
                        "refusing to follow {}: expected a regular file",
                        path.display()
                    ));
                }

                if let Some(ref mut state) = followed {
                    if !drain_followed_handle(state, out)? {
                        return Ok(());
                    }

                    let rotated = {
                        #[cfg(unix)]
                        {
                            unix_file_identity(&path_meta) != state.identity
                        }
                        #[cfg(not(unix))]
                        {
                            false
                        }
                    };

                    if rotated {
                        // Drain any last bytes appended to the old inode right before `rename()`.
                        if !drain_followed_handle(state, out)?
                            || !flush_pending_partial_line(state, out)?
                        {
                            return Ok(());
                        }
                        #[cfg(unix)]
                        if !drain_missed_rotated_archives(path, state.identity, out)? {
                            return Ok(());
                        }
                        followed = match open_followed_at(path, None, out)? {
                            FollowOpen::Opened(mut fresh) => {
                                if !drain_followed_handle(&mut fresh, out)? {
                                    return Ok(());
                                }
                                Some(fresh)
                            }
                            FollowOpen::NotFound => None,
                            FollowOpen::BrokenPipe => return Ok(()),
                        };
                    } else if path_meta.len() < state.offset {
                        if !flush_pending_partial_line(state, out)? {
                            return Ok(());
                        }
                        state
                            .file
                            .seek(SeekFrom::Start(0))
                            .map_err(|err| format!("failed seeking {}: {err}", path.display()))?;
                        state.offset = 0;
                        if !drain_followed_handle(state, out)? {
                            return Ok(());
                        }
                    }
                } else {
                    followed = match open_followed_at(path, None, out)? {
                        FollowOpen::Opened(mut fresh) => {
                            if !drain_followed_handle(&mut fresh, out)? {
                                return Ok(());
                            }
                            Some(fresh)
                        }
                        FollowOpen::NotFound => None,
                        FollowOpen::BrokenPipe => return Ok(()),
                    };
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                // During rotation window (`rename` -> `open`) or before creation, keep draining old fd if open.
                if let Some(ref mut state) = followed
                    && !drain_followed_handle(state, out)?
                {
                    return Ok(());
                }
            }
            Err(err) => return Err(format!("failed inspecting {}: {err}", path.display())),
        }
    }
}

pub(crate) async fn collect_doctor_report(
    config: &pi_coding::Config,
    online: bool,
) -> DoctorReport {
    let agent_dir = &config.agent_dir;
    let known_secrets = collect_known_secrets(agent_dir, None, config.api_key.as_deref());

    let mut checks = Vec::with_capacity(if online { 8 } else { 7 });
    checks.push(check_permissions(agent_dir));
    checks.push(check_channels_config(agent_dir, &known_secrets));
    checks.push(check_state_db(agent_dir, &known_secrets));
    checks.push(check_budget(agent_dir, &known_secrets));
    checks.push(check_models(config, &known_secrets));
    checks.push(check_os_service(agent_dir, &known_secrets).await);
    checks.push(check_runtime_process(agent_dir, &known_secrets).await);

    if online {
        checks.push(check_feishu_online(agent_dir, &known_secrets).await);
    }

    let overall = checks
        .iter()
        .map(|c| c.status)
        .max()
        .unwrap_or(CheckLevel::Pass);

    DoctorReport { overall, checks }
}

fn escalate(current: &mut CheckLevel, next: CheckLevel) {
    if next > *current {
        *current = next;
    }
}

fn check_private_path(
    path: &Path,
    label: &str,
    expect_dir: bool,
    expected_mode: u32,
    required: bool,
    status: &mut CheckLevel,
    details: &mut Vec<String>,
) {
    match fs::symlink_metadata(path) {
        Err(err) if err.kind() == ErrorKind::NotFound => {
            if required {
                escalate(status, CheckLevel::Warn);
                details.push(format!(
                    "{label} ({}) does not exist yet (created on first daemon start)",
                    path.display()
                ));
            } else {
                details.push(format!("{label} ({}) not created yet", path.display()));
            }
        }
        Err(err) => {
            escalate(status, CheckLevel::Fail);
            details.push(format!(
                "failed inspecting {label} ({}): {err}",
                path.display()
            ));
        }
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                escalate(status, CheckLevel::Fail);
                details.push(format!(
                    "{label} ({}) must not be a symbolic link",
                    path.display()
                ));
                return;
            }
            if expect_dir && !meta.is_dir() {
                escalate(status, CheckLevel::Fail);
                details.push(format!("{label} ({}) is not a directory", path.display()));
                return;
            }
            if !expect_dir && !meta.is_file() {
                #[cfg(unix)]
                let is_socket = {
                    use std::os::unix::fs::FileTypeExt;
                    meta.file_type().is_socket()
                };
                #[cfg(not(unix))]
                let is_socket = false;

                if !(label == "daemon.sock" && is_socket) {
                    escalate(status, CheckLevel::Fail);
                    details.push(format!(
                        "{label} ({}) is not a regular file",
                        path.display()
                    ));
                    return;
                }
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = meta.permissions().mode() & 0o777;
                if (mode & 0o077) != 0 {
                    escalate(status, CheckLevel::Fail);
                    details.push(format!(
                        "{label} ({}) has overly permissive mode {:04o}; fix with `chmod {:03o} {}`",
                        path.display(),
                        mode,
                        expected_mode,
                        path.display()
                    ));
                } else if mode != expected_mode {
                    escalate(status, CheckLevel::Warn);
                    details.push(format!(
                        "{label} ({}) has mode {:04o} (expected {:04o})",
                        path.display(),
                        mode,
                        expected_mode
                    ));
                } else {
                    details.push(format!("{label}: ok ({:04o})", mode));
                }
            }
            #[cfg(not(unix))]
            {
                let _ = expected_mode;
                details.push(format!("{label}: ok"));
            }
        }
    }
}

fn check_permissions(agent_dir: &Path) -> DoctorCheck {
    let mut status = CheckLevel::Pass;
    let mut details = Vec::new();

    match fs::symlink_metadata(agent_dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                escalate(&mut status, CheckLevel::Fail);
                details.push(format!(
                    "agent_dir ({}) must not be a symbolic link",
                    agent_dir.display()
                ));
            } else if !meta.is_dir() {
                escalate(&mut status, CheckLevel::Fail);
                details.push(format!(
                    "agent_dir ({}) is not a directory",
                    agent_dir.display()
                ));
            } else {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let mode = meta.permissions().mode() & 0o777;
                    if (mode & 0o022) != 0 {
                        escalate(&mut status, CheckLevel::Fail);
                        details.push(format!(
                            "agent_dir ({}) has group/world-writable mode {:04o}",
                            agent_dir.display(),
                            mode
                        ));
                    }
                }
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            escalate(&mut status, CheckLevel::Warn);
            details.push(format!(
                "agent_dir ({}) does not exist yet",
                agent_dir.display()
            ));
        }
        Err(err) => {
            escalate(&mut status, CheckLevel::Fail);
            details.push(format!(
                "failed inspecting agent_dir ({}): {err}",
                agent_dir.display()
            ));
        }
    }

    let daemon_dir = agent_dir.join("daemon");
    check_private_path(
        &daemon_dir,
        "daemon",
        true,
        0o700,
        true,
        &mut status,
        &mut details,
    );
    check_private_path(
        &daemon_dir.join("home"),
        "daemon/home",
        true,
        0o700,
        false,
        &mut status,
        &mut details,
    );
    check_private_path(
        &daemon_dir.join("daemon.log"),
        "daemon.log",
        false,
        0o600,
        false,
        &mut status,
        &mut details,
    );
    check_private_path(
        &daemon_dir.join("state.db"),
        "state.db",
        false,
        0o600,
        false,
        &mut status,
        &mut details,
    );
    check_private_path(
        &daemon_dir.join("daemon.sock"),
        "daemon.sock",
        false,
        0o600,
        false,
        &mut status,
        &mut details,
    );

    let signals_path = agent_dir.join(SIGNALS_CONFIG_FILE_NAME);
    if !matches!(fs::symlink_metadata(&signals_path), Err(ref err) if err.kind() == ErrorKind::NotFound)
    {
        check_private_path(
            &signals_path,
            SIGNALS_CONFIG_FILE_NAME,
            false,
            0o600,
            false,
            &mut status,
            &mut details,
        );
    }
    let playbooks_dir = daemon_dir.join("home").join("playbooks");
    if !matches!(fs::symlink_metadata(&playbooks_dir), Err(ref err) if err.kind() == ErrorKind::NotFound)
    {
        check_private_path(
            &playbooks_dir,
            "daemon/home/playbooks",
            true,
            0o700,
            false,
            &mut status,
            &mut details,
        );
    }

    let summary = match status {
        CheckLevel::Pass => format!(
            "private daemon permissions verified under {}",
            daemon_dir.display()
        ),
        CheckLevel::Warn => format!("daemon permissions warnings under {}", daemon_dir.display()),
        CheckLevel::Fail => format!(
            "insecure or invalid daemon paths under {}",
            daemon_dir.display()
        ),
    };

    DoctorCheck {
        id: "permissions",
        status,
        summary,
        details,
    }
}

fn check_channels_config(agent_dir: &Path, known_secrets: &[String]) -> DoctorCheck {
    let channels_path = agent_dir.join(CHANNELS_CONFIG_FILE_NAME);
    let mut details = Vec::new();
    let mut file_present = false;
    let mut mode_warn = false;

    if let Ok(meta) = fs::symlink_metadata(&channels_path) {
        file_present = true;
        if !meta.file_type().is_symlink() && meta.is_file() {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = meta.permissions().mode() & 0o777;
                if mode == 0o600 {
                    details.push(format!("{} permissions: 0600", channels_path.display()));
                } else if (mode & 0o077) == 0 {
                    mode_warn = true;
                    details.push(format!(
                        "{} permissions: {:04o} (expected 0600)",
                        channels_path.display(),
                        mode
                    ));
                }
            }
        }
    }

    let signals_path = agent_dir.join(SIGNALS_CONFIG_FILE_NAME);
    let mut signals_present = false;
    let mut signals_mode_warn = false;
    match fs::symlink_metadata(&signals_path) {
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Ok(meta) => {
            signals_present = true;
            if !meta.file_type().is_symlink() && meta.is_file() {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let mode = meta.permissions().mode() & 0o777;
                    if mode == 0o600 {
                        details.push(format!("{} permissions: 0600", signals_path.display()));
                    } else if (mode & 0o077) == 0 {
                        signals_mode_warn = true;
                        details.push(format!(
                            "{} permissions: {:04o} (expected 0600)",
                            signals_path.display(),
                            mode
                        ));
                    }
                }
            }
        }
        Err(_) => {
            signals_present = true;
        }
    }
    let signals_validation = if signals_present {
        Some(load_signals_config(agent_dir))
    } else {
        None
    };

    match load_channels_config(agent_dir) {
        Err(err) => {
            let safe_err = redact_sensitive_text(&err, known_secrets);
            if let Some(Err(sig_err)) = signals_validation {
                let safe_sig = redact_sensitive_text(&sig_err.to_string(), known_secrets);
                details.push(format!("{SIGNALS_CONFIG_FILE_NAME}: invalid ({safe_sig})"));
            }
            DoctorCheck {
                id: "channels_config",
                status: CheckLevel::Fail,
                summary: format!("invalid channel configuration: {safe_err}"),
                details,
            }
        }
        Ok(loaded) => {
            if let Some(Err(sig_err)) = signals_validation {
                let safe_err = redact_sensitive_text(&sig_err.to_string(), known_secrets);
                return DoctorCheck {
                    id: "channels_config",
                    status: CheckLevel::Fail,
                    summary: format!(
                        "invalid {SIGNALS_CONFIG_FILE_NAME} configuration: {safe_err}"
                    ),
                    details,
                };
            }
            if let Some(Ok(Some(sig_cfg))) = signals_validation {
                let enabled_rules = sig_cfg.rules.iter().filter(|r| r.enabled).count();
                details.push(format!(
                    "{SIGNALS_CONFIG_FILE_NAME}: valid ({} rule(s), {enabled_rules} enabled)",
                    sig_cfg.rules.len()
                ));
            }
            let mut effective_mode_warn = mode_warn || signals_mode_warn;

            if loaded.dreaming_fallback.is_some()
                && !pi_plugin_memory_wiki::memory_json_has_explicit_wiki_dreaming(agent_dir)
                    .unwrap_or(false)
            {
                effective_mode_warn = true;
                details.push(
                    "legacy `daemon.dreaming` found in channels.json; migrate Dreaming settings to `<agent-dir>/memory.json` under `providers.wiki.dreaming`".to_owned(),
                );
            }

            if let Some(mode) = loaded.daemon_permission_mode {
                details.push(format!("daemon.permissionMode: {}", mode.as_str()));
            }
            details.push(format!(
                "daemon.dreaming.enabled: {}",
                loaded.dreaming.enabled
            ));

            if let Some(feishu) = loaded.feishu {
                let base_url = feishu
                    .resolve_base_url()
                    .unwrap_or_else(|_| feishu.domain.clone());
                let secret_source = match feishu.app_secret_env.as_deref() {
                    Some(var_name) => format!("appSecretEnv (`{}` set)", var_name.trim()),
                    None => "inline appSecret (redacted)".to_owned(),
                };
                details.push(format!("feishu.appId: {}", feishu.app_id));
                details.push(format!("feishu.baseUrl: {base_url}"));
                details.push(format!("feishu.secretSource: {secret_source}"));
                let source_label = if file_present {
                    "channels.json"
                } else {
                    "environment variables"
                };
                let status = if effective_mode_warn {
                    CheckLevel::Warn
                } else {
                    CheckLevel::Pass
                };
                DoctorCheck {
                    id: "channels_config",
                    status,
                    summary: format!(
                        "{source_label} valid; Feishu enabled (appId: {}, domain: {})",
                        feishu.app_id, feishu.domain
                    ),
                    details,
                }
            } else if file_present {
                let status = if effective_mode_warn {
                    CheckLevel::Warn
                } else {
                    CheckLevel::Pass
                };
                DoctorCheck {
                    id: "channels_config",
                    status,
                    summary: "channels.json valid; Feishu channel disabled/unconfigured".to_owned(),
                    details,
                }
            } else {
                DoctorCheck {
                    id: "channels_config",
                    status: CheckLevel::Warn,
                    summary: "channels.json absent and FEISHU_APP_ID unset (only local-webhook available if configured)".to_owned(),
                    details,
                }
            }
        }
    }
}

fn check_state_db(agent_dir: &Path, known_secrets: &[String]) -> DoctorCheck {
    let daemon_dir = agent_dir.join("daemon");
    match DaemonStore::inspect_readonly(&daemon_dir) {
        Err(err) => {
            let safe_err = redact_sensitive_text(&err.to_string(), known_secrets);
            let details = match err {
                DaemonError::InsecurePath(_) | DaemonError::FatalStorage(_) => {
                    vec![format!("path: {}", daemon_dir.join("state.db").display())]
                }
                _ => Vec::new(),
            };
            DoctorCheck {
                id: "state_db",
                status: CheckLevel::Fail,
                summary: format!("state.db inspection failed: {safe_err}"),
                details,
            }
        }
        Ok(info) => {
            if !info.exists {
                return DoctorCheck {
                    id: "state_db",
                    status: CheckLevel::Warn,
                    summary: format!(
                        "state.db not created yet at {} (initialized on first daemon start)",
                        info.db_path.display()
                    ),
                    details: Vec::new(),
                };
            }
            if !info.quick_check.eq_ignore_ascii_case("ok") {
                return DoctorCheck {
                    id: "state_db",
                    status: CheckLevel::Fail,
                    summary: format!("SQLite PRAGMA quick_check failed: {}", info.quick_check),
                    details: vec![format!("path: {}", info.db_path.display())],
                };
            }
            if info.schema_version > SCHEMA_VERSION {
                return DoctorCheck {
                    id: "state_db",
                    status: CheckLevel::Fail,
                    summary: format!(
                        "unsupported state.db schema v{} (supported <= v{SCHEMA_VERSION})",
                        info.schema_version
                    ),
                    details: vec![format!("path: {}", info.db_path.display())],
                };
            }

            let mut details = vec![format!("path: {}", info.db_path.display())];
            if info.paired_channels.is_empty() {
                details.push(
                    "paired owners: 0 (run `pi daemon pair <channel>` to bind an owner)".to_owned(),
                );
            } else {
                details.push(format!(
                    "paired channels ({}): {}",
                    info.paired_owners,
                    info.paired_channels.join(", ")
                ));
            }

            if info.schema_version < SCHEMA_VERSION {
                DoctorCheck {
                    id: "state_db",
                    status: CheckLevel::Warn,
                    summary: format!(
                        "SQLite quick_check ok, schema v{} < v{SCHEMA_VERSION} (will migrate on next start), {} paired owner(s)",
                        info.schema_version, info.paired_owners
                    ),
                    details,
                }
            } else {
                DoctorCheck {
                    id: "state_db",
                    status: CheckLevel::Pass,
                    summary: format!(
                        "SQLite quick_check ok (schema v{}, {} paired owner(s))",
                        info.schema_version, info.paired_owners
                    ),
                    details,
                }
            }
        }
    }
}

fn check_budget(agent_dir: &Path, known_secrets: &[String]) -> DoctorCheck {
    let budget_json = agent_dir.join("budget.json");
    let budget_db = agent_dir.join("budget.db");

    for (path, label) in [(&budget_json, "budget.json"), (&budget_db, "budget.db")] {
        match fs::symlink_metadata(path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return DoctorCheck {
                        id: "budget",
                        status: CheckLevel::Fail,
                        summary: format!(
                            "{label} ({}) must not be a symbolic link",
                            path.display()
                        ),
                        details: Vec::new(),
                    };
                }
                if !meta.is_file() {
                    return DoctorCheck {
                        id: "budget",
                        status: CheckLevel::Fail,
                        summary: format!("{label} ({}) is not a regular file", path.display()),
                        details: Vec::new(),
                    };
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => {
                return DoctorCheck {
                    id: "budget",
                    status: CheckLevel::Fail,
                    summary: format!("failed inspecting {label} ({}): {err}", path.display()),
                    details: Vec::new(),
                };
            }
        }
    }

    let config_store = Arc::new(FileBudgetConfigStore::new(&budget_json));
    let db_exists = budget_db.is_file();

    match config_store.load() {
        ConfigLoadState::FailedStartup(err) => DoctorCheck {
            id: "budget",
            status: CheckLevel::Fail,
            summary: format!(
                "budget config error (budget gate fails closed): {}",
                redact_sensitive_text(&err, known_secrets)
            ),
            details: Vec::new(),
        },
        ConfigLoadState::Inactive => {
            if db_exists {
                if let Err(err) = SqliteBudgetStore::open_readonly(&budget_db) {
                    return DoctorCheck {
                        id: "budget",
                        status: CheckLevel::Fail,
                        summary: format!(
                            "budget.db validation failed: {}",
                            redact_sensitive_text(&err, known_secrets)
                        ),
                        details: Vec::new(),
                    };
                }
                DoctorCheck {
                    id: "budget",
                    status: CheckLevel::Pass,
                    summary: "budget gate inactive (budget.db verified healthy)".to_owned(),
                    details: Vec::new(),
                }
            } else {
                DoctorCheck {
                    id: "budget",
                    status: CheckLevel::Pass,
                    summary: "budget gate inactive (no budget.json configured)".to_owned(),
                    details: Vec::new(),
                }
            }
        }
        ConfigLoadState::Active {
            config: budget_cfg,
            stale_warning,
        } => {
            let store: Arc<dyn BudgetStore> = if db_exists {
                match SqliteBudgetStore::open_readonly(&budget_db) {
                    Ok(ro) => Arc::new(ro),
                    Err(err) => {
                        return DoctorCheck {
                            id: "budget",
                            status: CheckLevel::Fail,
                            summary: format!(
                                "budget.db validation failed (budget gate fails closed): {}",
                                redact_sensitive_text(&err, known_secrets)
                            ),
                            details: Vec::new(),
                        };
                    }
                }
            } else {
                Arc::new(InMemoryBudgetStore::new())
            };

            let tz = match resolve_timezone(budget_cfg.timezone.as_deref()) {
                Ok(tz) => tz,
                Err(err) => {
                    return DoctorCheck {
                        id: "budget",
                        status: CheckLevel::Fail,
                        summary: format!(
                            "invalid budget timezone: {}",
                            redact_sensitive_text(&err, known_secrets)
                        ),
                        details: Vec::new(),
                    };
                }
            };

            let clock = Arc::new(SystemClock);
            let now_ms = pi_plugin_budget::Clock::now_ms(clock.as_ref());
            let service = BudgetService::new(
                config_store,
                Ok(Arc::clone(&store)),
                clock,
                Arc::new(AgentDirSubscriptionClassifier::new(agent_dir)),
            );

            let mut status = CheckLevel::Pass;
            let mut details = Vec::new();
            if let Some(warn) = stale_warning {
                escalate(&mut status, CheckLevel::Warn);
                details.push(redact_sensitive_text(&warn, known_secrets));
            }
            if !db_exists {
                details.push("budget.db not created yet ($0.00 recorded spend)".to_owned());
            }

            let mut max_pct = 0.0_f64;
            let mut circuit_breaker = false;
            let mut eval_rules: Vec<(String, String, Option<&str>, &BudgetRule)> = Vec::new();
            if let Some(ref g) = budget_cfg.global {
                eval_rules.push(("global".to_owned(), "global".to_owned(), None, g));
            }
            for (provider_id, rule) in &budget_cfg.providers {
                eval_rules.push((
                    format!("provider:{provider_id}"),
                    format!("provider '{provider_id}'"),
                    Some(provider_id.as_str()),
                    rule,
                ));
            }

            for (scope_key, scope_label, provider_filter, rule) in eval_rules {
                match resolve_rule_cycle(rule, tz, now_ms) {
                    Err(err) => {
                        return DoctorCheck {
                            id: "budget",
                            status: CheckLevel::Fail,
                            summary: format!(
                                "invalid budget rule ({scope_label}): {}",
                                redact_sensitive_text(&err, known_secrets)
                            ),
                            details,
                        };
                    }
                    Ok(ResolvedCycle::Scheduled { start_label, .. }) => {
                        details.push(format!(
                            "{scope_label}: scheduled (starts {start_label}), limit ${:.2}",
                            rule.limit_usd
                        ));
                    }
                    Ok(ResolvedCycle::Expired { ended_label, .. }) => {
                        escalate(&mut status, CheckLevel::Warn);
                        circuit_breaker = true;
                        details.push(format!(
                            "{scope_label}: cycle expired on {ended_label} (autoRenew=false) — circuit breaker active"
                        ));
                    }
                    Ok(ResolvedCycle::Active(cycle)) => {
                        let raw_spend = match store.sum_spend(
                            provider_filter,
                            cycle.start_ms,
                            cycle.end_exclusive_ms,
                        ) {
                            Ok(v) => v,
                            Err(err) => {
                                return DoctorCheck {
                                    id: "budget",
                                    status: CheckLevel::Fail,
                                    summary: format!(
                                        "budget ledger query failed: {}",
                                        redact_sensitive_text(&err, known_secrets)
                                    ),
                                    details,
                                };
                            }
                        };
                        let cal = match store.sum_calibrations(&scope_key, cycle.start_ms) {
                            Ok(v) => v,
                            Err(err) => {
                                return DoctorCheck {
                                    id: "budget",
                                    status: CheckLevel::Fail,
                                    summary: format!(
                                        "budget calibration query failed: {}",
                                        redact_sensitive_text(&err, known_secrets)
                                    ),
                                    details,
                                };
                            }
                        };
                        let cycle_spend = (raw_spend + cal).max(0.0);
                        let cycle_pct = if rule.limit_usd > 0.0 {
                            (cycle_spend / rule.limit_usd) * 100.0
                        } else {
                            100.0
                        };
                        max_pct = max_pct.max(cycle_pct);
                        if cycle_pct >= 100.0 {
                            escalate(&mut status, CheckLevel::Warn);
                            circuit_breaker = true;
                            details.push(format!(
                                "{scope_label}: ${cycle_spend:.2} / ${:.2} ({cycle_pct:.0}%) — circuit breaker triggered (>= 100%)",
                                rule.limit_usd
                            ));
                        } else if cycle_pct >= 80.0 || cycle_pct >= budget_cfg.warn_at * 100.0 {
                            escalate(&mut status, CheckLevel::Warn);
                            details.push(format!(
                                "{scope_label}: ${cycle_spend:.2} / ${:.2} ({cycle_pct:.0}%) — warning threshold reached",
                                rule.limit_usd
                            ));
                        }

                        if let (Some(win), Some((w_start, w_end))) =
                            (&rule.window, cycle.window_bounds)
                        {
                            let w_end_excl = w_end.saturating_add(1).min(cycle.end_exclusive_ms);
                            if let Ok(w_raw) = store.sum_spend(provider_filter, w_start, w_end_excl)
                            {
                                let w_spend = w_raw.max(0.0);
                                let w_pct = if win.limit_usd > 0.0 {
                                    (w_spend / win.limit_usd) * 100.0
                                } else {
                                    100.0
                                };
                                max_pct = max_pct.max(w_pct);
                                if w_pct >= 100.0 {
                                    escalate(&mut status, CheckLevel::Warn);
                                    circuit_breaker = true;
                                    details.push(format!(
                                        "{scope_label} {} window: ${w_spend:.2} / ${:.2} ({w_pct:.0}%) — circuit breaker triggered",
                                        win.length, win.limit_usd
                                    ));
                                } else if w_pct >= 80.0 || w_pct >= budget_cfg.warn_at * 100.0 {
                                    escalate(&mut status, CheckLevel::Warn);
                                    details.push(format!(
                                        "{scope_label} {} window: ${w_spend:.2} / ${:.2} ({w_pct:.0}%)",
                                        win.length, win.limit_usd
                                    ));
                                }
                            }
                        }
                    }
                }
            }

            if let Ok(report_text) = service.status_report() {
                for line in report_text.lines() {
                    let trimmed = line.trim();
                    if trimmed.is_empty()
                        || trimmed.starts_with("Budget gate:")
                        || trimmed.starts_with("Warning:")
                    {
                        continue;
                    }
                    let clean = redact_sensitive_text(trimmed, known_secrets);
                    if !clean.is_empty() && !details.contains(&clean) {
                        details.push(clean);
                    }
                }
            }

            let summary = if circuit_breaker {
                format!(
                    "budget circuit breaker triggered ({max_pct:.0}% usage; paid API turns blocked)"
                )
            } else if status == CheckLevel::Warn {
                format!("budget usage at {max_pct:.0}% (warning threshold reached)")
            } else {
                format!("budget gate active ({max_pct:.0}% peak cycle usage)")
            };

            DoctorCheck {
                id: "budget",
                status,
                summary,
                details,
            }
        }
    }
}

fn check_models(config: &pi_coding::Config, known_secrets: &[String]) -> DoctorCheck {
    let models_path = config.agent_dir.join("models.json");
    match fs::symlink_metadata(&models_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return DoctorCheck {
                    id: "models",
                    status: CheckLevel::Fail,
                    summary: format!(
                        "models.json ({}) must not be a symbolic link",
                        models_path.display()
                    ),
                    details: Vec::new(),
                };
            }
            if !meta.is_file() {
                return DoctorCheck {
                    id: "models",
                    status: CheckLevel::Fail,
                    summary: format!(
                        "models.json ({}) is not a regular file",
                        models_path.display()
                    ),
                    details: Vec::new(),
                };
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return DoctorCheck {
                id: "models",
                status: CheckLevel::Fail,
                summary: format!(
                    "failed inspecting models.json ({}): {err}",
                    models_path.display()
                ),
                details: Vec::new(),
            };
        }
    }

    let snapshot = load_offline_model_catalog(config);
    let diagnostics: Vec<String> = snapshot
        .diagnostics
        .iter()
        .map(|d| redact_sensitive_text(d, known_secrets))
        .collect();
    let default_model = snapshot
        .default_provider
        .as_ref()
        .zip(snapshot.default_model.as_ref())
        .map(|(p, m)| format!("{p}/{m}"));

    let mut details = Vec::new();
    if !snapshot.scoped_models.is_empty() {
        details.push(format!("scoped models: {}", snapshot.scoped_models.len()));
    }
    details.extend(diagnostics.iter().cloned());

    if snapshot.entries.is_empty() {
        let has_models_file_error = models_path.is_file()
            && diagnostics.iter().any(|d| {
                let lower = d.to_ascii_lowercase();
                lower.contains("models.json")
                    || lower.contains("failed to read")
                    || lower.contains("json")
            });
        return DoctorCheck {
            id: "models",
            status: if has_models_file_error {
                CheckLevel::Fail
            } else {
                CheckLevel::Warn
            },
            summary: if has_models_file_error {
                "models.json failed offline validation (0 models available)".to_owned()
            } else {
                "no offline models available with configured credentials".to_owned()
            },
            details,
        };
    }

    if !diagnostics.is_empty() {
        return DoctorCheck {
            id: "models",
            status: CheckLevel::Warn,
            summary: format!(
                "{} offline model(s) loaded with diagnostics{}",
                snapshot.entries.len(),
                default_model
                    .as_deref()
                    .map(|m| format!("; default `{m}`"))
                    .unwrap_or_default()
            ),
            details,
        };
    }

    match default_model {
        Some(default) => DoctorCheck {
            id: "models",
            status: CheckLevel::Pass,
            summary: format!(
                "{} offline model(s) available; default `{default}`",
                snapshot.entries.len()
            ),
            details,
        },
        None => DoctorCheck {
            id: "models",
            status: CheckLevel::Warn,
            summary: format!(
                "{} offline model(s) available, but no default model resolved",
                snapshot.entries.len()
            ),
            details,
        },
    }
}

async fn check_os_service(agent_dir: &Path, known_secrets: &[String]) -> DoctorCheck {
    let report = inspect_service_status(agent_dir).await;
    let mut status = CheckLevel::Pass;
    let mut details = vec![
        format!("platform: {}", report.platform),
        format!(
            "service: {} ({})",
            report.service_name,
            report.unit_path.display()
        ),
    ];

    if let Some(ref err) = report.service_error {
        escalate(&mut status, CheckLevel::Fail);
        let safe_err = redact_sensitive_text(err, known_secrets);
        details.push(format!("service-error.txt: {safe_err}"));
    }

    if report.installed {
        details.push(format!("loaded: {}", report.loaded));
        if !report.loaded {
            escalate(&mut status, CheckLevel::Warn);
        }
        match &report.installed_binary {
            Some(bin) => {
                if !report.binary_exists {
                    escalate(&mut status, CheckLevel::Fail);
                    details.push(format!(
                        "installed binary missing on disk: {} (run `pi daemon service install`)",
                        bin.display()
                    ));
                } else if !report.binary_matches_current {
                    escalate(&mut status, CheckLevel::Warn);
                    details.push(format!(
                        "installed binary {} differs from current binary {}",
                        bin.display(),
                        report.current_binary.display()
                    ));
                } else {
                    details.push(format!("binary matches current: {}", bin.display()));
                }
            }
            None => {
                escalate(&mut status, CheckLevel::Warn);
                details.push("could not parse installed binary path from service unit".to_owned());
            }
        }
        if let Some(ref linger) = report.linger {
            details.push(format!(
                "Linux Linger ({}): {}",
                linger.user, linger.enabled
            ));
            if !linger.enabled {
                escalate(&mut status, CheckLevel::Warn);
                if let Some(ref hint) = linger.remediation {
                    details.push(hint.clone());
                }
            }
        }
    } else {
        details.push(
            "OS user service not installed (optional; install with `pi daemon service install`)"
                .to_owned(),
        );
    }

    let summary = if let Some(ref err) = report.service_error {
        let safe_err = redact_sensitive_text(err, known_secrets);
        format!("OS service recorded fatal error: {safe_err}")
    } else if !report.installed {
        format!(
            "OS user service not installed ({}, manual/direct mode)",
            report.platform
        )
    } else if status == CheckLevel::Fail {
        format!("OS service `{}` has fatal issues", report.service_name)
    } else if status == CheckLevel::Warn {
        format!(
            "OS service `{}` installed with warnings (loaded: {})",
            report.service_name, report.loaded
        )
    } else {
        format!(
            "OS service `{}` installed and healthy (loaded: {})",
            report.service_name, report.loaded
        )
    };

    DoctorCheck {
        id: "os_service",
        status,
        summary,
        details,
    }
}

async fn check_runtime_process(agent_dir: &Path, known_secrets: &[String]) -> DoctorCheck {
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    let sock_path = client.socket_path().to_path_buf();

    if let Ok(meta) = fs::symlink_metadata(&sock_path)
        && meta.file_type().is_symlink()
    {
        return DoctorCheck {
            id: "runtime_process",
            status: CheckLevel::Fail,
            summary: format!(
                "daemon.sock ({}) must not be a symbolic link",
                sock_path.display()
            ),
            details: vec![format!("socket: {}", sock_path.display())],
        };
    }

    match client.status().await {
        Ok(status) => {
            let mut check_status = CheckLevel::Pass;
            let mut details = vec![
                format!("socket: {}", status.socket_path.display()),
                format!("channelGeneration: {}", status.channel_generation),
                format!(
                    "inbox: {} pending, {} claimed, {} completed",
                    status.inbox.pending, status.inbox.claimed, status.inbox.completed
                ),
                format!(
                    "outbox: {} pending, {} quiet-held, {} delivered, {} local-retained, {} dead-letter",
                    status.outbox.pending,
                    status.outbox.held_for_quiet_hours,
                    status.outbox.delivered,
                    status.outbox.local_retained,
                    status.outbox.dead_letter
                ),
                format!(
                    "activeInMemorySessions: {}",
                    status.active_in_memory_sessions
                ),
            ];
            if let Some(mode) = status.permission_mode {
                details.push(format!("permissionMode: {mode}"));
            }
            if status.outbox.dead_letter > 0 {
                escalate(&mut check_status, CheckLevel::Warn);
            }
            for diag in &status.channel_diagnostics {
                escalate(&mut check_status, CheckLevel::Warn);
                let msg = redact_sensitive_text(&diag.message, known_secrets);
                details.push(format!("channel diagnostic [{}]: {msg}", diag.channel_id));
            }
            let summary = format!(
                "daemon running (pid {}, uptime {}s, channels: [{}], pending approvals: {}, dead letters: {})",
                status.pid,
                status.uptime_ms / 1_000,
                status.active_channels.join(", "),
                status.pending_approvals,
                status.outbox.dead_letter
            );
            DoctorCheck {
                id: "runtime_process",
                status: check_status,
                summary,
                details,
            }
        }
        Err(DaemonError::Io(io_err))
            if matches!(
                io_err.kind(),
                ErrorKind::NotFound | ErrorKind::ConnectionRefused
            ) =>
        {
            let (check_status, stale_note) = match fs::symlink_metadata(&sock_path) {
                Ok(meta) if meta.file_type().is_symlink() => (
                    CheckLevel::Fail,
                    " (daemon.sock is a symbolic link — symlinks are not allowed)",
                ),
                Ok(_) => (CheckLevel::Warn, " (stale daemon.sock present)"),
                Err(_) => (CheckLevel::Warn, ""),
            };
            DoctorCheck {
                id: "runtime_process",
                status: check_status,
                summary: format!("daemon is not running{stale_note}; start with `pi daemon start`"),
                details: vec![format!("socket: {}", sock_path.display())],
            }
        }
        Err(err) => {
            let safe_err = redact_sensitive_text(&err.to_string(), known_secrets);
            DoctorCheck {
                id: "runtime_process",
                status: CheckLevel::Fail,
                summary: format!("failed querying daemon runtime over IPC: {safe_err}"),
                details: vec![format!("socket: {}", sock_path.display())],
            }
        }
    }
}

async fn check_feishu_online(agent_dir: &Path, known_secrets: &[String]) -> DoctorCheck {
    let loaded = match load_channels_config(agent_dir) {
        Ok(cfg) => cfg,
        Err(err) => {
            return DoctorCheck {
                id: "feishu_online",
                status: CheckLevel::Fail,
                summary: format!(
                    "cannot run online Feishu probe: {}",
                    redact_sensitive_text(&err, known_secrets)
                ),
                details: Vec::new(),
            };
        }
    };

    let Some(feishu_opts) = loaded.feishu else {
        return DoctorCheck {
            id: "feishu_online",
            status: CheckLevel::Warn,
            summary: "Feishu channel not configured or disabled; skipped online probe".to_owned(),
            details: Vec::new(),
        };
    };

    let mut all_secrets = known_secrets.to_vec();
    if let Ok(resolved) = feishu_opts.resolve_app_secret()
        && !all_secrets.iter().any(|s| s == &resolved)
    {
        all_secrets.push(resolved);
    }

    let (abort_handle, cancel_signal) = AbortHandle::new();
    let probe_res = tokio::time::timeout(
        ONLINE_PROBE_TIMEOUT,
        pi_plugin_feishu::probe_connectivity(&feishu_opts, cancel_signal),
    )
    .await;

    let report = match probe_res {
        Ok(report) => report,
        Err(_) => {
            abort_handle.abort();
            return DoctorCheck {
                id: "feishu_online",
                status: CheckLevel::Fail,
                summary: format!(
                    "Feishu online probe timed out after {}s",
                    ONLINE_PROBE_TIMEOUT.as_secs()
                ),
                details: Vec::new(),
            };
        }
    };

    let base_url = redact_sensitive_text(&report.base_url, &all_secrets);
    let bot_id = report
        .bot_open_id
        .as_deref()
        .map(|id| redact_sensitive_text(id, &all_secrets));
    let details: Vec<String> = report
        .steps
        .iter()
        .map(|step| {
            let clean_detail = redact_sensitive_text(&step.detail, &all_secrets);
            let outcome = if step.ok { "ok" } else { "FAILED" };
            format!(
                "{}: {outcome} ({}ms) — {clean_detail}",
                step.name, step.latency_ms
            )
        })
        .collect();

    let status = if report.ok {
        CheckLevel::Pass
    } else {
        CheckLevel::Fail
    };
    let summary = if report.ok {
        format!(
            "Feishu online probe passed ({base_url}, bot_open_id: {})",
            bot_id.as_deref().unwrap_or("unknown")
        )
    } else {
        format!("Feishu online probe failed ({base_url})")
    };

    DoctorCheck {
        id: "feishu_online",
        status,
        summary,
        details,
    }
}

pub(crate) fn render_doctor_report_text(report: &DoctorReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "pi daemon doctor — overall: {}\n",
        report.overall.label()
    ));
    for check in &report.checks {
        out.push_str(&format!(
            "[{}] {}: {}\n",
            check.status.label(),
            check.id,
            check.summary
        ));
        for detail in &check.details {
            out.push_str(&format!("      - {detail}\n"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use std::fs::{self, OpenOptions};
    use std::io::{self, Write};
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use axum::http::StatusCode;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use chrono::Utc;
    use pi_daemon::{DaemonLogOptions, DaemonLogWriter, DaemonStore, PrivateDaemonDir};
    use pi_plugin::AbortHandle;
    use pi_plugin::channel::{ChannelLogLevel, ThreadKey};
    use pi_plugin_budget::{BudgetStore, SpendEvent, SqliteBudgetStore};
    use serde_json::json;
    use tokio::net::TcpListener;

    use super::{
        CheckLevel, collect_doctor_report, follow_log_stream, read_last_n_lines,
        render_doctor_report_text,
    };
    use crate::cli::{Cli, CliCommand, DaemonCommand, split_extension_flags};

    #[derive(Clone, Default)]
    struct SharedBufWriter {
        inner: Arc<Mutex<Vec<u8>>>,
    }

    impl SharedBufWriter {
        fn snapshot(&self) -> String {
            let guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            String::from_utf8_lossy(&guard).into_owned()
        }
    }

    impl Write for SharedBufWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn daemon_logs_and_doctor_cli_flags_parse_cleanly() {
        let (logs_args, logs_ext) = split_extension_flags(vec![
            "daemon".to_owned(),
            "logs".to_owned(),
            "-n".to_owned(),
            "42".to_owned(),
            "-f".to_owned(),
        ]);
        assert!(logs_ext.is_empty());
        let parsed_logs = Cli::try_parse_pi_from(logs_args).expect("parse daemon logs");
        assert!(matches!(
            parsed_logs.command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Logs {
                    lines: 42,
                    follow: true,
                }
            })
        ));

        let (default_logs_args, _) =
            split_extension_flags(vec!["daemon".to_owned(), "logs".to_owned()]);
        let parsed_default_logs =
            Cli::try_parse_pi_from(default_logs_args).expect("parse default daemon logs");
        assert!(matches!(
            parsed_default_logs.command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Logs {
                    lines: 100,
                    follow: false,
                }
            })
        ));

        let (doc_args, doc_ext) = split_extension_flags(vec![
            "daemon".to_owned(),
            "doctor".to_owned(),
            "--online".to_owned(),
            "--json".to_owned(),
        ]);
        assert!(doc_ext.is_empty());
        let parsed_doc = Cli::try_parse_pi_from(doc_args).expect("parse daemon doctor");
        assert!(matches!(
            parsed_doc.command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Doctor {
                    online: true,
                    json: true,
                }
            })
        ));
    }

    #[test]
    fn tail_last_n_lines_handles_missing_empty_and_multibyte_utf8_logs() {
        let temp = tempfile::tempdir().unwrap();
        let missing = temp.path().join("missing.log");
        assert_eq!(
            read_last_n_lines(&missing, 100).unwrap(),
            Vec::<String>::new()
        );
        assert!(!missing.exists());

        let empty = temp.path().join("empty.log");
        fs::write(&empty, b"").unwrap();
        assert_eq!(read_last_n_lines(&empty, 10).unwrap(), Vec::<String>::new());

        // > 70 KiB file spanning chunk boundaries with multibyte UTF-8 and invalid UTF-8 bytes.
        let large = temp.path().join("multibyte.log");
        let mut raw = Vec::new();
        for idx in 0..1_200 {
            let line = format!("line-{idx:04} 守护进程日志 🚀 alpha-beta-gamma-padding\n");
            raw.extend_from_slice(line.as_bytes());
        }
        raw.extend_from_slice("倒数第二行 中文Boundary 🎯\r\n".as_bytes());
        raw.extend_from_slice(b"final-\xff\xfe-invalid-bytes");
        fs::write(&large, &raw).unwrap();

        assert_eq!(read_last_n_lines(&large, 0).unwrap(), Vec::<String>::new());
        let tail = read_last_n_lines(&large, 3).unwrap();
        assert_eq!(
            tail,
            vec![
                "line-1199 守护进程日志 🚀 alpha-beta-gamma-padding".to_owned(),
                "倒数第二行 中文Boundary 🎯".to_owned(),
                "final-\u{FFFD}\u{FFFD}-invalid-bytes".to_owned(),
            ]
        );
    }

    #[test]
    fn follow_log_stream_continues_seamlessly_across_rotation_and_truncation() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
        let log_writer = DaemonLogWriter::open(
            &daemon_dir,
            DaemonLogOptions::default()
                .with_max_bytes(128)
                .with_max_archives(3),
        )
        .unwrap();
        let log_path = daemon_dir.log_path();

        log_writer.write_entry(ChannelLogLevel::Info, "test", "seed-line-00");

        let shared_buf = SharedBufWriter::default();
        let mut writer_clone = shared_buf.clone();
        let (abort, cancel) = AbortHandle::new();
        let path_for_thread = log_path.clone();

        let follower = std::thread::spawn(move || {
            follow_log_stream(&path_for_thread, 1, &mut writer_clone, cancel)
        });

        let wait_until = |needle: &str| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if shared_buf.snapshot().contains(needle) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            panic!(
                "timed out waiting for `{needle}` in followed output:\n{}",
                shared_buf.snapshot()
            );
        };

        wait_until("seed-line-00");

        // Write 6 entries (~82 bytes each -> rotates daemon.log > 3 times with max_bytes=128),
        // including a 2-entry burst between polls plus paced writes across poll intervals.
        for idx in 1..=6 {
            log_writer.write_entry(
                ChannelLogLevel::Info,
                "rotate.test",
                &format!("post-rotation-entry-{idx:02}-padding-0123456789abcdef"),
            );
            if idx != 2 {
                wait_until(&format!("post-rotation-entry-{idx:02}"));
            }
        }

        // Now verify in-place truncation + invalid UTF-8 bytes tolerance.
        {
            let mut truncated = OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(&log_path)
                .unwrap();
            truncated
                .write_all(b"after-truncate-ok\nbad-utf8-\xff\xfe-line\n")
                .unwrap();
            truncated.flush().unwrap();
        }
        wait_until("bad-utf8-\u{FFFD}\u{FFFD}-line");

        abort.abort();
        let res = follower.join().expect("follower thread must not panic");
        assert!(res.is_ok(), "follow_log_stream returned error: {res:?}");

        let output = shared_buf.snapshot();
        for idx in 1..=6 {
            let marker = format!("post-rotation-entry-{idx:02}");
            assert!(
                output.contains(&marker),
                "missing `{marker}` across rotation:\n{output}"
            );
        }
        assert!(output.contains("after-truncate-ok"));
        assert!(output.contains("bad-utf8-\u{FFFD}\u{FFFD}-line"));
    }

    fn write_0600_file(path: &PathBuf, contents: &str) {
        fs::write(path, contents).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        }
    }

    #[tokio::test]
    async fn doctor_offline_reports_all_7_checks_and_surfaces_service_error_and_budget_thresholds()
    {
        const APP_SECRET_SENTINEL: &str = "sec_doctor_offline_secret_998877";

        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        let work_dir = root.join("work");
        fs::create_dir_all(&work_dir).unwrap();

        // Keep PrivateDaemonDir + DaemonStore alive to prove doctor works while daemon holds lock!
        let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
        let home_dir = daemon_dir.path().join("home");
        fs::create_dir_all(&home_dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&home_dir, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let log_writer = DaemonLogWriter::open(&daemon_dir, DaemonLogOptions::default()).unwrap();
        log_writer.write_entry(ChannelLogLevel::Info, "doctor.test", "ok");
        let store = DaemonStore::open(&daemon_dir).unwrap();
        let pairing = pi_daemon::PairingService::new(store.clone());
        pairing
            .bind_owner(
                "feishu",
                "ou_owner_doc",
                &ThreadKey::new("feishu", "oc_doc"),
                true,
                1_000,
            )
            .unwrap();

        write_0600_file(
            &agent_dir.join("channels.json"),
            &serde_json::to_string_pretty(&json!({
                "feishu": {
                    "enabled": true,
                    "domain": "feishu",
                    "appId": "cli_doctor_offline",
                    "appSecret": APP_SECRET_SENTINEL
                }
            }))
            .unwrap(),
        );

        write_0600_file(
            &agent_dir.join("models.json"),
            &serde_json::to_string_pretty(&json!({
                "providers": {
                    "offline-doc": {
                        "baseUrl": "http://127.0.0.1:9/v1",
                        "api": "openai-completions",
                        "apiKey": "fixture-key",
                        "models": [{ "id": "doc-model", "name": "Doc Model" }]
                    }
                }
            }))
            .unwrap(),
        );
        fs::write(
            agent_dir.join("settings.json"),
            serde_json::to_string_pretty(&json!({
                "defaultProvider": "offline-doc",
                "defaultModel": "doc-model"
            }))
            .unwrap(),
        )
        .unwrap();

        // Budget at 85% of $100 active cycle covering today.
        let today = Utc::now().date_naive();
        let start = today.format("%Y-%m-%d").to_string();
        let end = (today + chrono::Days::new(7))
            .format("%Y-%m-%d")
            .to_string();
        write_0600_file(
            &agent_dir.join("budget.json"),
            &serde_json::to_string_pretty(&json!({
                "enabled": true,
                "warnAt": 0.8,
                "timezone": "UTC",
                "global": {
                    "start": start,
                    "end": end,
                    "autoRenew": true,
                    "limitUsd": 100.0
                }
            }))
            .unwrap(),
        );
        let budget_store = SqliteBudgetStore::open(agent_dir.join("budget.db")).unwrap();
        budget_store
            .record_spend(&SpendEvent {
                timestamp_ms: Utc::now().timestamp_millis(),
                provider_id: "offline-doc".to_owned(),
                model_id: "doc-model".to_owned(),
                is_subscription: false,
                session_id: Some("s1".to_owned()),
                run_id: None,
                origin: "daemon".to_owned(),
                input_tokens: 1000,
                output_tokens: 500,
                cache_read_tokens: 0,
                cache_write_tokens: 0,
                cost_usd: 85.0,
                cost_from_provider: false,
            })
            .unwrap();

        // Write service-error.txt (even containing sentinel secret to ensure redaction).
        write_0600_file(
            &daemon_dir.path().join("service-error.txt"),
            &format!(
                "fatal daemon exit (code 78): simulated storage failure {APP_SECRET_SENTINEL}"
            ),
        );

        let config = pi_coding::Config::new(work_dir, agent_dir.clone());
        let started = Instant::now();
        let report = collect_doctor_report(&config, false).await;
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(1),
            "offline doctor must finish in <1s, took {elapsed:?}"
        );

        let ids: Vec<&str> = report.checks.iter().map(|c| c.id).collect();
        assert_eq!(
            ids,
            vec![
                "permissions",
                "channels_config",
                "state_db",
                "budget",
                "models",
                "os_service",
                "runtime_process",
            ]
        );

        let perms = report
            .checks
            .iter()
            .find(|c| c.id == "permissions")
            .unwrap();
        assert_eq!(perms.status, CheckLevel::Pass, "perms: {perms:?}");

        let state_db = report.checks.iter().find(|c| c.id == "state_db").unwrap();
        assert_eq!(state_db.status, CheckLevel::Pass, "state_db: {state_db:?}");
        assert!(state_db.summary.contains('1'));

        let budget_85 = report.checks.iter().find(|c| c.id == "budget").unwrap();
        assert_eq!(
            budget_85.status,
            CheckLevel::Warn,
            "budget 85%: {budget_85:?}"
        );
        assert!(
            budget_85.summary.contains("85%")
                || budget_85.details.iter().any(|d| d.contains("85%")),
            "budget 85% must report 85%: {budget_85:?}"
        );

        let os_service = report.checks.iter().find(|c| c.id == "os_service").unwrap();
        assert!(
            matches!(os_service.status, CheckLevel::Fail | CheckLevel::Warn),
            "os_service must surface service-error.txt as Fail/Warn: {os_service:?}"
        );
        let service_blob = format!("{} {}", os_service.summary, os_service.details.join(" "));
        assert!(
            service_blob.contains("simulated storage failure"),
            "os_service must surface service-error.txt content: {service_blob}"
        );

        let json_str = serde_json::to_string_pretty(&report).unwrap();
        let text_str = render_doctor_report_text(&report);
        assert!(
            !json_str.contains(APP_SECRET_SENTINEL),
            "JSON output leaked app_secret: {json_str}"
        );
        assert!(
            !text_str.contains(APP_SECRET_SENTINEL),
            "Text output leaked app_secret: {text_str}"
        );

        // Also test >= 100% budget circuit breaker note.
        budget_store
            .record_spend(&SpendEvent {
                timestamp_ms: Utc::now().timestamp_millis(),
                provider_id: "offline-doc".to_owned(),
                model_id: "doc-model".to_owned(),
                is_subscription: false,
                session_id: Some("s2".to_owned()),
                run_id: None,
                origin: "daemon".to_owned(),
                input_tokens: 1000,
                output_tokens: 500,
                cache_read_tokens: 0,
                cache_write_tokens: 0,
                cost_usd: 20.0,
                cost_from_provider: false,
            })
            .unwrap();
        let report_105 = collect_doctor_report(&config, false).await;
        let budget_105 = report_105.checks.iter().find(|c| c.id == "budget").unwrap();
        assert_eq!(budget_105.status, CheckLevel::Warn);
        let budget_blob = format!("{} {}", budget_105.summary, budget_105.details.join(" "));
        assert!(
            budget_blob.to_ascii_lowercase().contains("circuit breaker")
                || budget_blob.contains("105%"),
            "105% budget must note circuit breaker: {budget_105:?}"
        );

        drop(store);
        drop(daemon_dir);
    }

    #[tokio::test]
    async fn doctor_online_probes_mock_feishu_and_returns_bot_open_id_redacted() {
        const ONLINE_SECRET: &str = "sec_online_doctor_secret_1122";
        const ONLINE_TOKEN: &str = "t-doctor-secret-token-4455";

        let app = Router::new()
            .route(
                "/open-apis/auth/v3/tenant_access_token/internal",
                post(|| async move {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "tenant_access_token": ONLINE_TOKEN,
                            "expire": 7200
                        })),
                    )
                }),
            )
            .route(
                "/open-apis/bot/v3/info",
                get(|| async {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "bot": {
                                "open_id": "ou_bot_doctor",
                                "app_name": "Doctor Mock Bot"
                            }
                        })),
                    )
                }),
            )
            .route(
                "/callback/ws/endpoint",
                post(|| async {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": {
                                "URL": "wss://mock.feishu.local/ws/v2?service_id=77",
                                "ClientConfig": {
                                    "ReconnectCount": -1,
                                    "ReconnectInterval": 120,
                                    "ReconnectNonce": 30,
                                    "PingInterval": 120
                                }
                            }
                        })),
                    )
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        let work_dir = root.join("work");
        fs::create_dir_all(&work_dir).unwrap();

        let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
        let home_dir = daemon_dir.path().join("home");
        fs::create_dir_all(&home_dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&home_dir, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let store = DaemonStore::open(&daemon_dir).unwrap();
        drop(store);
        drop(daemon_dir);

        write_0600_file(
            &agent_dir.join("channels.json"),
            &serde_json::to_string_pretty(&json!({
                "feishu": {
                    "enabled": true,
                    "domain": base_url,
                    "appId": "cli_doctor_online",
                    "appSecret": ONLINE_SECRET
                }
            }))
            .unwrap(),
        );
        write_0600_file(
            &agent_dir.join("models.json"),
            &serde_json::to_string_pretty(&json!({
                "providers": {
                    "offline-doc": {
                        "baseUrl": "http://127.0.0.1:9/v1",
                        "api": "openai-completions",
                        "apiKey": "fixture-key",
                        "models": [{ "id": "doc-model", "name": "Doc Model" }]
                    }
                }
            }))
            .unwrap(),
        );

        let config = pi_coding::Config::new(work_dir, agent_dir);
        let report = collect_doctor_report(&config, true).await;
        server_task.abort();

        let online_check = report
            .checks
            .iter()
            .find(|c| c.id == "feishu_online")
            .expect("feishu_online check must be present with --online");
        assert_eq!(online_check.status, CheckLevel::Pass, "{online_check:?}");
        let online_blob = format!(
            "{} {}",
            online_check.summary,
            online_check.details.join(" ")
        );
        assert!(
            online_blob.contains("ou_bot_doctor"),
            "feishu_online check must contain bot_open_id: {online_blob}"
        );

        let json_str = serde_json::to_string_pretty(&report).unwrap();
        let text_str = render_doctor_report_text(&report);
        assert!(!json_str.contains(ONLINE_SECRET));
        assert!(!json_str.contains(ONLINE_TOKEN));
        assert!(!text_str.contains(ONLINE_SECRET));
        assert!(!text_str.contains(ONLINE_TOKEN));
        assert_ne!(report.overall, CheckLevel::Fail, "{report:?}");
    }

    #[tokio::test]
    async fn doctor_is_non_mutating_on_fresh_dir_and_flags_permissive_modes_without_leaks() {
        const PERM_SECRET: &str = "sec_perm_leak_test_654321";

        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let fresh_agent = root.join("fresh-agent");
        let work_dir = root.join("work");
        fs::create_dir_all(&fresh_agent).unwrap();
        fs::create_dir_all(&work_dir).unwrap();

        // Active budget.json without budget.db yet must NOT create budget.db or daemon/.
        let today = Utc::now().date_naive();
        write_0600_file(
            &fresh_agent.join("budget.json"),
            &serde_json::to_string_pretty(&json!({
                "enabled": true,
                "timezone": "UTC",
                "global": {
                    "start": today.format("%Y-%m-%d").to_string(),
                    "end": (today + chrono::Days::new(7)).format("%Y-%m-%d").to_string(),
                    "limitUsd": 50.0
                }
            }))
            .unwrap(),
        );

        let fresh_cfg = pi_coding::Config::new(work_dir.clone(), fresh_agent.clone());
        let fresh_report = collect_doctor_report(&fresh_cfg, false).await;
        assert_ne!(fresh_report.overall, CheckLevel::Fail, "{fresh_report:?}");
        assert!(!fresh_agent.join("daemon").exists());
        assert!(!fresh_agent.join("budget.db").exists());

        // Now verify loose 0755 daemon dir & 0644 channels.json fail cleanly without leaking secrets.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let bad_daemon = fresh_agent.join("daemon");
            fs::create_dir_all(&bad_daemon).unwrap();
            fs::set_permissions(&bad_daemon, fs::Permissions::from_mode(0o755)).unwrap();

            let bad_channels = fresh_agent.join("channels.json");
            fs::write(
                &bad_channels,
                serde_json::to_string_pretty(&json!({
                    "feishu": {
                        "enabled": true,
                        "appId": "cli_perm",
                        "appSecret": PERM_SECRET
                    }
                }))
                .unwrap(),
            )
            .unwrap();
            fs::set_permissions(&bad_channels, fs::Permissions::from_mode(0o644)).unwrap();

            let bad_report = collect_doctor_report(&fresh_cfg, false).await;
            assert_eq!(bad_report.overall, CheckLevel::Fail);
            assert_eq!(
                bad_report
                    .checks
                    .iter()
                    .find(|c| c.id == "permissions")
                    .unwrap()
                    .status,
                CheckLevel::Fail
            );
            assert_eq!(
                bad_report
                    .checks
                    .iter()
                    .find(|c| c.id == "channels_config")
                    .unwrap()
                    .status,
                CheckLevel::Fail
            );
            let json_str = serde_json::to_string(&bad_report).unwrap();
            assert!(!json_str.contains(PERM_SECRET));
        }
    }

    #[tokio::test]
    async fn doctor_refuses_non_regular_models_json_directory_and_fifo_without_blocking() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        let work_dir = root.join("work");
        fs::create_dir_all(&agent_dir).unwrap();
        fs::create_dir_all(&work_dir).unwrap();

        let models_path = agent_dir.join("models.json");
        fs::create_dir(&models_path).unwrap();
        let cfg = pi_coding::Config::new(work_dir, agent_dir);
        let dir_report = collect_doctor_report(&cfg, false).await;
        let dir_models = dir_report.checks.iter().find(|c| c.id == "models").unwrap();
        assert_eq!(dir_models.status, CheckLevel::Fail, "{dir_models:?}");
        assert!(
            dir_models.summary.contains("not a regular file"),
            "{dir_models:?}"
        );
        fs::remove_dir(&models_path).unwrap();

        #[cfg(unix)]
        {
            let status = std::process::Command::new("mkfifo")
                .arg(&models_path)
                .status()
                .expect("create FIFO at models.json");
            assert!(status.success(), "mkfifo failed: {status}");

            let started = Instant::now();
            let fifo_report = collect_doctor_report(&cfg, false).await;
            assert!(
                started.elapsed() < Duration::from_secs(1),
                "doctor check_models blocked on FIFO!"
            );
            let fifo_models = fifo_report
                .checks
                .iter()
                .find(|c| c.id == "models")
                .unwrap();
            assert_eq!(fifo_models.status, CheckLevel::Fail, "{fifo_models:?}");
            assert!(
                fifo_models.summary.contains("not a regular file"),
                "{fifo_models:?}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn logs_and_doctor_refuse_symlinks_and_detect_dangling_socket_symlink() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        let work_dir = root.join("work");
        fs::create_dir_all(&work_dir).unwrap();
        let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
        let decoy = root.join("decoy.txt");
        write_0600_file(&decoy, "decoy contents\n");

        // 1. Symlinked daemon.log refused by read_last_n_lines, follow_log_stream, and doctor.
        let log_path = daemon_dir.log_path();
        symlink(&decoy, &log_path).unwrap();
        let tail_err = read_last_n_lines(&log_path, 10).expect_err("symlink daemon.log must fail");
        assert!(tail_err.contains("symbolic link"), "{tail_err}");
        let mut buf = SharedBufWriter::default();
        let (_abort, cancel) = AbortHandle::new();
        let follow_err = follow_log_stream(&log_path, 10, &mut buf, cancel)
            .expect_err("follow symlink daemon.log must fail");
        assert!(follow_err.contains("symbolic link"), "{follow_err}");
        drop(daemon_dir);

        let cfg = pi_coding::Config::new(work_dir, agent_dir.clone());
        let log_report = collect_doctor_report(&cfg, false).await;
        let perms = log_report
            .checks
            .iter()
            .find(|c| c.id == "permissions")
            .unwrap();
        assert_eq!(perms.status, CheckLevel::Fail, "{perms:?}");
        assert!(
            perms.details.iter().any(|d| d.contains("symbolic link")),
            "{perms:?}"
        );
        fs::remove_file(&log_path).unwrap();

        // 2. Symlinked budget.json refused by doctor budget check.
        let budget_json = agent_dir.join("budget.json");
        symlink(&decoy, &budget_json).unwrap();
        let bjson_report = collect_doctor_report(&cfg, false).await;
        let bjson_check = bjson_report
            .checks
            .iter()
            .find(|c| c.id == "budget")
            .unwrap();
        assert_eq!(bjson_check.status, CheckLevel::Fail, "{bjson_check:?}");
        assert!(
            bjson_check.summary.contains("symbolic link"),
            "{bjson_check:?}"
        );
        fs::remove_file(&budget_json).unwrap();

        // 3. Symlinked budget.db refused by doctor budget check.
        let budget_db = agent_dir.join("budget.db");
        symlink(&decoy, &budget_db).unwrap();
        let bdb_report = collect_doctor_report(&cfg, false).await;
        let bdb_check = bdb_report.checks.iter().find(|c| c.id == "budget").unwrap();
        assert_eq!(bdb_check.status, CheckLevel::Fail, "{bdb_check:?}");
        assert!(bdb_check.summary.contains("symbolic link"), "{bdb_check:?}");
        fs::remove_file(&budget_db).unwrap();

        // 4. Real budget.db with symlinked budget.db-wal refused by doctor budget check.
        {
            let store = SqliteBudgetStore::open(&budget_db).unwrap();
            store
                .record_spend(&SpendEvent {
                    timestamp_ms: Utc::now().timestamp_millis(),
                    provider_id: "openai".to_owned(),
                    model_id: "m".to_owned(),
                    is_subscription: false,
                    session_id: None,
                    run_id: None,
                    origin: "daemon".to_owned(),
                    input_tokens: 1,
                    output_tokens: 1,
                    cache_read_tokens: 0,
                    cache_write_tokens: 0,
                    cost_usd: 1.0,
                    cost_from_provider: false,
                })
                .unwrap();
        }
        let budget_wal = agent_dir.join("budget.db-wal");
        let _ = fs::remove_file(&budget_wal);
        symlink(&decoy, &budget_wal).unwrap();
        let wal_report = collect_doctor_report(&cfg, false).await;
        let wal_check = wal_report.checks.iter().find(|c| c.id == "budget").unwrap();
        assert_eq!(wal_check.status, CheckLevel::Fail, "{wal_check:?}");
        assert!(wal_check.summary.contains("symbolic link"), "{wal_check:?}");
        fs::remove_file(&budget_wal).unwrap();

        // 5. Symlinked models.json refused by doctor models check.
        let models_path = agent_dir.join("models.json");
        symlink(&decoy, &models_path).unwrap();
        let models_report = collect_doctor_report(&cfg, false).await;
        let models_check = models_report
            .checks
            .iter()
            .find(|c| c.id == "models")
            .unwrap();
        assert_eq!(models_check.status, CheckLevel::Fail, "{models_check:?}");
        assert!(
            models_check.summary.contains("symbolic link"),
            "{models_check:?}"
        );
        fs::remove_file(&models_path).unwrap();

        // 6. Dangling symlink on daemon.sock detected by doctor runtime_process and permissions checks.
        let sock_path = agent_dir.join("daemon").join("daemon.sock");
        let missing_target = root.join("nonexistent-target.sock");
        symlink(&missing_target, &sock_path).unwrap();
        let sock_report = collect_doctor_report(&cfg, false).await;
        let runtime_check = sock_report
            .checks
            .iter()
            .find(|c| c.id == "runtime_process")
            .unwrap();
        assert_eq!(runtime_check.status, CheckLevel::Fail, "{runtime_check:?}");
        assert!(
            runtime_check.summary.contains("symbolic link"),
            "{runtime_check:?}"
        );
        let perm_sock = sock_report
            .checks
            .iter()
            .find(|c| c.id == "permissions")
            .unwrap();
        assert_eq!(perm_sock.status, CheckLevel::Fail, "{perm_sock:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn doctor_validates_signals_json_permissions_and_schema_preserving_7_check_ids() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        let work_dir = root.join("work");
        fs::create_dir_all(&agent_dir).unwrap();
        fs::create_dir_all(&work_dir).unwrap();

        let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
        let _store = DaemonStore::open(&daemon_dir).unwrap();
        drop(daemon_dir);

        let channels_path = agent_dir.join("channels.json");
        fs::write(&channels_path, r#"{"feishu":{"enabled":false}}"#).unwrap();
        fs::set_permissions(&channels_path, fs::Permissions::from_mode(0o600)).unwrap();

        let signals_path = agent_dir.join("signals.json");
        fs::write(
            &signals_path,
            serde_json::json!({
                "schema": 1,
                "rules": [{
                    "id": "r1",
                    "enabled": true,
                    "source": { "channel": "feishu", "conversationId": "oc_1" },
                    "match": { "keywordsAny": ["P0"] },
                    "dispatch": "forward"
                }]
            })
            .to_string(),
        )
        .unwrap();
        fs::set_permissions(&signals_path, fs::Permissions::from_mode(0o600)).unwrap();

        let cfg = pi_coding::Config::new(work_dir, agent_dir.clone());
        let valid_report = collect_doctor_report(&cfg, false).await;
        assert_eq!(valid_report.checks.len(), 7);
        let perm_ok = valid_report
            .checks
            .iter()
            .find(|c| c.id == "permissions")
            .unwrap();
        assert_eq!(perm_ok.status, CheckLevel::Pass, "{perm_ok:?}");
        let chan_ok = valid_report
            .checks
            .iter()
            .find(|c| c.id == "channels_config")
            .unwrap();
        assert_eq!(chan_ok.status, CheckLevel::Pass, "{chan_ok:?}");
        assert!(
            chan_ok
                .details
                .iter()
                .any(|d| d.contains("signals.json: valid (1 rule(s), 1 enabled)")),
            "{chan_ok:?}"
        );

        // 0644 signals.json must fail both permissions and channels_config checks.
        fs::set_permissions(&signals_path, fs::Permissions::from_mode(0o644)).unwrap();
        let bad_perm_report = collect_doctor_report(&cfg, false).await;
        assert_eq!(bad_perm_report.checks.len(), 7);
        assert_eq!(
            bad_perm_report
                .checks
                .iter()
                .find(|c| c.id == "permissions")
                .unwrap()
                .status,
            CheckLevel::Fail
        );
        assert_eq!(
            bad_perm_report
                .checks
                .iter()
                .find(|c| c.id == "channels_config")
                .unwrap()
                .status,
            CheckLevel::Fail
        );

        // 0600 with invalid regex must fail channels_config cleanly.
        fs::set_permissions(&signals_path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(
            &signals_path,
            serde_json::json!({
                "schema": 1,
                "rules": [{
                    "id": "bad",
                    "enabled": true,
                    "source": { "channel": "feishu", "conversationId": "oc_1" },
                    "match": { "regex": "([unclosed" },
                    "dispatch": "forward"
                }]
            })
            .to_string(),
        )
        .unwrap();
        let bad_regex_report = collect_doctor_report(&cfg, false).await;
        let chan_regex = bad_regex_report
            .checks
            .iter()
            .find(|c| c.id == "channels_config")
            .unwrap();
        assert_eq!(chan_regex.status, CheckLevel::Fail, "{chan_regex:?}");
        assert!(
            chan_regex.summary.contains("invalid signals.json"),
            "{chan_regex:?}"
        );

        // Symlinked signals.json must fail permissions and channels_config.
        fs::remove_file(&signals_path).unwrap();
        let decoy = root.join("decoy.json");
        fs::write(&decoy, "{}").unwrap();
        symlink(&decoy, &signals_path).unwrap();
        let sym_report = collect_doctor_report(&cfg, false).await;
        assert_eq!(
            sym_report
                .checks
                .iter()
                .find(|c| c.id == "permissions")
                .unwrap()
                .status,
            CheckLevel::Fail
        );
        assert_eq!(
            sym_report
                .checks
                .iter()
                .find(|c| c.id == "channels_config")
                .unwrap()
                .status,
            CheckLevel::Fail
        );
    }
}
