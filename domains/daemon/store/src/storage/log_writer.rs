use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex};

use jiff::Timestamp;
use jiff::tz::TimeZone;
use pi_channel_sdk::{ChannelLogLevel, ChannelLogSink};

use crate::DaemonError;
use crate::storage::PrivateDaemonDir;

const DEFAULT_LOG_MAX_BYTES: u64 = 10 * 1024 * 1024;
const DEFAULT_LOG_MAX_ARCHIVES: usize = 3;
const REDACTED_PLACEHOLDER: &str = "<redacted>";
const ASYNC_LOG_CHANNEL_CAPACITY: usize = 512;

enum AsyncLogCommand {
    Entry {
        level: ChannelLogLevel,
        component: String,
        message: String,
    },
    Flush(mpsc::Sender<()>),
}

/// Size-based rotation configuration for [`DaemonLogWriter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DaemonLogOptions {
    pub max_bytes: u64,
    pub max_archives: usize,
}

impl Default for DaemonLogOptions {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_LOG_MAX_BYTES,
            max_archives: DEFAULT_LOG_MAX_ARCHIVES,
        }
    }
}

impl DaemonLogOptions {
    pub fn with_max_bytes(mut self, max_bytes: u64) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    pub fn with_max_archives(mut self, max_archives: usize) -> Self {
        self.max_archives = max_archives;
        self
    }
}

#[derive(Debug)]
struct DaemonLogWriterState {
    daemon_dir: PathBuf,
    log_path: PathBuf,
    options: DaemonLogOptions,
    file: Option<File>,
    current_bytes: u64,
    secrets: Vec<String>,
}

/// Thread-safe, single-process rotating and redacting log writer for `<agent_dir>/daemon/daemon.log`.
///
/// Rejects symlinks (via `symlink_metadata` + `O_NOFOLLOW` on Unix), enforces `0o600` file
/// permissions on creation and across rotations, rotates up to `max_archives` (`daemon.log.1..N`),
/// and scrubs registered secrets plus common credential/token patterns before writing.
#[derive(Debug, Clone)]
pub struct DaemonLogWriter {
    inner: Arc<Mutex<DaemonLogWriterState>>,
    async_tx: Arc<Mutex<Option<SyncSender<AsyncLogCommand>>>>,
}

impl DaemonLogWriter {
    /// Opens `<agent_dir>/daemon/daemon.log` inside `dir`, validating existing log/archive paths
    /// against symlinks and loose permissions.
    pub fn open(dir: &PrivateDaemonDir, options: DaemonLogOptions) -> Result<Self, DaemonError> {
        let daemon_dir = dir.path().to_path_buf();
        let log_path = dir.log_path();

        for idx in 1..=options.max_archives {
            let archive = archive_path(&daemon_dir, idx);
            dir.enforce_companion_file_permissions(&archive, true)?;
        }

        let file = open_private_log_append(&log_path)?;
        let current_bytes = file.metadata()?.len();

        Ok(Self {
            inner: Arc::new(Mutex::new(DaemonLogWriterState {
                daemon_dir,
                log_path,
                options,
                file: Some(file),
                current_bytes,
                secrets: Vec::new(),
            })),
            async_tx: Arc::new(Mutex::new(None)),
        })
    }

    fn ensure_async_worker(&self) -> SyncSender<AsyncLogCommand> {
        let mut guard = self
            .async_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(tx) = guard.as_ref() {
            return tx.clone();
        }
        let (tx, rx) = mpsc::sync_channel::<AsyncLogCommand>(ASYNC_LOG_CHANNEL_CAPACITY);
        let inner = Arc::clone(&self.inner);
        let _ = std::thread::Builder::new()
            .name("pi-daemon-log".to_owned())
            .spawn(move || {
                let mut batch: Vec<(ChannelLogLevel, String, String)> = Vec::with_capacity(32);
                while let Ok(cmd) = rx.recv() {
                    let mut flush_waiters: Vec<mpsc::Sender<()>> = Vec::new();
                    match cmd {
                        AsyncLogCommand::Entry {
                            level,
                            component,
                            message,
                        } => batch.push((level, component, message)),
                        AsyncLogCommand::Flush(ack) => flush_waiters.push(ack),
                    }
                    while batch.len() < 64 {
                        match rx.try_recv() {
                            Ok(AsyncLogCommand::Entry {
                                level,
                                component,
                                message,
                            }) => batch.push((level, component, message)),
                            Ok(AsyncLogCommand::Flush(ack)) => flush_waiters.push(ack),
                            Err(_) => break,
                        }
                    }
                    if !batch.is_empty() {
                        let _ = write_batch_locked(&inner, &batch);
                        batch.clear();
                    }
                    for waiter in flush_waiters {
                        let _ = waiter.send(());
                    }
                }
            });
        *guard = Some(tx.clone());
        tx
    }

    /// Enqueues a log entry onto a dedicated background writer thread that batches disk flushes,
    /// avoiding blocking Tokio worker threads during daemon runtime activity.
    pub fn write_entry_async(&self, level: ChannelLogLevel, component: &str, message: &str) {
        let tx = self.ensure_async_worker();
        let cmd = AsyncLogCommand::Entry {
            level,
            component: component.to_owned(),
            message: message.to_owned(),
        };
        if let Err(mpsc::TrySendError::Full(AsyncLogCommand::Entry {
            level,
            component,
            message,
        })) = tx.try_send(cmd)
        {
            // Backpressure fallback: never silently drop critical audit lines.
            let _ = self.try_write_entry(level, &component, &message);
        }
    }

    /// Waits for all entries queued via [`Self::write_entry_async`] to be written and flushed.
    pub fn flush(&self) {
        let tx = self
            .async_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(tx) = tx {
            let (ack_tx, ack_rx) = mpsc::channel();
            if tx.send(AsyncLogCommand::Flush(ack_tx)).is_ok() {
                let _ = ack_rx.recv();
            }
        }
    }

    /// Returns the active log file path (`<agent_dir>/daemon/daemon.log`).
    pub fn log_path(&self) -> PathBuf {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .log_path
            .clone()
    }

    /// Registers an exact secret string (such as `app_secret` or `webhook_secret`) to be
    /// scrubbed from every subsequent log entry.
    pub fn register_secret(&self, secret: impl Into<String>) {
        let raw = secret.into();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return;
        }
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !guard.secrets.iter().any(|existing| existing == trimmed) {
            guard.secrets.push(trimmed.to_owned());
            guard
                .secrets
                .sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        }
    }

    /// Formats, redacts, rotates if needed, and appends one log entry, ignoring I/O errors.
    pub fn write_entry(&self, level: ChannelLogLevel, component: &str, message: &str) {
        let _ = self.try_write_entry(level, component, message);
    }

    /// Fallible variant of [`Self::write_entry`] surfacing symlink, permission, or I/O errors.
    pub fn try_write_entry(
        &self,
        level: ChannelLogLevel,
        component: &str,
        message: &str,
    ) -> Result<(), DaemonError> {
        self.flush();
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        write_single_entry_locked(&mut guard, level, component, message, true)
    }
}

fn write_batch_locked(
    inner: &Mutex<DaemonLogWriterState>,
    batch: &[(ChannelLogLevel, String, String)],
) -> Result<(), DaemonError> {
    let mut guard = inner
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let last_idx = batch.len().saturating_sub(1);
    for (idx, (level, component, message)) in batch.iter().enumerate() {
        write_single_entry_locked(&mut guard, *level, component, message, idx == last_idx)?;
    }
    Ok(())
}

fn write_single_entry_locked(
    guard: &mut DaemonLogWriterState,
    level: ChannelLogLevel,
    component: &str,
    message: &str,
    flush_file: bool,
) -> Result<(), DaemonError> {
    let redacted = redact_sensitive_text_sorted(message, &guard.secrets);
    let line = format_log_line(level, component, &redacted);
    let line_bytes = u64::try_from(line.len()).unwrap_or(u64::MAX);

    if guard.file.is_none() {
        let file = open_private_log_append(&guard.log_path)?;
        guard.current_bytes = file.metadata()?.len();
        guard.file = Some(file);
    }

    if guard.current_bytes > 0
        && guard.current_bytes.saturating_add(line_bytes) > guard.options.max_bytes
    {
        rotate_locked(guard)?;
    }

    let file = guard.file.as_mut().ok_or_else(|| {
        DaemonError::Io(std::io::Error::other(
            "daemon log handle unexpectedly absent",
        ))
    })?;
    file.write_all(line.as_bytes())?;
    if flush_file {
        file.flush()?;
    }
    guard.current_bytes = guard.current_bytes.saturating_add(line_bytes);
    Ok(())
}

impl ChannelLogSink for DaemonLogWriter {
    fn log(&self, level: ChannelLogLevel, component: &str, message: &str) {
        self.write_entry(level, component, message);
    }
}

/// Scrubs registered secrets (exact substring match) and common credential/token patterns
/// (`Bearer <token>`, `t-<token>`, `sk-<token>`, and secret/token key-value pairs) in linear time.
pub fn redact_sensitive_text(message: &str, registered_secrets: &[String]) -> String {
    if registered_secrets.is_empty() {
        return scan_and_redact_patterns(message);
    }
    let mut normalized_secrets: Vec<&str> = registered_secrets
        .iter()
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    normalized_secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    normalized_secrets.dedup();

    let mut working = std::borrow::Cow::Borrowed(message);
    for secret in normalized_secrets {
        if working.contains(secret) {
            working = std::borrow::Cow::Owned(working.replace(secret, REDACTED_PLACEHOLDER));
        }
    }

    scan_and_redact_patterns(&working)
}

/// Fast path when `sorted_secrets` are already trimmed, deduplicated, and sorted by descending length.
fn redact_sensitive_text_sorted(message: &str, sorted_secrets: &[String]) -> String {
    if sorted_secrets.is_empty() {
        return scan_and_redact_patterns(message);
    }
    let mut working = std::borrow::Cow::Borrowed(message);
    for secret in sorted_secrets {
        if working.contains(secret.as_str()) {
            working =
                std::borrow::Cow::Owned(working.replace(secret.as_str(), REDACTED_PLACEHOLDER));
        }
    }
    scan_and_redact_patterns(&working)
}

const SENSITIVE_KEYS: &[&str] = &[
    "tenant_access_token",
    "tenantaccesstoken",
    "app_access_token",
    "appaccesstoken",
    "cli_app_secret",
    "cliappsecret",
    "webhook_secret",
    "webhooksecret",
    "bearer_secret",
    "bearersecret",
    "client_secret",
    "clientsecret",
    "refresh_token",
    "refreshtoken",
    "access_token",
    "accesstoken",
    "bearer_token",
    "bearertoken",
    "authorization",
    "app_secret",
    "appsecret",
    "cli_secret",
    "clisecret",
    "auth_token",
    "authtoken",
    "bot_token",
    "bottoken",
    "cli_token",
    "clitoken",
    "secret_key",
    "secretkey",
    "private_key",
    "privatekey",
    "api_key",
    "apikey",
    "secret",
    "token",
];

fn scan_and_redact_patterns(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut last = 0_usize;
    let mut i = 0_usize;

    while i < bytes.len() {
        if bytes[i] >= 0x80 {
            i += 1;
            continue;
        }

        let prev_is_ident = i > 0 && is_ident_byte(bytes[i - 1]);
        let at_prefix_boundary = i == 0 || (!prev_is_ident && bytes[i - 1] != b'-');

        // 1. `Bearer <token>` (case-insensitive)
        if !prev_is_ident
            && bytes.len().saturating_sub(i) > 7
            && bytes[i..i + 6].eq_ignore_ascii_case(b"bearer")
            && (bytes[i + 6] == b' ' || bytes[i + 6] == b'\t')
        {
            let mut ws_end = i + 6;
            while ws_end < bytes.len() && (bytes[ws_end] == b' ' || bytes[ws_end] == b'\t') {
                ws_end += 1;
            }
            if bytes[ws_end..].starts_with(REDACTED_PLACEHOLDER.as_bytes()) {
                i = ws_end + REDACTED_PLACEHOLDER.len();
                continue;
            }
            let mut tok_end = ws_end;
            while tok_end < bytes.len() && is_bearer_token_byte(bytes[tok_end]) {
                tok_end += 1;
            }
            while tok_end > ws_end && bytes[tok_end - 1] == b'.' {
                tok_end -= 1;
            }
            if tok_end > ws_end {
                out.push_str(&input[last..ws_end]);
                out.push_str(REDACTED_PLACEHOLDER);
                last = tok_end;
                i = tok_end;
                continue;
            }
        }

        // 2. `sk-<token>` and `t-<token>`
        if at_prefix_boundary {
            let prefix_len = if bytes[i..].starts_with(b"sk-") {
                Some(3_usize)
            } else if bytes[i..].starts_with(b"t-") {
                Some(2_usize)
            } else {
                None
            };
            if let Some(plen) = prefix_len {
                let mut tok_end = i + plen;
                let mut has_alnum = false;
                while tok_end < bytes.len() && is_prefixed_token_byte(bytes[tok_end]) {
                    if bytes[tok_end].is_ascii_alphanumeric() {
                        has_alnum = true;
                    }
                    tok_end += 1;
                }
                while tok_end > i + plen && bytes[tok_end - 1] == b'.' {
                    tok_end -= 1;
                }
                if tok_end.saturating_sub(i + plen) >= 3 && has_alnum {
                    out.push_str(&input[last..i]);
                    out.push_str(REDACTED_PLACEHOLDER);
                    last = tok_end;
                    i = tok_end;
                    continue;
                }
            }
        }

        // 3. Key-value secret/token patterns (`"app_secret":"..."`, `api_key=...`, `token: ...`, etc.)
        if !prev_is_ident
            && let Some((key, key_end)) = match_sensitive_key(bytes, i)
            && let Some((val_start, val_end, replacement)) =
                find_key_value_redaction(input, bytes, i, key, key_end)
        {
            out.push_str(&input[last..val_start]);
            out.push_str(replacement);
            last = val_end;
            i = val_end;
            continue;
        }

        i += 1;
    }

    out.push_str(&input[last..]);
    out
}

fn match_sensitive_key<'a>(bytes: &[u8], start: usize) -> Option<(&'a str, usize)> {
    let rem = bytes.len().saturating_sub(start);
    for &key in SENSITIVE_KEYS {
        let klen = key.len();
        if rem >= klen && bytes[start..start + klen].eq_ignore_ascii_case(key.as_bytes()) {
            let after = start + klen;
            if after == bytes.len() || !is_ident_byte(bytes[after]) {
                return Some((key, after));
            }
        }
    }
    None
}

fn find_key_value_redaction(
    input: &str,
    bytes: &[u8],
    key_start: usize,
    key: &str,
    key_end: usize,
) -> Option<(usize, usize, &'static str)> {
    let key_escaped_quoted = key_start >= 2 && &bytes[key_start - 2..key_start] == b"\\\"";
    let key_double_quoted = !key_escaped_quoted && key_start >= 1 && bytes[key_start - 1] == b'"';
    let key_single_quoted = key_start >= 1 && bytes[key_start - 1] == b'\'';

    let mut pos = key_end;
    if key_escaped_quoted {
        if bytes.get(pos..pos + 2) == Some(b"\\\"") {
            pos += 2;
        } else {
            return None;
        }
    } else if key_double_quoted {
        if bytes.get(pos) == Some(&b'"') {
            pos += 1;
        }
    } else if key_single_quoted && bytes.get(pos) == Some(&b'\'') {
        pos += 1;
    }

    while pos < bytes.len() && (bytes[pos] == b' ' || bytes[pos] == b'\t') {
        pos += 1;
    }
    if !matches!(bytes.get(pos), Some(&b':' | &b'=')) {
        return None;
    }
    pos += 1;
    while pos < bytes.len() && (bytes[pos] == b' ' || bytes[pos] == b'\t') {
        pos += 1;
    }
    if pos >= bytes.len() || bytes[pos] == b'\n' || bytes[pos] == b'\r' {
        return None;
    }

    // Quoted value (`"..."`, `'...'`, or `\"...\"`)
    if bytes.get(pos..pos + 2) == Some(b"\\\"") {
        let inner_start = pos + 2;
        if let Some(inner_end) = find_closing_escaped_double_quote(bytes, inner_start) {
            return check_quoted_inner_redaction(input, key, inner_start, inner_end);
        }
        return None;
    }
    if bytes[pos] == b'"' || bytes[pos] == b'\'' {
        let quote = bytes[pos];
        let inner_start = pos + 1;
        if let Some(inner_end) = find_closing_quote(bytes, inner_start, quote) {
            return check_quoted_inner_redaction(input, key, inner_start, inner_end);
        }
        return None;
    }

    // Unquoted value (`Bearer ...` is delegated to the `Bearer ` branch)
    if bytes.len().saturating_sub(pos) > 7
        && bytes[pos..pos + 6].eq_ignore_ascii_case(b"bearer")
        && (bytes[pos + 6] == b' ' || bytes[pos + 6] == b'\t')
    {
        return None;
    }
    if key == "authorization"
        && bytes.len().saturating_sub(pos) > 6
        && bytes[pos..pos + 5].eq_ignore_ascii_case(b"basic")
        && (bytes[pos + 5] == b' ' || bytes[pos + 5] == b'\t')
    {
        let mut tok_start = pos + 5;
        while tok_start < bytes.len() && (bytes[tok_start] == b' ' || bytes[tok_start] == b'\t') {
            tok_start += 1;
        }
        let mut tok_end = tok_start;
        while tok_end < bytes.len() && is_unquoted_value_byte(bytes[tok_end]) {
            tok_end += 1;
        }
        if tok_end > tok_start && &input[tok_start..tok_end] != REDACTED_PLACEHOLDER {
            return Some((tok_start, tok_end, REDACTED_PLACEHOLDER));
        }
        return None;
    }

    let mut val_end = pos;
    while val_end < bytes.len() && is_unquoted_value_byte(bytes[val_end]) {
        val_end += 1;
    }
    if val_end == pos {
        return None;
    }
    let val = &input[pos..val_end];
    if val == REDACTED_PLACEHOLDER
        || val.eq_ignore_ascii_case("null")
        || val.eq_ignore_ascii_case("true")
        || val.eq_ignore_ascii_case("false")
    {
        return None;
    }
    Some((pos, val_end, REDACTED_PLACEHOLDER))
}

fn check_quoted_inner_redaction(
    input: &str,
    key: &str,
    inner_start: usize,
    inner_end: usize,
) -> Option<(usize, usize, &'static str)> {
    if inner_start == inner_end {
        return None;
    }
    let inner = &input[inner_start..inner_end];
    if inner == REDACTED_PLACEHOLDER {
        return None;
    }
    if key == "authorization" {
        let ib = inner.as_bytes();
        if ib.len() > 7
            && ib[..6].eq_ignore_ascii_case(b"bearer")
            && (ib[6] == b' ' || ib[6] == b'\t')
        {
            return None;
        }
    }
    Some((inner_start, inner_end, REDACTED_PLACEHOLDER))
}

fn find_closing_quote(bytes: &[u8], start: usize, quote: u8) -> Option<usize> {
    let mut i = start;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\n' || b == b'\r' {
            return None;
        }
        if b == b'\\' {
            i = i.saturating_add(2);
            continue;
        }
        if b == quote {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn find_closing_escaped_double_quote(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\n' || b == b'\r' {
            return None;
        }
        if b == b'\\' {
            if bytes.get(i + 1) == Some(&b'"') {
                return Some(i);
            }
            i = i.saturating_add(2);
            continue;
        }
        i += 1;
    }
    None
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn is_bearer_token_byte(b: u8) -> bool {
    b < 0x80
        && !b.is_ascii_whitespace()
        && !matches!(
            b,
            b'"' | b'\'' | b',' | b';' | b')' | b']' | b'}' | b'<' | b'>'
        )
}

fn is_prefixed_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')
}

fn is_unquoted_value_byte(b: u8) -> bool {
    b < 0x80
        && !b.is_ascii_whitespace()
        && !matches!(
            b,
            b'&' | b',' | b';' | b')' | b']' | b'}' | b'"' | b'\'' | b'<' | b'>'
        )
}

fn format_log_line(level: ChannelLogLevel, component: &str, message: &str) -> String {
    let timestamp = Timestamp::now()
        .to_zoned_datetime(TimeZone::UTC)
        .strftime("%Y-%m-%dT%H:%M:%SZ");
    let level_tag = match level {
        ChannelLogLevel::Error => "ERROR",
        ChannelLogLevel::Warn => "WARN",
        ChannelLogLevel::Info => "INFO",
        ChannelLogLevel::Debug => "DEBUG",
    };
    let clean_component = sanitize_single_line(component.trim());
    let component_label = if clean_component.is_empty() {
        "daemon"
    } else {
        clean_component.as_str()
    };
    let clean_message = sanitize_single_line(message);
    format!("{timestamp} [{level_tag}] [{component_label}] {clean_message}\n")
}

fn sanitize_single_line(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\r' | '\n' => out.push(' '),
            c if c.is_control() => out.push(' '),
            c => out.push(c),
        }
    }
    out
}

fn archive_path(daemon_dir: &Path, index: usize) -> PathBuf {
    daemon_dir.join(format!("daemon.log.{index}"))
}

fn rotate_locked(state: &mut DaemonLogWriterState) -> Result<(), DaemonError> {
    validate_regular_file_if_present(&state.log_path)?;
    for idx in 1..=state.options.max_archives {
        validate_regular_file_if_present(&archive_path(&state.daemon_dir, idx))?;
    }

    if let Some(mut file) = state.file.take() {
        file.flush()?;
    }

    if state.options.max_archives > 0 {
        let oldest = archive_path(&state.daemon_dir, state.options.max_archives);
        match std::fs::symlink_metadata(&oldest) {
            Ok(_) => std::fs::remove_file(&oldest)?,
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(DaemonError::Io(error)),
        }

        for idx in (1..state.options.max_archives).rev() {
            let src = archive_path(&state.daemon_dir, idx);
            let dst = archive_path(&state.daemon_dir, idx + 1);
            match std::fs::symlink_metadata(&src) {
                Ok(_) => {
                    validate_regular_file_if_present(&src)?;
                    validate_regular_file_if_present(&dst)?;
                    std::fs::rename(&src, &dst)?;
                    enforce_private_file_mode(&dst)?;
                }
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(DaemonError::Io(error)),
            }
        }

        let first_archive = archive_path(&state.daemon_dir, 1);
        match std::fs::symlink_metadata(&state.log_path) {
            Ok(_) => {
                validate_regular_file_if_present(&state.log_path)?;
                validate_regular_file_if_present(&first_archive)?;
                std::fs::rename(&state.log_path, &first_archive)?;
                enforce_private_file_mode(&first_archive)?;
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(DaemonError::Io(error)),
        }
    } else {
        match std::fs::symlink_metadata(&state.log_path) {
            Ok(_) => std::fs::remove_file(&state.log_path)?,
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(DaemonError::Io(error)),
        }
    }

    let fresh = open_private_log_append(&state.log_path)?;
    state.current_bytes = fresh.metadata()?.len();
    state.file = Some(fresh);
    Ok(())
}

fn validate_regular_file_if_present(path: &Path) -> Result<(), DaemonError> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(DaemonError::Io(error)),
    };
    if metadata.file_type().is_symlink() {
        return Err(DaemonError::InsecurePath(format!(
            "daemon log file {} must not be a symlink",
            path.display()
        )));
    }
    if !metadata.is_file() {
        return Err(DaemonError::InsecurePath(format!(
            "daemon log path {} is not a regular file",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = metadata.permissions().mode() & 0o777;
        if (mode & 0o022) != 0 {
            return Err(DaemonError::InsecurePath(format!(
                "daemon log file {} has group/world-writable permissions ({mode:04o})",
                path.display()
            )));
        }
    }
    Ok(())
}

fn enforce_private_file_mode(path: &Path) -> Result<(), DaemonError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let metadata = std::fs::symlink_metadata(path)?;
        if metadata.file_type().is_symlink() {
            return Err(DaemonError::InsecurePath(format!(
                "daemon log file {} must not be a symlink",
                path.display()
            )));
        }
        let mode = metadata.permissions().mode() & 0o777;
        if mode != 0o600 {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        }
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn open_private_log_append(path: &Path) -> Result<File, DaemonError> {
    validate_regular_file_if_present(path)?;

    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
        let nofollow = o_nofollow_flag();
        if nofollow != 0 {
            options.custom_flags(nofollow);
        }
    }

    let file = match options.open(path) {
        Ok(file) => file,
        Err(error) => {
            if is_symlink_open_error(&error)
                || std::fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_symlink())
            {
                return Err(DaemonError::InsecurePath(format!(
                    "daemon log file {} must not be a symlink",
                    path.display()
                )));
            }
            return Err(DaemonError::Io(error));
        }
    };

    let fd_meta = file.metadata()?;
    if !fd_meta.is_file() {
        return Err(DaemonError::InsecurePath(format!(
            "daemon log path {} is not a regular file",
            path.display()
        )));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let path_meta = std::fs::symlink_metadata(path)?;
        if path_meta.file_type().is_symlink()
            || path_meta.dev() != fd_meta.dev()
            || path_meta.ino() != fd_meta.ino()
        {
            return Err(DaemonError::InsecurePath(format!(
                "daemon log file {} changed or became a symlink during open",
                path.display()
            )));
        }
        let mode = fd_meta.permissions().mode() & 0o777;
        if mode != 0o600 {
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
    }

    Ok(file)
}

#[cfg(unix)]
pub(crate) fn is_symlink_open_error(error: &std::io::Error) -> bool {
    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "dragonfly",
        target_os = "openbsd",
        target_os = "netbsd"
    ))]
    const ELOOP_ERRNO: i32 = 62;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    const ELOOP_ERRNO: i32 = 40;
    #[cfg(not(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "dragonfly",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "linux",
        target_os = "android"
    )))]
    const ELOOP_ERRNO: i32 = -1;

    error.raw_os_error() == Some(ELOOP_ERRNO)
}

#[cfg(not(unix))]
fn is_symlink_open_error(_error: &std::io::Error) -> bool {
    false
}

#[cfg(unix)]
pub(crate) const fn o_nofollow_flag() -> i32 {
    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "dragonfly",
        target_os = "openbsd",
        target_os = "netbsd"
    ))]
    {
        0x0100
    }
    #[cfg(all(
        any(target_os = "linux", target_os = "android"),
        any(
            target_arch = "aarch64",
            target_arch = "arm",
            target_arch = "powerpc",
            target_arch = "powerpc64",
            target_arch = "m68k"
        )
    ))]
    {
        0o100000
    }
    #[cfg(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "x86",
            target_arch = "riscv64",
            target_arch = "riscv32",
            target_arch = "loongarch64",
            target_arch = "s390x",
            target_arch = "mips",
            target_arch = "mips64",
            target_arch = "sparc",
            target_arch = "sparc64"
        )
    ))]
    {
        0o400000
    }
    #[cfg(all(
        target_os = "android",
        any(target_arch = "x86_64", target_arch = "x86")
    ))]
    {
        0o400000
    }
    #[cfg(all(target_os = "android", target_arch = "riscv64"))]
    {
        0x400000
    }
    #[cfg(not(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "dragonfly",
        target_os = "openbsd",
        target_os = "netbsd",
        all(
            any(target_os = "linux", target_os = "android"),
            any(
                target_arch = "aarch64",
                target_arch = "arm",
                target_arch = "powerpc",
                target_arch = "powerpc64",
                target_arch = "m68k",
                target_arch = "x86_64",
                target_arch = "x86",
                target_arch = "riscv64"
            )
        ),
        all(
            target_os = "linux",
            any(
                target_arch = "riscv32",
                target_arch = "loongarch64",
                target_arch = "s390x",
                target_arch = "mips",
                target_arch = "mips64",
                target_arch = "sparc",
                target_arch = "sparc64"
            )
        )
    )))]
    {
        0
    }
}

#[cfg(test)]
mod tests {
    use pi_channel_sdk::{ChannelLogLevel, ChannelLogSink};

    use super::*;
    use crate::{DaemonError, PrivateDaemonDir};

    #[test]
    fn rotates_up_to_three_archives_with_0600_permissions() {
        let sandbox = tempfile::tempdir().expect("create tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
        let writer = DaemonLogWriter::open(
            &dir,
            DaemonLogOptions {
                max_bytes: 256,
                max_archives: 3,
            },
        )
        .expect("open DaemonLogWriter");

        for idx in 0..20 {
            writer.log(
                ChannelLogLevel::Info,
                "feishu.ws",
                &format!("connected iteration={idx:02} service_id=101 ping=120s"),
            );
        }

        let log_dir = dir.path();
        assert!(log_dir.join("daemon.log").is_file());
        assert!(log_dir.join("daemon.log.1").is_file());
        assert!(log_dir.join("daemon.log.2").is_file());
        assert!(log_dir.join("daemon.log.3").is_file());
        assert!(
            !log_dir.join("daemon.log.4").exists(),
            "daemon.log.4 must never exist when max_archives = 3"
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for name in ["daemon.log", "daemon.log.1", "daemon.log.2", "daemon.log.3"] {
                let mode = std::fs::symlink_metadata(log_dir.join(name))
                    .expect("stat log file")
                    .permissions()
                    .mode()
                    & 0o777;
                assert_eq!(mode, 0o600, "{name} must have mode 0o600");
            }
        }

        let active_contents =
            std::fs::read_to_string(log_dir.join("daemon.log")).expect("read daemon.log");
        assert!(active_contents.contains("[INFO] [feishu.ws] connected iteration="));
    }

    #[test]
    fn rejects_symlink_log_path_and_archive() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;

            let sandbox = tempfile::tempdir().expect("create tempdir");
            let outside_target = sandbox.path().join("outside-target.txt");
            std::fs::write(&outside_target, "untouched").expect("write target");

            // 1. Symlink at daemon.log must be rejected on open without touching target.
            let dir1 = PrivateDaemonDir::open(&sandbox.path().join("agent-1")).expect("open dir1");
            symlink(&outside_target, dir1.log_path()).expect("symlink daemon.log");
            let err1 = DaemonLogWriter::open(&dir1, DaemonLogOptions::default())
                .expect_err("symlink daemon.log must fail");
            assert!(matches!(err1, DaemonError::InsecurePath(_)));
            assert_eq!(
                std::fs::read_to_string(&outside_target).unwrap(),
                "untouched"
            );

            // 2. Symlink at daemon.log.1 must be rejected on open.
            let dir2 = PrivateDaemonDir::open(&sandbox.path().join("agent-2")).expect("open dir2");
            symlink(&outside_target, dir2.path().join("daemon.log.1")).expect("symlink archive");
            let err2 = DaemonLogWriter::open(&dir2, DaemonLogOptions::default())
                .expect_err("symlink daemon.log.1 must fail on open");
            assert!(matches!(err2, DaemonError::InsecurePath(_)));
            assert_eq!(
                std::fs::read_to_string(&outside_target).unwrap(),
                "untouched"
            );

            // 3. Symlink created at daemon.log.1 after open must refuse rotation without following symlink.
            let dir3 = PrivateDaemonDir::open(&sandbox.path().join("agent-3")).expect("open dir3");
            let writer = DaemonLogWriter::open(
                &dir3,
                DaemonLogOptions {
                    max_bytes: 120,
                    max_archives: 3,
                },
            )
            .expect("open dir3 writer");
            writer
                .try_write_entry(
                    ChannelLogLevel::Info,
                    "daemon.lifecycle",
                    "initial line filling up toward rotation threshold",
                )
                .expect("first write succeeds");
            symlink(&outside_target, dir3.path().join("daemon.log.1"))
                .expect("plant symlink archive before rotation");
            let err3 = writer
                .try_write_entry(
                    ChannelLogLevel::Info,
                    "daemon.lifecycle",
                    "second line exceeding max_bytes to trigger rotation",
                )
                .expect_err("rotation must reject symlink archive");
            assert!(matches!(err3, DaemonError::InsecurePath(_)));
            assert_eq!(
                std::fs::read_to_string(&outside_target).unwrap(),
                "untouched"
            );
        }
    }

    #[test]
    fn redacts_registered_secrets_and_common_tokens() {
        let registered = vec!["my_super_app_secret_99".to_owned()];
        let raw = concat!(
            "auth failed secret=my_super_app_secret_99 ",
            "header=\"Authorization: Bearer tok_123\" ",
            "tenant=t-g104abc999xyz ",
            "openai=sk-proj-xyz123456 ",
            "{\"app_secret\":\"json_sec_456\",\"appSecret\": \"camel_sec_789\",",
            "\"webhook_secret\":\"whsec_abc\",\"api_key\":\"ak_def\",\"token\":\"raw_tok_1\",",
            "\"cli_secret\":\"cli_sec_2\",\"total_tokens\":42,\"app_id\":\"cli_a1b2c3d4\"} ",
            "中文日志正常"
        );
        let redacted = redact_sensitive_text(raw, &registered);

        assert!(!redacted.contains("my_super_app_secret_99"));
        assert!(!redacted.contains("tok_123"));
        assert!(!redacted.contains("t-g104abc999xyz"));
        assert!(!redacted.contains("sk-proj-xyz123456"));
        assert!(!redacted.contains("json_sec_456"));
        assert!(!redacted.contains("camel_sec_789"));
        assert!(!redacted.contains("whsec_abc"));
        assert!(!redacted.contains("ak_def"));
        assert!(!redacted.contains("raw_tok_1"));
        assert!(!redacted.contains("cli_sec_2"));
        assert!(redacted.contains("<redacted>"));
        assert!(redacted.contains("Bearer <redacted>"));
        assert!(redacted.contains("\"app_secret\":\"<redacted>\""));
        assert!(redacted.contains("\"appSecret\": \"<redacted>\""));
        assert!(redacted.contains("\"total_tokens\":42"));
        assert!(redacted.contains("\"app_id\":\"cli_a1b2c3d4\""));
        assert!(redacted.contains("中文日志正常"));

        // Writer integration also redacts registered secrets in emitted daemon.log lines.
        let sandbox = tempfile::tempdir().expect("create tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
        let writer = DaemonLogWriter::open(&dir, DaemonLogOptions::default()).expect("open writer");
        writer.register_secret("registered_feishu_secret");
        writer.write_entry(
            ChannelLogLevel::Error,
            "feishu.auth",
            "rejected registered_feishu_secret and Bearer tok_123 and t-g104abc999xyz and token=Bearer tok_999",
        );
        let written = std::fs::read_to_string(dir.log_path()).expect("read daemon.log");
        assert!(!written.contains("registered_feishu_secret"));
        assert!(!written.contains("tok_123"));
        assert!(!written.contains("tok_999"));
        assert!(!written.contains("t-g104abc999xyz"));
        assert!(written.contains("Bearer <redacted>"));
        assert!(written.contains("<redacted>"));

        let escaped = redact_sensitive_text(r#"{\"app_secret\":\"escaped_sec_1\"}"#, &[]);
        assert!(!escaped.contains("escaped_sec_1"));
        assert!(escaped.contains("<redacted>"));
    }
}
