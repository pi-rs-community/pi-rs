//! Non-blocking background probes (Git working-tree status and project runtime toolchain).
//!
//! All subprocess work runs on Tokio background tasks with strict debounce and in-flight
//! coalescing so the Ratatui render loop never blocks on filesystem or git I/O.

use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

const GIT_DEBOUNCE: Duration = Duration::from_secs(2);
const RUNTIME_CACHE_TTL: Duration = Duration::from_secs(60);
const MAX_CHANGED_FILES: usize = 30;
const PROBE_COMMAND_TIMEOUT: Duration = Duration::from_secs(5);
const PROBE_INITIAL_POLL: Duration = Duration::from_millis(2);
const PROBE_MAX_POLL: Duration = Duration::from_millis(20);
const MAX_PROBE_STDOUT_BYTES: usize = 4 * 1024 * 1024;

/// RAII guard that guarantees an in-flight probe flag is released on normal exit,
/// task abort, spawn failure, or panic unwind.
struct InFlightGuard(Arc<AtomicBool>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// One changed file entry reported by `git status --porcelain=v2`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitFileChange {
    pub status: String,
    pub path: String,
}

/// Snapshot of read-only Git repository status for the current working directory.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GitProbeSnapshot {
    pub cwd: String,
    pub branch: Option<String>,
    pub ahead: u32,
    pub behind: u32,
    pub staged: u32,
    pub modified: u32,
    pub untracked: u32,
    pub conflicted: u32,
    pub stashes: u32,
    pub changed_files: Vec<GitFileChange>,
}

impl GitProbeSnapshot {
    pub fn dirty_count(&self) -> u32 {
        self.staged
            .saturating_add(self.modified)
            .saturating_add(self.untracked)
            .saturating_add(self.conflicted)
    }

    pub fn is_clean(&self) -> bool {
        self.dirty_count() == 0
    }
}

/// Detected primary runtime / toolchain for the current workspace directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeProbeSnapshot {
    pub cwd: String,
    pub kind: &'static str,
    pub version: Option<String>,
}

#[derive(Debug, Default)]
struct ProbeStore {
    git: Option<Arc<GitProbeSnapshot>>,
    git_last_cwd: String,
    git_last_started: Option<Instant>,
    runtime: Option<Arc<RuntimeProbeSnapshot>>,
    runtime_last_cwd: String,
    runtime_last_started: Option<Instant>,
}

/// Fast deterministic 64-bit FNV-1a hash for lock-free cwd debounce comparisons.
#[inline]
fn hash_cwd(cwd: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in cwd.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// Thread-safe coordinator for debounced background probes.
pub struct ProbeManager {
    state: RwLock<ProbeStore>,
    epoch_origin: Instant,
    git_last_started_ms: AtomicU64,
    git_last_cwd_hash: AtomicU64,
    runtime_last_started_ms: AtomicU64,
    runtime_last_cwd_hash: AtomicU64,
    git_in_flight: Arc<AtomicBool>,
    runtime_in_flight: Arc<AtomicBool>,
    revision: AtomicU64,
    cancelled: Arc<AtomicBool>,
    repaint: RwLock<Option<Arc<dyn Fn() + Send + Sync>>>,
    tasks: Mutex<Vec<tokio::task::AbortHandle>>,
}

impl Default for ProbeManager {
    fn default() -> Self {
        Self {
            state: RwLock::new(ProbeStore::default()),
            epoch_origin: Instant::now(),
            git_last_started_ms: AtomicU64::new(0),
            git_last_cwd_hash: AtomicU64::new(0),
            runtime_last_started_ms: AtomicU64::new(0),
            runtime_last_cwd_hash: AtomicU64::new(0),
            git_in_flight: Arc::new(AtomicBool::new(false)),
            runtime_in_flight: Arc::new(AtomicBool::new(false)),
            revision: AtomicU64::new(0),
            cancelled: Arc::new(AtomicBool::new(false)),
            repaint: RwLock::new(None),
            tasks: Mutex::new(Vec::new()),
        }
    }
}

impl std::fmt::Debug for ProbeManager {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProbeManager")
            .field("revision", &self.revision.load(Ordering::Relaxed))
            .finish()
    }
}

impl Drop for ProbeManager {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        if let Ok(mut tasks) = self.tasks.lock() {
            for handle in tasks.drain(..) {
                handle.abort();
            }
        }
    }
}

impl ProbeManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn set_repaint_callback(&self, cb: Arc<dyn Fn() + Send + Sync>) {
        *self
            .repaint
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(cb);
    }

    fn notify_repaint(&self) {
        if let Some(cb) = self
            .repaint
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
        {
            cb();
        }
    }

    fn record_task(&self, handle: tokio::task::AbortHandle) {
        let mut tasks = self
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        tasks.retain(|h| !h.is_finished());
        tasks.push(handle);
    }

    pub fn revision(&self) -> u64 {
        self.revision.load(Ordering::Relaxed)
    }

    pub fn git_snapshot(&self) -> Option<Arc<GitProbeSnapshot>> {
        self.state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .git
            .clone()
    }

    pub fn runtime_snapshot(&self) -> Option<Arc<RuntimeProbeSnapshot>> {
        self.state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .runtime
            .clone()
    }

    #[inline]
    fn elapsed_stamp_ms(&self, now: Instant) -> u64 {
        (now.saturating_duration_since(self.epoch_origin).as_millis() as u64).saturating_add(1)
    }

    /// Directly injects a Git snapshot (primarily for deterministic tests).
    #[cfg(all(test, feature = "ratatui"))]
    pub(crate) fn set_git_snapshot_for_test(&self, snapshot: Option<GitProbeSnapshot>) {
        let now = Instant::now();
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(ref snap) = snapshot {
            guard.git_last_cwd = snap.cwd.clone();
            guard.git_last_started = Some(now);
            self.git_last_cwd_hash
                .store(hash_cwd(&snap.cwd), Ordering::Relaxed);
            self.git_last_started_ms
                .store(self.elapsed_stamp_ms(now), Ordering::Release);
        }
        guard.git = snapshot.map(Arc::new);
        self.revision.fetch_add(1, Ordering::Relaxed);
    }

    /// Directly injects a Runtime snapshot (primarily for deterministic tests).
    #[cfg(all(test, feature = "ratatui"))]
    pub(crate) fn set_runtime_snapshot_for_test(&self, snapshot: Option<RuntimeProbeSnapshot>) {
        let now = Instant::now();
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(ref snap) = snapshot {
            guard.runtime_last_cwd = snap.cwd.clone();
            guard.runtime_last_started = Some(now);
            self.runtime_last_cwd_hash
                .store(hash_cwd(&snap.cwd), Ordering::Relaxed);
            self.runtime_last_started_ms
                .store(self.elapsed_stamp_ms(now), Ordering::Release);
        }
        guard.runtime = snapshot.map(Arc::new);
        self.revision.fetch_add(1, Ordering::Relaxed);
    }

    /// Triggers a non-blocking Git probe if debounced cooldown expired or `cwd` changed.
    pub fn maybe_refresh_git(self: &Arc<Self>, cwd: &str, force: bool) {
        if cwd.trim().is_empty() {
            return;
        }
        let now = Instant::now();
        let now_ms = self.elapsed_stamp_ms(now);
        let cwd_hash = hash_cwd(cwd);
        if !force {
            let last_ms = self.git_last_started_ms.load(Ordering::Acquire);
            if last_ms != 0
                && now_ms.saturating_sub(last_ms) < GIT_DEBOUNCE.as_millis() as u64
                && self.git_last_cwd_hash.load(Ordering::Relaxed) == cwd_hash
            {
                return;
            }
        }
        let in_flight_guard = {
            let mut guard = self
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let cwd_changed = guard.git_last_cwd != cwd;
            let stale = guard
                .git_last_started
                .is_none_or(|t| now.saturating_duration_since(t) >= GIT_DEBOUNCE);
            if !force && !cwd_changed && !stale {
                return;
            }
            if self
                .git_in_flight
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return;
            }
            guard.git_last_cwd = cwd.to_string();
            guard.git_last_started = Some(now);
            self.git_last_cwd_hash.store(cwd_hash, Ordering::Relaxed);
            self.git_last_started_ms.store(now_ms, Ordering::Release);
            InFlightGuard(Arc::clone(&self.git_in_flight))
        };

        let manager = Arc::clone(self);
        let cancelled = Arc::clone(&self.cancelled);
        let cwd_owned = cwd.to_string();
        let run = move || {
            let _in_flight = in_flight_guard;
            if cancelled.load(Ordering::Acquire) {
                return;
            }
            let result = probe_git_sync(&cwd_owned, &cancelled).map(Arc::new);
            if cancelled.load(Ordering::Acquire) {
                return;
            }
            let mut updated = false;
            {
                let mut guard = manager
                    .state
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if guard.git_last_cwd == cwd_owned && guard.git.as_deref() != result.as_deref() {
                    guard.git = result;
                    manager.revision.fetch_add(1, Ordering::Relaxed);
                    updated = true;
                }
            }
            if updated {
                manager.notify_repaint();
            }
        };
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let join = rt.spawn_blocking(run);
            self.record_task(join.abort_handle());
        } else {
            let _ = std::thread::Builder::new()
                .name("starline-git-probe".into())
                .spawn(run);
        }
    }

    /// Triggers a non-blocking project runtime probe if cache expired or `cwd` changed.
    pub fn maybe_refresh_runtime(self: &Arc<Self>, cwd: &str) {
        if cwd.trim().is_empty() {
            return;
        }
        let now = Instant::now();
        let now_ms = self.elapsed_stamp_ms(now);
        let cwd_hash = hash_cwd(cwd);
        let last_ms = self.runtime_last_started_ms.load(Ordering::Acquire);
        if last_ms != 0
            && now_ms.saturating_sub(last_ms) < RUNTIME_CACHE_TTL.as_millis() as u64
            && self.runtime_last_cwd_hash.load(Ordering::Relaxed) == cwd_hash
        {
            return;
        }
        let in_flight_guard = {
            let mut guard = self
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let cwd_changed = guard.runtime_last_cwd != cwd;
            let stale = guard
                .runtime_last_started
                .is_none_or(|t| now.saturating_duration_since(t) >= RUNTIME_CACHE_TTL);
            if !cwd_changed && !stale {
                return;
            }
            if self
                .runtime_in_flight
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return;
            }
            guard.runtime_last_cwd = cwd.to_string();
            guard.runtime_last_started = Some(now);
            self.runtime_last_cwd_hash
                .store(cwd_hash, Ordering::Relaxed);
            self.runtime_last_started_ms
                .store(now_ms, Ordering::Release);
            InFlightGuard(Arc::clone(&self.runtime_in_flight))
        };

        let manager = Arc::clone(self);
        let cancelled = Arc::clone(&self.cancelled);
        let cwd_owned = cwd.to_string();
        let run = move || {
            let _in_flight = in_flight_guard;
            if cancelled.load(Ordering::Acquire) {
                return;
            }
            let result = probe_runtime_sync(&cwd_owned, &cancelled).map(Arc::new);
            if cancelled.load(Ordering::Acquire) {
                return;
            }
            let mut updated = false;
            {
                let mut guard = manager
                    .state
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if guard.runtime_last_cwd == cwd_owned
                    && guard.runtime.as_deref() != result.as_deref()
                {
                    guard.runtime = result;
                    manager.revision.fetch_add(1, Ordering::Relaxed);
                    updated = true;
                }
            }
            if updated {
                manager.notify_repaint();
            }
        };
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let join = rt.spawn_blocking(run);
            self.record_task(join.abort_handle());
        } else {
            let _ = std::thread::Builder::new()
                .name("starline-rt-probe".into())
                .spawn(run);
        }
    }
}

/// Executes a read-only probe command with a strict wall-clock timeout and cancellation check.
///
/// Drains stdout concurrently on a helper thread so large outputs never block the child
/// against the OS pipe buffer while we wait for completion.
fn run_command_with_timeout(
    mut cmd: std::process::Command,
    timeout: Duration,
    cancelled: &AtomicBool,
) -> Option<Vec<u8>> {
    if cancelled.load(Ordering::Acquire) {
        return None;
    }
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;

    let stdout = child.stdout.take()?;
    let reader = std::thread::spawn(move || {
        use std::io::Read;
        let mut reader = stdout;
        let mut out = Vec::new();
        let mut chunk = [0u8; 8192];
        while let Ok(n) = reader.read(&mut chunk) {
            if n == 0 {
                break;
            }
            let remaining = MAX_PROBE_STDOUT_BYTES.saturating_sub(out.len());
            if remaining > 0 {
                out.extend_from_slice(&chunk[..n.min(remaining)]);
            }
        }
        out
    });

    let deadline = Instant::now() + timeout;
    let mut poll = PROBE_INITIAL_POLL;
    let status = loop {
        if cancelled.load(Ordering::Acquire) || Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                std::thread::sleep(poll.min(remaining));
                poll = (poll * 2).min(PROBE_MAX_POLL);
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    };

    let bytes = reader.join().ok()?;
    status.success().then_some(bytes)
}

fn probe_git_sync(cwd: &str, cancelled: &AtomicBool) -> Option<GitProbeSnapshot> {
    let mut status_cmd = std::process::Command::new("git");
    status_cmd
        .args(["status", "--porcelain=v2", "--branch"])
        .current_dir(cwd);
    let status_bytes = run_command_with_timeout(status_cmd, PROBE_COMMAND_TIMEOUT, cancelled)?;
    let stdout = String::from_utf8_lossy(&status_bytes);
    let mut snapshot = parse_git_porcelain_v2(cwd, &stdout);

    let mut stash_cmd = std::process::Command::new("git");
    stash_cmd.args(["stash", "list"]).current_dir(cwd);
    if let Some(stash_bytes) = run_command_with_timeout(stash_cmd, PROBE_COMMAND_TIMEOUT, cancelled)
    {
        let stash_stdout = String::from_utf8_lossy(&stash_bytes);
        snapshot.stashes = stash_stdout
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count() as u32;
    }

    Some(snapshot)
}

/// Pure parser for `git status --porcelain=v2 --branch`.
pub fn parse_git_porcelain_v2(cwd: &str, stdout: &str) -> GitProbeSnapshot {
    let mut snap = GitProbeSnapshot {
        cwd: cwd.to_string(),
        ..GitProbeSnapshot::default()
    };

    for line in stdout.lines() {
        if let Some(rest) = line.strip_prefix("# branch.head ") {
            let branch = rest.trim();
            if !branch.is_empty() && branch != "(detached)" {
                snap.branch = Some(branch.to_string());
            }
        } else if let Some(rest) = line.strip_prefix("# branch.oid ") {
            let oid = rest.trim();
            if snap.branch.is_none() && oid.len() >= 7 && oid != "(initial)" {
                snap.branch = Some(oid[..7].to_string());
            }
        } else if let Some(rest) = line.strip_prefix("# branch.ab ") {
            for part in rest.split_whitespace() {
                if let Some(a) = part.strip_prefix('+') {
                    snap.ahead = a.parse().unwrap_or(0);
                } else if let Some(b) = part.strip_prefix('-') {
                    snap.behind = b.parse().unwrap_or(0);
                }
            }
        } else if let Some(rest) = line.strip_prefix("1 ") {
            // Ordinary changed entry: `1 <XY> <sub> <mH> <mI> <mW> <hH> <hI> <path>`
            let mut parts = rest.splitn(8, ' ');
            if let Some(xy) = parts.next() {
                let bytes = xy.as_bytes();
                let x = bytes.first().copied().unwrap_or(b'.');
                let y = bytes.get(1).copied().unwrap_or(b'.');
                if x != b'.' {
                    snap.staged = snap.staged.saturating_add(1);
                }
                if y != b'.' {
                    snap.modified = snap.modified.saturating_add(1);
                }
                if let Some(path) = parts.nth(6)
                    && snap.changed_files.len() < MAX_CHANGED_FILES
                {
                    snap.changed_files.push(GitFileChange {
                        status: xy.to_string(),
                        path: path.to_string(),
                    });
                }
            }
        } else if let Some(rest) = line.strip_prefix("2 ") {
            // Rename/copy entry: `2 <XY> <sub> <mH> <mI> <mW> <hH> <hI> <Xscore> <path>\t<origPath>`
            let mut parts = rest.splitn(9, ' ');
            if let Some(xy) = parts.next() {
                let bytes = xy.as_bytes();
                let x = bytes.first().copied().unwrap_or(b'.');
                let y = bytes.get(1).copied().unwrap_or(b'.');
                if x != b'.' {
                    snap.staged = snap.staged.saturating_add(1);
                }
                if y != b'.' {
                    snap.modified = snap.modified.saturating_add(1);
                }
                if let Some(paths) = parts.nth(7)
                    && snap.changed_files.len() < MAX_CHANGED_FILES
                {
                    let display = paths.split('\t').next().unwrap_or(paths);
                    snap.changed_files.push(GitFileChange {
                        status: xy.to_string(),
                        path: display.to_string(),
                    });
                }
            }
        } else if let Some(rest) = line.strip_prefix("u ") {
            // Unmerged / conflicted entry
            snap.conflicted = snap.conflicted.saturating_add(1);
            let mut parts = rest.splitn(10, ' ');
            if let Some(xy) = parts.next()
                && let Some(path) = parts.nth(8)
                && snap.changed_files.len() < MAX_CHANGED_FILES
            {
                snap.changed_files.push(GitFileChange {
                    status: xy.to_string(),
                    path: path.to_string(),
                });
            }
        } else if let Some(path) = line.strip_prefix("? ") {
            snap.untracked = snap.untracked.saturating_add(1);
            if snap.changed_files.len() < MAX_CHANGED_FILES {
                snap.changed_files.push(GitFileChange {
                    status: "??".to_string(),
                    path: path.to_string(),
                });
            }
        }
    }

    snap
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RuntimeMarker {
    pub(crate) kind: &'static str,
    pub(crate) command: &'static str,
    pub(crate) arg: &'static str,
}

/// Detects the primary workspace runtime marker from files present in `cwd` (no parent traversal).
pub(crate) fn detect_runtime_marker(cwd: &Path) -> Option<RuntimeMarker> {
    if cwd.join("Cargo.toml").is_file() {
        return Some(RuntimeMarker {
            kind: "rust",
            command: "rustc",
            arg: "--version",
        });
    }
    if cwd.join("bun.lock").is_file() || cwd.join("bun.lockb").is_file() {
        return Some(RuntimeMarker {
            kind: "bun",
            command: "bun",
            arg: "--version",
        });
    }
    if cwd.join("deno.json").is_file() || cwd.join("deno.jsonc").is_file() {
        return Some(RuntimeMarker {
            kind: "deno",
            command: "deno",
            arg: "--version",
        });
    }
    if cwd.join("package.json").is_file() {
        return Some(RuntimeMarker {
            kind: "node",
            command: "node",
            arg: "-v",
        });
    }
    if cwd.join("go.mod").is_file() {
        return Some(RuntimeMarker {
            kind: "go",
            command: "go",
            arg: "version",
        });
    }
    if cwd.join("pyproject.toml").is_file() || cwd.join("requirements.txt").is_file() {
        return Some(RuntimeMarker {
            kind: "python",
            command: "python3",
            arg: "--version",
        });
    }
    None
}

/// Extracts a concise `major.minor[.patch]` version token from CLI version output.
pub fn parse_runtime_version(raw: &str) -> Option<String> {
    let first_line = raw.lines().next()?.trim();
    for token in first_line.split_whitespace() {
        let cleaned = token
            .trim_start_matches('v')
            .trim_start_matches("go")
            .trim_end_matches(',');
        let mut parts = cleaned.split('.');
        let major = parts.next()?;
        let minor = parts.next();
        if !major.is_empty()
            && major.chars().all(|c| c.is_ascii_digit())
            && let Some(minor) = minor
            && !minor.is_empty()
            && minor.chars().take_while(|c| c.is_ascii_digit()).count() > 0
        {
            let minor_digits: String = minor.chars().take_while(|c| c.is_ascii_digit()).collect();
            let patch = parts
                .next()
                .map(|p| {
                    p.chars()
                        .take_while(|c| c.is_ascii_digit())
                        .collect::<String>()
                })
                .filter(|p| !p.is_empty());
            return Some(match patch {
                Some(patch) => format!("{major}.{minor_digits}.{patch}"),
                None => format!("{major}.{minor_digits}"),
            });
        }
    }
    None
}

fn probe_runtime_sync(cwd: &str, cancelled: &AtomicBool) -> Option<RuntimeProbeSnapshot> {
    let path = Path::new(cwd);
    let marker = detect_runtime_marker(path)?;
    let mut cmd = std::process::Command::new(marker.command);
    cmd.arg(marker.arg).current_dir(cwd);
    let version = run_command_with_timeout(cmd, PROBE_COMMAND_TIMEOUT, cancelled)
        .and_then(|bytes| parse_runtime_version(&String::from_utf8_lossy(&bytes)));
    Some(RuntimeProbeSnapshot {
        cwd: cwd.to_string(),
        kind: marker.kind,
        version,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_flight_guard_clears_flag_on_panic_unwind() {
        let flag = Arc::new(AtomicBool::new(true));
        let flag_clone = Arc::clone(&flag);
        let panicked = std::panic::catch_unwind(move || {
            let _guard = InFlightGuard(flag_clone);
            panic!("simulated probe failure");
        });
        assert!(panicked.is_err());
        assert!(!flag.load(Ordering::Acquire));
    }

    #[test]
    fn command_runner_honors_cancellation_and_timeout() {
        let cancelled = AtomicBool::new(true);
        let cmd = std::process::Command::new("true");
        assert!(run_command_with_timeout(cmd, Duration::from_secs(1), &cancelled).is_none());

        #[cfg(unix)]
        {
            let active = AtomicBool::new(false);
            let mut slow = std::process::Command::new("sleep");
            slow.arg("10");
            let started = Instant::now();
            let result = run_command_with_timeout(slow, Duration::from_millis(60), &active);
            assert!(result.is_none());
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "timed-out subprocess should be killed promptly"
            );
        }
    }
}
