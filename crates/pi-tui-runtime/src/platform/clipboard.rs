use std::io::{self, Read as _, Write as _};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use base64::Engine as _;

const OSC52_MAX_RAW_BYTES: usize = 100_000;
const MAX_SUBPROCESS_STDERR_BYTES: u64 = 16 * 1024;
const MAX_SUBPROCESS_STDOUT_BYTES: u64 = 64 * 1024;
pub const CLIPBOARD_COMMAND_TIMEOUT: Duration = Duration::from_secs(2);

/// Native image/text paste runs off the terminal event loop. Like current Pi,
/// images become temporary file paths which the user can edit before submitting.
pub async fn read_clipboard_paste() -> Result<Option<String>, String> {
    tokio::task::spawn_blocking(|| {
        if ClipboardEnvironment::detect().ssh_session {
            return Err("native clipboard paste is unavailable over SSH; paste a file path or use @file at startup".to_string());
        }
        let mut clipboard = arboard::Clipboard::new().map_err(|error| error.to_string())?;
        match clipboard.get_image() {
            Ok(image) => {
                let path = save_clipboard_image(image)?;
                Ok(Some(path.to_string_lossy().into_owned()))
            }
            Err(arboard::Error::ContentNotAvailable) => match clipboard.get_text() {
                Ok(text) => Ok(Some(text)),
                Err(arboard::Error::ContentNotAvailable) => Ok(None),
                Err(error) => Err(error.to_string()),
            },
            Err(error) => Err(error.to_string()),
        }
    }).await.map_err(|error| format!("clipboard task failed: {error}"))?
}

fn save_clipboard_image(image: arboard::ImageData<'_>) -> Result<std::path::PathBuf, String> {
    let width = u32::try_from(image.width).map_err(|error| error.to_string())?;
    let height = u32::try_from(image.height).map_err(|error| error.to_string())?;
    let png = pi_media::image::encode_rgba_png(width, height, image.bytes.into_owned())
        .map_err(|error| error.to_string())?;
    let mut file = tempfile::Builder::new()
        .prefix("pi-clipboard-")
        .suffix(".png")
        .tempfile()
        .map_err(|error| error.to_string())?;
    file.write_all(&png).map_err(|error| error.to_string())?;
    // Keep the file after exit so a saved prompt's path remains readable, as in Pi.
    file.into_temp_path()
        .keep()
        .map_err(|error| error.to_string())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClipboardCopyFeedback {
    pub flash: Option<String>,
    pub status: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClipboardCopyCompleted {
    pub result: Result<Option<ClipboardCopyFeedback>, String>,
}

pub trait ClipboardWriter: Send {
    fn set_text(&mut self, text: &str) -> Result<(), String>;

    /// Enqueues or performs a copy with optional UI completion feedback.
    ///
    /// Synchronous writers (`SystemClipboard`, test doubles) execute inline and return
    /// `Some(result)`. Async background workers ([`ClipboardWorker`]) coalesce onto a
    /// single background `spawn_blocking` slot, report completion via `AppMessage`, and
    /// return `None`.
    fn set_text_with_feedback(
        &mut self,
        text: &str,
        _feedback: Option<ClipboardCopyFeedback>,
    ) -> Option<Result<(), String>> {
        Some(self.set_text(text))
    }

    /// Enqueues or executes a copy where the caller awaits the exact backend outcome
    /// without coalescing away rapid extension requests.
    ///
    /// Synchronous writers execute inline and return `Ok(None)` or `Err(error)`.
    /// Async background workers ([`ClipboardWorker`]) enqueue onto a FIFO queue and return
    /// `Ok(Some(receiver))`.
    fn set_text_awaited(
        &mut self,
        text: &str,
    ) -> Result<Option<tokio::sync::oneshot::Receiver<Result<(), String>>>, String> {
        self.set_text(text).map(|()| None)
    }
}

struct ClipboardJob {
    text: String,
    feedback: Option<ClipboardCopyFeedback>,
}

struct AwaitedClipboardJob {
    text: String,
    reply: tokio::sync::oneshot::Sender<Result<(), String>>,
}

enum NextClipboardJob {
    Awaited(AwaitedClipboardJob),
    Coalesced(ClipboardJob),
}

#[derive(Default)]
struct ClipboardWorkerSlot {
    pending: Option<ClipboardJob>,
    awaited: std::collections::VecDeque<AwaitedClipboardJob>,
    worker_running: bool,
}

struct WorkerRunningGuard {
    slot: Arc<Mutex<ClipboardWorkerSlot>>,
    disarmed: bool,
}

impl Drop for WorkerRunningGuard {
    fn drop(&mut self) {
        if !self.disarmed {
            let mut guard = self
                .slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.worker_running = false;
        }
    }
}

/// Bounded single-slot coalescing background clipboard worker.
///
/// Rapid selection or copy requests overwrite the single pending slot while an in-flight
/// clipboard write is running on a `spawn_blocking` worker thread, preventing TUI frame
/// stalls on slow WSL `powershell.exe`, `tmux`, or X11/Wayland clipboard backends.
pub struct ClipboardWorker {
    slot: Arc<Mutex<ClipboardWorkerSlot>>,
    writer: Arc<Mutex<Box<dyn ClipboardWriter>>>,
    completed_tx: tokio::sync::mpsc::UnboundedSender<ClipboardCopyCompleted>,
}

impl ClipboardWorker {
    pub fn new() -> (
        Self,
        tokio::sync::mpsc::UnboundedReceiver<ClipboardCopyCompleted>,
    ) {
        Self::with_writer(Box::new(SystemClipboard::default()))
    }

    pub fn with_writer(
        writer: Box<dyn ClipboardWriter>,
    ) -> (
        Self,
        tokio::sync::mpsc::UnboundedReceiver<ClipboardCopyCompleted>,
    ) {
        let (completed_tx, completed_rx) = tokio::sync::mpsc::unbounded_channel();
        (
            Self {
                slot: Arc::new(Mutex::new(ClipboardWorkerSlot::default())),
                writer: Arc::new(Mutex::new(writer)),
                completed_tx,
            },
            completed_rx,
        )
    }

    fn enqueue(&self, text: &str, feedback: Option<ClipboardCopyFeedback>) {
        let should_spawn = {
            let mut guard = self
                .slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.pending = Some(ClipboardJob {
                text: text.to_owned(),
                feedback,
            });
            if guard.worker_running {
                false
            } else {
                guard.worker_running = true;
                true
            }
        };
        self.spawn_worker_if_needed(should_spawn);
    }

    fn spawn_worker_if_needed(&self, should_spawn: bool) {
        if !should_spawn {
            return;
        }

        let slot = Arc::clone(&self.slot);
        let writer = Arc::clone(&self.writer);
        let completed_tx = self.completed_tx.clone();
        let worker_fn = move || {
            let mut reset_guard = WorkerRunningGuard {
                slot: Arc::clone(&slot),
                disarmed: false,
            };
            loop {
                let job = {
                    let mut guard = slot
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(awaited) = guard.awaited.pop_front() {
                        NextClipboardJob::Awaited(awaited)
                    } else if let Some(coalesced) = guard.pending.take() {
                        NextClipboardJob::Coalesced(coalesced)
                    } else {
                        guard.worker_running = false;
                        reset_guard.disarmed = true;
                        break;
                    }
                };
                match job {
                    NextClipboardJob::Awaited(job) => {
                        let result = {
                            let mut w = writer
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            w.set_text(&job.text)
                        };
                        let _ = job.reply.send(result);
                    }
                    NextClipboardJob::Coalesced(job) => {
                        let result = {
                            let mut w = writer
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            w.set_text(&job.text)
                        };
                        let _ = completed_tx.send(ClipboardCopyCompleted {
                            result: result.map(|()| job.feedback),
                        });
                    }
                }
            }
        };

        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(worker_fn);
        } else {
            let _ = std::thread::Builder::new()
                .name("pi-tui-clipboard".into())
                .spawn(worker_fn);
        }
    }
}

impl ClipboardWriter for ClipboardWorker {
    fn set_text(&mut self, text: &str) -> Result<(), String> {
        self.enqueue(text, None);
        Ok(())
    }

    fn set_text_with_feedback(
        &mut self,
        text: &str,
        feedback: Option<ClipboardCopyFeedback>,
    ) -> Option<Result<(), String>> {
        self.enqueue(text, feedback);
        None
    }

    fn set_text_awaited(
        &mut self,
        text: &str,
    ) -> Result<Option<tokio::sync::oneshot::Receiver<Result<(), String>>>, String> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let should_spawn = {
            let mut guard = self
                .slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.awaited.push_back(AwaitedClipboardJob {
                text: text.to_owned(),
                reply: tx,
            });
            if guard.worker_running {
                false
            } else {
                guard.worker_running = true;
                true
            }
        };
        self.spawn_worker_if_needed(should_spawn);
        Ok(Some(rx))
    }
}

#[derive(Default)]
pub struct SystemClipboard {
    native: Option<arboard::Clipboard>,
    tmux_capability: TmuxCapabilityCache,
}

impl ClipboardWriter for SystemClipboard {
    fn set_text(&mut self, text: &str) -> Result<(), String> {
        let environment = ClipboardEnvironment::detect();
        let Self {
            native,
            tmux_capability,
        } = self;
        copy_text_with(
            text,
            environment,
            |text| Self::set_native_text(native, text),
            wsl_clipboard_copy,
            |text| tmux_clipboard_copy(tmux_capability, text),
            osc52_copy,
        )
    }
}

impl SystemClipboard {
    fn set_native_text(native: &mut Option<arboard::Clipboard>, text: &str) -> Result<(), String> {
        if native.is_none() {
            *native = Some(
                arboard::Clipboard::new()
                    .map_err(|error| format!("clipboard unavailable: {error}"))?,
            );
        }
        native
            .as_mut()
            .expect("clipboard initialized")
            .set_text(text.to_string())
            .map_err(|error| format!("failed to set clipboard text: {error}"))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ClipboardEnvironment {
    ssh_session: bool,
    tmux_session: bool,
    wsl_session: bool,
}

impl ClipboardEnvironment {
    fn detect() -> Self {
        Self {
            ssh_session: std::env::var_os("SSH_TTY").is_some()
                || std::env::var_os("SSH_CONNECTION").is_some(),
            tmux_session: std::env::var_os("TMUX").is_some()
                || std::env::var_os("TMUX_PANE").is_some(),
            wsl_session: is_wsl_session(),
        }
    }
}

fn copy_text_with(
    text: &str,
    environment: ClipboardEnvironment,
    mut native_copy: impl FnMut(&str) -> Result<(), String>,
    wsl_copy: impl Fn(&str) -> Result<(), String>,
    tmux_copy: impl Fn(&str) -> Result<(), String>,
    osc52_copy: impl Fn(&str) -> Result<(), String>,
) -> Result<(), String> {
    if environment.ssh_session {
        return terminal_copy_with(text, environment.tmux_session, &tmux_copy, &osc52_copy)
            .map_err(|error| format!("terminal clipboard failed over SSH: {error}"));
    }

    match native_copy(text) {
        Ok(()) => Ok(()),
        Err(native_error) if environment.wsl_session => match wsl_copy(text) {
            Ok(()) => Ok(()),
            Err(wsl_error) => terminal_copy_with(
                text,
                environment.tmux_session,
                &tmux_copy,
                &osc52_copy,
            )
            .map_err(|terminal_error| {
                format!(
                    "native clipboard: {native_error}; WSL clipboard: {wsl_error}; terminal clipboard: {terminal_error}"
                )
            }),
        },
        Err(native_error) => terminal_copy_with(
            text,
            environment.tmux_session,
            &tmux_copy,
            &osc52_copy,
        )
        .map_err(|terminal_error| {
            format!("native clipboard: {native_error}; terminal clipboard: {terminal_error}")
        }),
    }
}

fn terminal_copy_with(
    text: &str,
    tmux_session: bool,
    tmux_copy: &impl Fn(&str) -> Result<(), String>,
    osc52_copy: &impl Fn(&str) -> Result<(), String>,
) -> Result<(), String> {
    if tmux_session {
        match tmux_copy(text) {
            Ok(()) => return Ok(()),
            Err(tmux_error) => {
                return osc52_copy(text).map_err(|osc52_error| {
                    format!("tmux clipboard: {tmux_error}; OSC 52: {osc52_error}")
                });
            }
        }
    }
    osc52_copy(text).map_err(|error| format!("OSC 52: {error}"))
}

#[cfg(target_os = "linux")]
pub fn is_wsl_session() -> bool {
    if std::env::var_os("WSL_DISTRO_NAME").is_some() || std::env::var_os("WSL_INTEROP").is_some() {
        return true;
    }
    ["/proc/sys/kernel/osrelease", "/proc/version"]
        .into_iter()
        .filter_map(|path| std::fs::read_to_string(path).ok())
        .any(|contents| contents.to_ascii_lowercase().contains("microsoft"))
}

#[cfg(not(target_os = "linux"))]
pub fn is_wsl_session() -> bool {
    false
}

#[cfg(target_os = "linux")]
fn wsl_clipboard_copy(text: &str) -> Result<(), String> {
    run_copy_command_with_timeout(
        "powershell.exe",
        &[
            "-NoProfile",
            "-Command",
            "[Console]::InputEncoding = [System.Text.Encoding]::UTF8; $ErrorActionPreference = 'Stop'; $text = [Console]::In.ReadToEnd(); Set-Clipboard -Value $text",
        ],
        text,
        CLIPBOARD_COMMAND_TIMEOUT,
    )
}

#[cfg(not(target_os = "linux"))]
fn wsl_clipboard_copy(_text: &str) -> Result<(), String> {
    Err("WSL clipboard unavailable on this platform".to_string())
}

fn tmux_clipboard_copy(cache: &TmuxCapabilityCache, text: &str) -> Result<(), String> {
    tmux_clipboard_copy_cached(
        cache,
        text,
        |args| command_output_with_timeout("tmux", args, CLIPBOARD_COMMAND_TIMEOUT),
        |payload| {
            run_copy_command_with_timeout(
                "tmux",
                &["load-buffer", "-w", "-"],
                payload,
                CLIPBOARD_COMMAND_TIMEOUT,
            )
        },
    )
}

#[derive(Default)]
struct TmuxCapabilityCache {
    probed: OnceLock<Result<(), String>>,
}

impl TmuxCapabilityCache {
    fn check_with(&self, probe: impl FnOnce() -> Result<(), String>) -> Result<(), String> {
        self.probed.get_or_init(probe).clone()
    }
}

fn tmux_clipboard_copy_cached(
    cache: &TmuxCapabilityCache,
    text: &str,
    mut query: impl FnMut(&[&str]) -> Result<String, String>,
    mut load_buffer: impl FnMut(&str) -> Result<(), String>,
) -> Result<(), String> {
    cache.check_with(|| {
        let set_clipboard = query(&["show-options", "-gv", "set-clipboard"])?;
        if set_clipboard.trim() == "off" {
            return Err("clipboard forwarding is disabled".to_string());
        }
        let terminal_info = query(&["info"])?;
        if terminal_info
            .lines()
            .any(|line| line.contains("Ms: [missing]"))
        {
            return Err("clipboard forwarding lacks the Ms capability".to_string());
        }
        Ok(())
    })?;
    load_buffer(text)
}

pub(crate) fn command_output_with_timeout(
    program: &str,
    arguments: &[&str],
    timeout: Duration,
) -> Result<String, String> {
    let deadline = Instant::now() + timeout;
    let mut child = Command::new(program)
        .args(arguments)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("failed to spawn {program}: {error}"))?;

    let stdout_rx = child.stdout.take().map(|stdout| {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stdout
                .take(MAX_SUBPROCESS_STDOUT_BYTES)
                .read_to_end(&mut buf);
            let _ = tx.send(buf);
        });
        rx
    });
    let stderr_rx = child.stderr.take().map(|stderr| {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stderr
                .take(MAX_SUBPROCESS_STDERR_BYTES)
                .read_to_end(&mut buf);
            let _ = tx.send(buf);
        });
        rx
    });

    let status = wait_child_until_deadline(&mut child, program, timeout, deadline)?;
    if status.success() {
        let stdout = match stdout_rx {
            Some(rx) => rx
                .recv_timeout(remaining_pipe_budget(deadline))
                .map_err(|_| {
                    format!("{program} stdout timed out after {}ms", timeout.as_millis())
                })?,
            None => Vec::new(),
        };
        String::from_utf8(stdout)
            .map_err(|error| format!("{program} output was not UTF-8: {error}"))
    } else {
        let stderr = stderr_rx
            .and_then(|rx| rx.recv_timeout(remaining_pipe_budget(deadline)).ok())
            .unwrap_or_default();
        Err(command_failure(program, status, &stderr))
    }
}

pub(crate) fn run_copy_command_with_timeout(
    program: &str,
    arguments: &[&str],
    text: &str,
    timeout: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    let mut child = Command::new(program)
        .args(arguments)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("failed to spawn {program}: {error}"))?;
    let Some(mut stdin) = child.stdin.take() else {
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!("failed to open {program} stdin"));
    };

    let payload = text.as_bytes().to_vec();
    let (stdin_tx, stdin_rx) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = stdin_tx.send(stdin.write_all(&payload));
    });
    let stderr_rx = child.stderr.take().map(|stderr| {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stderr
                .take(MAX_SUBPROCESS_STDERR_BYTES)
                .read_to_end(&mut buf);
            let _ = tx.send(buf);
        });
        rx
    });

    let status = wait_child_until_deadline(&mut child, program, timeout, deadline)?;
    let write_result = match stdin_rx.recv_timeout(remaining_pipe_budget(deadline)) {
        Ok(result) => result,
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            return Err(format!(
                "{program} stdin write timed out after {}ms",
                timeout.as_millis()
            ));
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            return Err(format!("{program} stdin writer panicked"));
        }
    };

    if status.success() {
        write_result.map_err(|error| format!("failed to write to {program}: {error}"))
    } else {
        let stderr = stderr_rx
            .and_then(|rx| rx.recv_timeout(remaining_pipe_budget(deadline)).ok())
            .unwrap_or_default();
        Err(command_failure(program, status, &stderr))
    }
}

fn remaining_pipe_budget(deadline: Instant) -> Duration {
    deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(25))
}

fn wait_child_until_deadline(
    child: &mut std::process::Child,
    program: &str,
    timeout: Duration,
    deadline: Instant,
) -> Result<std::process::ExitStatus, String> {
    let mut backoff = Duration::from_millis(1);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Ok(status),
            Ok(None) => {
                let now = Instant::now();
                if now >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(format!(
                        "{program} timed out after {}ms",
                        timeout.as_millis()
                    ));
                }
                std::thread::sleep((deadline - now).min(backoff));
                backoff = (backoff * 2).min(Duration::from_millis(10));
            }
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("failed to wait for {program}: {error}"));
            }
        }
    }
}

fn command_failure(program: &str, status: std::process::ExitStatus, stderr: &[u8]) -> String {
    let stderr = String::from_utf8_lossy(stderr).trim().to_string();
    if stderr.is_empty() {
        format!("{program} exited with status {status}")
    } else {
        format!("{program} failed: {stderr}")
    }
}

fn osc52_copy(text: &str) -> Result<(), String> {
    let tmux_session =
        std::env::var_os("TMUX").is_some() || std::env::var_os("TMUX_PANE").is_some();
    let sequence = osc52_sequence(text, tmux_session)?;
    #[cfg(unix)]
    if let Ok(tty) = std::fs::OpenOptions::new().write(true).open("/dev/tty")
        && write_osc52(tty, &sequence).is_ok()
    {
        return Ok(());
    }
    write_osc52(io::stdout().lock(), &sequence)
}

fn osc52_sequence(text: &str, tmux_session: bool) -> Result<String, String> {
    if text.len() > OSC52_MAX_RAW_BYTES {
        return Err(format!(
            "payload too large ({} bytes; max {OSC52_MAX_RAW_BYTES})",
            text.len()
        ));
    }
    let encoded = base64::engine::general_purpose::STANDARD.encode(text.as_bytes());
    if tmux_session {
        Ok(format!("\x1bPtmux;\x1b\x1b]52;c;{encoded}\x07\x1b\\"))
    } else {
        Ok(format!("\x1b]52;c;{encoded}\x07"))
    }
}

fn write_osc52(mut writer: impl io::Write, sequence: &str) -> Result<(), String> {
    writer
        .write_all(sequence.as_bytes())
        .map_err(|error| format!("failed to write OSC 52: {error}"))?;
    writer
        .flush()
        .map_err(|error| format!("failed to flush OSC 52: {error}"))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[test]
    fn clipboard_image_becomes_a_readable_png_file() {
        let path = save_clipboard_image(arboard::ImageData {
            width: 1,
            height: 1,
            bytes: std::borrow::Cow::Owned(vec![1, 2, 3, 255]),
        })
        .unwrap();
        // Adopt ownership for cleanup only in the test; product files persist.
        let file = tempfile::TempPath::try_from_path(path).unwrap();
        let bytes = std::fs::read(&file).unwrap();
        let image =
            pi_media::image::process_image(&bytes, &pi_media::image::ImagePolicy::default())
                .unwrap();
        assert_eq!(image.content.mime_type, "image/png");
        assert!(
            file.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("pi-clipboard-")
        );
    }

    #[test]
    fn osc52_sequence_encodes_unicode_for_the_host_terminal() {
        assert_eq!(
            osc52_sequence("复制", false).unwrap(),
            "\x1b]52;c;5aSN5Yi2\x07"
        );
    }

    #[test]
    fn osc52_sequence_wraps_tmux_and_rejects_large_payloads() {
        assert_eq!(
            osc52_sequence("copy", true).unwrap(),
            "\x1bPtmux;\x1b\x1b]52;c;Y29weQ==\x07\x1b\\"
        );
        let error = osc52_sequence(&"x".repeat(OSC52_MAX_RAW_BYTES + 1), false).unwrap_err();
        assert!(error.contains("payload too large"));
    }

    #[test]
    fn local_copy_prefers_the_native_clipboard() {
        let native_called = Cell::new(false);
        let terminal_called = Cell::new(false);
        copy_text_with(
            "copy",
            ClipboardEnvironment {
                ssh_session: false,
                tmux_session: false,
                wsl_session: false,
            },
            |_| {
                native_called.set(true);
                Ok(())
            },
            |_| panic!("WSL should not be called"),
            |_| panic!("tmux should not be called"),
            |_| {
                terminal_called.set(true);
                Ok(())
            },
        )
        .unwrap();

        assert!(native_called.get());
        assert!(!terminal_called.get());
    }

    #[test]
    fn ssh_copy_uses_tmux_then_osc52_without_touching_native_clipboard() {
        let tmux_called = Cell::new(false);
        let osc52_called = Cell::new(false);
        copy_text_with(
            "copy",
            ClipboardEnvironment {
                ssh_session: true,
                tmux_session: true,
                wsl_session: false,
            },
            |_| panic!("native clipboard should not be called over SSH"),
            |_| panic!("WSL should not be called"),
            |_| {
                tmux_called.set(true);
                Err("unavailable".to_string())
            },
            |_| {
                osc52_called.set(true);
                Ok(())
            },
        )
        .unwrap();

        assert!(tmux_called.get());
        assert!(osc52_called.get());
    }

    #[test]
    fn wsl_copy_falls_back_through_powershell_before_terminal_copy() {
        let wsl_called = Cell::new(false);
        let terminal_called = Cell::new(false);
        copy_text_with(
            "copy",
            ClipboardEnvironment {
                ssh_session: false,
                tmux_session: false,
                wsl_session: true,
            },
            |_| Err("native unavailable".to_string()),
            |_| {
                wsl_called.set(true);
                Ok(())
            },
            |_| panic!("tmux should not be called"),
            |_| {
                terminal_called.set(true);
                Ok(())
            },
        )
        .unwrap();

        assert!(wsl_called.get());
        assert!(!terminal_called.get());
    }

    #[cfg(unix)]
    #[test]
    fn clipboard_copy_command_with_timeout_kills_sleeping_subprocess() {
        let started = std::time::Instant::now();
        let error = run_copy_command_with_timeout(
            "sleep",
            &["10"],
            "ignored stdin payload",
            std::time::Duration::from_millis(100),
        )
        .expect_err("sleeping clipboard command should time out");
        assert!(
            error.contains("timed out"),
            "expected timeout error message, got: {error}"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(3),
            "timed-out subprocess should be killed promptly, took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn clipboard_tmux_capability_probe_is_cached_across_copies() {
        let cache = TmuxCapabilityCache::default();
        let query_calls = Cell::new(0usize);
        let load_calls = Cell::new(0usize);

        for _ in 0..4 {
            tmux_clipboard_copy_cached(
                &cache,
                "selected text",
                |args| {
                    query_calls.set(query_calls.get() + 1);
                    match args {
                        ["show-options", "-gv", "set-clipboard"] => Ok("on\n".to_string()),
                        ["info"] => Ok("123: Ms: (string) \\033]52;%p1%s;%p2%s\\007\n".to_string()),
                        other => panic!("unexpected tmux query: {other:?}"),
                    }
                },
                |_| {
                    load_calls.set(load_calls.get() + 1);
                    Ok(())
                },
            )
            .unwrap();
        }

        assert_eq!(
            query_calls.get(),
            2,
            "tmux show-options + info should only be probed once per session cache"
        );
        assert_eq!(load_calls.get(), 4);
    }

    #[tokio::test]
    async fn clipboard_worker_coalesces_pending_copies_and_reports_results() {
        struct GatedClipboard {
            started_tx: Option<std::sync::mpsc::Sender<()>>,
            release_rx: Option<std::sync::mpsc::Receiver<()>>,
            recorded: Arc<Mutex<Vec<String>>>,
        }

        impl ClipboardWriter for GatedClipboard {
            fn set_text(&mut self, text: &str) -> Result<(), String> {
                if let Some(tx) = self.started_tx.take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release_rx.take() {
                    let _ = rx.recv();
                }
                if text == "FAIL_ME" {
                    return Err("backend timed out".to_string());
                }
                self.recorded.lock().unwrap().push(text.to_string());
                Ok(())
            }
        }

        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let (mut worker, mut rx) = ClipboardWorker::with_writer(Box::new(GatedClipboard {
            started_tx: Some(started_tx),
            release_rx: Some(release_rx),
            recorded: Arc::clone(&recorded),
        }));

        // First copy holds the worker; burst of 3 subsequent copies must coalesce to the latest.
        assert!(
            worker
                .set_text_with_feedback(
                    "first",
                    Some(ClipboardCopyFeedback {
                        flash: Some("Copied!".into()),
                        status: "Copied 5 characters".into(),
                    }),
                )
                .is_none()
        );
        tokio::task::spawn_blocking(move || started_rx.recv().unwrap())
            .await
            .unwrap();

        worker.set_text("dropped-1").unwrap();
        worker.set_text("dropped-2").unwrap();
        worker.set_text_with_feedback(
            "latest",
            Some(ClipboardCopyFeedback {
                flash: Some("Copied!".into()),
                status: "Copied 6 characters".into(),
            }),
        );
        let _ = release_tx.send(());

        let first_done = rx.recv().await.unwrap();
        assert_eq!(
            first_done.result.unwrap().unwrap().status,
            "Copied 5 characters"
        );
        let second_done = rx.recv().await.unwrap();
        assert_eq!(
            second_done.result.unwrap().unwrap().status,
            "Copied 6 characters"
        );
        assert_eq!(*recorded.lock().unwrap(), vec!["first", "latest"]);

        worker.set_text("FAIL_ME").unwrap();
        let err_done = rx.recv().await.unwrap();
        assert_eq!(err_done.result.unwrap_err(), "backend timed out");
    }

    #[tokio::test]
    async fn clipboard_worker_set_text_awaited_preserves_fifo_and_propagates_errors() {
        struct GatedAwaitedClipboard {
            started_tx: Option<std::sync::mpsc::Sender<()>>,
            release_rx: Option<std::sync::mpsc::Receiver<()>>,
            recorded: Arc<Mutex<Vec<String>>>,
        }
        impl ClipboardWriter for GatedAwaitedClipboard {
            fn set_text(&mut self, text: &str) -> Result<(), String> {
                if let Some(tx) = self.started_tx.take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release_rx.take() {
                    let _ = rx.recv();
                }
                if text == "FAIL_ME" {
                    return Err("backend timed out".to_string());
                }
                self.recorded.lock().unwrap().push(text.to_string());
                Ok(())
            }
        }

        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let (mut worker, _rx) = ClipboardWorker::with_writer(Box::new(GatedAwaitedClipboard {
            started_tx: Some(started_tx),
            release_rx: Some(release_rx),
            recorded: Arc::clone(&recorded),
        }));

        let rx1 = worker.set_text_awaited("first").unwrap().unwrap();
        tokio::task::spawn_blocking(move || started_rx.recv().unwrap())
            .await
            .unwrap();
        let rx2 = worker.set_text_awaited("FAIL_ME").unwrap().unwrap();
        let rx3 = worker.set_text_awaited("third").unwrap().unwrap();
        let _ = release_tx.send(());

        assert_eq!(rx1.await.unwrap(), Ok(()));
        assert_eq!(rx2.await.unwrap(), Err("backend timed out".to_string()));
        assert_eq!(rx3.await.unwrap(), Ok(()));
        assert_eq!(*recorded.lock().unwrap(), vec!["first", "third"]);
    }

    #[cfg(unix)]
    #[test]
    fn copy_and_output_commands_do_not_hang_when_grandchild_inherits_pipes() {
        let start = Instant::now();
        let _ = super::run_copy_command_with_timeout(
            "sh",
            &["-c", "cat >/dev/null; (sleep 3) & exit 0"],
            "hello",
            Duration::from_millis(200),
        );
        assert!(
            start.elapsed() < Duration::from_millis(1200),
            "run_copy_command_with_timeout hung on inherited stderr pipe: {:?}",
            start.elapsed()
        );

        let start_out = Instant::now();
        let _ = super::command_output_with_timeout(
            "sh",
            &["-c", "printf ok; (sleep 3) & exit 0"],
            Duration::from_millis(200),
        );
        assert!(
            start_out.elapsed() < Duration::from_millis(1200),
            "command_output_with_timeout hung on inherited stdout/stderr pipe: {:?}",
            start_out.elapsed()
        );
    }
}
