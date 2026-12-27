use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{SpanStatus, TelemetryRecord, TelemetrySink};

pub const TELEMETRY_LOG_ENV: &str = "PI_TELEMETRY_LOG";
pub const DEFAULT_MAX_LOG_FILE_BYTES: u64 = 5 * 1024 * 1024;
pub const DEFAULT_RING_CAPACITY: usize = 512;
pub const FLIGHT_RECORDER_QUEUE_CAPACITY: usize = 4096;
const ACTIVE_LOG_NAME: &str = "telemetry.jsonl";
const ROTATED_LOG_NAME: &str = "telemetry.1.jsonl";

#[derive(Debug, Clone)]
pub struct FlightRecorderConfig {
    pub log_dir: PathBuf,
    pub max_file_bytes: u64,
    pub ring_capacity: usize,
}

impl FlightRecorderConfig {
    pub fn new(log_dir: impl Into<PathBuf>) -> Self {
        Self {
            log_dir: log_dir.into(),
            max_file_bytes: DEFAULT_MAX_LOG_FILE_BYTES,
            ring_capacity: DEFAULT_RING_CAPACITY,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FlightRecorderEntry {
    pub ts_ms: u64,
    pub pid: u32,
    pub record: TelemetryRecord,
}

enum WriterCommand {
    Write(Vec<u8>),
    Flush(SyncSender<()>),
    Shutdown,
}

struct BackgroundWriterHandle {
    tx: SyncSender<WriterCommand>,
    join: Option<JoinHandle<()>>,
}

struct RecorderState {
    ring: VecDeque<FlightRecorderEntry>,
    writer: Option<BackgroundWriterHandle>,
}

/// Bounded in-memory ring buffer + async background size-rotated, credential-scrubbed JSONL flight recorder.
///
/// File creation and background writer thread spawning are lazy (triggered on the first recorded
/// span when `max_file_bytes > 0`) and any I/O failure or full queue degrades silently without
/// blocking caller async executor threads.
pub struct FlightRecorderSink {
    config: FlightRecorderConfig,
    pid: u32,
    state: Mutex<RecorderState>,
}

impl FlightRecorderSink {
    pub fn new(config: FlightRecorderConfig) -> Self {
        let capacity = config.ring_capacity.max(1);
        Self {
            config,
            pid: std::process::id(),
            state: Mutex::new(RecorderState {
                ring: VecDeque::with_capacity(capacity.min(1024)),
                writer: None,
            }),
        }
    }

    pub const fn queue_capacity() -> usize {
        FLIGHT_RECORDER_QUEUE_CAPACITY
    }

    pub fn recent_entries(&self) -> Vec<FlightRecorderEntry> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ring
            .iter()
            .cloned()
            .collect()
    }

    pub fn flush(&self) {
        let tx = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.writer.as_ref().map(|w| w.tx.clone())
        };
        let Some(tx) = tx else {
            return;
        };
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        if tx.send(WriterCommand::Flush(ack_tx)).is_ok() {
            let _ = ack_rx.recv();
        }
    }

    fn ensure_writer_locked(&self, state: &mut RecorderState) -> Option<SyncSender<WriterCommand>> {
        if self.config.max_file_bytes == 0 {
            return None;
        }
        if let Some(existing) = &state.writer {
            return Some(existing.tx.clone());
        }
        let (tx, rx) = mpsc::sync_channel::<WriterCommand>(FLIGHT_RECORDER_QUEUE_CAPACITY);
        let config = self.config.clone();
        let join = std::thread::Builder::new()
            .name("pi-flight-recorder".to_string())
            .spawn(move || run_writer_loop(config, rx))
            .ok()?;
        state.writer = Some(BackgroundWriterHandle {
            tx: tx.clone(),
            join: Some(join),
        });
        Some(tx)
    }
}

impl Drop for FlightRecorderSink {
    fn drop(&mut self) {
        let writer = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .writer
            .take();
        if let Some(mut handle) = writer {
            let _ = handle.tx.send(WriterCommand::Shutdown);
            if let Some(join) = handle.join.take() {
                let _ = join.join();
            }
        }
    }
}

fn run_writer_loop(config: FlightRecorderConfig, rx: mpsc::Receiver<WriterCommand>) {
    let mut file_state: Option<(File, u64)> = None;
    while let Ok(cmd) = rx.recv() {
        match cmd {
            WriterCommand::Write(line) => {
                write_entry_line(&config, &mut file_state, &line);
            }
            WriterCommand::Flush(ack) => {
                if let Some((file, _)) = &mut file_state {
                    let _ = file.flush();
                }
                let _ = ack.send(());
            }
            WriterCommand::Shutdown => {
                if let Some((file, _)) = &mut file_state {
                    let _ = file.flush();
                }
                break;
            }
        }
    }
}

fn write_entry_line(
    config: &FlightRecorderConfig,
    file_state: &mut Option<(File, u64)>,
    line: &[u8],
) {
    if config.max_file_bytes == 0 {
        return;
    }
    let active_path = config.log_dir.join(ACTIVE_LOG_NAME);
    if file_state.is_none() {
        if fs::create_dir_all(&config.log_dir).is_err() {
            return;
        }
        let Ok(file) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&active_path)
        else {
            return;
        };
        let len = file.metadata().map(|m| m.len()).unwrap_or(0);
        *file_state = Some((file, len));
    }

    let needs_rotation = file_state.as_ref().is_some_and(|(_, current_len)| {
        current_len.saturating_add(line.len() as u64) > config.max_file_bytes && *current_len > 0
    });
    if needs_rotation {
        *file_state = None;
        let rotated_path = config.log_dir.join(ROTATED_LOG_NAME);
        let _ = fs::rename(&active_path, &rotated_path);
        let Ok(file) = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&active_path)
        else {
            return;
        };
        *file_state = Some((file, 0));
    }

    if let Some((file, current_len)) = file_state {
        if file.write_all(line).is_ok() {
            *current_len = current_len.saturating_add(line.len() as u64);
        } else {
            *file_state = None;
        }
    }
}

impl TelemetrySink for FlightRecorderSink {
    fn record(&self, mut record: TelemetryRecord) {
        match &mut record {
            TelemetryRecord::Start { attributes, .. } | TelemetryRecord::End { attributes, .. } => {
                scrub_sensitive_json(attributes);
            }
        }
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0);
        let entry = FlightRecorderEntry {
            ts_ms,
            pid: self.pid,
            record,
        };
        let encoded = if self.config.max_file_bytes > 0 {
            serde_json::to_vec(&entry).ok().map(|mut bytes| {
                bytes.push(b'\n');
                bytes
            })
        } else {
            None
        };

        let tx = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let cap = self.config.ring_capacity.max(1);
            if state.ring.len() >= cap {
                state.ring.pop_front();
            }
            state.ring.push_back(entry);
            encoded
                .as_ref()
                .and_then(|_| self.ensure_writer_locked(&mut state))
        };
        if let (Some(tx), Some(line)) = (tx, encoded) {
            let _ = tx.try_send(WriterCommand::Write(line));
        }
    }

    fn flush(&self) {
        FlightRecorderSink::flush(self);
    }
}

/// Generation-scoped gate so disk-backed telemetry stays inactive until a session is
/// confirmed persistent (preserving `--no-session` zero-footprint guarantees).
pub struct GatedTelemetrySink {
    enabled: AtomicBool,
    inner: Arc<dyn TelemetrySink>,
}

impl GatedTelemetrySink {
    pub fn new(inner: Arc<dyn TelemetrySink>, initially_enabled: bool) -> Arc<Self> {
        Arc::new(Self {
            enabled: AtomicBool::new(initially_enabled),
            inner,
        })
    }

    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Release);
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    pub fn flush(&self) {
        self.inner.flush();
    }
}

impl TelemetrySink for GatedTelemetrySink {
    fn is_enabled(&self) -> bool {
        GatedTelemetrySink::is_enabled(self) && self.inner.is_enabled()
    }

    fn record(&self, record: TelemetryRecord) {
        if GatedTelemetrySink::is_enabled(self) {
            self.inner.record(record);
        }
    }

    fn flush(&self) {
        GatedTelemetrySink::flush(self);
    }
}

/// Resolves `PI_TELEMETRY_LOG` override: `Some(true)` forces logging on, `Some(false)` forces off.
pub fn env_telemetry_log_override() -> Option<bool> {
    let raw = std::env::var(TELEMETRY_LOG_ENV).ok()?;
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

pub fn scrub_sensitive_json(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, val) in map.iter_mut() {
                if is_sensitive_key(key) {
                    *val = Value::String("[REDACTED]".to_string());
                } else {
                    scrub_sensitive_json(val);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                scrub_sensitive_json(item);
            }
        }
        Value::String(text) => {
            if looks_like_secret_token(text) {
                *text = "[REDACTED]".to_string();
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

fn is_sensitive_key(key: &str) -> bool {
    let normalized: String = key
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect();
    matches!(
        normalized.as_str(),
        "apikey"
            | "xapikey"
            | "token"
            | "accesstoken"
            | "refreshtoken"
            | "idtoken"
            | "oauthtoken"
            | "secret"
            | "clientsecret"
            | "password"
            | "authorization"
            | "proxyauthorization"
            | "cookie"
            | "setcookie"
    )
}

fn looks_like_secret_token(text: &str) -> bool {
    let trimmed = text.trim();
    let lower = trimmed.to_ascii_lowercase();
    lower.starts_with("bearer ")
        || lower.starts_with("basic ")
        || (trimmed.starts_with("sk-") && trimmed.len() >= 16)
        || (trimmed.starts_with("ghp_") && trimmed.len() >= 20)
        || (trimmed.starts_with("ghu_") && trimmed.len() >= 20)
        || (trimmed.starts_with("xoxb-") && trimmed.len() >= 20)
}

pub fn read_recent_telemetry(log_dir: &Path, limit: usize) -> Vec<FlightRecorderEntry> {
    if limit == 0 {
        return Vec::new();
    }
    let mut ring = VecDeque::with_capacity(limit.min(1024));
    for name in [ROTATED_LOG_NAME, ACTIVE_LOG_NAME] {
        let path = log_dir.join(name);
        let Ok(file) = File::open(&path) else {
            continue;
        };
        for line in BufReader::new(file).lines().map_while(Result::ok) {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(entry) = serde_json::from_str::<FlightRecorderEntry>(trimmed) {
                if ring.len() >= limit {
                    ring.pop_front();
                }
                ring.push_back(entry);
            }
        }
    }
    ring.into_iter().collect()
}

pub fn read_recent_error_spans(log_dir: &Path, limit: usize) -> Vec<FlightRecorderEntry> {
    if limit == 0 {
        return Vec::new();
    }
    let mut errors = VecDeque::with_capacity(limit.min(256));
    for name in [ROTATED_LOG_NAME, ACTIVE_LOG_NAME] {
        let path = log_dir.join(name);
        let Ok(file) = File::open(&path) else {
            continue;
        };
        for line in BufReader::new(file).lines().map_while(Result::ok) {
            let Ok(entry) = serde_json::from_str::<FlightRecorderEntry>(line.trim()) else {
                continue;
            };
            if matches!(
                entry.record,
                TelemetryRecord::End {
                    status: SpanStatus::Error,
                    ..
                }
            ) {
                if errors.len() >= limit {
                    errors.pop_front();
                }
                errors.push_back(entry);
            }
        }
    }
    errors.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn scrubs_secrets_rotates_bounded_files_and_reads_error_spans() {
        let dir = tempfile::tempdir().unwrap();
        let sink = FlightRecorderSink::new(FlightRecorderConfig {
            log_dir: dir.path().join("logs"),
            max_file_bytes: 600,
            ring_capacity: 4,
        });
        assert!(!dir.path().join("logs").exists());

        for idx in 0..8 {
            sink.record(TelemetryRecord::Start {
                id: idx + 1,
                parent_id: None,
                name: "pi.ai.request".to_string(),
                attributes: json!({
                    "apiKey": "sk-super-secret-value-1234567890",
                    "nested": {
                        "authorization": "Bearer secret-jwt-token",
                        "rawTokenLike": "sk-abcdefghijklmnopqrstuvwxyz"
                    },
                    "safeModel": format!("model-{idx}")
                }),
            });
            sink.record(TelemetryRecord::End {
                id: idx + 1,
                name: "pi.ai.request".to_string(),
                attributes: json!({ "idx": idx }),
                status: if idx % 3 == 0 {
                    SpanStatus::Error
                } else {
                    SpanStatus::Ok
                },
            });
        }
        sink.flush();

        let log_dir = dir.path().join("logs");
        assert!(log_dir.join(ACTIVE_LOG_NAME).is_file());
        assert!(log_dir.join(ROTATED_LOG_NAME).is_file());
        for file_name in [ACTIVE_LOG_NAME, ROTATED_LOG_NAME] {
            let raw = fs::read_to_string(log_dir.join(file_name)).unwrap();
            assert!(!raw.contains("super-secret"));
            assert!(!raw.contains("secret-jwt"));
            assert!(!raw.contains("sk-abcdef"));
        }

        assert_eq!(sink.recent_entries().len(), 4);
        let errors = read_recent_error_spans(&log_dir, 10);
        assert!(!errors.is_empty());
        assert!(errors.iter().all(|e| matches!(
            e.record,
            TelemetryRecord::End {
                status: SpanStatus::Error,
                ..
            }
        )));
    }

    #[test]
    fn gated_sink_leaves_zero_disk_footprint_until_enabled() {
        let dir = tempfile::tempdir().unwrap();
        let log_dir = dir.path().join("logs");
        let recorder = Arc::new(FlightRecorderSink::new(FlightRecorderConfig::new(&log_dir)));
        let gated = GatedTelemetrySink::new(recorder, false);

        gated.record(TelemetryRecord::Start {
            id: 1,
            parent_id: None,
            name: "pi.harness.run".to_string(),
            attributes: json!({}),
        });
        gated.flush();
        assert!(!log_dir.exists());

        gated.set_enabled(true);
        gated.record(TelemetryRecord::End {
            id: 1,
            name: "pi.harness.run".to_string(),
            attributes: json!({}),
            status: SpanStatus::Ok,
        });
        gated.flush();
        assert!(log_dir.join(ACTIVE_LOG_NAME).is_file());
    }

    #[test]
    fn async_flight_recorder_flushes_background_writer_without_blocking_caller() {
        let dir = tempfile::tempdir().unwrap();
        let log_dir = dir.path().join("async-logs");
        let sink = FlightRecorderSink::new(FlightRecorderConfig {
            log_dir: log_dir.clone(),
            max_file_bytes: 4096,
            ring_capacity: 16,
        });
        assert_eq!(FlightRecorderSink::queue_capacity(), 4096);
        let op = crate::AiOperation::Classify;
        for idx in 0..12 {
            sink.record(TelemetryRecord::Start {
                id: idx + 1,
                parent_id: None,
                name: "pi.ai.request".to_string(),
                attributes: json!({
                    "op": op,
                    "authorization": "Bearer super-secret-async-token",
                    "idx": idx,
                }),
            });
        }
        sink.flush();
        let entries = read_recent_telemetry(&log_dir, 20);
        assert_eq!(entries.len(), 12);
        let raw = fs::read_to_string(log_dir.join(ACTIVE_LOG_NAME)).unwrap();
        assert!(!raw.contains("super-secret-async-token"));
    }
}
