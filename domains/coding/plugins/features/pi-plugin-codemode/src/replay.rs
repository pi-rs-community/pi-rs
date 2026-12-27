use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use pi_contract::ToolError;
use pi_core::json::parse_raw_value;
use pi_core::{ToolReplay, Usage};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::store::transaction::CodemodeStore;

const REPLAY_DIR_NAME: &str = ".codemode-replay";
const REPLAY_FORMAT_VERSION: u32 = 1;
const ORPHAN_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const LAZY_GC_SCAN_LIMIT: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CodemodeReplayKey {
    pub session_id: String,
    pub run_id: String,
    pub tool_call_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FrozenToolSnapshot {
    pub name: String,
    pub label: String,
    pub description: String,
    pub parameters: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_snippet: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prompt_guidelines: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace_name: Option<String>,
    pub replay: ToolReplay,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FrozenNamespaceSnapshot {
    pub name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeaderRecord {
    pub version: u32,
    pub run_id: String,
    pub code_sha256: String,
    pub fingerprint: String,
    pub seed: u32,
    pub started_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    pub tools_snapshot: Vec<FrozenToolSnapshot>,
    pub namespaces_snapshot: Vec<FrozenNamespaceSnapshot>,
    pub globals_snapshot: Vec<Value>,
    pub store_snapshot: BTreeMap<String, String>,
}

impl HeaderRecord {
    pub(crate) fn encode_store(store: &CodemodeStore) -> BTreeMap<String, String> {
        store
            .iter()
            .map(|(k, v)| (k.clone(), v.get().to_owned()))
            .collect()
    }

    pub(crate) fn decode_store(&self) -> Result<CodemodeStore, String> {
        let mut out = CodemodeStore::new();
        for (k, raw_text) in &self.store_snapshot {
            let parsed = parse_raw_value(raw_text.as_bytes()).map_err(|e| e.to_string())?;
            out.insert(k.clone(), parsed);
        }
        Ok(out)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdmittedRecord {
    pub request_id: u32,
    pub call_kind: String,
    pub name: String,
    pub args_sha256: String,
    pub replay: ToolReplay,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SettledReply {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<String>,
}

impl SettledReply {
    pub(crate) fn from_projected(projected: &Result<Option<String>, String>) -> Self {
        match projected {
            Ok(payload) => Self {
                ok: true,
                payload: payload.clone(),
            },
            Err(error) => Self {
                ok: false,
                payload: Some(error.clone()),
            },
        }
    }

    pub(crate) fn into_projected(self) -> Result<Option<String>, String> {
        if self.ok {
            Ok(self.payload)
        } else {
            Err(self.payload.unwrap_or_else(|| "Tool failed".into()))
        }
    }
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SettledRecord {
    pub delivery_seq: u32,
    pub request_id: u32,
    pub issued_before_delivery: u32,
    pub now_ms: i64,
    pub reply: SettledReply,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_record: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub generated_images_delta: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ReplayRecord {
    Header(HeaderRecord),
    Admitted(AdmittedRecord),
    Settled(SettledRecord),
}

pub trait CodemodeReplayLog: Send {
    fn records(&self) -> &[ReplayRecord];
    fn is_corrupted(&self) -> bool {
        false
    }
    fn reset(&mut self) -> Result<(), ToolError>;
    fn append(&mut self, record: &ReplayRecord) -> Result<(), ToolError>;
}

pub trait CodemodeReplayStore: Send + Sync + std::fmt::Debug {
    fn open_or_create(
        &self,
        key: &CodemodeReplayKey,
    ) -> Result<Box<dyn CodemodeReplayLog>, ToolError>;

    fn remove(&self, key: &CodemodeReplayKey) -> Result<(), ToolError>;

    fn prune_session_orphans(&self, _session_id: &str) {}
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

fn encode_filename_component(component: &str) -> String {
    if component.is_empty() || component == "." || component == ".." {
        let mut out = String::new();
        for b in component.bytes() {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "%{b:02X}");
        }
        return if out.is_empty() { "%00".into() } else { out };
    }
    let mut encoded = String::with_capacity(component.len());
    for byte in component.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.') {
            encoded.push(char::from(byte));
        } else {
            use std::fmt::Write as _;
            let _ = write!(&mut encoded, "%{byte:02X}");
        }
    }
    encoded
}

#[derive(Debug, Clone)]
pub struct FileCodemodeReplayStore {
    session_dir: PathBuf,
}

impl FileCodemodeReplayStore {
    pub fn new(session_dir: impl Into<PathBuf>) -> Self {
        Self {
            session_dir: session_dir.into(),
        }
    }

    pub fn replay_dir(&self) -> PathBuf {
        self.session_dir.join(REPLAY_DIR_NAME)
    }

    pub fn file_path(&self, key: &CodemodeReplayKey) -> PathBuf {
        let sid = encode_filename_component(&key.session_id);
        let cid = encode_filename_component(&key.tool_call_id);
        self.replay_dir().join(format!("{sid}_{cid}.jsonl"))
    }

    fn ensure_secure_dir(&self) -> Result<PathBuf, ToolError> {
        let dir = self.replay_dir();
        match std::fs::symlink_metadata(&dir) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(ToolError::Execution(
                        "refusing to use symlinked .codemode-replay directory".into(),
                    ));
                }
                if !meta.is_dir() {
                    return Err(ToolError::Execution(
                        ".codemode-replay exists and is not a directory".into(),
                    ));
                }
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
                    let mut builder = std::fs::DirBuilder::new();
                    builder.recursive(true).mode(0o700);
                    builder
                        .create(&dir)
                        .map_err(|e| ToolError::Execution(e.to_string()))?;
                    let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
                }
                #[cfg(not(unix))]
                {
                    std::fs::create_dir_all(&dir)
                        .map_err(|e| ToolError::Execution(e.to_string()))?;
                }
            }
            Err(err) => return Err(ToolError::Execution(err.to_string())),
        }
        Ok(dir)
    }

    fn lazy_gc_expired(dir: &Path) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        let now = SystemTime::now();
        for entry in entries.take(LAZY_GC_SCAN_LIMIT).flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
                continue;
            }
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() || !meta.is_file() {
                continue;
            }
            if let Ok(modified) = meta.modified()
                && let Ok(age) = now.duration_since(modified)
                && age >= ORPHAN_MAX_AGE
            {
                let _ = std::fs::remove_file(&path);
            }
        }
    }

    fn try_remove_empty_dir(&self) {
        let dir = self.replay_dir();
        if let Ok(mut entries) = std::fs::read_dir(&dir)
            && entries.next().is_none()
        {
            let _ = std::fs::remove_dir(&dir);
        }
    }
}

enum ReplayWriterMsg {
    Append(Vec<u8>),
    Reset(PathBuf, std::sync::mpsc::SyncSender<Result<(), String>>),
}

struct FileReplayLog {
    path: PathBuf,
    writer_tx: Option<std::sync::mpsc::Sender<ReplayWriterMsg>>,
    writer_handle: Option<std::thread::JoinHandle<()>>,
    records: Vec<ReplayRecord>,
    corrupted: bool,
}

impl FileReplayLog {
    fn open_append_file(path: &Path, truncate: bool) -> Result<File, ToolError> {
        if let Ok(meta) = std::fs::symlink_metadata(path)
            && meta.file_type().is_symlink()
        {
            return Err(ToolError::Execution(
                "refusing to open symlinked codemode replay journal".into(),
            ));
        }
        let mut opts = OpenOptions::new();
        opts.create(true).write(true);
        if truncate {
            opts.truncate(true);
        } else {
            opts.append(true);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let file = opts
            .open(path)
            .map_err(|e| ToolError::Execution(e.to_string()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = file.set_permissions(std::fs::Permissions::from_mode(0o600));
        }
        Ok(file)
    }

    fn spawn(path: PathBuf, mut file: File, records: Vec<ReplayRecord>, corrupted: bool) -> Self {
        let (tx, rx) = std::sync::mpsc::channel::<ReplayWriterMsg>();
        let handle = std::thread::Builder::new()
            .name("pi-codemode-replay".into())
            .spawn(move || {
                while let Ok(msg) = rx.recv() {
                    match msg {
                        ReplayWriterMsg::Append(first_bytes) => {
                            let mut pending_reset: Option<(
                                PathBuf,
                                std::sync::mpsc::SyncSender<Result<(), String>>,
                            )> = None;
                            let mut write_ok = file.write_all(&first_bytes).is_ok();
                            // Coalesce burst appends into a single flush + sync_data.
                            while let Ok(next) = rx.try_recv() {
                                match next {
                                    ReplayWriterMsg::Append(bytes) => {
                                        if write_ok {
                                            write_ok = file.write_all(&bytes).is_ok();
                                        }
                                    }
                                    ReplayWriterMsg::Reset(reset_path, ack) => {
                                        pending_reset = Some((reset_path, ack));
                                        break;
                                    }
                                }
                            }
                            if write_ok {
                                let _ = file.flush();
                                let _ = file.sync_data();
                            }
                            if let Some((reset_path, ack)) = pending_reset {
                                let res = FileReplayLog::open_append_file(&reset_path, true)
                                    .and_then(|_| {
                                        FileReplayLog::open_append_file(&reset_path, false)
                                    })
                                    .map(|reopened| {
                                        file = reopened;
                                    })
                                    .map_err(|e| e.to_string());
                                let _ = ack.send(res);
                            }
                        }
                        ReplayWriterMsg::Reset(reset_path, ack) => {
                            let res = FileReplayLog::open_append_file(&reset_path, true)
                                .and_then(|_| FileReplayLog::open_append_file(&reset_path, false))
                                .map(|reopened| {
                                    file = reopened;
                                })
                                .map_err(|e| e.to_string());
                            let _ = ack.send(res);
                        }
                    }
                }
                let _ = file.flush();
                let _ = file.sync_data();
            })
            .ok();
        Self {
            path,
            writer_tx: Some(tx),
            writer_handle: handle,
            records,
            corrupted,
        }
    }
}

impl Drop for FileReplayLog {
    fn drop(&mut self) {
        self.writer_tx.take();
        if let Some(handle) = self.writer_handle.take() {
            let _ = handle.join();
        }
    }
}

impl CodemodeReplayLog for FileReplayLog {
    fn records(&self) -> &[ReplayRecord] {
        &self.records
    }

    fn is_corrupted(&self) -> bool {
        self.corrupted
    }

    fn reset(&mut self) -> Result<(), ToolError> {
        self.records.clear();
        self.corrupted = false;
        if let Some(tx) = &self.writer_tx {
            let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
            tx.send(ReplayWriterMsg::Reset(self.path.clone(), ack_tx))
                .map_err(|_| ToolError::Execution("codemode replay writer stopped".into()))?;
            ack_rx
                .recv()
                .map_err(|_| ToolError::Execution("codemode replay writer stopped".into()))?
                .map_err(ToolError::Execution)?;
        }
        Ok(())
    }

    fn append(&mut self, record: &ReplayRecord) -> Result<(), ToolError> {
        let mut bytes =
            serde_json::to_vec(record).map_err(|e| ToolError::Execution(e.to_string()))?;
        bytes.push(b'\n');
        if let Some(tx) = &self.writer_tx {
            tx.send(ReplayWriterMsg::Append(bytes))
                .map_err(|_| ToolError::Execution("codemode replay writer stopped".into()))?;
        }
        self.records.push(record.clone());
        Ok(())
    }
}

impl CodemodeReplayStore for FileCodemodeReplayStore {
    fn open_or_create(
        &self,
        key: &CodemodeReplayKey,
    ) -> Result<Box<dyn CodemodeReplayLog>, ToolError> {
        let dir = self.ensure_secure_dir()?;
        Self::lazy_gc_expired(&dir);
        let path = self.file_path(key);
        if let Ok(meta) = std::fs::symlink_metadata(&path)
            && meta.file_type().is_symlink()
        {
            return Err(ToolError::Execution(
                "refusing to open symlinked codemode replay journal".into(),
            ));
        }

        let mut records = Vec::new();
        let mut corrupted = false;
        if path.exists() {
            let raw_bytes =
                std::fs::read(&path).map_err(|e| ToolError::Execution(e.to_string()))?;
            if !raw_bytes.is_empty() {
                // Trim only a torn trailing partial line lacking a terminating '\n'.
                let valid_len = raw_bytes
                    .iter()
                    .rposition(|&b| b == b'\n')
                    .map_or(0, |pos| pos + 1);
                if valid_len < raw_bytes.len()
                    && let Ok(trim_file) = OpenOptions::new().write(true).open(&path)
                {
                    let _ = trim_file.set_len(valid_len as u64);
                    let _ = trim_file.sync_data();
                }
                let valid_slice = &raw_bytes[..valid_len];
                for line in valid_slice.split(|&b| b == b'\n') {
                    if line.is_empty() {
                        continue;
                    }
                    match serde_json::from_slice::<ReplayRecord>(line) {
                        Ok(record) => records.push(record),
                        Err(_) => {
                            corrupted = true;
                            break;
                        }
                    }
                }
            }
        }

        let file = FileReplayLog::open_append_file(&path, false)?;
        Ok(Box::new(FileReplayLog::spawn(
            path, file, records, corrupted,
        )))
    }

    fn remove(&self, key: &CodemodeReplayKey) -> Result<(), ToolError> {
        let path = self.file_path(key);
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(ToolError::Execution(err.to_string())),
        }
        self.try_remove_empty_dir();
        Ok(())
    }

    fn prune_session_orphans(&self, session_id: &str) {
        let dir = self.replay_dir();
        let Ok(meta) = std::fs::symlink_metadata(&dir) else {
            return;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return;
        }
        let prefix = format!("{}_", encode_filename_component(session_id));
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                if let Some(name_str) = name.to_str()
                    && name_str.starts_with(&prefix)
                    && name_str.ends_with(".jsonl")
                {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
        self.try_remove_empty_dir();
    }
}

pub(crate) struct LoadedReplayJournal {
    pub header: HeaderRecord,
    pub admitted: BTreeMap<u32, AdmittedRecord>,
    pub settled: VecDeque<SettledRecord>,
    pub settled_ids: HashSet<u32>,
}

pub(crate) enum JournalLoadOutcome {
    Fresh,
    Diverged(String),
    Replay(Box<LoadedReplayJournal>),
}

pub(crate) fn inspect_journal(
    log: &dyn CodemodeReplayLog,
    expected_code_sha256: &str,
    expected_fingerprint: &str,
) -> JournalLoadOutcome {
    if log.is_corrupted() {
        return JournalLoadOutcome::Diverged(
            "ReplayDivergence: codemode replay journal contains malformed JSONL records".into(),
        );
    }
    let records = log.records();
    if records.is_empty() {
        return JournalLoadOutcome::Fresh;
    }
    let Some(ReplayRecord::Header(header)) = records.first() else {
        return JournalLoadOutcome::Diverged(
            "ReplayDivergence: codemode replay journal is missing its leading header".into(),
        );
    };
    if header.version != REPLAY_FORMAT_VERSION {
        return JournalLoadOutcome::Diverged(format!(
            "ReplayDivergence: unsupported codemode replay journal version {}",
            header.version
        ));
    }
    if header.code_sha256 != expected_code_sha256 || header.fingerprint != expected_fingerprint {
        return JournalLoadOutcome::Diverged(
            "ReplayDivergence: Codemode script could not be safely replayed because sandbox or source changed across restart"
                .into(),
        );
    }

    let mut admitted = BTreeMap::new();
    let mut settled_vec = Vec::new();
    let mut settled_ids = HashSet::new();

    for record in &records[1..] {
        match record {
            ReplayRecord::Header(_) => {
                return JournalLoadOutcome::Diverged(
                    "ReplayDivergence: duplicate header record in codemode replay journal".into(),
                );
            }
            ReplayRecord::Admitted(adm) => {
                if admitted.insert(adm.request_id, adm.clone()).is_some() {
                    return JournalLoadOutcome::Diverged(format!(
                        "ReplayDivergence: duplicate admitted requestId {}",
                        adm.request_id
                    ));
                }
            }
            ReplayRecord::Settled(set) => {
                if !admitted.contains_key(&set.request_id) {
                    return JournalLoadOutcome::Diverged(format!(
                        "ReplayDivergence: settled requestId {} was never admitted",
                        set.request_id
                    ));
                }
                if !settled_ids.insert(set.request_id) {
                    return JournalLoadOutcome::Diverged(format!(
                        "ReplayDivergence: duplicate settled record for requestId {}",
                        set.request_id
                    ));
                }
                settled_vec.push(set.clone());
            }
        }
    }

    settled_vec.sort_by_key(|s| s.delivery_seq);
    for (idx, item) in settled_vec.iter().enumerate() {
        if item.delivery_seq != idx as u32 {
            return JournalLoadOutcome::Diverged(format!(
                "ReplayDivergence: non-contiguous settled deliverySeq {} (expected {idx})",
                item.delivery_seq
            ));
        }
    }

    JournalLoadOutcome::Replay(Box::new(LoadedReplayJournal {
        header: header.clone(),
        admitted,
        settled: VecDeque::from(settled_vec),
        settled_ids,
    }))
}
