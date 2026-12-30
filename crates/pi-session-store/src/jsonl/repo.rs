use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use pi_core::time::unix_timestamp_ms as now_ms;
use pi_session_core::{
    HistoryError, OpenedJournal, PreparedFork, SESSION_SCHEMA_VERSION, SessionDocument,
    SessionHeader, SessionJournal, SessionLocation, SessionRepository, SessionSummary,
    StagedJournal, decode_header_line, validate_header, validate_session_id,
};

use crate::jsonl::import::stage_session_import_sync_with_policy;
use crate::jsonl::journal::{JsonlJournal, SyncPolicy, stage_fork_to_path_sync};
use crate::jsonl::paths::{comparable_path, isolated_session_directory, isolated_session_path};
use crate::jsonl::store::{
    JsonlSessionMetadata, metadata_modified_at, open_jsonl_journal_parts_with_policy,
    read_first_line_bytes, read_jsonl,
};

const PARALLEL_LOOKUP_MIN_FILES: usize = 64;
const PARALLEL_LIST_MIN_FILES: usize = 16;
const MAX_LOOKUP_WORKERS: usize = 12;
const LOOKUP_TILE_SIZE: usize = 16;
const LIST_TILE_SIZE: usize = 8;
const PARENT_SESSION_METADATA_KEY: &str = "pi.coding-agent.parentSession";

#[derive(Debug, Clone)]
pub struct JsonlSessionRepo {
    sessions_root: PathBuf,
    sync_policy: SyncPolicy,
}

/// A fresh UUID and its Pi-compatible location; allocation performs no writes
/// or history enumeration. The session still materializes its file lazily.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSessionTarget {
    pub id: String,
    pub cwd: PathBuf,
    pub path: PathBuf,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ExactSessionIdResolution {
    Existing(JsonlSessionMetadata),
    New {
        id: String,
        cwd: PathBuf,
        path: PathBuf,
    },
}

impl JsonlSessionRepo {
    pub fn new(sessions_root: impl Into<PathBuf>) -> Self {
        Self {
            sessions_root: sessions_root.into(),
            sync_policy: SyncPolicy::Boundary,
        }
    }

    pub fn with_sync_policy(mut self, sync_policy: SyncPolicy) -> Self {
        self.sync_policy = sync_policy;
        self
    }

    pub fn sync_policy(&self) -> SyncPolicy {
        self.sync_policy
    }

    pub fn sessions_root(&self) -> &Path {
        &self.sessions_root
    }

    pub fn allocate_new(&self, cwd: impl AsRef<Path>) -> Result<NewSessionTarget, HistoryError> {
        let cwd = absolute_path(cwd.as_ref())?;
        let directory = self.session_directory(&cwd)?;
        new_target_in(directory, cwd, uuid::Uuid::now_v7().to_string())
    }

    /// Allocates a fresh UUID and timestamped `.jsonl` path inside an explicit
    /// single-segment bucket directory under `sessions_root`.
    pub fn allocate_new_in_bucket(
        &self,
        bucket: &str,
        cwd: impl AsRef<Path>,
    ) -> Result<NewSessionTarget, HistoryError> {
        let directory = self.bucket_directory(bucket)?;
        new_target_in(
            directory,
            absolute_path(cwd.as_ref())?,
            uuid::Uuid::now_v7().to_string(),
        )
    }

    /// Allocates a fresh UUID and timestamped `.jsonl` path directly inside `directory`
    /// without adding a cwd or bucket subdirectory.
    pub fn allocate_new_in_directory(
        directory: impl AsRef<Path>,
        cwd: impl AsRef<Path>,
    ) -> Result<NewSessionTarget, HistoryError> {
        let directory = absolute_path(directory.as_ref())?;
        new_target_in(
            directory,
            absolute_path(cwd.as_ref())?,
            uuid::Uuid::now_v7().to_string(),
        )
    }

    /// Resolves Pi's project-scoped `--session-id` contract without writing
    /// a directory or session file for a missing ID.
    pub fn resolve_exact_id(
        &self,
        cwd: impl AsRef<Path>,
        id: &str,
    ) -> Result<ExactSessionIdResolution, HistoryError> {
        validate_session_id(id)?;
        let cwd = absolute_path(cwd.as_ref())?;
        let directory = self.session_directory(&cwd)?;
        resolve_exact_id_in_dir(directory, cwd, id)
    }

    /// Resolves `--session-id` inside an explicit single-segment bucket directory under `sessions_root`.
    pub fn resolve_exact_id_in_bucket(
        &self,
        bucket: &str,
        cwd: impl AsRef<Path>,
        id: &str,
    ) -> Result<ExactSessionIdResolution, HistoryError> {
        validate_session_id(id)?;
        let directory = self.bucket_directory(bucket)?;
        resolve_exact_id_in_dir(directory, absolute_path(cwd.as_ref())?, id)
    }

    /// Resolves `--session-id` directly inside `directory` without adding a bucket subdirectory.
    pub fn resolve_exact_id_in_directory(
        directory: impl AsRef<Path>,
        cwd: impl AsRef<Path>,
        id: &str,
    ) -> Result<ExactSessionIdResolution, HistoryError> {
        validate_session_id(id)?;
        let directory = absolute_path(directory.as_ref())?;
        resolve_exact_id_in_dir(directory, absolute_path(cwd.as_ref())?, id)
    }

    fn session_directory(&self, cwd: &Path) -> Result<PathBuf, HistoryError> {
        Ok(absolute_path(&self.sessions_root)?.join(jsonl_session_directory_name(cwd)))
    }

    fn bucket_directory(&self, bucket: &str) -> Result<PathBuf, HistoryError> {
        validate_bucket_name(bucket)?;
        Ok(absolute_path(&self.sessions_root)?.join(bucket))
    }
}

fn parent_file_path(parent: &SessionLocation) -> Result<&Path, HistoryError> {
    match parent {
        SessionLocation::File { path, .. } => Ok(path.as_path()),
        SessionLocation::Ephemeral => Err(HistoryError::Storage(
            "ephemeral session has no persistent isolated child namespace".to_string(),
        )),
        _ => Err(HistoryError::Storage(
            "JSONL repository requires a file parent session location".to_string(),
        )),
    }
}

fn has_non_file_trailing_syntax(locator: &str) -> bool {
    locator.is_empty()
        || locator.ends_with(std::path::is_separator)
        || matches!(locator, "." | "..")
        || locator.ends_with("/.")
        || locator.ends_with("\\.")
        || locator.ends_with("/..")
        || locator.ends_with("\\..")
}

fn resolve_fork_directory(
    sessions_root: &Path,
    header: &SessionHeader,
) -> Result<PathBuf, HistoryError> {
    let root = absolute_path(sessions_root)?;
    if let Ok(Some(raw_parent)) = header.metadata_field(PARENT_SESSION_METADATA_KEY)
        && let Ok(parent_locator) = serde_json::from_str::<String>(raw_parent.get())
    {
        let parent_path = PathBuf::from(parent_locator);
        if let Some(parent_dir) = parent_path.parent()
            && !parent_dir.as_os_str().is_empty()
        {
            let canonical_root = comparable_path(&root);
            let canonical_parent_dir = comparable_path(parent_dir);
            if canonical_parent_dir == canonical_root
                || canonical_parent_dir.parent() == Some(canonical_root.as_path())
            {
                return Ok(parent_dir.to_path_buf());
            }
        }
    }
    Ok(root)
}

fn import_destination_in(directory: &Path, source: &Path) -> PathBuf {
    let stem = source
        .file_stem()
        .and_then(|stem| stem.to_str())
        .filter(|stem| {
            !stem.is_empty() && *stem != "." && *stem != ".." && !stem.contains(['/', '\\', '\0'])
        })
        .unwrap_or("imported-session");
    let suffix = format!(".imported-{}.jsonl", uuid::Uuid::now_v7());
    let max_stem_bytes = 240usize.saturating_sub(suffix.len());
    let truncated_stem = if stem.len() > max_stem_bytes {
        let mut end = max_stem_bytes;
        while !stem.is_char_boundary(end) {
            end -= 1;
        }
        if end == 0 {
            "imported-session"
        } else {
            &stem[..end]
        }
    } else {
        stem
    };
    directory.join(format!("{truncated_stem}{suffix}"))
}

#[async_trait]
impl SessionRepository for JsonlSessionRepo {
    async fn list(&self) -> Result<Vec<SessionSummary>, HistoryError> {
        let sessions_root = self.sessions_root.clone();
        tokio::task::spawn_blocking(move || list_sessions_sync(&sessions_root))
            .await
            .map_err(|error| HistoryError::Storage(format!("JSONL list task failed: {error}")))?
    }

    async fn find_by_id(&self, session_id: &str) -> Result<Option<SessionSummary>, HistoryError> {
        let sessions_root = self.sessions_root.clone();
        let target_id = session_id.to_owned();
        tokio::task::spawn_blocking(move || find_session_by_id_sync(&sessions_root, &target_id))
            .await
            .map_err(|error| HistoryError::Storage(format!("JSONL lookup task failed: {error}")))?
    }

    async fn create(
        &self,
        header: &SessionHeader,
    ) -> Result<Box<dyn SessionJournal>, HistoryError> {
        validate_header(header)?;
        validate_session_id(&header.id)?;
        let sessions_root = self.sessions_root.clone();
        let sync_policy = self.sync_policy;
        let session_id = header.id.clone();
        tokio::task::spawn_blocking(move || {
            let root = absolute_path(&sessions_root)?;
            let path = root.join(format!(
                "{}_{session_id}.jsonl",
                session_timestamp(now_ms())
            ));
            let journal = JsonlJournal::deferred_with_sync_policy(path, sync_policy)?;
            Ok(Box::new(journal) as Box<dyn SessionJournal>)
        })
        .await
        .map_err(|error| HistoryError::Storage(format!("JSONL create task failed: {error}")))?
    }

    async fn open(&self, locator: &str) -> Result<OpenedJournal, HistoryError> {
        let path = PathBuf::from(locator);
        let sync_policy = self.sync_policy;
        tokio::task::spawn_blocking(move || {
            let (decoded, modified_at, journal) =
                open_jsonl_journal_parts_with_policy(path, false, sync_policy)?;
            Ok(OpenedJournal::from_decoded(
                decoded,
                Some(modified_at),
                Box::new(journal),
            ))
        })
        .await
        .map_err(|error| HistoryError::Storage(format!("JSONL open task failed: {error}")))?
    }

    async fn read_document(&self, locator: &str) -> Result<SessionDocument, HistoryError> {
        let path = PathBuf::from(locator);
        tokio::task::spawn_blocking(move || read_jsonl(&path))
            .await
            .map_err(|error| HistoryError::Storage(format!("JSONL read task failed: {error}")))?
    }

    async fn fork(&self, fork: PreparedFork) -> Result<StagedJournal, HistoryError> {
        validate_header(fork.header())?;
        validate_session_id(&fork.header().id)?;
        let sessions_root = self.sessions_root.clone();
        let sync_policy = self.sync_policy;
        tokio::task::spawn_blocking(move || {
            let target_dir = resolve_fork_directory(&sessions_root, fork.header())?;
            let target_path = target_dir.join(format!(
                "{}_{}.jsonl",
                session_timestamp(now_ms()),
                fork.header().id
            ));
            stage_fork_to_path_sync(target_path, fork, sync_policy)
        })
        .await
        .map_err(|error| HistoryError::Storage(format!("JSONL fork task failed: {error}")))?
    }

    async fn create_child(
        &self,
        parent: &SessionLocation,
        header: &SessionHeader,
    ) -> Result<Box<dyn SessionJournal>, HistoryError> {
        validate_header(header)?;
        validate_session_id(&header.id)?;
        let parent_path = parent_file_path(parent)?.to_path_buf();
        let sync_policy = self.sync_policy;
        let child_id = header.id.clone();
        tokio::task::spawn_blocking(move || {
            let child_path = isolated_session_path(&parent_path, &child_id);
            let journal = JsonlJournal::deferred_with_sync_policy(child_path, sync_policy)?;
            Ok(Box::new(journal) as Box<dyn SessionJournal>)
        })
        .await
        .map_err(|error| {
            HistoryError::Storage(format!("JSONL child create task failed: {error}"))
        })?
    }

    async fn open_child(
        &self,
        parent: &SessionLocation,
        locator: &str,
    ) -> Result<OpenedJournal, HistoryError> {
        let canonical = self.validate_child_locator(parent, locator).await?;
        self.open(&canonical).await
    }

    async fn validate_child_locator(
        &self,
        parent: &SessionLocation,
        locator: &str,
    ) -> Result<String, HistoryError> {
        let parent_path = parent_file_path(parent)?.to_path_buf();
        let locator = locator.to_string();
        tokio::task::spawn_blocking(move || {
            let expected_directory = comparable_path(&isolated_session_directory(&parent_path));
            let raw_candidate = Path::new(&locator);
            if has_non_file_trailing_syntax(&locator) || raw_candidate.file_name().is_none() {
                return Err(HistoryError::Storage(format!(
                    "restored child path must be directly inside {}",
                    expected_directory.display()
                )));
            }
            if std::fs::symlink_metadata(raw_candidate)
                .is_ok_and(|metadata| metadata.file_type().is_symlink())
            {
                return Err(HistoryError::Storage(format!(
                    "restored child path must not be a symlink outside {}",
                    expected_directory.display()
                )));
            }
            let candidate = comparable_path(raw_candidate);
            if candidate.file_name().is_none()
                || candidate.parent() != Some(expected_directory.as_path())
            {
                return Err(HistoryError::Storage(format!(
                    "restored child path must be directly inside {}",
                    expected_directory.display()
                )));
            }
            if std::fs::symlink_metadata(&candidate)
                .is_ok_and(|metadata| metadata.file_type().is_symlink())
            {
                return Err(HistoryError::Storage(format!(
                    "restored child path must not be a symlink outside {}",
                    expected_directory.display()
                )));
            }
            Ok(candidate.to_string_lossy().into_owned())
        })
        .await
        .map_err(|error| {
            HistoryError::Storage(format!("JSONL child locator task failed: {error}"))
        })?
    }

    async fn import(&self, source: &str) -> Result<StagedJournal, HistoryError> {
        let sessions_root = self.sessions_root.clone();
        let sync_policy = self.sync_policy;
        let source_path = PathBuf::from(source);
        tokio::task::spawn_blocking(move || {
            let root = absolute_path(&sessions_root)?;
            let destination = import_destination_in(&root, &source_path);
            stage_session_import_sync_with_policy(&source_path, &destination, sync_policy)
        })
        .await
        .map_err(|error| HistoryError::Storage(format!("JSONL import task failed: {error}")))?
    }

    fn normalize_locator(&self, locator: &str) -> String {
        comparable_path(Path::new(locator))
            .to_string_lossy()
            .into_owned()
    }

    async fn delete(&self, locator: &str) -> Result<bool, HistoryError> {
        let path = PathBuf::from(locator);
        tokio::task::spawn_blocking(move || match std::fs::remove_file(&path) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error.into()),
        })
        .await
        .map_err(|error| HistoryError::Storage(format!("JSONL delete task failed: {error}")))?
    }
}

struct ListCandidate {
    path: PathBuf,
    storage_key: Option<String>,
}

fn read_session_summary(
    candidate: &ListCandidate,
    line_buf: &mut Vec<u8>,
) -> Option<SessionSummary> {
    let mut file = std::fs::File::open(&candidate.path).ok()?;
    read_first_line_bytes(&mut file, line_buf)?;
    let header = decode_header_line(line_buf, 1).ok()?;
    let file_meta = file.metadata().ok();
    let modified_at = file_meta.as_ref().map_or(0.0, metadata_modified_at);
    let size_bytes = file_meta.as_ref().map_or(0, std::fs::Metadata::len);
    let storage_key = candidate.storage_key.clone().unwrap_or_else(|| {
        comparable_path(&candidate.path)
            .to_string_lossy()
            .into_owned()
    });
    Some(SessionSummary {
        id: header.id,
        created_at: header.created_at,
        modified_at,
        source_format: SESSION_SCHEMA_VERSION,
        storage_key: Some(storage_key),
        session_file: Some(candidate.path.clone()),
        parent_session_id: header.parent_session_id,
        metadata: header.metadata,
        wire_fields: header.extra,
        title: None,
        first_user_message: None,
        message_count: 0,
        size_bytes,
        summary_projected: false,
    })
}

fn collect_list_candidates(sessions_root: &Path) -> Vec<ListCandidate> {
    if !sessions_root.exists() {
        return Vec::new();
    }
    let mut candidates = Vec::new();
    let mut dirs = vec![sessions_root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        let canonical_dir = std::fs::canonicalize(&dir).ok();
        for entry in entries.filter_map(Result::ok) {
            let file_name = entry.file_name();
            let path = entry.path();
            match entry.file_type().ok() {
                Some(kind) if kind.is_dir() => {
                    if path.parent() == Some(sessions_root) {
                        dirs.push(path);
                    }
                }
                Some(kind) if kind.is_file() => {
                    if path.extension() != Some(OsStr::new("jsonl")) {
                        continue;
                    }
                    let storage_key = canonical_dir
                        .as_ref()
                        .map(|root| root.join(&file_name).to_string_lossy().into_owned());
                    candidates.push(ListCandidate { path, storage_key });
                }
                _ => {
                    if path.extension() == Some(OsStr::new("jsonl")) {
                        candidates.push(ListCandidate {
                            path,
                            storage_key: None,
                        });
                    }
                }
            }
        }
    }
    candidates
}

fn filename_matches_session_id(path: &Path, session_id: &str) -> bool {
    let Some(stem) = path.file_stem().and_then(OsStr::to_str) else {
        return false;
    };
    stem == session_id
        || stem
            .strip_suffix(session_id)
            .is_some_and(|prefix| prefix.ends_with('_'))
}

fn read_matching_session_summary(
    candidate: &ListCandidate,
    session_id: &str,
    id_bytes: &[u8],
    line_buf: &mut Vec<u8>,
) -> Option<SessionSummary> {
    let mut file = std::fs::File::open(&candidate.path).ok()?;
    read_first_line_bytes(&mut file, line_buf)?;
    if !line_buf.contains(&b'\\') && !contains_subslice(line_buf, id_bytes) {
        return None;
    }
    let header = decode_header_line(line_buf, 1).ok()?;
    if header.id != session_id {
        return None;
    }
    let file_meta = file.metadata().ok();
    let modified_at = file_meta.as_ref().map_or(0.0, metadata_modified_at);
    let size_bytes = file_meta.as_ref().map_or(0, std::fs::Metadata::len);
    let storage_key = candidate.storage_key.clone().unwrap_or_else(|| {
        comparable_path(&candidate.path)
            .to_string_lossy()
            .into_owned()
    });
    Some(SessionSummary {
        id: header.id,
        created_at: header.created_at,
        modified_at,
        source_format: SESSION_SCHEMA_VERSION,
        storage_key: Some(storage_key),
        session_file: Some(candidate.path.clone()),
        parent_session_id: header.parent_session_id,
        metadata: header.metadata,
        wire_fields: header.extra,
        title: None,
        first_user_message: None,
        message_count: 0,
        size_bytes,
        summary_projected: false,
    })
}

fn pick_newer_summary(best: &mut Option<SessionSummary>, candidate: SessionSummary) {
    let replace = best.as_ref().is_none_or(|current| {
        candidate.modified_at.total_cmp(&current.modified_at) == std::cmp::Ordering::Greater
    });
    if replace {
        *best = Some(candidate);
    }
}

fn find_session_by_id_sync(
    sessions_root: &Path,
    session_id: &str,
) -> Result<Option<SessionSummary>, HistoryError> {
    let candidates = collect_list_candidates(sessions_root);
    if candidates.is_empty() {
        return Ok(None);
    }
    let id_bytes = session_id.as_bytes();
    let mut line_buf = Vec::with_capacity(512);
    let mut best: Option<SessionSummary> = None;

    // Fast path: standard Pi filenames end with `_{session_id}.jsonl`, so open
    // only matching filenames first before scanning arbitrary filenames.
    for candidate in &candidates {
        if filename_matches_session_id(&candidate.path, session_id)
            && let Some(summary) =
                read_matching_session_summary(candidate, session_id, id_bytes, &mut line_buf)
        {
            pick_newer_summary(&mut best, summary);
        }
    }
    if best.is_some() {
        return Ok(best);
    }

    // Fallback: scan remaining `.jsonl` files (e.g. imported or renamed files),
    // skipping JSON parsing whenever the raw header line lacks `session_id`.
    for candidate in &candidates {
        if filename_matches_session_id(&candidate.path, session_id) {
            continue;
        }
        if let Some(summary) =
            read_matching_session_summary(candidate, session_id, id_bytes, &mut line_buf)
        {
            pick_newer_summary(&mut best, summary);
        }
    }
    Ok(best)
}

fn list_sessions_sync(sessions_root: &Path) -> Result<Vec<SessionSummary>, HistoryError> {
    let candidates = collect_list_candidates(sessions_root);
    if candidates.is_empty() {
        return Ok(Vec::new());
    }

    let tile_count = candidates.len().div_ceil(LIST_TILE_SIZE);
    let workers = if candidates.len() >= PARALLEL_LIST_MIN_FILES {
        std::thread::available_parallelism()
            .map_or(1, usize::from)
            .clamp(1, MAX_LOOKUP_WORKERS)
            .min(tile_count)
    } else {
        1
    };

    let mut summaries = if workers <= 1 {
        let mut line_buf = Vec::with_capacity(512);
        candidates
            .iter()
            .filter_map(|candidate| read_session_summary(candidate, &mut line_buf))
            .collect::<Vec<_>>()
    } else {
        let next_tile = AtomicUsize::new(0);
        let collected = Mutex::new(Vec::<SessionSummary>::with_capacity(candidates.len()));
        std::thread::scope(|scope| {
            let run_worker = || {
                let mut line_buf = Vec::with_capacity(512);
                let mut local = Vec::new();
                loop {
                    let tile_idx = next_tile.fetch_add(1, Ordering::Relaxed);
                    if tile_idx >= tile_count {
                        break;
                    }
                    let start = tile_idx * LIST_TILE_SIZE;
                    let end = (start + LIST_TILE_SIZE).min(candidates.len());
                    for candidate in &candidates[start..end] {
                        if let Some(summary) = read_session_summary(candidate, &mut line_buf) {
                            local.push(summary);
                        }
                    }
                }
                if !local.is_empty() {
                    collected
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .extend(local);
                }
            };
            let mut handles = Vec::with_capacity(workers - 1);
            for _ in 1..workers {
                handles.push(scope.spawn(run_worker));
            }
            run_worker();
            for handle in handles {
                handle.join().expect("session list worker panicked");
            }
        });
        collected
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    };

    summaries.sort_by(|left, right| {
        right
            .modified_at
            .total_cmp(&left.modified_at)
            .then_with(|| left.id.cmp(&right.id))
    });
    Ok(summaries)
}

fn new_target_in(
    directory: PathBuf,
    cwd: PathBuf,
    id: String,
) -> Result<NewSessionTarget, HistoryError> {
    let path = directory.join(format!("{}_{}.jsonl", session_timestamp(now_ms()), id));
    Ok(NewSessionTarget { id, cwd, path })
}

fn resolve_exact_id_in_dir(
    directory: PathBuf,
    cwd: PathBuf,
    id: &str,
) -> Result<ExactSessionIdResolution, HistoryError> {
    if let Some(metadata) = find_exact_metadata(&directory, id)? {
        return Ok(ExactSessionIdResolution::Existing(metadata));
    }
    let NewSessionTarget { id, cwd, path } = new_target_in(directory, cwd, id.to_string())?;
    Ok(ExactSessionIdResolution::New { id, cwd, path })
}

fn validate_bucket_name(bucket: &str) -> Result<(), HistoryError> {
    if bucket.is_empty() || bucket == "." || bucket == ".." || bucket.contains(['/', '\\', '\0']) {
        return Err(HistoryError::InvalidPayload(format!(
            "invalid session bucket name: {bucket:?}"
        )));
    }
    Ok(())
}

fn filename_bytes_match_session_id(name: &[u8], id_bytes: &[u8]) -> bool {
    let Some(stem) = name.strip_suffix(b".jsonl") else {
        return false;
    };
    stem == id_bytes
        || stem
            .strip_suffix(id_bytes)
            .is_some_and(|prefix| prefix.ends_with(b"_"))
}

fn find_exact_metadata(
    directory: &Path,
    id: &str,
) -> Result<Option<JsonlSessionMetadata>, HistoryError> {
    let entries = match std::fs::read_dir(directory) {
        Ok(read_dir) => read_dir
            .filter_map(Result::ok)
            .filter(|entry| {
                let name = entry.file_name();
                let bytes = name.as_encoded_bytes();
                bytes.len() > 6 && bytes.ends_with(b".jsonl")
            })
            .collect::<Vec<_>>(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if entries.is_empty() {
        return Ok(None);
    }

    // Fast path: standard Pi session files end with `_{id}.jsonl` (or `{id}.jsonl`).
    // Open and verify matching filenames first before scanning arbitrary/renamed files,
    // matching `find_session_by_id_sync`.
    let id_bytes = id.as_bytes();
    let mut fast_best: Option<(usize, JsonlSessionMetadata)> = None;
    let mut line_buf = Vec::with_capacity(512);
    for (index, entry) in entries.iter().enumerate() {
        let name = entry.file_name();
        if filename_bytes_match_session_id(name.as_encoded_bytes(), id_bytes) {
            inspect_entry_into_best(entry, index, id, id_bytes, &mut line_buf, &mut fast_best);
        }
    }
    if let Some((_, metadata)) = fast_best {
        return Ok(Some(metadata));
    }

    let workers = if entries.len() < PARALLEL_LOOKUP_MIN_FILES {
        1
    } else {
        std::thread::available_parallelism()
            .map_or(1, usize::from)
            .clamp(1, MAX_LOOKUP_WORKERS)
    };
    latest_matching_entry(&entries, id, workers)
}

fn latest_matching_entry(
    entries: &[std::fs::DirEntry],
    id: &str,
    workers: usize,
) -> Result<Option<JsonlSessionMetadata>, HistoryError> {
    if entries.is_empty() {
        return Ok(None);
    }
    if workers <= 1 {
        return Ok(latest_in_slice(entries, 0, id).map(|(_, metadata)| metadata));
    }
    let tile_count = entries.len().div_ceil(LOOKUP_TILE_SIZE);
    let worker_count = workers.min(tile_count);
    let next_tile = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let run_worker = || {
            let mut local_best: Option<(usize, JsonlSessionMetadata)> = None;
            let mut line_buf = Vec::with_capacity(512);
            let id_bytes = id.as_bytes();
            loop {
                let tile_idx = next_tile.fetch_add(1, Ordering::Relaxed);
                if tile_idx >= tile_count {
                    break;
                }
                let start = tile_idx * LOOKUP_TILE_SIZE;
                let end = (start + LOOKUP_TILE_SIZE).min(entries.len());
                scan_entries_into_best(
                    &entries[start..end],
                    start,
                    id,
                    id_bytes,
                    &mut line_buf,
                    &mut local_best,
                );
            }
            local_best
        };
        let mut pending = Vec::with_capacity(worker_count.saturating_sub(1));
        for _ in 1..worker_count {
            pending.push(scope.spawn(run_worker));
        }
        let mut latest = run_worker();
        for worker in pending {
            let candidate = worker.join().map_err(|_| {
                HistoryError::Storage("session header lookup worker panicked".into())
            })?;
            select_newer_indexed(&mut latest, candidate);
        }
        Ok(latest.map(|(_, metadata)| metadata))
    })
}

fn latest_in_slice(
    entries: &[std::fs::DirEntry],
    base_index: usize,
    id: &str,
) -> Option<(usize, JsonlSessionMetadata)> {
    let mut latest = None;
    let mut line_buf = Vec::with_capacity(512);
    scan_entries_into_best(
        entries,
        base_index,
        id,
        id.as_bytes(),
        &mut line_buf,
        &mut latest,
    );
    latest
}

fn scan_entries_into_best(
    entries: &[std::fs::DirEntry],
    base_index: usize,
    id: &str,
    id_bytes: &[u8],
    line_buf: &mut Vec<u8>,
    latest: &mut Option<(usize, JsonlSessionMetadata)>,
) {
    for (offset, entry) in entries.iter().enumerate() {
        inspect_entry_into_best(entry, base_index + offset, id, id_bytes, line_buf, latest);
    }
}

fn inspect_entry_into_best(
    entry: &std::fs::DirEntry,
    index: usize,
    id: &str,
    id_bytes: &[u8],
    line_buf: &mut Vec<u8>,
    latest: &mut Option<(usize, JsonlSessionMetadata)>,
) {
    if !entry.file_type().is_ok_and(|kind| !kind.is_dir()) {
        return;
    }
    let path = entry.path();
    let Ok(mut file) = std::fs::File::open(&path) else {
        return;
    };
    if read_first_line_bytes(&mut file, line_buf).is_none() {
        return;
    }
    if !line_buf.contains(&b'\\') && !contains_subslice(line_buf, id_bytes) {
        return;
    }
    let Ok(header) = decode_header_line(line_buf, 1) else {
        return;
    };
    if header.id != id {
        return;
    }
    let modified_at = file
        .metadata()
        .ok()
        .map_or(0.0, |metadata| metadata_modified_at(&metadata));
    select_newer_indexed(
        latest,
        Some((
            index,
            JsonlSessionMetadata::from_header(path, &header, modified_at),
        )),
    );
}

fn select_newer_indexed(
    latest: &mut Option<(usize, JsonlSessionMetadata)>,
    candidate: Option<(usize, JsonlSessionMetadata)>,
) {
    if let Some((candidate_index, candidate_meta)) = candidate
        && latest.as_ref().is_none_or(|(prev_index, previous)| {
            candidate_meta.modified_at > previous.modified_at
                || (candidate_meta.modified_at == previous.modified_at
                    && candidate_index < *prev_index)
        })
    {
        *latest = Some((candidate_index, candidate_meta));
    }
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    let Some((&first, rest)) = needle.split_first() else {
        return true;
    };
    if haystack.len() < needle.len() {
        return false;
    }
    let last_start = haystack.len() - needle.len();
    let mut pos = 0;
    while pos <= last_start {
        if let Some(rel) = haystack[pos..=last_start].iter().position(|&b| b == first) {
            let start = pos + rel;
            if haystack[start + 1..start + needle.len()] == *rest {
                return true;
            }
            pos = start + 1;
        } else {
            break;
        }
    }
    false
}

fn absolute_path(path: &Path) -> Result<PathBuf, HistoryError> {
    std::path::absolute(path).map_err(HistoryError::from)
}

fn jsonl_session_directory_name(cwd: &Path) -> String {
    let raw = cwd.to_string_lossy();
    let (prefix, remainder) = if let Some(network) = raw.strip_prefix(r"\\?\UNC\") {
        ("-", network)
    } else {
        let path = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
        ("", path.strip_prefix(['/', '\\']).unwrap_or(path))
    };
    let encoded = remainder.replace(['/', '\\', ':'], "-");
    format!("--{prefix}{encoded}--")
}

fn session_timestamp(timestamp_ms: i64) -> String {
    let seconds = timestamp_ms.div_euclid(1000);
    let milliseconds = timestamp_ms.rem_euclid(1000);
    let days = seconds.div_euclid(86_400);
    let seconds_of_day = seconds.rem_euclid(86_400);
    let hour = seconds_of_day / 3_600;
    let minute = seconds_of_day % 3_600 / 60;
    let second = seconds_of_day % 60;
    let (year, month, day) = civil_date_from_unix_days(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}-{minute:02}-{second:02}-{milliseconds:03}Z")
}

fn civil_date_from_unix_days(days: i64) -> (i64, i64, i64) {
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use pi_session_core::SessionHeader;

    use super::*;
    use crate::jsonl::store::create_jsonl_journal_parts;

    fn create_empty_jsonl(path: &Path, header: SessionHeader) {
        create_jsonl_journal_parts(path.to_path_buf(), header, &[]).unwrap();
    }

    #[test]
    fn windows_extended_paths_encode_like_regular_windows_paths() {
        for (normal, extended, expected) in [
            (
                r"C:\work\project",
                r"\\?\C:\work\project",
                "--C--work-project--",
            ),
            (
                r"\\server\share\project",
                r"\\?\UNC\server\share\project",
                "---server-share-project--",
            ),
        ] {
            assert_eq!(jsonl_session_directory_name(Path::new(normal)), expected);
            assert_eq!(jsonl_session_directory_name(Path::new(extended)), expected);
        }
    }

    #[test]
    fn allocating_new_id_is_pure_and_uses_the_existing_project_layout() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("sessions");
        let repo = JsonlSessionRepo::new(&root);
        let cwd = directory.path().join("workspace");
        let first = repo.allocate_new(&cwd).unwrap();
        let second = repo.allocate_new(&cwd).unwrap();
        assert_ne!(first.id, second.id);
        assert_eq!(
            uuid::Uuid::parse_str(&first.id).unwrap().get_version_num(),
            7
        );
        assert_eq!(first.cwd, std::path::absolute(cwd).unwrap());
        assert_eq!(first.path.parent(), second.path.parent());
        assert!(
            first
                .path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .ends_with(&format!("_{}.jsonl", first.id))
        );
        assert!(!root.exists());
    }

    #[test]
    fn serial_and_parallel_lookup_preserve_header_matching_and_stable_ties() {
        use std::fs::{File, FileTimes};
        use std::time::{Duration, UNIX_EPOCH};

        let directory = tempfile::tempdir().unwrap();
        let repo = JsonlSessionRepo::new(directory.path().join("sessions"));
        let cwd = directory.path().join("workspace");
        let root = repo.session_directory(&cwd).unwrap();
        std::fs::create_dir_all(&root).unwrap();
        let mut matching = Vec::new();
        for index in 0..132 {
            let path = root.join(format!("renamed-{index}.jsonl"));
            let id = if index == 5 || index == 130 {
                "wanted"
            } else {
                "other"
            };
            create_empty_jsonl(&path, SessionHeader::new(id));
            File::open(&path)
                .unwrap()
                .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(100)))
                .unwrap();
            if id == "wanted" {
                matching.push(path);
            }
        }
        std::fs::write(root.join("broken.jsonl"), "not JSON\n").unwrap();
        std::fs::create_dir(root.join("folder.jsonl")).unwrap();
        let entries = std::fs::read_dir(&root)
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>();
        let first = entries
            .iter()
            .find(|entry| matching.contains(&entry.path()))
            .unwrap()
            .path();
        for workers in [1, 4] {
            assert_eq!(
                latest_matching_entry(&entries, "wanted", workers)
                    .unwrap()
                    .unwrap()
                    .path,
                first
            );
            assert!(
                latest_matching_entry(&entries, "missing", workers)
                    .unwrap()
                    .is_none()
            );
        }
        File::open(&matching[1])
            .unwrap()
            .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(200)))
            .unwrap();
        assert!(matches!(repo.resolve_exact_id(&cwd, "wanted").unwrap(),
            ExactSessionIdResolution::Existing(metadata) if metadata.path == matching[1]));
        std::fs::remove_file(&matching[1]).unwrap();
        for workers in [1, 4] {
            assert_eq!(
                latest_matching_entry(&entries, "wanted", workers)
                    .unwrap()
                    .unwrap()
                    .path,
                matching[0]
            );
        }
    }

    #[test]
    #[cfg(unix)]
    fn lookup_and_allocation_work_in_a_readonly_directory() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let repo = JsonlSessionRepo::new(directory.path().join("sessions"));
        let target = repo.allocate_new(directory.path()).unwrap();
        create_empty_jsonl(&target.path, SessionHeader::new(&target.id));
        let parent = target.path.parent().unwrap();
        std::fs::set_permissions(&target.path, std::fs::Permissions::from_mode(0o444)).unwrap();
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o555)).unwrap();
        assert!(
            matches!(repo.resolve_exact_id(&target.cwd, &target.id).unwrap(),
            ExactSessionIdResolution::Existing(metadata) if metadata.path == target.path)
        );
        let fresh = repo.allocate_new(&target.cwd).unwrap();
        assert!(!fresh.path.exists());
        assert_eq!(std::fs::read_dir(parent).unwrap().count(), 1);
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn exact_id_resolution_is_project_scoped_and_does_not_materialize_new_sessions() {
        let directory = tempfile::tempdir().unwrap();
        let repo = JsonlSessionRepo::new(directory.path().join("sessions"));
        let first_project = directory.path().join("workspace/first");
        let second_project = directory.path().join("workspace/second");

        let new = repo
            .resolve_exact_id(&first_project, "botmux-session")
            .unwrap();
        let ExactSessionIdResolution::New { id, cwd, path } = new else {
            panic!("missing id should resolve to a deferred new session");
        };
        assert_eq!(id, "botmux-session");
        assert_eq!(cwd, std::path::absolute(&first_project).unwrap());
        assert!(path.to_string_lossy().ends_with("_botmux-session.jsonl"));
        assert!(!path.exists());
        assert!(!directory.path().join("sessions").exists());

        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let existing_path = path.clone();
        create_empty_jsonl(&existing_path, SessionHeader::new("botmux-session"));
        assert!(matches!(
            repo.resolve_exact_id(&first_project, "botmux-session")
                .unwrap(),
            ExactSessionIdResolution::Existing(metadata) if metadata.path == existing_path
        ));
        assert!(matches!(
            repo.resolve_exact_id(&second_project, "botmux-session")
                .unwrap(),
            ExactSessionIdResolution::New { .. }
        ));
    }

    #[test]
    fn timestamp_matches_javascript_iso_filename_shape() {
        assert_eq!(
            session_timestamp(1_767_225_600_000),
            "2026-01-01T00-00-00-000Z"
        );
    }

    #[test]
    fn exact_id_resolution_handles_json_escaped_ids_and_headers_over_512_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let repo = JsonlSessionRepo::new(directory.path().join("sessions"));
        let cwd = directory.path().join("workspace");
        let root = repo.session_directory(&cwd).unwrap();
        std::fs::create_dir_all(&root).unwrap();

        let escaped_path = root.join("escaped.jsonl");
        let mut escaped_src = SessionHeader::new("wanted");
        escaped_src
            .set_wire_field_value("cwd", Some(&std::path::absolute(&cwd).unwrap()))
            .unwrap();
        let base_header = serde_json::to_string(&escaped_src).unwrap();
        let escaped_header = base_header.replacen("\"wanted\"", "\"\\u0077anted\"", 1);
        assert_ne!(base_header, escaped_header);
        std::fs::write(&escaped_path, format!("{escaped_header}\n")).unwrap();
        assert!(matches!(
            repo.resolve_exact_id(&cwd, "wanted").unwrap(),
            ExactSessionIdResolution::Existing(metadata) if metadata.path == escaped_path
        ));

        let long_path = root.join("long.jsonl");
        let mut long_header = SessionHeader::new("long-id");
        long_header
            .set_wire_field_value("cwd", Some(&std::path::absolute(&cwd).unwrap()))
            .unwrap();
        long_header.metadata = Some(std::sync::Arc::from(
            serde_json::value::to_raw_value(&serde_json::json!({ "padding": "p".repeat(1024) }))
                .unwrap(),
        ));
        create_empty_jsonl(&long_path, long_header);
        assert!(matches!(
            repo.resolve_exact_id(&cwd, "long-id").unwrap(),
            ExactSessionIdResolution::Existing(metadata) if metadata.path == long_path
        ));
    }

    #[test]
    fn exact_id_filename_fast_path_picks_newest_and_falls_back_on_header_mismatch() {
        use std::fs::{File, FileTimes};
        use std::time::{Duration, UNIX_EPOCH};

        let directory = tempfile::tempdir().unwrap();
        let repo = JsonlSessionRepo::new(directory.path().join("sessions"));
        let cwd = directory.path().join("workspace");
        let root = repo.session_directory(&cwd).unwrap();
        std::fs::create_dir_all(&root).unwrap();

        let older = root.join("2026-01-01T00-00-00-000Z_target-id.jsonl");
        let newer = root.join("2026-01-02T00-00-00-000Z_target-id.jsonl");
        create_empty_jsonl(&older, SessionHeader::new("target-id"));
        create_empty_jsonl(&newer, SessionHeader::new("target-id"));
        File::open(&older)
            .unwrap()
            .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(100)))
            .unwrap();
        File::open(&newer)
            .unwrap()
            .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(200)))
            .unwrap();
        assert!(matches!(
            repo.resolve_exact_id(&cwd, "target-id").unwrap(),
            ExactSessionIdResolution::Existing(meta) if meta.path == newer
        ));

        // If a filename-matching file has a mismatched header ID, fallback must still find the real header.
        let decoy = root.join("2026-01-03T00-00-00-000Z_moved-id.jsonl");
        let real = root.join("renamed-actual.jsonl");
        create_empty_jsonl(&decoy, SessionHeader::new("different-id"));
        create_empty_jsonl(&real, SessionHeader::new("moved-id"));
        assert!(matches!(
            repo.resolve_exact_id(&cwd, "moved-id").unwrap(),
            ExactSessionIdResolution::Existing(meta) if meta.path == real
        ));
    }

    #[test]
    fn bucket_and_directory_allocation_and_lookup_isolate_sessions_and_reject_traversal() {
        let directory = tempfile::tempdir().unwrap();
        let sessions_root = directory.path().join("sessions");
        let cwd = directory.path().join("repo");
        let custom_dir = directory.path().join("custom-sessions");
        std::fs::create_dir_all(&cwd).unwrap();
        let repo = JsonlSessionRepo::new(&sessions_root);

        for invalid in ["", ".", "..", "a/b", "a\\b", "bad\0name"] {
            assert!(repo.allocate_new_in_bucket(invalid, &cwd).is_err());
            assert!(
                repo.resolve_exact_id_in_bucket(invalid, &cwd, "sid")
                    .is_err()
            );
        }

        let bucket_target = repo
            .allocate_new_in_bucket("--workspace-review--", &cwd)
            .unwrap();
        assert_eq!(
            bucket_target.path.parent(),
            Some(sessions_root.join("--workspace-review--").as_path())
        );

        let ExactSessionIdResolution::New { path: rev_path, .. } = repo
            .resolve_exact_id_in_bucket("--workspace-review--", &cwd, "shared-id")
            .unwrap()
        else {
            panic!("expected new session in review bucket");
        };
        assert_eq!(
            rev_path.parent(),
            Some(sessions_root.join("--workspace-review--").as_path())
        );
        std::fs::create_dir_all(rev_path.parent().unwrap()).unwrap();
        create_empty_jsonl(&rev_path, SessionHeader::new("shared-id"));

        assert!(matches!(
            repo.resolve_exact_id_in_bucket("--workspace-review--", &cwd, "shared-id")
                .unwrap(),
            ExactSessionIdResolution::Existing(meta) if meta.path == rev_path
        ));
        assert!(matches!(
            repo.resolve_exact_id_in_bucket("--workspace-impl--", &cwd, "shared-id")
                .unwrap(),
            ExactSessionIdResolution::New { path, .. }
                if path.parent() == Some(sessions_root.join("--workspace-impl--").as_path())
        ));

        let custom_target = JsonlSessionRepo::allocate_new_in_directory(&custom_dir, &cwd).unwrap();
        assert_eq!(custom_target.path.parent(), Some(custom_dir.as_path()));
        std::fs::create_dir_all(&custom_dir).unwrap();
        create_empty_jsonl(&custom_target.path, SessionHeader::new(&custom_target.id));
        assert!(matches!(
            JsonlSessionRepo::resolve_exact_id_in_directory(&custom_dir, &cwd, &custom_target.id)
                .unwrap(),
            ExactSessionIdResolution::Existing(meta) if meta.path == custom_target.path
        ));
    }

    #[tokio::test]
    async fn deferred_journal_not_materialized_without_conversation() {
        use pi_core::{Message, UserMessage};
        use pi_session_core::SessionState;

        let directory = tempfile::tempdir().unwrap();
        let sessions_root = directory.path().join("sessions");
        let repo = JsonlSessionRepo::new(&sessions_root);
        let header = SessionHeader::new("deferred-no-conv");

        let mut journal = repo.create(&header).await.unwrap();
        let path = journal.location().file_path().unwrap().to_path_buf();
        assert!(!journal.is_materialized());
        assert!(!path.exists());
        assert!(!sessions_root.exists());
        assert_eq!(journal.modified_at_ms().await.unwrap(), None);
        assert!(repo.list().await.unwrap().is_empty());

        let mut state = SessionState::new();
        let name_batch = state.prepare_set_name(Some("draft".into())).unwrap();
        assert!(!name_batch.contains_conversation());
        state.apply(name_batch);
        let (_custom_id, custom_batch) = state.prepare_append_custom_entry("note", None).unwrap();
        assert!(!custom_batch.contains_conversation());
        state.apply(custom_batch);

        assert!(!state.has_conversation());
        assert!(!journal.is_materialized());
        assert!(!path.exists());
        assert!(
            journal
                .append(
                    &state.mutations(),
                    pi_session_core::CommitDurability::Durable
                )
                .await
                .is_err()
        );
        assert!(repo.list().await.unwrap().is_empty());

        let (_msg_id, msg_batch) = state
            .prepare_append_message(Message::user(UserMessage::text("hello", 1)))
            .unwrap();
        assert!(msg_batch.contains_conversation());
        let mut backlog = state.mutations();
        backlog.extend_from_slice(msg_batch.mutations());

        assert!(journal.materialize(&header, &backlog).await.unwrap());
        state.apply(msg_batch);
        assert!(journal.is_materialized());
        assert!(!journal.materialize(&header, &[]).await.unwrap());
        assert!(path.exists());
        assert!(journal.modified_at_ms().await.unwrap().is_some());
        assert_eq!(repo.list().await.unwrap().len(), 1);

        let opened = repo
            .open(journal.location().storage_key().unwrap())
            .await
            .unwrap();
        assert!(opened.is_prevalidated());
        let (_, reopened) = opened.into_state().unwrap();
        assert_eq!(reopened.name().as_deref(), Some("draft"));
        assert_eq!(reopened.sequence(), 3);
        assert_eq!(reopened.stats().message_count, 1);
    }

    #[tokio::test]
    async fn jsonl_write_failure_leaves_memory_unchanged() {
        use pi_core::{Message, UserMessage};
        use pi_session_core::{SessionJournal, SessionState};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("write-fail.jsonl");
        let header = SessionHeader::new("write-fail");
        let mut journal = JsonlJournal::deferred(&path).unwrap();
        let mut state = SessionState::new();

        let (_id1, b1) = state
            .prepare_append_message(Message::user(UserMessage::text("one", 1)))
            .unwrap();
        assert!(journal.materialize(&header, b1.mutations()).await.unwrap());
        state.apply(b1);

        journal.test_set_fail_sync();
        let (_id2, b2) = state
            .prepare_append_message(Message::user(UserMessage::text("two", 2)))
            .unwrap();
        let error = journal
            .append(b2.mutations(), pi_session_core::CommitDurability::Durable)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("injected journal sync failure"));
        assert_eq!(state.stats().message_count, 1);
        assert_eq!(state.sequence(), 1);
        assert!(!journal.test_writer_state().0);
    }

    #[tokio::test]
    async fn jsonl_round_trip_matches_pi_v4_fixture() {
        use pi_core::{Message, UserMessage};
        use pi_session_core::{
            AgentMessage, HeaderKind, LaneRecordEntry, MAIN_LANE, NewLaneRecord, SessionEntry,
            SessionJournal, SessionState, SessionUsage, UsageAttribution, UsageRecord,
        };
        use serde_json::Value;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("v4-fixture.jsonl");
        let mut header = SessionHeader {
            kind: HeaderKind::Header,
            version: 4,
            id: "fixture-v4".to_string(),
            created_at: 1_767_225_600_000,
            parent_session_id: Some("parent-v4".to_string()),
            metadata: Some(std::sync::Arc::from(
                serde_json::value::to_raw_value(&serde_json::json!({ "source": "fixture" }))
                    .unwrap(),
            )),
            extra: std::collections::BTreeMap::new(),
        };
        header
            .set_wire_field_value("cwd", Some(&"/workspace/project"))
            .unwrap();
        header
            .set_wire_field_value("customHeaderExt", Some(&serde_json::json!({"v": 1})))
            .unwrap();

        let mut journal = JsonlJournal::deferred(&path).unwrap();
        let mut state = SessionState::new();
        let (first_id, b1) = state
            .prepare_append_message(
                AgentMessage::custom(std::sync::Arc::from(
                    serde_json::value::to_raw_value(&serde_json::json!({
                        "role": "user",
                        "content": [{"type": "text", "text": "hello fixture"}],
                        "timestamp": 100,
                        "wireExt": {"keep": true}
                    }))
                    .unwrap(),
                ))
                .unwrap(),
            )
            .unwrap();
        assert!(journal.materialize(&header, b1.mutations()).await.unwrap());
        state.apply(b1);

        let b2 = state
            .prepare_set_name(Some("Fixture Session".into()))
            .unwrap();
        journal
            .append(b2.mutations(), pi_session_core::CommitDurability::Durable)
            .await
            .unwrap();
        state.apply(b2);

        let b3 = state
            .prepare_set_label(&first_id, Some("start".into()))
            .unwrap();
        journal
            .append(b3.mutations(), pi_session_core::CommitDurability::Durable)
            .await
            .unwrap();
        state.apply(b3);

        let b4 = state
            .prepare_create_lane("review", Some(&first_id))
            .unwrap();
        journal
            .append(b4.mutations(), pi_session_core::CommitDurability::Durable)
            .await
            .unwrap();
        state.apply(b4);

        let (_rec, b5) = state
            .prepare_append_lane_record(NewLaneRecord {
                id: "rec-usage-1".to_string(),
                lane: MAIN_LANE.to_string(),
                record: std::sync::Arc::new(LaneRecordEntry::Usage(UsageRecord {
                    usage: SessionUsage::default(),
                    attribution: UsageAttribution::Hook {
                        run_id: "run-1".to_string(),
                        entry_id: first_id.clone(),
                    },
                })),
            })
            .unwrap();
        journal
            .append(b5.mutations(), pi_session_core::CommitDurability::Durable)
            .await
            .unwrap();
        state.apply(b5);

        let (_second_id, b6) = state
            .prepare_append_entry(
                SessionEntry::message(
                    AgentMessage::from_message(Message::user(UserMessage::text("second", 200)))
                        .unwrap(),
                ),
                MAIN_LANE,
            )
            .unwrap();
        journal
            .append(b6.mutations(), pi_session_core::CommitDurability::Durable)
            .await
            .unwrap();
        state.apply(b6);

        let on_disk = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<Value> = on_disk
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines.len(), 7);
        assert_eq!(lines[0]["kind"], "header");
        assert_eq!(lines[0]["version"], 4);
        assert_eq!(lines[0]["id"], "fixture-v4");
        assert_eq!(lines[0]["parentSessionId"], "parent-v4");
        assert_eq!(lines[0]["cwd"], "/workspace/project");
        assert_eq!(lines[0]["customHeaderExt"], serde_json::json!({"v": 1}));
        assert_eq!(lines[1]["kind"], "entry");
        assert_eq!(lines[1]["seq"], 1);
        assert_eq!(
            lines[1]["message"]["wireExt"],
            serde_json::json!({"keep": true})
        );
        assert_eq!(lines[2]["kind"], "fact");
        assert_eq!(lines[2]["seq"], 2);
        assert_eq!(lines[3]["kind"], "fact");
        assert_eq!(lines[3]["seq"], 3);
        assert_eq!(lines[4]["kind"], "lane");
        assert_eq!(lines[4]["seq"], 4);
        assert_eq!(lines[5]["kind"], "record");
        assert_eq!(lines[5]["seq"], 5);
        assert_eq!(lines[6]["kind"], "entry");
        assert_eq!(lines[6]["seq"], 6);

        let opened = crate::jsonl::open_jsonl_journal(&path).await.unwrap();
        assert!(opened.is_prevalidated());
        let (reopened_header, reopened_state) = opened.into_state().unwrap();
        assert_eq!(
            reopened_state.encode_jsonl(&reopened_header).unwrap(),
            on_disk
        );
        let doc_from_open = reopened_state.document(&reopened_header);
        let doc_from_read = read_jsonl(&path).unwrap();
        assert_eq!(doc_from_open.header, doc_from_read.header);
        assert_eq!(doc_from_open.entries, doc_from_read.entries);
        assert_eq!(doc_from_open.lanes, doc_from_read.lanes);
        assert_eq!(doc_from_open.labels, doc_from_read.labels);
        assert_eq!(doc_from_open.name, doc_from_read.name);
        assert_eq!(doc_from_open.log, doc_from_read.log);
        assert_eq!(doc_from_open.stats, doc_from_read.stats);
    }

    #[tokio::test]
    async fn jsonl_repository_create_open_fork_child_import_delete() {
        use pi_core::{Message, UserMessage};
        use pi_session_core::{ForkOptions, ForkPosition, SessionState};

        let directory = tempfile::tempdir().unwrap();
        let sessions_root = directory.path().join("sessions");
        let repo = JsonlSessionRepo::new(&sessions_root);

        // 1. Create deferred journal (zero disk writes) and materialize.
        let header = SessionHeader::new("repo-sess");
        let mut journal = repo.create(&header).await.unwrap();
        assert!(!journal.is_materialized());
        assert!(repo.list().await.unwrap().is_empty());

        let mut state = SessionState::new();
        let (first_id, b1) = state
            .prepare_append_message(Message::user(UserMessage::text("hello", 1)))
            .unwrap();
        assert!(journal.materialize(&header, b1.mutations()).await.unwrap());
        state.apply(b1);

        let (_second_id, b2) = state
            .prepare_append_message(Message::user(UserMessage::text("world", 2)))
            .unwrap();
        journal
            .append(b2.mutations(), pi_session_core::CommitDurability::Durable)
            .await
            .unwrap();
        state.apply(b2);

        let parent_location = journal.location().clone();
        let parent_key = parent_location.storage_key().unwrap().to_string();
        assert_eq!(
            repo.normalize_locator(&parent_location.file_path().unwrap().to_string_lossy()),
            parent_key
        );
        assert_eq!(repo.list().await.unwrap().len(), 1);
        assert_eq!(
            repo.read_document(&parent_key)
                .await
                .unwrap()
                .messages()
                .len(),
            2
        );

        // 2. Fork: uncommitted drop rolls back; committed fork persists; bucket preserved when under root.
        let fork_options = ForkOptions::Branch {
            entry_id: Some(first_id.clone()),
            position: Some(ForkPosition::At),
        };
        let dropped_fork = repo
            .fork(
                state
                    .prepare_fork(&header, SessionHeader::new("fork-drop"), &fork_options)
                    .unwrap(),
            )
            .await
            .unwrap();
        let dropped_fork_path = dropped_fork.location().file_path().unwrap().to_path_buf();
        assert!(dropped_fork.is_prevalidated());
        assert!(dropped_fork_path.exists());
        assert!(dropped_fork.validate_publication().is_ok());
        drop(dropped_fork);
        assert!(!dropped_fork_path.exists());

        // Replaced fork destination fails publication validation and is preserved on rollback.
        let replaced_fork = repo
            .fork(
                state
                    .prepare_fork(&header, SessionHeader::new("fork-replaced"), &fork_options)
                    .unwrap(),
            )
            .await
            .unwrap();
        let replaced_fork_path = replaced_fork.location().file_path().unwrap().to_path_buf();
        let external_replacement = b"external fork replacement\n";
        std::fs::remove_file(&replaced_fork_path).unwrap();
        std::fs::write(&replaced_fork_path, external_replacement).unwrap();
        assert!(replaced_fork.validate_publication().is_err());
        drop(replaced_fork);
        assert_eq!(
            std::fs::read(&replaced_fork_path).unwrap(),
            external_replacement
        );
        std::fs::remove_file(&replaced_fork_path).unwrap();

        // Bucketed parent metadata stays in the parent's bucket under sessions_root.
        let bucket_dir = sessions_root.join("--workspace-a--");
        std::fs::create_dir_all(&bucket_dir).unwrap();
        let mut bucket_fork_header = SessionHeader::new("fork-keep");
        bucket_fork_header
            .set_metadata_value(
                PARENT_SESSION_METADATA_KEY,
                Some(&bucket_dir.join("parent.jsonl").to_string_lossy().as_ref()),
            )
            .unwrap();
        let prepared_bucket_fork = state
            .prepare_fork(&header, bucket_fork_header, &fork_options)
            .unwrap();
        let expected_fork_seq = prepared_bucket_fork.state().sequence();
        let committed_fork = repo.fork(prepared_bucket_fork).await.unwrap().commit();
        let fork_path = committed_fork.location().file_path().unwrap().to_path_buf();
        assert_eq!(fork_path.parent(), Some(bucket_dir.as_path()));
        assert!(committed_fork.is_prevalidated());
        assert_eq!(
            committed_fork.prevalidated_state().unwrap().sequence(),
            expected_fork_seq
        );
        assert_eq!(repo.list().await.unwrap().len(), 2);

        // Outside-root parentSession metadata falls back safely into sessions_root.
        let mut outside_fork_header = SessionHeader::new("fork-outside-fallback");
        outside_fork_header
            .set_metadata_value(
                PARENT_SESSION_METADATA_KEY,
                Some(
                    &directory
                        .path()
                        .join("outside/parent.jsonl")
                        .to_string_lossy()
                        .as_ref(),
                ),
            )
            .unwrap();
        let outside_fork = repo
            .fork(
                state
                    .prepare_fork(&header, outside_fork_header, &fork_options)
                    .unwrap(),
            )
            .await
            .unwrap();
        let outside_fork_path = outside_fork.location().file_path().unwrap().to_path_buf();
        assert_eq!(
            outside_fork_path.parent(),
            Some(std::path::absolute(&sessions_root).unwrap().as_path())
        );
        drop(outside_fork);
        assert!(!outside_fork_path.exists());

        // 3. Isolated child lifecycle: deferred create_child, materialize, excluded from list(),
        //    strict validate_child_locator, open_child.
        let child_header = SessionHeader::new("child-1");
        let mut child_journal = repo
            .create_child(&parent_location, &child_header)
            .await
            .unwrap();
        let child_path = child_journal.location().file_path().unwrap().to_path_buf();
        let child_key_before_materialize =
            child_journal.location().storage_key().unwrap().to_string();
        assert!(!child_journal.is_materialized());
        assert!(!child_path.exists());

        let mut child_state = SessionState::new();
        let (_cid, cb) = child_state
            .prepare_append_message(Message::user(UserMessage::text("subtask", 3)))
            .unwrap();
        assert!(
            child_journal
                .materialize(&child_header, cb.mutations())
                .await
                .unwrap()
        );
        child_state.apply(cb);

        // Isolated children are excluded from top-level list().
        assert_eq!(repo.list().await.unwrap().len(), 2);

        let validated_child_key = repo
            .validate_child_locator(&parent_location, &child_path.to_string_lossy())
            .await
            .unwrap();
        assert_eq!(validated_child_key, child_key_before_materialize);

        // Path traversal / outside-parent locators are rejected.
        let traversal = isolated_session_directory(parent_location.file_path().unwrap())
            .join("../escape.jsonl");
        assert!(
            repo.validate_child_locator(&parent_location, &traversal.to_string_lossy())
                .await
                .is_err()
        );
        assert!(
            repo.validate_child_locator(&parent_location, &fork_path.to_string_lossy())
                .await
                .is_err()
        );
        assert!(
            repo.open_child(&parent_location, &fork_path.to_string_lossy())
                .await
                .is_err()
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let escape_link = isolated_session_directory(parent_location.file_path().unwrap())
                .join("symlink-escape.jsonl");
            symlink(&fork_path, &escape_link).unwrap();
            assert!(
                repo.validate_child_locator(&parent_location, &escape_link.to_string_lossy())
                    .await
                    .is_err()
            );
            assert!(
                repo.open_child(&parent_location, &escape_link.to_string_lossy())
                    .await
                    .is_err()
            );
            std::fs::remove_file(&escape_link).unwrap();
        }

        let opened_child = repo
            .open_child(&parent_location, &child_path.to_string_lossy())
            .await
            .unwrap();
        assert!(opened_child.is_prevalidated());
        assert_eq!(opened_child.into_state().unwrap().1.sequence(), 1);

        // 4. Delete removes existing file and returns false when absent.
        let fork_key = committed_fork.location().storage_key().unwrap().to_string();
        assert!(repo.delete(&fork_key).await.unwrap());
        assert!(!repo.delete(&fork_key).await.unwrap());
        assert_eq!(repo.list().await.unwrap().len(), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn validate_child_locator_rejects_symlink_bypass_with_trailing_slash_or_dot() {
        use std::os::unix::fs::symlink;

        use pi_core::{Message, UserMessage};
        use pi_session_core::SessionState;

        let directory = tempfile::tempdir().unwrap();
        let sessions_root = directory.path().join("sessions");
        let repo = JsonlSessionRepo::new(&sessions_root);

        let parent_header = SessionHeader::new("parent-symlink-test");
        let mut parent_journal = repo.create(&parent_header).await.unwrap();
        let parent_state = SessionState::new();
        let (_id, batch) = parent_state
            .prepare_append_message(Message::user(UserMessage::text("parent", 1)))
            .unwrap();
        parent_journal
            .materialize(&parent_header, batch.mutations())
            .await
            .unwrap();
        let parent_location = parent_journal.location().clone();

        // Create an external session file outside the isolated child directory.
        let external_path = directory.path().join("external-secret.jsonl");
        let external_state = SessionState::new();
        let (_eid, ebatch) = external_state
            .prepare_append_message(Message::user(UserMessage::text("secret", 2)))
            .unwrap();
        create_jsonl_journal_parts(
            external_path.clone(),
            SessionHeader::new("external-secret"),
            ebatch.mutations(),
        )
        .unwrap();

        let isolated_dir = isolated_session_directory(parent_location.file_path().unwrap());
        std::fs::create_dir_all(&isolated_dir).unwrap();

        // Regular symlink pointing to the external file.
        let escape_link = isolated_dir.join("escape.jsonl");
        symlink(&external_path, &escape_link).unwrap();

        // Dangling symlink pointing to a non-existent external file.
        let dangling_link = isolated_dir.join("dangling.jsonl");
        symlink(
            directory.path().join("missing-external.jsonl"),
            &dangling_link,
        )
        .unwrap();

        for base in [&escape_link, &dangling_link] {
            let base_str = base.to_string_lossy().into_owned();
            for candidate in [
                base_str.clone(),
                format!("{base_str}/"),
                format!("{base_str}/."),
                format!("{base_str}/./"),
            ] {
                assert!(
                    repo.validate_child_locator(&parent_location, &candidate)
                        .await
                        .is_err(),
                    "validate_child_locator must reject symlink variant {candidate:?}"
                );
                assert!(
                    repo.open_child(&parent_location, &candidate).await.is_err(),
                    "open_child must reject symlink variant {candidate:?}"
                );
            }
        }

        // Also reject trailing `/` or `/.` on a legitimate regular child file.
        let regular_child = isolated_dir.join("legit-child.jsonl");
        create_jsonl_journal_parts(
            regular_child.clone(),
            SessionHeader::new("legit-child"),
            &[],
        )
        .unwrap();
        let regular_str = regular_child.to_string_lossy().into_owned();
        assert!(
            repo.validate_child_locator(&parent_location, &regular_str)
                .await
                .is_ok()
        );
        for candidate in [format!("{regular_str}/"), format!("{regular_str}/.")] {
            assert!(
                repo.validate_child_locator(&parent_location, &candidate)
                    .await
                    .is_err(),
                "validate_child_locator must reject trailing non-file syntax {candidate:?}"
            );
        }
    }
}
