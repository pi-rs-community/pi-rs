//! Local Pi v4 `.jsonl` session file helpers built on [`pi_session_store`].

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_session_store::{
    HistoryError, JsonlTailRepair, LoadedSessionJournal, OpenedJournal, SESSION_SCHEMA_VERSION,
    SessionDocument, SessionHeader, SessionMutation, SessionTranscript, StagedJournal,
    decode_header_line, decode_jsonl_bytes, decode_jsonl_transcript_bytes, encode_header_line,
    encode_mutations_jsonl, validate_header,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::import::remove_file_if_owned;
use crate::journal::{JsonlJournal, stage_fork_to_path_sync};
use crate::writer::{JournalWriter, PendingTailRepair};

/// File-oriented metadata for a local `.jsonl` session log.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonlSessionMetadata {
    pub id: String,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<PathBuf>,
    pub path: PathBuf,
    pub modified_at: f64,
    pub source_format: u32,
    pub parent_session_id: Option<String>,
    pub metadata: Option<Arc<RawValue>>,
}

impl JsonlSessionMetadata {
    /// Builds file-oriented metadata from an already-decoded [`SessionHeader`].
    pub fn from_header(path: impl Into<PathBuf>, header: &SessionHeader, modified_at: f64) -> Self {
        Self {
            id: header.id.clone(),
            created_at: header.created_at,
            cwd: header.wire_field_as::<PathBuf>("cwd").ok().flatten(),
            path: path.into(),
            modified_at,
            source_format: SESSION_SCHEMA_VERSION,
            parent_session_id: header.parent_session_id.clone(),
            metadata: header.metadata.clone(),
        }
    }
}

impl PartialEq for JsonlSessionMetadata {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.created_at == other.created_at
            && self.cwd == other.cwd
            && self.path == other.path
            && self.modified_at == other.modified_at
            && self.source_format == other.source_format
            && self.parent_session_id == other.parent_session_id
            && optional_raw_eq(&self.metadata, &other.metadata)
    }
}

fn optional_raw_eq(left: &Option<Arc<RawValue>>, right: &Option<Arc<RawValue>>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left.get() == right.get(),
        (None, None) => true,
        _ => false,
    }
}

/// Creates and immediately materializes a Pi v4 `.jsonl` session file on disk
/// with `header` and optional initial `backlog` mutations.
pub async fn create_jsonl_journal(
    path: impl Into<PathBuf>,
    header: SessionHeader,
    backlog: &[SessionMutation],
) -> Result<OpenedJournal, HistoryError> {
    let path = path.into();
    let backlog = backlog.to_vec();
    tokio::task::spawn_blocking(move || {
        let (loaded, journal) = create_jsonl_journal_parts(path, header, &backlog)?;
        Ok(OpenedJournal {
            loaded,
            journal: Box::new(journal),
        })
    })
    .await
    .map_err(|error| HistoryError::Storage(format!("JSONL create task failed: {error}")))?
}

/// Opens and repairs (if needed) a persisted `.jsonl` session log, returning an
/// [`OpenedJournal`] whose writer acquires write access lazily on first append.
pub async fn open_jsonl_journal(path: impl Into<PathBuf>) -> Result<OpenedJournal, HistoryError> {
    let path = path.into();
    tokio::task::spawn_blocking(move || {
        let (loaded, journal) = open_jsonl_journal_parts(path, false)?;
        Ok(OpenedJournal {
            loaded,
            journal: Box::new(journal),
        })
    })
    .await
    .map_err(|error| HistoryError::Storage(format!("JSONL open task failed: {error}")))?
}

/// Atomically writes a fork snapshot to an explicit destination `.jsonl` path
/// and returns a [`StagedJournal`] with publication validation and rollback.
pub async fn stage_jsonl_fork(
    target_path: impl Into<PathBuf>,
    header: SessionHeader,
    snapshot: &[SessionMutation],
) -> Result<StagedJournal, HistoryError> {
    let target_path = target_path.into();
    let snapshot = snapshot.to_vec();
    tokio::task::spawn_blocking(move || stage_fork_to_path_sync(target_path, header, snapshot))
        .await
        .map_err(|error| HistoryError::Storage(format!("JSONL fork task failed: {error}")))?
}

/// Reads a coherent v4 document without modifying or repairing the source `.jsonl` file.
pub fn read_jsonl(path: impl AsRef<Path>) -> Result<SessionDocument, HistoryError> {
    let bytes = Arc::from(std::fs::read(path.as_ref())?);
    let decoded = decode_jsonl_bytes(bytes)?;
    Ok(decoded.into_document())
}

/// Reads history for display without preparing a runtime or modifying the `.jsonl` file.
pub fn read_jsonl_transcript(path: impl AsRef<Path>) -> Result<SessionTranscript, HistoryError> {
    let bytes = Arc::from(std::fs::read(path.as_ref())?);
    decode_jsonl_transcript_bytes(bytes)
}

/// Reads header-level [`JsonlSessionMetadata`] from a `.jsonl` file without
/// decoding mutations or acquiring write access.
pub fn jsonl_metadata(path: impl AsRef<Path>) -> Result<JsonlSessionMetadata, HistoryError> {
    let path = path.as_ref();
    let mut file = File::open(path)?;
    let mut line_buf = Vec::with_capacity(512);
    if read_first_line_bytes(&mut file, &mut line_buf).is_none() {
        return Err(HistoryError::MissingHeader);
    }
    let header = decode_header_line(&line_buf, 1)?;
    let modified_at = metadata_modified_at(&file.metadata()?);
    Ok(JsonlSessionMetadata::from_header(
        path,
        &header,
        modified_at,
    ))
}

pub(crate) fn create_jsonl_journal_parts(
    path: PathBuf,
    header: SessionHeader,
    backlog: &[SessionMutation],
) -> Result<(LoadedSessionJournal, JsonlJournal), HistoryError> {
    validate_header(&header)?;
    let mut encoded = encode_header_line(&header)?;
    encoded.extend_from_slice(&encode_mutations_jsonl(backlog)?);

    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }

    let mut created = false;
    let mut created_identity: Option<same_file::Handle> = None;
    let result = (|| {
        let mut file = match OpenOptions::new().create_new(true).append(true).open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                return Err(HistoryError::AlreadyExists(path.display().to_string()));
            }
            Err(error) => return Err(error.into()),
        };
        created = true;
        created_identity = file.try_clone().and_then(same_file::Handle::from_file).ok();
        file.write_all(&encoded)?;
        file.sync_all()?;
        let modified_at = metadata_modified_at(&file.metadata()?);
        let writer = JournalWriter::created(file)?;
        Ok::<_, HistoryError>((modified_at, writer))
    })();

    let (modified_at, writer) = match result {
        Ok(created_parts) => created_parts,
        Err(error) => {
            if let Some(identity) = created_identity {
                let _ = remove_file_if_owned(&path, identity);
            } else if created {
                let _ = std::fs::remove_file(&path);
            }
            return Err(error);
        }
    };

    let loaded = LoadedSessionJournal {
        header,
        mutations: backlog.to_vec(),
        modified_at_ms: Some(modified_at),
    };
    let journal = JsonlJournal::materialized(path, writer);
    Ok((loaded, journal))
}

/// Validates the exact create-only staging handle and transfers that same
/// filesystem object into the shared writer without reopening its path.
pub(crate) fn open_created_handle_preserving_bytes(
    path: impl Into<PathBuf>,
    file: File,
    expected_identity: &same_file::Handle,
) -> Result<(LoadedSessionJournal, JsonlJournal), HistoryError> {
    let path = path.into();
    let file_identity = same_file::Handle::from_file(file.try_clone()?)?;
    if file_identity != *expected_identity
        || same_file::Handle::from_path(&path)? != *expected_identity
    {
        return Err(HistoryError::Storage(
            "staged session destination changed before validation".to_string(),
        ));
    }
    let decoded = decode_file_from_handle(&file)?;
    if same_file::Handle::from_path(&path)? != *expected_identity {
        return Err(HistoryError::Storage(
            "staged session destination changed during validation".to_string(),
        ));
    }
    let pending = pending_tail_repair(decoded.tail_repair)?;
    let modified_at = metadata_modified_at(&file.metadata()?);
    let writer =
        JournalWriter::created_with_identity_and_tail_repair(file, expected_identity, pending)?;
    writer.validate_staged_identity(&path, expected_identity)?;
    let loaded = decoded.into_loaded(Some(modified_at));
    let journal = JsonlJournal::materialized(path, writer);
    Ok((loaded, journal))
}

pub(crate) fn open_jsonl_journal_parts(
    path: PathBuf,
    defer_tail_repair: bool,
) -> Result<(LoadedSessionJournal, JsonlJournal), HistoryError> {
    let bytes: Arc<[u8]> = Arc::from(std::fs::read(&path)?);
    let decoded = decode_jsonl_bytes(Arc::clone(&bytes))?;
    let writer = if defer_tail_repair {
        let pending = pending_tail_repair(decoded.tail_repair)?;
        JournalWriter::unopened_with_tail_repair(&path, pending)?
    } else {
        match decoded.tail_repair {
            JsonlTailRepair::None => {}
            JsonlTailRepair::AppendNewline => {
                let mut file = OpenOptions::new().append(true).open(&path)?;
                file.write_all(b"\n")?;
                file.sync_all()?;
            }
            JsonlTailRepair::TruncateTo(valid_len) => repair_torn_tail(&path, &bytes, valid_len)?,
        }
        JournalWriter::unopened(&path)?
    };
    let modified_at = file_modified_at(&path)?;
    let loaded = decoded.into_loaded(Some(modified_at));
    let journal = JsonlJournal::materialized(path, writer);
    Ok((loaded, journal))
}

fn decode_file_from_handle(file: &File) -> Result<pi_session_store::DecodedJsonl, HistoryError> {
    let mut reader = file.try_clone()?;
    reader.seek(SeekFrom::Start(0))?;
    let mut bytes = Vec::new();
    reader.read_to_end(&mut bytes)?;
    decode_jsonl_bytes(Arc::from(bytes))
}

fn pending_tail_repair(repair: JsonlTailRepair) -> Result<PendingTailRepair, HistoryError> {
    match repair {
        JsonlTailRepair::None => Ok(PendingTailRepair::None),
        JsonlTailRepair::AppendNewline => Ok(PendingTailRepair::AppendNewline),
        JsonlTailRepair::TruncateTo(valid_len) => Ok(PendingTailRepair::TruncateTo(
            u64::try_from(valid_len).map_err(|_| {
                HistoryError::Storage(
                    "session tail repair offset exceeds the platform file size".to_string(),
                )
            })?,
        )),
    }
}

fn repair_torn_tail(path: &Path, bytes: &[u8], valid_len: usize) -> Result<(), HistoryError> {
    let temporary = sibling_temporary_path(path);
    let result = (|| {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)?;
        file.write_all(&bytes[..valid_len])?;
        if valid_len > 0 && bytes.get(valid_len.wrapping_sub(1)) != Some(&b'\n') {
            file.write_all(b"\n")?;
        }
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temporary, path)?;
        Ok::<(), HistoryError>(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result
}

pub(crate) fn sibling_temporary_path(path: &Path) -> PathBuf {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    parent.join(format!(".pi-tmp-{}", uuid::Uuid::now_v7()))
}

pub(crate) fn file_modified_at(path: &Path) -> Result<f64, HistoryError> {
    Ok(metadata_modified_at(&std::fs::metadata(path)?))
}

pub(crate) fn metadata_modified_at(metadata: &std::fs::Metadata) -> f64 {
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0.0, |duration| duration.as_secs_f64() * 1_000.0)
}

pub(crate) fn read_first_line_bytes(file: &mut File, buf: &mut Vec<u8>) -> Option<()> {
    buf.clear();
    let mut chunk = [0_u8; 512];
    loop {
        match file.read(&mut chunk) {
            Ok(0) => break,
            Ok(read) => {
                let slice = &chunk[..read];
                if let Some(pos) = slice.iter().position(|&b| b == b'\n') {
                    buf.extend_from_slice(&slice[..pos]);
                    break;
                }
                buf.extend_from_slice(slice);
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        }
    }
    if buf.ends_with(b"\r") {
        buf.pop();
    }
    (!buf.is_empty()).then_some(())
}

#[cfg(test)]
mod tests {
    use pi_core::{Message, UserMessage};
    use pi_session_store::{
        AgentMessage, BranchQuery, EntryOrder, EntryQuery, ForkOptions, ForkPosition, HeaderKind,
        IntoJournalMessage, MAIN_LANE, SessionEntry, SessionEntryType, SessionJournal,
        SessionState,
    };
    use serde_json::Value;

    use super::*;
    use crate::journal::{set_shared_fail_sync, shared_writer_state};

    fn header() -> SessionHeader {
        let mut header = SessionHeader {
            kind: HeaderKind::Header,
            version: 4,
            id: "session".to_string(),
            created_at: 1,
            parent_session_id: None,
            metadata: None,
            extra: std::collections::BTreeMap::new(),
        };
        header
            .set_wire_field_value("cwd", Some(&"/project"))
            .unwrap();
        header
    }

    fn raw_json(value: Value) -> Arc<RawValue> {
        Arc::from(serde_json::value::to_raw_value(&value).unwrap())
    }

    async fn append_message_write_ahead(
        journal: &mut dyn SessionJournal,
        state: &mut SessionState,
        message: impl IntoJournalMessage,
    ) -> Result<String, HistoryError> {
        let (id, batch) = state.prepare_append_message(message)?;
        journal.append(batch.mutations()).await?;
        state.apply(batch);
        Ok(id)
    }

    #[tokio::test]
    async fn opened_store_acquires_write_access_lazily_and_reuses_the_writer() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let (loaded, mut created) =
            create_jsonl_journal_parts(path.clone(), header(), &[]).unwrap();
        let mut created_state = SessionState::from_loaded(&loaded).unwrap();
        append_message_write_ahead(
            &mut created,
            &mut created_state,
            Message::User(UserMessage::text("one", 1)),
        )
        .await
        .unwrap();
        #[cfg(unix)]
        assert_eq!(created.test_writer_state(), (true, 0));
        drop(created);

        let (opened_loaded, mut opened) = open_jsonl_journal_parts(path.clone(), false).unwrap();
        let shared = opened.shared_state();
        let mut opened_state = SessionState::from_loaded(&opened_loaded).unwrap();
        assert_eq!(shared_writer_state(&shared), (false, 0));

        append_message_write_ahead(
            &mut opened,
            &mut opened_state,
            Message::User(UserMessage::text("two", 2)),
        )
        .await
        .unwrap();
        append_message_write_ahead(
            &mut opened,
            &mut opened_state,
            Message::User(UserMessage::text("three", 3)),
        )
        .await
        .unwrap();
        #[cfg(unix)]
        assert_eq!(shared_writer_state(&shared), (true, 1));
        assert_eq!(
            opened_state.document(&opened_loaded.header).entries,
            read_jsonl(&path).unwrap().entries
        );
        assert_eq!(opened_state.stats().message_count, 3);
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn readonly_store_opens_without_a_writer_and_permission_changes_invalidate_it() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let (loaded, mut journal) =
            create_jsonl_journal_parts(path.clone(), header(), &[]).unwrap();
        let mut state = SessionState::from_loaded(&loaded).unwrap();
        append_message_write_ahead(
            &mut journal,
            &mut state,
            Message::User(UserMessage::text("one", 1)),
        )
        .await
        .unwrap();
        let before = std::fs::read(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o444)).unwrap();

        let (read_only_loaded, read_only) = open_jsonl_journal_parts(path.clone(), false).unwrap();
        let read_only_state = SessionState::from_loaded(&read_only_loaded).unwrap();
        assert_eq!(read_only.test_writer_state(), (false, 0));
        assert_eq!(read_only_state.stats().message_count, 1);

        assert!(
            append_message_write_ahead(
                &mut journal,
                &mut state,
                Message::User(UserMessage::text("two", 2)),
            )
            .await
            .is_err()
        );
        assert!(!journal.test_writer_state().0);
        assert_eq!(std::fs::read(&path).unwrap(), before);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    }

    #[tokio::test]
    async fn replaced_or_truncated_file_is_not_appended_through_a_cached_writer() {
        for replace in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let (loaded, mut journal) =
                create_jsonl_journal_parts(path.clone(), header(), &[]).unwrap();
            let mut state = SessionState::from_loaded(&loaded).unwrap();
            append_message_write_ahead(
                &mut journal,
                &mut state,
                Message::User(UserMessage::text("one", 1)),
            )
            .await
            .unwrap();
            let entries = state.document(&loaded.header).entries;
            let previous = directory.path().join("previous.jsonl");
            if replace {
                std::fs::rename(&path, &previous).unwrap();
                drop(create_jsonl_journal_parts(path.clone(), header(), &[]).unwrap());
            } else {
                OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .unwrap()
                    .set_len(0)
                    .unwrap();
            }
            let before = std::fs::read(&path).unwrap();
            assert!(
                append_message_write_ahead(
                    &mut journal,
                    &mut state,
                    Message::User(UserMessage::text("two", 2)),
                )
                .await
                .is_err()
            );
            assert_eq!(std::fs::read(&path).unwrap(), before);
            assert_eq!(state.document(&loaded.header).entries, entries);
            assert!(!journal.test_writer_state().0);
            if replace {
                assert_eq!(read_jsonl(&previous).unwrap().entries, entries);
            }
        }
    }

    #[tokio::test]
    async fn failed_sync_keeps_live_state_unchanged_and_requires_replaying_written_records() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let (loaded, mut journal) =
            create_jsonl_journal_parts(path.clone(), header(), &[]).unwrap();
        let shared = journal.shared_state();
        let mut state = SessionState::from_loaded(&loaded).unwrap();
        append_message_write_ahead(
            &mut journal,
            &mut state,
            Message::User(UserMessage::text("one", 1)),
        )
        .await
        .unwrap();

        set_shared_fail_sync(&shared);
        assert!(
            append_message_write_ahead(
                &mut journal,
                &mut state,
                Message::User(UserMessage::text("two", 2)),
            )
            .await
            .is_err()
        );
        assert_eq!(state.stats().message_count, 1);
        assert!(!shared_writer_state(&shared).0);
        assert!(
            append_message_write_ahead(
                &mut journal,
                &mut state,
                Message::User(UserMessage::text("retry", 3)),
            )
            .await
            .is_err()
        );

        let mut recovered = open_jsonl_journal(&path).await.unwrap();
        let mut recovered_state = SessionState::from_loaded(&recovered.loaded).unwrap();
        assert_eq!(recovered_state.stats().message_count, 2);
        append_message_write_ahead(
            recovered.journal.as_mut(),
            &mut recovered_state,
            Message::User(UserMessage::text("after recovery", 3)),
        )
        .await
        .unwrap();
        assert_eq!(read_jsonl(path).unwrap().messages().len(), 3);
    }

    #[tokio::test]
    async fn fork_reuses_validated_state_without_retaining_the_source_replay_buffer() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source.jsonl");
        let mut created = create_jsonl_journal(&path, header(), &[]).await.unwrap();
        let mut created_state = SessionState::from_loaded(&created.loaded).unwrap();
        let first = append_message_write_ahead(
            created.journal.as_mut(),
            &mut created_state,
            AgentMessage::custom(raw_json(serde_json::json!({
                "role": "user", "content": [{"type":"text","text":"first"}],
                "timestamp": 1, "extension": {"keep": [1, 2, 3]}
            })))
            .unwrap(),
        )
        .await
        .unwrap();
        append_message_write_ahead(
            created.journal.as_mut(),
            &mut created_state,
            Message::User(UserMessage::text("last", 2)),
        )
        .await
        .unwrap();
        let name_batch = created_state
            .prepare_set_name(Some("forked name".into()))
            .unwrap();
        created
            .journal
            .append(name_batch.mutations())
            .await
            .unwrap();
        created_state.apply(name_batch);
        let label_batch = created_state
            .prepare_set_label(&first, Some("first label".into()))
            .unwrap();
        created
            .journal
            .append(label_batch.mutations())
            .await
            .unwrap();
        created_state.apply(label_batch);
        let lane_batch = created_state
            .prepare_create_lane("worker", Some(&first))
            .unwrap();
        created
            .journal
            .append(lane_batch.mutations())
            .await
            .unwrap();
        created_state.apply(lane_batch);
        drop(created);

        let mut lines = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let mut first_entry: Value = serde_json::from_str(&lines[1]).unwrap();
        first_entry["futureEntryExtension"] = serde_json::json!({"keep": [1, 2, 3]});
        lines[1] = serde_json::to_string(&first_entry).unwrap();
        std::fs::write(&path, format!("{}\n", lines.join("\n"))).unwrap();

        let source = open_jsonl_journal(&path).await.unwrap();
        let source_state = SessionState::from_loaded(&source.loaded).unwrap();
        for (index, options) in [
            ForkOptions::Tree,
            ForkOptions::Branch {
                entry_id: Some(first.clone()),
                position: Some(ForkPosition::At),
            },
        ]
        .into_iter()
        .enumerate()
        {
            let destination = directory.path().join(format!("fork-{index}.jsonl"));
            let (fork_header, fork_mutations, mut fork_state) = source_state
                .prepare_fork(&source.loaded.header, header(), &options)
                .unwrap();
            let mut fork = stage_jsonl_fork(&destination, fork_header, &fork_mutations)
                .await
                .unwrap()
                .commit();
            let actual = fork_state.document(&fork.loaded.header);
            let persisted = read_jsonl(&destination).unwrap();
            let persisted_first: Value = std::fs::read_to_string(&destination)
                .unwrap()
                .lines()
                .nth(1)
                .map(serde_json::from_str)
                .transpose()
                .unwrap()
                .unwrap();
            assert_eq!(
                persisted_first["futureEntryExtension"],
                serde_json::json!({"keep": [1, 2, 3]})
            );
            assert_eq!(actual.entries, persisted.entries);
            assert_eq!(actual.log, persisted.log);
            assert_eq!(actual.labels, persisted.labels);
            assert_eq!(actual.lanes, persisted.lanes);
            assert_eq!(actual.name, persisted.name);
            let original_record = source_state.get_entry(&first).unwrap();
            let SessionEntry::Message(original) = original_record.entry.as_ref() else {
                panic!()
            };
            let SessionEntry::Message(copied) = actual.entries[0].entry.as_ref() else {
                panic!()
            };
            assert!(!copied.message.shares_replay_source_with(&original.message));
            assert_eq!(
                serde_json::to_value(&copied.message).unwrap(),
                serde_json::to_value(&original.message).unwrap()
            );
            append_message_write_ahead(
                fork.journal.as_mut(),
                &mut fork_state,
                Message::User(UserMessage::text("continued", 3)),
            )
            .await
            .unwrap();
            assert_eq!(
                read_jsonl(&destination).unwrap().entries.len(),
                actual.entries.len() + 1
            );
        }
    }

    #[tokio::test]
    async fn staged_fork_rolls_back_file_when_dropped_without_commit() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source.jsonl");
        let mut source = create_jsonl_journal(&path, header(), &[]).await.unwrap();
        let mut source_state = SessionState::from_loaded(&source.loaded).unwrap();
        let first = append_message_write_ahead(
            source.journal.as_mut(),
            &mut source_state,
            Message::User(UserMessage::text("first", 1)),
        )
        .await
        .unwrap();
        let fork_header = SessionHeader {
            id: "staged-fork".to_string(),
            ..header()
        };
        let (fork_header, fork_mutations, _) = source_state
            .prepare_fork(
                &source.loaded.header,
                fork_header,
                &ForkOptions::Branch {
                    entry_id: Some(first),
                    position: Some(ForkPosition::At),
                },
            )
            .unwrap();
        let fork_path = directory.path().join("staged-fork.jsonl");
        let staged = stage_jsonl_fork(&fork_path, fork_header, &fork_mutations)
            .await
            .unwrap();
        assert_eq!(staged.location().file_path(), Some(fork_path.as_path()));
        let (mut opened, guard) = staged.into_parts();
        assert!(fork_path.exists());
        assert!(guard.validate_publication().is_ok());

        drop(guard);
        assert!(!fork_path.exists());
        // Dropping the guard also retires the staged writer so retained handles cannot append.
        let mut fork_state = SessionState::from_loaded(&opened.loaded).unwrap();
        let err = append_message_write_ahead(
            opened.journal.as_mut(),
            &mut fork_state,
            Message::User(UserMessage::text("after rollback", 2)),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            HistoryError::Io(io_err) if io_err.kind() == std::io::ErrorKind::BrokenPipe
        ));
    }

    #[tokio::test]
    async fn reads_old_parent_paths_as_unknown_header_fields() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        for parent_session_id in [None, Some("parent-id".to_string())] {
            let mut expected = header();
            expected.parent_session_id = parent_session_id;
            let mut saved = serde_json::to_value(&expected).unwrap();
            saved["legacyParentSessionPath"] = serde_json::json!("/old/parent.jsonl");
            std::fs::write(&path, format!("{saved}\n")).unwrap();

            let opened = open_jsonl_journal(&path).await.unwrap();
            let document = SessionState::from_loaded(&opened.loaded)
                .unwrap()
                .document(&opened.loaded.header);

            assert_eq!(
                opened.loaded.header.parent_session_id,
                expected.parent_session_id
            );
            assert_eq!(
                document.header.parent_session_id,
                expected.parent_session_id
            );
            assert_eq!(
                document
                    .header
                    .wire_field_as::<String>("legacyParentSessionPath")
                    .unwrap()
                    .as_deref(),
                Some("/old/parent.jsonl")
            );
        }
    }

    #[tokio::test]
    async fn deferred_log_materializes_all_staged_mutations_once() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("nested/session.jsonl");
        let hdr = header();
        let mut journal = JsonlJournal::deferred(&path).unwrap();
        let mut state = SessionState::new();
        let (id, b1) = state
            .prepare_append_message(Message::User(UserMessage::text("hello", 1)))
            .unwrap();
        state.apply(b1);
        let b2 = state
            .prepare_set_label(&id, Some("first".to_string()))
            .unwrap();
        state.apply(b2);

        assert!(!path.exists());
        assert!(!journal.is_materialized());
        assert_eq!(state.document(&hdr).messages().len(), 1);

        let backlog = state.mutations();
        assert!(journal.materialize(&hdr, &backlog).await.unwrap());
        assert!(path.exists());
        assert!(journal.is_materialized());
        assert!(!journal.materialize(&hdr, &[]).await.unwrap());
        append_message_write_ahead(
            &mut journal,
            &mut state,
            Message::User(UserMessage::text("after", 2)),
        )
        .await
        .unwrap();

        let reopened = open_jsonl_journal(&path).await.unwrap();
        let reopened_doc = SessionState::from_loaded(&reopened.loaded)
            .unwrap()
            .document(&reopened.loaded.header);
        assert_eq!(reopened_doc.messages().len(), 2);
        assert_eq!(
            reopened_doc.labels.get(&id).map(String::as_str),
            Some("first")
        );
    }

    #[tokio::test]
    async fn deferred_materialization_never_overwrites_a_racing_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let hdr = header();
        let mut journal = JsonlJournal::deferred(&path).unwrap();
        let mut state = SessionState::new();
        let (_id, b1) = state
            .prepare_append_message(Message::User(UserMessage::text("staged", 1)))
            .unwrap();
        state.apply(b1);
        std::fs::write(&path, "sentinel\n").unwrap();

        let backlog = state.mutations();
        assert!(matches!(
            journal.materialize(&hdr, &backlog).await,
            Err(HistoryError::AlreadyExists(_))
        ));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "sentinel\n");
        assert!(!journal.is_materialized());
        assert_eq!(state.document(&hdr).messages().len(), 1);
    }

    #[tokio::test]
    async fn deferred_journal_rejects_append_before_materialization() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source.jsonl");
        let mut journal = JsonlJournal::deferred(&path).unwrap();
        let state = SessionState::new();
        let (_id, batch) = state
            .prepare_append_message(Message::User(UserMessage::text("early", 1)))
            .unwrap();

        assert!(!journal.is_materialized());
        assert_eq!(journal.modified_at_ms().await.unwrap(), None);
        assert!(matches!(
            journal.append(batch.mutations()).await,
            Err(HistoryError::Storage(message)) if message.contains("unmaterialized")
        ));
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn writes_exact_v4_shape_and_replays_shared_sequence() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut opened = create_jsonl_journal(&path, header(), &[]).await.unwrap();
        let mut state = SessionState::from_loaded(&opened.loaded).unwrap();
        let id = append_message_write_ahead(
            opened.journal.as_mut(),
            &mut state,
            Message::User(UserMessage::text("hello", 1)),
        )
        .await
        .unwrap();
        let label_batch = state
            .prepare_set_label(&id, Some("first".to_string()))
            .unwrap();
        opened
            .journal
            .append(label_batch.mutations())
            .await
            .unwrap();
        state.apply(label_batch);

        let lines = std::fs::read_to_string(&path).unwrap();
        let values = lines
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(values[0]["kind"], "header");
        assert_eq!(values[0]["version"], 4);
        assert_eq!(values[1]["kind"], "entry");
        assert_eq!(values[1]["seq"], 1);
        assert_eq!(values[1]["type"], "message");
        assert_eq!(values[1]["message"]["timestamp"], 1);
        assert_eq!(values[2]["kind"], "fact");
        assert_eq!(values[2]["seq"], 2);

        let reopened = open_jsonl_journal(&path).await.unwrap();
        let document = SessionState::from_loaded(&reopened.loaded)
            .unwrap()
            .document(&reopened.loaded.header);
        assert_eq!(document.stats.message_count, 1);
        assert_eq!(document.labels.get(&id).map(String::as_str), Some("first"));
    }

    #[tokio::test]
    async fn repairs_only_a_syntactically_torn_final_append() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut opened = create_jsonl_journal(&path, header(), &[]).await.unwrap();
        let mut state = SessionState::from_loaded(&opened.loaded).unwrap();
        append_message_write_ahead(
            opened.journal.as_mut(),
            &mut state,
            Message::User(UserMessage::text("before", 1)),
        )
        .await
        .unwrap();
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"{\"kind\":\"entry\"")
            .unwrap();

        let mut reopened = open_jsonl_journal(&path).await.unwrap();
        let mut reopened_state = SessionState::from_loaded(&reopened.loaded).unwrap();
        assert_eq!(
            reopened_state
                .document(&reopened.loaded.header)
                .messages()
                .len(),
            1
        );
        append_message_write_ahead(
            reopened.journal.as_mut(),
            &mut reopened_state,
            Message::User(UserMessage::text("after", 2)),
        )
        .await
        .unwrap();
        assert_eq!(
            reopened_state
                .document(&reopened.loaded.header)
                .messages()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn read_ignores_a_torn_tail_without_repairing_the_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut opened = create_jsonl_journal(&path, header(), &[]).await.unwrap();
        let mut state = SessionState::from_loaded(&opened.loaded).unwrap();
        append_message_write_ahead(
            opened.journal.as_mut(),
            &mut state,
            Message::User(UserMessage::text("before", 1)),
        )
        .await
        .unwrap();
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"{\"kind\":\"entry\"")
            .unwrap();
        let before = std::fs::read(&path).unwrap();

        let document = read_jsonl(&path).unwrap();

        assert_eq!(document.messages().len(), 1);
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[tokio::test]
    async fn preserves_agent_message_wire_extensions_across_jsonl_replay() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut opened = create_jsonl_journal(&path, header(), &[]).await.unwrap();
        let mut state = SessionState::from_loaded(&opened.loaded).unwrap();
        let wire = serde_json::json!({
            "role": "user",
            "content": [{
                "type": "text",
                "text": "compact input",
                "futureNested": {"keep": true}
            }],
            "timestamp": 9,
            "futureField": {"keep": true}
        });
        append_message_write_ahead(
            opened.journal.as_mut(),
            &mut state,
            AgentMessage::custom(raw_json(wire.clone())).unwrap(),
        )
        .await
        .unwrap();

        let reopened = open_jsonl_journal(&path).await.unwrap();
        let document = SessionState::from_loaded(&reopened.loaded)
            .unwrap()
            .document(&reopened.loaded.header);
        assert_eq!(serde_json::to_value(&document.messages()[0]).unwrap(), wire);
    }

    #[tokio::test]
    async fn parallel_replay_preserves_order_and_torn_tail_repair() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("large-session.jsonl");
        let mut opened = create_jsonl_journal(&path, header(), &[]).await.unwrap();
        let mut state = SessionState::from_loaded(&opened.loaded).unwrap();
        let payload = "x".repeat(512);
        let (_ids, batch) = state
            .prepare_append_batch((0..2_048).map(|index| {
                SessionEntry::message(
                    AgentMessage::from_message(Message::User(UserMessage::text(
                        format!("{index}:{payload}"),
                        index,
                    )))
                    .unwrap(),
                )
            }))
            .unwrap();
        opened.journal.append(batch.mutations()).await.unwrap();
        state.apply(batch);
        drop(opened);

        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(br#"{"kind":"entry"#)
            .unwrap();

        let reopened = open_jsonl_journal(&path).await.unwrap();
        let reopened_state = SessionState::from_loaded(&reopened.loaded).unwrap();
        let entries = reopened_state.branch_entries().unwrap();
        assert_eq!(entries.len(), 2_048);
        assert!(std::fs::read(&path).unwrap().ends_with(b"\n"));
    }

    #[tokio::test]
    async fn queries_and_persisted_lane_moves_follow_v4_rules() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut opened = create_jsonl_journal(&path, header(), &[]).await.unwrap();
        let mut state = SessionState::from_loaded(&opened.loaded).unwrap();
        let first = append_message_write_ahead(
            opened.journal.as_mut(),
            &mut state,
            Message::User(UserMessage::text("first", 1)),
        )
        .await
        .unwrap();
        append_message_write_ahead(
            opened.journal.as_mut(),
            &mut state,
            Message::User(UserMessage::text("abandoned", 2)),
        )
        .await
        .unwrap();
        let move_batch = state.prepare_move_lane(MAIN_LANE, Some(&first)).unwrap();
        opened.journal.append(move_batch.mutations()).await.unwrap();
        state.apply(move_batch);
        append_message_write_ahead(
            opened.journal.as_mut(),
            &mut state,
            Message::User(UserMessage::text("replacement", 3)),
        )
        .await
        .unwrap();

        let branch = state
            .find_entries_on_branch(&BranchQuery {
                entries: EntryQuery {
                    entry_type: Some(SessionEntryType::Message),
                    order: EntryOrder::OldestFirst,
                    ..EntryQuery::default()
                },
                ..BranchQuery::default()
            })
            .unwrap();
        assert_eq!(branch.len(), 2);
        let reopened = open_jsonl_journal(&path).await.unwrap();
        let reopened_doc = SessionState::from_loaded(&reopened.loaded)
            .unwrap()
            .document(&reopened.loaded.header);
        assert_eq!(reopened_doc.context().unwrap().messages.len(), 2);
    }

    #[tokio::test]
    async fn jsonl_metadata_reads_header_without_decoding_mutations() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("meta.jsonl");
        let mut hdr = header();
        hdr.id = "meta-session".to_string();
        hdr.parent_session_id = Some("parent-meta".to_string());
        let _opened = create_jsonl_journal(&path, hdr, &[]).await.unwrap();
        // Append corrupt second line to prove jsonl_metadata only reads the header line.
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"not-valid-json\n")
            .unwrap();

        let meta = jsonl_metadata(&path).unwrap();
        assert_eq!(meta.id, "meta-session");
        assert_eq!(meta.cwd, Some(PathBuf::from("/project")));
        assert_eq!(meta.path, path);
        assert_eq!(meta.source_format, SESSION_SCHEMA_VERSION);
        assert_eq!(meta.parent_session_id.as_deref(), Some("parent-meta"));
        assert!(meta.modified_at > 0.0);
    }
}
