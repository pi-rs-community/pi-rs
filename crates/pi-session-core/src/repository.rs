//! Async [`SessionRepository`] abstraction and zero-disk [`InMemorySessionRepository`].

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::{
    CommitDurability, HistoryError, LoadedSessionJournal, OpenedJournal, PreparedFork,
    SESSION_SCHEMA_VERSION, SessionDocument, SessionHeader, SessionJournal, SessionLocation,
    SessionMutation, SessionState, SessionSummary, StagedJournal, now_ms, validate_header,
};

/// Async high-level persistence repository for discovering, allocating, opening,
/// forking, importing, isolating, and deleting sessions across arbitrary storage
/// engines (e.g. JSONL directories, SQLite, Postgres, S3, or memory).
#[async_trait]
pub trait SessionRepository: Send + Sync {
    /// Lists persisted top-level sessions known to this repository (newest first when available).
    async fn list(&self) -> Result<Vec<SessionSummary>, HistoryError>;

    /// Looks up a single persisted session summary by exact `session_id`.
    /// Repositories with direct ID lookup (such as JSONL filename suffix resolution)
    /// override this to avoid scanning every stored session on disk.
    async fn find_by_id(&self, session_id: &str) -> Result<Option<SessionSummary>, HistoryError> {
        Ok(self
            .list()
            .await?
            .into_iter()
            .find(|summary| summary.id == session_id))
    }

    /// Allocates a new (deferred, unmaterialized) [`SessionJournal`] for `header`.
    async fn create(&self, header: &SessionHeader)
    -> Result<Box<dyn SessionJournal>, HistoryError>;

    /// Opens an existing persisted session identified by its storage key or session ID.
    async fn open(&self, locator: &str) -> Result<OpenedJournal, HistoryError>;

    /// Reads an existing session document without modifying storage.
    async fn read_document(&self, locator: &str) -> Result<SessionDocument, HistoryError> {
        let opened = self.open(locator).await?;
        let (header, state) = opened.into_state()?;
        Ok(state.document(&header))
    }

    /// Persists a staged fork destination initialized from a [`PreparedFork`].
    /// Dropping the returned [`StagedJournal`] before [`StagedJournal::commit`]
    /// rolls back the staged destination.
    async fn fork(&self, fork: PreparedFork) -> Result<StagedJournal, HistoryError>;

    /// Allocates a deferred [`SessionJournal`] for an isolated child session scoped
    /// to `parent`'s namespace.
    async fn create_child(
        &self,
        parent: &SessionLocation,
        header: &SessionHeader,
    ) -> Result<Box<dyn SessionJournal>, HistoryError>;

    /// Validates that `locator` belongs to `parent`'s isolated-child namespace and
    /// opens the persisted child session.
    async fn open_child(
        &self,
        parent: &SessionLocation,
        locator: &str,
    ) -> Result<OpenedJournal, HistoryError>;

    /// Validates that `locator` belongs to `parent`'s isolated-child namespace and
    /// returns its canonical storage key.
    async fn validate_child_locator(
        &self,
        parent: &SessionLocation,
        locator: &str,
    ) -> Result<String, HistoryError>;

    /// Stages an import of an external session source into this repository.
    async fn import(&self, _source: &str) -> Result<StagedJournal, HistoryError> {
        Err(HistoryError::Storage(
            "session import is not supported by this repository".into(),
        ))
    }

    /// Normalizes a locator string (such as a bare ID or relative file path)
    /// into the canonical storage key reported by [`SessionLocation::storage_key`].
    fn normalize_locator(&self, locator: &str) -> String {
        locator.to_string()
    }

    /// Deletes a persisted session by its storage key or session ID.
    /// Returns `Ok(true)` if an existing session was removed.
    async fn delete(&self, locator: &str) -> Result<bool, HistoryError>;
}

#[derive(Clone)]
struct InMemorySessionRecord {
    storage_key: String,
    header: SessionHeader,
    mutations: Vec<SessionMutation>,
    modified_at_ms: f64,
    isolated_parent_key: Option<String>,
}

#[derive(Default)]
struct InMemoryRepoInner {
    sessions: HashMap<String, InMemorySessionRecord>,
}

/// Complete, zero-disk [`SessionRepository`] storing typed v4 mutations in memory.
///
/// Serves both as a fast programmatic/embedded repository and as the canonical
/// reference implementation for structured database backends (SQLite, Postgres, etc.).
#[derive(Clone, Default)]
pub struct InMemorySessionRepository {
    inner: Arc<Mutex<InMemoryRepoInner>>,
}

impl std::fmt::Debug for InMemorySessionRepository {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .sessions
            .len();
        formatter
            .debug_struct("InMemorySessionRepository")
            .field("sessions", &count)
            .finish()
    }
}

impl InMemorySessionRepository {
    pub fn new() -> Self {
        Self::default()
    }

    /// Canonical storage key for a top-level session ID inside this repository.
    pub fn storage_key_for(session_id: &str) -> String {
        format!("memory://{session_id}")
    }

    /// Canonical storage key for an isolated child session under `parent_key`.
    pub fn isolated_storage_key(parent_key: &str, child_session_id: &str) -> String {
        format!("{parent_key}/isolated/{child_session_id}")
    }

    /// Normalizes a caller-provided locator (either `"memory://..."` or bare ID)
    /// into its canonical storage key.
    pub fn normalize_locator(locator: &str) -> String {
        if locator.starts_with("memory://") {
            locator.to_string()
        } else {
            Self::storage_key_for(locator)
        }
    }

    fn parent_memory_key(parent: &SessionLocation) -> Result<&str, HistoryError> {
        match parent {
            SessionLocation::Memory { key } if !key.is_empty() => Ok(key.as_str()),
            SessionLocation::Ephemeral => Err(HistoryError::Storage(
                "ephemeral session has no persistent isolated child namespace".to_string(),
            )),
            _ => Err(HistoryError::Storage(
                "in-memory repository requires a memory parent session location".to_string(),
            )),
        }
    }

    fn open_key(&self, key: String) -> Result<OpenedJournal, HistoryError> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(record) = guard.sessions.get(&key) else {
            return Err(HistoryError::NotFound(key));
        };
        let loaded = LoadedSessionJournal {
            header: record.header.clone(),
            mutations: record.mutations.clone(),
            modified_at_ms: Some(record.modified_at_ms),
        };
        let isolated_parent_key = record.isolated_parent_key.clone();
        drop(guard);

        let journal =
            InMemoryJournal::materialized(Arc::clone(&self.inner), key, isolated_parent_key);
        Ok(OpenedJournal::from_loaded(loaded, Box::new(journal)))
    }
}

#[async_trait]
impl SessionRepository for InMemorySessionRepository {
    async fn list(&self) -> Result<Vec<SessionSummary>, HistoryError> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut summaries = guard
            .sessions
            .values()
            .filter(|record| record.isolated_parent_key.is_none())
            .map(|record| {
                let (title, first_user_message, message_count) =
                    crate::summarize_session_mutations(&record.mutations);
                let size_bytes = crate::encode_session_jsonl(&record.header, &record.mutations)
                    .map_or(0, |encoded| encoded.len() as u64);
                SessionSummary {
                    id: record.header.id.clone(),
                    created_at: record.header.created_at,
                    modified_at: record.modified_at_ms,
                    source_format: SESSION_SCHEMA_VERSION,
                    storage_key: Some(record.storage_key.clone()),
                    session_file: None,
                    parent_session_id: record.header.parent_session_id.clone(),
                    metadata: record.header.metadata.clone(),
                    wire_fields: record.header.extra.clone(),
                    title,
                    first_user_message,
                    message_count,
                    size_bytes,
                    summary_projected: true,
                }
            })
            .collect::<Vec<_>>();
        summaries.sort_by(|left, right| {
            right
                .modified_at
                .total_cmp(&left.modified_at)
                .then_with(|| left.id.cmp(&right.id))
        });
        Ok(summaries)
    }

    async fn create(
        &self,
        header: &SessionHeader,
    ) -> Result<Box<dyn SessionJournal>, HistoryError> {
        validate_header(header)?;
        let key = Self::storage_key_for(&header.id);
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.sessions.contains_key(&key) {
            return Err(HistoryError::AlreadyExists(key));
        }
        drop(guard);
        Ok(Box::new(InMemoryJournal::deferred(
            Arc::clone(&self.inner),
            key,
            None,
        )))
    }

    async fn open(&self, locator: &str) -> Result<OpenedJournal, HistoryError> {
        let key = Self::normalize_locator(locator);
        self.open_key(key)
    }

    async fn read_document(&self, locator: &str) -> Result<SessionDocument, HistoryError> {
        let key = Self::normalize_locator(locator);
        let loaded = {
            let guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(record) = guard.sessions.get(&key) else {
                return Err(HistoryError::NotFound(key));
            };
            LoadedSessionJournal {
                header: record.header.clone(),
                mutations: record.mutations.clone(),
                modified_at_ms: Some(record.modified_at_ms),
            }
        };
        let state = SessionState::from_loaded(&loaded)?;
        Ok(state.document(&loaded.header))
    }

    async fn fork(&self, fork: PreparedFork) -> Result<StagedJournal, HistoryError> {
        validate_header(fork.header())?;
        let target_key = Self::storage_key_for(&fork.header().id);
        let modified_at_ms = now_ms() as f64;
        {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.sessions.contains_key(&target_key) {
                return Err(HistoryError::AlreadyExists(target_key));
            }
            guard.sessions.insert(
                target_key.clone(),
                InMemorySessionRecord {
                    storage_key: target_key.clone(),
                    header: fork.header().clone(),
                    mutations: fork.mutations().to_vec(),
                    modified_at_ms,
                    isolated_parent_key: None,
                },
            );
        }

        let journal = Box::new(InMemoryJournal::materialized(
            Arc::clone(&self.inner),
            target_key.clone(),
            None,
        ));
        let rollback_inner = Arc::clone(&self.inner);
        let rollback_key = target_key;
        Ok(StagedJournal::from_prepared_fork(
            fork,
            Some(modified_at_ms),
            journal,
            move || {
                let mut guard = rollback_inner
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.sessions.remove(&rollback_key);
            },
        ))
    }

    async fn create_child(
        &self,
        parent: &SessionLocation,
        header: &SessionHeader,
    ) -> Result<Box<dyn SessionJournal>, HistoryError> {
        validate_header(header)?;
        let parent_key = Self::parent_memory_key(parent)?.to_string();
        let child_key = Self::isolated_storage_key(&parent_key, &header.id);
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.sessions.contains_key(&child_key) {
            return Err(HistoryError::AlreadyExists(child_key));
        }
        drop(guard);
        Ok(Box::new(InMemoryJournal::deferred(
            Arc::clone(&self.inner),
            child_key,
            Some(parent_key),
        )))
    }

    async fn open_child(
        &self,
        parent: &SessionLocation,
        locator: &str,
    ) -> Result<OpenedJournal, HistoryError> {
        let key = self.validate_child_locator(parent, locator).await?;
        self.open_key(key)
    }

    async fn validate_child_locator(
        &self,
        parent: &SessionLocation,
        locator: &str,
    ) -> Result<String, HistoryError> {
        let parent_key = Self::parent_memory_key(parent)?;
        let expected_prefix = format!("{parent_key}/isolated/");
        let normalized = if locator.starts_with(&expected_prefix) {
            locator.to_string()
        } else if !locator.contains('/') && !locator.starts_with("memory://") {
            format!("{expected_prefix}{locator}")
        } else {
            return Err(HistoryError::Storage(format!(
                "restored child locator must be directly inside {expected_prefix}"
            )));
        };
        let suffix = normalized
            .strip_prefix(&expected_prefix)
            .expect("prefix checked above");
        if suffix.is_empty() || suffix.contains('/') {
            return Err(HistoryError::Storage(format!(
                "restored child locator must be directly inside {expected_prefix}"
            )));
        }
        Ok(normalized)
    }

    fn normalize_locator(&self, locator: &str) -> String {
        Self::normalize_locator(locator)
    }

    async fn delete(&self, locator: &str) -> Result<bool, HistoryError> {
        let key = Self::normalize_locator(locator);
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard.sessions.remove(&key).is_some())
    }
}

struct InMemoryJournal {
    repo: Arc<Mutex<InMemoryRepoInner>>,
    location: SessionLocation,
    storage_key: String,
    isolated_parent_key: Option<String>,
    materialized: bool,
}

impl InMemoryJournal {
    fn deferred(
        repo: Arc<Mutex<InMemoryRepoInner>>,
        storage_key: String,
        isolated_parent_key: Option<String>,
    ) -> Self {
        let location = SessionLocation::Memory {
            key: storage_key.clone(),
        };
        Self {
            repo,
            location,
            storage_key,
            isolated_parent_key,
            materialized: false,
        }
    }

    fn materialized(
        repo: Arc<Mutex<InMemoryRepoInner>>,
        storage_key: String,
        isolated_parent_key: Option<String>,
    ) -> Self {
        let location = SessionLocation::Memory {
            key: storage_key.clone(),
        };
        Self {
            repo,
            location,
            storage_key,
            isolated_parent_key,
            materialized: true,
        }
    }
}

#[async_trait]
impl SessionJournal for InMemoryJournal {
    fn location(&self) -> &SessionLocation {
        &self.location
    }

    fn is_materialized(&self) -> bool {
        self.materialized
    }

    async fn modified_at_ms(&self) -> Result<Option<f64>, HistoryError> {
        if !self.materialized {
            return Ok(None);
        }
        let guard = self
            .repo
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard
            .sessions
            .get(&self.storage_key)
            .map(|record| record.modified_at_ms))
    }

    async fn materialize(
        &mut self,
        header: &SessionHeader,
        backlog: &[SessionMutation],
    ) -> Result<bool, HistoryError> {
        if self.materialized {
            return Ok(false);
        }
        validate_header(header)?;
        let mut guard = self
            .repo
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.sessions.contains_key(&self.storage_key) {
            return Err(HistoryError::AlreadyExists(self.storage_key.clone()));
        }
        guard.sessions.insert(
            self.storage_key.clone(),
            InMemorySessionRecord {
                storage_key: self.storage_key.clone(),
                header: header.clone(),
                mutations: backlog.to_vec(),
                modified_at_ms: now_ms() as f64,
                isolated_parent_key: self.isolated_parent_key.clone(),
            },
        );
        self.materialized = true;
        Ok(true)
    }

    async fn append(
        &mut self,
        batch: &[SessionMutation],
        _durability: CommitDurability,
    ) -> Result<(), HistoryError> {
        if !self.materialized {
            return Err(HistoryError::Storage(format!(
                "session journal {} is not materialized",
                self.storage_key
            )));
        }
        if batch.is_empty() {
            return Ok(());
        }
        let mut guard = self
            .repo
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(record) = guard.sessions.get_mut(&self.storage_key) else {
            return Err(HistoryError::NotFound(self.storage_key.clone()));
        };
        record.mutations.extend(batch.iter().cloned());
        record.modified_at_ms = now_ms() as f64;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use pi_core::{Message, UserMessage};

    use super::*;
    use crate::{
        AgentMessage, ForkOptions, ForkPosition, HeaderKind, LaneRecordEntry, MAIN_LANE,
        NewLaneRecord, SessionEntry, SessionUsage, UsageAttribution, UsageRecord,
    };

    fn message_entry(message: Message) -> SessionEntry {
        SessionEntry::message(AgentMessage::from_message(message).unwrap())
    }

    #[test]
    fn in_memory_repository_create_open_fork_child_delete() {
        crate::block_on(async {
            let repo = InMemorySessionRepository::new();
            let header = SessionHeader::new("sess-async");

            let mut journal = repo.create(&header).await.unwrap();
            assert!(!journal.is_materialized());
            assert_eq!(
                journal.location(),
                &SessionLocation::Memory {
                    key: "memory://sess-async".to_string(),
                }
            );
            assert!(repo.list().await.unwrap().is_empty());

            let mut state = SessionState::new();
            let (first_id, batch) = state
                .prepare_append_message(Message::user(UserMessage::text("hello", 1)))
                .unwrap();
            assert!(batch.contains_conversation());
            assert!(
                journal
                    .materialize(&header, batch.mutations())
                    .await
                    .unwrap()
            );
            assert!(!journal.materialize(&header, &[]).await.unwrap());
            state.apply(batch);
            assert!(journal.is_materialized());
            assert_eq!(repo.list().await.unwrap().len(), 1);

            let (_second_id, batch2) = state
                .prepare_append_message(Message::user(UserMessage::text("world", 2)))
                .unwrap();
            journal
                .append(batch2.mutations(), CommitDurability::Durable)
                .await
                .unwrap();
            state.apply(batch2);

            let opened = repo.open("sess-async").await.unwrap();
            let (_, reopened_state) = opened.into_state().unwrap();
            assert_eq!(reopened_state.sequence(), 2);
            assert_eq!(
                repo.read_document("sess-async")
                    .await
                    .unwrap()
                    .messages()
                    .len(),
                2
            );

            // Fork: dropped staged journal rolls back; committed fork persists.
            let fork_options = ForkOptions::Branch {
                entry_id: Some(first_id.clone()),
                position: Some(ForkPosition::At),
            };
            let aborted_prepared = state
                .prepare_fork(&header, SessionHeader::new("fork-drop"), &fork_options)
                .unwrap();
            let aborted_fork = repo.fork(aborted_prepared).await.unwrap();
            assert!(repo.open("fork-drop").await.is_ok());
            drop(aborted_fork);
            assert!(repo.open("fork-drop").await.is_err());

            let keep_prepared = state
                .prepare_fork(&header, SessionHeader::new("fork-keep"), &fork_options)
                .unwrap();
            let expected_fork_seq = keep_prepared.state().sequence();
            let committed_fork = repo.fork(keep_prepared).await.unwrap().commit();
            assert!(committed_fork.is_prevalidated());
            assert_eq!(
                committed_fork.into_state().unwrap().1.sequence(),
                expected_fork_seq
            );
            assert!(repo.open("fork-keep").await.is_ok());

            // Child lifecycle: create_child, materialize, validate_child_locator, open_child.
            let parent_loc = journal.location().clone();
            let child_header = SessionHeader::new("child-async");
            let mut child_journal = repo.create_child(&parent_loc, &child_header).await.unwrap();
            assert!(!child_journal.is_materialized());
            let mut child_state = SessionState::new();
            let (_child_msg, child_batch) = child_state
                .prepare_append_message(Message::user(UserMessage::text("subtask", 3)))
                .unwrap();
            assert!(
                child_journal
                    .materialize(&child_header, child_batch.mutations())
                    .await
                    .unwrap()
            );
            child_state.apply(child_batch);

            // Top-level list excludes isolated children.
            assert_eq!(repo.list().await.unwrap().len(), 2);

            let child_key = repo
                .validate_child_locator(&parent_loc, "child-async")
                .await
                .unwrap();
            assert_eq!(child_key, "memory://sess-async/isolated/child-async");
            let opened_child = repo.open_child(&parent_loc, &child_key).await.unwrap();
            assert_eq!(opened_child.into_state().unwrap().1.sequence(), 1);
            assert!(
                repo.open_child(&parent_loc, "memory://other/isolated/child-async")
                    .await
                    .is_err()
            );

            // Delete removes from repository.
            assert!(repo.delete("fork-keep").await.unwrap());
            assert!(!repo.delete("fork-keep").await.unwrap());
            assert_eq!(repo.list().await.unwrap().len(), 1);
        });
    }

    #[test]
    fn in_memory_repository_supports_full_deferred_reopen_fork_and_isolated_lifecycle() {
        crate::block_on(async {
            let repo = InMemorySessionRepository::new();
            let header = SessionHeader::new("sess-1");
            let mut journal = repo.create(&header).await.unwrap();
            assert_eq!(journal.location().storage_key(), Some("memory://sess-1"));
            assert!(journal.location().file_path().is_none());
            assert!(journal.location().is_persistent());
            assert!(!journal.is_materialized());
            assert_eq!(journal.modified_at_ms().await.unwrap(), None);

            // Pre-materialization mutations live in SessionState; append before materialize errors.
            let mut state = SessionState::new();
            let (first_id, b1) = state
                .prepare_append_message(Message::user(UserMessage::text("hello", 1)))
                .unwrap();
            assert!(
                journal
                    .append(b1.mutations(), CommitDurability::Durable)
                    .await
                    .is_err()
            );
            state.apply(b1);
            let b2 = state
                .prepare_set_label(&first_id, Some("greeting".to_string()))
                .unwrap();
            state.apply(b2);

            // Still deferred until materialized.
            assert!(repo.list().await.unwrap().is_empty());

            // Materialize with accumulated backlog once; second call is a no-op.
            let backlog = state.mutations();
            assert!(journal.materialize(&header, &backlog).await.unwrap());
            assert!(!journal.materialize(&header, &[]).await.unwrap());
            assert!(journal.modified_at_ms().await.unwrap().is_some());
            assert_eq!(repo.list().await.unwrap().len(), 1);

            // Append after materialization and reopen via SessionRepository::open.
            let (_second_id, b3) = state
                .prepare_append_message(Message::user(UserMessage::text("follow-up", 2)))
                .unwrap();
            journal
                .append(b3.mutations(), CommitDurability::Durable)
                .await
                .unwrap();
            state.apply(b3);

            let reopened = repo.open("sess-1").await.unwrap();
            let (reopened_header, reopened_state) = reopened.into_state().unwrap();
            assert_eq!(
                reopened_state.document(&reopened_header).messages().len(),
                2
            );
            assert_eq!(reopened_state.label(&first_id).as_deref(), Some("greeting"));

            // Staged fork rolled back removes the forked entry cleanly.
            let prepared_aborted = state
                .prepare_fork(
                    &header,
                    SessionHeader::new("fork-aborted"),
                    &ForkOptions::Branch {
                        entry_id: Some(first_id.clone()),
                        position: Some(ForkPosition::At),
                    },
                )
                .unwrap();
            let staged_aborted = repo.fork(prepared_aborted).await.unwrap();
            assert_eq!(staged_aborted.document().unwrap().messages().len(), 1);
            assert!(repo.open("fork-aborted").await.is_ok());
            drop(staged_aborted);
            assert!(repo.open("fork-aborted").await.is_err());

            // Committed fork persists and accepts further mutations independently.
            let prepared_committed = state
                .prepare_fork(
                    &header,
                    SessionHeader::new("fork-committed"),
                    &ForkOptions::Branch {
                        entry_id: Some(first_id.clone()),
                        position: Some(ForkPosition::At),
                    },
                )
                .unwrap();
            let committed_fork = repo.fork(prepared_committed).await.unwrap().commit();
            let (_fork_header, mut fork_state, _, mut fork_journal) =
                committed_fork.into_state_and_journal().unwrap();
            let (_branched_id, branched_batch) = fork_state
                .prepare_append_message(Message::user(UserMessage::text("branched", 3)))
                .unwrap();
            fork_journal
                .append(branched_batch.mutations(), CommitDurability::Durable)
                .await
                .unwrap();
            fork_state.apply(branched_batch);
            assert_eq!(
                repo.read_document("fork-committed")
                    .await
                    .unwrap()
                    .messages()
                    .len(),
                2
            );

            // Isolated child namespace & restore.
            let parent_location = journal.location().clone();
            let child_header = SessionHeader::new("child-1");
            let mut child_journal = repo
                .create_child(&parent_location, &child_header)
                .await
                .unwrap();
            let child_key = child_journal.location().storage_key().unwrap().to_string();
            let mut child_state = SessionState::new();
            let (_sub_id, sub_batch) = child_state
                .prepare_append_message(Message::user(UserMessage::text("subagent task", 4)))
                .unwrap();
            child_journal
                .materialize(&child_header, sub_batch.mutations())
                .await
                .unwrap();
            child_state.apply(sub_batch);

            // Isolated children are excluded from top-level list().
            assert_eq!(repo.list().await.unwrap().len(), 2);
            let restored_child = repo.open_child(&parent_location, &child_key).await.unwrap();
            let (child_header, child_state) = restored_child.into_state().unwrap();
            assert_eq!(child_state.document(&child_header).messages().len(), 1);
            assert!(
                repo.open_child(&parent_location, "memory://other/isolated/child-1")
                    .await
                    .is_err()
            );

            // Default import returns unsupported storage error.
            assert!(matches!(
                repo.import("memory://sess-1").await,
                Err(HistoryError::Storage(_))
            ));

            // Delete removes from repository.
            assert!(repo.delete("fork-committed").await.unwrap());
            assert!(!repo.delete("fork-committed").await.unwrap());
            assert_eq!(repo.list().await.unwrap().len(), 1);
        });
    }

    #[test]
    fn shared_document_matches_owned_document_and_jsonl_roundtrip() {
        fn assert_same(actual: &SessionDocument, expected: &SessionDocument) {
            assert_eq!(actual.header, expected.header);
            assert_eq!(actual.entries, expected.entries);
            assert_eq!(actual.records, expected.records);
            assert_eq!(actual.lanes, expected.lanes);
            assert_eq!(actual.log, expected.log);
            assert_eq!(actual.name, expected.name);
            assert_eq!(actual.labels, expected.labels);
            assert_eq!(actual.stats, expected.stats);
        }

        fn make_header() -> SessionHeader {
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

        crate::block_on(async {
            for retain_snapshots in [false, true] {
                let repo = InMemorySessionRepository::new();
                let hdr = make_header();
                let mut journal = repo.create(&hdr).await.unwrap();
                let mut state = SessionState::new();
                let mut retained = Vec::new();
                let mut check = |state: &mut SessionState| {
                    let actual = state.shared_document(&hdr);
                    let expected = state.document(&hdr);
                    assert_same(&actual, &expected);
                    if retain_snapshots {
                        retained.push((actual, expected));
                    }
                };

                check(&mut state);
                let (root, b) = state
                    .prepare_append_message(Message::user(UserMessage::text("root", 1)))
                    .unwrap();
                state.apply(b);
                check(&mut state);

                let (_ids, b) = state
                    .prepare_append_batch([
                        message_entry(Message::user(UserMessage::text("second", 2))),
                        message_entry(Message::user(UserMessage::text("third", 3))),
                    ])
                    .unwrap();
                state.apply(b);
                let (_id, b) = state
                    .prepare_append_custom_entry(
                        "checkpoint",
                        Some(crate::test_raw_json(serde_json::json!({"version": 1}))),
                    )
                    .unwrap();
                state.apply(b);
                check(&mut state);

                let b = state.prepare_create_lane("worker", Some(&root)).unwrap();
                state.apply(b);
                check(&mut state);

                let (_id, b) = state
                    .prepare_append_entry(
                        message_entry(Message::user(UserMessage::text("worker", 4))),
                        "worker",
                    )
                    .unwrap();
                state.apply(b);
                check(&mut state);

                let b = state.prepare_branch(Some(&root)).unwrap();
                state.apply(b);
                check(&mut state);

                let b = state
                    .prepare_set_name(Some("first name".to_string()))
                    .unwrap();
                state.apply(b);
                check(&mut state);

                let b = state
                    .prepare_set_label(&root, Some("first label".to_string()))
                    .unwrap();
                state.apply(b);
                check(&mut state);

                let (_rec, b) = state
                    .prepare_append_lane_record(NewLaneRecord {
                        id: "usage".to_string(),
                        lane: MAIN_LANE.to_string(),
                        record: Arc::new(LaneRecordEntry::Usage(UsageRecord {
                            usage: SessionUsage {
                                input: 10,
                                output: 5,
                                cache_read: 2,
                                cache_write: 3,
                                total_tokens: 20,
                                cost: pi_core::UsageCost {
                                    total: 0.5,
                                    ..pi_core::UsageCost::default()
                                },
                                ..SessionUsage::default()
                            },
                            attribution: UsageAttribution::Adjustment {
                                run_id: None,
                                entry_id: None,
                                details: None,
                            },
                        })),
                    })
                    .unwrap();
                state.apply(b);
                check(&mut state);

                let b = state.prepare_set_name(Some("renamed".to_string())).unwrap();
                state.apply(b);
                let b = state
                    .prepare_set_label(&root, Some("relabeled".to_string()))
                    .unwrap();
                state.apply(b);
                check(&mut state);

                let b = state.prepare_set_name(None).unwrap();
                state.apply(b);
                let b = state.prepare_set_label(&root, None).unwrap();
                state.apply(b);
                let b = state.prepare_move_lane("worker", None).unwrap();
                state.apply(b);
                check(&mut state);

                for (snapshot, expected) in retained {
                    assert_same(&snapshot, &expected);
                }
                let current = state.shared_document(&hdr);
                assert!(state.prepare_branch(Some("missing")).is_err());
                assert!(Arc::ptr_eq(&current, &state.shared_document(&hdr)));

                let backlog = state.mutations();
                journal.materialize(&hdr, &backlog).await.unwrap();
                let reopened = repo.read_document("session").await.unwrap();
                assert_same(&current, &reopened);

                let jsonl = state.encode_jsonl(&hdr).unwrap();
                let decoded = crate::decode_jsonl_bytes(Arc::from(jsonl.into_bytes())).unwrap();
                assert_same(&current, &decoded.into_document());
            }
        });
    }
}
