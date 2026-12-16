//! Acquisition options for managed sessions.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::Serialize;
use serde_json::value::RawValue;

pub use crate::runtime::SessionPersistenceConfig;

use crate::{
    HistoryError, OpenedJournal, SessionGenerationOverlay, SessionHeader, SessionJournal,
    SessionStore,
};

/// Conversion into a session storage locator string (such as a file path,
/// `"sqlite://sessions/1"`, or `"memory://session-1"`).
pub trait IntoSessionLocator {
    fn into_session_locator(self) -> String;
}

impl IntoSessionLocator for String {
    fn into_session_locator(self) -> String {
        self
    }
}

impl IntoSessionLocator for &str {
    fn into_session_locator(self) -> String {
        self.to_string()
    }
}

impl IntoSessionLocator for &String {
    fn into_session_locator(self) -> String {
        self.clone()
    }
}

impl IntoSessionLocator for PathBuf {
    fn into_session_locator(self) -> String {
        self.to_string_lossy().into_owned()
    }
}

impl IntoSessionLocator for &Path {
    fn into_session_locator(self) -> String {
        self.to_string_lossy().into_owned()
    }
}

impl IntoSessionLocator for &PathBuf {
    fn into_session_locator(self) -> String {
        self.to_string_lossy().into_owned()
    }
}

/// Configuration for creating or explicitly replacing a managed session.
#[derive(Debug)]
pub struct CreateSessionOptions {
    pub persistence: SessionPersistenceConfig,
    pub session_id: Option<String>,
    pub parent_locator: Option<String>,
    pub parent_session_id: Option<String>,
    pub parent_reference: Option<String>,
    pub metadata: Option<serde_json::Map<String, serde_json::Value>>,
    /// Preserved top-level wire extension fields written into [`SessionHeader::extra`].
    pub wire_fields: BTreeMap<String, Arc<RawValue>>,
    /// Transient factories rebuilt on every generation of the returned handle.
    pub generation_overlay: SessionGenerationOverlay,
}

impl Default for CreateSessionOptions {
    fn default() -> Self {
        Self::ephemeral()
    }
}

impl CreateSessionOptions {
    /// Creates a pure ephemeral session with no external persistence or disk I/O.
    pub fn ephemeral() -> Self {
        Self {
            persistence: SessionPersistenceConfig::Ephemeral,
            session_id: None,
            parent_locator: None,
            parent_session_id: None,
            parent_reference: None,
            metadata: None,
            wire_fields: BTreeMap::new(),
            generation_overlay: SessionGenerationOverlay::default(),
        }
    }

    /// Creates a persistent session allocated through the owning manager's [`crate::SessionRepository`].
    pub fn repository() -> Self {
        Self {
            persistence: SessionPersistenceConfig::Repository,
            ..Self::ephemeral()
        }
    }

    /// Creates a session backed by a caller-supplied [`SessionJournal`].
    pub fn journal(journal: Box<dyn SessionJournal>) -> Self {
        Self {
            persistence: SessionPersistenceConfig::Journal(journal),
            ..Self::ephemeral()
        }
    }

    pub fn with_journal(mut self, journal: Box<dyn SessionJournal>) -> Self {
        self.persistence = SessionPersistenceConfig::Journal(journal);
        self
    }

    /// Drops any attached persistence journal so the session runs purely in memory.
    pub fn without_persistence(mut self) -> Self {
        self.persistence = SessionPersistenceConfig::Ephemeral;
        self
    }

    pub fn persistent(mut self, persistent: bool) -> Self {
        if persistent {
            if matches!(self.persistence, SessionPersistenceConfig::Ephemeral) {
                self.persistence = SessionPersistenceConfig::Repository;
            }
            self
        } else {
            self.without_persistence()
        }
    }

    pub fn session_id(mut self, session_id: impl Into<Option<String>>) -> Self {
        self.session_id = session_id.into();
        self
    }

    pub fn parent_locator(mut self, locator: impl IntoSessionLocator) -> Self {
        self.parent_locator = Some(locator.into_session_locator());
        self
    }

    pub fn parent_session_id(mut self, id: impl Into<String>) -> Self {
        self.parent_session_id = Some(id.into());
        self
    }

    pub fn parent_reference(mut self, reference: impl Into<String>) -> Self {
        self.parent_reference = Some(reference.into());
        self
    }

    pub fn metadata(mut self, metadata: serde_json::Map<String, serde_json::Value>) -> Self {
        self.metadata = Some(metadata);
        self
    }

    pub fn metadata_entry<T: Serialize>(
        mut self,
        key: impl Into<String>,
        value: &T,
    ) -> Result<Self, HistoryError> {
        let encoded = serde_json::to_value(value).map_err(|error| {
            HistoryError::InvalidPayload(format!("invalid session metadata value: {error}"))
        })?;
        self.metadata
            .get_or_insert_with(serde_json::Map::new)
            .insert(key.into(), encoded);
        Ok(self)
    }

    pub fn wire_field<T: Serialize>(
        mut self,
        key: impl Into<String>,
        value: &T,
    ) -> Result<Self, HistoryError> {
        let key = key.into();
        let raw = SessionHeader::encode_wire_field(&key, value)?;
        self.wire_fields.insert(key, raw);
        Ok(self)
    }

    pub fn wire_field_raw(mut self, key: impl Into<String>, value: Arc<RawValue>) -> Self {
        self.wire_fields.insert(key.into(), value);
        self
    }

    pub fn wire_fields(mut self, wire_fields: BTreeMap<String, Arc<RawValue>>) -> Self {
        self.wire_fields = wire_fields;
        self
    }

    pub fn overlay(mut self, overlay: SessionGenerationOverlay) -> Self {
        self.generation_overlay = overlay;
        self
    }
}

/// A storage locator, already-opened journal, or preconstructed [`SessionStore`].
#[derive(Debug)]
pub enum SessionSource {
    Locator(String),
    Store(SessionStore),
    Opened(OpenedJournal),
}

impl From<SessionStore> for SessionSource {
    fn from(store: SessionStore) -> Self {
        Self::Store(store)
    }
}

impl From<OpenedJournal> for SessionSource {
    fn from(opened: OpenedJournal) -> Self {
        Self::Opened(opened)
    }
}

impl From<String> for SessionSource {
    fn from(locator: String) -> Self {
        Self::Locator(locator)
    }
}

impl From<&str> for SessionSource {
    fn from(locator: &str) -> Self {
        Self::Locator(locator.to_string())
    }
}

impl From<&String> for SessionSource {
    fn from(locator: &String) -> Self {
        Self::Locator(locator.clone())
    }
}

impl From<PathBuf> for SessionSource {
    fn from(path: PathBuf) -> Self {
        Self::Locator(path.to_string_lossy().into_owned())
    }
}

impl From<&Path> for SessionSource {
    fn from(path: &Path) -> Self {
        Self::Locator(path.to_string_lossy().into_owned())
    }
}

impl From<&PathBuf> for SessionSource {
    fn from(path: &PathBuf) -> Self {
        Self::Locator(path.to_string_lossy().into_owned())
    }
}

/// Transient additions used when opening a managed session.
#[derive(Debug, Clone, Default)]
pub struct OpenSessionOptions {
    pub generation_overlay: SessionGenerationOverlay,
}
