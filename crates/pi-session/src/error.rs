//! Runtime-facing session failures. Durable errors are wrapped via [`HistoryError`].
use pi_core::session::SessionWireError;

use crate::history::HistoryError;

#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    #[error(transparent)]
    History(#[from] HistoryError),
    #[error("runtime operation failed: {0}")]
    Runtime(String),
    #[error(transparent)]
    Plugin(#[from] crate::PluginError),
    #[error("session is busy with another operation")]
    Busy,
    #[error("session is closed")]
    Closed,
    #[error("Nothing to compact (session too small)")]
    NothingToCompact,
    #[error("Already compacted")]
    AlreadyCompacted,
    #[error("{0}")]
    CompactionFailed(String),
    #[error("{0} cancelled")]
    Cancelled(&'static str),
}

impl SessionError {
    pub fn storage(message: impl Into<String>) -> Self {
        Self::History(HistoryError::Storage(message.into()))
    }

    pub fn invalid_payload(message: impl Into<String>) -> Self {
        Self::History(HistoryError::InvalidPayload(message.into()))
    }

    pub fn invalid_entry(message: impl Into<String>) -> Self {
        Self::History(HistoryError::InvalidEntry(message.into()))
    }

    pub fn not_found(id: impl Into<String>) -> Self {
        Self::History(HistoryError::NotFound(id.into()))
    }
}

impl From<std::io::Error> for SessionError {
    fn from(error: std::io::Error) -> Self {
        Self::History(HistoryError::Io(error))
    }
}

impl From<pi_agent::RuntimeError> for SessionError {
    fn from(error: pi_agent::RuntimeError) -> Self {
        Self::Runtime(error.to_string())
    }
}

impl From<SessionWireError> for SessionError {
    fn from(error: SessionWireError) -> Self {
        Self::History(HistoryError::from(error))
    }
}
