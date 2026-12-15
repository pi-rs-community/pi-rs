use thiserror::Error;

/// Typed errors emitted by `pi-plugin-memory`.
#[derive(Debug, Error)]
pub enum WikiMemoryError {
    #[error("invalid memory wiki configuration: {0}")]
    InvalidConfig(String),

    #[error("insecure wiki memory path: {0}")]
    InsecurePath(String),

    #[error("wiki revision conflict: expected base revision {expected}, found {actual}")]
    RevisionConflict { expected: u64, actual: u64 },

    #[error("wiki integrity verification failed: {0}")]
    Integrity(String),

    #[error("wiki resource not found: {0}")]
    NotFound(String),

    #[error("another Dreaming run is already in progress for this Wiki store")]
    AlreadyRunning,

    #[error("wiki I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("wiki JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
}
