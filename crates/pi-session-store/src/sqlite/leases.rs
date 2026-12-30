//! Cross-process durable session leases backed by `session_leases`.

use std::sync::Arc;

use pi_session_core::HistoryError;

use crate::sqlite::writer::SqliteWriterHandle;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseHolderKind {
    Cli,
    Daemon,
    Rpc,
    Subagent,
    Custom(String),
}

impl LeaseHolderKind {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Cli => "cli",
            Self::Daemon => "daemon",
            Self::Rpc => "rpc",
            Self::Subagent => "subagent",
            Self::Custom(s) => s.as_str(),
        }
    }

    pub fn from_db(raw: &str) -> Self {
        match raw {
            "cli" => Self::Cli,
            "daemon" => Self::Daemon,
            "rpc" => Self::Rpc,
            "subagent" => Self::Subagent,
            other => Self::Custom(other.to_owned()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedLease {
    pub holder_kind: LeaseHolderKind,
    pub holder_id: String,
    pub pid: u32,
    pub ttl_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionLeaseInfo {
    pub session_id: String,
    pub holder_kind: LeaseHolderKind,
    pub holder_id: String,
    pub pid: u32,
    pub expires_at_ms: i64,
}

#[derive(Debug)]
pub struct SessionLease {
    pub info: SessionLeaseInfo,
    writer: Option<Arc<SqliteWriterHandle>>,
}

impl SessionLease {
    pub(crate) fn new(info: SessionLeaseInfo, writer: Arc<SqliteWriterHandle>) -> Self {
        Self {
            info,
            writer: Some(writer),
        }
    }

    /// Asynchronously extends the expiration timestamp of this lease by `ttl_ms` without
    /// blocking Tokio worker threads.
    pub async fn renew_async(&mut self, ttl_ms: i64) -> Result<(), HistoryError> {
        let Some(ref writer) = self.writer else {
            return Err(HistoryError::Storage(
                "session lease already released".into(),
            ));
        };
        let expires_at_ms = writer
            .renew_lease_async(
                self.info.session_id.clone(),
                self.info.holder_kind.clone(),
                self.info.holder_id.clone(),
                self.info.pid,
                ttl_ms,
            )
            .await?;
        self.info.expires_at_ms = expires_at_ms;
        Ok(())
    }

    /// Extends the expiration timestamp of this lease by `ttl_ms` from current wall time.
    pub fn renew(&mut self, ttl_ms: i64) -> Result<(), HistoryError> {
        let Some(ref writer) = self.writer else {
            return Err(HistoryError::Storage(
                "session lease already released".into(),
            ));
        };
        let expires_at_ms = writer.renew_lease_sync(
            self.info.session_id.clone(),
            self.info.holder_kind.clone(),
            self.info.holder_id.clone(),
            self.info.pid,
            ttl_ms,
        )?;
        self.info.expires_at_ms = expires_at_ms;
        Ok(())
    }

    /// Asynchronously releases this lease without blocking Tokio worker threads.
    pub async fn release_async(mut self) -> Result<bool, HistoryError> {
        let Some(writer) = self.writer.take() else {
            return Ok(false);
        };
        writer
            .release_lease_ref_async(
                self.info.session_id.clone(),
                self.info.holder_kind.clone(),
                self.info.holder_id.clone(),
                self.info.pid,
            )
            .await
    }

    /// Explicitly releases this lease and returns `Ok(true)` if the lease handle was active.
    pub fn release(mut self) -> Result<bool, HistoryError> {
        let Some(writer) = self.writer.take() else {
            return Ok(false);
        };
        writer.release_lease_ref_sync(
            self.info.session_id.clone(),
            self.info.holder_kind.clone(),
            self.info.holder_id.clone(),
            self.info.pid,
        )
    }
}

impl Drop for SessionLease {
    fn drop(&mut self) {
        if let Some(writer) = self.writer.take() {
            writer.release_lease_ref_detached(
                self.info.session_id.clone(),
                self.info.holder_kind.clone(),
                self.info.holder_id.clone(),
                self.info.pid,
            );
        }
    }
}
