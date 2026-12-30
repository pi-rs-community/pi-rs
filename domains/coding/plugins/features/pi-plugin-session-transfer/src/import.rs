//! Current-format re-exports for the session-history import owner.
//!
//! The first-party `/import` command remains in this plugin, while validation,
//! exact-copy staging, and rollback ownership live in `pi-session-jsonl`.

use std::path::{Path, PathBuf};

pub use pi_session::StagedJournal;
use pi_session::{HistoryError, SessionStore, StagedPublicationGuard};
pub use pi_session_store::stage_session_import;

pub(crate) struct PreparedImport {
    path: PathBuf,
    log: SessionStore,
    guard: StagedPublicationGuard,
}

impl PreparedImport {
    pub(crate) fn from_staged(
        staged: StagedJournal,
        executor: tokio::runtime::Handle,
    ) -> Result<Self, HistoryError> {
        let path = staged
            .location()
            .file_path()
            .ok_or_else(|| {
                HistoryError::Storage("staged session import is missing a file path".to_string())
            })?
            .to_path_buf();
        let (opened, guard) = staged.into_parts();
        let log = SessionStore::from_opened(opened, executor)?;
        Ok(Self { path, log, guard })
    }
}

impl pi_contract::PreparedSessionSwitch for PreparedImport {
    fn path(&self) -> &Path {
        &self.path
    }

    fn prepared_session_resource(&self) -> &(dyn std::any::Any + Send + Sync) {
        &self.log
    }

    fn validate_publication(&self) -> pi_contract::PluginContextResult<()> {
        self.guard
            .validate_publication()
            .map_err(|error| pi_contract::PluginContextError::Failed(error.to_string()))
    }

    fn commit(self: Box<Self>) {
        self.guard.commit();
    }
}
