//! Session-scoped temporary spill-file registry (`pi-bash-*`, `pi-codemode-*`).

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

/// Tracks temporary spill files owned by one live session scope so closing or evicting
/// that session removes only its own temporary files without touching sibling sessions.
#[derive(Clone, Debug, Default)]
pub struct TempArtifactScope {
    paths: Arc<Mutex<Vec<PathBuf>>>,
}

impl TempArtifactScope {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, path: PathBuf) {
        let mut guard = self
            .paths
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !guard.iter().any(|existing| existing == &path) {
            guard.push(path);
        }
    }

    pub fn tracked_count(&self) -> usize {
        self.paths
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    pub fn cleanup(&self) -> usize {
        let to_remove = {
            let mut guard = self
                .paths
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        let mut removed = 0usize;
        for path in to_remove {
            if std::fs::remove_file(&path).is_ok() {
                removed += 1;
            }
        }
        removed
    }
}
