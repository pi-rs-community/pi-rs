//! Local-vs-remote transport trust and root confinement checks shared by `CodingSessionPool`
//! (`pi --mode jsonrpc-mux` and `pi-daemon` `/v1/ws` + `daemon.sock`).

use std::fs;
use std::path::{Path, PathBuf};

use pi_plugin_workspace::{WORKSPACES_FILE_NAME, WorkspacesDocument, resolve_preset_spec};

use super::{MuxError, SessionProfile};

/// Query-time root confinement and profile filter pushed into [`super::CodingSessionPool`]
/// *before* reading session transcripts or applying `limit` / match caps.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SessionQueryConfinement<'a> {
    pub allowed_roots: &'a [PathBuf],
    pub profile: Option<SessionProfile>,
}

impl<'a> SessionQueryConfinement<'a> {
    pub const fn unconfined() -> Self {
        Self {
            allowed_roots: &[],
            profile: None,
        }
    }

    pub const fn with_allowed_roots(allowed_roots: &'a [PathBuf]) -> Self {
        Self {
            allowed_roots,
            profile: None,
        }
    }

    pub const fn with_profile(mut self, profile: Option<SessionProfile>) -> Self {
        self.profile = profile;
        self
    }
}

/// Transport security level for a caller invoking `CodingSessionPool`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportTrust {
    /// Local same-user trusted transport (`pi --mode jsonrpc-mux` stdio or local `daemon.sock`).
    /// Permits `ephemeralMcpServers`, `extensions`, `systemPrompt`, `trustOverride`, and
    /// unconfined `workingDirectoryOverride`.
    LocalTrusted,
    /// Remote or root-confined transport (e.g. `pi-daemon` `WSS /v1/ws` or REST `/v1/sessions`).
    /// Rejects all local-only execution parameters with [`MuxError::PermissionDenied`] and
    /// confines `cwd` / `workspacePreset` / `additionalDirectories` inside `allowed_roots`.
    RemoteConfined { allowed_roots: Vec<PathBuf> },
}

impl TransportTrust {
    pub fn is_local_trusted(&self) -> bool {
        matches!(self, Self::LocalTrusted)
    }

    pub fn allowed_roots(&self) -> &[PathBuf] {
        match self {
            Self::LocalTrusted => &[],
            Self::RemoteConfined { allowed_roots } => allowed_roots,
        }
    }
}

pub fn canonicalize_allowed_roots(allowed_roots: &[PathBuf]) -> Vec<PathBuf> {
    allowed_roots
        .iter()
        .filter_map(|root| fs::canonicalize(root).ok())
        .filter(|root| root.is_dir())
        .collect()
}

pub fn is_canonical_path_allowed(
    canonical_candidate: &Path,
    allowed_roots: &[PathBuf],
    canonical_allowed_roots: &[PathBuf],
) -> bool {
    if allowed_roots.is_empty() {
        return true;
    }
    canonical_allowed_roots
        .iter()
        .any(|allowed| canonical_candidate.starts_with(allowed))
}

pub fn ensure_dir_within_allowed_roots(
    raw_dir: &Path,
    allowed_roots: &[PathBuf],
    canonical_allowed_roots: &[PathBuf],
) -> Result<PathBuf, MuxError> {
    let canonical = fs::canonicalize(raw_dir).map_err(|_| {
        MuxError::PermissionDenied("session cwd is unavailable or outside allowed_roots".to_owned())
    })?;
    if !canonical.is_dir()
        || !is_canonical_path_allowed(&canonical, allowed_roots, canonical_allowed_roots)
    {
        return Err(MuxError::PermissionDenied(
            "session cwd is outside the host's configured allowed_roots".to_owned(),
        ));
    }
    Ok(canonical)
}

pub fn validate_workspace_preset_allowed(
    agent_dir: &Path,
    preset_name: &str,
    allowed_roots: &[PathBuf],
    canonical_allowed_roots: &[PathBuf],
) -> Result<(), MuxError> {
    if allowed_roots.is_empty() {
        return Ok(());
    }
    let trimmed = preset_name.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    let workspaces_path = agent_dir.join(WORKSPACES_FILE_NAME);
    let doc = match WorkspacesDocument::load_file(&workspaces_path) {
        Ok(Some(doc)) => doc,
        Ok(None) => {
            return Err(MuxError::PermissionDenied(format!(
                "workspace preset `{trimmed}` is not allowed (`{WORKSPACES_FILE_NAME}` is missing)"
            )));
        }
        Err(err) => {
            return Err(MuxError::PermissionDenied(format!(
                "failed loading `{WORKSPACES_FILE_NAME}` while validating preset `{trimmed}`: {err}"
            )));
        }
    };
    let preset = doc.resolve(trimmed).map_err(|err| {
        MuxError::PermissionDenied(format!(
            "workspace preset `{trimmed}` is unknown or disallowed: {err}"
        ))
    })?;
    let spec = resolve_preset_spec(preset, agent_dir).map_err(|err| {
        MuxError::PermissionDenied(format!(
            "workspace preset `{trimmed}` failed validation: {err}"
        ))
    })?;
    let canonical_cwd = fs::canonicalize(spec.cwd()).map_err(|_| {
        MuxError::PermissionDenied(format!(
            "workspace preset `{trimmed}` primary root is unavailable or outside allowed_roots"
        ))
    })?;
    if !canonical_cwd.is_dir()
        || !is_canonical_path_allowed(&canonical_cwd, allowed_roots, canonical_allowed_roots)
    {
        return Err(MuxError::PermissionDenied(format!(
            "workspace preset `{trimmed}` primary root is outside allowed_roots"
        )));
    }
    for root in spec.roots() {
        let canonical_root = fs::canonicalize(&root.path).map_err(|_| {
            MuxError::PermissionDenied(format!(
                "workspace preset `{trimmed}` root {} is unavailable or outside allowed_roots",
                root.path.display()
            ))
        })?;
        if !canonical_root.is_dir()
            || !is_canonical_path_allowed(&canonical_root, allowed_roots, canonical_allowed_roots)
        {
            return Err(MuxError::PermissionDenied(format!(
                "workspace preset `{trimmed}` root {} is outside allowed_roots",
                root.path.display()
            )));
        }
    }
    Ok(())
}

/// Enforces that remote/confined callers cannot inject local-only execution parameters.
pub fn enforce_local_only_parameters(
    trust: &TransportTrust,
    has_ephemeral_mcp: bool,
    has_extensions: bool,
    has_system_prompt: bool,
    has_trust_override: bool,
    has_working_dir_override: bool,
) -> Result<(), MuxError> {
    if trust.is_local_trusted() {
        return Ok(());
    }
    let mut rejected = Vec::new();
    if has_ephemeral_mcp {
        rejected.push("ephemeralMcpServers");
    }
    if has_extensions {
        rejected.push("extensions");
    }
    if has_system_prompt {
        rejected.push("systemPrompt");
    }
    if has_trust_override {
        rejected.push("trustOverride");
    }
    if has_working_dir_override {
        rejected.push("workingDirectoryOverride");
    }
    if !rejected.is_empty() {
        return Err(MuxError::PermissionDenied(format!(
            "remote transport cannot set local-only session parameters: {}",
            rejected.join(", ")
        )));
    }
    Ok(())
}

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::UNIX_EPOCH;

use pi_session_store::{SqliteSessionRepo, jsonl_metadata};
use pi_workspace::CodingContextExt;
use serde_json::Value;

use super::{
    BackgroundSessionSummary, CodingSessionPool, InteractiveSessionEntry, LeaseContentionInfo,
    discover_jsonl_files, preview,
};

#[derive(Debug, Clone)]
pub(crate) struct CachedJsonlPreview {
    size: u64,
    mtime_ms: i64,
    preview: preview::JsonlSummaryPreview,
}

const MAX_PREVIEW_CACHE_ENTRIES: usize = 1_024;

#[derive(Default)]
pub(crate) struct BoundedPreviewCache {
    entries: HashMap<PathBuf, CachedJsonlPreview>,
    order: std::collections::VecDeque<PathBuf>,
}

impl BoundedPreviewCache {
    fn get_fresh(
        &mut self,
        path: &Path,
        size: u64,
        mtime_ms: i64,
    ) -> Option<preview::JsonlSummaryPreview> {
        let preview = self
            .entries
            .get(path)
            .filter(|entry| entry.size == size && entry.mtime_ms == mtime_ms)
            .map(|entry| entry.preview.clone())?;
        self.order.retain(|existing| existing != path);
        self.order.push_back(path.to_path_buf());
        Some(preview)
    }

    fn insert(&mut self, path: PathBuf, entry: CachedJsonlPreview) {
        if self.entries.contains_key(&path) {
            self.order.retain(|existing| existing != &path);
        } else {
            while self.entries.len() >= MAX_PREVIEW_CACHE_ENTRIES {
                if let Some(oldest) = self.order.pop_front() {
                    self.entries.remove(&oldest);
                } else {
                    break;
                }
            }
        }
        self.order.push_back(path.clone());
        self.entries.insert(path, entry);
    }

    pub(crate) fn remove(&mut self, path: &Path) {
        if self.entries.remove(path).is_some() {
            self.order.retain(|existing| existing != path);
        }
    }

    #[cfg(test)]
    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl CodingSessionPool {
    pub(crate) fn blocking_fs_context(&self) -> BlockingPoolFsContext {
        BlockingPoolFsContext {
            base_cwd: self.base_config.cwd.clone(),
            agent_dir: self.base_config.agent_dir.clone(),
            sessions_dir: self.sessions_dir.clone(),
            sidecar_sessions_dir: self.sidecar_sessions_dir.clone(),
            legacy_daemon_sidecar_dir: self.legacy_daemon_sidecar_dir.clone(),
            extra_jsonl_roots: self
                .background
                .as_ref()
                .map(|bg| bg.extra_jsonl_roots())
                .unwrap_or_default(),
            preview_cache: Arc::clone(&self.preview_cache),
            sqlite_repo: self.sqlite_repo.clone(),
        }
    }

    /// Validates that `session_id_or_path` has all roots within `allowed_roots`.
    pub async fn ensure_session_allowed(
        &self,
        session_id_or_path: &str,
        allowed_roots: &[PathBuf],
        allow_missing: bool,
    ) -> Result<(), MuxError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        let trimmed = session_id_or_path.trim();
        if trimmed.is_empty() {
            return Err(MuxError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }

        let live_entry = self.get_live_session(trimmed).await;
        let bg_item = if live_entry.is_none() {
            if let Some(ref bg) = self.background {
                let now_ms = pi_core::time::unix_timestamp_ms();
                bg.list_background_sessions(now_ms)
                    .await
                    .ok()
                    .and_then(|list| list.into_iter().find(|s| s.session_id == trimmed))
            } else {
                None
            }
        } else {
            None
        };
        let sql_sum = if live_entry.is_none() && bg_item.is_none() {
            if let Some(ref repo) = self.sqlite_repo {
                repo.find_by_id_including_isolated(trimmed)
                    .await
                    .ok()
                    .flatten()
                    .map(|(sum, _)| sum)
            } else {
                None
            }
        } else {
            None
        };

        let fs_ctx = self.blocking_fs_context();
        let allowed_owned = allowed_roots.to_vec();
        let target_owned = trimmed.to_owned();
        run_blocking_mux("ensure session allowed", move || {
            let canonical_allowed = canonicalize_allowed_roots(&allowed_owned);
            if let Some(entry) = live_entry {
                return fs_ctx.validate_live_entry_allowed(
                    &entry,
                    &allowed_owned,
                    &canonical_allowed,
                );
            }
            if let Some(item) = bg_item {
                return fs_ctx.validate_background_summary_allowed(
                    &item,
                    &allowed_owned,
                    &canonical_allowed,
                );
            }
            if let Some(sum) = sql_sum {
                return fs_ctx.validate_sqlite_summary_allowed(
                    &sum,
                    &allowed_owned,
                    &canonical_allowed,
                );
            }
            let jsonl_path = match fs_ctx.resolve_session_jsonl_path(&target_owned) {
                Ok(path) => path,
                Err(_) if allow_missing => return Ok(()),
                Err(err) => return Err(err),
            };
            let meta =
                jsonl_metadata(&jsonl_path).map_err(|err| MuxError::Storage(err.to_string()))?;
            fs_ctx.validate_jsonl_meta_allowed(&meta, &allowed_owned, &canonical_allowed)
        })
        .await
    }

    pub(crate) fn validate_sqlite_summary_allowed(
        &self,
        sum: &pi::session::SessionSummary,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        self.blocking_fs_context().validate_sqlite_summary_allowed(
            sum,
            allowed_roots,
            canonical_allowed,
        )
    }

    pub fn validate_live_entry_allowed(
        &self,
        entry: &InteractiveSessionEntry,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        self.blocking_fs_context().validate_live_entry_allowed(
            entry,
            allowed_roots,
            canonical_allowed,
        )
    }

    pub fn validate_jsonl_meta_allowed(
        &self,
        meta: &pi_session_store::JsonlSessionMetadata,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        self.blocking_fs_context().validate_jsonl_meta_allowed(
            meta,
            allowed_roots,
            canonical_allowed,
        )
    }

    pub(crate) fn canonical_sidecar_roots(&self) -> Vec<PathBuf> {
        vec![
            fs::canonicalize(&self.sidecar_sessions_dir)
                .unwrap_or_else(|_| self.sidecar_sessions_dir.clone()),
            fs::canonicalize(&self.legacy_daemon_sidecar_dir)
                .unwrap_or_else(|_| self.legacy_daemon_sidecar_dir.clone()),
        ]
    }

    pub(crate) fn resolve_session_jsonl_path(
        &self,
        session_id_or_path: &str,
    ) -> Result<PathBuf, MuxError> {
        self.blocking_fs_context()
            .resolve_session_jsonl_path(session_id_or_path)
    }
}

pub(crate) async fn run_blocking_mux<T, F>(label: &'static str, f: F) -> Result<T, MuxError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, MuxError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|err| MuxError::Storage(format!("{label} task failed: {err}")))?
}

pub(crate) fn canonicalize_cached(cache: &mut HashMap<PathBuf, PathBuf>, raw: &Path) -> PathBuf {
    if let Some(found) = cache.get(raw) {
        return found.clone();
    }
    let resolved = fs::canonicalize(raw).unwrap_or_else(|_| raw.to_path_buf());
    cache.insert(raw.to_path_buf(), resolved.clone());
    resolved
}

pub(crate) fn is_worktree_cached(cache: &mut HashMap<PathBuf, bool>, dir: &Path) -> bool {
    if let Some(&found) = cache.get(dir) {
        return found;
    }
    let is_wt = preview::is_git_worktree_dir(dir);
    cache.insert(dir.to_path_buf(), is_wt);
    is_wt
}

#[derive(Clone)]
pub(crate) struct BlockingPoolFsContext {
    pub(crate) base_cwd: PathBuf,
    pub(crate) agent_dir: PathBuf,
    pub(crate) sessions_dir: PathBuf,
    pub(crate) sidecar_sessions_dir: PathBuf,
    pub(crate) legacy_daemon_sidecar_dir: PathBuf,
    pub(crate) extra_jsonl_roots: Vec<PathBuf>,
    pub(crate) preview_cache: Arc<Mutex<BoundedPreviewCache>>,
    pub(crate) sqlite_repo: Option<Arc<SqliteSessionRepo>>,
}

impl BlockingPoolFsContext {
    pub(crate) fn lease_contention_for(&self, session_id: &str) -> Option<LeaseContentionInfo> {
        let repo = self.sqlite_repo.as_ref()?;
        let active = repo.active_lease(session_id).ok()??;
        let (own_kind, own_id, own_pid) = repo.lease_owner_identity();
        if active.holder_kind == *own_kind && active.holder_id == own_id && active.pid == own_pid {
            None
        } else {
            Some(LeaseContentionInfo::from(active))
        }
    }

    pub(crate) fn cached_jsonl_preview(&self, path: &Path) -> preview::JsonlSummaryPreview {
        let Ok(meta) = fs::metadata(path) else {
            return preview::JsonlSummaryPreview::default();
        };
        let size = meta.len();
        let mtime_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .and_then(|d| i64::try_from(d.as_millis()).ok())
            .unwrap_or(0);

        if let Some(hit) = self
            .preview_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_fresh(path, size, mtime_ms)
        {
            return hit;
        }

        let scanned = preview::scan_jsonl_summary_preview(path);
        self.preview_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                path.to_path_buf(),
                CachedJsonlPreview {
                    size,
                    mtime_ms,
                    preview: scanned.clone(),
                },
            );
        scanned
    }

    pub(crate) fn resolve_session_jsonl_path(
        &self,
        session_id_or_path: &str,
    ) -> Result<PathBuf, MuxError> {
        let mut allowed_roots = vec![
            fs::canonicalize(&self.sessions_dir).unwrap_or_else(|_| self.sessions_dir.clone()),
            fs::canonicalize(&self.sidecar_sessions_dir)
                .unwrap_or_else(|_| self.sidecar_sessions_dir.clone()),
            fs::canonicalize(&self.legacy_daemon_sidecar_dir)
                .unwrap_or_else(|_| self.legacy_daemon_sidecar_dir.clone()),
        ];
        for root in &self.extra_jsonl_roots {
            allowed_roots.push(fs::canonicalize(root).unwrap_or_else(|_| root.clone()));
        }

        let candidate = PathBuf::from(session_id_or_path);
        if candidate.is_file()
            && candidate.extension().and_then(|ext| ext.to_str()) == Some("jsonl")
        {
            let canonical = fs::canonicalize(&candidate)?;
            if !allowed_roots.iter().any(|root| canonical.starts_with(root)) {
                return Err(MuxError::InvalidInput(
                    "session path must reside inside the daemon or coding sessions directory"
                        .to_owned(),
                ));
            }
            return Ok(canonical);
        }

        for root in &allowed_roots {
            for path in discover_jsonl_files(root) {
                if let Ok(meta) = jsonl_metadata(&path)
                    && meta.id == session_id_or_path
                {
                    return Ok(path);
                }
            }
        }
        Err(MuxError::NotFound(format!(
            "session `{session_id_or_path}` not found"
        )))
    }

    pub(crate) fn validate_sqlite_summary_allowed(
        &self,
        sum: &pi::session::SessionSummary,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        let target_cwd = preview::extract_summary_cwd(sum)
            .map(PathBuf::from)
            .unwrap_or_else(|| self.base_cwd.clone());
        ensure_dir_within_allowed_roots(&target_cwd, allowed_roots, canonical_allowed)?;
        let parsed_meta = sum
            .metadata
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
        if let Some(ref meta_val) = parsed_meta {
            if let Some(preset) = meta_val
                .get("pi-rs.workspace-preset")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                validate_workspace_preset_allowed(
                    &self.agent_dir,
                    preset,
                    allowed_roots,
                    canonical_allowed,
                )?;
            }
            if let Some(roots) = meta_val
                .get("pi-rs.workspace")
                .and_then(|ws| ws.get("roots"))
                .and_then(Value::as_array)
            {
                for root in roots {
                    if let Some(path_str) = root.get("path").and_then(Value::as_str) {
                        ensure_dir_within_allowed_roots(
                            Path::new(path_str),
                            allowed_roots,
                            canonical_allowed,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn validate_live_entry_allowed(
        &self,
        entry: &InteractiveSessionEntry,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        ensure_dir_within_allowed_roots(entry.cwd(), allowed_roots, canonical_allowed)?;
        if let Ok(active_cwd) = entry.session().catalog().env().require_cwd() {
            ensure_dir_within_allowed_roots(&active_cwd, allowed_roots, canonical_allowed)?;
        }
        if let Some(workspace) = entry.session().catalog().env().workspace() {
            for root in workspace.roots() {
                ensure_dir_within_allowed_roots(&root.path, allowed_roots, canonical_allowed)?;
            }
        }
        let header = entry.session().history().header();
        let parsed_meta = header
            .metadata
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
        if let Some(ref meta_val) = parsed_meta {
            if let Some(preset) = meta_val
                .get("pi-rs.workspace-preset")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                validate_workspace_preset_allowed(
                    &self.agent_dir,
                    preset,
                    allowed_roots,
                    canonical_allowed,
                )?;
            }
            if let Some(roots) = meta_val
                .get("pi-rs.workspace")
                .and_then(|ws| ws.get("roots"))
                .and_then(Value::as_array)
            {
                for root in roots {
                    if let Some(path_str) = root.get("path").and_then(Value::as_str) {
                        ensure_dir_within_allowed_roots(
                            Path::new(path_str),
                            allowed_roots,
                            canonical_allowed,
                        )?;
                    }
                }
            }
        }
        if let Some(preset) = entry.workspace_preset() {
            validate_workspace_preset_allowed(
                &self.agent_dir,
                preset,
                allowed_roots,
                canonical_allowed,
            )?;
        }
        Ok(())
    }

    pub(crate) fn validate_jsonl_meta_allowed(
        &self,
        meta: &pi_session_store::JsonlSessionMetadata,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        let target_cwd = meta.cwd.as_deref().unwrap_or(self.base_cwd.as_path());
        ensure_dir_within_allowed_roots(target_cwd, allowed_roots, canonical_allowed)?;
        let parsed_meta = meta
            .metadata
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
        if let Some(ref meta_val) = parsed_meta {
            if let Some(preset) = meta_val
                .get("pi-rs.workspace-preset")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                validate_workspace_preset_allowed(
                    &self.agent_dir,
                    preset,
                    allowed_roots,
                    canonical_allowed,
                )?;
            }
            if let Some(roots) = meta_val
                .get("pi-rs.workspace")
                .and_then(|ws| ws.get("roots"))
                .and_then(Value::as_array)
            {
                for root in roots {
                    if let Some(path_str) = root.get("path").and_then(Value::as_str) {
                        ensure_dir_within_allowed_roots(
                            Path::new(path_str),
                            allowed_roots,
                            canonical_allowed,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn validate_background_summary_allowed(
        &self,
        item: &BackgroundSessionSummary,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        ensure_dir_within_allowed_roots(&item.cwd, allowed_roots, canonical_allowed)?;
        if let Some(ref wt) = item.worktree_path {
            ensure_dir_within_allowed_roots(wt, allowed_roots, canonical_allowed)?;
        }
        if let Some(ref preset) = item.workspace {
            validate_workspace_preset_allowed(
                &self.agent_dir,
                preset,
                allowed_roots,
                canonical_allowed,
            )?;
        }
        Ok(())
    }
}

pub(crate) fn canonicalize_existing_dir(path: &Path) -> Result<PathBuf, MuxError> {
    let canonical = fs::canonicalize(path).map_err(|err| {
        MuxError::InvalidInput(format!(
            "project directory {} is not accessible: {err}",
            path.display()
        ))
    })?;
    if !canonical.is_dir() {
        return Err(MuxError::InvalidInput(format!(
            "project path {} is not a directory",
            canonical.display()
        )));
    }
    Ok(canonical)
}
