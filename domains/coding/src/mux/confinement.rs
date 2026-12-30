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
