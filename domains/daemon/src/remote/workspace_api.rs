//! Root-confined workspace, Git, file browsing, and blob attachment services for Remote Gateway.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::fs;
#[cfg(test)]
use std::io::Read as _;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use base64::Engine as _;
use pi_daemon_kernel::DaemonError;
use pi_plugin_workspace::{WORKSPACES_FILE_NAME, WorkspacesDocument, resolve_preset_spec};
use pi_session_jsonl::jsonl_metadata;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use uuid::Uuid;

use crate::interactive::{
    CachedDiscoveredProjects, InteractiveSessionManager, discover_jsonl_files, file_mtime_ms,
};
use crate::remote::protocol::{
    BlobUploadResponse, FileContentResponse, FileTreeResponse, GitBranchChangesResponse,
    GitBranchFileChange, GitBranchesResponse, GitCommitResponse, GitDiffResponse, GitFileStatus,
    GitStatusResponse, GitWorktreeItem, ProjectSummary, RemoteFileEntry,
};

/// Default byte cap for remote `git diff` responses (512 KiB).
pub const DEFAULT_MAX_DIFF_BYTES: usize = 512 * 1024;
/// Hard ceiling for remote `git diff` responses (4 MiB).
pub const HARD_MAX_DIFF_BYTES: usize = 4 * 1024 * 1024;
/// Default byte cap for remote file reads (256 KiB).
pub const DEFAULT_MAX_FILE_BYTES: usize = 256 * 1024;
/// Hard ceiling for remote file reads (2 MiB).
pub const HARD_MAX_FILE_BYTES: usize = 2 * 1024 * 1024;
/// Maximum attachment blob upload size (20 MiB).
pub const MAX_BLOB_BYTES: usize = 20 * 1024 * 1024;
/// TTL for cached workspace/project discovery before rescanning `sessions_dir`.
const DISCOVERED_PROJECTS_CACHE_TTL: Duration = Duration::from_secs(5);

pub(crate) fn canonicalize_allowed_roots(allowed_roots: &[PathBuf]) -> Vec<PathBuf> {
    allowed_roots
        .iter()
        .filter_map(|root| fs::canonicalize(root).ok())
        .filter(|root| root.is_dir())
        .collect()
}

pub(crate) fn is_canonical_path_allowed(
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

pub(crate) fn validate_workspace_preset_allowed(
    agent_dir: &Path,
    preset_name: &str,
    allowed_roots: &[PathBuf],
    canonical_allowed_roots: &[PathBuf],
) -> Result<(), DaemonError> {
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
            return Err(DaemonError::PermissionDenied(format!(
                "workspace preset `{trimmed}` is not allowed (`{WORKSPACES_FILE_NAME}` is missing)"
            )));
        }
        Err(err) => {
            return Err(DaemonError::PermissionDenied(format!(
                "failed loading `{WORKSPACES_FILE_NAME}` while validating preset `{trimmed}`: {err}"
            )));
        }
    };
    let preset = doc.resolve(trimmed).map_err(|err| {
        DaemonError::PermissionDenied(format!(
            "workspace preset `{trimmed}` is unknown or disallowed: {err}"
        ))
    })?;
    let spec = resolve_preset_spec(preset, agent_dir).map_err(|err| {
        DaemonError::PermissionDenied(format!(
            "workspace preset `{trimmed}` failed validation: {err}"
        ))
    })?;
    let canonical_cwd = fs::canonicalize(spec.cwd()).map_err(|_| {
        DaemonError::PermissionDenied(format!(
            "workspace preset `{trimmed}` primary root is unavailable or outside allowed_roots"
        ))
    })?;
    if !canonical_cwd.is_dir()
        || !is_canonical_path_allowed(&canonical_cwd, allowed_roots, canonical_allowed_roots)
    {
        return Err(DaemonError::PermissionDenied(format!(
            "workspace preset `{trimmed}` primary root is outside allowed_roots"
        )));
    }
    for root in spec.roots() {
        let canonical_root = fs::canonicalize(&root.path).map_err(|_| {
            DaemonError::PermissionDenied(format!(
                "workspace preset `{trimmed}` root {} is unavailable or outside allowed_roots",
                root.path.display()
            ))
        })?;
        if !canonical_root.is_dir()
            || !is_canonical_path_allowed(&canonical_root, allowed_roots, canonical_allowed_roots)
        {
            return Err(DaemonError::PermissionDenied(format!(
                "workspace preset `{trimmed}` root {} is outside allowed_roots",
                root.path.display()
            )));
        }
    }
    Ok(())
}

pub(crate) fn ensure_dir_within_allowed_roots(
    raw_dir: &Path,
    allowed_roots: &[PathBuf],
    canonical_allowed_roots: &[PathBuf],
) -> Result<PathBuf, DaemonError> {
    let canonical = fs::canonicalize(raw_dir).map_err(|_| {
        DaemonError::PermissionDenied(
            "session cwd is unavailable or outside allowed_roots".to_owned(),
        )
    })?;
    if !canonical.is_dir()
        || !is_canonical_path_allowed(&canonical, allowed_roots, canonical_allowed_roots)
    {
        return Err(DaemonError::PermissionDenied(
            "session cwd is outside the host's configured allowed_roots".to_owned(),
        ));
    }
    Ok(canonical)
}

/// Resolves an absolute target path whose trailing components may not exist yet on disk,
/// canonicalizing every existing prefix segment (including symlinks), rejecting broken symlinks,
/// and rejecting `..` traversal after any non-existent segment.
pub(crate) fn resolve_prospective_target_canonical(path: &Path) -> Result<PathBuf, DaemonError> {
    if !path.is_absolute() {
        return Err(DaemonError::InvalidInput(format!(
            "expected absolute path, got {}",
            path.display()
        )));
    }
    let mut resolved = PathBuf::new();
    let mut missing_started = false;

    for comp in path.components() {
        match comp {
            Component::Prefix(prefix) => resolved.push(prefix.as_os_str()),
            Component::RootDir => resolved.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if missing_started {
                    return Err(DaemonError::PermissionDenied(
                        "path traversal through non-existent directory is forbidden".to_owned(),
                    ));
                }
                if !resolved.pop() {
                    return Err(DaemonError::PermissionDenied(
                        "path traversal above filesystem root is forbidden".to_owned(),
                    ));
                }
                resolved = fs::canonicalize(&resolved).map_err(|err| {
                    DaemonError::InvalidInput(format!(
                        "parent directory {} unavailable: {err}",
                        resolved.display()
                    ))
                })?;
            }
            Component::Normal(seg) => {
                let next = resolved.join(seg);
                if !missing_started {
                    match fs::symlink_metadata(&next) {
                        Ok(_) => {
                            resolved = fs::canonicalize(&next).map_err(|_| {
                                DaemonError::PermissionDenied(format!(
                                    "broken or inaccessible symlink at {}",
                                    next.display()
                                ))
                            })?;
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                            missing_started = true;
                            resolved = next;
                        }
                        Err(err) => {
                            return Err(DaemonError::InvalidInput(format!(
                                "path {} inaccessible: {err}",
                                next.display()
                            )));
                        }
                    }
                } else {
                    resolved = next;
                }
            }
        }
    }
    Ok(resolved)
}

/// Discovers authorized project roots and named workspace presets for this host.
///
/// When `!allowed_roots.is_empty()`, every candidate root (`workspaces.json`, `base_config.cwd`,
/// and historical `.jsonl` session `cwd`s) MUST canonicalize under at least one canonical
/// `allowed_root`. Results are cached behind a 5s / event-invalidated `RwLock`.
pub async fn discover_projects(
    interactive: &InteractiveSessionManager,
    allowed_roots: &[PathBuf],
) -> Vec<ProjectSummary> {
    let agent_dir = &interactive.base_config().agent_dir;
    let workspaces_path = agent_dir.join(WORKSPACES_FILE_NAME);
    let workspaces_mtime_ms = file_mtime_ms(&workspaces_path);
    let cache_key: Vec<PathBuf> = allowed_roots.to_vec();
    let current_gen = interactive.projects_cache_generation();

    {
        let cache = interactive.projects_cache().read().await;
        if let Some(cached) = cache.get(&cache_key)
            && cached.generation == current_gen
            && cached.workspaces_mtime_ms == workspaces_mtime_ms
            && cached.captured_at.elapsed() < DISCOVERED_PROJECTS_CACHE_TTL
        {
            return cached.projects.clone();
        }
    }

    let canonical_allowed = canonicalize_allowed_roots(allowed_roots);
    let enforce_allowlist = !allowed_roots.is_empty();
    let mut projects_by_id: BTreeMap<String, ProjectSummary> = BTreeMap::new();
    let mut path_to_id: HashMap<PathBuf, String> = HashMap::new();

    // 1. Named presets from `<agent_dir>/workspaces.json`.
    if let Ok(Some(doc)) = WorkspacesDocument::load_file(&workspaces_path) {
        for preset in &doc.workspaces {
            let Ok(spec) = resolve_preset_spec(preset, agent_dir) else {
                continue;
            };
            let Ok(root) = fs::canonicalize(spec.cwd()) else {
                continue;
            };
            if !root.is_dir()
                || !is_canonical_path_allowed(&root, allowed_roots, &canonical_allowed)
            {
                continue;
            }
            let mut roots = Vec::with_capacity(spec.roots().len());
            let mut all_roots_allowed = true;
            for r in spec.roots() {
                match fs::canonicalize(&r.path) {
                    Ok(c)
                        if c.is_dir()
                            && is_canonical_path_allowed(&c, allowed_roots, &canonical_allowed) =>
                    {
                        roots.push(c);
                    }
                    _ if enforce_allowlist => {
                        all_roots_allowed = false;
                        break;
                    }
                    Ok(c) => roots.push(c),
                    Err(_) => roots.push(r.path.clone()),
                }
            }
            if !all_roots_allowed {
                continue;
            }
            let id = workspace_preset_id(&preset.name);
            projects_by_id.insert(
                id.clone(),
                ProjectSummary {
                    id: id.clone(),
                    name: preset.name.clone(),
                    root_path: root.clone(),
                    is_workspace_preset: true,
                    roots,
                    session_count: 0,
                    updated_at_ms: 0,
                },
            );
            path_to_id.entry(root).or_insert(id);
        }
    }

    // 2. Explicitly configured allowed_roots + daemon base cwd (filtered by allowed_roots).
    let mut seed_roots: Vec<PathBuf> = allowed_roots.to_vec();
    seed_roots.push(interactive.base_config().cwd.clone());
    for raw in seed_roots {
        if let Ok(canonical) = fs::canonicalize(&raw)
            && canonical.is_dir()
            && is_canonical_path_allowed(&canonical, allowed_roots, &canonical_allowed)
        {
            let id = folder_workspace_id(&canonical);
            projects_by_id.entry(id.clone()).or_insert_with(|| {
                let name = folder_display_name(&canonical);
                ProjectSummary {
                    id: id.clone(),
                    name,
                    root_path: canonical.clone(),
                    is_workspace_preset: false,
                    roots: vec![canonical.clone()],
                    session_count: 0,
                    updated_at_ms: 0,
                }
            });
            path_to_id.entry(canonical).or_insert(id);
        }
    }

    // 3. Fold discovered v4 JSONL sessions into their canonical project root (filtered by allowed_roots).
    for path in discover_jsonl_files(interactive.sessions_dir()) {
        let Ok(meta) = jsonl_metadata(&path) else {
            continue;
        };
        let Some(raw_cwd) = meta.cwd else {
            continue;
        };
        let Ok(canonical) = fs::canonicalize(&raw_cwd) else {
            continue;
        };
        if !canonical.is_dir()
            || !is_canonical_path_allowed(&canonical, allowed_roots, &canonical_allowed)
        {
            continue;
        }
        let updated = file_mtime_ms(&path).unwrap_or(meta.created_at);
        let id = path_to_id
            .get(&canonical)
            .cloned()
            .unwrap_or_else(|| folder_workspace_id(&canonical));
        let entry = projects_by_id
            .entry(id.clone())
            .or_insert_with(|| ProjectSummary {
                id: id.clone(),
                name: folder_display_name(&canonical),
                root_path: canonical.clone(),
                is_workspace_preset: false,
                roots: vec![canonical.clone()],
                session_count: 0,
                updated_at_ms: 0,
            });
        entry.session_count += 1;
        if updated > entry.updated_at_ms {
            entry.updated_at_ms = updated;
        }
        path_to_id.entry(canonical).or_insert(id);
    }

    let mut list: Vec<ProjectSummary> = projects_by_id.into_values().collect();
    list.sort_by(|a, b| {
        b.updated_at_ms
            .cmp(&a.updated_at_ms)
            .then_with(|| a.name.cmp(&b.name))
    });

    if interactive.projects_cache_generation() == current_gen {
        let mut cache = interactive.projects_cache().write().await;
        if interactive.projects_cache_generation() == current_gen {
            cache.insert(
                cache_key,
                CachedDiscoveredProjects {
                    generation: current_gen,
                    captured_at: Instant::now(),
                    workspaces_mtime_ms,
                    projects: list.clone(),
                },
            );
        }
    }

    list
}

/// Resolves an opaque `workspace_id` against the host's allowlisted projects/workspaces.
pub async fn resolve_allowed_workspace_root(
    interactive: &InteractiveSessionManager,
    extra_roots: &[PathBuf],
    workspace_id: &str,
) -> Result<PathBuf, DaemonError> {
    let projects = discover_projects(interactive, extra_roots).await;
    if let Some(found) = projects.into_iter().find(|p| p.id == workspace_id) {
        return Ok(found.root_path);
    }
    Err(DaemonError::InvalidInput(format!(
        "workspace `{workspace_id}` is not registered or allowed on this host"
    )))
}

/// Deterministic URL-safe identifier for a canonical project folder.
pub fn folder_workspace_id(canonical_path: &Path) -> String {
    let digest = Sha256::digest(canonical_path.to_string_lossy().as_bytes());
    let mut hex = String::with_capacity(16);
    for byte in &digest[..8] {
        let _ = write!(hex, "{byte:02x}");
    }
    format!("proj_{hex}")
}

pub fn workspace_preset_id(preset_name: &str) -> String {
    format!("ws_{}", preset_name.trim())
}

fn folder_display_name(path: &Path) -> String {
    path.file_name()
        .and_then(|n| n.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("workspace")
        .to_owned()
}

/// Strictly confines a relative path inside `canonical_root`, rejecting absolute paths,
/// parent traversal (`..`), and symlinks escaping `canonical_root`.
pub fn resolve_confined_path(root: &Path, relative: &str) -> Result<PathBuf, DaemonError> {
    let canonical_root = fs::canonicalize(root).map_err(|err| {
        DaemonError::InvalidInput(format!(
            "workspace root {} unavailable: {err}",
            root.display()
        ))
    })?;
    let trimmed = relative.trim().trim_start_matches("./");
    if trimmed.is_empty() || trimmed == "." {
        return Ok(canonical_root);
    }
    let rel = Path::new(trimmed);
    if rel.is_absolute() {
        return Err(DaemonError::InvalidInput(
            "path must be relative to the workspace root".to_owned(),
        ));
    }
    for comp in rel.components() {
        match comp {
            Component::Normal(_) | Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(DaemonError::InvalidInput(
                    "path traversal outside workspace root is forbidden".to_owned(),
                ));
            }
        }
    }
    let joined = canonical_root.join(rel);
    let canonical_target = fs::canonicalize(&joined)
        .map_err(|err| DaemonError::InvalidInput(format!("path `{relative}` not found: {err}")))?;
    if !canonical_target.starts_with(&canonical_root) {
        return Err(DaemonError::InvalidInput(
            "symlink target escapes workspace root".to_owned(),
        ));
    }
    Ok(canonical_target)
}

/// Strictly confines a relative Git path inside `canonical_root`, even when the
/// leaf file has been deleted from disk. Rejects absolute paths, leading `-`
/// (flag injection), parent traversal (`..`), and symlinked ancestors escaping `root`.
pub fn resolve_confined_git_path(root: &Path, relative: &str) -> Result<String, DaemonError> {
    let canonical_root = fs::canonicalize(root).map_err(|err| {
        DaemonError::InvalidInput(format!(
            "workspace root {} unavailable: {err}",
            root.display()
        ))
    })?;
    let trimmed = relative.trim().trim_start_matches("./");
    if trimmed.is_empty() || trimmed == "." {
        return Err(DaemonError::InvalidInput(
            "git file path must not be empty".to_owned(),
        ));
    }
    if trimmed.starts_with('-') {
        return Err(DaemonError::InvalidInput(
            "git file path must not start with '-'".to_owned(),
        ));
    }
    let rel = Path::new(trimmed);
    if rel.is_absolute() {
        return Err(DaemonError::InvalidInput(
            "path must be relative to the workspace root".to_owned(),
        ));
    }
    let mut normalized_parts: Vec<String> = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(part) => {
                normalized_parts.push(part.to_string_lossy().into_owned());
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(DaemonError::InvalidInput(
                    "path traversal outside workspace root is forbidden".to_owned(),
                ));
            }
        }
    }
    if normalized_parts.is_empty() {
        return Err(DaemonError::InvalidInput(
            "git file path must not be empty".to_owned(),
        ));
    }

    // Walk up from the joined path until we reach the nearest existing ancestor
    // (or the file itself when present) and ensure its canonical path stays inside `canonical_root`.
    let joined = canonical_root.join(normalized_parts.join("/"));
    let mut probe = joined.as_path();
    loop {
        if let Ok(canonical_probe) = fs::canonicalize(probe) {
            if !canonical_probe.starts_with(&canonical_root) {
                return Err(DaemonError::InvalidInput(
                    "symlink target escapes workspace root".to_owned(),
                ));
            }
            break;
        }
        // If the probe itself is a broken symlink, reject it rather than walking past it.
        if let Ok(meta) = fs::symlink_metadata(probe)
            && meta.file_type().is_symlink()
        {
            return Err(DaemonError::InvalidInput(
                "symlink target escapes workspace root".to_owned(),
            ));
        }
        let Some(parent) = probe.parent() else {
            return Err(DaemonError::InvalidInput(
                "path traversal outside workspace root is forbidden".to_owned(),
            ));
        };
        probe = parent;
        if probe == canonical_root {
            break;
        }
    }
    Ok(normalized_parts.join("/"))
}

/// Lists directory entries confined under `root` up to `max_depth` and `max_entries`.
pub fn list_file_tree(
    workspace_id: &str,
    root: &Path,
    rel_base: Option<&str>,
    max_depth: usize,
    max_entries: usize,
) -> Result<FileTreeResponse, DaemonError> {
    let canonical_root = fs::canonicalize(root)?;
    let base_str = rel_base.unwrap_or("").trim().to_owned();
    let start_dir = resolve_confined_path(&canonical_root, &base_str)?;
    if !start_dir.is_dir() {
        return Err(DaemonError::InvalidInput(format!(
            "`{base_str}` is not a directory"
        )));
    }

    let max_depth = max_depth.clamp(1, 6);
    let max_entries = max_entries.clamp(1, 2_000);
    let mut entries = Vec::new();
    let mut truncated = false;
    let mut stack = vec![(start_dir, 0usize)];
    let mut visited = HashSet::new();

    while let Some((dir, depth)) = stack.pop() {
        let Ok(read_dir) = fs::read_dir(&dir) else {
            continue;
        };
        let mut children: Vec<PathBuf> = read_dir.flatten().map(|e| e.path()).collect();
        children.sort();

        for child in children {
            let Some(name) = child.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if name == ".git" {
                continue;
            }
            let Ok(meta) = fs::symlink_metadata(&child) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            let rel_path = child
                .strip_prefix(&canonical_root)
                .unwrap_or(&child)
                .to_string_lossy()
                .replace('\\', "/");
            let is_dir = meta.is_dir();
            entries.push(RemoteFileEntry {
                path: rel_path,
                name: name.to_owned(),
                is_dir,
                size_bytes: (!is_dir).then_some(meta.len()),
            });
            if entries.len() >= max_entries {
                truncated = true;
                break;
            }
            if is_dir && depth + 1 < max_depth && visited.insert(child.clone()) {
                stack.push((child, depth + 1));
            }
        }
        if truncated {
            break;
        }
    }

    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(FileTreeResponse {
        workspace_id: workspace_id.to_owned(),
        base_path: base_str,
        entries,
        truncated,
    })
}

/// Reads UTF-8 file contents up to `byte_cap` bytes asynchronously using `tokio::fs::File::open`
/// and `AsyncReadExt::take((byte_cap + 1) as u64)`, never allocating unbounded file buffers.
pub async fn read_file_content_bounded(
    path: &Path,
    byte_cap: usize,
) -> Result<FileContentResponse, DaemonError> {
    let effective_cap = byte_cap.min(HARD_MAX_FILE_BYTES);
    let label = path.to_string_lossy().into_owned();
    let (text, exceeded) = read_utf8_prefix_bounded(path, &label, effective_cap).await?;
    Ok(slice_file_content_response(
        "",
        &label,
        &text,
        exceeded,
        effective_cap,
        None,
        None,
    ))
}

/// Reads UTF-8 file contents (or a 1-based inclusive line slice) safely confined within `root`.
pub async fn read_file_content(
    workspace_id: &str,
    root: &Path,
    rel_path: &str,
    start_line: Option<usize>,
    end_line: Option<usize>,
    max_bytes: Option<usize>,
) -> Result<FileContentResponse, DaemonError> {
    let target = resolve_confined_path(root, rel_path)?;
    let byte_cap = max_bytes
        .unwrap_or(DEFAULT_MAX_FILE_BYTES)
        .clamp(1024, HARD_MAX_FILE_BYTES);
    let (full_text, exceeded) = read_utf8_prefix_bounded(&target, rel_path, byte_cap).await?;
    Ok(slice_file_content_response(
        workspace_id,
        rel_path,
        &full_text,
        exceeded,
        byte_cap,
        start_line,
        end_line,
    ))
}

async fn read_utf8_prefix_bounded(
    path: &Path,
    display_label: &str,
    byte_cap: usize,
) -> Result<(String, bool), DaemonError> {
    let file = tokio::fs::File::open(path).await?;
    let meta = file.metadata().await?;
    if !meta.is_file() {
        return Err(DaemonError::InvalidInput(format!(
            "`{display_label}` is not a regular file"
        )));
    }
    let read_limit = (byte_cap + 1) as u64;
    let init_cap = usize::try_from(meta.len().min(read_limit)).unwrap_or(byte_cap + 1);
    let mut raw = Vec::with_capacity(init_cap);
    AsyncReadExt::take(file, read_limit)
        .read_to_end(&mut raw)
        .await?;
    if raw.contains(&0) {
        return Err(DaemonError::InvalidInput(format!(
            "file `{display_label}` is binary or non-UTF-8"
        )));
    }
    let exceeded = raw.len() > byte_cap;
    if exceeded {
        raw.truncate(byte_cap);
    }
    let text = match String::from_utf8(raw) {
        Ok(valid) => valid,
        Err(err) => {
            let utf8_err = err.utf8_error();
            if exceeded && utf8_err.error_len().is_none() {
                let valid_len = utf8_err.valid_up_to();
                let mut bytes = err.into_bytes();
                bytes.truncate(valid_len);
                String::from_utf8(bytes).map_err(|_| {
                    DaemonError::InvalidInput(format!(
                        "file `{display_label}` is binary or non-UTF-8"
                    ))
                })?
            } else {
                return Err(DaemonError::InvalidInput(format!(
                    "file `{display_label}` is binary or non-UTF-8"
                )));
            }
        }
    };
    Ok((text, exceeded))
}

fn slice_file_content_response(
    workspace_id: &str,
    rel_path: &str,
    full_text: &str,
    raw_exceeded: bool,
    byte_cap: usize,
    start_line: Option<usize>,
    end_line: Option<usize>,
) -> FileContentResponse {
    let all_lines: Vec<&str> = full_text.lines().collect();
    let total_lines = all_lines.len();

    let start = start_line.unwrap_or(1).max(1);
    let end = end_line
        .unwrap_or(total_lines.max(1))
        .min(total_lines.max(1));

    let mut content = String::new();
    let mut truncated = raw_exceeded;
    let mut actual_end = start.saturating_sub(1);
    if total_lines > 0 && start <= end {
        for (idx, line) in all_lines[(start - 1)..end].iter().enumerate() {
            let line_no = start + idx;
            let extra = line.len() + usize::from(!content.is_empty());
            if content.len().saturating_add(extra) > byte_cap {
                truncated = true;
                break;
            }
            if !content.is_empty() {
                content.push('\n');
            }
            content.push_str(line);
            actual_end = line_no;
        }
        if actual_end < total_lines {
            truncated = true;
        }
    }

    FileContentResponse {
        workspace_id: workspace_id.to_owned(),
        path: rel_path.to_owned(),
        content,
        total_lines,
        start_line: start,
        end_line: actual_end,
        truncated,
    }
}

/// Performs a bounded case-insensitive substring file search for `@file` completion.
pub fn search_files(root: &Path, query: &str, limit: usize) -> Result<Vec<String>, DaemonError> {
    let canonical_root = fs::canonicalize(root)?;
    let needle = query.trim().to_ascii_lowercase();
    let limit = limit.clamp(1, 200);
    let mut matches = Vec::new();
    let mut stack = vec![canonical_root.clone()];
    let mut visited = HashSet::new();
    let mut scanned = 0usize;

    while let Some(dir) = stack.pop() {
        if scanned > 20_000 {
            break;
        }
        let Ok(read_dir) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in read_dir.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if matches!(
                name,
                ".git" | "node_modules" | "target" | ".build" | "DerivedData"
            ) {
                continue;
            }
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            if meta.is_dir() {
                if visited.insert(path.clone()) {
                    stack.push(path);
                }
                continue;
            }
            scanned += 1;
            let rel = path
                .strip_prefix(&canonical_root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            if needle.is_empty() || rel.to_ascii_lowercase().contains(&needle) {
                matches.push(rel);
                if matches.len() >= limit {
                    matches.sort();
                    return Ok(matches);
                }
            }
        }
    }

    matches.sort();
    Ok(matches)
}

/// Runs `git status --porcelain=v1 -b` on a confined workspace root.
pub async fn git_status(workspace_id: &str, root: &Path) -> Result<GitStatusResponse, DaemonError> {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["status", "--porcelain=v1", "-b"])
        .stdin(Stdio::null())
        .output()
        .await?;

    if !output.status.success() {
        return Ok(GitStatusResponse {
            workspace_id: workspace_id.to_owned(),
            is_git_repo: false,
            branch: None,
            files: Vec::new(),
        });
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut branch = None;
    let mut files = Vec::new();
    for line in stdout.lines() {
        if let Some(rest) = line.strip_prefix("## ") {
            let branch_name = rest.split("...").next().unwrap_or(rest).trim().to_owned();
            branch = Some(branch_name);
            continue;
        }
        if line.len() < 4 {
            continue;
        }
        let bytes = line.as_bytes();
        let index_status = (bytes[0] as char).to_string();
        let worktree_status = (bytes[1] as char).to_string();
        let path_part = line[3..].trim();
        let (path, original_path) = if let Some((orig, dest)) = path_part.split_once(" -> ") {
            (dest.to_owned(), Some(orig.to_owned()))
        } else {
            (path_part.to_owned(), None)
        };
        files.push(GitFileStatus {
            path,
            index_status,
            worktree_status,
            original_path,
        });
    }

    Ok(GitStatusResponse {
        workspace_id: workspace_id.to_owned(),
        is_git_repo: true,
        branch,
        files,
    })
}

/// Resolves the repository's default base ref (`origin/HEAD` -> `main` -> `master` -> `HEAD`).
pub async fn resolve_default_base_ref(root: &Path) -> String {
    if let Ok(out) = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["symbolic-ref", "--short", "refs/remotes/origin/HEAD"])
        .stdin(Stdio::null())
        .output()
        .await
        && out.status.success()
    {
        let raw = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if let Some(short) = raw.strip_prefix("origin/")
            && !short.is_empty()
        {
            // Prefer local tracking branch if present, else origin/<branch>.
            if git_ref_exists(root, short).await {
                return short.to_owned();
            }
            return raw;
        }
        if !raw.is_empty() {
            return raw;
        }
    }
    for candidate in ["main", "master", "origin/main", "origin/master"] {
        if git_ref_exists(root, candidate).await {
            return candidate.to_owned();
        }
    }
    "HEAD".to_owned()
}

async fn git_ref_exists(root: &Path, reference: &str) -> bool {
    Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["rev-parse", "--verify", "--quiet", reference])
        .stdin(Stdio::null())
        .output()
        .await
        .is_ok_and(|o| o.status.success())
}

fn validate_git_ref(raw: &str) -> Result<String, DaemonError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with('-') || trimmed.contains('\0') {
        return Err(DaemonError::InvalidInput("invalid git base ref".to_owned()));
    }
    Ok(trimmed.to_owned())
}

/// Lists local and remote-tracking branches along with current branch and resolved default base ref.
pub async fn git_branches(
    workspace_id: &str,
    root: &Path,
) -> Result<GitBranchesResponse, DaemonError> {
    let current_out = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["rev-parse", "--abbrev-ref", "HEAD"])
        .stdin(Stdio::null())
        .output()
        .await?;
    let current_branch = if current_out.status.success() {
        let name = String::from_utf8_lossy(&current_out.stdout)
            .trim()
            .to_owned();
        if name.is_empty() || name == "HEAD" {
            None
        } else {
            Some(name)
        }
    } else {
        None
    };

    let list_out = Command::new("git")
        .arg("-C")
        .arg(root)
        .args([
            "for-each-ref",
            "--format=%(refname:short)",
            "refs/heads",
            "refs/remotes",
        ])
        .stdin(Stdio::null())
        .output()
        .await?;
    if !list_out.status.success() {
        let stderr = String::from_utf8_lossy(&list_out.stderr);
        return Err(DaemonError::InvalidInput(format!(
            "git branches failed: {}",
            stderr.trim()
        )));
    }
    let mut seen = HashSet::new();
    let mut branches = Vec::new();
    for line in String::from_utf8_lossy(&list_out.stdout).lines() {
        let name = line.trim();
        if name.is_empty() || name.ends_with("/HEAD") {
            continue;
        }
        if seen.insert(name.to_owned()) {
            branches.push(name.to_owned());
        }
    }
    let default_base_ref = resolve_default_base_ref(root).await;
    Ok(GitBranchesResponse {
        workspace_id: workspace_id.to_owned(),
        current_branch,
        default_base_ref,
        branches,
    })
}

/// Returns the list of files changed between `<base>...HEAD` with per-file line stats.
pub async fn git_branch_changes(
    workspace_id: &str,
    root: &Path,
    base: Option<&str>,
) -> Result<GitBranchChangesResponse, DaemonError> {
    let base_ref = match base.map(str::trim).filter(|s| !s.is_empty()) {
        Some(explicit) => validate_git_ref(explicit)?,
        None => resolve_default_base_ref(root).await,
    };
    let range = format!("{base_ref}...HEAD");

    let ns_out = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["diff", "--name-status", "-z", &range])
        .stdin(Stdio::null())
        .output()
        .await?;
    if !ns_out.status.success() {
        let stderr = String::from_utf8_lossy(&ns_out.stderr);
        return Err(DaemonError::InvalidInput(format!(
            "git branch-changes failed: {}",
            stderr.trim()
        )));
    }

    let numstat_out = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["diff", "--numstat", "-z", &range])
        .stdin(Stdio::null())
        .output()
        .await?;
    let mut stats_by_path: HashMap<String, (usize, usize)> = HashMap::new();
    if numstat_out.status.success() {
        let parts: Vec<&[u8]> = numstat_out.stdout.split(|&b| b == 0).collect();
        let mut idx = 0;
        while idx < parts.len() {
            let entry = parts[idx];
            if entry.is_empty() {
                idx += 1;
                continue;
            }
            let text = String::from_utf8_lossy(entry);
            let mut cols = text.splitn(3, '\t');
            let add_str = cols.next().unwrap_or("0");
            let del_str = cols.next().unwrap_or("0");
            let path_part = cols.next().unwrap_or("");
            let adds = add_str.parse::<usize>().unwrap_or(0);
            let dels = del_str.parse::<usize>().unwrap_or(0);
            if path_part.is_empty() && idx + 2 < parts.len() {
                // Rename in -z numstat: `adds\tdels\t\0old\0new\0`
                let new_path = String::from_utf8_lossy(parts[idx + 2]).into_owned();
                stats_by_path.insert(new_path, (adds, dels));
                idx += 3;
            } else {
                stats_by_path.insert(path_part.to_owned(), (adds, dels));
                idx += 1;
            }
        }
    }

    let tokens: Vec<&[u8]> = ns_out.stdout.split(|&b| b == 0).collect();
    let mut files = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        if tokens[i].is_empty() {
            i += 1;
            continue;
        }
        let code = String::from_utf8_lossy(tokens[i]).into_owned();
        let code_char = code.chars().next().unwrap_or('M');
        if matches!(code_char, 'R' | 'C') && i + 2 < tokens.len() {
            let orig = String::from_utf8_lossy(tokens[i + 1]).into_owned();
            let path = String::from_utf8_lossy(tokens[i + 2]).into_owned();
            let (additions, deletions) = stats_by_path.get(&path).copied().unwrap_or((0, 0));
            files.push(GitBranchFileChange {
                path,
                status: if code_char == 'R' {
                    "renamed".to_owned()
                } else {
                    "copied".to_owned()
                },
                original_path: Some(orig),
                additions,
                deletions,
            });
            i += 3;
        } else if i + 1 < tokens.len() {
            let path = String::from_utf8_lossy(tokens[i + 1]).into_owned();
            let (additions, deletions) = stats_by_path.get(&path).copied().unwrap_or((0, 0));
            let status = match code_char {
                'A' => "added",
                'D' => "deleted",
                'T' => "typechange",
                _ => "modified",
            }
            .to_owned();
            files.push(GitBranchFileChange {
                path,
                status,
                original_path: None,
                additions,
                deletions,
            });
            i += 2;
        } else {
            break;
        }
    }

    Ok(GitBranchChangesResponse {
        workspace_id: workspace_id.to_owned(),
        base_ref,
        files,
    })
}

fn synthetic_untracked_diff(rel_file: &str, bytes: &[u8]) -> String {
    if bytes.contains(&0) {
        return format!(
            "diff --git a/{rel_file} b/{rel_file}\nnew file mode 100644\nBinary files /dev/null and b/{rel_file} differ\n"
        );
    }
    let text = String::from_utf8_lossy(bytes);
    let lines: Vec<&str> = text.lines().collect();
    let count = lines.len();
    let mut out = format!(
        "diff --git a/{rel_file} b/{rel_file}\nnew file mode 100644\n--- /dev/null\n+++ b/{rel_file}\n@@ -0,0 +1,{count} @@\n"
    );
    for line in lines {
        out.push('+');
        out.push_str(line);
        out.push('\n');
    }
    out
}

/// Runs `git diff` for `uncommitted`, `staged`, or `branch` scope with bounded output size.
pub async fn git_diff(
    workspace_id: &str,
    root: &Path,
    scope: &str,
    file: Option<&str>,
    base: Option<&str>,
    max_bytes: Option<usize>,
) -> Result<GitDiffResponse, DaemonError> {
    let cap = max_bytes
        .unwrap_or(DEFAULT_MAX_DIFF_BYTES)
        .clamp(4 * 1024, HARD_MAX_DIFF_BYTES);
    let confined_file = match file.map(str::trim).filter(|s| !s.is_empty()) {
        Some(rel_file) => Some(resolve_confined_git_path(root, rel_file)?),
        None => None,
    };

    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(root).arg("diff").arg("--no-color");
    match scope {
        "staged" => {
            cmd.arg("--cached");
        }
        "branch" => {
            let base_ref = match base.map(str::trim).filter(|s| !s.is_empty()) {
                Some(explicit) => validate_git_ref(explicit)?,
                None => resolve_default_base_ref(root).await,
            };
            cmd.arg(format!("{base_ref}...HEAD"));
        }
        _ => {}
    }
    if let Some(ref rel_file) = confined_file {
        cmd.arg("--").arg(rel_file);
    }

    // Stream-cap `git diff` stdout so large repository diffs never allocate unbounded memory.
    // Read up to `cap + 4` bytes so any multi-byte UTF-8 sequence starting before `cap` is complete
    // before truncating cleanly at `str::floor_char_boundary(cap)`.
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let stdout_pipe = child
        .stdout
        .take()
        .ok_or_else(|| DaemonError::InvalidInput("failed capturing git diff stdout".to_owned()))?;
    let stderr_pipe = child
        .stderr
        .take()
        .ok_or_else(|| DaemonError::InvalidInput("failed capturing git diff stderr".to_owned()))?;

    let stderr_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        let _ = AsyncReadExt::take(stderr_pipe, 64 * 1024)
            .read_to_end(&mut buf)
            .await;
        buf
    });

    let stream_read_limit = cap.saturating_add(4) as u64;
    let mut stdout_buf = Vec::with_capacity(cap.min(64 * 1024));
    AsyncReadExt::take(stdout_pipe, stream_read_limit)
        .read_to_end(&mut stdout_buf)
        .await?;

    let exceeded_stream_cap = stdout_buf.len() > cap;
    if exceeded_stream_cap {
        let _ = child.kill().await;
    }
    let status = child.wait().await?;
    let stderr_buf = stderr_task.await.unwrap_or_default();
    if !exceeded_stream_cap && !status.success() {
        let stderr = String::from_utf8_lossy(&stderr_buf);
        return Err(DaemonError::InvalidInput(format!(
            "git diff failed: {}",
            stderr.trim()
        )));
    }

    // If `scope=uncommitted` and a single untracked file was requested, `git diff` returns empty;
    // synthesize a standard unified diff for the untracked file using a bounded read (`cap + 1`)
    // so large untracked artifacts can never spike daemon RAM.
    let mut real_untracked_bytes: Option<usize> = None;
    let raw_bytes = if stdout_buf.is_empty()
        && scope != "staged"
        && scope != "branch"
        && let Some(ref rel_file) = confined_file
    {
        let ls_out = Command::new("git")
            .arg("-C")
            .arg(root)
            .args(["ls-files", "--others", "--exclude-standard", "--", rel_file])
            .stdin(Stdio::null())
            .output()
            .await?;
        if ls_out.status.success() && !ls_out.stdout.is_empty() {
            let target = resolve_confined_path(root, rel_file)?;
            let (contents, file_len) = read_capped_file_async(&target, cap)
                .await
                .unwrap_or_default();
            real_untracked_bytes = Some(file_len);
            synthetic_untracked_diff(rel_file, &contents).into_bytes()
        } else {
            stdout_buf
        }
    } else {
        stdout_buf
    };

    let total_bytes = real_untracked_bytes.map_or(raw_bytes.len(), |n| raw_bytes.len().max(n));
    let mut truncated = raw_bytes.len() > cap || real_untracked_bytes.is_some_and(|n| n > cap);
    let mut diff = String::from_utf8_lossy(&raw_bytes).into_owned();
    if diff.len() > cap {
        let boundary = diff.floor_char_boundary(cap);
        diff.truncate(boundary);
        truncated = true;
    }
    Ok(GitDiffResponse {
        workspace_id: workspace_id.to_owned(),
        scope: scope.to_owned(),
        diff,
        truncated,
        total_bytes,
    })
}

async fn read_capped_file_async(
    path: &Path,
    max_bytes: usize,
) -> std::io::Result<(Vec<u8>, usize)> {
    let file = tokio::fs::File::open(path).await?;
    let real_len = usize::try_from(file.metadata().await?.len()).unwrap_or(usize::MAX);
    let read_limit = max_bytes.saturating_add(4);
    let mut buf = Vec::with_capacity(real_len.min(read_limit));
    AsyncReadExt::take(file, read_limit as u64)
        .read_to_end(&mut buf)
        .await?;
    Ok((buf, real_len))
}

/// Reads at most `max_bytes + 1` bytes from `path` while returning `(bytes, real_file_len)`.
#[cfg(test)]
fn read_capped_file(path: &Path, max_bytes: usize) -> std::io::Result<(Vec<u8>, usize)> {
    let file = fs::File::open(path)?;
    let real_len = usize::try_from(file.metadata()?.len()).unwrap_or(usize::MAX);
    let read_limit = max_bytes.saturating_add(1);
    let mut buf = Vec::with_capacity(real_len.min(read_limit));
    file.take(read_limit as u64).read_to_end(&mut buf)?;
    Ok((buf, real_len))
}

/// Applies a unified diff hunk patch (`stage` | `unstage` | `revert`) via `git apply`.
pub async fn git_apply_hunk(root: &Path, action: &str, patch: &str) -> Result<(), DaemonError> {
    let args: &[&str] = match action {
        "stage" => &["apply", "--cached", "--unidiff-zero", "-"],
        "unstage" => &["apply", "--cached", "-R", "--unidiff-zero", "-"],
        "revert" => &["apply", "-R", "--unidiff-zero", "-"],
        other => {
            return Err(DaemonError::InvalidInput(format!(
                "unsupported git hunk action `{other}`"
            )));
        }
    };

    let mut child = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(patch.as_bytes()).await?;
        stdin.shutdown().await?;
    }
    let output = child.wait_with_output().await?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(DaemonError::InvalidInput(format!(
            "git apply failed: {}",
            stderr.trim()
        )));
    }
    Ok(())
}

/// Commits staged (or all tracked when `stage_all == true`) changes in `root`.
pub async fn git_commit(
    root: &Path,
    message: &str,
    stage_all: bool,
) -> Result<GitCommitResponse, DaemonError> {
    let trimmed = message.trim();
    if trimmed.is_empty() {
        return Err(DaemonError::InvalidInput(
            "commit message must not be empty".to_owned(),
        ));
    }
    if stage_all {
        let add_out = Command::new("git")
            .arg("-C")
            .arg(root)
            .args(["add", "-A"])
            .stdin(Stdio::null())
            .output()
            .await?;
        if !add_out.status.success() {
            return Err(DaemonError::InvalidInput(format!(
                "git add failed: {}",
                String::from_utf8_lossy(&add_out.stderr).trim()
            )));
        }
    }
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["commit", "-m", trimmed])
        .stdin(Stdio::null())
        .output()
        .await?;
    if !output.status.success() {
        return Err(DaemonError::InvalidInput(format!(
            "git commit failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(GitCommitResponse {
        committed: true,
        summary: String::from_utf8_lossy(&output.stdout).trim().to_owned(),
    })
}

/// Lists Git worktrees for the repository containing `root`.
pub async fn git_worktrees(root: &Path) -> Result<Vec<GitWorktreeItem>, DaemonError> {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["worktree", "list", "--porcelain"])
        .stdin(Stdio::null())
        .output()
        .await?;
    if !output.status.success() {
        return Ok(Vec::new());
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut items = Vec::new();
    let mut current: Option<GitWorktreeItem> = None;
    for line in stdout.lines() {
        if let Some(path_str) = line.strip_prefix("worktree ") {
            if let Some(item) = current.take() {
                items.push(item);
            }
            current = Some(GitWorktreeItem {
                path: PathBuf::from(path_str.trim()),
                branch: None,
                head: None,
                is_bare: false,
            });
        } else if let Some(item) = current.as_mut() {
            if let Some(head) = line.strip_prefix("HEAD ") {
                item.head = Some(head.trim().to_owned());
            } else if let Some(branch) = line.strip_prefix("branch ") {
                item.branch = Some(
                    branch
                        .trim()
                        .strip_prefix("refs/heads/")
                        .unwrap_or(branch.trim())
                        .to_owned(),
                );
            } else if line.trim() == "bare" {
                item.is_bare = true;
            }
        }
    }
    if let Some(item) = current {
        items.push(item);
    }
    Ok(items)
}

/// Persists an uploaded attachment blob into `<blobs_dir>` and returns its opaque ID.
pub fn save_blob(
    blobs_dir: &Path,
    bytes: &[u8],
    mime_type: &str,
) -> Result<BlobUploadResponse, DaemonError> {
    if bytes.is_empty() {
        return Err(DaemonError::InvalidInput(
            "blob payload must not be empty".to_owned(),
        ));
    }
    if bytes.len() > MAX_BLOB_BYTES {
        return Err(DaemonError::InvalidInput(format!(
            "blob exceeds maximum size ({MAX_BLOB_BYTES} bytes)"
        )));
    }
    let mime = mime_type.trim();
    if mime.is_empty() || mime.len() > 128 {
        return Err(DaemonError::InvalidInput("invalid mimeType".to_owned()));
    }

    fs::create_dir_all(blobs_dir)?;
    let blob_id = format!("blob_{}", Uuid::now_v7().simple());
    let digest = Sha256::digest(bytes);
    let mut sha256 = String::with_capacity(64);
    for byte in digest {
        let _ = write!(sha256, "{byte:02x}");
    }

    let data_path = blobs_dir.join(format!("{blob_id}.bin"));
    let meta_path = blobs_dir.join(format!("{blob_id}.json"));
    fs::write(&data_path, bytes)?;
    let meta = serde_json::json!({
        "blobId": blob_id,
        "mimeType": mime,
        "sizeBytes": bytes.len(),
        "sha256": sha256,
    });
    fs::write(&meta_path, serde_json::to_vec(&meta).unwrap_or_default())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = fs::set_permissions(&data_path, fs::Permissions::from_mode(0o600));
        let _ = fs::set_permissions(&meta_path, fs::Permissions::from_mode(0o600));
    }

    Ok(BlobUploadResponse {
        blob_id,
        mime_type: mime.to_owned(),
        size_bytes: bytes.len(),
        sha256,
    })
}

/// Loads a previously uploaded blob as `(mime_type, raw_bytes)`.
pub fn load_blob(blobs_dir: &Path, blob_id: &str) -> Result<(String, Vec<u8>), DaemonError> {
    validate_blob_id(blob_id)?;
    let data_path = blobs_dir.join(format!("{blob_id}.bin"));
    let meta_path = blobs_dir.join(format!("{blob_id}.json"));
    if !data_path.is_file() || !meta_path.is_file() {
        return Err(DaemonError::InvalidInput(format!(
            "blob `{blob_id}` not found"
        )));
    }
    let meta_bytes = fs::read(&meta_path)?;
    let meta: serde_json::Value = serde_json::from_slice(&meta_bytes).map_err(|err| {
        DaemonError::FatalStorage(format!("corrupt blob metadata for {blob_id}: {err}"))
    })?;
    let mime = meta["mimeType"]
        .as_str()
        .unwrap_or("application/octet-stream")
        .to_owned();
    let bytes = fs::read(&data_path)?;
    Ok((mime, bytes))
}

/// Resolves `blobIds` on an outgoing `prompt`/`steer`/`follow_up` RPC command into standard
/// `pi-rpc` `images` base64 entries.
pub fn expand_command_blob_ids(
    blobs_dir: &Path,
    command: &mut serde_json::Value,
) -> Result<(), DaemonError> {
    let Some(obj) = command.as_object_mut() else {
        return Ok(());
    };
    let Some(blob_ids_val) = obj.remove("blobIds") else {
        return Ok(());
    };
    let Some(ids) = blob_ids_val.as_array() else {
        return Err(DaemonError::InvalidInput(
            "`blobIds` must be an array of strings".to_owned(),
        ));
    };
    if ids.is_empty() {
        return Ok(());
    }
    let mut images = obj
        .get("images")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();
    for item in ids {
        let Some(blob_id) = item.as_str() else {
            return Err(DaemonError::InvalidInput(
                "every entry in `blobIds` must be a string".to_owned(),
            ));
        };
        let (mime_type, bytes) = load_blob(blobs_dir, blob_id)?;
        let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
        images.push(serde_json::json!({
            "type": "image",
            "mimeType": mime_type,
            "data": encoded,
        }));
    }
    obj.insert("images".to_owned(), serde_json::Value::Array(images));
    Ok(())
}

fn validate_blob_id(blob_id: &str) -> Result<(), DaemonError> {
    if blob_id.is_empty()
        || blob_id.len() > 80
        || !blob_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(DaemonError::InvalidInput(format!(
            "invalid blob id `{blob_id}`"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confined_path_rejects_parent_traversal_and_escaping_symlinks() {
        let sandbox = tempfile::tempdir().unwrap();
        let root = sandbox.path().join("repo");
        let outside = sandbox.path().join("secret.txt");
        fs::create_dir_all(root.join("src")).unwrap();
        fs::write(root.join("src/main.rs"), "fn main() {}\n").unwrap();
        fs::write(&outside, "top secret").unwrap();

        let ok = resolve_confined_path(&root, "src/main.rs").unwrap();
        assert!(ok.ends_with("src/main.rs"));

        assert!(resolve_confined_path(&root, "../secret.txt").is_err());
        assert!(resolve_confined_path(&root, "/etc/passwd").is_err());

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&outside, root.join("leak.txt")).unwrap();
            assert!(resolve_confined_path(&root, "leak.txt").is_err());
        }
    }

    #[test]
    fn blob_roundtrip_and_prompt_expansion_work() {
        let sandbox = tempfile::tempdir().unwrap();
        let blobs = sandbox.path().join("blobs");
        let uploaded = save_blob(&blobs, b"png-bytes", "image/png").unwrap();
        assert!(uploaded.blob_id.starts_with("blob_"));
        assert_eq!(uploaded.size_bytes, 9);

        let mut cmd = serde_json::json!({
            "type": "prompt",
            "message": "look at this",
            "blobIds": [uploaded.blob_id],
        });
        expand_command_blob_ids(&blobs, &mut cmd).unwrap();
        assert!(cmd.get("blobIds").is_none());
        let images = cmd["images"].as_array().unwrap();
        assert_eq!(images.len(), 1);
        assert_eq!(images[0]["mimeType"], "image/png");
    }

    #[test]
    fn read_capped_file_bounds_memory_while_reporting_full_length() {
        let sandbox = tempfile::tempdir().unwrap();
        let file_path = sandbox.path().join("huge.txt");
        let payload = vec![b'a'; 64 * 1024];
        fs::write(&file_path, &payload).unwrap();

        let (buf, real_len) = read_capped_file(&file_path, 1024).unwrap();
        assert_eq!(buf.len(), 1025);
        assert_eq!(real_len, 64 * 1024);
    }

    #[tokio::test]
    async fn read_file_content_bounded_caps_multibyte_utf8_and_rejects_binary() {
        let sandbox = tempfile::tempdir().unwrap();
        let utf8_path = sandbox.path().join("utf8.txt");
        let content = "🦀你好世界\n".repeat(200);
        fs::write(&utf8_path, &content).unwrap();

        // Cap at 25 bytes (mid-codepoint of "🦀你好世界\n" = 14 bytes/line).
        let bounded = read_file_content_bounded(&utf8_path, 25).await.unwrap();
        assert!(bounded.truncated);
        assert!(bounded.content.len() <= 25);
        assert!(!bounded.content.contains('\u{FFFD}'));

        // Small cap larger than file returns full content with truncated == false.
        let small_path = sandbox.path().join("small.txt");
        fs::write(&small_path, "alpha\nbeta\n").unwrap();
        let full = read_file_content_bounded(&small_path, 1024).await.unwrap();
        assert!(!full.truncated);
        assert_eq!(full.content, "alpha\nbeta");
        assert_eq!(full.total_lines, 2);

        // Binary / invalid UTF-8 is rejected even under bounded read.
        let bin_path = sandbox.path().join("bad.bin");
        fs::write(&bin_path, [0xff, 0xfe, 0x00, 0x41]).unwrap();
        assert!(read_file_content_bounded(&bin_path, 64).await.is_err());
    }

    #[tokio::test]
    async fn discover_projects_caches_results_and_invalidates_on_event() {
        let sandbox = tempfile::tempdir().unwrap();
        let agent_dir = sandbox.path().join("agent");
        let root_a = sandbox.path().join("root_a");
        let root_b = sandbox.path().join("root_b");
        fs::create_dir_all(&agent_dir).unwrap();
        fs::create_dir_all(&root_a).unwrap();
        fs::create_dir_all(&root_b).unwrap();

        let cfg = pi_coding::Config::new(root_a.clone(), agent_dir.clone());
        let interactive = InteractiveSessionManager::new_standalone(cfg).unwrap();

        // Initial scan caches `[root_a]` when `allowed_roots` is empty.
        let initial = discover_projects(&interactive, &[]).await;
        assert_eq!(initial.len(), 1);

        // Write a new `.jsonl` session pointing to `root_b` directly on disk without invalidating:
        // within the 5s cache TTL, `discover_projects` serves from the RwLock cache without rescanning.
        let sessions_dir = interactive.sessions_dir().to_path_buf();
        fs::create_dir_all(&sessions_dir).unwrap();
        let new_jsonl = sessions_dir.join("added.jsonl");
        fs::write(
            &new_jsonl,
            serde_json::to_vec(&serde_json::json!({
                "kind": "header",
                "version": 4,
                "id": "sess-added",
                "createdAt": 1700000000000_i64,
                "cwd": root_b,
            }))
            .unwrap(),
        )
        .unwrap();

        let cached = discover_projects(&interactive, &[]).await;
        assert_eq!(
            cached.len(),
            1,
            "expected cached project list before event invalidation"
        );

        // Explicit event invalidation immediately refreshes the discovered projects list.
        interactive.invalidate_discovered_projects_cache().await;
        let refreshed = discover_projects(&interactive, &[]).await;
        assert_eq!(refreshed.len(), 2);

        // Non-empty `allowed_roots` strictly filters out `root_b`.
        let confined = discover_projects(&interactive, std::slice::from_ref(&root_a)).await;
        assert_eq!(confined.len(), 1);
        assert_eq!(confined[0].root_path, fs::canonicalize(&root_a).unwrap());
    }
}
