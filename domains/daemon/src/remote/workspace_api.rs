//! Root-confined workspace, Git, file browsing, and blob attachment services for Remote Gateway.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::fs;
#[cfg(test)]
use std::io::Read as _;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use base64::Engine as _;
use pi_daemon_store::DaemonError;
use pi_plugin_workspace::{WORKSPACES_FILE_NAME, WorkspacesDocument, resolve_preset_spec};
use pi_session_store::jsonl_metadata;
use pi_workspace::git::{self as ws_git, GitWorkspaceError};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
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
/// Maximum number of `blobIds` references accepted on a single RPC command.
pub const MAX_BLOBS_PER_COMMAND: usize = 16;
/// Maximum cumulative decoded byte size across all `blobIds` expanded on a single RPC command (32 MiB).
pub const MAX_EXPANDED_BLOB_BYTES: usize = 32 * 1024 * 1024;
/// Maximum total disk quota for `<blobs_dir>` across all stored attachment blobs and metadata (512 MiB).
pub const MAX_TOTAL_BLOB_DIR_BYTES: u64 = 512 * 1024 * 1024;
/// Retention window for uploaded remote attachment blobs (24 hours).
pub const REMOTE_BLOB_TTL: Duration = Duration::from_secs(24 * 60 * 60);
/// TTL for cached workspace/project discovery before rescanning `sessions_dir`.
const DISCOVERED_PROJECTS_CACHE_TTL: Duration = Duration::from_secs(5);

static BLOB_DIR_QUOTA_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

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
    let cache_key: Vec<PathBuf> = allowed_roots.to_vec();
    let current_gen = interactive.projects_cache_generation();
    let cached_candidate = {
        let cache = interactive.projects_cache().read().await;
        cache.get(&cache_key).and_then(|cached| {
            (cached.generation == current_gen
                && cached.captured_at.elapsed() < DISCOVERED_PROJECTS_CACHE_TTL)
                .then(|| (cached.workspaces_mtime_ms, cached.projects.clone()))
        })
    };

    let agent_dir = interactive.base_config().agent_dir.clone();
    let base_cwd = interactive.base_config().cwd.clone();
    let sessions_dir = interactive.sessions_dir().to_path_buf();
    let allowed_roots_owned = cache_key.clone();

    let Ok((workspaces_mtime_ms, list, was_cache_hit)) = tokio::task::spawn_blocking(move || {
        let workspaces_path = agent_dir.join(WORKSPACES_FILE_NAME);
        let workspaces_mtime_ms = file_mtime_ms(&workspaces_path);
        if let Some((cached_mtime, cached_projects)) = cached_candidate
            && cached_mtime == workspaces_mtime_ms
        {
            return (workspaces_mtime_ms, cached_projects, true);
        }
        let discovered = discover_projects_blocking(
            &agent_dir,
            &workspaces_path,
            &base_cwd,
            &sessions_dir,
            &allowed_roots_owned,
        );
        (workspaces_mtime_ms, discovered, false)
    })
    .await
    else {
        return Vec::new();
    };

    if !was_cache_hit && interactive.projects_cache_generation() == current_gen {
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

fn discover_projects_blocking(
    agent_dir: &Path,
    workspaces_path: &Path,
    base_cwd: &Path,
    sessions_dir: &Path,
    allowed_roots: &[PathBuf],
) -> Vec<ProjectSummary> {
    let canonical_allowed = canonicalize_allowed_roots(allowed_roots);
    let enforce_allowlist = !allowed_roots.is_empty();
    let mut projects_by_id: BTreeMap<String, ProjectSummary> = BTreeMap::new();
    let mut path_to_id: HashMap<PathBuf, String> = HashMap::new();

    // 1. Named presets from `<agent_dir>/workspaces.json`.
    if let Ok(Some(doc)) = WorkspacesDocument::load_file(workspaces_path) {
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
    seed_roots.push(base_cwd.to_path_buf());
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
    for path in discover_jsonl_files(sessions_dir) {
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

fn map_git_err(err: GitWorkspaceError) -> DaemonError {
    match err {
        GitWorkspaceError::InvalidInput(msg) => DaemonError::InvalidInput(msg),
        GitWorkspaceError::Io(io) => DaemonError::Io(io),
    }
}

/// Strictly confines a relative Git path inside `root` via `pi_workspace::git`.
pub fn resolve_confined_git_path(root: &Path, relative: &str) -> Result<String, DaemonError> {
    ws_git::resolve_confined_git_path(root, relative).map_err(map_git_err)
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
    let root_owned = root.to_path_buf();
    let rel_owned = rel_path.to_owned();
    let target =
        tokio::task::spawn_blocking(move || resolve_confined_path(&root_owned, &rel_owned))
            .await
            .map_err(|err| {
                DaemonError::Io(std::io::Error::other(format!(
                    "confined path task failed: {err}"
                )))
            })??;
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

/// Runs `git status --porcelain=v1 -b` on a confined workspace root via `pi_workspace::git`.
pub async fn git_status(workspace_id: &str, root: &Path) -> Result<GitStatusResponse, DaemonError> {
    let info = ws_git::git_status(root).await.map_err(map_git_err)?;
    Ok(GitStatusResponse {
        workspace_id: workspace_id.to_owned(),
        is_git_repo: info.is_git_repo,
        branch: info.branch,
        files: info
            .files
            .into_iter()
            .map(|f| GitFileStatus {
                path: f.path,
                index_status: f.index_status,
                worktree_status: f.worktree_status,
                original_path: f.original_path,
            })
            .collect(),
    })
}

/// Resolves the repository's default base ref (`origin/HEAD` -> `main` -> `master` -> `HEAD`).
pub async fn resolve_default_base_ref(root: &Path) -> String {
    ws_git::resolve_default_base_ref(root).await
}

/// Lists local and remote-tracking branches along with current branch and resolved default base ref.
pub async fn git_branches(
    workspace_id: &str,
    root: &Path,
) -> Result<GitBranchesResponse, DaemonError> {
    let info = ws_git::git_branches(root).await.map_err(map_git_err)?;
    Ok(GitBranchesResponse {
        workspace_id: workspace_id.to_owned(),
        current_branch: info.current_branch,
        default_base_ref: info.default_base_ref,
        branches: info.branches,
    })
}

/// Returns the list of files changed between `<base>...HEAD` with per-file line stats.
pub async fn git_branch_changes(
    workspace_id: &str,
    root: &Path,
    base: Option<&str>,
) -> Result<GitBranchChangesResponse, DaemonError> {
    let info = ws_git::git_branch_changes(root, base)
        .await
        .map_err(map_git_err)?;
    Ok(GitBranchChangesResponse {
        workspace_id: workspace_id.to_owned(),
        base_ref: info.base_ref,
        files: info
            .files
            .into_iter()
            .map(|f| GitBranchFileChange {
                path: f.path,
                status: f.status,
                original_path: f.original_path,
                additions: f.additions,
                deletions: f.deletions,
            })
            .collect(),
    })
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
    let info = ws_git::git_diff(root, scope, file, base, max_bytes)
        .await
        .map_err(map_git_err)?;
    Ok(GitDiffResponse {
        workspace_id: workspace_id.to_owned(),
        scope: info.scope,
        diff: info.diff,
        truncated: info.truncated,
        total_bytes: info.total_bytes,
    })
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
    ws_git::git_apply_hunk(root, action, patch)
        .await
        .map_err(map_git_err)
}

/// Commits staged (or all tracked when `stage_all == true`) changes in `root`.
pub async fn git_commit(
    root: &Path,
    message: &str,
    stage_all: bool,
) -> Result<GitCommitResponse, DaemonError> {
    let info = ws_git::git_commit(root, message, stage_all)
        .await
        .map_err(map_git_err)?;
    Ok(GitCommitResponse {
        committed: info.committed,
        summary: info.summary,
    })
}

/// Lists Git worktrees for the repository containing `root`.
pub async fn git_worktrees(root: &Path) -> Result<Vec<GitWorktreeItem>, DaemonError> {
    let items = ws_git::git_worktrees(root).await.map_err(map_git_err)?;
    Ok(items
        .into_iter()
        .map(|wt| GitWorktreeItem {
            path: wt.path,
            branch: wt.branch,
            head: wt.head,
            is_bare: wt.is_bare,
        })
        .collect())
}

/// Removes expired attachment files inside `blobs_dir` whose modification time is older than `ttl`.
pub fn prune_expired_blobs(
    blobs_dir: &Path,
    now: SystemTime,
    ttl: Duration,
) -> Result<usize, DaemonError> {
    let entries = match fs::read_dir(blobs_dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(DaemonError::Io(err)),
    };
    let mut removed = 0usize;
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.file_type().is_file() {
            continue;
        }
        let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        let age = now.duration_since(modified).unwrap_or(Duration::ZERO);
        if age >= ttl && fs::remove_file(&path).is_ok() {
            removed += 1;
        }
    }
    Ok(removed)
}

fn blob_dir_total_bytes(blobs_dir: &Path) -> Result<u64, DaemonError> {
    let entries = match fs::read_dir(blobs_dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(DaemonError::Io(err)),
    };
    let mut total = 0u64;
    for entry in entries {
        let entry = entry?;
        let Ok(meta) = fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if meta.file_type().is_file() {
            total = total.saturating_add(meta.len());
        }
    }
    Ok(total)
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

    let blob_id = format!("blob_{}", Uuid::now_v7().simple());
    let digest = Sha256::digest(bytes);
    let mut sha256 = String::with_capacity(64);
    for byte in digest {
        let _ = write!(sha256, "{byte:02x}");
    }
    let meta = serde_json::json!({
        "blobId": blob_id,
        "mimeType": mime,
        "sizeBytes": bytes.len(),
        "sha256": sha256,
    });
    let meta_bytes = serde_json::to_vec(&meta).unwrap_or_default();
    let incoming_bytes = (bytes.len() as u64).saturating_add(meta_bytes.len() as u64);

    let _quota_guard = BLOB_DIR_QUOTA_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    fs::create_dir_all(blobs_dir)?;

    let mut current_bytes = blob_dir_total_bytes(blobs_dir)?;
    if current_bytes.saturating_add(incoming_bytes) > MAX_TOTAL_BLOB_DIR_BYTES {
        let _ = prune_expired_blobs(blobs_dir, SystemTime::now(), REMOTE_BLOB_TTL);
        current_bytes = blob_dir_total_bytes(blobs_dir)?;
    }
    if current_bytes.saturating_add(incoming_bytes) > MAX_TOTAL_BLOB_DIR_BYTES {
        return Err(DaemonError::InvalidInput(format!(
            "remote blob directory exceeds maximum quota ({MAX_TOTAL_BLOB_DIR_BYTES} bytes)"
        )));
    }

    let data_path = blobs_dir.join(format!("{blob_id}.bin"));
    let meta_path = blobs_dir.join(format!("{blob_id}.json"));
    fs::write(&data_path, bytes)?;
    if let Err(err) = fs::write(&meta_path, &meta_bytes) {
        let _ = fs::remove_file(&data_path);
        return Err(DaemonError::Io(err));
    }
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
/// `pi-rpc` `images` base64 entries, enforcing [`MAX_BLOBS_PER_COMMAND`] and
/// [`MAX_EXPANDED_BLOB_BYTES`] on raw decoded sizes *before* reading or base64-encoding data.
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
    if ids.len() > MAX_BLOBS_PER_COMMAND {
        return Err(DaemonError::InvalidInput(format!(
            "`blobIds` count ({}) exceeds maximum ({MAX_BLOBS_PER_COMMAND})",
            ids.len()
        )));
    }

    // Pre-stat all referenced blobs so repeated large blob references (e.g. 2x 20 MiB > 32 MiB)
    // fail immediately before allocating decoded buffers or base64 strings.
    let mut validated_ids = Vec::with_capacity(ids.len());
    let mut prechecked_bytes = 0usize;
    for item in ids {
        let Some(blob_id) = item.as_str() else {
            return Err(DaemonError::InvalidInput(
                "every entry in `blobIds` must be a string".to_owned(),
            ));
        };
        validate_blob_id(blob_id)?;
        let data_path = blobs_dir.join(format!("{blob_id}.bin"));
        let meta_path = blobs_dir.join(format!("{blob_id}.json"));
        let Ok(data_meta) = fs::metadata(&data_path) else {
            return Err(DaemonError::InvalidInput(format!(
                "blob `{blob_id}` not found"
            )));
        };
        if !data_meta.is_file() || !meta_path.is_file() {
            return Err(DaemonError::InvalidInput(format!(
                "blob `{blob_id}` not found"
            )));
        }
        let raw_len = usize::try_from(data_meta.len()).unwrap_or(usize::MAX);
        prechecked_bytes = prechecked_bytes.saturating_add(raw_len);
        if prechecked_bytes > MAX_EXPANDED_BLOB_BYTES {
            return Err(DaemonError::InvalidInput(format!(
                "expanded `blobIds` payload exceeds maximum total size ({MAX_EXPANDED_BLOB_BYTES} bytes)"
            )));
        }
        validated_ids.push(blob_id);
    }

    let mut images = obj
        .get("images")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut loaded_raw_bytes = 0usize;
    for blob_id in validated_ids {
        let (mime_type, bytes) = load_blob(blobs_dir, blob_id)?;
        loaded_raw_bytes = loaded_raw_bytes.saturating_add(bytes.len());
        if loaded_raw_bytes > MAX_EXPANDED_BLOB_BYTES {
            return Err(DaemonError::InvalidInput(format!(
                "expanded `blobIds` payload exceeds maximum total size ({MAX_EXPANDED_BLOB_BYTES} bytes)"
            )));
        }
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
    fn blob_expansion_caps_and_total_directory_quota_are_enforced() {
        let sandbox = tempfile::tempdir().unwrap();
        let blobs = sandbox.path().join("blobs");
        let small = save_blob(&blobs, b"tiny-image", "image/png").unwrap();

        // > MAX_BLOBS_PER_COMMAND (17 > 16) is rejected.
        let too_many: Vec<&str> =
            std::iter::repeat_n(small.blob_id.as_str(), MAX_BLOBS_PER_COMMAND + 1).collect();
        let mut cmd_many = serde_json::json!({
            "type": "prompt",
            "message": "hi",
            "blobIds": too_many,
        });
        assert!(matches!(
            expand_command_blob_ids(&blobs, &mut cmd_many),
            Err(DaemonError::InvalidInput(_))
        ));

        // Referencing one 20 MiB blob twice (40 MiB > 32 MiB) is rejected before base64 encoding.
        let twenty_mib = vec![b'z'; MAX_BLOB_BYTES];
        let large = save_blob(&blobs, &twenty_mib, "image/png").unwrap();
        let mut cmd_twice = serde_json::json!({
            "type": "prompt",
            "message": "hi",
            "blobIds": [large.blob_id, large.blob_id],
        });
        assert!(matches!(
            expand_command_blob_ids(&blobs, &mut cmd_twice),
            Err(DaemonError::InvalidInput(_))
        ));

        // Pre-populate a dummy non-expired file near MAX_TOTAL_BLOB_DIR_BYTES to verify save_blob quota.
        let filler_path = blobs.join("quota_filler.bin");
        let filler_file = fs::File::create(&filler_path).unwrap();
        filler_file.set_len(MAX_TOTAL_BLOB_DIR_BYTES - 128).unwrap();

        let over_quota = save_blob(&blobs, &[b'a'; 1024], "image/png");
        assert!(
            matches!(over_quota, Err(DaemonError::InvalidInput(_))),
            "expected save_blob to reject upload exceeding MAX_TOTAL_BLOB_DIR_BYTES: {over_quota:?}"
        );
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
