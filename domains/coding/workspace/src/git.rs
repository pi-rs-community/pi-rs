//! Confined Git status, branch, diff, hunk-staging, commit, and worktree inspection helpers
//! shared across coding workspace services and `pi-daemon` Remote Gateway.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

/// Default byte cap for Git diff responses (512 KiB).
pub const DEFAULT_MAX_DIFF_BYTES: usize = 512 * 1024;
/// Hard ceiling for Git diff responses (4 MiB).
pub const HARD_MAX_DIFF_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum GitWorkspaceError {
    #[error("{0}")]
    InvalidInput(String),
    #[error("git workspace I/O error: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitFileStatus {
    pub path: String,
    pub index_status: String,
    pub worktree_status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitStatusInfo {
    pub is_git_repo: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default)]
    pub files: Vec<GitFileStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitBranchesInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_branch: Option<String>,
    pub default_base_ref: String,
    #[serde(default)]
    pub branches: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitBranchFileChange {
    pub path: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_path: Option<String>,
    pub additions: usize,
    pub deletions: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitBranchChangesInfo {
    pub base_ref: String,
    #[serde(default)]
    pub files: Vec<GitBranchFileChange>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitDiffInfo {
    pub scope: String,
    pub diff: String,
    pub truncated: bool,
    pub total_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitCommitInfo {
    pub committed: bool,
    pub summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitWorktreeEntry {
    pub path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    pub is_bare: bool,
}

/// Strictly confines a relative Git path inside `root`, rejecting absolute paths,
/// leading `-` flags, `..` traversal, and escaping symlinks.
pub fn resolve_confined_git_path(root: &Path, relative: &str) -> Result<String, GitWorkspaceError> {
    let canonical_root = fs::canonicalize(root).map_err(|err| {
        GitWorkspaceError::InvalidInput(format!(
            "workspace root {} unavailable: {err}",
            root.display()
        ))
    })?;
    let trimmed = relative.trim().trim_start_matches("./");
    if trimmed.is_empty() || trimmed == "." {
        return Err(GitWorkspaceError::InvalidInput(
            "git file path must not be empty".to_owned(),
        ));
    }
    if trimmed.starts_with('-') {
        return Err(GitWorkspaceError::InvalidInput(
            "git file path must not start with '-'".to_owned(),
        ));
    }
    let rel = Path::new(trimmed);
    if rel.is_absolute() {
        return Err(GitWorkspaceError::InvalidInput(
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
                return Err(GitWorkspaceError::InvalidInput(
                    "path traversal outside workspace root is forbidden".to_owned(),
                ));
            }
        }
    }
    if normalized_parts.is_empty() {
        return Err(GitWorkspaceError::InvalidInput(
            "git file path must not be empty".to_owned(),
        ));
    }

    let joined = canonical_root.join(normalized_parts.join("/"));
    let mut probe = joined.as_path();
    loop {
        if let Ok(canonical_probe) = fs::canonicalize(probe) {
            if !canonical_probe.starts_with(&canonical_root) {
                return Err(GitWorkspaceError::InvalidInput(
                    "symlink target escapes workspace root".to_owned(),
                ));
            }
            break;
        }
        if let Ok(meta) = fs::symlink_metadata(probe)
            && meta.file_type().is_symlink()
        {
            return Err(GitWorkspaceError::InvalidInput(
                "symlink target escapes workspace root".to_owned(),
            ));
        }
        let Some(parent) = probe.parent() else {
            return Err(GitWorkspaceError::InvalidInput(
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

pub fn resolve_confined_existing_path(
    root: &Path,
    relative: &str,
) -> Result<PathBuf, GitWorkspaceError> {
    let canonical_root = fs::canonicalize(root).map_err(|err| {
        GitWorkspaceError::InvalidInput(format!(
            "workspace root {} unavailable: {err}",
            root.display()
        ))
    })?;
    let trimmed = relative.trim();
    if trimmed.is_empty() || trimmed == "." {
        return Ok(canonical_root);
    }
    let rel = Path::new(trimmed);
    if rel.is_absolute() {
        return Err(GitWorkspaceError::InvalidInput(
            "path must be relative to the workspace root".to_owned(),
        ));
    }
    for comp in rel.components() {
        match comp {
            Component::Normal(_) | Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(GitWorkspaceError::InvalidInput(
                    "path traversal outside workspace root is forbidden".to_owned(),
                ));
            }
        }
    }
    let joined = canonical_root.join(rel);
    let canonical_target = fs::canonicalize(&joined).map_err(|err| {
        GitWorkspaceError::InvalidInput(format!("path `{relative}` not found: {err}"))
    })?;
    if !canonical_target.starts_with(&canonical_root) {
        return Err(GitWorkspaceError::InvalidInput(
            "symlink target escapes workspace root".to_owned(),
        ));
    }
    Ok(canonical_target)
}

pub async fn git_status(root: &Path) -> Result<GitStatusInfo, GitWorkspaceError> {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["status", "--porcelain=v1", "-b"])
        .stdin(Stdio::null())
        .output()
        .await?;

    if !output.status.success() {
        return Ok(GitStatusInfo {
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

    Ok(GitStatusInfo {
        is_git_repo: true,
        branch,
        files,
    })
}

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

fn validate_git_ref(raw: &str) -> Result<String, GitWorkspaceError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with('-') || trimmed.contains('\0') {
        return Err(GitWorkspaceError::InvalidInput(
            "invalid git base ref".to_owned(),
        ));
    }
    Ok(trimmed.to_owned())
}

pub async fn git_branches(root: &Path) -> Result<GitBranchesInfo, GitWorkspaceError> {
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
        return Err(GitWorkspaceError::InvalidInput(format!(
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
    Ok(GitBranchesInfo {
        current_branch,
        default_base_ref,
        branches,
    })
}

pub async fn git_branch_changes(
    root: &Path,
    base: Option<&str>,
) -> Result<GitBranchChangesInfo, GitWorkspaceError> {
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
        return Err(GitWorkspaceError::InvalidInput(format!(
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

    Ok(GitBranchChangesInfo { base_ref, files })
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

pub async fn git_diff(
    root: &Path,
    scope: &str,
    file: Option<&str>,
    base: Option<&str>,
    max_bytes: Option<usize>,
) -> Result<GitDiffInfo, GitWorkspaceError> {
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

    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let stdout_pipe = child.stdout.take().ok_or_else(|| {
        GitWorkspaceError::InvalidInput("failed capturing git diff stdout".to_owned())
    })?;
    let stderr_pipe = child.stderr.take().ok_or_else(|| {
        GitWorkspaceError::InvalidInput("failed capturing git diff stderr".to_owned())
    })?;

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
        return Err(GitWorkspaceError::InvalidInput(format!(
            "git diff failed: {}",
            stderr.trim()
        )));
    }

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
            let target = resolve_confined_existing_path(root, rel_file)?;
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
    Ok(GitDiffInfo {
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

pub async fn git_apply_hunk(
    root: &Path,
    action: &str,
    patch: &str,
) -> Result<(), GitWorkspaceError> {
    let args: &[&str] = match action {
        "stage" => &["apply", "--cached", "--unidiff-zero", "-"],
        "unstage" => &["apply", "--cached", "-R", "--unidiff-zero", "-"],
        "revert" => &["apply", "-R", "--unidiff-zero", "-"],
        other => {
            return Err(GitWorkspaceError::InvalidInput(format!(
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
        return Err(GitWorkspaceError::InvalidInput(format!(
            "git apply failed: {}",
            stderr.trim()
        )));
    }
    Ok(())
}

pub async fn git_commit(
    root: &Path,
    message: &str,
    stage_all: bool,
) -> Result<GitCommitInfo, GitWorkspaceError> {
    let trimmed = message.trim();
    if trimmed.is_empty() {
        return Err(GitWorkspaceError::InvalidInput(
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
            return Err(GitWorkspaceError::InvalidInput(format!(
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
        return Err(GitWorkspaceError::InvalidInput(format!(
            "git commit failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(GitCommitInfo {
        committed: true,
        summary: String::from_utf8_lossy(&output.stdout).trim().to_owned(),
    })
}

pub async fn git_worktrees(root: &Path) -> Result<Vec<GitWorktreeEntry>, GitWorkspaceError> {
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
    let mut current: Option<GitWorktreeEntry> = None;
    for line in stdout.lines() {
        if let Some(path_str) = line.strip_prefix("worktree ") {
            if let Some(item) = current.take() {
                items.push(item);
            }
            current = Some(GitWorktreeEntry {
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
