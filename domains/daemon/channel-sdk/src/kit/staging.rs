//! Private `0700`/`0600` attachment staging directory with symlink guards and TTL GC.

use std::fs::{self, DirBuilder, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use thiserror::Error;
use uuid::Uuid;

/// Default retention TTL for staged inbound/outbound channel attachments (24 hours).
pub const DEFAULT_ATTACHMENT_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// Default maximum staged attachment size (20 MiB).
pub const DEFAULT_MAX_STAGED_BYTES: usize = 20 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum StagingError {
    #[error("attachment staging path is insecure: {0}")]
    InsecurePath(String),
    #[error("attachment exceeds maximum staged size of {max_bytes} bytes (got {actual_bytes})")]
    TooLarge {
        max_bytes: usize,
        actual_bytes: usize,
    },
    #[error("attachment staging I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Metadata describing one file persisted inside [`AttachmentStageDir`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedAttachment {
    pub path: PathBuf,
    pub size_bytes: usize,
}

/// Private `0700` staging directory creating `0600` attachment files and pruning expired files.
#[derive(Debug, Clone)]
pub struct AttachmentStageDir {
    root: PathBuf,
    max_bytes: usize,
}

impl AttachmentStageDir {
    /// Opens or creates `root`, verifying it is not a symlink and enforcing `0700` permissions.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, StagingError> {
        let root = root.into();
        if let Ok(meta) = fs::symlink_metadata(&root) {
            if meta.file_type().is_symlink() {
                return Err(StagingError::InsecurePath(format!(
                    "staging root {} must not be a symlink",
                    root.display()
                )));
            }
            if !meta.is_dir() {
                return Err(StagingError::InsecurePath(format!(
                    "staging root {} is not a directory",
                    root.display()
                )));
            }
        } else {
            fs::create_dir_all(&root)?;
        }
        enforce_dir_mode(&root)?;
        Ok(Self {
            root,
            max_bytes: DEFAULT_MAX_STAGED_BYTES,
        })
    }

    pub fn with_max_bytes(mut self, max_bytes: usize) -> Self {
        self.max_bytes = max_bytes.max(1);
        self
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Writes `bytes` into a freshly-named `0600` file inside `root`, sanitizing `file_name`.
    pub fn stage_bytes(
        &self,
        file_name: Option<&str>,
        bytes: &[u8],
    ) -> Result<StagedAttachment, StagingError> {
        if bytes.len() > self.max_bytes {
            return Err(StagingError::TooLarge {
                max_bytes: self.max_bytes,
                actual_bytes: bytes.len(),
            });
        }
        let suffix = file_name
            .map(sanitize_file_name)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "attachment.bin".to_owned());
        let unique_name = format!("{}-{suffix}", Uuid::now_v7());
        let path = self.root.join(unique_name);

        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600);
        }
        let mut file = opts.open(&path)?;
        file.write_all(bytes)?;
        file.flush()?;
        enforce_file_mode(&path)?;

        Ok(StagedAttachment {
            path,
            size_bytes: bytes.len(),
        })
    }

    /// Removes regular staged files whose modification timestamp is older than `now - ttl`.
    pub fn prune_expired(&self, now: SystemTime, ttl: Duration) -> Result<usize, StagingError> {
        let mut removed = 0usize;
        let entries = match fs::read_dir(&self.root) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(err) => return Err(StagingError::Io(err)),
        };

        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            let meta = match fs::symlink_metadata(&path) {
                Ok(meta) => meta,
                Err(_) => continue,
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
}

/// Ensures `dir` exists as a real non-symlink directory with `0700` permissions on Unix.
pub fn ensure_private_dir(dir: &Path) -> std::io::Result<()> {
    if let Ok(meta) = fs::symlink_metadata(dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!(
                    "attachment directory `{}` is not a real directory",
                    dir.display()
                ),
            ));
        }
    } else {
        let mut builder = DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            builder.mode(0o700);
        }
        builder.create(dir)?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Atomically persists `bytes` as `file_name` inside `target_dir` (under `root_dir`)
/// with `0700` directories, `0600` file permissions, and symlink-overwrite rejection.
pub fn persist_private_file(
    root_dir: &Path,
    target_dir: &Path,
    file_name: &str,
    bytes: &[u8],
) -> std::io::Result<PathBuf> {
    ensure_private_dir(root_dir)?;
    ensure_private_dir(target_dir)?;

    let target_path = target_dir.join(file_name);
    if target_path.parent() != Some(target_dir) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "sanitized attachment path escaped target directory",
        ));
    }

    let temp_name = format!(".tmp_{}", Uuid::now_v7());
    let temp_path = target_dir.join(temp_name);

    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }

    let mut file = options.open(&temp_path)?;
    if let Err(error) = file.write_all(bytes).and_then(|()| file.flush()) {
        drop(file);
        let _ = fs::remove_file(&temp_path);
        return Err(error);
    }
    drop(file);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(&temp_path, fs::Permissions::from_mode(0o600))?;
    }

    if let Ok(meta) = fs::symlink_metadata(&target_path)
        && meta.file_type().is_symlink()
    {
        let _ = fs::remove_file(&temp_path);
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "refusing to overwrite symlink attachment target",
        ));
    }

    fs::rename(&temp_path, &target_path)?;
    Ok(target_path)
}

fn sanitize_file_name(raw: &str) -> String {
    let base = Path::new(raw)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("");
    let cleaned: String = base
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        .take(64)
        .collect();
    cleaned.trim_start_matches('.').to_owned()
}

fn enforce_dir_mode(path: &Path) -> Result<(), StagingError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn enforce_file_mode(path: &Path) -> Result<(), StagingError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stages_with_private_permissions_and_prunes_expired_files() {
        let dir = tempfile::tempdir().unwrap();
        let stage = AttachmentStageDir::open(dir.path().join("staged")).unwrap();
        let item = stage
            .stage_bytes(Some("../../etc/passwd.png"), b"hello-bytes")
            .unwrap();
        assert!(item.path.starts_with(stage.root()));
        assert!(item.path.to_string_lossy().ends_with("passwd.png"));
        assert_eq!(item.size_bytes, 11);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let dir_mode = fs::metadata(stage.root()).unwrap().permissions().mode() & 0o777;
            let file_mode = fs::metadata(&item.path).unwrap().permissions().mode() & 0o777;
            assert_eq!(dir_mode, 0o700);
            assert_eq!(file_mode, 0o600);
        }

        assert_eq!(
            stage
                .prune_expired(SystemTime::now(), DEFAULT_ATTACHMENT_TTL)
                .unwrap(),
            0
        );
        assert_eq!(
            stage
                .prune_expired(
                    SystemTime::now() + Duration::from_secs(25 * 3600),
                    DEFAULT_ATTACHMENT_TTL
                )
                .unwrap(),
            1
        );
        assert!(!item.path.exists());
    }

    #[test]
    fn rejects_oversized_attachment() {
        let dir = tempfile::tempdir().unwrap();
        let stage = AttachmentStageDir::open(dir.path().join("staged"))
            .unwrap()
            .with_max_bytes(4);
        assert!(matches!(
            stage.stage_bytes(Some("big.bin"), b"12345"),
            Err(StagingError::TooLarge {
                max_bytes: 4,
                actual_bytes: 5
            })
        ));
    }
}
