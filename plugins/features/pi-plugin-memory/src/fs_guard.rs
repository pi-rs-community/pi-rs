use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Component, Path, PathBuf};

use tempfile::NamedTempFile;

use crate::WikiMemoryError;

const PUBLISH_LOCK_FILENAME: &str = ".publish.lock";

/// Exclusive advisory OS lock guard on `<store_dir>/.publish.lock`.
#[derive(Debug)]
pub struct PublishLockGuard {
    _file: File,
}

impl Drop for PublishLockGuard {
    fn drop(&mut self) {
        let _ = pi_core::fs_lock::unlock(&self._file);
    }
}

pub(crate) fn user_home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .filter(|path| !path.as_os_str().is_empty())
}

fn is_filesystem_root(path: &Path) -> bool {
    path.parent().is_none()
        || path
            .components()
            .all(|c| matches!(c, Component::RootDir | Component::Prefix(_)))
}

fn is_known_os_root_symlink(path: &Path) -> bool {
    #[cfg(target_os = "macos")]
    {
        matches!(
            path.to_str(),
            Some("/var") | Some("/tmp") | Some("/etc") | Some("/var/") | Some("/tmp/")
        )
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = path;
        false
    }
}

/// Ensures no existing component along `path` (skipping macOS system `/var`/`/tmp`/`/etc` links)
/// is a symbolic link.
pub fn reject_symlink_components(path: &Path, label: &str) -> Result<(), WikiMemoryError> {
    let mut prefix = PathBuf::new();
    for component in path.components() {
        prefix.push(component.as_os_str());
        if matches!(
            component,
            Component::RootDir | Component::Prefix(_) | Component::CurDir
        ) {
            continue;
        }
        if is_known_os_root_symlink(&prefix) {
            continue;
        }
        match fs::symlink_metadata(&prefix) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(WikiMemoryError::InsecurePath(format!(
                        "{label} {} traverses symbolic link {}",
                        path.display(),
                        prefix.display()
                    )));
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => break,
            Err(err) => return Err(WikiMemoryError::Io(err)),
        }
    }
    Ok(())
}

/// Resolves and validates the Wiki store root directory (default `<agent_dir>/memory/wiki-store`).
///
/// Rejects filesystem roots, `$HOME`, `..` segments, and symlinks.
pub fn resolve_safe_store_dir(
    agent_dir: &Path,
    configured: Option<&Path>,
) -> Result<PathBuf, WikiMemoryError> {
    let home = user_home_dir();
    let candidate = match configured {
        None => agent_dir.join("memory").join("wiki-store"),
        Some(raw) => {
            if raw.as_os_str().is_empty() {
                return Err(WikiMemoryError::InvalidConfig(
                    "providers.wiki.storeDir must not be empty".to_owned(),
                ));
            }
            if raw
                .components()
                .any(|component| matches!(component, Component::ParentDir))
            {
                return Err(WikiMemoryError::InsecurePath(format!(
                    "providers.wiki.storeDir {} must not contain `..` traversal segments",
                    raw.display()
                )));
            }
            let expanded = expand_tilde(raw, home.as_deref());
            if expanded.is_absolute() {
                expanded
            } else {
                agent_dir.join(expanded)
            }
        }
    };

    if candidate
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(WikiMemoryError::InsecurePath(format!(
            "wiki store path {} must not contain `..` traversal segments",
            candidate.display()
        )));
    }
    if is_filesystem_root(&candidate) {
        return Err(WikiMemoryError::InsecurePath(format!(
            "wiki store path {} must not be the filesystem root",
            candidate.display()
        )));
    }

    reject_symlink_components(&candidate, "wiki store directory")?;

    let canonical_candidate = fs::canonicalize(&candidate).ok();
    if let Some(ref home_dir) = home {
        if candidate == *home_dir {
            return Err(WikiMemoryError::InsecurePath(format!(
                "wiki store path {} must not be the user home directory",
                candidate.display()
            )));
        }
        if let (Some(canon_cand), Ok(canon_home)) =
            (&canonical_candidate, fs::canonicalize(home_dir))
            && *canon_cand == canon_home
        {
            return Err(WikiMemoryError::InsecurePath(format!(
                "wiki store path {} resolves to the user home directory",
                candidate.display()
            )));
        }
    }

    if let Some(ref canon_cand) = canonical_candidate
        && is_filesystem_root(canon_cand)
    {
        return Err(WikiMemoryError::InsecurePath(format!(
            "wiki store path {} resolves to the filesystem root",
            candidate.display()
        )));
    }

    if let Ok(meta) = fs::symlink_metadata(&candidate)
        && !meta.is_dir()
    {
        return Err(WikiMemoryError::InsecurePath(format!(
            "wiki store path {} exists and is not a directory",
            candidate.display()
        )));
    }

    Ok(candidate)
}

pub(crate) fn expand_tilde(path: &Path, home: Option<&Path>) -> PathBuf {
    let Some(raw_str) = path.to_str() else {
        return path.to_path_buf();
    };
    if raw_str == "~" {
        return home
            .map(Path::to_path_buf)
            .unwrap_or_else(|| path.to_path_buf());
    }
    if let Some(rest) = raw_str.strip_prefix("~/")
        && let Some(home_dir) = home
    {
        return home_dir.join(rest);
    }
    path.to_path_buf()
}

/// Ensures `path` exists as a non-symlink directory with `0700` permissions on Unix.
pub fn ensure_private_dir_0700(path: &Path, label: &str) -> Result<(), WikiMemoryError> {
    reject_symlink_components(path, label)?;
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(WikiMemoryError::InsecurePath(format!(
                    "{label} directory {} must not be a symbolic link",
                    path.display()
                )));
            }
            if !meta.is_dir() {
                return Err(WikiMemoryError::InsecurePath(format!(
                    "{label} path {} is not a directory",
                    path.display()
                )));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = meta.permissions().mode() & 0o777;
                if (mode & 0o022) != 0 {
                    return Err(WikiMemoryError::InsecurePath(format!(
                        "{label} directory {} has group/world-writable permissions ({mode:04o})",
                        path.display()
                    )));
                }
                if mode != 0o700 {
                    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
                }
            }
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::NotFound => create_private_dir_recursive(path, label),
        Err(err) => Err(WikiMemoryError::Io(err)),
    }
}

fn create_private_dir_recursive(path: &Path, label: &str) -> Result<(), WikiMemoryError> {
    let mut missing = Vec::new();
    let mut cursor = Some(path);
    while let Some(dir) = cursor {
        match fs::symlink_metadata(dir) {
            Ok(meta) => {
                if meta.file_type().is_symlink() && !is_known_os_root_symlink(dir) {
                    return Err(WikiMemoryError::InsecurePath(format!(
                        "{label} ancestor {} must not be a symbolic link",
                        dir.display()
                    )));
                }
                if !meta.is_dir() {
                    return Err(WikiMemoryError::InsecurePath(format!(
                        "{label} ancestor {} is not a directory",
                        dir.display()
                    )));
                }
                break;
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                missing.push(dir.to_path_buf());
                cursor = dir.parent();
            }
            Err(err) => return Err(WikiMemoryError::Io(err)),
        }
    }

    for dir in missing.into_iter().rev() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = fs::DirBuilder::new();
            builder.mode(0o700);
            match builder.create(&dir) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
                Err(err) => return Err(WikiMemoryError::Io(err)),
            }
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
        }
        #[cfg(not(unix))]
        {
            match fs::create_dir(&dir) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
                Err(err) => return Err(WikiMemoryError::Io(err)),
            }
        }
    }
    Ok(())
}

/// Atomically writes `bytes` to `path` via `NamedTempFile::persist`, enforcing `0600` on Unix
/// and rejecting symlink targets or parent traversals.
pub fn atomic_write_private_file_0600(path: &Path, bytes: &[u8]) -> Result<(), WikiMemoryError> {
    let parent = path.parent().ok_or_else(|| {
        WikiMemoryError::InsecurePath(format!(
            "cannot atomically write file without parent directory: {}",
            path.display()
        ))
    })?;
    ensure_private_dir_0700(parent, "wiki file parent")?;

    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(WikiMemoryError::InsecurePath(format!(
                    "refusing to overwrite symbolic link {}",
                    path.display()
                )));
            }
            if !meta.is_file() {
                return Err(WikiMemoryError::InsecurePath(format!(
                    "refusing to overwrite non-regular file {}",
                    path.display()
                )));
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(WikiMemoryError::Io(err)),
    }

    let mut tmp = NamedTempFile::new_in(parent)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tmp.as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;

    let persisted = tmp
        .persist(path)
        .map_err(|err| WikiMemoryError::Io(err.error))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        persisted.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    drop(persisted);
    Ok(())
}

/// Reads a private regular file without following symlinks (`O_NOFOLLOW` on Unix), rejecting
/// group/world-writable files and files exceeding `max_bytes`.
pub fn read_private_file_nofollow(
    path: &Path,
    max_bytes: usize,
    label: &str,
) -> Result<Option<Vec<u8>>, WikiMemoryError> {
    read_file_nofollow_with_mode_mask(path, max_bytes, label, 0o022)
}

/// Reads a user-edited config file (such as `memory.json`) without following symlinks, rejecting
/// world-writable modes (`0o002`) while permitting group-writable `0664` from Linux `umask 0002`.
pub(crate) fn read_config_file_nofollow(
    path: &Path,
    max_bytes: usize,
    label: &str,
) -> Result<Option<Vec<u8>>, WikiMemoryError> {
    read_file_nofollow_with_mode_mask(path, max_bytes, label, 0o002)
}

fn read_file_nofollow_with_mode_mask(
    path: &Path,
    max_bytes: usize,
    label: &str,
    forbidden_mode_mask: u32,
) -> Result<Option<Vec<u8>>, WikiMemoryError> {
    reject_symlink_components(path, label)?;
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(WikiMemoryError::InsecurePath(format!(
                    "refusing to read {label} {}: symbolic links are not allowed",
                    path.display()
                )));
            }
            if !meta.is_file() {
                return Err(WikiMemoryError::InsecurePath(format!(
                    "refusing to read {label} {}: expected regular file",
                    path.display()
                )));
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(WikiMemoryError::Io(err)),
    }

    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
    }

    let file = match opts.open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(WikiMemoryError::Io(err)),
    };

    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(WikiMemoryError::InsecurePath(format!(
            "refusing to read {label} {}: expected regular file",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if (mode & forbidden_mode_mask) != 0 {
            let desc = if forbidden_mode_mask == 0o002 {
                "world-writable"
            } else {
                "group/world-writable"
            };
            return Err(WikiMemoryError::InsecurePath(format!(
                "{label} {} has {desc} permissions ({mode:04o})",
                path.display()
            )));
        }
    }
    #[cfg(not(unix))]
    let _ = forbidden_mode_mask;

    let limit = u64::try_from(max_bytes).unwrap_or(u64::MAX);
    if meta.len() > limit {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "{label} {} exceeds maximum size ({max_bytes} bytes)",
            path.display()
        )));
    }

    let mut buf = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(0).min(max_bytes));
    file.take(limit.saturating_add(1)).read_to_end(&mut buf)?;
    if buf.len() > max_bytes {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "{label} {} exceeds maximum size ({max_bytes} bytes)",
            path.display()
        )));
    }
    Ok(Some(buf))
}

/// Acquires an exclusive advisory OS lock on `<store_dir>/.publish.lock`.
pub fn acquire_publish_lock(store_dir: &Path) -> Result<PublishLockGuard, WikiMemoryError> {
    ensure_private_dir_0700(store_dir, "wiki store")?;
    let lock_path = store_dir.join(PUBLISH_LOCK_FILENAME);
    match fs::symlink_metadata(&lock_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(WikiMemoryError::InsecurePath(format!(
                    "publish lock {} must not be a symbolic link",
                    lock_path.display()
                )));
            }
            if !meta.is_file() {
                return Err(WikiMemoryError::InsecurePath(format!(
                    "publish lock {} must be a regular file",
                    lock_path.display()
                )));
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(WikiMemoryError::Io(err)),
    }

    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
        opts.custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
    }

    let file = opts.open(&lock_path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = file.metadata()?.permissions().mode() & 0o777;
        if mode != 0o600 {
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
    }
    pi_core::fs_lock::lock_exclusive(&file)?;
    Ok(PublishLockGuard { _file: file })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_store_dir_rejects_root_home_and_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        assert!(resolve_safe_store_dir(dir.path(), Some(Path::new("/"))).is_err());
        if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
            assert!(resolve_safe_store_dir(dir.path(), Some(&home)).is_err());
        }
        #[cfg(unix)]
        {
            let target = dir.path().join("real");
            std::fs::create_dir_all(&target).unwrap();
            let link = dir.path().join("link");
            std::os::unix::fs::symlink(&target, &link).unwrap();
            assert!(resolve_safe_store_dir(dir.path(), Some(&link)).is_err());
        }
    }

    #[test]
    fn test_atomic_write_and_read_nofollow_enforce_0600_and_reject_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let priv_dir = dir.path().join("store");
        ensure_private_dir_0700(&priv_dir, "wiki store").unwrap();
        let file = priv_dir.join("data.json");
        atomic_write_private_file_0600(&file, b"{\"ok\":true}").unwrap();
        let loaded = read_private_file_nofollow(&file, 1024, "data").unwrap();
        assert_eq!(loaded.as_deref(), Some(b"{\"ok\":true}".as_slice()));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::symlink_metadata(&priv_dir)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
            assert_eq!(
                std::fs::symlink_metadata(&file)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );

            let link = priv_dir.join("symlink.json");
            std::os::unix::fs::symlink(&file, &link).unwrap();
            assert!(read_private_file_nofollow(&link, 1024, "symlink").is_err());
            assert!(atomic_write_private_file_0600(&link, b"bad").is_err());
        }
    }

    #[test]
    fn test_publish_lock_creates_0600_lockfile() {
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("wiki-store");
        let guard = acquire_publish_lock(&store_dir).unwrap();
        let lock_path = store_dir.join(PUBLISH_LOCK_FILENAME);
        assert!(lock_path.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::symlink_metadata(&lock_path)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
        drop(guard);
    }

    #[test]
    fn test_publish_lock_drop_unlocks_immediately_even_when_spawn_holds_duplicated_ofd() {
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("wiki-store");
        let guard = acquire_publish_lock(&store_dir).unwrap();
        let transient_child_dup = guard._file.try_clone().unwrap();
        drop(guard);

        let probe = OpenOptions::new()
            .read(true)
            .write(true)
            .open(store_dir.join(PUBLISH_LOCK_FILENAME))
            .unwrap();
        assert!(
            pi_core::fs_lock::try_lock_exclusive(&probe)
                .expect("dropping PublishLockGuard must explicitly unlock the OS file description"),
            "probe must acquire exclusive lock immediately after PublishLockGuard drop"
        );
        let _ = pi_core::fs_lock::unlock(&probe);
        drop(transient_child_dup);
    }
}
