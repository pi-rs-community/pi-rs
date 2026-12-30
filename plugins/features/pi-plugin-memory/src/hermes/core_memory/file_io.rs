//! Atomic file publishing, conflict detection, drift backup guards, recovery pruning, and legacy root migration.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use pi_core::time::unix_timestamp_ms as now_ms;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use super::entries::{MemoryResult, decode_entry, failure_result, parse_entries};
use crate::hermes::config::{ENTRY_DELIMITER, char_len};
use crate::hermes::model::MemoryTarget;

pub(crate) const MAX_EXTERNAL_WRITE_RETRIES: usize = 2;
const RECOVERY_ACTIVE_GRACE_MS: i64 = 7 * 24 * 60 * 60 * 1_000;
const RECOVERY_MAX_COUNT: usize = 32;
const RECOVERY_MAX_BYTES: u64 = 64 * 1024 * 1024;
const ARCHIVE_MAX_AGE_MS: i64 = 30 * 24 * 60 * 60 * 1_000;
const SHARED_MEMORY_EXCLUSIONS: &[&str] = &["hermes", "wiki-store", "local-dream-state.json"];

pub(crate) struct MemoryFileSnapshot {
    pub(crate) raw: String,
    pub(crate) bytes: Vec<u8>,
    pub(crate) fingerprint: String,
}

#[derive(Debug)]
pub(crate) enum PublishError {
    Conflict,
    Io(std::io::Error),
}

impl From<std::io::Error> for PublishError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

pub(crate) fn absolutize(base: &Path, path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        base.join(path)
    }
}

pub(crate) fn hash_bytes(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

pub(crate) fn fingerprint(path: &Path) -> Result<String, std::io::Error> {
    match fs::read(path) {
        Ok(raw) => Ok(hash_bytes(&raw)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok("missing".to_string()),
        Err(err) => Err(err),
    }
}

pub(crate) fn read_entries(path: &Path) -> Result<Vec<String>, std::io::Error> {
    let mut raw = String::new();
    match File::open(path) {
        Ok(mut file) => {
            file.read_to_string(&mut raw)?;
            Ok(parse_entries(&raw))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

pub(crate) fn read_memory_snapshot(path: &Path) -> Result<MemoryFileSnapshot, std::io::Error> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(MemoryFileSnapshot {
                raw: String::new(),
                bytes: Vec::new(),
                fingerprint: "missing".to_string(),
            });
        }
        Err(err) => return Err(err),
    };
    let fingerprint = hash_bytes(&bytes);
    let raw = std::str::from_utf8(&bytes)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    Ok(MemoryFileSnapshot {
        raw: raw.strip_prefix('\u{feff}').unwrap_or(raw).to_string(),
        bytes,
        fingerprint,
    })
}

pub(crate) fn unreadable_file_result(path: &Path, error: &std::io::Error) -> MemoryResult {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("memory file");
    failure_result(format!(
        "Refusing to write {name} because the existing file could not be read without data loss ({error})."
    ))
}

pub(crate) fn external_drift_result(
    target: MemoryTarget,
    path: &Path,
    snapshot: &MemoryFileSnapshot,
    limit: usize,
) -> Option<MemoryResult> {
    if snapshot.raw.trim().is_empty() {
        return None;
    }
    let entries = parse_entries(&snapshot.raw);
    let oversized = entries
        .iter()
        .map(|e| char_len(&decode_entry(e).text))
        .max()
        .unwrap_or(0)
        > limit;
    if snapshot.raw.trim() == entries.join(ENTRY_DELIMITER) && !oversized {
        return None;
    }
    let backup_display = write_drift_backup(path, &snapshot.bytes)
        .unwrap_or_else(|err| format!("{}.bak (BACKUP FAILED: {err})", path.display()));
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("memory file");
    Some(MemoryResult {
        success: false,
        target: Some(target),
        error: Some(format!(
            "Refusing to write {name}: external content drift detected. Snapshot saved to {backup_display}."
        )),
        drift_backup: Some(backup_display),
        remediation: Some("Inspect the .bak file, integrate entries with memory(action=add), and restore a clean §-delimited file.".into()),
        ..MemoryResult::default()
    })
}

fn write_drift_backup(path: &Path, bytes: &[u8]) -> Result<String, std::io::Error> {
    let base = format!("{}.bak.{}", path.display(), now_ms());
    for seq in 0..=100u8 {
        let backup = if seq == 0 {
            PathBuf::from(&base)
        } else {
            PathBuf::from(format!("{base}.{seq}"))
        };
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&backup)
        {
            Ok(mut file) => {
                file.write_all(bytes)?;
                file.sync_all()?;
                return Ok(backup.display().to_string());
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "could not allocate drift backup",
    ))
}

pub(crate) fn write_entries(
    path: &Path,
    entries: &[String],
    expected_before: &str,
) -> Result<String, PublishError> {
    let parent = path.parent().expect("memory path has parent");
    fs::create_dir_all(parent)?;
    let mut temp = NamedTempFile::new_in(parent)?;
    let content = entries.join(ENTRY_DELIMITER);
    temp.write_all(content.as_bytes())?;
    temp.as_file_mut().sync_all()?;
    if fingerprint(path)? != expected_before {
        return Err(PublishError::Conflict);
    }
    prune_recovery_files(path, fs::metadata(path).map_or(0, |m| m.len()));

    if expected_before == "missing" {
        match fs::hard_link(temp.path(), path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                return Err(PublishError::Conflict);
            }
            Err(err) => return Err(err.into()),
        }
    } else {
        let recovery = recovery_path(path, "recovery");
        match fs::rename(path, &recovery) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Err(PublishError::Conflict);
            }
            Err(err) => return Err(err.into()),
        }
        if fingerprint(&recovery)? != expected_before {
            restore_displaced(&recovery, path)?;
            return Err(PublishError::Conflict);
        }
        if let Err(err) = fs::hard_link(temp.path(), path) {
            restore_displaced(&recovery, path)?;
            return Err(if err.kind() == std::io::ErrorKind::AlreadyExists {
                PublishError::Conflict
            } else {
                err.into()
            });
        }
        if fingerprint(&recovery)? != expected_before {
            if path.exists() && same_file::is_same_file(temp.path(), path).unwrap_or(false) {
                let _ = fs::rename(path, recovery_path(path, "conflict-local"));
            }
            restore_displaced(&recovery, path)?;
            return Err(PublishError::Conflict);
        }
    }

    let expected_after = hash_bytes(content.as_bytes());
    let published = fingerprint(path)?;
    if published != expected_after {
        return Err(PublishError::Conflict);
    }
    prune_recovery_files(path, 0);
    Ok(published)
}

fn restore_displaced(recovery: &Path, path: &Path) -> Result<(), std::io::Error> {
    if path.exists() {
        return Ok(());
    }
    match fs::hard_link(recovery, path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(err) => Err(err),
    }
}

fn recovery_path(path: &Path, kind: &str) -> PathBuf {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("memory");
    path.with_file_name(format!(
        ".{name}.{kind}-{}-{}",
        now_ms(),
        uuid::Uuid::new_v4()
    ))
}

pub(crate) fn prune_recovery_files(path: &Path, upcoming_bytes: u64) {
    let (Some(parent), Some(file_name)) =
        (path.parent(), path.file_name().and_then(|n| n.to_str()))
    else {
        return;
    };
    let list_kind = |kind: &str| -> Vec<(PathBuf, fs::Metadata)> {
        let mut out: Vec<_> = fs::read_dir(parent)
            .ok()
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .filter_map(|e| {
                is_recovery_artifact_name(e.file_name().to_str()?, file_name, kind)?;
                let meta = fs::symlink_metadata(e.path()).ok()?;
                (!meta.file_type().is_symlink() && meta.is_file()).then_some((e.path(), meta))
            })
            .collect();
        out.sort_by_key(|a| std::cmp::Reverse(a.1.modified().ok()));
        out
    };

    let active_cutoff = now_ms().saturating_sub(RECOVERY_ACTIVE_GRACE_MS);
    let byte_limit = RECOVERY_MAX_BYTES.saturating_sub(upcoming_bytes);
    let (mut kept, mut bytes) = (0usize, 0u64);
    for (p, meta) in list_kind("recovery") {
        let ok = (modified_ms(&meta) >= active_cutoff || kept == 0)
            && kept < RECOVERY_MAX_COUNT.saturating_sub(1)
            && bytes.saturating_add(meta.len()) <= byte_limit;
        if ok {
            kept += 1;
            bytes = bytes.saturating_add(meta.len());
        } else {
            let _ = retire_recovery_file(&p, path);
        }
    }

    let archive_cutoff = now_ms().saturating_sub(ARCHIVE_MAX_AGE_MS);
    for kind in ["retired", "conflict-local"] {
        let (mut count, mut total) = (0usize, 0u64);
        for (p, meta) in list_kind(kind) {
            if modified_ms(&meta) >= archive_cutoff
                && count < RECOVERY_MAX_COUNT
                && total.saturating_add(meta.len()) <= RECOVERY_MAX_BYTES
            {
                count += 1;
                total = total.saturating_add(meta.len());
            } else {
                let _ = fs::remove_file(p);
            }
        }
    }
}

fn is_recovery_artifact_name(name: &str, file_name: &str, kind: &str) -> Option<()> {
    let (ts, id) = name
        .strip_prefix(&format!(".{file_name}.{kind}-"))?
        .split_once('-')?;
    if ts.is_empty() || !ts.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let uuid = uuid::Uuid::parse_str(id).ok()?;
    ((1..=5).contains(&uuid.get_version_num()) && uuid.get_variant() == uuid::Variant::RFC4122)
        .then_some(())
}

fn modified_ms(meta: &fs::Metadata) -> i64 {
    meta.modified()
        .ok()
        .and_then(|v| v.duration_since(std::time::UNIX_EPOCH).ok())
        .and_then(|v| i64::try_from(v.as_millis()).ok())
        .unwrap_or(0)
}

fn retire_recovery_file(recovery: &Path, file_path: &Path) -> Result<(), std::io::Error> {
    let retired = recovery_path(file_path, "retired");
    let temp = PathBuf::from(format!("{}.tmp", retired.display()));
    let snapshot = fs::read(recovery)?;
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let res = opts.open(&temp).and_then(|mut f| {
        f.write_all(&snapshot)?;
        f.sync_all()?;
        drop(f);
        fs::rename(&temp, &retired)?;
        fs::remove_file(recovery)
    });
    if res.is_err() {
        let _ = fs::remove_file(&temp);
    }
    res
}

fn is_non_symlink_dir(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|m| !m.file_type().is_symlink() && m.is_dir())
}

pub(crate) fn migrate_extension_root(
    agent_dir: &Path,
    target: &Path,
) -> Result<(), std::io::Error> {
    let legacy_hermes = agent_dir.join(crate::hermes::config::LEGACY_HERMES_MEMORY_DIR);
    if legacy_hermes != target && is_non_symlink_dir(&legacy_hermes) {
        if !target.exists() {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            if fs::rename(&legacy_hermes, target).is_err() {
                move_dir_contents(&legacy_hermes, target, &[])?;
                let _ = fs::remove_dir(&legacy_hermes);
            }
        } else {
            move_dir_contents(&legacy_hermes, target, &[])?;
            let _ = fs::remove_dir(&legacy_hermes);
        }
    }
    let legacy_flat = agent_dir.join("memory");
    if legacy_flat != target && is_non_symlink_dir(&legacy_flat) {
        let has_flat = fs::read_dir(&legacy_flat)?.filter_map(Result::ok).any(|e| {
            e.path() != target
                && !SHARED_MEMORY_EXCLUSIONS.contains(&e.file_name().to_string_lossy().as_ref())
        });
        if has_flat {
            move_dir_contents(&legacy_flat, target, SHARED_MEMORY_EXCLUSIONS)?;
            let _ = fs::remove_dir(&legacy_flat);
        }
    }
    Ok(())
}

fn move_dir_contents(src: &Path, dst: &Path, excluded: &[&str]) -> Result<(), std::io::Error> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)?.collect::<Result<Vec<_>, _>>()? {
        let name = entry.file_name();
        let text = name.to_string_lossy();
        if entry.path() == dst
            || excluded.contains(&text.as_ref())
            || matches!(
                text.as_ref(),
                "sessions.db" | "sessions.db-wal" | "sessions.db-shm"
            )
        {
            continue;
        }
        let from = entry.path();
        let to = dst.join(&name);
        if to.exists() {
            if entry.file_type()?.is_dir() && to.is_dir() {
                move_dir_contents(&from, &to, &[])?;
                let _ = fs::remove_dir(&from);
            }
            continue;
        }
        if let Err(err) = fs::rename(&from, &to) {
            if entry.file_type()?.is_file() {
                fs::copy(&from, &to).map_err(|_| err)?;
                fs::remove_file(&from)?;
            } else if entry.file_type()?.is_dir() {
                move_dir_contents(&from, &to, &[]).map_err(|_| err)?;
                let _ = fs::remove_dir(&from);
            } else {
                return Err(err);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hermes::config::MEMORY_FILE;

    #[test]
    fn recovery_overflow_is_retired_and_unrecognized_sidecars_are_untouched() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join(MEMORY_FILE);
        fs::write(&path, "current").unwrap();
        for index in 0..RECOVERY_MAX_COUNT + 2 {
            fs::write(
                recovery_path(&path, "recovery"),
                format!("snapshot-{index}"),
            )
            .unwrap();
        }
        let unrelated = root
            .path()
            .join(format!(".{MEMORY_FILE}.recovery-not-hermes"));
        fs::write(&unrelated, "leave me alone").unwrap();
        prune_recovery_files(&path, 0);
        let names: Vec<_> = fs::read_dir(root.path())
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert!(
            names
                .iter()
                .filter(|n| is_recovery_artifact_name(n, MEMORY_FILE, "recovery").is_some())
                .count()
                < RECOVERY_MAX_COUNT
        );
        assert!(
            names
                .iter()
                .any(|n| n.starts_with(&format!(".{MEMORY_FILE}.retired-")))
        );
        assert_eq!(fs::read_to_string(unrelated).unwrap(), "leave me alone");
    }

    #[test]
    fn migrate_extension_root_consolidates_legacy_pi_hermes_memory_and_preserves_wiki_store() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let legacy_hermes = agent.join("pi-hermes-memory");
        let wiki_store = agent.join("memory").join("wiki-store");
        let target = agent.join("memory").join("hermes");
        fs::create_dir_all(legacy_hermes.join("skills/demo")).unwrap();
        fs::create_dir_all(&wiki_store).unwrap();
        fs::write(legacy_hermes.join("MEMORY.md"), "legacy hermes memory").unwrap();
        fs::write(legacy_hermes.join("USER.md"), "legacy hermes user").unwrap();
        fs::write(legacy_hermes.join("skills/demo/SKILL.md"), "skill body").unwrap();
        fs::write(
            wiki_store.join("current-revision.json"),
            r#"{"revision":1}"#,
        )
        .unwrap();

        migrate_extension_root(&agent, &target).unwrap();

        assert!(!legacy_hermes.exists());
        assert_eq!(
            fs::read_to_string(target.join("MEMORY.md")).unwrap(),
            "legacy hermes memory"
        );
        assert_eq!(
            fs::read_to_string(target.join("USER.md")).unwrap(),
            "legacy hermes user"
        );
        assert_eq!(
            fs::read_to_string(target.join("skills/demo/SKILL.md")).unwrap(),
            "skill body"
        );
        assert_eq!(
            fs::read_to_string(wiki_store.join("current-revision.json")).unwrap(),
            r#"{"revision":1}"#
        );
    }

    #[test]
    fn migrate_extension_root_handles_flat_memory_root_without_touching_wiki_store() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let flat_memory = agent.join("memory");
        let wiki_store = flat_memory.join("wiki-store");
        let target = flat_memory.join("hermes");
        fs::create_dir_all(&wiki_store).unwrap();
        fs::write(flat_memory.join("MEMORY.md"), "ancient flat memory").unwrap();
        fs::write(
            wiki_store.join("current-revision.json"),
            r#"{"revision":2}"#,
        )
        .unwrap();

        migrate_extension_root(&agent, &target).unwrap();

        assert!(!flat_memory.join("MEMORY.md").exists());
        assert_eq!(
            fs::read_to_string(target.join("MEMORY.md")).unwrap(),
            "ancient flat memory"
        );
        assert_eq!(
            fs::read_to_string(wiki_store.join("current-revision.json")).unwrap(),
            r#"{"revision":2}"#
        );
    }
}
