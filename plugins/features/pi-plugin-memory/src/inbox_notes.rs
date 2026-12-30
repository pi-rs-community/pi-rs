use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::WikiMemoryError;
use crate::fs_guard::{
    atomic_write_private_file_0600, ensure_private_dir_0700, read_private_file_nofollow,
};
use crate::store::WikiMemoryStore;

pub(crate) const INBOX_NOTES_DIRNAME: &str = "inbox-notes";
const MAX_SINGLE_INBOX_NOTE_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InboxSnapshotEntry {
    pub filename: String,
    pub byte_len: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InboxSnapshot {
    #[serde(default)]
    pub entries: Vec<InboxSnapshotEntry>,
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

pub(crate) fn truncate_utf8_at_char_boundary(input: &str, max_bytes: usize) -> &str {
    if input.len() <= max_bytes {
        return input;
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    &input[..end]
}

fn format_iso_utc(now_ms: i64) -> String {
    Timestamp::from_millisecond(now_ms)
        .ok()
        .map(|ts| {
            ts.to_zoned_datetime(TimeZone::UTC)
                .strftime("%Y-%m-%dT%H:%M:%SZ")
                .to_string()
        })
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".to_owned())
}

fn sanitize_yaml_inline(raw: &str) -> String {
    raw.replace(['\r', '\n'], " ").replace('"', "'")
}

/// Saves a lightweight `0600` staging note into `<store_dir>/inbox-notes/<ts>-<id>.md`.
pub fn save_inbox_note(
    store: &WikiMemoryStore,
    topic: &str,
    content: &str,
    tags: &[String],
    session_id: Option<&str>,
    now_ms: i64,
) -> Result<PathBuf, WikiMemoryError> {
    let topic = topic.trim();
    if topic.is_empty() {
        return Err(WikiMemoryError::InvalidConfig(
            "inbox note topic must not be empty".to_owned(),
        ));
    }
    if topic.chars().count() > 120 {
        return Err(WikiMemoryError::InvalidConfig(
            "inbox note topic must be <= 120 characters".to_owned(),
        ));
    }
    let content = content.trim();
    if content.is_empty() {
        return Err(WikiMemoryError::InvalidConfig(
            "inbox note content must not be empty".to_owned(),
        ));
    }
    if content.len() > 8_192 {
        return Err(WikiMemoryError::InvalidConfig(
            "inbox note content must be <= 8192 UTF-8 bytes".to_owned(),
        ));
    }
    let scanner = crate::security::MemorySecurityScanner::global();
    if let Err(reason) = scanner.scan_content(topic) {
        return Err(WikiMemoryError::InvalidConfig(reason));
    }
    if let Err(reason) = scanner.scan_content(content) {
        return Err(WikiMemoryError::InvalidConfig(reason));
    }

    let inbox_dir = store.store_dir().join(INBOX_NOTES_DIRNAME);
    ensure_private_dir_0700(&inbox_dir, "wiki inbox-notes")?;

    let id = Uuid::now_v7().simple().to_string();
    let short_id = &id[..8];
    let ts = now_ms.max(0);
    let filename = format!("{ts}-{short_id}.md");
    let path = inbox_dir.join(filename);

    let created_iso = format_iso_utc(now_ms);
    let clean_tags: Vec<String> = tags
        .iter()
        .map(|t| sanitize_yaml_inline(t.trim()))
        .filter(|t| !t.is_empty())
        .take(16)
        .collect();

    let mut markdown = String::new();
    markdown.push_str("---\n");
    markdown.push_str(&format!("created_at: \"{created_iso}\"\n"));
    markdown.push_str(&format!("topic: \"{}\"\n", sanitize_yaml_inline(topic)));
    if let Some(sid) = session_id.map(str::trim).filter(|s| !s.is_empty()) {
        markdown.push_str(&format!("session_id: \"{}\"\n", sanitize_yaml_inline(sid)));
    }
    if !clean_tags.is_empty() {
        let joined = clean_tags
            .iter()
            .map(|t| format!("\"{t}\""))
            .collect::<Vec<_>>()
            .join(", ");
        markdown.push_str(&format!("tags: [{joined}]\n"));
    }
    markdown.push_str("---\n\n");
    markdown.push_str(content);
    markdown.push('\n');

    atomic_write_private_file_0600(&path, markdown.as_bytes())?;
    Ok(path)
}

/// Lists validated regular `.md` filenames currently inside `<store_dir>/inbox-notes/` in sorted order.
fn list_inbox_note_filenames(store_dir: &Path) -> Result<Vec<String>, WikiMemoryError> {
    let inbox_dir = store_dir.join(INBOX_NOTES_DIRNAME);
    match fs::symlink_metadata(&inbox_dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(WikiMemoryError::InsecurePath(format!(
                    "inbox-notes path {} must be a non-symlink directory",
                    inbox_dir.display()
                )));
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(WikiMemoryError::Io(err)),
    }

    let mut filenames = Vec::new();
    for entry in fs::read_dir(&inbox_dir)? {
        let entry = entry?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            return Err(WikiMemoryError::InsecurePath(format!(
                "inbox note {} must not be a symbolic link",
                path.display()
            )));
        }
        if meta.is_file()
            && path.extension().and_then(|e| e.to_str()) == Some("md")
            && let Some(name) = path.file_name().and_then(|n| n.to_str())
        {
            filenames.push(name.to_owned());
        }
    }
    filenames.sort();
    Ok(filenames)
}

/// Lists and hashes every regular `.md` file currently inside `<store_dir>/inbox-notes/`.
pub fn snapshot_inbox_notes(store_dir: &Path) -> Result<InboxSnapshot, WikiMemoryError> {
    let filenames = list_inbox_note_filenames(store_dir)?;
    if filenames.is_empty() {
        return Ok(InboxSnapshot::default());
    }
    let inbox_dir = store_dir.join(INBOX_NOTES_DIRNAME);
    let mut entries = Vec::with_capacity(filenames.len());
    for filename in filenames {
        let path = inbox_dir.join(&filename);
        let Some(bytes) =
            read_private_file_nofollow(&path, MAX_SINGLE_INBOX_NOTE_BYTES, "inbox note")?
        else {
            continue;
        };
        entries.push(InboxSnapshotEntry {
            filename,
            byte_len: bytes.len() as u64,
            sha256: sha256_hex(&bytes),
        });
    }

    Ok(InboxSnapshot { entries })
}

/// Removes ONLY those `inbox-notes/*.md` files from `snapshot` whose on-disk size and SHA-256
/// are still identical to the Phase 0 snapshot. Notes added or modified concurrently are preserved.
pub fn consume_unchanged_inbox_notes(
    store_dir: &Path,
    snapshot: &InboxSnapshot,
) -> Result<usize, WikiMemoryError> {
    let inbox_dir = store_dir.join(INBOX_NOTES_DIRNAME);
    let mut removed = 0usize;
    for entry in &snapshot.entries {
        if entry.filename.contains('/')
            || entry.filename.contains('\\')
            || entry.filename.contains("..")
        {
            continue;
        }
        let path = inbox_dir.join(&entry.filename);
        let Some(bytes) =
            read_private_file_nofollow(&path, MAX_SINGLE_INBOX_NOTE_BYTES, "inbox note")?
        else {
            continue;
        };
        if bytes.len() as u64 == entry.byte_len && sha256_hex(&bytes) == entry.sha256 {
            match fs::remove_file(&path) {
                Ok(()) => removed += 1,
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(WikiMemoryError::Io(err)),
            }
        }
    }
    Ok(removed)
}

/// Counts regular `.md` files currently awaiting Dreaming consolidation in `inbox-notes/`.
pub fn count_inbox_notes(store_dir: &Path) -> Result<usize, WikiMemoryError> {
    Ok(list_inbox_note_filenames(store_dir)?.len())
}

/// Renders a bounded wakeup prompt section summarizing pending `inbox-notes/*.md`.
pub fn render_inbox_notes_prompt_section(
    store_dir: &Path,
    max_bytes: usize,
) -> Result<Option<String>, WikiMemoryError> {
    let filenames = list_inbox_note_filenames(store_dir)?;
    if filenames.is_empty() {
        return Ok(None);
    }

    let inbox_dir = store_dir.join(INBOX_NOTES_DIRNAME);
    let mut body = String::new();
    let mut pending_count = 0usize;
    let mut truncated = false;
    for filename in &filenames {
        let path = inbox_dir.join(filename);
        let Some(bytes) =
            read_private_file_nofollow(&path, MAX_SINGLE_INBOX_NOTE_BYTES, "inbox note")?
        else {
            continue;
        };
        pending_count += 1;
        if truncated {
            continue;
        }
        let raw = String::from_utf8_lossy(&bytes);
        let block = format!("### {}\n{}\n\n", filename, raw.trim());
        if body.len().saturating_add(block.len()) > max_bytes {
            let remaining = max_bytes.saturating_sub(body.len());
            if remaining > 64 {
                body.push_str(truncate_utf8_at_char_boundary(&block, remaining));
            }
            body.push_str("\n[additional pending inbox-notes truncated; read files directly from inbox-notes/]\n");
            truncated = true;
            continue;
        }
        body.push_str(&block);
    }

    if body.trim().is_empty() {
        return Ok(None);
    }

    Ok(Some(format!(
        "## Pending Inbox Notes ({}, {} pending)\n\
         Recent unmerged notes awaiting the next Dreaming pass:\n\n{}",
        inbox_dir.display(),
        pending_count,
        body.trim_end()
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WikiMemoryConfig;

    #[test]
    fn test_consume_unchanged_inbox_notes_preserves_newly_created_and_modified_notes() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = WikiMemoryConfig::default_for_agent_dir(dir.path()).unwrap();
        let store = WikiMemoryStore::open(cfg).unwrap();

        let note_a = save_inbox_note(&store, "pulse", "fact A", &[], Some("s1"), 1_000).unwrap();
        let note_b = save_inbox_note(&store, "rust", "fact B", &[], Some("s1"), 1_001).unwrap();

        let snap = snapshot_inbox_notes(store.store_dir()).unwrap();
        assert_eq!(snap.entries.len(), 2);

        // Concurrent modification of note B and creation of note C while Dreaming runs
        std::fs::write(&note_b, "modified fact B").unwrap();
        let note_c = save_inbox_note(&store, "ci", "fact C", &[], Some("s2"), 1_002).unwrap();

        let removed = consume_unchanged_inbox_notes(store.store_dir(), &snap).unwrap();
        assert_eq!(removed, 1);
        assert!(!note_a.exists());
        assert!(note_b.exists());
        assert!(note_c.exists());
    }
}
