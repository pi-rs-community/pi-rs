use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::UNIX_EPOCH;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::WikiMemoryError;
use crate::config::WikiMemoryConfig;
use crate::cursors::{
    CURSORS_FILENAME, STAGING_DIRNAME, StagingRunStatus, load_staging_report, validate_run_id,
};
use crate::fs_guard::{
    PublishLockGuard, acquire_publish_lock, atomic_write_private_file_0600,
    ensure_private_dir_0700, read_private_file_nofollow, reject_symlink_components, user_home_dir,
};
use crate::inbox_notes::{
    INBOX_NOTES_DIRNAME, InboxSnapshot, consume_unchanged_inbox_notes,
    render_inbox_notes_prompt_section, snapshot_inbox_notes, truncate_utf8_at_char_boundary,
};

const CURRENT_REVISION_FILENAME: &str = "current-revision.json";
const REVISIONS_DIRNAME: &str = "revisions";
const PAGES_DIRNAME: &str = "pages";
const INDEX_FILENAME: &str = "index.md";
const MANIFEST_FILENAME: &str = "manifest.json";
const PUBLISH_LOCK_FILENAME: &str = ".publish.lock";
const CANDIDATES_DIRNAME: &str = "candidates";
const WORKSPACE_DIRNAME: &str = "workspace";
const MAX_POINTER_BYTES: usize = 64 * 1024;
const MAX_PAGE_FILE_BYTES: usize = 2 * 1024 * 1024;
const MAX_FAILED_STAGING_KEEP: usize = 5;

const LEGACY_DEFAULT_INDEX_BODY: &str = "# Personal Notes Index\n\n\
<!-- Keep this file concise (under 4 KB): one line per note file in `notes/`. -->\n\
<!-- Format: - [notes/topic.md]: One-line summary of what this note contains. -->";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CurrentRevisionPointer {
    pub revision: u64,
    pub dir: String,
    pub published_at_ms: i64,
    pub run_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RevisionManifest {
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_revision: Option<u64>,
    pub run_id: String,
    pub page_count: usize,
    pub published_at_ms: i64,
    pub sha256: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WikiPathKind {
    PublishedRevision,
    CurrentPointer,
    Cursors,
    Staging,
    PublishLock,
    InboxNotes,
    OtherStore,
    Outside,
}

impl WikiPathKind {
    /// Returns `true` for store paths that online sessions must NEVER mutate directly.
    pub fn is_online_write_protected(self) -> bool {
        matches!(
            self,
            Self::PublishedRevision
                | Self::CurrentPointer
                | Self::Cursors
                | Self::Staging
                | Self::PublishLock
        )
    }

    /// Returns `true` for store paths that online sessions may read even inside `read_only` workspaces.
    pub fn is_online_readable(self) -> bool {
        matches!(self, Self::PublishedRevision | Self::InboxNotes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileMetaStamp {
    len: u64,
    mtime_nanos: u128,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

impl FileMetaStamp {
    fn from_metadata(meta: &fs::Metadata) -> Self {
        let mtime_nanos = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_nanos());
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            Self {
                len: meta.len(),
                mtime_nanos,
                dev: meta.dev(),
                ino: meta.ino(),
            }
        }
        #[cfg(not(unix))]
        {
            Self {
                len: meta.len(),
                mtime_nanos,
            }
        }
    }
}

type InboxStampScan = (Option<FileMetaStamp>, Vec<(String, FileMetaStamp)>);

#[derive(Debug, Clone, PartialEq, Eq)]
struct WakeupPromptStamp {
    pointer_stamp: Option<FileMetaStamp>,
    rev_dir_name: Option<String>,
    index_stamp: Option<FileMetaStamp>,
    inbox_dir_stamp: Option<FileMetaStamp>,
    inbox_entries: Vec<(String, FileMetaStamp)>,
}

#[derive(Debug, Clone)]
struct CachedWakeupPrompt {
    stamp: WakeupPromptStamp,
    rendered: String,
}

#[derive(Debug, Clone)]
pub struct WikiMemoryStore {
    config: WikiMemoryConfig,
    canonical_store_dir: PathBuf,
    wakeup_cache: Arc<Mutex<Option<CachedWakeupPrompt>>>,
}

impl WikiMemoryStore {
    pub fn open(config: WikiMemoryConfig) -> Result<Self, WikiMemoryError> {
        ensure_private_dir_0700(&config.store_dir, "wiki store")?;
        ensure_private_dir_0700(&config.store_dir.join(REVISIONS_DIRNAME), "wiki revisions")?;
        ensure_private_dir_0700(
            &config.store_dir.join(INBOX_NOTES_DIRNAME),
            "wiki inbox-notes",
        )?;
        ensure_private_dir_0700(&config.store_dir.join(STAGING_DIRNAME), "wiki staging")?;
        let canonical_store_dir = fs::canonicalize(&config.store_dir)?;
        Ok(Self {
            config,
            canonical_store_dir,
            wakeup_cache: Arc::new(Mutex::new(None)),
        })
    }

    pub fn store_dir(&self) -> &Path {
        &self.config.store_dir
    }

    pub fn canonical_store_dir(&self) -> &Path {
        &self.canonical_store_dir
    }

    pub fn config(&self) -> &WikiMemoryConfig {
        &self.config
    }

    pub fn revisions_root(&self) -> PathBuf {
        self.config.store_dir.join(REVISIONS_DIRNAME)
    }

    pub fn inbox_notes_dir(&self) -> PathBuf {
        self.config.store_dir.join(INBOX_NOTES_DIRNAME)
    }

    pub fn staging_root(&self) -> PathBuf {
        self.config.store_dir.join(STAGING_DIRNAME)
    }

    pub fn current_revision(&self) -> Result<Option<CurrentRevisionPointer>, WikiMemoryError> {
        let pointer_path = self.config.store_dir.join(CURRENT_REVISION_FILENAME);
        let Some(bytes) =
            read_private_file_nofollow(&pointer_path, MAX_POINTER_BYTES, "current-revision.json")?
        else {
            return Ok(None);
        };
        let ptr: CurrentRevisionPointer = serde_json::from_slice(&bytes)?;
        if ptr.dir.contains('/') || ptr.dir.contains('\\') || ptr.dir.contains("..") {
            return Err(WikiMemoryError::Integrity(format!(
                "invalid revision directory name in current-revision.json: {:?}",
                ptr.dir
            )));
        }
        Ok(Some(ptr))
    }

    fn resolve_revision_dir(
        &self,
        ptr: &CurrentRevisionPointer,
    ) -> Result<Option<PathBuf>, WikiMemoryError> {
        let dir = self.revisions_root().join(&ptr.dir);
        match fs::symlink_metadata(&dir) {
            Ok(meta) if !meta.file_type().is_symlink() && meta.is_dir() => Ok(Some(dir)),
            Ok(_) => Err(WikiMemoryError::InsecurePath(format!(
                "revision directory {} must be a non-symlink directory",
                dir.display()
            ))),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
            Err(err) => Err(WikiMemoryError::Io(err)),
        }
    }

    pub fn current_revision_dir(&self) -> Result<Option<PathBuf>, WikiMemoryError> {
        let Some(ptr) = self.current_revision()? else {
            return Ok(None);
        };
        self.resolve_revision_dir(&ptr)
    }

    fn stat_nofollow_file(
        &self,
        path: &Path,
        label: &str,
    ) -> Result<Option<FileMetaStamp>, WikiMemoryError> {
        match fs::symlink_metadata(path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(WikiMemoryError::InsecurePath(format!(
                        "{label} {} must not be a symbolic link",
                        path.display()
                    )));
                }
                Ok(meta.is_file().then(|| FileMetaStamp::from_metadata(&meta)))
            }
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
            Err(err) => Err(WikiMemoryError::Io(err)),
        }
    }

    fn scan_inbox_stamps(&self) -> Result<InboxStampScan, WikiMemoryError> {
        let inbox_dir = self.inbox_notes_dir();
        let inbox_dir_stamp = match fs::symlink_metadata(&inbox_dir) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    return Err(WikiMemoryError::InsecurePath(format!(
                        "inbox-notes path {} must be a non-symlink directory",
                        inbox_dir.display()
                    )));
                }
                Some(FileMetaStamp::from_metadata(&meta))
            }
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok((None, Vec::new())),
            Err(err) => return Err(WikiMemoryError::Io(err)),
        };

        let mut entries = Vec::new();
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
                entries.push((name.to_owned(), FileMetaStamp::from_metadata(&meta)));
            }
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        Ok((inbox_dir_stamp, entries))
    }

    /// Counts `.md` topic pages inside the currently active published revision (`pages/**`).
    pub fn current_page_count(&self) -> Result<usize, WikiMemoryError> {
        let Some(rev_dir) = self.current_revision_dir()? else {
            return Ok(0);
        };
        let pages_dir = rev_dir.join(PAGES_DIRNAME);
        if !pages_dir.is_dir() {
            return Ok(0);
        }
        let mut files = BTreeMap::new();
        collect_regular_files(&pages_dir, &pages_dir, &mut files)?;
        Ok(files.keys().filter(|rel| rel.ends_with(".md")).count())
    }

    /// Renders bounded read-only Wiki `index.md` + `pages/` guidance + pending `inbox-notes/` for wakeup.
    pub fn render_wakeup_prompt_sections(&self) -> Result<String, WikiMemoryError> {
        let pointer_path = self.config.store_dir.join(CURRENT_REVISION_FILENAME);
        let pointer_stamp = self.stat_nofollow_file(&pointer_path, "current-revision.json")?;
        let (inbox_dir_stamp, inbox_entries) = self.scan_inbox_stamps()?;

        if let Some(cached) = self
            .wakeup_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .filter(|c| {
                c.stamp.pointer_stamp == pointer_stamp
                    && c.stamp.inbox_dir_stamp == inbox_dir_stamp
                    && c.stamp.inbox_entries == inbox_entries
            })
            .cloned()
        {
            let index_still_matches = match &cached.stamp.rev_dir_name {
                Some(rev_dir_name) => {
                    let rev_dir = self.revisions_root().join(rev_dir_name);
                    match fs::symlink_metadata(&rev_dir) {
                        Ok(meta) if !meta.file_type().is_symlink() && meta.is_dir() => {
                            let idx = rev_dir.join(INDEX_FILENAME);
                            self.stat_nofollow_file(&idx, "wiki index.md")?
                                == cached.stamp.index_stamp
                        }
                        Ok(_) => {
                            return Err(WikiMemoryError::InsecurePath(format!(
                                "revision directory {} must be a non-symlink directory",
                                rev_dir.display()
                            )));
                        }
                        Err(err) if err.kind() == ErrorKind::NotFound => false,
                        Err(err) => return Err(WikiMemoryError::Io(err)),
                    }
                }
                None => cached.stamp.index_stamp.is_none(),
            };
            if index_still_matches {
                return Ok(cached.rendered);
            }
        }

        let mut sections = Vec::new();
        let save_hint = if self.config.allow_online_inbox_notes {
            "Published Wiki files are strictly read-only; call `wiki_note_save` to record new durable notes for the next Dreaming pass."
        } else {
            "Published Wiki files are strictly read-only in this session."
        };

        let mut resolved_rev_dir_name = None;
        let mut resolved_index_stamp = None;

        if let Some(ptr) = self.current_revision()?
            && let Some(rev_dir) = self.resolve_revision_dir(&ptr)?
        {
            let index_path = rev_dir.join(INDEX_FILENAME);
            let pages_dir = rev_dir.join(PAGES_DIRNAME);
            resolved_rev_dir_name = Some(ptr.dir.clone());
            resolved_index_stamp = self.stat_nofollow_file(&index_path, "wiki index.md")?;
            let raw_bytes =
                read_private_file_nofollow(&index_path, MAX_PAGE_FILE_BYTES, "wiki index.md")?
                    .unwrap_or_default();
            let raw = String::from_utf8_lossy(&raw_bytes);
            let body = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
            let max_bytes = self.config.max_index_bytes;

            if body.trim().is_empty() {
                sections.push(format!(
                    "## Memory Wiki Index (rev-{} — Read-Only)\n\
                     Index path: `{}` (empty)\n\
                     Pages directory: `{}` — use `read`, `grep`, `find`, or `ls` on files here.\n\
                     {save_hint}",
                    ptr.revision,
                    index_path.display(),
                    pages_dir.display(),
                ));
            } else {
                let truncated = body.len() > max_bytes;
                let shown = if truncated {
                    truncate_utf8_at_char_boundary(body, max_bytes).trim_end()
                } else {
                    body.trim()
                };
                let mut rendered = format!(
                    "## Memory Wiki Index (rev-{} — Read-Only)\n\
                     Consult this index first, then use `read`, `grep`, `find`, or `ls` inside `{}` for full topic pages instead of guessing.\n\
                     {save_hint}\n\n\
                     {shown}",
                    ptr.revision,
                    pages_dir.display(),
                );
                if truncated {
                    rendered.push_str(&format!(
                        "\n\n[index.md truncated at {max_bytes} UTF-8 bytes ({} bytes total)]",
                        body.len()
                    ));
                }
                sections.push(rendered);
            }
        } else {
            sections.push(format!(
                "## Memory Wiki (Read-Only — Empty)\n\
                 No published Wiki revision exists yet under `{}`.\n\
                 {save_hint}",
                self.revisions_root().display(),
            ));
        }

        if let Some(inbox_section) = render_inbox_notes_prompt_section(
            &self.config.store_dir,
            self.config.max_inbox_notes_prompt_bytes,
        )? {
            sections.push(inbox_section);
        }

        let rendered = sections.join("\n\n");
        *self
            .wakeup_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(CachedWakeupPrompt {
            stamp: WakeupPromptStamp {
                pointer_stamp,
                rev_dir_name: resolved_rev_dir_name,
                index_stamp: resolved_index_stamp,
                inbox_dir_stamp,
                inbox_entries,
            },
            rendered: rendered.clone(),
        });
        Ok(rendered)
    }

    /// Classifies a tool path argument (normalizing `@`, `file://`, `~`, `$HOME`, lexical `..`,
    /// and ancestor canonicalization) relative to this `WikiMemoryStore`.
    pub fn classify_tool_path(&self, base_cwd: &Path, raw_path: &str) -> WikiPathKind {
        let home = user_home_dir();
        let Some(cleaned) = normalize_tool_path(raw_path, home.as_deref()) else {
            return WikiPathKind::Outside;
        };
        let Some(resolved) = resolve_physical_path(base_cwd, &cleaned, home.as_deref()) else {
            return WikiPathKind::Outside;
        };
        let root = &self.canonical_store_dir;
        if !resolved.starts_with(root) {
            return WikiPathKind::Outside;
        }
        let Ok(rel) = resolved.strip_prefix(root) else {
            return WikiPathKind::Outside;
        };
        let Some(first) = rel.components().next() else {
            return WikiPathKind::OtherStore;
        };
        match first.as_os_str().to_str() {
            Some(REVISIONS_DIRNAME) => WikiPathKind::PublishedRevision,
            Some(CURRENT_REVISION_FILENAME) => WikiPathKind::CurrentPointer,
            Some(CURSORS_FILENAME) => WikiPathKind::Cursors,
            Some(STAGING_DIRNAME) => WikiPathKind::Staging,
            Some(PUBLISH_LOCK_FILENAME) => WikiPathKind::PublishLock,
            Some(INBOX_NOTES_DIRNAME) => WikiPathKind::InboxNotes,
            _ => WikiPathKind::OtherStore,
        }
    }

    /// One-time lossless migration from a legacy markdown directory (`<legacy_dir>/{index.md, notes/}`)
    /// into `revisions/rev-000001/` when `wiki-store` has no revisions yet.
    ///
    /// Never modifies or deletes files inside `legacy_dir`.
    pub fn migrate_legacy_markdown_dir(
        &self,
        legacy_dir: &Path,
        now_ms: i64,
    ) -> Result<Option<CurrentRevisionPointer>, WikiMemoryError> {
        let _lock = acquire_publish_lock(&self.config.store_dir)?;
        if self.current_revision()?.is_some() || !self.list_revisions_unlocked()?.is_empty() {
            return Ok(None);
        }
        if !legacy_dir.is_dir() {
            return Ok(None);
        }

        let legacy_index_path = legacy_dir.join(INDEX_FILENAME);
        let legacy_notes_dir = legacy_dir.join("notes");

        let legacy_index_text = match fs::symlink_metadata(&legacy_index_path) {
            Ok(meta) if !meta.file_type().is_symlink() && meta.is_file() => {
                fs::read_to_string(&legacy_index_path).ok()
            }
            _ => None,
        };
        let has_custom_index = legacy_index_text.as_deref().is_some_and(|raw| {
            let trimmed = raw.strip_prefix('\u{feff}').unwrap_or(raw).trim();
            !trimmed.is_empty() && trimmed != LEGACY_DEFAULT_INDEX_BODY
        });

        let mut legacy_notes = BTreeMap::new();
        if let Ok(meta) = fs::symlink_metadata(&legacy_notes_dir)
            && !meta.file_type().is_symlink()
            && meta.is_dir()
        {
            collect_regular_files(&legacy_notes_dir, &legacy_notes_dir, &mut legacy_notes)?;
        }

        if !has_custom_index && legacy_notes.is_empty() {
            return Ok(None);
        }

        let rev_name = format_revision_dir_name(1);
        let rev_dir = self.revisions_root().join(&rev_name);
        let pages_dir = rev_dir.join(PAGES_DIRNAME);
        ensure_private_dir_0700(&rev_dir, "migrated revision")?;
        ensure_private_dir_0700(&pages_dir, "migrated pages")?;

        for (rel_path, bytes) in &legacy_notes {
            let dest = pages_dir.join(rel_path);
            atomic_write_private_file_0600(&dest, bytes)?;
        }

        let index_content = if let Some(raw) = legacy_index_text
            && !raw.trim().is_empty()
        {
            raw.replace("notes/", "pages/")
        } else {
            let mut generated = String::from("# Memory Wiki Index\n\n");
            for rel in legacy_notes.keys() {
                generated.push_str(&format!("- [pages/{rel}](pages/{rel})\n"));
            }
            generated
        };
        atomic_write_private_file_0600(&rev_dir.join(INDEX_FILENAME), index_content.as_bytes())?;

        let (sha256, page_count) = compute_revision_digest_and_pages(&rev_dir)?;
        let manifest = RevisionManifest {
            revision: 1,
            parent_revision: None,
            run_id: "legacy-migration".to_owned(),
            page_count,
            published_at_ms: now_ms,
            sha256,
        };
        atomic_write_private_file_0600(
            &rev_dir.join(MANIFEST_FILENAME),
            &serde_json::to_vec_pretty(&manifest)?,
        )?;

        let ptr = CurrentRevisionPointer {
            revision: 1,
            dir: rev_name,
            published_at_ms: now_ms,
            run_id: "legacy-migration".to_owned(),
        };
        atomic_write_private_file_0600(
            &self.config.store_dir.join(CURRENT_REVISION_FILENAME),
            &serde_json::to_vec_pretty(&ptr)?,
        )?;
        Ok(Some(ptr))
    }

    /// Initializes an isolated Staging directory `staging/<run_id>/{candidates/, workspace/}`
    /// cloned from the currently active published revision and snapshots `inbox-notes/`.
    pub fn prepare_staging_workspace(
        &self,
        run_id: &str,
    ) -> Result<(u64, PathBuf, InboxSnapshot), WikiMemoryError> {
        validate_run_id(run_id)?;
        let _lock = acquire_publish_lock(&self.config.store_dir)?;

        let base_ptr = self.current_revision()?;
        let base_rev = base_ptr.as_ref().map(|p| p.revision).unwrap_or(0);
        let base_dir = base_ptr
            .as_ref()
            .map(|p| self.revisions_root().join(&p.dir))
            .filter(|d| d.is_dir());

        let run_dir = self.staging_root().join(run_id);
        let candidates_dir = run_dir.join(CANDIDATES_DIRNAME);
        let workspace_dir = run_dir.join(WORKSPACE_DIRNAME);
        let pages_dir = workspace_dir.join(PAGES_DIRNAME);

        ensure_private_dir_0700(&run_dir, "staging run")?;
        ensure_private_dir_0700(&candidates_dir, "staging candidates")?;
        ensure_private_dir_0700(&workspace_dir, "staging workspace")?;
        ensure_private_dir_0700(&pages_dir, "staging workspace pages")?;

        if let Some(src_dir) = base_dir {
            let mut files = BTreeMap::new();
            collect_regular_files(&src_dir, &src_dir, &mut files)?;
            for (rel, bytes) in files {
                if rel == MANIFEST_FILENAME {
                    continue;
                }
                atomic_write_private_file_0600(&workspace_dir.join(rel), &bytes)?;
            }
        } else {
            let index_path = workspace_dir.join(INDEX_FILENAME);
            if !index_path.exists() {
                atomic_write_private_file_0600(
                    &index_path,
                    b"# Memory Wiki Index\n\n<!-- Concise one-line links to pages/<topic>.md -->\n",
                )?;
            }
        }

        let inbox_snapshot = snapshot_inbox_notes(&self.config.store_dir)?;
        Ok((base_rev, workspace_dir, inbox_snapshot))
    }

    /// Atomically publishes `staging/<run_id>/workspace/` as an immutable `revisions/rev-<N+1>/`,
    /// rejecting stale `expected_base_revision`, updating `current-revision.json`, and removing
    /// only unchanged Phase 0 `inbox-notes/`.
    pub fn publish_staging_workspace(
        &self,
        run_id: &str,
        expected_base_revision: u64,
        inbox_snapshot: &InboxSnapshot,
        now_ms: i64,
    ) -> Result<CurrentRevisionPointer, WikiMemoryError> {
        validate_run_id(run_id)?;
        let lock = acquire_publish_lock(&self.config.store_dir)?;
        self.publish_staging_workspace_locked(
            &lock,
            run_id,
            expected_base_revision,
            inbox_snapshot,
            now_ms,
        )
    }

    /// Same as [`Self::publish_staging_workspace`], while reusing a caller-held `.publish.lock`
    /// so publishing, cursor commit, and staging report updates execute inside one critical section.
    pub fn publish_staging_workspace_locked(
        &self,
        _lock: &PublishLockGuard,
        run_id: &str,
        expected_base_revision: u64,
        inbox_snapshot: &InboxSnapshot,
        now_ms: i64,
    ) -> Result<CurrentRevisionPointer, WikiMemoryError> {
        validate_run_id(run_id)?;

        let current_ptr = self.current_revision()?;
        let actual_rev = current_ptr.as_ref().map(|p| p.revision).unwrap_or(0);
        if actual_rev != expected_base_revision {
            return Err(WikiMemoryError::RevisionConflict {
                expected: expected_base_revision,
                actual: actual_rev,
            });
        }

        let workspace_dir = self.staging_root().join(run_id).join(WORKSPACE_DIRNAME);
        reject_symlink_components(&workspace_dir, "staging workspace")?;
        if !workspace_dir.is_dir() {
            return Err(WikiMemoryError::NotFound(format!(
                "staging workspace for run `{run_id}` not found"
            )));
        }

        let mut workspace_files = BTreeMap::new();
        collect_regular_files(&workspace_dir, &workspace_dir, &mut workspace_files)?;
        if !workspace_files.contains_key(INDEX_FILENAME) {
            return Err(WikiMemoryError::Integrity(format!(
                "staging workspace for run `{run_id}` is missing {INDEX_FILENAME}"
            )));
        }

        let highest_existing = self
            .list_revisions_unlocked()?
            .into_iter()
            .map(|m| m.revision)
            .max()
            .unwrap_or(0);
        let next_rev = actual_rev.max(highest_existing).saturating_add(1);
        let rev_name = format_revision_dir_name(next_rev);
        let rev_dir = self.revisions_root().join(&rev_name);
        let pages_dir = rev_dir.join(PAGES_DIRNAME);
        ensure_private_dir_0700(&rev_dir, "published revision")?;
        ensure_private_dir_0700(&pages_dir, "published revision pages")?;

        for (rel, bytes) in &workspace_files {
            if rel == MANIFEST_FILENAME {
                continue;
            }
            atomic_write_private_file_0600(&rev_dir.join(rel), bytes)?;
        }

        let (sha256, page_count) = compute_revision_digest_and_pages(&rev_dir)?;
        let manifest = RevisionManifest {
            revision: next_rev,
            parent_revision: (actual_rev > 0).then_some(actual_rev),
            run_id: run_id.to_owned(),
            page_count,
            published_at_ms: now_ms,
            sha256,
        };
        atomic_write_private_file_0600(
            &rev_dir.join(MANIFEST_FILENAME),
            &serde_json::to_vec_pretty(&manifest)?,
        )?;

        let ptr = CurrentRevisionPointer {
            revision: next_rev,
            dir: rev_name,
            published_at_ms: now_ms,
            run_id: run_id.to_owned(),
        };
        atomic_write_private_file_0600(
            &self.config.store_dir.join(CURRENT_REVISION_FILENAME),
            &serde_json::to_vec_pretty(&ptr)?,
        )?;

        let _ = consume_unchanged_inbox_notes(&self.config.store_dir, inbox_snapshot)?;
        Ok(ptr)
    }

    /// Atomically rolls back `current-revision.json` to `target_revision` (or the previous
    /// revision when `None`) after verifying `manifest.json` SHA-256 integrity.
    pub fn rollback_to_revision(
        &self,
        target_revision: Option<u64>,
        now_ms: i64,
    ) -> Result<CurrentRevisionPointer, WikiMemoryError> {
        let _lock = acquire_publish_lock(&self.config.store_dir)?;
        let current = self.current_revision()?.ok_or_else(|| {
            WikiMemoryError::NotFound("no published Wiki revision exists to roll back".to_owned())
        })?;
        let revisions = self.list_revisions_unlocked()?;

        let target_rev = match target_revision {
            Some(rev) => rev,
            None => revisions
                .iter()
                .filter(|m| m.revision < current.revision)
                .map(|m| m.revision)
                .max()
                .ok_or_else(|| {
                    WikiMemoryError::NotFound(format!(
                        "no earlier revision found before rev-{}",
                        current.revision
                    ))
                })?,
        };

        let rev_name = format_revision_dir_name(target_rev);
        let rev_dir = self.revisions_root().join(&rev_name);
        let manifest_path = rev_dir.join(MANIFEST_FILENAME);
        let Some(manifest_bytes) =
            read_private_file_nofollow(&manifest_path, MAX_POINTER_BYTES, "manifest.json")?
        else {
            return Err(WikiMemoryError::NotFound(format!(
                "revision rev-{target_rev} manifest not found"
            )));
        };
        let manifest: RevisionManifest = serde_json::from_slice(&manifest_bytes)?;
        if manifest.revision != target_rev {
            return Err(WikiMemoryError::Integrity(format!(
                "manifest revision mismatch: expected {target_rev}, found {}",
                manifest.revision
            )));
        }
        let (actual_sha, _) = compute_revision_digest_and_pages(&rev_dir)?;
        if actual_sha != manifest.sha256 {
            return Err(WikiMemoryError::Integrity(format!(
                "revision rev-{target_rev} SHA-256 verification failed (expected {}, got {actual_sha})",
                manifest.sha256
            )));
        }

        let ptr = CurrentRevisionPointer {
            revision: target_rev,
            dir: rev_name,
            published_at_ms: now_ms,
            run_id: format!("rollback-from-rev-{}", current.revision),
        };
        atomic_write_private_file_0600(
            &self.config.store_dir.join(CURRENT_REVISION_FILENAME),
            &serde_json::to_vec_pretty(&ptr)?,
        )?;
        Ok(ptr)
    }

    pub fn list_revisions(&self) -> Result<Vec<RevisionManifest>, WikiMemoryError> {
        self.list_revisions_unlocked()
    }

    fn list_revisions_unlocked(&self) -> Result<Vec<RevisionManifest>, WikiMemoryError> {
        let root = self.revisions_root();
        match fs::symlink_metadata(&root) {
            Ok(meta) if !meta.file_type().is_symlink() && meta.is_dir() => {}
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Ok(_) => {
                return Err(WikiMemoryError::InsecurePath(format!(
                    "revisions root {} must be a non-symlink directory",
                    root.display()
                )));
            }
            Err(err) => return Err(WikiMemoryError::Io(err)),
        }

        let mut manifests = Vec::new();
        for entry in fs::read_dir(&root)? {
            let entry = entry?;
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() || !meta.is_dir() {
                continue;
            }
            let manifest_path = path.join(MANIFEST_FILENAME);
            if let Ok(Some(bytes)) =
                read_private_file_nofollow(&manifest_path, MAX_POINTER_BYTES, "manifest.json")
                && let Ok(manifest) = serde_json::from_slice::<RevisionManifest>(&bytes)
            {
                manifests.push(manifest);
            }
        }
        manifests.sort_by_key(|a| std::cmp::Reverse(a.revision));
        Ok(manifests)
    }

    /// Garbage-collects old immutable revisions beyond `max_snapshots` (always preserving the
    /// active revision) and removes finished staging directories (keeping pending reviews,
    /// active cursor candidates, and the latest 5 failed staging runs for debugging).
    pub fn gc_old_revisions_and_staging(
        &self,
        max_snapshots: usize,
    ) -> Result<usize, WikiMemoryError> {
        let _lock = acquire_publish_lock(&self.config.store_dir)?;
        let active_rev = self.current_revision()?.map(|p| p.revision);
        let revisions = self.list_revisions_unlocked()?;

        let mut removed = 0usize;
        let keep_count = max_snapshots.max(2);
        let mut kept_revs: BTreeSet<u64> = revisions
            .iter()
            .take(keep_count)
            .map(|m| m.revision)
            .collect();
        if let Some(active) = active_rev {
            kept_revs.insert(active);
        }
        for rev in revisions {
            if !kept_revs.contains(&rev.revision) {
                let dir = self
                    .revisions_root()
                    .join(format_revision_dir_name(rev.revision));
                if let Ok(meta) = fs::symlink_metadata(&dir)
                    && !meta.file_type().is_symlink()
                    && meta.is_dir()
                    && fs::remove_dir_all(&dir).is_ok()
                {
                    removed += 1;
                }
            }
        }

        // Preserve any staging dir still referenced by unconsolidated Phase 1 cursors, matching
        // both the configured `staging_root()` and canonical `canonical_store_dir()/staging` so
        // non-canonical paths (such as `/var` vs `/private/var` on macOS) never drop active runs.
        let raw_staging_root = self.staging_root();
        let canonical_staging_root = self.canonical_store_dir.join(STAGING_DIRNAME);
        let active_cursor_dirs: BTreeSet<String> =
            crate::cursors::CursorTable::load(&self.config.store_dir)
                .map(|table| {
                    table
                        .sessions
                        .values()
                        .filter_map(|e| e.pending_candidate_path.as_ref())
                        .filter_map(|p| {
                            let rel = p
                                .strip_prefix(&raw_staging_root)
                                .or_else(|_| p.strip_prefix(&canonical_staging_root))
                                .ok()
                                .map(Path::to_path_buf)
                                .or_else(|| {
                                    fs::canonicalize(p).ok().and_then(|canon| {
                                        canon
                                            .strip_prefix(&canonical_staging_root)
                                            .ok()
                                            .map(Path::to_path_buf)
                                    })
                                })?;
                            rel.components()
                                .next()
                                .and_then(|c| c.as_os_str().to_str().map(str::to_owned))
                        })
                        .collect()
                })
                .unwrap_or_default();

        let staging_root = self.staging_root();
        if staging_root.is_dir() {
            let mut failed_runs: Vec<(i64, String)> = Vec::new();
            let mut removable_runs: Vec<String> = Vec::new();

            for entry in fs::read_dir(&staging_root)? {
                let entry = entry?;
                let path = entry.path();
                let meta = fs::symlink_metadata(&path)?;
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    continue;
                }
                let Some(run_id) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if active_cursor_dirs.contains(run_id) {
                    continue;
                }
                if let Ok(Some(report)) = load_staging_report(&self.config.store_dir, run_id) {
                    match report.status {
                        StagingRunStatus::Running | StagingRunStatus::PendingReview => {}
                        StagingRunStatus::Failed => {
                            failed_runs.push((report.created_at_ms, run_id.to_owned()));
                        }
                        StagingRunStatus::Applied
                        | StagingRunStatus::Discarded
                        | StagingRunStatus::Superseded
                        | StagingRunStatus::DryRun => {
                            removable_runs.push(run_id.to_owned());
                        }
                    }
                }
            }

            failed_runs.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
            for (_, old_failed) in failed_runs.into_iter().skip(MAX_FAILED_STAGING_KEEP) {
                removable_runs.push(old_failed);
            }
            for run_id in removable_runs {
                let dir = staging_root.join(&run_id);
                if let Ok(meta) = fs::symlink_metadata(&dir)
                    && !meta.file_type().is_symlink()
                    && meta.is_dir()
                    && fs::remove_dir_all(&dir).is_ok()
                {
                    removed += 1;
                }
            }
        }

        Ok(removed)
    }
}

pub(crate) fn format_revision_dir_name(revision: u64) -> String {
    format!("rev-{revision:06}")
}

pub(crate) fn collect_regular_files(
    root: &Path,
    current: &Path,
    out: &mut BTreeMap<String, Vec<u8>>,
) -> Result<(), WikiMemoryError> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(current)? {
        entries.push(entry?.path());
    }
    entries.sort();

    for path in entries {
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            return Err(WikiMemoryError::InsecurePath(format!(
                "refusing symbolic link inside wiki directory: {}",
                path.display()
            )));
        }
        if meta.is_dir() {
            collect_regular_files(root, &path, out)?;
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(root)
                .map_err(|_| {
                    WikiMemoryError::InsecurePath(format!(
                        "path {} escaped root {}",
                        path.display(),
                        root.display()
                    ))
                })?
                .to_string_lossy()
                .replace('\\', "/");
            let Some(bytes) =
                read_private_file_nofollow(&path, MAX_PAGE_FILE_BYTES, "wiki revision file")?
            else {
                continue;
            };
            out.insert(rel, bytes);
        }
    }
    Ok(())
}

fn compute_revision_digest_and_pages(rev_dir: &Path) -> Result<(String, usize), WikiMemoryError> {
    let mut files = BTreeMap::new();
    collect_regular_files(rev_dir, rev_dir, &mut files)?;
    files.remove(MANIFEST_FILENAME);

    let mut hasher = Sha256::new();
    let mut page_count = 0usize;
    for (rel, bytes) in &files {
        if rel.starts_with("pages/") && rel.ends_with(".md") {
            page_count += 1;
        }
        hasher.update(rel.as_bytes());
        hasher.update(b"\0");
        hasher.update((bytes.len() as u64).to_le_bytes());
        hasher.update(b"\0");
        hasher.update(bytes);
        hasher.update(b"\n");
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    Ok((hex, page_count))
}

fn normalize_tool_path(raw: &str, home: Option<&Path>) -> Option<String> {
    let mut s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if let Some(stripped) = s.strip_prefix('@') {
        s = stripped.trim();
    }
    if let Some(stripped) = s.strip_prefix("file://") {
        s = stripped;
        if let Some(rest) = s.strip_prefix("localhost") {
            s = rest;
        }
    }
    let mut owned = s.to_owned();
    if let Some(home_dir) = home {
        let home_str = home_dir.to_string_lossy();
        if owned == "$HOME" || owned == "${HOME}" {
            owned = home_str.into_owned();
        } else if let Some(rest) = owned.strip_prefix("$HOME/") {
            owned = format!("{home_str}/{rest}");
        } else if let Some(rest) = owned.strip_prefix("${HOME}/") {
            owned = format!("{home_str}/{rest}");
        }
    }
    Some(owned)
}

fn resolve_physical_path(base_cwd: &Path, raw: &str, home: Option<&Path>) -> Option<PathBuf> {
    let expanded = if raw == "~" {
        home?.to_path_buf()
    } else if let Some(rest) = raw.strip_prefix("~/") {
        home?.join(rest)
    } else {
        let p = Path::new(raw);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            base_cwd.join(p)
        }
    };

    let normalized = lexical_normalize(&expanded);
    if let Ok(canon) = fs::canonicalize(&normalized) {
        return Some(canon);
    }

    let mut suffix = Vec::new();
    let mut cursor = normalized.as_path();
    while let Some(parent) = cursor.parent() {
        if let Some(name) = cursor.file_name() {
            suffix.push(name.to_os_string());
        }
        if let Ok(canon_parent) = fs::canonicalize(parent) {
            let mut out = canon_parent;
            for part in suffix.into_iter().rev() {
                out.push(part);
            }
            return Some(out);
        }
        cursor = parent;
    }
    Some(normalized)
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if !matches!(
                    out.components().next_back(),
                    Some(Component::RootDir | Component::Prefix(_)) | None
                ) {
                    out.pop();
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inbox_notes::save_inbox_note;

    #[test]
    fn test_publish_and_apply_reject_stale_base_revision() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = WikiMemoryConfig::default_for_agent_dir(dir.path()).unwrap();
        let store = WikiMemoryStore::open(cfg).unwrap();

        let (base0, ws0, snap0) = store.prepare_staging_workspace("run-0").unwrap();
        assert_eq!(base0, 0);
        std::fs::write(ws0.join("index.md"), "# Wiki\n- [A](pages/a.md)\n").unwrap();
        std::fs::write(ws0.join("pages").join("a.md"), "# A\nv1\n").unwrap();
        let ptr1 = store
            .publish_staging_workspace("run-0", base0, &snap0, 1_000)
            .unwrap();
        assert_eq!(ptr1.revision, 1);

        let (base_a, ws_a, snap_a) = store.prepare_staging_workspace("run-a").unwrap();
        let (base_b, ws_b, snap_b) = store.prepare_staging_workspace("run-b").unwrap();
        assert_eq!(base_a, 1);
        assert_eq!(base_b, 1);

        std::fs::write(ws_a.join("pages").join("a.md"), "# A\nv2a\n").unwrap();
        let ptr2 = store
            .publish_staging_workspace("run-a", base_a, &snap_a, 2_000)
            .unwrap();
        assert_eq!(ptr2.revision, 2);

        let pending_note =
            save_inbox_note(&store, "keep", "do not delete", &[], None, 2_500).unwrap();
        std::fs::write(ws_b.join("pages").join("a.md"), "# A\nv2b\n").unwrap();
        let err = store
            .publish_staging_workspace("run-b", base_b, &snap_b, 3_000)
            .unwrap_err();
        assert!(matches!(
            err,
            WikiMemoryError::RevisionConflict {
                expected: 1,
                actual: 2
            }
        ));
        assert_eq!(store.current_revision().unwrap().unwrap().revision, 2);
        assert!(pending_note.exists());
    }

    #[test]
    fn test_rollback_verifies_manifest_sha256_and_switches_pointer_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = WikiMemoryConfig::default_for_agent_dir(dir.path()).unwrap();
        let store = WikiMemoryStore::open(cfg).unwrap();

        let (b0, ws0, s0) = store.prepare_staging_workspace("r1").unwrap();
        std::fs::write(ws0.join("index.md"), "# Rev1\n").unwrap();
        std::fs::write(ws0.join("pages").join("p1.md"), "one\n").unwrap();
        store
            .publish_staging_workspace("r1", b0, &s0, 1_000)
            .unwrap();

        let (b1, ws1, s1) = store.prepare_staging_workspace("r2").unwrap();
        std::fs::write(ws1.join("index.md"), "# Rev2\n").unwrap();
        std::fs::write(ws1.join("pages").join("p1.md"), "two\n").unwrap();
        store
            .publish_staging_workspace("r2", b1, &s1, 2_000)
            .unwrap();

        let rolled = store.rollback_to_revision(None, 3_000).unwrap();
        assert_eq!(rolled.revision, 1);
        assert_eq!(store.current_revision().unwrap().unwrap().revision, 1);

        // Tamper rev-000002 and confirm rollback rejects checksum mismatch
        let rev2_page = store
            .store_dir()
            .join("revisions")
            .join("rev-000002")
            .join("pages")
            .join("p1.md");
        std::fs::write(&rev2_page, "tampered!\n").unwrap();
        let err = store.rollback_to_revision(Some(2), 4_000).unwrap_err();
        assert!(matches!(err, WikiMemoryError::Integrity(_)));
        assert_eq!(store.current_revision().unwrap().unwrap().revision, 1);
    }

    #[test]
    fn test_migrate_legacy_daemon_home_copies_non_default_notes_without_deleting_originals_or_instructions()
     {
        let dir = tempfile::tempdir().unwrap();
        let daemon_home = dir.path().join("daemon").join("home");
        std::fs::create_dir_all(daemon_home.join("notes")).unwrap();
        std::fs::write(daemon_home.join("instructions.md"), "# Frozen Rules\n").unwrap();
        std::fs::write(
            daemon_home.join("index.md"),
            "# Personal Notes Index\n- [notes/argos.md]: Argos triage steps\n",
        )
        .unwrap();
        std::fs::write(
            daemon_home.join("notes").join("argos.md"),
            "# Argos\nCheck p99\n",
        )
        .unwrap();

        let cfg = WikiMemoryConfig::default_for_agent_dir(dir.path()).unwrap();
        let store = WikiMemoryStore::open(cfg).unwrap();

        let migrated = store
            .migrate_legacy_markdown_dir(&daemon_home, 1_000)
            .unwrap()
            .expect("expected rev-1 migration");
        assert_eq!(migrated.revision, 1);
        assert_eq!(migrated.dir, "rev-000001");

        let rev_dir = store.current_revision_dir().unwrap().unwrap();
        assert!(rev_dir.join("pages").join("argos.md").is_file());
        let migrated_index = std::fs::read_to_string(rev_dir.join("index.md")).unwrap();
        assert!(migrated_index.contains("pages/argos.md"));
        assert!(daemon_home.join("instructions.md").is_file());
        assert!(daemon_home.join("notes").join("argos.md").is_file());

        // Second call is idempotent no-op
        assert!(
            store
                .migrate_legacy_markdown_dir(&daemon_home, 2_000)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_publish_staging_workspace_locked_commits_under_held_publish_lock() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = WikiMemoryConfig::default_for_agent_dir(dir.path()).unwrap();
        let store = WikiMemoryStore::open(cfg).unwrap();

        let (base, ws, snap) = store.prepare_staging_workspace("run-locked").unwrap();
        atomic_write_private_file_0600(&ws.join("index.md"), b"# Locked\n").unwrap();
        atomic_write_private_file_0600(&ws.join("pages").join("a.md"), b"# A\n").unwrap();

        let lock = acquire_publish_lock(store.store_dir()).unwrap();
        let ptr = store
            .publish_staging_workspace_locked(&lock, "run-locked", base, &snap, 5_000)
            .unwrap();
        assert_eq!(ptr.revision, 1);

        let mut cursors = crate::cursors::CursorTable::load(store.store_dir()).unwrap();
        cursors.commit_run_sessions(&["s1".to_owned()], 5_000);
        cursors.save_locked(store.store_dir(), &lock).unwrap();
    }

    #[test]
    fn test_gc_preserves_staging_dir_referenced_by_canonical_cursor_path() {
        let dir = tempfile::tempdir().unwrap();
        let non_canon_store_dir = dir.path().join("agent").join(".").join("wiki-store");
        let mut cfg = WikiMemoryConfig::default_for_agent_dir(dir.path()).unwrap();
        cfg.store_dir = non_canon_store_dir;
        let store = WikiMemoryStore::open(cfg).unwrap();

        let (base, _ws, snap) = store.prepare_staging_workspace("run-cursor-ref").unwrap();
        let canonical_cand = store
            .canonical_store_dir()
            .join(STAGING_DIRNAME)
            .join("run-cursor-ref")
            .join("candidates")
            .join("s1.md");
        atomic_write_private_file_0600(&canonical_cand, b"- Important finding\n").unwrap();

        // Record `run-cursor-ref` with status `Superseded` (GC-eligible unless protected by cursors)
        crate::cursors::save_staging_report(
            store.store_dir(),
            &crate::cursors::StagingReport {
                run_id: "run-cursor-ref".to_owned(),
                base_revision: base,
                published_revision: None,
                focus: None,
                status: StagingRunStatus::Superseded,
                summary_markdown: None,
                diff_markdown: None,
                added_pages: Vec::new(),
                modified_pages: Vec::new(),
                removed_pages: Vec::new(),
                analyzed_sessions: vec!["s1".to_owned()],
                pre_run_committed_offsets: BTreeMap::new(),
                inbox_snapshot: snap,
                created_at_ms: 1_000,
                resolved_at_ms: Some(1_100),
                error: None,
            },
        )
        .unwrap();

        {
            let lock = acquire_publish_lock(store.store_dir()).unwrap();
            let mut cursors = crate::cursors::CursorTable::load(store.store_dir()).unwrap();
            cursors.record_phase1_analyzed(
                "s1",
                "daemon",
                dir.path().join("s1.jsonl"),
                128,
                1_000,
                canonical_cand.clone(),
                1_000,
            );
            cursors.save_locked(store.store_dir(), &lock).unwrap();
        }

        store.gc_old_revisions_and_staging(2).unwrap();
        assert!(
            canonical_cand.is_file(),
            "GC must preserve staging candidate referenced via canonical path even when store_dir is non-canonical"
        );
    }
}
