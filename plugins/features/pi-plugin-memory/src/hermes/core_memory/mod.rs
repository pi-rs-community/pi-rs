//! Tier 1 persistent Markdown memory store (`MEMORY.md`, `USER.md`, `SOUL.md`, `STANDING.md`)
//! with frozen session snapshots, exclusive locks, conflict detection, and drift protection.

pub(crate) mod approval;
pub(crate) mod consolidation;
pub(crate) mod entries;
pub(crate) mod file_io;
pub(crate) mod soul;
pub(crate) mod standing;

use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::RwLock;

use crate::MemorySecurityScanner;

use crate::hermes::config::{
    ENTRY_DELIMITER, HermesMemoryConfig, MEMORY_FILE, MemoryOverflowStrategy, SOUL_FILE,
    STANDING_FILE, USER_FILE, char_len,
};
use crate::hermes::model::{MemoryTarget, StoreError, canonical_storage_path};
use entries::{
    MutationOutcome, consolidation_failure_for, decode_entry, dedupe, encode_entry, failure_result,
    fence_block, fifo_add, joined_len, joined_len_with, matching_indices, memory_full_result,
    normalize_lookup, parse_entries, render_block, sanitize_snapshot_entries, success_for,
    validate_matches, visible_entries,
};
use file_io::{
    MAX_EXTERNAL_WRITE_RETRIES, PublishError, absolutize, external_drift_result, fingerprint,
    hash_bytes, migrate_extension_root, prune_recovery_files, read_entries, read_memory_snapshot,
    unreadable_file_result, write_entries,
};
use soul::SoulSnapshot;
use standing::StandingInstructions;

pub(crate) use approval::{ApprovalQueue, PendingMemoryRequest, should_stage};
pub(crate) use entries::{MemoryMutationOperation, MemoryResult, MutationAction};

fn scan_content(content: &str) -> Result<(), String> {
    MemorySecurityScanner::global().scan_content(content)
}

#[derive(Debug, Clone, Default)]
struct Entries {
    memory: Vec<String>,
    user: Vec<String>,
}

#[derive(Debug)]
struct LiveState {
    global: Entries,
    frozen_global: Entries,
    frozen_soul: Option<SoulSnapshot>,
}

pub(crate) struct CoreMemoryStore {
    agent_dir: PathBuf,
    global_dir: PathBuf,
    config: HermesMemoryConfig,
    standing: Option<StandingInstructions>,
    approval: ApprovalQueue,
    live: RwLock<LiveState>,
}

impl CoreMemoryStore {
    pub(crate) fn load(
        agent_dir: impl AsRef<Path>,
        config: HermesMemoryConfig,
    ) -> Result<Self, StoreError> {
        let agent_dir = agent_dir.as_ref().to_path_buf();
        let global_dir = absolutize(&agent_dir, config.global_dir(&agent_dir));
        if config.should_migrate_extension_root(&agent_dir) {
            migrate_extension_root(&agent_dir, &global_dir)?;
        }
        fs::create_dir_all(&global_dir)?;
        let global = Entries {
            memory: dedupe(read_entries(&canonical_storage_path(
                &global_dir.join(MEMORY_FILE),
            )?)?),
            user: dedupe(read_entries(&canonical_storage_path(
                &global_dir.join(USER_FILE),
            )?)?),
        };
        let frozen_global = sanitize_snapshot(&global);
        let frozen_soul = SoulSnapshot::load(&agent_dir, &global_dir, &config)?;
        let standing = config
            .standing_instructions_enabled
            .then(|| StandingInstructions::load(global_dir.join(STANDING_FILE)))
            .transpose()?;
        let store = Self {
            agent_dir,
            global_dir: global_dir.clone(),
            config,
            standing,
            approval: ApprovalQueue::new(&global_dir),
            live: RwLock::new(LiveState {
                frozen_global,
                global,
                frozen_soul,
            }),
        };
        store.maintain_recovery_files();
        Ok(store)
    }

    pub(crate) fn config(&self) -> &HermesMemoryConfig {
        &self.config
    }

    pub(crate) fn global_dir(&self) -> &Path {
        &self.global_dir
    }

    pub(crate) fn agent_dir(&self) -> &Path {
        &self.agent_dir
    }

    pub(crate) fn standing(&self) -> Option<&StandingInstructions> {
        self.standing.as_ref()
    }

    pub(crate) fn approval(&self) -> &ApprovalQueue {
        &self.approval
    }

    pub(crate) fn start_session(&self) -> Result<(), StoreError> {
        let global = Entries {
            memory: dedupe(read_entries(&self.global_dir.join(MEMORY_FILE))?),
            user: dedupe(read_entries(&self.global_dir.join(USER_FILE))?),
        };
        let frozen_global = sanitize_snapshot(&global);
        let frozen_soul = SoulSnapshot::load(&self.agent_dir, &self.global_dir, &self.config)?;
        {
            let mut live = self
                .live
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            live.global = global;
            live.frozen_global = frozen_global;
            live.frozen_soul = frozen_soul;
        }
        if let Some(standing) = self.standing.as_ref() {
            standing.reload()?;
        }
        self.maintain_recovery_files();
        Ok(())
    }

    pub(crate) fn prompt_contributions(&self) -> Vec<pi_core::PromptContribution> {
        let live = self
            .live
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut parts = Vec::new();
        if let Some(soul) = live.frozen_soul.as_ref() {
            parts.push(pi_core::PromptContribution {
                category: pi_core::ContextCategory::SystemPrompt,
                name: SOUL_FILE.into(),
                text: soul.rendered_block.clone(),
            });
        }
        let mut add = |name: &str, text: String| {
            parts.push(pi_core::PromptContribution {
                category: pi_core::ContextCategory::MemoryFiles,
                name: name.into(),
                text,
            })
        };
        if let Some(standing) = self.standing.as_ref() {
            let rendered = standing.render_for_prompt();
            if !rendered.block.is_empty() {
                add(STANDING_FILE, rendered.block);
            }
        }
        let memory = visible_entries(&live.frozen_global.memory);
        if !memory.is_empty() {
            add(
                MEMORY_FILE,
                fence_block(&render_block(
                    "MEMORY (your personal notes)",
                    &memory,
                    self.config.memory_char_limit,
                )),
            );
        }
        let user = visible_entries(&live.frozen_global.user);
        if !user.is_empty() {
            add(
                USER_FILE,
                fence_block(&render_block(
                    "USER PROFILE (who the user is)",
                    &user,
                    self.config.user_char_limit,
                )),
            );
        }
        parts
    }

    pub(crate) fn entries(&self, target: MemoryTarget) -> Result<Vec<String>, StoreError> {
        Ok(visible_entries(&read_entries(&self.path_for(target)?)?))
    }

    pub(crate) fn target_fingerprint(&self, target: MemoryTarget) -> Result<String, StoreError> {
        Ok(fingerprint(&self.path_for(target)?)?)
    }

    pub(crate) fn validate_request(
        &self,
        target: MemoryTarget,
        request: &PendingMemoryRequest,
    ) -> Result<(MemoryResult, bool), StoreError> {
        let path = self.path_for(target)?;
        let snapshot = match read_memory_snapshot(&path) {
            Ok(s) => s,
            Err(e) => return Ok((unreadable_file_result(&path, &e), false)),
        };
        let mut entries = dedupe(parse_entries(&snapshot.raw));
        let limit = self.limit_for(target);
        if !matches!(request, PendingMemoryRequest::Add { .. })
            && let Some(drift) = external_drift_result(target, &path, &snapshot, limit)
        {
            return Ok((drift, false));
        }
        let out = self.evaluate_request(target, &mut entries, limit, request);
        Ok((out.result, out.changed))
    }

    pub(crate) fn apply_pending_request(
        &self,
        target: MemoryTarget,
        request: &PendingMemoryRequest,
    ) -> Result<MemoryResult, StoreError> {
        let skip_drift = matches!(request, PendingMemoryRequest::Add { .. });
        self.mutate(target, skip_drift, |entries, limit| {
            let mut out = self.evaluate_request(target, entries, limit, request);
            if out.changed {
                out.result.message = Some(match request {
                    PendingMemoryRequest::Add { .. } if out.result.evicted_entries.is_empty() => {
                        "Entry added.".into()
                    }
                    PendingMemoryRequest::Replace { .. } => "Entry replaced.".into(),
                    PendingMemoryRequest::Remove { .. } => "Entry removed.".into(),
                    _ => out
                        .result
                        .message
                        .unwrap_or_else(|| "Memory updated.".into()),
                });
            }
            out
        })
    }

    #[cfg(test)]
    pub(crate) fn add(
        &self,
        target: MemoryTarget,
        content: &str,
    ) -> Result<MemoryResult, StoreError> {
        self.apply_pending_request(
            target,
            &PendingMemoryRequest::Add {
                content: content.to_string(),
            },
        )
    }

    pub(crate) fn matching_targets(&self, needle: &str) -> Vec<MemoryTarget> {
        let needle = normalize_lookup(needle);
        if needle.is_empty() {
            return Vec::new();
        }
        MemoryTarget::ALL
            .into_iter()
            .filter(|t| {
                self.path_for(*t)
                    .ok()
                    .and_then(|p| read_entries(&p).ok())
                    .is_some_and(|e| !matching_indices(&e, &needle).is_empty())
            })
            .collect()
    }

    fn evaluate_request(
        &self,
        target: MemoryTarget,
        entries: &mut Vec<String>,
        limit: usize,
        request: &PendingMemoryRequest,
    ) -> MutationOutcome {
        match request {
            PendingMemoryRequest::Add { content } => {
                let content = content.trim();
                if content.is_empty() {
                    return MutationOutcome::unchanged(failure_result("Content cannot be empty."));
                }
                if let Err(err) = scan_content(content) {
                    return MutationOutcome::unchanged(failure_result(err));
                }
                if entries.iter().any(|e| decode_entry(e).text == content) {
                    return MutationOutcome::unchanged(success_for(
                        target,
                        entries,
                        limit,
                        "Entry already exists (no duplicate added).",
                    ));
                }
                let encoded = encode_entry(content, None, None, None);
                if joined_len_with(entries, Some(&encoded)) > limit {
                    return if self.config.memory_overflow_strategy
                        == MemoryOverflowStrategy::FifoEvict
                    {
                        fifo_add(target, entries, encoded, char_len(content), limit)
                    } else {
                        MutationOutcome::unchanged(memory_full_result(
                            target,
                            entries,
                            char_len(content),
                            limit,
                        ))
                    };
                }
                entries.push(encoded);
                MutationOutcome::changed(success_for(target, entries, limit, "Entry added."))
            }
            PendingMemoryRequest::Replace { old_text, content } => evaluate_batch(
                target,
                entries,
                limit,
                &[MemoryMutationOperation {
                    action: MutationAction::Replace,
                    content: Some(content.clone()),
                    old_text: Some(old_text.clone()),
                }],
            ),
            PendingMemoryRequest::Remove { old_text } => evaluate_batch(
                target,
                entries,
                limit,
                &[MemoryMutationOperation {
                    action: MutationAction::Remove,
                    content: None,
                    old_text: Some(old_text.clone()),
                }],
            ),
            PendingMemoryRequest::Batch { operations } => {
                evaluate_batch(target, entries, limit, operations)
            }
        }
    }

    fn maintain_recovery_files(&self) {
        for name in [MEMORY_FILE, USER_FILE] {
            prune_recovery_files(&self.global_dir.join(name), 0);
        }
    }

    fn path_for(&self, target: MemoryTarget) -> Result<PathBuf, StoreError> {
        let name = match target {
            MemoryTarget::Memory => MEMORY_FILE,
            MemoryTarget::User => USER_FILE,
        };
        canonical_storage_path(&self.global_dir.join(name)).map_err(StoreError::Io)
    }

    fn limit_for(&self, target: MemoryTarget) -> usize {
        match target {
            MemoryTarget::Memory => self.config.memory_char_limit,
            MemoryTarget::User => self.config.user_char_limit,
        }
    }

    fn mutate(
        &self,
        target: MemoryTarget,
        skip_drift_guard: bool,
        action: impl Fn(&mut Vec<String>, usize) -> MutationOutcome,
    ) -> Result<MemoryResult, StoreError> {
        let path = self.path_for(target)?;
        fs::create_dir_all(path.parent().expect("memory path has parent"))?;
        let lock_path = path.with_file_name(format!(
            ".{}.lock",
            path.file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("memory")
        ));
        let lock = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(lock_path)?;
        pi_core::fs_lock::lock_exclusive(&lock)?;
        let result = (|| {
            for attempt in 0..=MAX_EXTERNAL_WRITE_RETRIES {
                let snapshot = match read_memory_snapshot(&path) {
                    Ok(s) => s,
                    Err(e) => return Ok(unreadable_file_result(&path, &e)),
                };
                let before_fp = snapshot.fingerprint.clone();
                let mut entries = dedupe(parse_entries(&snapshot.raw));
                if !skip_drift_guard
                    && let Some(res) =
                        external_drift_result(target, &path, &snapshot, self.limit_for(target))
                {
                    self.update_live(target, entries);
                    return Ok(res);
                }
                let outcome = action(&mut entries, self.limit_for(target));
                if !outcome.changed {
                    self.update_live(target, entries);
                    return Ok(outcome.result);
                }
                if fingerprint(&path)? != before_fp {
                    if attempt == MAX_EXTERNAL_WRITE_RETRIES {
                        return self.external_write_failure(target, &path);
                    }
                    continue;
                }
                let expected = hash_bytes(entries.join(ENTRY_DELIMITER).as_bytes());
                match write_entries(&path, &entries, &before_fp) {
                    Ok(fp) if fp == expected => {}
                    Ok(_) | Err(PublishError::Conflict) if attempt < MAX_EXTERNAL_WRITE_RETRIES => {
                        continue;
                    }
                    Ok(_) | Err(PublishError::Conflict) => {
                        return self.external_write_failure(target, &path);
                    }
                    Err(PublishError::Io(e)) => return Err(e.into()),
                }
                self.update_live(target, entries);
                if fingerprint(&path)? != expected {
                    if attempt < MAX_EXTERNAL_WRITE_RETRIES {
                        continue;
                    }
                    return self.external_write_failure(target, &path);
                }
                return Ok(outcome.result);
            }
            unreachable!()
        })();
        pi_core::fs_lock::unlock(&lock)?;
        result
    }

    fn external_write_failure(
        &self,
        target: MemoryTarget,
        path: &Path,
    ) -> Result<MemoryResult, StoreError> {
        self.update_live(target, dedupe(read_entries(path)?));
        Ok(failure_result(
            "Memory file changed repeatedly during this update. Re-run once stable.",
        ))
    }

    fn update_live(&self, target: MemoryTarget, entries: Vec<String>) {
        let mut live = self
            .live
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match target {
            MemoryTarget::Memory => live.global.memory = entries,
            MemoryTarget::User => live.global.user = entries,
        }
    }
}

fn evaluate_batch(
    target: MemoryTarget,
    entries: &mut Vec<String>,
    limit: usize,
    operations: &[MemoryMutationOperation],
) -> MutationOutcome {
    if operations.is_empty() {
        return MutationOutcome::unchanged(failure_result(
            "Memory mutation plan requires at least one operation.",
        ));
    }
    let mut planned = entries.clone();
    for op in operations {
        match op.action {
            MutationAction::Add => {
                let Some(content) = op
                    .content
                    .as_deref()
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                else {
                    return MutationOutcome::unchanged(consolidation_failure_for(
                        target,
                        entries,
                        limit,
                        "Memory mutation add requires content.",
                    ));
                };
                if let Err(err) = scan_content(content) {
                    return MutationOutcome::unchanged(failure_result(err));
                }
                if !planned.iter().any(|e| decode_entry(e).text == content) {
                    planned.push(encode_entry(content, None, None, None));
                }
            }
            MutationAction::Remove | MutationAction::Replace => {
                let old_text = normalize_lookup(op.old_text.as_deref().unwrap_or_default());
                if old_text.is_empty() {
                    return MutationOutcome::unchanged(consolidation_failure_for(
                        target,
                        entries,
                        limit,
                        "Memory mutation requires old_text.",
                    ));
                }
                let matches = matching_indices(&planned, &old_text);
                if let Some(mut res) =
                    validate_matches(target, &planned, &matches, &old_text, limit)
                {
                    res.consolidation_failure = true;
                    return MutationOutcome::unchanged(res);
                }
                if op.action == MutationAction::Remove {
                    let drop_set: HashSet<_> = matches.into_iter().collect();
                    planned = planned
                        .into_iter()
                        .enumerate()
                        .filter(|(i, _)| !drop_set.contains(i))
                        .map(|(_, e)| e)
                        .collect();
                } else {
                    let Some(content) = op
                        .content
                        .as_deref()
                        .map(str::trim)
                        .filter(|v| !v.is_empty())
                    else {
                        return MutationOutcome::unchanged(consolidation_failure_for(
                            target,
                            entries,
                            limit,
                            "Memory mutation replace requires content.",
                        ));
                    };
                    if let Err(err) = scan_content(content) {
                        return MutationOutcome::unchanged(failure_result(err));
                    }
                    for idx in matches {
                        let d = decode_entry(&planned[idx]);
                        planned[idx] =
                            encode_entry(content, Some(&d.created), None, d.project.as_deref());
                    }
                }
            }
        }
    }
    let planned_total = joined_len(&planned);
    if planned_total > limit {
        return MutationOutcome::unchanged(consolidation_failure_for(
            target,
            entries,
            limit,
            format!(
                "Memory mutation plan would put memory at {planned_total}/{limit} chars. Consolidate or remove stale entries, then retry in this turn."
            ),
        ));
    }
    *entries = planned;
    MutationOutcome::changed(success_for(
        target,
        entries,
        limit,
        &format!("Applied {} memory operations atomically.", operations.len()),
    ))
}

fn sanitize_snapshot(entries: &Entries) -> Entries {
    Entries {
        memory: sanitize_snapshot_entries(&entries.memory, MEMORY_FILE),
        user: sanitize_snapshot_entries(&entries.user, USER_FILE),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;

    fn test_store(root: &Path, memory_dir: PathBuf) -> Result<CoreMemoryStore, StoreError> {
        let agent_dir = root.join("agent");
        fs::create_dir_all(&agent_dir)?;
        CoreMemoryStore::load(
            &agent_dir,
            HermesMemoryConfig {
                memory_dir: Some(memory_dir),
                ..HermesMemoryConfig::default()
            },
        )
    }

    #[cfg(unix)]
    #[test]
    fn file_symlink_is_preserved_and_aliases_share_the_backing_file() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let (real_dir, alias_dir) = (root.path().join("real"), root.path().join("alias"));
        fs::create_dir_all(&real_dir).unwrap();
        fs::create_dir_all(&alias_dir).unwrap();
        let (real_path, alias_path) = (real_dir.join(MEMORY_FILE), alias_dir.join(MEMORY_FILE));
        fs::write(&real_path, "original").unwrap();
        symlink(&real_path, &alias_path).unwrap();
        assert!(
            test_store(root.path(), alias_dir)
                .unwrap()
                .add(MemoryTarget::Memory, "alias write")
                .unwrap()
                .success
        );
        assert!(
            test_store(root.path(), real_dir)
                .unwrap()
                .add(MemoryTarget::Memory, "direct write")
                .unwrap()
                .success
        );
        let raw = fs::read_to_string(real_path).unwrap();
        assert!(
            raw.contains("original") && raw.contains("alias write") && raw.contains("direct write")
        );
        assert!(
            fs::symlink_metadata(alias_path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    #[cfg(unix)]
    #[test]
    fn dangling_relative_file_symlink_is_created_without_replacing_the_link() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let (real_dir, alias_dir) = (root.path().join("real"), root.path().join("alias"));
        fs::create_dir_all(&real_dir).unwrap();
        fs::create_dir_all(&alias_dir).unwrap();
        let (real_path, alias_path) = (real_dir.join(MEMORY_FILE), alias_dir.join(MEMORY_FILE));
        symlink(Path::new("..").join("real").join(MEMORY_FILE), &alias_path).unwrap();
        assert!(
            test_store(root.path(), alias_dir)
                .unwrap()
                .add(MemoryTarget::Memory, "alias write")
                .unwrap()
                .success
        );
        assert!(
            test_store(root.path(), real_dir)
                .unwrap()
                .add(MemoryTarget::Memory, "direct write")
                .unwrap()
                .success
        );
        let raw = fs::read_to_string(real_path).unwrap();
        assert!(raw.contains("alias write") && raw.contains("direct write"));
        assert!(
            fs::symlink_metadata(alias_path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    #[cfg(unix)]
    #[test]
    fn symbolic_link_loop_is_rejected_before_loading() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let memory_dir = root.path().join("memory");
        fs::create_dir_all(&memory_dir).unwrap();
        symlink(USER_FILE, memory_dir.join(MEMORY_FILE)).unwrap();
        symlink(MEMORY_FILE, memory_dir.join(USER_FILE)).unwrap();
        let err = test_store(root.path(), memory_dir).err().unwrap();
        assert!(err.to_string().contains("Symbolic link loop"));
    }

    #[test]
    fn displaced_open_descriptor_writes_remain_in_a_recovery_snapshot() {
        let root = tempfile::tempdir().unwrap();
        let memory_dir = root.path().join("memory");
        fs::create_dir_all(&memory_dir).unwrap();
        let memory_path = memory_dir.join(MEMORY_FILE);
        fs::write(&memory_path, "original").unwrap();
        let mut editor = OpenOptions::new().append(true).open(&memory_path).unwrap();
        let store = test_store(root.path(), memory_dir.clone()).unwrap();
        assert!(
            store
                .add(MemoryTarget::Memory, "agent write")
                .unwrap()
                .success
        );
        editor.write_all(b"\nlate editor write").unwrap();
        editor.sync_all().unwrap();
        let recovery = fs::read_dir(&memory_dir)
            .unwrap()
            .filter_map(Result::ok)
            .find(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with(".MEMORY.md.recovery-")
            })
            .expect("the displaced inode should stay recoverable")
            .path();
        assert!(
            fs::read_to_string(recovery)
                .unwrap()
                .contains("late editor write")
        );
        assert!(
            fs::read_to_string(memory_path)
                .unwrap()
                .contains("agent write")
        );
    }
}
