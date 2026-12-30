//! Cold session history projection, session summary/rename/delete CRUD, and unified
//! SQLite + JSONL + background directory aggregation.

use super::*;

impl CodingSessionPool {
    /// Reads full session history directly from SQLite WAL readers (or `.jsonl` fallback / live
    /// memory if already loaded) with **zero Agent instantiation** and **zero write lease**.
    pub async fn get_cold_history(
        &self,
        session_id: &str,
        include_tree: bool,
    ) -> Result<ColdSessionHistory, MuxError> {
        let trimmed = session_id.trim();
        if trimmed.is_empty() {
            return Err(MuxError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }

        // 1. Live in-memory session fast path.
        if let Some(entry) = self.get_live_session(trimmed).await {
            let doc = entry
                .session()
                .history()
                .shared_document()
                .map_err(|err| MuxError::Storage(err.to_string()))?;
            let state = entry.session().history();
            let messages = entry
                .session()
                .context_messages()
                .map_err(|err| MuxError::Storage(err.to_string()))?
                .into_iter()
                .map(|m| serde_json::to_value(m).unwrap_or(Value::Null))
                .collect::<Vec<_>>();
            let snapshot = entry.session().snapshot();
            let model = Some(ColdSessionModel {
                provider: snapshot.agent.provider_id.to_string(),
                id: snapshot.agent.model_id.to_string(),
            });
            let thinking_level =
                Some(format!("{:?}", snapshot.agent.thinking_level).to_lowercase());
            let permission_mode = Some(entry.permissions().mode().as_str().to_owned());
            let fork_messages = doc
                .entries
                .iter()
                .filter_map(|record| {
                    preview::user_entry_text(record)
                        .map(|text| json!({ "entryId": record.id, "text": text }))
                })
                .collect::<Vec<_>>();
            let leaf_id = state.leaf_id();
            let tree = include_tree.then(|| {
                Value::Array(
                    doc.entries
                        .iter()
                        .map(|r| json!({ "id": r.id, "parentId": r.parent_id, "timestamp": r.timestamp_ms }))
                        .collect(),
                )
            });
            let stats = history::build_cold_stats_json(&doc.header.id, &doc, entry.jsonl_path());
            let subagent_checkpoints = history::extract_subagent_checkpoints(&doc);
            let workspace = doc
                .header
                .workspace()
                .ok()
                .flatten()
                .and_then(|spec| serde_json::to_value(spec).ok());
            return Ok(ColdSessionHistory {
                session_id: entry.session_id.clone(),
                cwd: entry.cwd.clone(),
                workspace_preset: entry.workspace_preset.clone(),
                workspace,
                name: snapshot.name.filter(|s| !s.trim().is_empty()),
                model,
                thinking_level,
                permission_mode,
                messages,
                fork_messages,
                tree,
                leaf_id,
                stats,
                is_live: true,
                leased_elsewhere: None,
                subagent_checkpoints,
            });
        }

        let session_id_owned = trimmed.to_owned();
        let fs_ctx = self.blocking_fs_context();
        let settings = self.settings.clone();
        let settings_ctx = self.base_config.settings_context(false);
        run_blocking_mux("cold history", move || {
            let leased_elsewhere = fs_ctx.lease_contention_for(&session_id_owned);
            let default_permission_mode = settings
                .load(&settings_ctx)
                .effective()
                .permissions
                .default_mode
                .clone();

            // 2. Read-only SQLite WAL path (zero lease, zero Agent boot).
            if let Some(ref repo) = fs_ctx.sqlite_repo {
                match repo.load_readonly_state(&session_id_owned) {
                    Ok((header, state)) => {
                        return history::project_cold_history_from_state(
                            &header,
                            &state,
                            &fs_ctx.base_cwd,
                            None,
                            default_permission_mode,
                            include_tree,
                            false,
                            leased_elsewhere,
                        );
                    }
                    Err(pi::HistoryError::NotFound(_)) => {}
                    Err(err) => return Err(MuxError::Storage(err.to_string())),
                }
            }

            // 3. Fallback to legacy `.jsonl` or sidecar `.jsonl` file on disk.
            let path = fs_ctx.resolve_session_jsonl_path(&session_id_owned)?;
            let bytes = fs::read(&path)?;
            let decoded = decode_jsonl_bytes(Arc::from(bytes))
                .map_err(|err| MuxError::Storage(err.to_string()))?;
            let (header, state, _repair) = decoded.into_parts();
            history::project_cold_history_from_state(
                &header,
                &state,
                &fs_ctx.base_cwd,
                Some(&path),
                default_permission_mode,
                include_tree,
                false,
                leased_elsewhere,
            )
        })
        .await
    }

    pub async fn delete_session(&self, session_id: &str) -> Result<bool, MuxError> {
        let _guard = self.open_lock.lock().await;
        let trimmed = session_id.trim();
        let mut path_to_remove: Option<PathBuf> = None;
        let mut had_live_entry = false;

        if let Some(entry) = self.sessions.write().await.remove(trimmed) {
            self.live_count.fetch_sub(1, Ordering::AcqRel);
            had_live_entry = true;
            path_to_remove = entry.jsonl_path.clone();
            entry.shutdown("session_deleted").await;
        }
        if let Some(ref bg) = self.background
            && let Ok(release) = bg.release_background_lease(trimmed).await
        {
            had_live_entry = true;
            path_to_remove = Some(release.session_jsonl_path);
        }
        if path_to_remove.is_none()
            && let Ok(found) = self.resolve_session_jsonl_path(trimmed)
        {
            path_to_remove = Some(found);
        }

        if let Some(ref path) = path_to_remove {
            self.preview_cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(path);
        }

        let mut deleted_any = had_live_entry;
        if let Some(ref repo) = self.sqlite_repo {
            match repo.delete(trimmed).await {
                Ok(true) => deleted_any = true,
                Ok(false) => {}
                Err(err) => {
                    return Err(MuxError::Storage(format!(
                        "SQLite session delete failed for `{trimmed}`: {err}"
                    )));
                }
            }
        }
        if let Some(path) = path_to_remove
            && path.exists()
        {
            fs::remove_file(&path)?;
            deleted_any = true;
        }
        if deleted_any {
            self.bump_change_generation();
        }
        Ok(deleted_any)
    }

    pub async fn get_session_summary(
        &self,
        session_id: &str,
        now_ms: i64,
    ) -> Result<Option<UnifiedSessionSummary>, MuxError> {
        let trimmed = session_id.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        if let Some(entry) = self.get_live_session(trimmed).await {
            let pending = entry.rpc_ui.pending_requests_snapshot();
            let updated_at_ms = entry
                .jsonl_path
                .as_deref()
                .and_then(file_mtime_ms)
                .unwrap_or(now_ms);
            let title = entry
                .session
                .snapshot()
                .name
                .map(|raw| raw.trim().to_owned())
                .filter(|s| !s.is_empty());
            let (first_user, msg_count, size_bytes) = entry
                .session
                .history()
                .shared_document()
                .ok()
                .map(|doc| {
                    let (first, count, bytes) = preview::extract_doc_preview_and_stats(&doc);
                    (first, Some(count), Some(bytes))
                })
                .unwrap_or_else(|| {
                    (
                        preview::first_user_message_from_session(&entry.session),
                        None,
                        None,
                    )
                });
            let storage_kind = if entry.jsonl_path.is_some() {
                "jsonl"
            } else {
                "sqlite"
            };
            return Ok(Some(UnifiedSessionSummary {
                session_id: entry.session_id.clone(),
                profile: SessionProfile::Interactive,
                cwd: entry.cwd.clone(),
                title,
                first_user_message: first_user,
                workspace_preset: entry.workspace_preset.clone(),
                branch: None,
                jsonl_path: entry.jsonl_path.clone(),
                is_running: !entry.is_idle(),
                in_memory: true,
                active_subscribers: entry.active_subscribers(),
                pending_approvals: pending.permissions.len() + pending.extension_ui.len(),
                updated_at_ms,
                message_count: msg_count,
                size_bytes,
                storage_kind: Some(storage_kind.to_owned()),
                is_worktree: Some(preview::is_git_worktree_dir(&entry.cwd)),
            }));
        }

        if let Some(ref bg) = self.background
            && let Ok(bg_sessions) = bg.list_background_sessions(now_ms).await
            && let Some(item) = bg_sessions.into_iter().find(|s| s.session_id == trimmed)
        {
            let fs_ctx = self.blocking_fs_context();
            return run_blocking_mux("background session summary", move || {
                let preview = fs_ctx.cached_jsonl_preview(&item.session_jsonl_path);
                let bg_cwd = item.worktree_path.unwrap_or(item.cwd);
                let is_wt = preview::is_git_worktree_dir(&bg_cwd);
                Ok(Some(UnifiedSessionSummary {
                    session_id: item.session_id,
                    profile: SessionProfile::Background,
                    cwd: bg_cwd,
                    title: preview.name,
                    first_user_message: preview.first_user_message,
                    workspace_preset: item.workspace.or(preview.workspace_preset),
                    branch: item.branch,
                    jsonl_path: Some(item.session_jsonl_path),
                    is_running: item.is_running,
                    in_memory: item.in_memory,
                    active_subscribers: 0,
                    pending_approvals: item.pending_approvals,
                    updated_at_ms: item.updated_at_ms,
                    message_count: None,
                    size_bytes: None,
                    storage_kind: Some("jsonl".to_owned()),
                    is_worktree: Some(is_wt),
                }))
            })
            .await;
        }

        if let Some(ref repo) = self.sqlite_repo
            && let Ok(Some((sum, _))) = repo.find_by_id_including_isolated(trimmed).await
        {
            let fs_ctx = self.blocking_fs_context();
            return run_blocking_mux("sqlite session summary", move || {
                let mut wt_cache = HashMap::new();
                Ok(Some(fs_ctx.summary_from_sqlite_row(&sum, &mut wt_cache)))
            })
            .await;
        }

        let target_owned = trimmed.to_owned();
        let fs_ctx = self.blocking_fs_context();
        run_blocking_mux("jsonl session summary", move || {
            if let Ok(path) = fs_ctx.resolve_session_jsonl_path(&target_owned)
                && let Ok(meta) = jsonl_metadata(&path)
            {
                let cwd = meta.cwd.clone().unwrap_or_else(|| fs_ctx.base_cwd.clone());
                let updated_at_ms = file_mtime_ms(&path).unwrap_or(meta.created_at);
                let preview = fs_ctx.cached_jsonl_preview(&path);
                let size_bytes = fs::metadata(&path).ok().map(|m| m.len());
                let is_wt = preview::is_git_worktree_dir(&cwd);
                return Ok(Some(UnifiedSessionSummary {
                    session_id: meta.id,
                    profile: SessionProfile::Interactive,
                    cwd,
                    title: preview.name,
                    first_user_message: preview.first_user_message,
                    workspace_preset: preview.workspace_preset,
                    branch: None,
                    jsonl_path: Some(path),
                    is_running: false,
                    in_memory: false,
                    active_subscribers: 0,
                    pending_approvals: 0,
                    updated_at_ms,
                    message_count: None,
                    size_bytes,
                    storage_kind: Some("jsonl".to_owned()),
                    is_worktree: Some(is_wt),
                }));
            }
            Ok(None)
        })
        .await
    }

    pub async fn rename_session_cold_or_live(
        &self,
        session_id: &str,
        name: &str,
    ) -> Result<(), MuxError> {
        let trimmed_id = session_id.trim();
        if trimmed_id.is_empty() {
            return Err(MuxError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }
        let normalized_name = name.trim();
        if let Some(entry) = self.get_live_session(trimmed_id).await {
            let resp = entry
                .send_rpc_command(
                    json!({ "type": "set_session_name", "name": normalized_name }),
                    INTERNAL_RPC_TIMEOUT,
                )
                .await?;
            if resp.get("success").and_then(Value::as_bool) == Some(false) {
                let msg = resp
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("set_session_name failed");
                return Err(MuxError::InvalidInput(msg.to_owned()));
            }
            return Ok(());
        }

        let _guard = self.open_lock.lock().await;
        if let Some(ref repo) = self.sqlite_repo {
            match repo.open(trimmed_id).await {
                Ok(opened) => {
                    let store =
                        SessionStore::from_opened(opened, tokio::runtime::Handle::current())
                            .map_err(|err| MuxError::Storage(err.to_string()))?;
                    let opt_name =
                        (!normalized_name.is_empty()).then(|| normalized_name.to_owned());
                    store
                        .set_name_with_entry(opt_name)
                        .await
                        .map_err(|err| MuxError::Storage(err.to_string()))?;
                    return Ok(());
                }
                Err(pi::HistoryError::NotFound(_)) => {}
                Err(other) => {
                    return Err(self.map_sqlite_open_error(trimmed_id, other));
                }
            }
        }

        Err(MuxError::NotFound(format!(
            "session `{trimmed_id}` not found"
        )))
    }

    /// Lists sessions filtered by optional workspace roots and optional profile.
    pub async fn list_sessions(
        &self,
        workspace_filters: Option<&[PathBuf]>,
        profile: Option<SessionProfile>,
        _include_stats: bool,
    ) -> Result<Vec<UnifiedSessionSummary>, MuxError> {
        let now_ms = pi_core::time::unix_timestamp_ms();
        self.list_unified_sessions_filtered(
            now_ms,
            workspace_filters.unwrap_or(&[]),
            None,
            SessionQueryConfinement::unconfined().with_profile(profile),
        )
        .await
    }

    pub async fn list_unified_sessions(
        &self,
        now_ms: i64,
    ) -> Result<Vec<UnifiedSessionSummary>, MuxError> {
        self.list_unified_sessions_filtered(
            now_ms,
            &[],
            None,
            SessionQueryConfinement::unconfined(),
        )
        .await
    }

    pub async fn list_unified_sessions_filtered(
        &self,
        now_ms: i64,
        workspace_filters: &[PathBuf],
        limit: Option<usize>,
        confinement: SessionQueryConfinement<'_>,
    ) -> Result<Vec<UnifiedSessionSummary>, MuxError> {
        let want_interactive = confinement
            .profile
            .is_none_or(|p| p == SessionProfile::Interactive);
        let want_background = confinement
            .profile
            .is_none_or(|p| p == SessionProfile::Background);

        let live_main_entries: Vec<Arc<InteractiveSessionEntry>> = {
            let map = self.sessions.read().await;
            map.values()
                .filter(|entry| entry.session_kind != SessionKind::Sidecar && !entry.ephemeral)
                .cloned()
                .collect()
        };
        let bg_sessions = if let Some(ref bg) = self.background {
            bg.list_background_sessions(now_ms)
                .await
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let sql_summaries = if want_interactive
            && let Some(ref repo) = self.sqlite_repo
            && let Ok(list) = repo.list().await
        {
            list
        } else {
            Vec::new()
        };

        let fs_ctx = self.blocking_fs_context();
        let filters_owned = workspace_filters.to_vec();
        let allowed_owned = confinement.allowed_roots.to_vec();
        run_blocking_mux("list unified sessions", move || {
            let mut by_id: HashMap<String, UnifiedSessionSummary> = HashMap::new();
            let mut canonical_cache: HashMap<PathBuf, PathBuf> = HashMap::new();
            let mut worktree_cache: HashMap<PathBuf, bool> = HashMap::new();
            let canonical_filters: Vec<PathBuf> = filters_owned
                .iter()
                .map(|ws| canonicalize_cached(&mut canonical_cache, ws))
                .collect();
            let canonical_allowed = if allowed_owned.is_empty() {
                Vec::new()
            } else {
                confinement::canonicalize_allowed_roots(&allowed_owned)
            };

            let mut matches_ws = |cwd: &Path| -> bool {
                if canonical_filters.is_empty() {
                    return true;
                }
                let canon = canonicalize_cached(&mut canonical_cache, cwd);
                canonical_filters.iter().any(|f| f == &canon)
            };

            let live_main_ids: std::collections::HashSet<&str> = live_main_entries
                .iter()
                .map(|entry| entry.session_id.as_str())
                .collect();
            let bg_by_id: HashMap<&str, &BackgroundSessionSummary> = bg_sessions
                .iter()
                .map(|s| (s.session_id.as_str(), s))
                .collect();
            let is_unclaimed_background =
                |id: &str| bg_by_id.contains_key(id) && !live_main_ids.contains(id);

            // 1. Persisted top-level SQLite sessions (`isolated_parent_key IS NULL`).
            if want_interactive && !sql_summaries.is_empty() {
                let mut filtered_sql: Vec<pi::session::SessionSummary> = sql_summaries
                    .into_iter()
                    .filter(|sum| {
                        if is_unclaimed_background(sum.id.as_str())
                            || live_main_ids.contains(sum.id.as_str())
                        {
                            return false;
                        }
                        let parsed_meta = sum
                            .metadata
                            .as_deref()
                            .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                        if is_non_main_session_metadata(
                            parsed_meta.as_ref(),
                            sum.storage_key.as_deref(),
                        ) {
                            return false;
                        }
                        if fs_ctx
                            .validate_sqlite_summary_allowed(
                                sum,
                                &allowed_owned,
                                &canonical_allowed,
                            )
                            .is_err()
                        {
                            return false;
                        }
                        let cwd = preview::extract_summary_cwd(sum)
                            .map(PathBuf::from)
                            .unwrap_or_else(|| fs_ctx.base_cwd.clone());
                        matches_ws(&cwd)
                    })
                    .collect();
                filtered_sql.sort_by(|a, b| {
                    (b.modified_at as i64)
                        .cmp(&(a.modified_at as i64))
                        .then_with(|| a.id.cmp(&b.id))
                });
                for sum in filtered_sql {
                    if let Some(max) = limit
                        && max > 0
                        && by_id.len() >= max
                    {
                        break;
                    }
                    let unified = fs_ctx.summary_from_sqlite_row(&sum, &mut worktree_cache);
                    if is_subagent_first_message(unified.first_user_message.as_deref()) {
                        continue;
                    }
                    by_id.insert(unified.session_id.clone(), unified);
                }
            }

            // 2. Un-imported legacy `.jsonl` files.
            if want_interactive {
                for path in discover_jsonl_files(&fs_ctx.sessions_dir) {
                    let Ok(meta) = jsonl_metadata(&path) else {
                        continue;
                    };
                    if is_unclaimed_background(meta.id.as_str())
                        || live_main_ids.contains(meta.id.as_str())
                        || by_id.contains_key(&meta.id)
                    {
                        continue;
                    }
                    let parsed_meta = meta
                        .metadata
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                    if is_non_main_session_metadata(parsed_meta.as_ref(), None) {
                        continue;
                    }
                    if fs_ctx
                        .validate_jsonl_meta_allowed(&meta, &allowed_owned, &canonical_allowed)
                        .is_err()
                    {
                        continue;
                    }
                    let updated_at_ms = file_mtime_ms(&path).unwrap_or(meta.created_at);
                    let cwd = meta.cwd.clone().unwrap_or_else(|| fs_ctx.base_cwd.clone());
                    if !matches_ws(&cwd) {
                        continue;
                    }
                    let preview = fs_ctx.cached_jsonl_preview(&path);
                    if is_subagent_first_message(preview.first_user_message.as_deref()) {
                        continue;
                    }
                    let size_bytes = fs::metadata(&path).ok().map(|m| m.len());
                    let is_wt = is_worktree_cached(&mut worktree_cache, &cwd);
                    by_id.insert(
                        meta.id.clone(),
                        UnifiedSessionSummary {
                            session_id: meta.id,
                            profile: SessionProfile::Interactive,
                            cwd,
                            title: preview.name,
                            first_user_message: preview.first_user_message,
                            workspace_preset: preview.workspace_preset,
                            branch: None,
                            jsonl_path: Some(path),
                            is_running: false,
                            in_memory: false,
                            active_subscribers: 0,
                            pending_approvals: 0,
                            updated_at_ms,
                            message_count: None,
                            size_bytes,
                            storage_kind: Some("jsonl".to_owned()),
                            is_worktree: Some(is_wt),
                        },
                    );
                }
            }

            // 3. Optional background Always-On sessions from `pi-daemon` (excluding sessions
            //    currently taken over into live interactive `self.sessions`).
            if want_background {
                for item in &bg_sessions {
                    if live_main_ids.contains(item.session_id.as_str()) {
                        continue;
                    }
                    if fs_ctx
                        .validate_background_summary_allowed(
                            item,
                            &allowed_owned,
                            &canonical_allowed,
                        )
                        .is_err()
                    {
                        by_id.remove(&item.session_id);
                        continue;
                    }
                    let bg_cwd = item
                        .worktree_path
                        .clone()
                        .unwrap_or_else(|| item.cwd.clone());
                    if !matches_ws(&bg_cwd) {
                        by_id.remove(&item.session_id);
                        continue;
                    }
                    let preview = fs_ctx.cached_jsonl_preview(&item.session_jsonl_path);
                    let existing = by_id.get(&item.session_id);
                    let title = preview
                        .name
                        .or_else(|| existing.and_then(|e| e.title.clone()));
                    let first_user_message = preview
                        .first_user_message
                        .or_else(|| existing.and_then(|e| e.first_user_message.clone()));
                    let workspace_preset = item
                        .workspace
                        .clone()
                        .or(preview.workspace_preset)
                        .or_else(|| existing.and_then(|e| e.workspace_preset.clone()));
                    let message_count = existing.and_then(|e| e.message_count);
                    let size_bytes = existing.and_then(|e| e.size_bytes);
                    let storage_kind = existing
                        .and_then(|e| e.storage_kind.clone())
                        .or_else(|| Some("jsonl".to_owned()));
                    let is_wt = is_worktree_cached(&mut worktree_cache, &bg_cwd);
                    by_id.insert(
                        item.session_id.clone(),
                        UnifiedSessionSummary {
                            session_id: item.session_id.clone(),
                            profile: SessionProfile::Background,
                            cwd: bg_cwd,
                            title,
                            first_user_message,
                            workspace_preset,
                            branch: item.branch.clone(),
                            jsonl_path: Some(item.session_jsonl_path.clone()),
                            is_running: item.is_running,
                            in_memory: item.in_memory,
                            active_subscribers: 0,
                            pending_approvals: item.pending_approvals,
                            updated_at_ms: item.updated_at_ms,
                            message_count,
                            size_bytes,
                            storage_kind,
                            is_worktree: Some(is_wt),
                        },
                    );
                }
            }

            // 4. Live in-memory interactive sessions (skip ephemeral & sidecar threads).
            if want_interactive {
                for entry in &live_main_entries {
                    let bg_item = bg_by_id.get(entry.session_id.as_str()).copied();
                    if fs_ctx
                        .validate_live_entry_allowed(entry, &allowed_owned, &canonical_allowed)
                        .is_err()
                        || bg_item.is_some_and(|bg| {
                            fs_ctx
                                .validate_background_summary_allowed(
                                    bg,
                                    &allowed_owned,
                                    &canonical_allowed,
                                )
                                .is_err()
                        })
                    {
                        by_id.remove(&entry.session_id);
                        continue;
                    }
                    if !matches_ws(&entry.cwd) {
                        by_id.remove(&entry.session_id);
                        continue;
                    }
                    let pending = entry.rpc_ui.pending_requests_snapshot();
                    let updated_at_ms = entry
                        .jsonl_path
                        .as_deref()
                        .and_then(file_mtime_ms)
                        .unwrap_or(now_ms);
                    let existing = by_id.get(&entry.session_id);
                    let bg_preview =
                        bg_item.map(|bg| fs_ctx.cached_jsonl_preview(&bg.session_jsonl_path));
                    let title = entry
                        .session
                        .snapshot()
                        .name
                        .map(|raw| raw.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .or_else(|| bg_preview.as_ref().and_then(|p| p.name.clone()))
                        .or_else(|| existing.and_then(|item| item.title.clone()));
                    let first_user_message =
                        preview::first_user_message_from_session(&entry.session)
                            .or_else(|| {
                                bg_preview
                                    .as_ref()
                                    .and_then(|p| p.first_user_message.clone())
                            })
                            .or_else(|| existing.and_then(|item| item.first_user_message.clone()));
                    let workspace_preset = entry
                        .workspace_preset
                        .clone()
                        .or_else(|| bg_item.and_then(|b| b.workspace.clone()))
                        .or_else(|| bg_preview.as_ref().and_then(|p| p.workspace_preset.clone()))
                        .or_else(|| existing.and_then(|item| item.workspace_preset.clone()));
                    let branch = bg_item
                        .and_then(|b| b.branch.clone())
                        .or_else(|| existing.and_then(|item| item.branch.clone()));
                    let (live_msgs, live_bytes) = entry
                        .session
                        .history()
                        .shared_document()
                        .ok()
                        .map(|doc| {
                            let (_, count, bytes) = preview::extract_doc_preview_and_stats(&doc);
                            (Some(count), Some(bytes))
                        })
                        .unwrap_or((
                            existing.and_then(|e| e.message_count),
                            existing.and_then(|e| e.size_bytes),
                        ));
                    let storage_kind = if entry.jsonl_path.is_some() {
                        "jsonl"
                    } else {
                        "sqlite"
                    };
                    let is_wt = is_worktree_cached(&mut worktree_cache, &entry.cwd);
                    by_id.insert(
                        entry.session_id.clone(),
                        UnifiedSessionSummary {
                            session_id: entry.session_id.clone(),
                            profile: SessionProfile::Interactive,
                            cwd: entry.cwd.clone(),
                            title,
                            first_user_message,
                            workspace_preset,
                            branch,
                            jsonl_path: entry.jsonl_path.clone(),
                            is_running: !entry.is_idle(),
                            in_memory: true,
                            active_subscribers: entry.active_subscribers(),
                            pending_approvals: pending.permissions.len()
                                + pending.extension_ui.len(),
                            updated_at_ms,
                            message_count: live_msgs,
                            size_bytes: live_bytes,
                            storage_kind: Some(storage_kind.to_owned()),
                            is_worktree: Some(is_wt),
                        },
                    );
                }
            }

            let mut list: Vec<UnifiedSessionSummary> = by_id.into_values().collect();
            list.sort_by(|a, b| {
                b.is_running
                    .cmp(&a.is_running)
                    .then_with(|| b.updated_at_ms.cmp(&a.updated_at_ms))
                    .then_with(|| a.session_id.cmp(&b.session_id))
            });
            if let Some(max) = limit
                && max > 0
            {
                list.truncate(max);
            }
            Ok(list)
        })
        .await
    }
}

impl BlockingPoolFsContext {
    pub(crate) fn summary_from_sqlite_row(
        &self,
        sum: &pi::session::SessionSummary,
        worktree_cache: &mut HashMap<PathBuf, bool>,
    ) -> UnifiedSessionSummary {
        let cwd = preview::extract_summary_cwd(sum)
            .map(PathBuf::from)
            .unwrap_or_else(|| self.base_cwd.clone());
        let parsed_meta = sum
            .metadata
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
        let workspace_preset = parsed_meta
            .as_ref()
            .and_then(|v| v.get("pi-rs.workspace-preset"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let modified_at_ms = sum.modified_at as i64;
        let is_wt = is_worktree_cached(worktree_cache, &cwd);
        UnifiedSessionSummary {
            session_id: sum.id.clone(),
            profile: SessionProfile::Interactive,
            cwd,
            title: sum.title.clone(),
            first_user_message: sum.first_user_message.clone(),
            workspace_preset,
            branch: None,
            jsonl_path: None,
            is_running: false,
            in_memory: false,
            active_subscribers: 0,
            pending_approvals: 0,
            updated_at_ms: modified_at_ms,
            message_count: Some(sum.message_count as usize),
            size_bytes: Some(sum.size_bytes),
            storage_kind: Some("sqlite".to_owned()),
            is_worktree: Some(is_wt),
        }
    }
}

pub(crate) fn is_non_main_session_metadata(
    meta: Option<&Value>,
    storage_key: Option<&str>,
) -> bool {
    if storage_key.is_some_and(|key| key.contains("/isolated/")) {
        return true;
    }
    matches!(
        meta.and_then(|v| v.get("pi-rs.session-kind"))
            .and_then(Value::as_str),
        Some("sidecar" | "subagent")
    )
}

pub(crate) fn is_subagent_first_message(text: Option<&str>) -> bool {
    text.is_some_and(|t| t.trim_start().starts_with("<!-- pi-rs-agent:"))
}
