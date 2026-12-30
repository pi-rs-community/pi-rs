//! Sidecar session listing, SQLite/JSONL sidecar promotion, and `tree/fork` + `tree/clone`.

use super::*;

impl CodingSessionPool {
    /// Lists persistent Sidecar threads associated with `parent_session_id` across SQLite
    /// `isolated_parent_key` rows, legacy `sidecar-sessions/*.jsonl` files, and live memory.
    pub async fn list_sidecars(
        &self,
        parent_session_id: &str,
    ) -> Result<Vec<UnifiedSessionSummary>, MuxError> {
        let parent = parent_session_id.trim();
        if parent.is_empty() {
            return Err(MuxError::InvalidInput(
                "parentSessionId must not be empty".to_owned(),
            ));
        }

        let sql_children = if let Some(ref repo) = self.sqlite_repo
            && let Ok(children) = repo.list_isolated_children(parent).await
        {
            children
        } else {
            Vec::new()
        };
        let live_sidecars: Vec<Arc<InteractiveSessionEntry>> = {
            let map = self.sessions.read().await;
            map.values()
                .filter(|entry| {
                    entry.session_kind == SessionKind::Sidecar
                        && entry.parent_session_id.as_deref() == Some(parent)
                })
                .cloned()
                .collect()
        };

        let parent_owned = parent.to_owned();
        let fs_ctx = self.blocking_fs_context();
        let now_ms = pi_core::time::unix_timestamp_ms();
        run_blocking_mux("list sidecars", move || {
            let mut by_id: HashMap<String, UnifiedSessionSummary> = HashMap::new();
            let mut worktree_cache: HashMap<PathBuf, bool> = HashMap::new();

            // 1. Persisted SQLite isolated children (sidecars only; never subagents).
            for sum in sql_children {
                let parsed_meta = sum
                    .metadata
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                let kind_str = parsed_meta
                    .as_ref()
                    .and_then(|v| v.get("pi-rs.session-kind"))
                    .and_then(Value::as_str);
                if kind_str == Some("subagent") {
                    continue;
                }
                let unified = fs_ctx.summary_from_sqlite_row(&sum, &mut worktree_cache);
                if kind_str != Some("sidecar")
                    && is_subagent_first_message(unified.first_user_message.as_deref())
                {
                    continue;
                }
                by_id.insert(unified.session_id.clone(), unified);
            }

            // 2. Legacy `<agent_dir>/sidecar-sessions/*.jsonl` and `<agent_dir>/daemon/sidecar-sessions/*.jsonl`.
            for root in [
                &fs_ctx.sidecar_sessions_dir,
                &fs_ctx.legacy_daemon_sidecar_dir,
            ] {
                for path in discover_jsonl_files(root) {
                    let Ok(meta) = jsonl_metadata(&path) else {
                        continue;
                    };
                    if by_id.contains_key(&meta.id) {
                        continue;
                    }
                    let parsed_meta = meta
                        .metadata
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                    let meta_parent = meta
                        .parent_session_id
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .or_else(|| {
                            parsed_meta
                                .as_ref()
                                .and_then(|v| v.get("pi-rs.parent-session-id"))
                                .and_then(Value::as_str)
                        });
                    if meta_parent != Some(parent_owned.as_str()) {
                        continue;
                    }
                    let cwd = meta.cwd.clone().unwrap_or_else(|| fs_ctx.base_cwd.clone());
                    let updated_at_ms = file_mtime_ms(&path).unwrap_or(meta.created_at);
                    let preview = fs_ctx.cached_jsonl_preview(&path);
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

            // 3. Live in-memory sidecar sessions.
            for entry in live_sidecars {
                let existing = by_id.get(&entry.session_id);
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
                    .filter(|s| !s.is_empty())
                    .or_else(|| existing.and_then(|item| item.title.clone()));
                let first_user_message = existing
                    .and_then(|item| item.first_user_message.clone())
                    .or_else(|| preview::first_user_message_from_session(&entry.session));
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
                        workspace_preset: entry.workspace_preset.clone(),
                        branch: None,
                        jsonl_path: entry.jsonl_path.clone(),
                        is_running: !entry.is_idle(),
                        in_memory: true,
                        active_subscribers: entry.active_subscribers(),
                        pending_approvals: pending.permissions.len() + pending.extension_ui.len(),
                        updated_at_ms,
                        message_count: existing.and_then(|e| e.message_count),
                        size_bytes: existing.and_then(|e| e.size_bytes),
                        storage_kind: Some(storage_kind.to_owned()),
                        is_worktree: Some(is_wt),
                    },
                );
            }

            let mut list: Vec<UnifiedSessionSummary> = by_id.into_values().collect();
            list.sort_by(|a, b| {
                b.updated_at_ms
                    .cmp(&a.updated_at_ms)
                    .then_with(|| a.session_id.cmp(&b.session_id))
            });
            Ok(list)
        })
        .await
    }

    /// Promotes an isolated Sidecar session (`sessionKind: "sidecar"`) into a top-level main
    /// session (either clearing `isolated_parent_key` in `sessions.db` or moving a legacy `.jsonl`).
    pub async fn promote_sidecar_session(
        &self,
        session_id: &str,
    ) -> Result<PromoteSidecarResult, MuxError> {
        let _guard = self.open_lock.lock().await;
        let trimmed = session_id.trim();
        if trimmed.is_empty() {
            return Err(MuxError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }

        // Inspect live entry without dropping it until we know whether it is SQLite- or JSONL-backed.
        let (live_jsonl_path, cwd_hint, live_ephemeral, live_is_sqlite) = {
            let guard = self.sessions.read().await;
            if let Some(entry) = guard.get(trimmed) {
                (
                    entry.jsonl_path.clone(),
                    Some(entry.cwd.clone()),
                    entry.ephemeral,
                    entry.jsonl_path.is_none() && !entry.ephemeral,
                )
            } else {
                (None, None, false, false)
            }
        };

        if live_ephemeral {
            return Err(MuxError::InvalidInput(format!(
                "sidecar session `{trimmed}` has no persisted journal to promote yet"
            )));
        }

        // 1. SQLite sidecar promotion path.
        if let Some(ref repo) = self.sqlite_repo {
            let in_sqlite = repo
                .find_by_id_including_isolated(trimmed)
                .await
                .map_err(|err| MuxError::Storage(err.to_string()))?
                .is_some();
            if in_sqlite || live_is_sqlite {
                let unmaterialized_header = if live_is_sqlite && !in_sqlite {
                    self.sessions
                        .read()
                        .await
                        .get(trimmed)
                        .and_then(|entry| entry.session().history().shared_document().ok())
                        .map(|doc| doc.header.clone())
                } else {
                    None
                };
                if let Some(entry) = self.sessions.write().await.remove(trimmed) {
                    self.live_count.fetch_sub(1, Ordering::AcqRel);
                    entry.shutdown("session_promoted").await;
                }
                if let Some(header) = unmaterialized_header {
                    repo.insert_header_as_main(&header)
                        .await
                        .map_err(|err| MuxError::Storage(err.to_string()))?;
                } else {
                    let promoted = repo
                        .promote_isolated(trimmed)
                        .await
                        .map_err(|err| MuxError::Storage(err.to_string()))?;
                    if !promoted {
                        return Err(MuxError::InvalidInput(format!(
                            "sidecar session `{trimmed}` has no persisted journal to promote yet"
                        )));
                    }
                }
                self.bump_change_generation();
                return Ok(PromoteSidecarResult {
                    session_id: trimmed.to_owned(),
                    session_kind: SessionKind::Main,
                    jsonl_path: None,
                });
            }
        }

        // 2. Legacy `.jsonl` sidecar promotion path.
        let src_path = match live_jsonl_path {
            Some(p) => p,
            None => self.resolve_session_jsonl_path(trimmed)?,
        };
        if !src_path.is_file() {
            return Err(MuxError::InvalidInput(format!(
                "sidecar session `{trimmed}` has no persisted journal to promote yet"
            )));
        }

        if let Some(entry) = self.sessions.write().await.remove(trimmed) {
            self.live_count.fetch_sub(1, Ordering::AcqRel);
            entry.shutdown("session_promoted").await;
        }

        let canonical_main_root =
            fs::canonicalize(&self.sessions_dir).unwrap_or_else(|_| self.sessions_dir.clone());
        let canonical_src = fs::canonicalize(&src_path).unwrap_or_else(|_| src_path.clone());
        if canonical_src.starts_with(&canonical_main_root) {
            rewrite_session_kind_metadata(&canonical_src, SessionKind::Main)?;
            if let Some(ref repo) = self.sqlite_repo {
                let _ = repo.sync_jsonl_file(&canonical_src);
            }
            self.bump_change_generation();
            return Ok(PromoteSidecarResult {
                session_id: trimmed.to_owned(),
                session_kind: SessionKind::Main,
                jsonl_path: Some(canonical_src),
            });
        }

        let meta = jsonl_metadata(&src_path).map_err(|err| MuxError::Storage(err.to_string()))?;
        let cwd = meta
            .cwd
            .or(cwd_hint)
            .unwrap_or_else(|| self.base_config.cwd.clone());
        let target_template = JsonlSessionRepo::new(&self.sessions_dir)
            .allocate_new(&cwd)
            .map_err(|err| MuxError::Storage(err.to_string()))?;
        let dest_dir = target_template.path.parent().unwrap_or(&self.sessions_dir);
        fs::create_dir_all(dest_dir)?;
        let file_name = src_path
            .file_name()
            .ok_or_else(|| MuxError::InvalidInput("invalid sidecar jsonl filename".to_owned()))?;
        let mut dest_path = dest_dir.join(file_name);
        if dest_path.exists() {
            let stem = src_path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("sidecar");
            let suffix = Uuid::new_v4().simple().to_string();
            dest_path = dest_dir.join(format!("{stem}-promoted-{}.jsonl", &suffix[..8]));
        }

        if fs::rename(&src_path, &dest_path).is_err() {
            fs::copy(&src_path, &dest_path)?;
            let _ = fs::remove_file(&src_path);
        }
        rewrite_session_kind_metadata(&dest_path, SessionKind::Main)?;
        if let Some(ref repo) = self.sqlite_repo {
            let _ = repo.sync_jsonl_file(&dest_path);
        }
        self.preview_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&src_path);
        self.bump_change_generation();

        Ok(PromoteSidecarResult {
            session_id: trimmed.to_owned(),
            session_kind: SessionKind::Main,
            jsonl_path: Some(dest_path),
        })
    }

    pub async fn fork_or_clone_session(
        &self,
        source_session_id: &str,
        entry_id: Option<&str>,
        extra_extensions: &[PathBuf],
        trust: &TransportTrust,
    ) -> Result<ForkOrCloneResult, MuxError> {
        let mut sub_req = SubscribeMuxSessionRequest::for_id(source_session_id);
        sub_req.extensions = extra_extensions.to_vec();
        let source_entry = self.open_or_get_session(sub_req, trust).await?;

        let (target_entry_id, position, selected_text) = match entry_id {
            Some(eid) => {
                let text = source_entry
                    .session()
                    .history()
                    .get_entry(eid)
                    .and_then(|rec| preview::user_entry_text(&rec));
                (eid.to_owned(), ForkPosition::Before, text)
            }
            None => {
                let leaf = source_entry.session().history().leaf_id().ok_or_else(|| {
                    MuxError::InvalidInput(
                        "Cannot clone session: no current entry selected".to_owned(),
                    )
                })?;
                (leaf, ForkPosition::At, None)
            }
        };

        let Some(ref repo) = self.sqlite_repo else {
            return Err(MuxError::Storage(
                "SQLite session repository unavailable for multi-client fork/clone".to_owned(),
            ));
        };

        let doc = source_entry
            .session()
            .history()
            .shared_document()
            .map_err(|err| MuxError::Storage(err.to_string()))?;
        let new_id = Uuid::now_v7().to_string();
        let mut target_header = pi::session::SessionHeader::new(new_id);
        target_header.parent_session_id = Some(source_entry.session_id.clone());
        target_header
            .set_cwd(&source_entry.cwd)
            .map_err(|err| MuxError::InvalidInput(err.to_string()))?;
        if let Some(ref meta) = doc.header.metadata {
            if let Ok(mut meta_val) = serde_json::from_str::<Value>(meta.get())
                && let Some(obj) = meta_val.as_object_mut()
                && obj
                    .get("pi.coding-agent.parentSession")
                    .and_then(Value::as_str)
                    .is_some_and(|p| p.ends_with(".jsonl"))
            {
                obj.remove("pi.coding-agent.parentSession");
                if !obj.is_empty()
                    && let Ok(raw) = RawValue::from_string(meta_val.to_string())
                {
                    target_header.metadata = Some(Arc::from(raw));
                }
            } else {
                target_header.metadata = Some(Arc::clone(meta));
            }
        }

        let prepared = source_entry
            .session()
            .history()
            .prepare_fork(
                target_header,
                &ForkOptions::Branch {
                    entry_id: Some(target_entry_id),
                    position: Some(position),
                },
            )
            .map_err(|err| MuxError::InvalidInput(err.to_string()))?;

        let staged = repo
            .fork(prepared)
            .await
            .map_err(|err| MuxError::Storage(err.to_string()))?;
        let opened_fork = staged.commit();

        let mut config = self.base_config.clone();
        config.cwd = source_entry.cwd().to_path_buf();
        config.workspace_preset = source_entry.workspace_preset().map(ToOwned::to_owned);
        for ext in extra_extensions {
            let ext_str = ext.to_string_lossy().into_owned();
            if !config.extensions.contains(&ext_str) {
                config.extensions.push(ext_str);
            }
        }
        let (connection, rpc_sender, rpc_receiver) = RpcConnection::channel_pair();
        let rpc_ui = connection.ui_bridge();
        let permissions = self.build_permission_controller(&config, None, Arc::clone(&rpc_ui));
        let open_opts = OpenSessionOptions {
            generation_overlay: self
                .background
                .as_ref()
                .map(|bg| bg.generation_overlay(&config))
                .unwrap_or_default(),
        };
        let manager =
            self.build_session_manager(config, Arc::clone(&rpc_ui), Arc::clone(&permissions));
        let new_session = manager
            .open_session(SessionSource::Opened(opened_fork), open_opts)
            .await
            .map_err(|err| MuxError::Storage(err.to_string()))?;

        let fork_overrides = LocalSessionOverrides {
            extensions: extra_extensions.to_vec(),
            ..Default::default()
        };
        let new_entry = self
            .spawn_hosted_entry(
                manager,
                new_session,
                SessionKind::Main,
                false,
                Some(source_entry.session_id.clone()),
                source_entry.cwd.clone(),
                source_entry.workspace_preset.clone(),
                None,
                fork_overrides,
                connection,
                rpc_sender,
                rpc_receiver,
                rpc_ui,
                permissions,
            )
            .await;
        let fork_id = new_entry.session_id.clone();
        let epoch = new_entry.hub().epoch();
        let seq = new_entry.hub().current_seq();
        self.sessions
            .write()
            .await
            .insert(fork_id.clone(), new_entry);
        self.live_count.fetch_add(1, Ordering::AcqRel);
        self.bump_change_generation();

        Ok(ForkOrCloneResult {
            session_id: fork_id,
            epoch,
            seq,
            text: selected_text,
            cancelled: false,
        })
    }
}

pub(crate) fn rewrite_session_kind_metadata(
    path: &Path,
    kind: SessionKind,
) -> Result<(), MuxError> {
    let raw = fs::read(path)?;
    let (first_line, rest) = match raw.iter().position(|&b| b == b'\n') {
        Some(idx) => (&raw[..idx], &raw[idx..]),
        None => (&raw[..], &[][..]),
    };
    let Ok(mut header) = serde_json::from_slice::<Value>(first_line) else {
        return Ok(());
    };
    let Some(obj) = header.as_object_mut() else {
        return Ok(());
    };
    let meta_entry = obj
        .entry("metadata")
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    if let Some(meta_map) = meta_entry.as_object_mut() {
        match kind {
            SessionKind::Main => {
                meta_map.remove("pi-rs.session-kind");
            }
            SessionKind::Sidecar => {
                meta_map.insert("pi-rs.session-kind".to_owned(), json!("sidecar"));
            }
        }
    }
    let mut updated =
        serde_json::to_vec(&header).map_err(|err| MuxError::Storage(err.to_string()))?;
    updated.extend_from_slice(rest);
    let tmp = path.with_extension(format!("jsonl.promote.{}", Uuid::now_v7()));
    fs::write(&tmp, &updated)?;
    fs::rename(&tmp, path)?;
    Ok(())
}
