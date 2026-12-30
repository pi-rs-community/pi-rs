//! Root-confined regex and substring transcript search across SQLite, JSONL, background, and live sessions.

use super::*;

impl CodingSessionPool {
    pub async fn search_sessions(
        &self,
        req: InteractiveSessionSearchRequest,
        confinement: SessionQueryConfinement<'_>,
    ) -> Result<InteractiveSessionSearchResponse, MuxError> {
        const MAX_SEARCH_REGEX_SIZE_BYTES: usize = 10 * 1024 * 1024;
        const GLOBAL_MAX_MATCHES: usize = 2_000;

        let query = req.query.trim();
        if query.is_empty() {
            return Err(MuxError::InvalidInput(
                "search query must not be empty".to_owned(),
            ));
        }
        let limit = if req.limit == 0 { 50 } else { req.limit };
        let max_lines = if req.max_lines_per_session == 0 {
            5
        } else {
            req.max_lines_per_session
        };
        let compiled_regex = if req.regex {
            Some(
                regex::RegexBuilder::new(query)
                    .case_insensitive(!req.case_sensitive)
                    .size_limit(MAX_SEARCH_REGEX_SIZE_BYTES)
                    .dfa_size_limit(MAX_SEARCH_REGEX_SIZE_BYTES)
                    .build()
                    .map_err(|e| MuxError::InvalidInput(format!("invalid regex `{query}`: {e}")))?,
            )
        } else {
            None
        };
        let needle_lower = if req.case_sensitive {
            query.to_owned()
        } else {
            query.to_lowercase()
        };
        let want_interactive = confinement
            .profile
            .is_none_or(|p| p == SessionProfile::Interactive);
        let want_background = confinement
            .profile
            .is_none_or(|p| p == SessionProfile::Background);
        let role_filter = req.role.as_deref().map(str::to_ascii_lowercase);
        let allowed_owned = confinement.allowed_roots.to_vec();
        let requested_workspaces = req.workspaces.clone();

        struct SearchCandidate {
            session_id: String,
            cwd: PathBuf,
            updated_at_ms: i64,
            jsonl_path: Option<PathBuf>,
            title_hint: Option<String>,
            live: Option<Arc<InteractiveSessionEntry>>,
        }

        let now_ms = pi_core::time::unix_timestamp_ms();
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
        let candidates = run_blocking_mux("search candidates discovery", move || {
            let mut canonical_cache: HashMap<PathBuf, PathBuf> = HashMap::new();
            let canonical_workspaces: Vec<PathBuf> = requested_workspaces
                .iter()
                .map(|ws| canonicalize_cached(&mut canonical_cache, ws))
                .collect();
            let canonical_allowed = if allowed_owned.is_empty() {
                Vec::new()
            } else {
                confinement::canonicalize_allowed_roots(&allowed_owned)
            };
            let mut matches_workspace = |cwd: &Path| -> bool {
                if canonical_workspaces.is_empty() {
                    return true;
                }
                let canon = canonicalize_cached(&mut canonical_cache, cwd);
                canonical_workspaces.iter().any(|ws| ws == &canon)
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

            let mut candidates_by_id: HashMap<String, SearchCandidate> = HashMap::new();

            if want_interactive {
                for sum in sql_summaries {
                    if is_unclaimed_background(sum.id.as_str())
                        || live_main_ids.contains(sum.id.as_str())
                    {
                        continue;
                    }
                    let parsed_meta = sum
                        .metadata
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                    if is_non_main_session_metadata(
                        parsed_meta.as_ref(),
                        sum.storage_key.as_deref(),
                    ) {
                        continue;
                    }
                    if fs_ctx
                        .validate_sqlite_summary_allowed(&sum, &allowed_owned, &canonical_allowed)
                        .is_err()
                    {
                        continue;
                    }
                    let cwd = preview::extract_summary_cwd(&sum)
                        .map(PathBuf::from)
                        .unwrap_or_else(|| fs_ctx.base_cwd.clone());
                    if !matches_workspace(&cwd) {
                        continue;
                    }
                    candidates_by_id.insert(
                        sum.id.clone(),
                        SearchCandidate {
                            session_id: sum.id,
                            cwd,
                            updated_at_ms: sum.modified_at as i64,
                            jsonl_path: None,
                            title_hint: None,
                            live: None,
                        },
                    );
                }

                for path in discover_jsonl_files(&fs_ctx.sessions_dir) {
                    let Ok(meta) = jsonl_metadata(&path) else {
                        continue;
                    };
                    if is_unclaimed_background(meta.id.as_str())
                        || live_main_ids.contains(meta.id.as_str())
                        || candidates_by_id.contains_key(&meta.id)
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
                    let cwd = meta.cwd.clone().unwrap_or_else(|| fs_ctx.base_cwd.clone());
                    if !matches_workspace(&cwd) {
                        continue;
                    }
                    let updated_at_ms = file_mtime_ms(&path).unwrap_or(meta.created_at);
                    let preview = fs_ctx.cached_jsonl_preview(&path);
                    if is_subagent_first_message(preview.first_user_message.as_deref()) {
                        continue;
                    }
                    candidates_by_id.insert(
                        meta.id.clone(),
                        SearchCandidate {
                            session_id: meta.id,
                            cwd,
                            updated_at_ms,
                            jsonl_path: Some(path),
                            title_hint: preview.name.or(preview.first_user_message),
                            live: None,
                        },
                    );
                }
            }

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
                        continue;
                    }
                    let bg_cwd = item
                        .worktree_path
                        .clone()
                        .unwrap_or_else(|| item.cwd.clone());
                    if !matches_workspace(&bg_cwd) {
                        continue;
                    }
                    let preview = fs_ctx.cached_jsonl_preview(&item.session_jsonl_path);
                    candidates_by_id.insert(
                        item.session_id.clone(),
                        SearchCandidate {
                            session_id: item.session_id.clone(),
                            cwd: bg_cwd,
                            updated_at_ms: item.updated_at_ms,
                            jsonl_path: Some(item.session_jsonl_path.clone()),
                            title_hint: preview.name.or(preview.first_user_message),
                            live: None,
                        },
                    );
                }
            }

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
                        candidates_by_id.remove(&entry.session_id);
                        continue;
                    }
                    if !matches_workspace(&entry.cwd) {
                        candidates_by_id.remove(&entry.session_id);
                        continue;
                    }
                    let updated_at_ms = entry
                        .jsonl_path
                        .as_deref()
                        .and_then(file_mtime_ms)
                        .unwrap_or(now_ms);
                    let title_hint = entry
                        .session
                        .snapshot()
                        .name
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .or_else(|| {
                            bg_item.and_then(|bg| {
                                let p = fs_ctx.cached_jsonl_preview(&bg.session_jsonl_path);
                                p.name.or(p.first_user_message)
                            })
                        });
                    candidates_by_id.insert(
                        entry.session_id.clone(),
                        SearchCandidate {
                            session_id: entry.session_id.clone(),
                            cwd: entry.cwd.clone(),
                            updated_at_ms,
                            jsonl_path: entry.jsonl_path.clone(),
                            title_hint,
                            live: Some(Arc::clone(entry)),
                        },
                    );
                }
            }

            let mut candidates: Vec<SearchCandidate> = candidates_by_id.into_values().collect();
            candidates.sort_by(|a, b| {
                b.updated_at_ms
                    .cmp(&a.updated_at_ms)
                    .then_with(|| a.session_id.cmp(&b.session_id))
            });
            Ok(candidates)
        })
        .await?;

        let mut sessions_out = Vec::new();
        let mut total_matches = 0usize;
        let mut truncated = false;

        for cand in candidates {
            let doc_opt = if let Some(ref live) = cand.live {
                live.session.history().shared_document().ok()
            } else if let Some(ref repo) = self.sqlite_repo
                && cand.jsonl_path.is_none()
                && let Ok(doc) = repo.read_document(&cand.session_id).await
            {
                Some(Arc::new(doc))
            } else if let Some(path) = cand.jsonl_path {
                run_blocking_mux("search jsonl read", move || {
                    Ok(pi_session_store::read_jsonl(&path).ok().map(Arc::new))
                })
                .await?
            } else {
                None
            };
            let Some(doc) = doc_opt else {
                continue;
            };

            let doc_title = cand.title_hint.or_else(|| {
                doc.name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
                    .or_else(|| preview::extract_doc_preview_and_stats(&doc).0)
            });

            let mut hits = Vec::new();
            let mut hit_cap_reached = false;
            for rec in &doc.entries {
                let SessionEntry::Message(m) = rec.entry.as_ref() else {
                    continue;
                };
                let Some(std_msg) = m.message.as_standard() else {
                    continue;
                };
                let (role, text) = match std_msg {
                    Message::User(u) => (
                        "user",
                        u.content
                            .iter()
                            .filter_map(|b| match b {
                                ContentBlock::Text(t) => Some(t.text.as_str()),
                                _ => None,
                            })
                            .collect::<Vec<_>>()
                            .join("\n"),
                    ),
                    Message::Assistant(a) => (
                        "assistant",
                        a.content
                            .iter()
                            .filter_map(|b| match b {
                                ContentBlock::Text(t) => Some(t.text.as_str()),
                                _ => None,
                            })
                            .collect::<Vec<_>>()
                            .join("\n"),
                    ),
                    _ => continue,
                };
                if let Some(ref want_role) = role_filter
                    && want_role != "any"
                    && want_role != role
                {
                    continue;
                }
                for line in text.lines() {
                    let matched_span = if let Some(ref re) = compiled_regex {
                        re.find(line).map(|m| (m.start(), m.end()))
                    } else if req.case_sensitive {
                        line.find(&needle_lower)
                            .map(|start| (start, start + needle_lower.len()))
                    } else {
                        preview::find_case_insensitive_span(line, &needle_lower)
                    };
                    if let Some((match_start, match_end)) = matched_span {
                        if hits.len() >= max_lines
                            || total_matches >= GLOBAL_MAX_MATCHES
                            || sessions_out.len() >= limit
                        {
                            truncated = true;
                            hit_cap_reached = true;
                            break;
                        }
                        let (excerpt, adj_start, adj_end) =
                            preview::clip_search_excerpt(line, match_start, match_end, 160);
                        hits.push(InteractiveSessionSearchHit {
                            role: role.to_owned(),
                            text: excerpt,
                            match_start: adj_start,
                            match_end: adj_end,
                        });
                        total_matches += 1;
                    }
                }
                if hit_cap_reached {
                    break;
                }
            }

            if !hits.is_empty() {
                sessions_out.push(InteractiveSessionSearchSessionHits {
                    session_id: cand.session_id,
                    cwd: cand.cwd,
                    title: doc_title,
                    updated_at_ms: cand.updated_at_ms,
                    hits,
                });
            }
            if truncated && (total_matches >= GLOBAL_MAX_MATCHES || sessions_out.len() >= limit) {
                break;
            }
        }

        Ok(InteractiveSessionSearchResponse {
            sessions: sessions_out,
            matches: total_matches,
            truncated,
        })
    }
}
