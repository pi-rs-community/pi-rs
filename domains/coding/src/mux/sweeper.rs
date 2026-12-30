//! Background idle-session lease parking, unfocused session eviction, and catalog-change parking.

use super::*;

impl CodingSessionPool {
    pub(crate) fn ensure_sweeper_started(&self) {
        if self.idle_park_policy.focused_idle == Duration::MAX {
            return;
        }
        if self
            .sweeper_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.sweeper_started.store(false, Ordering::Release);
            return;
        };
        let sessions = Arc::clone(&self.sessions);
        let live_count = Arc::clone(&self.live_count);
        let open_lock = Arc::clone(&self.open_lock);
        let policy = self.idle_park_policy;
        let mut shutdown_rx = self.sweeper_shutdown.subscribe();
        let tick = policy
            .focused_idle
            .min(policy.unfocused_idle)
            .checked_div(4)
            .unwrap_or(Duration::from_millis(50))
            .clamp(Duration::from_millis(15), Duration::from_secs(1));

        handle.spawn(async move {
            let mut interval = tokio::time::interval(tick);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = interval.tick() => {
                        sweep_idle_sessions_once(&sessions, &live_count, &open_lock, policy).await;
                    }
                }
            }
        });
    }

    /// Parks all idle live sessions matching `cwd` (or all idle live sessions when `cwd` is `None`),
    /// marking matching busy/streaming sessions as `catalog_stale` so the idle sweeper parks them
    /// immediately once their turn completes.
    pub async fn park_idle_sessions_for_catalog_change(
        &self,
        cwd: Option<&Path>,
        exclude_session_id: Option<&str>,
    ) -> usize {
        park_idle_sessions_for_catalog_change_inner(
            &self.sessions,
            &self.live_count,
            &self.open_lock,
            cwd,
            exclude_session_id,
        )
        .await
        .len()
    }

    /// Invalidates affected pool caches, parks matching idle live sessions (emitting `session/parked`
    /// first), and broadcasts `catalog/changed`.
    pub async fn notify_catalog_changed(
        &self,
        kinds: Vec<CatalogKind>,
        cwd: Option<PathBuf>,
        exclude_session_id: Option<&str>,
    ) {
        dispatch_catalog_change_inner(
            &self.sessions,
            &self.live_count,
            &self.open_lock,
            &self.workspace_cache,
            &self.catalog_events,
            &self.catalog_revision,
            kinds,
            cwd,
            exclude_session_id,
        )
        .await;
    }

    pub async fn evict_idle_sessions(&self) -> usize {
        let _ = self.background_hubs.evict_idle();
        sweep_idle_sessions_once(
            &self.sessions,
            &self.live_count,
            &self.open_lock,
            self.idle_park_policy,
        )
        .await
    }

    pub async fn shutdown_all(&self) {
        let _ = self.sweeper_shutdown.send(true);
        if let Some(watcher) = self.catalog_watcher.get() {
            watcher.shutdown();
        }
        let entries: Vec<Arc<InteractiveSessionEntry>> = self
            .sessions
            .write()
            .await
            .drain()
            .map(|(_, v)| v)
            .collect();
        self.live_count.store(0, Ordering::Release);
        let mut join_set = tokio::task::JoinSet::new();
        for entry in entries {
            join_set.spawn(async move {
                entry.shutdown("pool_stopping").await;
            });
        }
        while join_set.join_next().await.is_some() {}
        if let Some(ref repo) = self.sqlite_repo {
            let _ = repo.flush().await;
        }
    }
}

async fn sweep_idle_sessions_once(
    sessions: &Arc<RwLock<HashMap<String, Arc<InteractiveSessionEntry>>>>,
    live_count: &Arc<AtomicUsize>,
    open_lock: &Arc<tokio::sync::Mutex<()>>,
    policy: IdleParkPolicy,
) -> usize {
    let mut to_evict_unfocused = Vec::new();
    let mut to_park_focused = Vec::new();
    {
        let map = sessions.read().await;
        for (id, entry) in map.iter() {
            if !entry.is_idle() || entry.has_pending_interactions() {
                continue;
            }
            if entry.active_subscribers() == 0 {
                if entry.is_catalog_stale() || entry.idle_for() >= policy.unfocused_idle {
                    to_evict_unfocused.push(id.clone());
                }
            } else if entry.is_catalog_stale()
                || (policy.focused_idle != Duration::MAX && entry.idle_for() >= policy.focused_idle)
            {
                to_park_focused.push(id.clone());
            }
        }
    }

    if to_evict_unfocused.is_empty() && to_park_focused.is_empty() {
        return 0;
    }

    // Hold `open_lock` across map removal and SQLite lease release so a concurrent
    // `open_or_get_session` waits cleanly instead of colliding with this process's own lease.
    let _open_guard = open_lock.lock().await;
    let mut evicted = Vec::new();
    let mut parked = Vec::new();
    {
        let mut map = sessions.write().await;
        for id in to_evict_unfocused {
            let still_ready = map.get(&id).is_some_and(|entry| {
                entry.active_subscribers() == 0
                    && entry.is_idle()
                    && !entry.has_pending_interactions()
                    && (entry.is_catalog_stale() || entry.idle_for() >= policy.unfocused_idle)
            });
            if still_ready && let Some(removed) = map.remove(&id) {
                live_count.fetch_sub(1, Ordering::AcqRel);
                evicted.push(removed);
            }
        }
        for id in to_park_focused {
            let still_ready = map.get(&id).is_some_and(|entry| {
                entry.active_subscribers() > 0
                    && entry.is_idle()
                    && !entry.has_pending_interactions()
                    && (entry.is_catalog_stale() || entry.idle_for() >= policy.focused_idle)
            });
            if still_ready && let Some(removed) = map.remove(&id) {
                live_count.fetch_sub(1, Ordering::AcqRel);
                parked.push(removed);
            }
        }
    }

    let total = evicted.len() + parked.len();
    let now_ms = pi_core::time::unix_timestamp_ms();
    let mut join_set = tokio::task::JoinSet::new();
    for removed in evicted {
        join_set.spawn(async move {
            removed.shutdown("idle_evicted").await;
        });
    }
    for removed in parked {
        let updated_at_ms = removed.persisted_updated_at_ms(now_ms);
        join_set.spawn(async move {
            removed.park(updated_at_ms).await;
        });
    }
    while join_set.join_next().await.is_some() {}
    total
}

pub(crate) async fn park_idle_sessions_for_catalog_change_inner(
    sessions: &Arc<RwLock<HashMap<String, Arc<InteractiveSessionEntry>>>>,
    live_count: &Arc<AtomicUsize>,
    open_lock: &Arc<tokio::sync::Mutex<()>>,
    cwd: Option<&Path>,
    exclude_session_id: Option<&str>,
) -> Vec<String> {
    let target_canon = cwd.map(|p| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf()));
    let matches_entry = |id: &str, entry: &InteractiveSessionEntry| -> bool {
        if exclude_session_id == Some(id) {
            return false;
        }
        let Some(ref target) = target_canon else {
            return true;
        };
        let entry_canon =
            std::fs::canonicalize(entry.cwd()).unwrap_or_else(|_| entry.cwd().to_path_buf());
        entry_canon == *target
    };

    let mut to_park = Vec::new();
    {
        let map = sessions.read().await;
        for (id, entry) in map.iter() {
            if !matches_entry(id, entry) {
                continue;
            }
            if entry.is_idle() && !entry.has_pending_interactions() {
                to_park.push(id.clone());
            } else {
                entry.mark_catalog_stale();
            }
        }
    }

    if to_park.is_empty() {
        return Vec::new();
    }

    let _open_guard = open_lock.lock().await;
    let mut removed_focused = Vec::new();
    let mut removed_unfocused = Vec::new();
    let mut parked_ids = Vec::new();
    {
        let mut map = sessions.write().await;
        for id in to_park {
            let Some(entry) = map.get(&id) else {
                continue;
            };
            if !entry.is_idle() || entry.has_pending_interactions() {
                entry.mark_catalog_stale();
                continue;
            }
            let has_subscribers = entry.active_subscribers() > 0;
            if let Some(removed) = map.remove(&id) {
                live_count.fetch_sub(1, Ordering::AcqRel);
                parked_ids.push(id);
                if has_subscribers {
                    removed_focused.push(removed);
                } else {
                    removed_unfocused.push(removed);
                }
            }
        }
    }

    let now_ms = pi_core::time::unix_timestamp_ms();
    let mut join_set = tokio::task::JoinSet::new();
    for removed in removed_unfocused {
        join_set.spawn(async move {
            removed.shutdown("catalog_changed").await;
        });
    }
    for removed in removed_focused {
        let updated_at_ms = removed.persisted_updated_at_ms(now_ms);
        join_set.spawn(async move {
            removed.park(updated_at_ms).await;
        });
    }
    while join_set.join_next().await.is_some() {}
    parked_ids
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn dispatch_catalog_change_inner(
    sessions: &Arc<RwLock<HashMap<String, Arc<InteractiveSessionEntry>>>>,
    live_count: &Arc<AtomicUsize>,
    open_lock: &Arc<tokio::sync::Mutex<()>>,
    workspace_cache: &Arc<crate::cache::WorkspaceGenerationCache>,
    catalog_events: &tokio::sync::broadcast::Sender<CatalogChangedEvent>,
    catalog_revision: &Arc<AtomicU64>,
    kinds: Vec<CatalogKind>,
    cwd: Option<PathBuf>,
    exclude_session_id: Option<&str>,
) {
    let kinds = CatalogKind::canonical_order(kinds);
    if kinds.is_empty() {
        return;
    }
    for kind in &kinds {
        match kind {
            CatalogKind::Models => workspace_cache.invalidate_models(),
            CatalogKind::Commands => workspace_cache.invalidate_commands(cwd.as_deref()),
            CatalogKind::Config => workspace_cache.invalidate_settings(cwd.as_deref()),
        }
    }
    let parked_session_ids = park_idle_sessions_for_catalog_change_inner(
        sessions,
        live_count,
        open_lock,
        cwd.as_deref(),
        exclude_session_id,
    )
    .await;
    let revision = catalog_revision.fetch_add(1, Ordering::AcqRel) + 1;
    let _ = catalog_events.send(CatalogChangedEvent {
        kinds,
        cwd,
        revision,
        parked_session_ids,
    });
}
