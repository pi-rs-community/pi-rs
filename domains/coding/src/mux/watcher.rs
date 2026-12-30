//! Lazy, non-recursive OS filesystem watcher (`notify`) for `CodingSessionPool` catalogs.
//!
//! Defends against the four known production pitfalls of recursive file watching:
//! 1. **Zero short-lived CLI overhead**: constructed lazily only when a long-lived mux server
//!    subscribes to catalog changes.
//! 2. **No FSEvents stream restart storms**: single long-lived `RecommendedWatcher` owned by an
//!    async actor with fire-and-forget registration and a bounded 32-workspace LRU.
//! 3. **No symlink recursion traps** (e.g. `skillshare` or cyclic links): watches exact
//!    non-recursive parent directories and immediate resolved skill/prompt subdirectories,
//!    deduplicated by `(dev, ino)` and capped at 256 watched directories.
//! 4. **No SQLite WAL event spam**: strict filename allowlist inside `<agent_dir>` drops
//!    `sessions.db*` and temp files before debounce, followed by `FileStamp` confirmation after
//!    the 150 ms debounce / 500 ms max-wait coalescing window.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use notify::{Event, RecursiveMode, Watcher};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::cache::FileStamp;

const DEBOUNCE_QUIET_WINDOW: Duration = Duration::from_millis(150);
const DEBOUNCE_MAX_WAIT: Duration = Duration::from_millis(500);
const MAX_WATCHED_WORKSPACES: usize = 32;
pub(crate) const MAX_WATCHED_DIRS: usize = 256;

/// Category of offline catalog / configuration state that changed on disk or via RPC write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CatalogKind {
    Models,
    Commands,
    Config,
}

impl CatalogKind {
    pub(crate) fn canonical_order(
        kinds: impl IntoIterator<Item = CatalogKind>,
    ) -> Vec<CatalogKind> {
        let set: BTreeSet<CatalogKind> = kinds.into_iter().collect();
        let mut out = Vec::with_capacity(set.len());
        for kind in [
            CatalogKind::Models,
            CatalogKind::Commands,
            CatalogKind::Config,
        ] {
            if set.contains(&kind) {
                out.push(kind);
            }
        }
        out
    }
}

/// Broadcast payload emitted after cache invalidation and idle-session parking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogChangedEvent {
    pub kinds: Vec<CatalogKind>,
    pub cwd: Option<PathBuf>,
    pub revision: u64,
    pub parked_session_ids: Vec<String>,
}

enum WatcherCmd {
    RegisterWorkspace {
        cwd: PathBuf,
        extra_dirs: Vec<PathBuf>,
    },
    SyncGlobalSettingsStamp,
    Shutdown,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum DirRole {
    AgentRoot,
    ProjectPi(PathBuf),
    Commands(Option<PathBuf>),
}

#[derive(Debug, Clone)]
struct WorkspaceWatchEntry {
    canonical_cwd: PathBuf,
    raw_cwd: PathBuf,
    extra_dirs: Vec<PathBuf>,
    watched_entries: Vec<(PathBuf, DirRole)>,
}

/// Pool-owned lazy handle to the background `notify::RecommendedWatcher` actor.
pub(crate) struct CatalogWatcher {
    cmd_tx: mpsc::UnboundedSender<WatcherCmd>,
    watched_dir_count: Arc<AtomicUsize>,
}

impl CatalogWatcher {
    pub(crate) fn spawn<F, Fut>(agent_dir: PathBuf, on_change: F) -> Self
    where
        F: Fn(Vec<CatalogKind>, Option<PathBuf>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let watched_dir_count = Arc::new(AtomicUsize::new(0));
        let count_clone = Arc::clone(&watched_dir_count);

        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                run_watcher_actor(agent_dir, cmd_rx, count_clone, on_change).await;
            });
        }

        Self {
            cmd_tx,
            watched_dir_count,
        }
    }

    pub(crate) fn register_workspace(&self, cwd: PathBuf, extra_dirs: Vec<PathBuf>) {
        let _ = self
            .cmd_tx
            .send(WatcherCmd::RegisterWorkspace { cwd, extra_dirs });
    }

    /// Updates the watcher's baseline `FileStamp` for `<agent_dir>/settings.json` after an
    /// internal write-through mutation so the delayed OS event does not echo back as an
    /// external edit.
    pub(crate) fn sync_global_settings_stamp(&self) {
        let _ = self.cmd_tx.send(WatcherCmd::SyncGlobalSettingsStamp);
    }

    pub(crate) fn watched_dir_count(&self) -> usize {
        self.watched_dir_count.load(Ordering::Acquire)
    }

    pub(crate) fn shutdown(&self) {
        let _ = self.cmd_tx.send(WatcherCmd::Shutdown);
    }
}

impl Drop for CatalogWatcher {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct WatcherState {
    agent_dir: PathBuf,
    watcher: Option<notify::RecommendedWatcher>,
    watched_dirs: HashMap<PathBuf, Vec<DirRole>>,
    watched_dir_inodes: HashMap<PathBuf, Option<(u64, u64)>>,
    global_entries: Vec<(PathBuf, DirRole)>,
    workspaces: Vec<WorkspaceWatchEntry>,
    watched_dir_count: Arc<AtomicUsize>,
    watch_mutations: usize,
    model_stamps: BTreeMap<PathBuf, Option<FileStamp>>,
    config_stamps: BTreeMap<PathBuf, Option<FileStamp>>,
    command_stamps: BTreeMap<Option<PathBuf>, BTreeMap<PathBuf, Option<FileStamp>>>,
}

impl WatcherState {
    fn new(
        agent_dir: PathBuf,
        watcher: Option<notify::RecommendedWatcher>,
        watched_dir_count: Arc<AtomicUsize>,
    ) -> Self {
        let canonical_agent =
            std::fs::canonicalize(&agent_dir).unwrap_or_else(|_| agent_dir.clone());
        let mut state = Self {
            agent_dir: canonical_agent,
            watcher,
            watched_dirs: HashMap::new(),
            watched_dir_inodes: HashMap::new(),
            global_entries: Vec::new(),
            workspaces: Vec::new(),
            watched_dir_count,
            watch_mutations: 0,
            model_stamps: BTreeMap::new(),
            config_stamps: BTreeMap::new(),
            command_stamps: BTreeMap::new(),
        };
        state.refresh_global_watches();
        state.model_stamps = state.capture_model_stamps(None);
        state.config_stamps = state.capture_config_stamps(None);
        state
            .command_stamps
            .insert(None, state.capture_command_stamps(None));
        state
    }

    fn refresh_global_watches(&mut self) {
        let old = std::mem::take(&mut self.global_entries);
        let mut desired: Vec<(PathBuf, DirRole)> = Vec::new();
        desired.push((self.agent_dir.clone(), DirRole::AgentRoot));
        let mut seen_inodes = HashSet::new();
        for sub in ["skills", "prompts"] {
            let root = self.agent_dir.join(sub);
            collect_non_recursive_command_dirs(&root, None, &mut seen_inodes, &mut desired);
        }

        let mut next_global: Vec<(PathBuf, DirRole)> = Vec::new();
        let mut desired_set: HashSet<(PathBuf, DirRole)> = HashSet::new();
        for (dir, role) in desired {
            let canonical = std::fs::canonicalize(&dir).unwrap_or(dir);
            if !desired_set.insert((canonical.clone(), role.clone())) {
                continue;
            }
            if self.add_dir_role(canonical.clone(), role.clone()) {
                next_global.push((canonical, role));
            }
        }
        // Only remove global watches that are genuinely no longer desired so active
        // FSEvents streams on unchanged directories (like `<agent_dir>`) never restart.
        for (old_dir, old_role) in old {
            if !desired_set.contains(&(old_dir.clone(), old_role.clone())) {
                self.remove_dir_role(&old_dir, |role| role == &old_role);
            }
        }
        self.global_entries = next_global;
    }

    fn register_workspace(&mut self, cwd: PathBuf, extra_dirs: Vec<PathBuf>) {
        let canonical_cwd = std::fs::canonicalize(&cwd).unwrap_or_else(|_| cwd.clone());
        // Update existing LRU entry via set-diff so unchanged directories never unwatch/re-watch.
        if let Some(pos) = self
            .workspaces
            .iter()
            .position(|entry| entry.canonical_cwd == canonical_cwd)
        {
            let mut existing = self.workspaces.remove(pos);
            existing.extra_dirs = extra_dirs;
            self.sync_workspace_watches(&mut existing);
            self.workspaces.push(existing);
            return;
        }

        if self.workspaces.len() >= MAX_WATCHED_WORKSPACES {
            let evicted = self.workspaces.remove(0);
            for (dir, role) in evicted.watched_entries {
                self.remove_dir_role(&dir, |r| r == &role);
            }
            self.command_stamps.remove(&Some(evicted.canonical_cwd));
        }

        let mut entry = WorkspaceWatchEntry {
            canonical_cwd: canonical_cwd.clone(),
            raw_cwd: cwd,
            extra_dirs,
            watched_entries: Vec::new(),
        };
        self.sync_workspace_watches(&mut entry);
        let ws_key = Some(canonical_cwd.clone());
        let cmd_stamps = self.capture_command_stamps(Some(&canonical_cwd));
        self.command_stamps.insert(ws_key, cmd_stamps);
        let proj_settings = canonical_cwd.join(".pi").join("settings.json");
        let stamp = FileStamp::of(&proj_settings);
        self.config_stamps.insert(proj_settings.clone(), stamp);
        self.model_stamps.insert(proj_settings, stamp);
        self.workspaces.push(entry);
    }

    fn sync_workspace_watches(&mut self, entry: &mut WorkspaceWatchEntry) {
        let mut desired: Vec<(PathBuf, DirRole)> = Vec::new();
        let dot_pi = entry.canonical_cwd.join(".pi");
        let canon_dot_pi = std::fs::canonicalize(&dot_pi).unwrap_or_else(|_| dot_pi.clone());
        if canon_dot_pi.is_dir() {
            desired.push((
                canon_dot_pi.clone(),
                DirRole::ProjectPi(entry.canonical_cwd.clone()),
            ));
        }
        let mut seen_inodes = HashSet::new();
        for root in [
            dot_pi.join("skills"),
            dot_pi.join("prompts"),
            entry.canonical_cwd.join(".agents").join("skills"),
        ] {
            collect_non_recursive_command_dirs(
                &root,
                Some(entry.canonical_cwd.clone()),
                &mut seen_inodes,
                &mut desired,
            );
        }
        for extra in &entry.extra_dirs {
            let canon_extra = std::fs::canonicalize(extra).unwrap_or_else(|_| extra.clone());
            if canon_extra == self.agent_dir || canon_extra == canon_dot_pi {
                continue;
            }
            if self
                .watched_dirs
                .get(&canon_extra)
                .is_some_and(|roles| roles.contains(&DirRole::Commands(None)))
            {
                continue;
            }
            let scope = if canon_extra.starts_with(&self.agent_dir) {
                None
            } else {
                Some(entry.canonical_cwd.clone())
            };
            let is_container_root = canon_extra
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|name| matches!(name, "skills" | "prompts"));
            if is_container_root {
                collect_non_recursive_command_dirs(
                    &canon_extra,
                    scope,
                    &mut seen_inodes,
                    &mut desired,
                );
            } else if canon_extra.is_dir() {
                if let Some(inode) = dir_inode_key(&canon_extra)
                    && !seen_inodes.insert(inode)
                {
                    continue;
                }
                desired.push((canon_extra, DirRole::Commands(scope)));
            }
        }

        let old_ws = std::mem::take(&mut entry.watched_entries);
        let mut next_ws: Vec<(PathBuf, DirRole)> = Vec::new();
        let mut desired_ws_set: HashSet<(PathBuf, DirRole)> = HashSet::new();
        for (dir, role) in desired {
            let canonical = std::fs::canonicalize(&dir).unwrap_or(dir);
            let is_global = matches!(role, DirRole::Commands(None));
            if is_global {
                if self.add_dir_role(canonical.clone(), role.clone()) {
                    let pair = (canonical, role);
                    if !self.global_entries.contains(&pair) {
                        self.global_entries.push(pair);
                    }
                }
            } else {
                let pair = (canonical.clone(), role.clone());
                if !desired_ws_set.insert(pair.clone()) {
                    continue;
                }
                if self.add_dir_role(canonical, role) {
                    next_ws.push(pair);
                }
            }
        }
        for (old_dir, old_role) in old_ws {
            if !desired_ws_set.contains(&(old_dir.clone(), old_role.clone())) {
                self.remove_dir_role(&old_dir, |r| r == &old_role);
            }
        }
        entry.watched_entries = next_ws;
    }

    fn add_dir_role(&mut self, dir: PathBuf, role: DirRole) -> bool {
        if !dir.is_dir() {
            return false;
        }
        let canonical = std::fs::canonicalize(&dir).unwrap_or(dir);
        if let Some(roles) = self.watched_dirs.get_mut(&canonical) {
            if !roles.contains(&role) {
                roles.push(role);
            }
            return true;
        }
        if self.watched_dirs.len() >= MAX_WATCHED_DIRS {
            return false;
        }
        let inode = dir_inode_key(&canonical);
        if let Some(ref mut watcher) = self.watcher
            && watcher
                .watch(&canonical, RecursiveMode::NonRecursive)
                .is_err()
        {
            return false;
        }
        self.watched_dirs.insert(canonical.clone(), vec![role]);
        self.watched_dir_inodes.insert(canonical, inode);
        self.watch_mutations += 1;
        self.watched_dir_count
            .store(self.watched_dirs.len(), Ordering::Release);
        true
    }

    fn remove_dir_role<F>(&mut self, dir: &Path, mut pred: F)
    where
        F: FnMut(&DirRole) -> bool,
    {
        let canonical = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
        let should_unwatch = if let Some(roles) = self.watched_dirs.get_mut(&canonical) {
            roles.retain(|r| !pred(r));
            roles.is_empty()
        } else {
            false
        };
        if should_unwatch {
            self.watched_dirs.remove(&canonical);
            self.watched_dir_inodes.remove(&canonical);
            if let Some(ref mut watcher) = self.watcher {
                let _ = watcher.unwatch(&canonical);
            }
            self.watch_mutations += 1;
            self.watched_dir_count
                .store(self.watched_dirs.len(), Ordering::Release);
        }
    }

    fn classify_event(&self, event: &Event) -> Vec<(Option<PathBuf>, CatalogKind)> {
        let mut matches = Vec::new();
        for raw_path in &event.paths {
            let norm = normalize_event_path(raw_path);
            let file_name = norm.file_name().and_then(|s| s.to_str()).unwrap_or("");
            let parent = norm.parent().map(Path::to_path_buf);

            // Check if the path itself is a watched directory, or its parent is a watched directory.
            let mut roles_to_check: Vec<(&Path, &DirRole)> = Vec::new();
            if let Some(roles) = self.watched_dirs.get(&norm) {
                for r in roles {
                    roles_to_check.push((&norm, r));
                }
            }
            if let Some(ref p) = parent
                && let Some(roles) = self.watched_dirs.get(p)
            {
                for r in roles {
                    roles_to_check.push((p, r));
                }
            }

            for (matched_dir, role) in roles_to_check {
                let is_dir_itself = matched_dir == norm.as_path();
                match role {
                    DirRole::AgentRoot => {
                        if is_dir_itself {
                            continue;
                        }
                        match file_name {
                            "models.json" | "models-store.json" | "auth.json" => {
                                matches.push((None, CatalogKind::Models));
                            }
                            "settings.json" | "workspaces.json" => {
                                matches.push((None, CatalogKind::Config));
                                matches.push((None, CatalogKind::Models));
                            }
                            "skills" | "prompts" => {
                                matches.push((None, CatalogKind::Commands));
                            }
                            // Strictly ignore sessions.db, sessions.db-wal, sessions.db-shm,
                            // temp files (*.tmp), and unrelated agent_dir files.
                            _ => {}
                        }
                    }
                    DirRole::ProjectPi(cwd) => {
                        if is_dir_itself {
                            continue;
                        }
                        match file_name {
                            "settings.json" => {
                                matches.push((Some(cwd.clone()), CatalogKind::Config));
                                matches.push((Some(cwd.clone()), CatalogKind::Models));
                            }
                            "skills" | "prompts" => {
                                matches.push((Some(cwd.clone()), CatalogKind::Commands));
                            }
                            _ => {}
                        }
                    }
                    DirRole::Commands(scope_cwd) => {
                        if matches!(file_name, ".DS_Store" | ".git")
                            || file_name.ends_with(".tmp")
                            || file_name.ends_with('~')
                        {
                            continue;
                        }
                        matches.push((scope_cwd.clone(), CatalogKind::Commands));
                    }
                }
            }
        }
        matches
    }

    fn capture_model_stamps(&self, cwd: Option<&Path>) -> BTreeMap<PathBuf, Option<FileStamp>> {
        let mut map = BTreeMap::new();
        match cwd {
            None => {
                for name in [
                    "models.json",
                    "models-store.json",
                    "auth.json",
                    "settings.json",
                    "workspaces.json",
                ] {
                    let p = self.agent_dir.join(name);
                    map.insert(p.clone(), FileStamp::of(&p));
                }
            }
            Some(dir) => {
                let p = dir.join(".pi").join("settings.json");
                map.insert(p.clone(), FileStamp::of(&p));
            }
        }
        map
    }

    fn capture_config_stamps(&self, cwd: Option<&Path>) -> BTreeMap<PathBuf, Option<FileStamp>> {
        let mut map = BTreeMap::new();
        match cwd {
            None => {
                for name in ["settings.json", "workspaces.json"] {
                    let p = self.agent_dir.join(name);
                    map.insert(p.clone(), FileStamp::of(&p));
                }
            }
            Some(dir) => {
                let p = dir.join(".pi").join("settings.json");
                map.insert(p.clone(), FileStamp::of(&p));
            }
        }
        map
    }

    fn capture_command_stamps(&self, cwd: Option<&Path>) -> BTreeMap<PathBuf, Option<FileStamp>> {
        let mut map = BTreeMap::new();
        for (dir, roles) in &self.watched_dirs {
            let matches_scope = roles.iter().any(|role| match role {
                DirRole::Commands(scope) => scope.as_deref() == cwd,
                _ => false,
            });
            if !matches_scope {
                continue;
            }
            map.insert(dir.clone(), FileStamp::of(dir));
            if let Ok(entries) = std::fs::read_dir(dir) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_file()
                        && path
                            .extension()
                            .and_then(|e| e.to_str())
                            .is_some_and(|ext| ext.eq_ignore_ascii_case("md"))
                    {
                        map.insert(path.clone(), FileStamp::of(&path));
                    }
                }
            }
        }
        map
    }

    fn sync_global_settings_stamp(&mut self) {
        let settings_path = self.agent_dir.join("settings.json");
        let stamp = FileStamp::of(&settings_path);
        self.model_stamps.insert(settings_path.clone(), stamp);
        self.config_stamps.insert(settings_path, stamp);
    }

    fn verify_and_update_stamps(
        &mut self,
        cwd: Option<&Path>,
        candidate_kinds: &HashSet<CatalogKind>,
    ) -> Vec<CatalogKind> {
        let mut confirmed = Vec::new();

        if candidate_kinds.contains(&CatalogKind::Models) {
            let next = self.capture_model_stamps(cwd);
            let mut changed = false;
            for (path, stamp) in next {
                if self.model_stamps.get(&path).copied().flatten() != stamp {
                    changed = true;
                }
                self.model_stamps.insert(path, stamp);
            }
            if changed {
                confirmed.push(CatalogKind::Models);
            }
        }

        if candidate_kinds.contains(&CatalogKind::Config) {
            let next = self.capture_config_stamps(cwd);
            let mut changed = false;
            for (path, stamp) in next {
                if self.config_stamps.get(&path).copied().flatten() != stamp {
                    changed = true;
                }
                self.config_stamps.insert(path, stamp);
            }
            if changed {
                confirmed.push(CatalogKind::Config);
            }
        }

        if candidate_kinds.contains(&CatalogKind::Commands) {
            // Re-scan watched skill/prompt subdirs so newly created skill folders are picked up.
            if cwd.is_none() {
                self.refresh_global_watches();
            } else if let Some(target_cwd) = cwd
                && let Some(pos) = self
                    .workspaces
                    .iter()
                    .position(|w| w.canonical_cwd == target_cwd)
            {
                let raw = self.workspaces[pos].raw_cwd.clone();
                let extra = self.workspaces[pos].extra_dirs.clone();
                self.register_workspace(raw, extra);
            }
            let next = self.capture_command_stamps(cwd);
            let key = cwd.map(Path::to_path_buf);
            let changed = self.command_stamps.get(&key) != Some(&next);
            self.command_stamps.insert(key, next);
            if changed {
                confirmed.push(CatalogKind::Commands);
            }
        }

        CatalogKind::canonical_order(confirmed)
    }
}

async fn run_watcher_actor<F, Fut>(
    agent_dir: PathBuf,
    mut cmd_rx: mpsc::UnboundedReceiver<WatcherCmd>,
    watched_dir_count: Arc<AtomicUsize>,
    on_change: F,
) where
    F: Fn(Vec<CatalogKind>, Option<PathBuf>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let (fs_tx, mut fs_rx) = mpsc::unbounded_channel::<Event>();
    let watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
        if let Ok(event) = res {
            let _ = fs_tx.send(event);
        }
    })
    .ok();

    let mut state = WatcherState::new(agent_dir, watcher, watched_dir_count);
    let mut pending: HashMap<Option<PathBuf>, HashSet<CatalogKind>> = HashMap::new();
    let mut first_pending: Option<Instant> = None;
    let mut debounce_deadline: Option<Instant> = None;

    loop {
        let sleep_fut = async {
            if let Some(deadline) = debounce_deadline {
                tokio::time::sleep_until(deadline).await;
            } else {
                std::future::pending::<()>().await;
            }
        };

        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(WatcherCmd::RegisterWorkspace { cwd, extra_dirs }) => {
                        state.register_workspace(cwd, extra_dirs);
                    }
                    Some(WatcherCmd::SyncGlobalSettingsStamp) => {
                        state.sync_global_settings_stamp();
                    }
                    Some(WatcherCmd::Shutdown) | None => break,
                }
            }
            maybe_event = fs_rx.recv() => {
                let Some(event) = maybe_event else {
                    break;
                };
                let classified = state.classify_event(&event);
                if !classified.is_empty() {
                    let now = Instant::now();
                    let first = *first_pending.get_or_insert(now);
                    let quiet = now + DEBOUNCE_QUIET_WINDOW;
                    let ceiling = first + DEBOUNCE_MAX_WAIT;
                    debounce_deadline = Some(quiet.min(ceiling));
                    for (scope_cwd, kind) in classified {
                        pending.entry(scope_cwd).or_default().insert(kind);
                    }
                }
            }
            _ = sleep_fut, if debounce_deadline.is_some() => {
                debounce_deadline = None;
                first_pending = None;
                let batch = std::mem::take(&mut pending);
                for (scope_cwd, candidate_kinds) in batch {
                    let confirmed = state.verify_and_update_stamps(
                        scope_cwd.as_deref(),
                        &candidate_kinds,
                    );
                    if !confirmed.is_empty() {
                        on_change(confirmed, scope_cwd).await;
                    }
                }
            }
        }
    }
}

fn collect_non_recursive_command_dirs(
    root: &Path,
    scope_cwd: Option<PathBuf>,
    seen_inodes: &mut HashSet<(u64, u64)>,
    out: &mut Vec<(PathBuf, DirRole)>,
) {
    if !root.is_dir() {
        return;
    }
    let canonical_root = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    if let Some(inode) = dir_inode_key(&canonical_root)
        && !seen_inodes.insert(inode)
    {
        return;
    }
    out.push((canonical_root.clone(), DirRole::Commands(scope_cwd.clone())));

    let Ok(entries) = std::fs::read_dir(&canonical_root) else {
        return;
    };
    for entry in entries.flatten() {
        let child = entry.path();
        if !child.is_dir() {
            continue;
        }
        let canonical_child = match std::fs::canonicalize(&child) {
            Ok(p) => p,
            Err(_) => continue,
        };
        if let Some(inode) = dir_inode_key(&canonical_child)
            && !seen_inodes.insert(inode)
        {
            // Defeat cyclic symlinks (e.g., skills/loop -> skills).
            continue;
        }
        out.push((canonical_child, DirRole::Commands(scope_cwd.clone())));
    }
}

fn normalize_event_path(raw: &Path) -> PathBuf {
    if let Ok(canon) = std::fs::canonicalize(raw) {
        return canon;
    }
    if let (Some(parent), Some(name)) = (raw.parent(), raw.file_name())
        && let Ok(canon_parent) = std::fs::canonicalize(parent)
    {
        return canon_parent.join(name);
    }
    raw.to_path_buf()
}

fn dir_inode_key(path: &Path) -> Option<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::metadata(path).ok()?;
        Some((meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn re_registering_unchanged_workspace_and_global_watches_does_zero_watch_mutations() {
        let dir = tempfile::tempdir().unwrap();
        let agent = dir.path().join("agent");
        let proj = dir.path().join("proj");
        std::fs::create_dir_all(agent.join("skills/a")).unwrap();
        std::fs::create_dir_all(proj.join(".pi/skills/b")).unwrap();

        let count = Arc::new(AtomicUsize::new(0));
        let mut state = WatcherState::new(agent.clone(), None, count);
        state.register_workspace(proj.clone(), vec![]);
        let after_first = state.watch_mutations;
        assert!(after_first > 0);

        state.register_workspace(proj.clone(), vec![]);
        assert_eq!(
            state.watch_mutations, after_first,
            "repeated register_workspace with unchanged dirs must not unwatch/re-watch"
        );

        state.refresh_global_watches();
        assert_eq!(
            state.watch_mutations, after_first,
            "refresh_global_watches with unchanged dirs must not unwatch/re-watch agent_dir"
        );
    }

    #[cfg(unix)]
    #[test]
    fn sync_workspace_watches_does_not_mis_scope_global_symlinked_skill_or_watch_child_subdirs() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let agent = dir.path().join("agent");
        let proj = dir.path().join("proj");
        let ext_skill = dir.path().join("skillshare/ext-skill");
        std::fs::create_dir_all(agent.join("skills")).unwrap();
        std::fs::create_dir_all(&proj).unwrap();
        std::fs::create_dir_all(ext_skill.join("references")).unwrap();
        std::fs::write(
            ext_skill.join("SKILL.md"),
            "---\nname: ext-skill\n---\nbody\n",
        )
        .unwrap();
        symlink(&ext_skill, agent.join("skills/ext-skill")).unwrap();

        let count = Arc::new(AtomicUsize::new(0));
        let mut state = WatcherState::new(agent.clone(), None, count);
        state.register_workspace(proj.clone(), vec![ext_skill.clone()]);

        let canon_ext = std::fs::canonicalize(&ext_skill).unwrap();
        let canon_refs = std::fs::canonicalize(ext_skill.join("references")).unwrap();
        let roles = state
            .watched_dirs
            .get(&canon_ext)
            .expect("global symlinked skill must remain watched");
        assert_eq!(
            roles,
            &vec![DirRole::Commands(None)],
            "global symlinked skill must NOT gain project-scoped DirRole::Commands(Some(proj))"
        );
        assert!(
            !state.watched_dirs.contains_key(&canon_refs),
            "leaf skill references/ subdir must NOT be added to watched_dirs"
        );
    }
}
