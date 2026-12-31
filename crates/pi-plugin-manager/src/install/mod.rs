use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::net::IpAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use base64::Engine as _;
use futures::future::{BoxFuture, Shared};
use futures::{FutureExt, StreamExt};
use semver::{Version, VersionReq};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use url::Url;

use crate::HOST_TARGET;
const INTENT_SCHEMA: u32 = 1;
const LOCK_SCHEMA: u32 = 1;
const RELEASE_SCHEMA: u32 = 1;
const REGISTRY_SCHEMA: u32 = 1;
const MAX_REDIRECT_HOPS: usize = 5;
const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;
const MAX_ARTIFACT_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum PluginManagerError {
    #[error("cannot access plugin package state at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid plugin package data at {location}: {message}")]
    InvalidData { location: String, message: String },
    #[error(
        "plugin source {location} is unsupported; use a local path, HTTP URL, github:owner/repo@tag, or registry:id@version"
    )]
    UnsupportedSource { location: String },
    #[error("plugin source {location} requires a registry URL")]
    RegistryRequired { location: String },
    #[error("plugin {id} has no version satisfying {requirement}")]
    VersionNotFound { id: String, requirement: String },
    #[error("plugin {id} has no artifact for host target {target}")]
    MissingArtifact { id: String, target: String },
    #[error("plugin artifact hash mismatch for {location}: expected {expected}, got {actual}")]
    HashMismatch {
        location: String,
        expected: String,
        actual: String,
    },
    #[error("plugin download failed for {url}: {message}")]
    Download { url: String, message: String },
    #[error("plugin download from {url} exceeds the {limit}-byte limit")]
    DownloadTooLarge { url: String, limit: u64 },
    #[error("plugin {id} is not installed in {scope} scope")]
    NotInstalled { id: String, scope: &'static str },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallScope {
    Global,
    Project,
}

impl InstallScope {
    fn name(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Project => "project",
        }
    }
}

#[derive(Debug, Clone)]
pub struct PluginManagerOptions {
    pub cwd: PathBuf,
    pub agent_dir: PathBuf,
    pub target: String,
    pub registry: Option<String>,
}

impl PluginManagerOptions {
    pub fn new(cwd: impl Into<PathBuf>, agent_dir: impl Into<PathBuf>) -> Self {
        Self {
            cwd: cwd.into(),
            agent_dir: agent_dir.into(),
            target: HOST_TARGET.to_string(),
            registry: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PluginIntent {
    pub id: String,
    pub source: String,
    #[serde(default = "any_version")]
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_key: Option<String>,
    #[serde(default = "empty_options")]
    pub options: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PluginIntentFile {
    pub schema: u32,
    #[serde(default)]
    pub plugins: Vec<PluginIntent>,
}

impl Default for PluginIntentFile {
    fn default() -> Self {
        Self {
            schema: INTENT_SCHEMA,
            plugins: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct LockedPlugin {
    pub id: String,
    pub version: String,
    pub kind: String,
    pub source: String,
    pub target: String,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    pub artifact: String,
    #[serde(default = "empty_options")]
    pub options: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PluginLockFile {
    pub schema: u32,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent_sha256: Option<String>,
    #[serde(default)]
    pub plugins: Vec<LockedPlugin>,
}

impl PluginLockFile {
    fn empty(target: impl Into<String>) -> Self {
        Self {
            schema: LOCK_SCHEMA,
            target: target.into(),
            intent_sha256: None,
            plugins: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileStatus {
    Unchanged,
    Repaired,
    Updated,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InstalledPlugin {
    pub id: String,
    pub version: String,
    pub kind: String,
    pub source: String,
    pub target: String,
    pub sha256: String,
}

impl From<&LockedPlugin> for InstalledPlugin {
    fn from(plugin: &LockedPlugin) -> Self {
        Self {
            id: plugin.id.clone(),
            version: plugin.version.clone(),
            kind: plugin.kind.clone(),
            source: plugin.source.clone(),
            target: plugin.target.clone(),
            sha256: plugin.sha256.clone(),
        }
    }
}

/// Read-only package state. Installation does not imply ABI validation or runtime loading.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginPackageSnapshot {
    pub path: PathBuf,
    pub lock_path: PathBuf,
    pub target: String,
    pub plugins: Vec<PluginPackageRow>,
    pub intent_current: Option<bool>,
    pub diagnostics: Vec<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginPackageRow {
    pub id: String,
    pub source: String,
    pub requested_version: Option<String>,
    pub configured: bool,
    pub installed: Option<InstalledPlugin>,
}

#[derive(Clone)]
struct PluginHttpClients {
    same_origin: reqwest::Client,
    strict_public: reqwest::Client,
}

struct PluginDnsResolver {
    allow_private_non_loopback: bool,
}

impl reqwest::dns::Resolve for PluginDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().trim_end_matches('.').to_owned();
        let allow_private = self.allow_private_non_loopback;
        Box::pin(async move {
            let addrs: Vec<std::net::SocketAddr> =
                tokio::net::lookup_host((host.as_str(), 0)).await?.collect();
            validate_resolved_domain_ips(
                &host,
                addrs.iter().map(std::net::SocketAddr::ip),
                allow_private,
            )
            .map_err(|reason| {
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    reason,
                )) as Box<dyn std::error::Error + Send + Sync>
            })?;
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

#[derive(Clone)]
pub struct PluginManager {
    options: PluginManagerOptions,
    client: Shared<BoxFuture<'static, Result<PluginHttpClients, String>>>,
}

#[must_use = "prepared plugin state must be committed or rolled back"]
pub struct PreparedPluginReconcile {
    manager: PluginManager,
    paths: ScopePaths,
    previous_lock: Option<PluginLockFile>,
    current_lock: PluginLockFile,
    status: ReconcileStatus,
    finished: bool,
    _guard: Option<StateGuard>,
}

impl PreparedPluginReconcile {
    pub fn status(&self) -> ReconcileStatus {
        self.status
    }

    pub fn installed(&self) -> Vec<InstalledPlugin> {
        self.current_lock
            .plugins
            .iter()
            .map(InstalledPlugin::from)
            .collect()
    }

    pub fn commit(mut self) {
        self.finished = true;
    }

    pub fn rollback(mut self) -> Result<(), PluginManagerError> {
        self.rollback_in_place()
    }

    fn rollback_in_place(&mut self) -> Result<(), PluginManagerError> {
        if self.finished || self.status != ReconcileStatus::Updated {
            self.finished = true;
            return Ok(());
        }
        if let Some(previous_lock) = &self.previous_lock {
            write_json_atomic(&self.paths.lock, previous_lock)?;
            self.manager.activate(&self.paths, previous_lock)?;
        } else {
            remove_file_if_exists(&self.paths.lock)?;
            remove_dir_if_exists(&self.paths.active)?;
        }
        self.finished = true;
        Ok(())
    }
}

impl Drop for PreparedPluginReconcile {
    fn drop(&mut self) {
        let _ = self.rollback_in_place();
    }
}

impl PluginManager {
    pub fn new(options: PluginManagerOptions) -> Result<Self, PluginManagerError> {
        // Local package inspection/reconcile must not load TLS roots. All clones share
        // the first download's initialization, even if its original caller is cancelled.
        let client = async {
            tokio::task::spawn_blocking(|| {
                // Workspace deliberately uses rustls's `ring` provider to avoid native `aws-lc-sys`/cmake builds.
                #[allow(deprecated)]
                let _ = rustls::crypto::ring::default_provider().install_default();
                let build_with_resolver = |allow_private_non_loopback: bool| {
                    reqwest::Client::builder()
                        .user_agent(concat!("pi-rs/", env!("CARGO_PKG_VERSION")))
                        .redirect(reqwest::redirect::Policy::none())
                        .dns_resolver(std::sync::Arc::new(PluginDnsResolver {
                            allow_private_non_loopback,
                        }))
                        .connect_timeout(std::time::Duration::from_secs(10))
                        .timeout(std::time::Duration::from_secs(120))
                        .build()
                        .map_err(|error| error.to_string())
                };
                Ok(PluginHttpClients {
                    same_origin: build_with_resolver(true)?,
                    strict_public: build_with_resolver(false)?,
                })
            })
            .await
            .map_err(|error| format!("HTTP client initialization task failed: {error}"))?
        }
        .boxed()
        .shared();
        Ok(Self { options, client })
    }

    pub async fn install(
        &self,
        source: impl Into<String>,
        version: Option<&str>,
        scope: InstallScope,
    ) -> Result<InstalledPlugin, PluginManagerError> {
        let source = source.into();
        let (source, requirement) = normalize_install_source(&source, version)?;
        let paths = self.scope_paths(scope);
        let cwd_for_source = self.options.cwd.clone();
        let active_for_source = paths.active.clone();
        let source = run_blocking_io("plugin source resolution", move || {
            let canonical = canonical_local_source(&source, &cwd_for_source)?;
            reject_discovered_source(&canonical, &active_for_source)?;
            Ok(canonical)
        })
        .await?;
        let _guard = StateGuard::acquire_async(paths.guard.clone()).await?;
        let intent_path = paths.intent.clone();
        let lock_path = paths.lock.clone();
        let target_for_lock = self.options.target.clone();
        let (mut intent, previous_lock) = run_blocking_io("plugin state read", move || {
            let intent = read_intent(&intent_path)?;
            let lock = read_lock(&lock_path, &target_for_lock)?;
            Ok((intent, lock))
        })
        .await?;
        let previous_intent = intent.clone();
        let preview = self.resolve_source(&source, &requirement).await?;
        let existing_plugin = intent.plugins.iter().find(|plugin| plugin.id == preview.id);
        let sha256 = existing_plugin.and_then(|plugin| plugin.sha256.clone());
        let public_key = existing_plugin.and_then(|plugin| plugin.public_key.clone());
        let options = existing_plugin
            .map(|plugin| plugin.options.clone())
            .unwrap_or_else(empty_options);
        let desired = PluginIntent {
            id: preview.id.clone(),
            source: source.clone(),
            version: requirement.to_string(),
            sha256,
            public_key,
            options,
        };
        if let Some(existing) = intent
            .plugins
            .iter_mut()
            .find(|plugin| plugin.id == desired.id)
        {
            *existing = desired;
        } else {
            intent.plugins.push(desired);
        }
        let mut preferred = locked_versions(&previous_lock)?;
        preferred.remove(&preview.id);
        let candidates = self.resolve_intent(&intent, &preferred).await?;
        let manager = self.clone();
        let lock = run_blocking_io("plugin install commit", move || {
            let lock = manager.install_candidates(&paths, &intent, candidates)?;
            manager.commit_state(&paths, &previous_intent, &previous_lock, &intent, &lock)?;
            Ok(lock)
        })
        .await?;
        lock.plugins
            .iter()
            .find(|plugin| plugin.id == preview.id)
            .map(InstalledPlugin::from)
            .ok_or_else(|| PluginManagerError::InvalidData {
                location: source,
                message: "resolved root disappeared from the lock file".to_string(),
            })
    }

    pub fn list(&self, scope: InstallScope) -> Result<Vec<InstalledPlugin>, PluginManagerError> {
        let paths = self.scope_paths(scope);
        let lock = read_lock(&paths.lock, &self.options.target)?;
        validate_lock_target(&lock, &self.options.target, &paths.lock)?;
        Ok(lock.plugins.iter().map(InstalledPlugin::from).collect())
    }

    /// Inspect intent and lock only: no reconciliation, artifact reads, or directory creation.
    /// A concurrent writer returns a diagnostic instead of exposing its uncommitted lock.
    pub fn snapshot(&self, scope: InstallScope) -> PluginPackageSnapshot {
        let paths = self.scope_paths(scope);
        let mut snapshot = PluginPackageSnapshot {
            path: paths.intent.clone(),
            lock_path: paths.lock.clone(),
            target: self.options.target.clone(),
            plugins: Vec::new(),
            intent_current: None,
            diagnostics: Vec::new(),
        };
        let guard = match StateGuard::read_existing(&paths.guard) {
            Ok(guard) => guard,
            Err(error) => {
                snapshot.diagnostics.push(error.to_string());
                return snapshot;
            }
        };
        let intent = read_intent(&paths.intent);
        let lock = read_lock(&paths.lock, &self.options.target).and_then(|lock| {
            validate_lock_target(&lock, &self.options.target, &paths.lock)?;
            Ok(lock)
        });
        // A first-ever writer may have created its guard after our initial probe.
        // Do not publish a potentially mixed intent/lock snapshot in that case.
        if guard.is_none() {
            match StateGuard::read_existing(&paths.guard) {
                Ok(None) => {}
                _ => {
                    snapshot.diagnostics.push(
                        "Plugin package state changed during inspection; refresh to retry".into(),
                    );
                    return snapshot;
                }
            }
        }
        if let (Ok(intent), Ok(lock)) = (&intent, &lock) {
            match intent_digest(intent) {
                Ok(digest) => {
                    snapshot.intent_current = Some(
                        lock.intent_sha256.as_deref() == Some(&digest)
                            || (!paths.intent.exists() && !paths.lock.exists()),
                    )
                }
                Err(error) => snapshot.diagnostics.push(error.to_string()),
            }
        }
        match intent {
            Ok(intent) => {
                snapshot.plugins = intent
                    .plugins
                    .into_iter()
                    .map(|plugin| PluginPackageRow {
                        id: plugin.id,
                        source: plugin.source,
                        requested_version: Some(plugin.version),
                        configured: true,
                        installed: None,
                    })
                    .collect();
            }
            Err(error) => snapshot.diagnostics.push(error.to_string()),
        }
        match lock {
            Ok(lock) => {
                for plugin in lock.plugins {
                    let installed = InstalledPlugin::from(&plugin);
                    if let Some(row) = snapshot.plugins.iter_mut().find(|row| row.id == plugin.id) {
                        row.installed = Some(installed);
                    } else {
                        snapshot.plugins.push(PluginPackageRow {
                            id: plugin.id,
                            source: plugin.source,
                            requested_version: None,
                            configured: false,
                            installed: Some(installed),
                        });
                    }
                }
            }
            Err(error) => snapshot.diagnostics.push(error.to_string()),
        }
        snapshot
    }

    pub async fn sync(
        &self,
        scope: InstallScope,
    ) -> Result<Vec<InstalledPlugin>, PluginManagerError> {
        let prepared = self.prepare_reconcile_inner(scope, true).await?;
        let installed = prepared.installed();
        prepared.commit();
        Ok(installed)
    }

    pub async fn prepare_reconcile(
        &self,
        scope: InstallScope,
    ) -> Result<PreparedPluginReconcile, PluginManagerError> {
        self.prepare_reconcile_inner(scope, false).await
    }

    pub fn remove(
        &self,
        id: &str,
        scope: InstallScope,
    ) -> Result<InstalledPlugin, PluginManagerError> {
        let paths = self.scope_paths(scope);
        let _guard = StateGuard::acquire(&paths.guard)?;
        let mut intent = read_intent(&paths.intent)?;
        let lock = read_lock(&paths.lock, &self.options.target)?;
        validate_lock_target(&lock, &self.options.target, &paths.lock)?;
        let previous_intent = intent.clone();
        let removed = lock
            .plugins
            .iter()
            .find(|plugin| plugin.id == id)
            .map(InstalledPlugin::from)
            .ok_or_else(|| PluginManagerError::NotInstalled {
                id: id.to_string(),
                scope: scope.name(),
            })?;
        let previous_len = intent.plugins.len();
        intent.plugins.retain(|plugin| plugin.id != id);
        if intent.plugins.len() == previous_len {
            return Err(PluginManagerError::NotInstalled {
                id: id.to_string(),
                scope: scope.name(),
            });
        }
        let next_lock = PluginLockFile {
            schema: LOCK_SCHEMA,
            target: self.options.target.clone(),
            intent_sha256: Some(intent_digest(&intent)?),
            plugins: lock
                .plugins
                .iter()
                .filter(|plugin| plugin.id != id)
                .cloned()
                .collect(),
        };
        self.commit_state(&paths, &previous_intent, &lock, &intent, &next_lock)?;
        Ok(removed)
    }

    async fn prepare_reconcile_inner(
        &self,
        scope: InstallScope,
        force: bool,
    ) -> Result<PreparedPluginReconcile, PluginManagerError> {
        enum ReconcileInspection {
            Empty,
            Ready {
                guard: StateGuard,
                previous_lock: Option<PluginLockFile>,
                current_lock: PluginLockFile,
                status: ReconcileStatus,
            },
            NeedsUpdate {
                guard: StateGuard,
                intent: PluginIntentFile,
                previous_lock: PluginLockFile,
                previous_lock_existed: bool,
                preferred: HashMap<String, Version>,
            },
        }

        let paths = self.scope_paths(scope);
        let manager_for_inspect = self.clone();
        let paths_for_inspect = paths.clone();
        let inspection = run_blocking_io("plugin reconcile inspect", move || {
            if !paths_for_inspect.intent.exists()
                && !paths_for_inspect.lock.exists()
                && !paths_for_inspect.active.exists()
            {
                return Ok(ReconcileInspection::Empty);
            }
            let guard = StateGuard::acquire(&paths_for_inspect.guard)?;
            let intent = read_intent(&paths_for_inspect.intent)?;
            let previous_lock_existed = paths_for_inspect.lock.exists();
            let previous_lock =
                read_lock(&paths_for_inspect.lock, &manager_for_inspect.options.target)?;
            validate_lock_target(
                &previous_lock,
                &manager_for_inspect.options.target,
                &paths_for_inspect.lock,
            )?;
            let digest = intent_digest(&intent)?;
            let intent_current = previous_lock.intent_sha256.as_deref() == Some(digest.as_str())
                && intent_pins_match_lock(&intent, &previous_lock);
            let store_current = if intent_current {
                ensure_store_entries(&paths_for_inspect, &previous_lock)?
            } else {
                false
            };
            let local_sources_current = if intent_current {
                manager_for_inspect.local_roots_current(&intent, &previous_lock)?
            } else {
                false
            };
            if !force && intent_current && store_current && local_sources_current {
                let status = if activation_current(&paths_for_inspect, &previous_lock)? {
                    ReconcileStatus::Unchanged
                } else {
                    manager_for_inspect.activate(&paths_for_inspect, &previous_lock)?;
                    ReconcileStatus::Repaired
                };
                return Ok(ReconcileInspection::Ready {
                    guard,
                    previous_lock: previous_lock_existed.then_some(previous_lock.clone()),
                    current_lock: previous_lock,
                    status,
                });
            }
            let preferred = locked_versions(&previous_lock)?;
            Ok(ReconcileInspection::NeedsUpdate {
                guard,
                intent,
                previous_lock,
                previous_lock_existed,
                preferred,
            })
        })
        .await?;

        match inspection {
            ReconcileInspection::Empty => Ok(PreparedPluginReconcile {
                manager: self.clone(),
                paths,
                previous_lock: None,
                current_lock: PluginLockFile::empty(&self.options.target),
                status: ReconcileStatus::Unchanged,
                finished: false,
                _guard: None,
            }),
            ReconcileInspection::Ready {
                guard,
                previous_lock,
                current_lock,
                status,
            } => Ok(PreparedPluginReconcile {
                manager: self.clone(),
                paths,
                previous_lock,
                current_lock,
                status,
                finished: false,
                _guard: Some(guard),
            }),
            ReconcileInspection::NeedsUpdate {
                guard,
                intent,
                previous_lock,
                previous_lock_existed,
                preferred,
            } => {
                let candidates = self.resolve_intent(&intent, &preferred).await?;
                let manager_for_commit = self.clone();
                let paths_for_commit = paths.clone();
                let prev_lock_for_commit = previous_lock.clone();
                let lock = run_blocking_io("plugin reconcile commit", move || {
                    let lock = manager_for_commit.install_candidates(
                        &paths_for_commit,
                        &intent,
                        candidates,
                    )?;
                    write_json_atomic(&paths_for_commit.lock, &lock)?;
                    if let Err(error) = manager_for_commit.activate(&paths_for_commit, &lock) {
                        if previous_lock_existed {
                            let _ =
                                write_json_atomic(&paths_for_commit.lock, &prev_lock_for_commit);
                            let _ = manager_for_commit
                                .activate(&paths_for_commit, &prev_lock_for_commit);
                        } else {
                            let _ = remove_file_if_exists(&paths_for_commit.lock);
                            let _ = remove_dir_if_exists(&paths_for_commit.active);
                        }
                        return Err(error);
                    }
                    Ok(lock)
                })
                .await?;
                Ok(PreparedPluginReconcile {
                    manager: self.clone(),
                    paths,
                    previous_lock: previous_lock_existed.then_some(previous_lock),
                    current_lock: lock,
                    status: ReconcileStatus::Updated,
                    finished: false,
                    _guard: Some(guard),
                })
            }
        }
    }

    fn local_roots_current(
        &self,
        intent: &PluginIntentFile,
        lock: &PluginLockFile,
    ) -> Result<bool, PluginManagerError> {
        let locked = lock
            .plugins
            .iter()
            .map(|plugin| (plugin.id.as_str(), plugin))
            .collect::<HashMap<_, _>>();
        for plugin in &intent.plugins {
            let Some(path) = local_source_path(&plugin.source, &self.options.cwd) else {
                continue;
            };
            if !path.exists() {
                return Ok(false);
            }
            let requirement = parse_requirement(&plugin.version, &plugin.id)?;
            let candidate =
                resolve_local_package(&path, &plugin.source, &requirement, &self.options.target)?;
            let Some(locked) = locked.get(candidate.id.as_str()) else {
                return Ok(false);
            };
            if plugin.public_key.is_some()
                || plugin
                    .sha256
                    .as_ref()
                    .is_some_and(|expected| !candidate.sha256.eq_ignore_ascii_case(expected))
            {
                return Ok(false);
            }
            let effective_options = merge_options(&candidate.options, &plugin.options);
            if locked.version != candidate.version.to_string()
                || locked.sha256 != candidate.sha256
                || locked.options != effective_options
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn resolve_intent(
        &self,
        intent: &PluginIntentFile,
        preferred: &HashMap<String, Version>,
    ) -> Result<Vec<ResolvedCandidate>, PluginManagerError> {
        let mut resolved = Vec::with_capacity(intent.plugins.len());
        for plugin in &intent.plugins {
            let requirement = parse_requirement(&plugin.version, &plugin.id)?;
            let preferred_requirement = preferred
                .get(&plugin.id)
                .filter(|version| requirement.matches(version))
                .map(exact_requirement);
            let candidate = match self
                .resolve_source(
                    &plugin.source,
                    preferred_requirement.as_ref().unwrap_or(&requirement),
                )
                .await
            {
                Err(PluginManagerError::VersionNotFound { .. })
                    if preferred_requirement.is_some()
                        && local_source_path(&plugin.source, &self.options.cwd).is_some() =>
                {
                    self.resolve_source(&plugin.source, &requirement).await?
                }
                result => result?,
            };
            if plugin.id != candidate.id {
                return Err(PluginManagerError::InvalidData {
                    location: plugin.source.clone(),
                    message: format!(
                        "requested plugin {}, but the source declares {}",
                        plugin.id, candidate.id
                    ),
                });
            }
            let plugin_clone = plugin.clone();
            let candidate = run_blocking_io("plugin pin verification", move || {
                verify_intent_pins(&plugin_clone, &candidate)?;
                Ok(candidate)
            })
            .await?;
            resolved.push(candidate);
        }
        Ok(resolved)
    }

    async fn resolve_source(
        &self,
        source: &str,
        requirement: &VersionReq,
    ) -> Result<ResolvedCandidate, PluginManagerError> {
        if let Some(id) = source.strip_prefix("registry:") {
            return self.resolve_registry(id, requirement).await;
        }
        if let Some(spec) = source.strip_prefix("github:") {
            let (repository, tag) =
                spec.rsplit_once('@')
                    .ok_or_else(|| PluginManagerError::InvalidData {
                        location: source.to_string(),
                        message: "GitHub sources must use github:owner/repository@tag".to_string(),
                    })?;
            let url = format!(
                "https://github.com/{repository}/releases/download/{tag}/pi-plugin-release.json"
            );
            return self.resolve_release_url(&url, None, requirement).await;
        }
        if source.starts_with("https://") || source.starts_with("http://") {
            return self.resolve_release_url(source, None, requirement).await;
        }
        let path = source.strip_prefix("path:").unwrap_or(source);
        let path = {
            let path = PathBuf::from(path);
            if path.is_absolute() {
                path
            } else {
                self.options.cwd.join(path)
            }
        };
        let source_owned = source.to_string();
        let req_clone = requirement.clone();
        let target = self.options.target.clone();
        run_blocking_io("local plugin package", move || {
            if path.exists() {
                resolve_local_package(&path, &source_owned, &req_clone, &target)
            } else {
                Err(PluginManagerError::UnsupportedSource {
                    location: source_owned,
                })
            }
        })
        .await
    }

    async fn resolve_registry(
        &self,
        id: &str,
        requirement: &VersionReq,
    ) -> Result<ResolvedCandidate, PluginManagerError> {
        validate_plugin_id(id, &format!("registry:{id}"))?;
        let registry =
            self.options
                .registry
                .as_ref()
                .ok_or_else(|| PluginManagerError::RegistryRequired {
                    location: format!("registry:{id}"),
                })?;
        let registry_anchor =
            Url::parse(registry).map_err(|error| invalid_data(registry, error.to_string()))?;
        let bytes = self
            .fetch_from_origin(registry, Some(&registry_anchor), MAX_MANIFEST_BYTES)
            .await?;
        let index: RegistryIndex = parse_json(&bytes, registry)?;
        if index.schema != REGISTRY_SCHEMA {
            return Err(invalid_data(
                registry,
                format!("unsupported registry schema {}", index.schema),
            ));
        }
        let releases =
            index
                .plugins
                .get(id)
                .ok_or_else(|| PluginManagerError::VersionNotFound {
                    id: id.to_string(),
                    requirement: requirement.to_string(),
                })?;
        let parsed_releases = releases
            .iter()
            .map(|release| {
                Version::parse(&release.version)
                    .map(|version| (version, release))
                    .map_err(|error| {
                        invalid_data(
                            registry,
                            format!("invalid version for plugin {id}: {error}"),
                        )
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let selected = parsed_releases
            .iter()
            .filter(|(version, _)| requirement.matches(version))
            .max_by(|(left, _), (right, _)| left.cmp(right))
            .ok_or_else(|| PluginManagerError::VersionNotFound {
                id: id.to_string(),
                requirement: requirement.to_string(),
            })?;
        let manifest = resolve_url_with_anchor(&registry_anchor, registry, &selected.1.manifest)?;
        let candidate = self
            .resolve_release_url(&manifest, Some(&registry_anchor), requirement)
            .await?;
        if candidate.id != id || candidate.version != selected.0 {
            return Err(invalid_data(
                manifest,
                format!(
                    "registry selected {id}@{}, but the release declares {}@{}",
                    selected.0, candidate.id, candidate.version
                ),
            ));
        }
        Ok(candidate)
    }

    async fn resolve_release_url(
        &self,
        manifest_url: &str,
        initial_origin: Option<&Url>,
        requirement: &VersionReq,
    ) -> Result<ResolvedCandidate, PluginManagerError> {
        let parsed_manifest = Url::parse(manifest_url)
            .map_err(|error| invalid_data(manifest_url, error.to_string()))?;
        let anchor = initial_origin.unwrap_or(&parsed_manifest);
        let bytes = self
            .fetch_from_origin(manifest_url, Some(anchor), MAX_MANIFEST_BYTES)
            .await?;
        let release: ReleaseManifest = parse_json(&bytes, manifest_url)?;
        if release.schema != RELEASE_SCHEMA {
            return Err(invalid_data(
                manifest_url,
                format!("unsupported release schema {}", release.schema),
            ));
        }
        validate_identity(&release.id, &release.kind, manifest_url)?;
        let version = parse_version(&release.version, &release.id)?;
        if !requirement.matches(&version) {
            return Err(PluginManagerError::VersionNotFound {
                id: release.id,
                requirement: requirement.to_string(),
            });
        }
        validate_options(&release.options, &release.id)?;
        let artifact = release
            .artifacts
            .iter()
            .find(|artifact| artifact.target == self.options.target)
            .ok_or_else(|| PluginManagerError::MissingArtifact {
                id: release.id.clone(),
                target: self.options.target.clone(),
            })?;
        validate_sha256(&artifact.sha256, manifest_url)?;
        let artifact_url = resolve_url_with_anchor(anchor, manifest_url, &artifact.url)?;
        let artifact_bytes = self
            .fetch_from_origin(&artifact_url, Some(anchor), MAX_ARTIFACT_BYTES)
            .await?;
        let expected_sha256 = artifact.sha256.clone();
        let artifact_url_for_hash = artifact_url.clone();
        let artifact_bytes = run_blocking_io("plugin artifact hash", move || {
            verify_hash(&artifact_bytes, &expected_sha256, &artifact_url_for_hash)?;
            Ok(artifact_bytes)
        })
        .await?;
        let artifact_name = artifact
            .file_name
            .clone()
            .or_else(|| {
                Url::parse(&artifact_url).ok().and_then(|url| {
                    url.path_segments()
                        .and_then(Iterator::last)
                        .filter(|name| !name.is_empty())
                        .map(str::to_string)
                })
            })
            .ok_or_else(|| invalid_data(&artifact_url, "artifact has no file name"))?;
        validate_file_name(&artifact_name, &artifact_url)?;
        Ok(ResolvedCandidate {
            id: release.id,
            version,
            kind: release.kind,
            source: manifest_url.to_string(),
            target: artifact.target.clone(),
            sha256: artifact.sha256.to_ascii_lowercase(),
            signature: artifact.signature.clone(),
            artifact_name,
            artifact_bytes,
            options: release.options,
        })
    }

    async fn fetch_from_origin(
        &self,
        url: &str,
        initial_origin: Option<&Url>,
        limit: u64,
    ) -> Result<Vec<u8>, PluginManagerError> {
        let mut current = Url::parse(url).map_err(|error| invalid_data(url, error.to_string()))?;
        if !matches!(current.scheme(), "http" | "https") {
            return Err(PluginManagerError::UnsupportedSource {
                location: url.to_string(),
            });
        }
        if current.scheme() == "http" && !is_loopback_url_host(&current) {
            return Err(invalid_data(
                url,
                "remote plugin metadata and artifacts require HTTPS",
            ));
        }
        if is_loopback_or_localhost_subdomain(&current) && !is_loopback_url_host(&current) {
            return Err(invalid_data(
                url,
                "refusing connection to non-canonical localhost subdomain",
            ));
        }
        let anchor = initial_origin.cloned().unwrap_or_else(|| current.clone());
        let mut crossed_origin = !same_url_origin(&anchor, &current);
        if crossed_origin {
            validate_redirect_hop(std::slice::from_ref(&anchor), &current).map_err(|reason| {
                PluginManagerError::Download {
                    url: url.to_string(),
                    message: reason.to_string(),
                }
            })?;
        }
        let clients = self
            .client
            .clone()
            .await
            .map_err(|message| invalid_data("HTTP client", message))?;

        let mut history = Vec::new();
        if !same_url_origin(&anchor, &current) {
            history.push(anchor.clone());
        }
        let response = loop {
            let active_client = if crossed_origin {
                &clients.strict_public
            } else {
                &clients.same_origin
            };
            let resp = active_client
                .get(current.clone())
                .send()
                .await
                .map_err(|error| PluginManagerError::Download {
                    url: url.to_string(),
                    message: error.to_string(),
                })?;
            if resp.status().is_redirection() {
                let Some(loc_header) = resp.headers().get(reqwest::header::LOCATION) else {
                    return Err(PluginManagerError::Download {
                        url: url.to_string(),
                        message: "HTTP redirect missing Location header".to_string(),
                    });
                };
                let loc_str =
                    loc_header
                        .to_str()
                        .map_err(|error| PluginManagerError::Download {
                            url: url.to_string(),
                            message: format!("invalid redirect Location header: {error}"),
                        })?;
                let next_url =
                    current
                        .join(loc_str)
                        .map_err(|error| PluginManagerError::Download {
                            url: url.to_string(),
                            message: format!("invalid redirect target `{loc_str}`: {error}"),
                        })?;
                history.push(current);
                validate_redirect_hop(&history, &next_url).map_err(|reason| {
                    PluginManagerError::Download {
                        url: url.to_string(),
                        message: reason.to_string(),
                    }
                })?;
                crossed_origin |= !same_url_origin(&anchor, &next_url);
                current = next_url;
                continue;
            }
            break resp
                .error_for_status()
                .map_err(|error| PluginManagerError::Download {
                    url: url.to_string(),
                    message: error.to_string(),
                })?;
        };
        if response
            .content_length()
            .is_some_and(|content_length| content_length > limit)
        {
            return Err(PluginManagerError::DownloadTooLarge {
                url: url.to_string(),
                limit,
            });
        }
        let mut stream = response.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| PluginManagerError::Download {
                url: url.to_string(),
                message: error.to_string(),
            })?;
            let next_len = bytes.len().saturating_add(chunk.len());
            if u64::try_from(next_len).unwrap_or(u64::MAX) > limit {
                return Err(PluginManagerError::DownloadTooLarge {
                    url: url.to_string(),
                    limit,
                });
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    fn install_candidates(
        &self,
        paths: &ScopePaths,
        intent: &PluginIntentFile,
        candidates: Vec<ResolvedCandidate>,
    ) -> Result<PluginLockFile, PluginManagerError> {
        let root_options = intent
            .plugins
            .iter()
            .map(|plugin| (plugin.id.as_str(), &plugin.options))
            .collect::<HashMap<_, _>>();
        let mut lock = PluginLockFile::empty(&self.options.target);
        lock.intent_sha256 = Some(intent_digest(intent)?);
        for candidate in candidates {
            let store = paths.store.join("sha256").join(&candidate.sha256);
            materialize_store(&store, &candidate)?;
            let options = root_options.get(candidate.id.as_str()).map_or_else(
                || candidate.options.clone(),
                |overrides| merge_options(&candidate.options, overrides),
            );
            validate_options(&options, &candidate.id)?;
            lock.plugins.push(LockedPlugin {
                id: candidate.id,
                version: candidate.version.to_string(),
                kind: candidate.kind,
                source: candidate.source,
                target: candidate.target,
                sha256: candidate.sha256,
                signature: candidate.signature,
                artifact: candidate.artifact_name,
                options,
            });
        }
        Ok(lock)
    }

    fn activate(
        &self,
        paths: &ScopePaths,
        lock: &PluginLockFile,
    ) -> Result<(), PluginManagerError> {
        let plugin_root = paths.active.parent().ok_or_else(|| {
            invalid_data(
                paths.active.display().to_string(),
                "active plugin directory has no parent",
            )
        })?;
        create_dir_all(plugin_root)?;
        let nonce = next_nonce();
        let stage = plugin_root.join(format!(".installed-stage-{nonce}"));
        let backup = plugin_root.join(format!(".installed-backup-{nonce}"));
        remove_dir_if_exists(&stage)?;
        create_dir_all(&stage)?;
        for (index, plugin) in lock.plugins.iter().enumerate() {
            validate_file_name(&plugin.artifact, &plugin.source)?;
            let stored_artifact = paths.store.join("sha256").join(&plugin.sha256);
            if !stored_artifact.is_file() {
                return Err(PluginManagerError::Io {
                    path: stored_artifact,
                    source: std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        "content-addressed artifact is missing",
                    ),
                });
            }
            let package = stage.join(format!("{index:04}-{}", safe_id(&plugin.id)));
            create_dir_all(&package)?;
            link_or_copy(&stored_artifact, &package.join(&plugin.artifact))?;
            write_loader_manifest(&package.join("pi-plugin.toml"), plugin)?;
        }
        if paths.active.exists() {
            fs::rename(&paths.active, &backup).map_err(|source| PluginManagerError::Io {
                path: paths.active.clone(),
                source,
            })?;
        }
        if let Err(source) = fs::rename(&stage, &paths.active) {
            if backup.exists() {
                let _ = fs::rename(&backup, &paths.active);
            }
            return Err(PluginManagerError::Io {
                path: paths.active.clone(),
                source,
            });
        }
        remove_dir_if_exists(&backup)?;
        Ok(())
    }

    fn commit_state(
        &self,
        paths: &ScopePaths,
        previous_intent: &PluginIntentFile,
        previous_lock: &PluginLockFile,
        intent: &PluginIntentFile,
        lock: &PluginLockFile,
    ) -> Result<(), PluginManagerError> {
        write_json_atomic(&paths.intent, intent)?;
        if let Err(error) = write_json_atomic(&paths.lock, lock) {
            let _ = write_json_atomic(&paths.intent, previous_intent);
            return Err(error);
        }
        if let Err(error) = self.activate(paths, lock) {
            let _ = write_json_atomic(&paths.intent, previous_intent);
            let _ = write_json_atomic(&paths.lock, previous_lock);
            return Err(error);
        }
        Ok(())
    }

    fn scope_paths(&self, scope: InstallScope) -> ScopePaths {
        let base = match scope {
            InstallScope::Global => self.options.agent_dir.clone(),
            InstallScope::Project => self.options.cwd.join(".pi"),
        };
        ScopePaths {
            intent: base.join("plugins.json"),
            lock: base.join("plugins.lock"),
            guard: base.join("plugins.lock.guard"),
            store: base.join("plugins/store"),
            active: base.join("plugins/installed"),
        }
    }
}

#[derive(Debug, Clone)]
struct ScopePaths {
    intent: PathBuf,
    lock: PathBuf,
    guard: PathBuf,
    store: PathBuf,
    active: PathBuf,
}

struct StateGuard {
    file: fs::File,
}

impl StateGuard {
    async fn acquire_async(path: PathBuf) -> Result<Self, PluginManagerError> {
        tokio::task::spawn_blocking(move || Self::acquire(&path))
            .await
            .map_err(|error| invalid_data("plugin state lock", error.to_string()))?
    }

    fn read_existing(path: &Path) -> Result<Option<Self>, PluginManagerError> {
        let file = match fs::File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(source) => {
                return Err(PluginManagerError::Io {
                    path: path.into(),
                    source,
                });
            }
        };
        if !pi_core::fs_lock::try_lock_shared(&file).map_err(|source| PluginManagerError::Io {
            path: path.into(),
            source,
        })? {
            return Err(PluginManagerError::Io {
                path: path.into(),
                source: std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "plugin state lock contended",
                ),
            });
        }
        Ok(Some(Self { file }))
    }

    fn acquire(path: &Path) -> Result<Self, PluginManagerError> {
        if let Some(parent) = path.parent() {
            create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .map_err(|source| PluginManagerError::Io {
                path: path.to_path_buf(),
                source,
            })?;
        pi_core::fs_lock::lock_exclusive(&file).map_err(|source| PluginManagerError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        Ok(Self { file })
    }
}

impl Drop for StateGuard {
    fn drop(&mut self) {
        let _ = pi_core::fs_lock::unlock(&self.file);
    }
}

#[derive(Debug)]
struct ResolvedCandidate {
    id: String,
    version: Version,
    kind: String,
    source: String,
    target: String,
    sha256: String,
    signature: Option<String>,
    artifact_name: String,
    artifact_bytes: Vec<u8>,
    options: Value,
}

/// The version-one release format shared by package authors and the installer.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ReleaseManifest {
    pub schema: u32,
    pub id: String,
    pub version: String,
    pub kind: String,
    #[serde(default = "empty_options")]
    pub options: Value,
    pub artifacts: Vec<ReleaseArtifact>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ReleaseArtifact {
    pub target: String,
    pub url: String,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_name: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RegistryIndex {
    schema: u32,
    plugins: BTreeMap<String, Vec<RegistryRelease>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RegistryRelease {
    version: String,
    manifest: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalManifest {
    schema: u32,
    plugin: LocalManifestPlugin,
    #[serde(default)]
    options: toml::Table,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalManifestPlugin {
    id: String,
    version: String,
    kind: String,
    artifact: PathBuf,
}

#[derive(Serialize)]
struct LoaderManifest<'a> {
    schema: u32,
    plugin: LoaderManifestPlugin<'a>,
    #[serde(skip_serializing_if = "toml::Table::is_empty")]
    options: toml::Table,
}

#[derive(Serialize)]
struct LoaderManifestPlugin<'a> {
    id: &'a str,
    version: &'a str,
    kind: &'a str,
    artifact: &'a str,
}

async fn run_blocking_io<T, F>(label: &'static str, f: F) -> Result<T, PluginManagerError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, PluginManagerError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|error| invalid_data(label, format!("blocking plugin I/O task failed: {error}")))?
}

fn normalize_install_source(
    source: &str,
    version: Option<&str>,
) -> Result<(String, VersionReq), PluginManagerError> {
    if let Some(registry) = source.strip_prefix("registry:") {
        let (id, embedded) = registry
            .rsplit_once('@')
            .filter(|(id, requirement)| !id.is_empty() && !requirement.is_empty())
            .map_or((registry, None), |(id, requirement)| {
                (id, Some(requirement))
            });
        let requirement = version.or(embedded).unwrap_or("*");
        return Ok((
            format!("registry:{id}"),
            parse_requirement(requirement, id)?,
        ));
    }
    let requirement = version.unwrap_or("*");
    Ok((source.to_string(), parse_requirement(requirement, source)?))
}

fn canonical_local_source(source: &str, cwd: &Path) -> Result<String, PluginManagerError> {
    if source.starts_with("registry:")
        || source.starts_with("github:")
        || source.starts_with("https://")
        || source.starts_with("http://")
    {
        return Ok(source.to_string());
    }
    let path = source.strip_prefix("path:").unwrap_or(source);
    let path = PathBuf::from(path);
    let path = if path.is_absolute() {
        path
    } else {
        cwd.join(path)
    };
    if !path.exists() {
        return Ok(source.to_string());
    }
    path.canonicalize()
        .map(|path| format!("path:{}", path.display()))
        .map_err(|source| PluginManagerError::Io { path, source })
}

fn local_source_path(source: &str, cwd: &Path) -> Option<PathBuf> {
    if source.starts_with("registry:")
        || source.starts_with("github:")
        || source.starts_with("https://")
        || source.starts_with("http://")
    {
        return None;
    }
    let path = PathBuf::from(source.strip_prefix("path:").unwrap_or(source));
    Some(if path.is_absolute() {
        path
    } else {
        cwd.join(path)
    })
}

fn reject_discovered_source(source: &str, active: &Path) -> Result<(), PluginManagerError> {
    let Some(path) = source.strip_prefix("path:") else {
        return Ok(());
    };
    let discovery_root = active.parent().ok_or_else(|| {
        invalid_data(
            active.display().to_string(),
            "plugin activation directory has no discovery root",
        )
    })?;
    let normalized_root = discovery_root
        .canonicalize()
        .unwrap_or_else(|_| discovery_root.to_path_buf());
    if Path::new(path).starts_with(&normalized_root) {
        return Err(invalid_data(
            source,
            format!(
                "the source is already inside loader discovery root {}; install from a package outside that directory or use it directly",
                normalized_root.display()
            ),
        ));
    }
    Ok(())
}

fn resolve_local_package(
    path: &Path,
    source_label: &str,
    requirement: &VersionReq,
    target: &str,
) -> Result<ResolvedCandidate, PluginManagerError> {
    let manifest_path = if path.is_dir() {
        path.join("pi-plugin.toml")
    } else {
        path.to_path_buf()
    };
    let contents = fs::read_to_string(&manifest_path).map_err(|source| PluginManagerError::Io {
        path: manifest_path.clone(),
        source,
    })?;
    let manifest: LocalManifest = toml::from_str(&contents)
        .map_err(|error| invalid_data(manifest_path.display().to_string(), error.to_string()))?;
    if manifest.schema != RELEASE_SCHEMA {
        return Err(invalid_data(
            manifest_path.display().to_string(),
            format!("unsupported plugin manifest schema {}", manifest.schema),
        ));
    }
    validate_identity(
        &manifest.plugin.id,
        &manifest.plugin.kind,
        &manifest_path.display().to_string(),
    )?;
    let version = parse_version(&manifest.plugin.version, &manifest.plugin.id)?;
    if !requirement.matches(&version) {
        return Err(PluginManagerError::VersionNotFound {
            id: manifest.plugin.id,
            requirement: requirement.to_string(),
        });
    }
    if manifest.plugin.artifact.is_absolute()
        || manifest
            .plugin
            .artifact
            .components()
            .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(invalid_data(
            manifest_path.display().to_string(),
            "artifact must be a relative path inside the package",
        ));
    }
    let package_dir = manifest_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .canonicalize()
        .map_err(|source| PluginManagerError::Io {
            path: manifest_path.clone(),
            source,
        })?;
    let artifact = package_dir.join(&manifest.plugin.artifact);
    let artifact = artifact
        .canonicalize()
        .map_err(|source| PluginManagerError::Io {
            path: artifact,
            source,
        })?;
    if !artifact.starts_with(&package_dir) {
        return Err(invalid_data(
            manifest_path.display().to_string(),
            "artifact escapes the package directory",
        ));
    }
    let artifact_name = artifact
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| invalid_data(artifact.display().to_string(), "artifact has no UTF-8 name"))?
        .to_string();
    validate_file_name(&artifact_name, &artifact.display().to_string())?;
    let artifact_bytes = fs::read(&artifact).map_err(|source| PluginManagerError::Io {
        path: artifact,
        source,
    })?;
    let sha256 = sha256_hex(&artifact_bytes);
    let options = serde_json::to_value(toml::Value::Table(manifest.options))
        .map_err(|error| invalid_data(source_label, error.to_string()))?;
    validate_options(&options, &manifest.plugin.id)?;
    Ok(ResolvedCandidate {
        id: manifest.plugin.id,
        version,
        kind: manifest.plugin.kind,
        source: source_label.to_string(),
        target: target.to_string(),
        sha256,
        signature: None,
        artifact_name,
        artifact_bytes,
        options,
    })
}

fn materialize_store(
    store: &Path,
    candidate: &ResolvedCandidate,
) -> Result<(), PluginManagerError> {
    materialize_blob(store, &candidate.sha256, &candidate.artifact_bytes)
}

fn materialize_blob(
    store: &Path,
    expected_sha256: &str,
    bytes: &[u8],
) -> Result<(), PluginManagerError> {
    if store.is_file() {
        let stored = fs::read(store).map_err(|source| PluginManagerError::Io {
            path: store.to_path_buf(),
            source,
        })?;
        verify_hash(&stored, expected_sha256, &store.display().to_string())?;
        return Ok(());
    }
    if store.exists() {
        return Err(invalid_data(
            store.display().to_string(),
            "content-addressed store entry must be a file",
        ));
    }
    let parent = store.parent().ok_or_else(|| {
        invalid_data(
            store.display().to_string(),
            "content-addressed store has no parent",
        )
    })?;
    create_dir_all(parent)?;
    let stage = parent.join(format!(".{expected_sha256}-stage-{}", next_nonce()));
    remove_file_if_exists(&stage)?;
    fs::write(&stage, bytes).map_err(|source| PluginManagerError::Io {
        path: stage.clone(),
        source,
    })?;
    match fs::rename(&stage, store) {
        Ok(()) => Ok(()),
        Err(_) if store.is_file() => {
            remove_file_if_exists(&stage)?;
            let bytes = fs::read(store).map_err(|source| PluginManagerError::Io {
                path: store.to_path_buf(),
                source,
            })?;
            verify_hash(&bytes, expected_sha256, &store.display().to_string())
        }
        Err(source) => Err(PluginManagerError::Io {
            path: store.to_path_buf(),
            source,
        }),
    }
}

fn ensure_store_entries(
    paths: &ScopePaths,
    lock: &PluginLockFile,
) -> Result<bool, PluginManagerError> {
    for (index, plugin) in lock.plugins.iter().enumerate() {
        let store = paths.store.join("sha256").join(&plugin.sha256);
        if store.is_file() {
            continue;
        }
        if store.exists() {
            return Ok(false);
        }
        let installed = paths
            .active
            .join(format!("{index:04}-{}", safe_id(&plugin.id)))
            .join(&plugin.artifact);
        if !installed.is_file() {
            return Ok(false);
        }
        let bytes = fs::read(&installed).map_err(|source| PluginManagerError::Io {
            path: installed,
            source,
        })?;
        if sha256_hex(&bytes) != plugin.sha256 {
            return Ok(false);
        }
        materialize_blob(&store, &plugin.sha256, &bytes)?;
    }
    Ok(true)
}

fn write_loader_manifest(path: &Path, plugin: &LockedPlugin) -> Result<(), PluginManagerError> {
    let contents = loader_manifest_contents(plugin, path)?;
    fs::write(path, contents).map_err(|source| PluginManagerError::Io {
        path: path.to_path_buf(),
        source,
    })
}

fn loader_manifest_contents(
    plugin: &LockedPlugin,
    location: &Path,
) -> Result<String, PluginManagerError> {
    let options = options_to_toml(&plugin.options, &plugin.id)?;
    let manifest = LoaderManifest {
        schema: RELEASE_SCHEMA,
        plugin: LoaderManifestPlugin {
            id: &plugin.id,
            version: &plugin.version,
            kind: &plugin.kind,
            artifact: &plugin.artifact,
        },
        options,
    };
    toml::to_string_pretty(&manifest)
        .map_err(|error| invalid_data(location.display().to_string(), error.to_string()))
}

fn activation_current(
    paths: &ScopePaths,
    lock: &PluginLockFile,
) -> Result<bool, PluginManagerError> {
    if !paths.active.exists() {
        return Ok(lock.plugins.is_empty());
    }
    let mut visible_directories = 0_usize;
    for entry in fs::read_dir(&paths.active).map_err(|source| PluginManagerError::Io {
        path: paths.active.clone(),
        source,
    })? {
        let entry = entry.map_err(|source| PluginManagerError::Io {
            path: paths.active.clone(),
            source,
        })?;
        if entry.path().is_dir() && !entry.file_name().to_string_lossy().starts_with('.') {
            visible_directories += 1;
        }
    }
    if visible_directories != lock.plugins.len() {
        return Ok(false);
    }
    for (index, plugin) in lock.plugins.iter().enumerate() {
        let package = paths
            .active
            .join(format!("{index:04}-{}", safe_id(&plugin.id)));
        let manifest_path = package.join("pi-plugin.toml");
        let artifact_path = package.join(&plugin.artifact);
        if !artifact_path.is_file() || !manifest_path.is_file() {
            return Ok(false);
        }
        let actual =
            fs::read_to_string(&manifest_path).map_err(|source| PluginManagerError::Io {
                path: manifest_path.clone(),
                source,
            })?;
        if actual != loader_manifest_contents(plugin, &manifest_path)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn options_to_toml(options: &Value, id: &str) -> Result<toml::Table, PluginManagerError> {
    validate_options(options, id)?;
    let value = toml::Value::try_from(options.clone())
        .map_err(|error| invalid_data(id, format!("options are not TOML-compatible: {error}")))?;
    value
        .try_into()
        .map_err(|error| invalid_data(id, format!("options must be an object: {error}")))
}

fn read_intent(path: &Path) -> Result<PluginIntentFile, PluginManagerError> {
    if !path.exists() {
        return Ok(PluginIntentFile::default());
    }
    let bytes = fs::read(path).map_err(|source| PluginManagerError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let intent: PluginIntentFile = parse_json(&bytes, &path.display().to_string())?;
    if intent.schema != INTENT_SCHEMA {
        return Err(invalid_data(
            path.display().to_string(),
            format!("unsupported plugins.json schema {}", intent.schema),
        ));
    }
    let mut ids = HashSet::new();
    for plugin in &intent.plugins {
        validate_plugin_id(&plugin.id, &path.display().to_string())?;
        if !ids.insert(plugin.id.as_str()) {
            return Err(invalid_data(
                path.display().to_string(),
                format!("duplicate root plugin id {}", plugin.id),
            ));
        }
        if plugin.source.trim().is_empty() {
            return Err(invalid_data(
                path.display().to_string(),
                format!("plugin {} has an empty source", plugin.id),
            ));
        }
        parse_requirement(&plugin.version, &plugin.id)?;
        if let Some(expected_sha256) = &plugin.sha256 {
            validate_sha256(expected_sha256, &path.display().to_string())?;
        }
        if let Some(public_key) = &plugin.public_key {
            decode_ed25519_public_key(public_key, &path.display().to_string())?;
        }
        validate_options(&plugin.options, &plugin.id)?;
    }
    Ok(intent)
}

fn read_lock(path: &Path, target: &str) -> Result<PluginLockFile, PluginManagerError> {
    if !path.exists() {
        return Ok(PluginLockFile::empty(target));
    }
    let bytes = fs::read(path).map_err(|source| PluginManagerError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let lock: PluginLockFile = parse_json(&bytes, &path.display().to_string())?;
    if lock.schema != LOCK_SCHEMA {
        return Err(invalid_data(
            path.display().to_string(),
            format!("unsupported plugins.lock schema {}", lock.schema),
        ));
    }
    validate_lock(&lock, path)?;
    Ok(lock)
}

fn validate_lock(lock: &PluginLockFile, path: &Path) -> Result<(), PluginManagerError> {
    let location = path.display().to_string();
    if let Some(digest) = &lock.intent_sha256 {
        validate_sha256(digest, &location)?;
    }
    let mut preceding = HashSet::new();
    for plugin in &lock.plugins {
        validate_identity(&plugin.id, &plugin.kind, &location)?;
        if !preceding.insert(plugin.id.as_str()) {
            return Err(invalid_data(
                &location,
                format!("duplicate locked plugin id {}", plugin.id),
            ));
        }
        parse_version(&plugin.version, &plugin.id)?;
        validate_sha256(&plugin.sha256, &location)?;
        validate_file_name(&plugin.artifact, &location)?;
        validate_options(&plugin.options, &plugin.id)?;
        if plugin.target != lock.target {
            return Err(invalid_data(
                &location,
                format!(
                    "plugin {} targets {}, but the lock targets {}",
                    plugin.id, plugin.target, lock.target
                ),
            ));
        }
    }
    Ok(())
}

fn validate_lock_target(
    lock: &PluginLockFile,
    target: &str,
    path: &Path,
) -> Result<(), PluginManagerError> {
    if !lock.plugins.is_empty() && lock.target != target {
        return Err(invalid_data(
            path.display().to_string(),
            format!(
                "plugins.lock targets {}, but this pi binary targets {target}",
                lock.target
            ),
        ));
    }
    Ok(())
}

fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<(), PluginManagerError> {
    let parent = path.parent().ok_or_else(|| {
        invalid_data(
            path.display().to_string(),
            "state file has no parent directory",
        )
    })?;
    create_dir_all(parent)?;
    let temporary = parent.join(format!(
        ".{}.{}.tmp",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("plugins"),
        next_nonce()
    ));
    let mut bytes = serde_json::to_vec_pretty(value)
        .map_err(|error| invalid_data(path.display().to_string(), error.to_string()))?;
    bytes.push(b'\n');
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)
        .map_err(|source| PluginManagerError::Io {
            path: temporary.clone(),
            source,
        })?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(|source| PluginManagerError::Io {
            path: temporary.clone(),
            source,
        })?;
    fs::rename(&temporary, path).map_err(|source| PluginManagerError::Io {
        path: path.to_path_buf(),
        source,
    })
}

fn create_dir_all(path: &Path) -> Result<(), PluginManagerError> {
    fs::create_dir_all(path).map_err(|source| PluginManagerError::Io {
        path: path.to_path_buf(),
        source,
    })
}

fn remove_dir_if_exists(path: &Path) -> Result<(), PluginManagerError> {
    if !path.exists() {
        return Ok(());
    }
    fs::remove_dir_all(path).map_err(|source| PluginManagerError::Io {
        path: path.to_path_buf(),
        source,
    })
}

fn remove_file_if_exists(path: &Path) -> Result<(), PluginManagerError> {
    if !path.exists() {
        return Ok(());
    }
    fs::remove_file(path).map_err(|source| PluginManagerError::Io {
        path: path.to_path_buf(),
        source,
    })
}

fn link_or_copy(source: &Path, target: &Path) -> Result<(), PluginManagerError> {
    if fs::hard_link(source, target).is_ok() {
        return Ok(());
    }
    fs::copy(source, target)
        .map(|_| ())
        .map_err(|source_error| PluginManagerError::Io {
            path: target.to_path_buf(),
            source: source_error,
        })
}

#[cfg(test)]
fn resolve_url(base: &str, reference: &str) -> Result<String, PluginManagerError> {
    let base_parsed = Url::parse(base).map_err(|error| invalid_data(base, error.to_string()))?;
    resolve_url_with_anchor(&base_parsed, base, reference)
}

fn resolve_url_with_anchor(
    anchor: &Url,
    base: &str,
    reference: &str,
) -> Result<String, PluginManagerError> {
    let base_parsed = Url::parse(base).map_err(|error| invalid_data(base, error.to_string()))?;
    let target_parsed = match Url::parse(reference) {
        Ok(url) => url,
        Err(_) => base_parsed
            .join(reference)
            .map_err(|error| invalid_data(base, error.to_string()))?,
    };
    let history = if same_url_origin(anchor, &base_parsed) {
        vec![anchor.clone()]
    } else {
        vec![anchor.clone(), base_parsed]
    };
    validate_redirect_hop(&history, &target_parsed).map_err(|reason| invalid_data(base, reason))?;
    Ok(target_parsed.into())
}

fn same_url_origin(left: &Url, right: &Url) -> bool {
    left.scheme() == right.scheme()
        && left.host() == right.host()
        && left.port_or_known_default() == right.port_or_known_default()
}

fn validate_redirect_hop(previous: &[Url], target: &Url) -> Result<(), &'static str> {
    if previous.len() > MAX_REDIRECT_HOPS {
        return Err("too many redirects");
    }
    if !matches!(target.scheme(), "http" | "https") {
        return Err("redirect target must use HTTP or HTTPS");
    }
    if previous.iter().any(|hop| hop.scheme() == "https") && target.scheme() == "http" {
        return Err("refusing HTTPS to HTTP redirect downgrade");
    }
    if target.scheme() == "http" && !is_loopback_url_host(target) {
        return Err("remote plugin redirect target requires HTTPS");
    }
    let from_non_loopback = previous.iter().any(|hop| !is_loopback_url_host(hop));
    if from_non_loopback && is_loopback_or_localhost_subdomain(target) {
        return Err("refusing redirect from non-loopback host to loopback address");
    }
    let stays_on_initial_https_origin = target.scheme() == "https"
        && previous.first().is_some_and(|initial| {
            same_url_origin(initial, target)
                && previous.iter().all(|hop| same_url_origin(initial, hop))
        });
    if let Some(ip) = url_host_ip(target) {
        if is_link_local_or_special_ip(ip) {
            return Err("refusing redirect to non-public IP address");
        }
        if !stays_on_initial_https_origin && is_non_public_redirect_ip(ip) {
            return Err("refusing redirect to non-public IP address");
        }
    }
    Ok(())
}

fn validate_resolved_domain_ips(
    host: &str,
    ips: impl IntoIterator<Item = IpAddr>,
    allow_private_non_loopback: bool,
) -> Result<(), &'static str> {
    let trimmed = host.trim_end_matches('.');
    let is_canonical_localhost = trimmed.eq_ignore_ascii_case("localhost");
    if !is_canonical_localhost && trimmed.to_ascii_lowercase().ends_with(".localhost") {
        return Err("refusing DNS resolution for *.localhost subdomain");
    }
    let mut saw_any = false;
    for raw_ip in ips {
        saw_any = true;
        let ip = match raw_ip {
            IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
            other => other,
        };
        if is_canonical_localhost {
            if !allow_private_non_loopback {
                return Err("refusing redirect from non-loopback host to loopback address");
            }
            if !ip.is_loopback() {
                return Err("localhost resolved to non-loopback IP address");
            }
            continue;
        }
        if ip.is_loopback() {
            return Err("refusing DNS resolution to loopback address");
        }
        if is_link_local_or_special_ip(ip) {
            return Err("refusing DNS resolution to link-local or special IP address");
        }
        if !allow_private_non_loopback && is_non_public_redirect_ip(ip) {
            return Err("refusing redirect to non-public IP address");
        }
    }
    if !saw_any {
        return Err("DNS resolution returned no addresses");
    }
    Ok(())
}

fn is_link_local_or_special_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_multicast()
                || v4.octets()[0] == 0
        }
        IpAddr::V6(v6) => v6.is_unspecified() || v6.is_multicast() || v6.is_unicast_link_local(),
    }
}

fn url_host_ip(url: &Url) -> Option<IpAddr> {
    match url.host()? {
        url::Host::Ipv4(addr) => Some(IpAddr::V4(addr)),
        url::Host::Ipv6(addr) => Some(addr.to_ipv4_mapped().map_or(IpAddr::V6(addr), IpAddr::V4)),
        url::Host::Domain(domain) => domain.parse::<IpAddr>().ok().map(|ip| match ip {
            IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
            other => other,
        }),
    }
}

fn is_loopback_url_host(url: &Url) -> bool {
    if let Some(ip) = url_host_ip(url) {
        return ip.is_loopback();
    }
    matches!(
        url.host(),
        Some(url::Host::Domain(domain)) if domain.eq_ignore_ascii_case("localhost")
    )
}

fn is_loopback_or_localhost_subdomain(url: &Url) -> bool {
    if is_loopback_url_host(url) {
        return true;
    }
    let Some(url::Host::Domain(domain)) = url.host() else {
        return false;
    };
    let trimmed = domain.trim_end_matches('.');
    trimmed.eq_ignore_ascii_case("localhost")
        || trimmed.to_ascii_lowercase().ends_with(".localhost")
}

fn is_non_public_redirect_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let octets = v4.octets();
            let is_cgnat = octets[0] == 100 && (octets[1] & 0b1100_0000) == 64;
            let is_this_net = octets[0] == 0;
            v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_multicast()
                || is_cgnat
                || is_this_net
        }
        IpAddr::V6(v6) => {
            v6.is_unspecified()
                || v6.is_multicast()
                || v6.is_unicast_link_local()
                || v6.is_unique_local()
        }
    }
}

fn intent_pins_match_lock(intent: &PluginIntentFile, lock: &PluginLockFile) -> bool {
    let locked_by_id = lock
        .plugins
        .iter()
        .map(|plugin| (plugin.id.as_str(), plugin))
        .collect::<HashMap<_, _>>();
    intent.plugins.iter().all(|plugin| {
        let Some(locked) = locked_by_id.get(plugin.id.as_str()) else {
            return false;
        };
        let sha_ok = plugin
            .sha256
            .as_ref()
            .is_none_or(|expected| locked.sha256.eq_ignore_ascii_case(expected));
        if !sha_ok {
            return false;
        }
        if let Some(public_key) = &plugin.public_key {
            return verify_ed25519_plugin_signature(
                public_key,
                locked.signature.as_deref(),
                &locked.id,
                &locked.version,
                &locked.target,
                &locked.sha256,
                &plugin.source,
            )
            .is_ok();
        }
        true
    })
}

fn canonical_plugin_signature_message(
    release_id: &str,
    version: &str,
    artifact_target: &str,
    artifact_sha256_lowercase: &str,
) -> String {
    format!("pi-plugin-v1:{release_id}:{version}:{artifact_target}:{artifact_sha256_lowercase}")
}

fn verify_ed25519_plugin_signature(
    public_key: &str,
    signature: Option<&str>,
    plugin_id: &str,
    version_text: &str,
    target: &str,
    sha256_hex_str: &str,
    source_label: &str,
) -> Result<(), PluginManagerError> {
    let pk_bytes = decode_ed25519_public_key(public_key, source_label)?;
    let Some(signature) = signature else {
        return Err(invalid_data(
            source_label,
            format!(
                "plugin {plugin_id} requires an Ed25519 artifact signature because public_key is pinned"
            ),
        ));
    };
    let sig_bytes = decode_ed25519_signature(signature, source_label)?;
    let artifact_sha256_lowercase = sha256_hex_str.to_ascii_lowercase();
    let msg = canonical_plugin_signature_message(
        plugin_id,
        version_text,
        target,
        &artifact_sha256_lowercase,
    );
    ring::signature::UnparsedPublicKey::new(&ring::signature::ED25519, &pk_bytes)
        .verify(msg.as_bytes(), &sig_bytes)
        .map_err(|_| {
            invalid_data(
                source_label,
                format!(
                    "Ed25519 signature verification failed for plugin {plugin_id}@{version_text}"
                ),
            )
        })
}

fn verify_intent_pins(
    plugin: &PluginIntent,
    candidate: &ResolvedCandidate,
) -> Result<(), PluginManagerError> {
    verify_hash(&candidate.artifact_bytes, &candidate.sha256, &plugin.source)?;
    let artifact_sha256_lowercase = candidate.sha256.to_ascii_lowercase();
    if let Some(expected_sha256) = &plugin.sha256 {
        validate_sha256(expected_sha256, &plugin.source)?;
        let expected_lower = expected_sha256.to_ascii_lowercase();
        if artifact_sha256_lowercase != expected_lower {
            return Err(PluginManagerError::HashMismatch {
                location: plugin.source.clone(),
                expected: expected_lower,
                actual: artifact_sha256_lowercase,
            });
        }
    }
    if let Some(public_key) = &plugin.public_key {
        let version_text = candidate.version.to_string();
        verify_ed25519_plugin_signature(
            public_key,
            candidate.signature.as_deref(),
            &candidate.id,
            &version_text,
            &candidate.target,
            &artifact_sha256_lowercase,
            &plugin.source,
        )?;
    }
    Ok(())
}

fn decode_ed25519_public_key(encoded: &str, source: &str) -> Result<[u8; 32], PluginManagerError> {
    decode_fixed_hex_or_base64::<32>(encoded, "Ed25519 public_key", source)
}

fn decode_ed25519_signature(encoded: &str, source: &str) -> Result<[u8; 64], PluginManagerError> {
    decode_fixed_hex_or_base64::<64>(encoded, "Ed25519 signature", source)
}

fn decode_fixed_hex_or_base64<const N: usize>(
    encoded: &str,
    label: &str,
    source: &str,
) -> Result<[u8; N], PluginManagerError> {
    if encoded.is_empty() || encoded.trim() != encoded {
        return Err(invalid_data(
            source,
            format!("invalid {label}: must not be empty or contain surrounding whitespace"),
        ));
    }
    if encoded.len() == N * 2 && encoded.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        let mut out = [0_u8; N];
        for (idx, chunk) in encoded.as_bytes().as_chunks::<2>().0.iter().enumerate() {
            let pair = std::str::from_utf8(chunk)
                .map_err(|error| invalid_data(source, format!("invalid {label}: {error}")))?;
            out[idx] = u8::from_str_radix(pair, 16)
                .map_err(|error| invalid_data(source, format!("invalid {label}: {error}")))?;
        }
        return Ok(out);
    }
    let has_std_only = encoded.contains('+') || encoded.contains('/');
    let has_url_only = encoded.contains('-') || encoded.contains('_');
    if has_std_only && has_url_only {
        return Err(invalid_data(
            source,
            format!("invalid {label}: mixed standard and URL-safe base64 characters"),
        ));
    }
    let decoded = if has_url_only {
        base64::engine::general_purpose::URL_SAFE
            .decode(encoded)
            .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(encoded))
    } else {
        base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(encoded))
    }
    .map_err(|error| invalid_data(source, format!("invalid {label} encoding: {error}")))?;
    decoded.try_into().map_err(|bytes: Vec<u8>| {
        invalid_data(
            source,
            format!("invalid {label}: expected {N} bytes, got {}", bytes.len()),
        )
    })
}

fn parse_json<T: for<'de> Deserialize<'de>>(
    bytes: &[u8],
    source: &str,
) -> Result<T, PluginManagerError> {
    serde_json::from_slice(bytes).map_err(|error| invalid_data(source, error.to_string()))
}

fn parse_version(version: &str, id: &str) -> Result<Version, PluginManagerError> {
    Version::parse(version).map_err(|error| invalid_data(id, error.to_string()))
}

fn parse_requirement(requirement: &str, id: &str) -> Result<VersionReq, PluginManagerError> {
    VersionReq::parse(requirement).map_err(|error| invalid_data(id, error.to_string()))
}

fn exact_requirement(version: &Version) -> VersionReq {
    VersionReq::parse(&format!("={version}")).expect("an exact semantic version is a requirement")
}

fn locked_versions(lock: &PluginLockFile) -> Result<HashMap<String, Version>, PluginManagerError> {
    lock.plugins
        .iter()
        .map(|plugin| {
            Ok((
                plugin.id.clone(),
                parse_version(&plugin.version, &plugin.id)?,
            ))
        })
        .collect()
}

fn intent_digest(intent: &PluginIntentFile) -> Result<String, PluginManagerError> {
    serde_json::to_vec(intent)
        .map(|bytes| sha256_hex(&bytes))
        .map_err(|error| invalid_data("plugins.json", error.to_string()))
}

fn validate_identity(id: &str, kind: &str, source: &str) -> Result<(), PluginManagerError> {
    validate_plugin_id(id, source)?;
    if !matches!(kind, "plugin" | "provider" | "channel") {
        return Err(invalid_data(
            source,
            "plugin kind must be plugin, provider, or channel",
        ));
    }
    Ok(())
}

fn validate_plugin_id(id: &str, source: &str) -> Result<(), PluginManagerError> {
    if !id.is_empty()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && id
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphanumeric())
        && id
            .bytes()
            .last()
            .is_some_and(|byte| byte.is_ascii_alphanumeric())
    {
        return Ok(());
    }
    Err(invalid_data(
        source,
        "plugin id must be lowercase kebab-case with alphanumeric ends",
    ))
}

fn validate_options(options: &Value, id: &str) -> Result<(), PluginManagerError> {
    if options.is_object() {
        Ok(())
    } else {
        Err(invalid_data(id, "plugin options must be a JSON object"))
    }
}

fn validate_file_name(name: &str, source: &str) -> Result<(), PluginManagerError> {
    let path = Path::new(name);
    if name.is_empty()
        || path.is_absolute()
        || path.components().count() != 1
        || matches!(
            path.components().next(),
            Some(Component::ParentDir | Component::CurDir)
        )
    {
        return Err(invalid_data(
            source,
            "artifact file name must be a basename",
        ));
    }
    Ok(())
}

fn validate_sha256(hash: &str, source: &str) -> Result<(), PluginManagerError> {
    if hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        Ok(())
    } else {
        Err(invalid_data(
            source,
            "sha256 must contain 64 hexadecimal characters",
        ))
    }
}

fn verify_hash(bytes: &[u8], expected: &str, source: &str) -> Result<(), PluginManagerError> {
    let actual = sha256_hex(bytes);
    if actual.eq_ignore_ascii_case(expected) {
        Ok(())
    } else {
        Err(PluginManagerError::HashMismatch {
            location: source.to_string(),
            expected: expected.to_ascii_lowercase(),
            actual,
        })
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

fn invalid_data(source: impl Into<String>, message: impl Into<String>) -> PluginManagerError {
    PluginManagerError::InvalidData {
        location: source.into(),
        message: message.into(),
    }
}

fn empty_options() -> Value {
    Value::Object(serde_json::Map::new())
}

fn merge_options(defaults: &Value, overrides: &Value) -> Value {
    let (Value::Object(defaults), Value::Object(overrides)) = (defaults, overrides) else {
        return overrides.clone();
    };
    let mut merged = defaults.clone();
    for (key, override_value) in overrides {
        let value = merged.get(key).map_or_else(
            || override_value.clone(),
            |default_value| merge_options(default_value, override_value),
        );
        merged.insert(key.clone(), value);
    }
    Value::Object(merged)
}

fn any_version() -> String {
    "*".to_string()
}

fn safe_id(id: &str) -> String {
    id.bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || byte == b'-' {
                char::from(byte)
            } else {
                '-'
            }
        })
        .collect()
}

fn next_nonce() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn write_local_package(root: &Path, id: &str, contents: &[u8]) -> PathBuf {
        let package = root.join(id);
        fs::create_dir_all(&package).unwrap();
        fs::write(package.join("plugin.dylib"), contents).unwrap();
        fs::write(
            package.join("pi-plugin.toml"),
            format!(
                r#"schema = 1

[plugin]
id = "{id}"
version = "1.2.3"
kind = "plugin"
artifact = "plugin.dylib"
"#
            ),
        )
        .unwrap();
        package
    }

    #[tokio::test]
    async fn local_package_operations_do_not_initialize_http_client() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let manager = PluginManager::new(PluginManagerOptions::new(root.path(), &agent)).unwrap();
        assert!(manager.client.peek().is_none());
        assert!(manager.snapshot(InstallScope::Global).plugins.is_empty());
        manager
            .prepare_reconcile(InstallScope::Global)
            .await
            .unwrap()
            .commit();
        let package = write_local_package(root.path(), "local", b"local artifact");
        manager
            .install(package.to_string_lossy(), None, InstallScope::Global)
            .await
            .unwrap();
        assert_eq!(manager.list(InstallScope::Global).unwrap().len(), 1);
        manager
            .prepare_reconcile(InstallScope::Global)
            .await
            .unwrap()
            .commit();
        assert!(manager.client.peek().is_none());
        let cloned = manager.clone();
        assert!(manager.client.ptr_eq(&cloned.client));
        assert!(cloned.client.peek().is_none());
    }

    #[test]
    fn snapshot_does_not_create_state_or_resolve_configured_sources() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let manager = PluginManager::new(PluginManagerOptions::new(root.path(), &agent)).unwrap();
        let empty = manager.snapshot(InstallScope::Global);
        assert_eq!(empty.intent_current, Some(true));
        assert!(empty.plugins.is_empty());
        assert!(!agent.exists());
        fs::create_dir(&agent).unwrap();
        fs::write(agent.join("plugins.json"), r#"{"schema":1,"plugins":[{"id":"remote","source":"https://invalid.example/release.json"}]}"#).unwrap();
        let view = manager.snapshot(InstallScope::Global);
        assert_eq!(view.plugins.len(), 1);
        assert!(view.plugins[0].configured);
        assert!(view.plugins[0].installed.is_none());
        assert_eq!(view.intent_current, Some(false));
        assert_eq!(fs::read_dir(&agent).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn snapshot_separates_broken_intent_from_installation_and_hides_uncommitted_state() {
        let root = tempfile::tempdir().unwrap();
        let package = write_local_package(root.path(), "fixture", b"not loadable");
        let agent = root.path().join("agent");
        let manager = PluginManager::new(PluginManagerOptions::new(root.path(), &agent)).unwrap();
        manager
            .install(package.to_string_lossy(), None, InstallScope::Global)
            .await
            .unwrap();
        let installed = manager.snapshot(InstallScope::Global);
        assert_eq!(installed.intent_current, Some(true));
        let guard = StateGuard::acquire(&agent.join("plugins.lock.guard")).unwrap();
        let busy = manager.snapshot(InstallScope::Global);
        assert!(busy.plugins.is_empty());
        assert!(!busy.diagnostics.is_empty());
        drop(guard);
        fs::write(agent.join("plugins.json"), "broken").unwrap();
        let broken = manager.snapshot(InstallScope::Global);
        assert_eq!(broken.plugins[0].id, "fixture");
        assert!(broken.plugins[0].installed.is_some());
        assert!(!broken.plugins[0].configured);
        assert_eq!(broken.intent_current, None);
        assert_eq!(broken.diagnostics.len(), 1);
        assert_eq!(
            fs::read_to_string(agent.join("plugins.json")).unwrap(),
            "broken"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn contended_async_package_lock_leaves_tokio_worker_available() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let guard = StateGuard::acquire(&agent.join("plugins.lock.guard")).unwrap();
        fs::write(agent.join("plugins.json"), r#"{"schema":1,"plugins":[]}"#).unwrap();
        let manager = PluginManager::new(PluginManagerOptions::new(root.path(), &agent)).unwrap();
        let task = tokio::spawn(async move { manager.sync(InstallScope::Global).await });
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert!(!task.is_finished());
        drop(guard);
        tokio::time::timeout(std::time::Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn local_install_writes_intent_lock_cas_and_activation_view() {
        let root = tempfile::tempdir().unwrap();
        let package = write_local_package(root.path(), "frontend-check", b"native plugin");
        let mut options = PluginManagerOptions::new(root.path(), root.path().join("agent"));
        options.target = "aarch64-apple-darwin".to_string();
        let manager = PluginManager::new(options).unwrap();

        let installed = manager
            .install(package.display().to_string(), None, InstallScope::Project)
            .await
            .unwrap();

        assert_eq!(installed.id, "frontend-check");
        assert_eq!(installed.version, "1.2.3");
        let intent: PluginIntentFile =
            serde_json::from_slice(&fs::read(root.path().join(".pi/plugins.json")).unwrap())
                .unwrap();
        assert_eq!(intent.plugins[0].id, "frontend-check");
        let lock: PluginLockFile =
            serde_json::from_slice(&fs::read(root.path().join(".pi/plugins.lock")).unwrap())
                .unwrap();
        assert_eq!(lock.target, "aarch64-apple-darwin");
        assert!(
            root.path()
                .join(".pi/plugins/store/sha256")
                .join(&installed.sha256)
                .is_file()
        );
        assert!(
            root.path()
                .join(".pi/plugins/installed/0000-frontend-check/pi-plugin.toml")
                .is_file()
        );
    }

    #[tokio::test]
    async fn cas_identity_does_not_depend_on_the_publisher_file_name() {
        let root = tempfile::tempdir().unwrap();
        for (id, artifact) in [("first", "first.dylib"), ("second", "second.dylib")] {
            let package = root.path().join(id);
            fs::create_dir_all(&package).unwrap();
            fs::write(package.join(artifact), b"identical native bytes").unwrap();
            fs::write(
                package.join("pi-plugin.toml"),
                format!(
                    r#"schema = 1

[plugin]
id = "{id}"
version = "1.0.0"
kind = "plugin"
artifact = "{artifact}"
"#
                ),
            )
            .unwrap();
        }
        let manager = PluginManager::new(PluginManagerOptions::new(
            root.path(),
            root.path().join("agent"),
        ))
        .unwrap();

        manager
            .install(
                root.path().join("first").display().to_string(),
                None,
                InstallScope::Global,
            )
            .await
            .unwrap();
        manager
            .install(
                root.path().join("second").display().to_string(),
                None,
                InstallScope::Global,
            )
            .await
            .unwrap();

        let active = root.path().join("agent/plugins/installed");
        assert!(active.join("0000-first/first.dylib").is_file());
        assert!(active.join("0001-second/second.dylib").is_file());
        let store = root.path().join("agent/plugins/store/sha256");
        assert_eq!(fs::read_dir(store).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn package_option_defaults_survive_empty_consumer_overrides() {
        let root = tempfile::tempdir().unwrap();
        let package = write_local_package(root.path(), "configured-plugin", b"native plugin");
        fs::write(
            package.join("pi-plugin.toml"),
            r#"schema = 1

[plugin]
id = "configured-plugin"
version = "1.2.3"
kind = "plugin"
artifact = "plugin.dylib"

[options]
command = "frontend-check"

[options.nested]
default = true
overridden = false
"#,
        )
        .unwrap();
        let agent_dir = root.path().join("agent");
        let manager =
            PluginManager::new(PluginManagerOptions::new(root.path(), &agent_dir)).unwrap();

        manager
            .install(package.display().to_string(), None, InstallScope::Global)
            .await
            .unwrap();
        let activation = fs::read_to_string(
            agent_dir.join("plugins/installed/0000-configured-plugin/pi-plugin.toml"),
        )
        .unwrap();

        assert!(activation.contains("command = \"frontend-check\""));
        assert!(activation.contains("default = true"));
        assert!(activation.contains("overridden = false"));
    }

    #[test]
    fn consumer_options_recursively_override_package_defaults() {
        let defaults = serde_json::json!({
            "command": "frontend-check",
            "nested": {"preserved": true, "changed": "default"}
        });
        let overrides = serde_json::json!({
            "nested": {"changed": "consumer"}
        });

        assert_eq!(
            merge_options(&defaults, &overrides),
            serde_json::json!({
                "command": "frontend-check",
                "nested": {"preserved": true, "changed": "consumer"}
            })
        );
    }

    #[tokio::test]
    async fn prepared_reconcile_applies_options_rolls_back_and_repairs_activation() {
        let root = tempfile::tempdir().unwrap();
        let package = write_local_package(root.path(), "configured-plugin", b"native plugin");
        fs::write(
            package.join("pi-plugin.toml"),
            r#"schema = 1

[plugin]
id = "configured-plugin"
version = "1.2.3"
kind = "plugin"
artifact = "plugin.dylib"

[options]
command = "frontend-check"
guidance = "default"
"#,
        )
        .unwrap();
        let agent_dir = root.path().join("agent");
        let manager =
            PluginManager::new(PluginManagerOptions::new(root.path(), &agent_dir)).unwrap();
        manager
            .install(package.display().to_string(), None, InstallScope::Global)
            .await
            .unwrap();
        let paths = manager.scope_paths(InstallScope::Global);
        let previous_lock = fs::read(&paths.lock).unwrap();
        let previous_activation =
            fs::read_to_string(paths.active.join("0000-configured-plugin/pi-plugin.toml")).unwrap();
        let mut intent = read_intent(&paths.intent).unwrap();
        intent.plugins[0].options = serde_json::json!({"guidance": "project"});
        write_json_atomic(&paths.intent, &intent).unwrap();

        {
            let prepared = manager
                .prepare_reconcile(InstallScope::Global)
                .await
                .unwrap();
            assert_eq!(prepared.status(), ReconcileStatus::Updated);
            let activation =
                fs::read_to_string(paths.active.join("0000-configured-plugin/pi-plugin.toml"))
                    .unwrap();
            assert!(activation.contains("command = \"frontend-check\""));
            assert!(activation.contains("guidance = \"project\""));
        }
        assert_eq!(fs::read(&paths.lock).unwrap(), previous_lock);
        assert_eq!(
            fs::read_to_string(paths.active.join("0000-configured-plugin/pi-plugin.toml")).unwrap(),
            previous_activation
        );

        let prepared = manager
            .prepare_reconcile(InstallScope::Global)
            .await
            .unwrap();
        assert_eq!(prepared.status(), ReconcileStatus::Updated);
        prepared.commit();
        let prepared = manager
            .prepare_reconcile(InstallScope::Global)
            .await
            .unwrap();
        assert_eq!(prepared.status(), ReconcileStatus::Unchanged);
        prepared.commit();

        let lock = read_lock(&paths.lock, &manager.options.target).unwrap();
        let store = paths.store.join("sha256").join(&lock.plugins[0].sha256);
        fs::remove_file(&store).unwrap();
        let prepared = manager
            .prepare_reconcile(InstallScope::Global)
            .await
            .unwrap();
        assert_eq!(prepared.status(), ReconcileStatus::Unchanged);
        assert!(store.is_file());
        prepared.commit();

        fs::write(package.join("plugin.dylib"), b"rebuilt native plugin").unwrap();
        let prepared = manager
            .prepare_reconcile(InstallScope::Global)
            .await
            .unwrap();
        assert_eq!(prepared.status(), ReconcileStatus::Updated);
        prepared.commit();

        fs::remove_dir_all(&paths.active).unwrap();
        let prepared = manager
            .prepare_reconcile(InstallScope::Global)
            .await
            .unwrap();
        assert_eq!(prepared.status(), ReconcileStatus::Repaired);
        assert!(
            paths
                .active
                .join("0000-configured-plugin/pi-plugin.toml")
                .is_file()
        );
        prepared.commit();
    }

    #[tokio::test]
    async fn removing_a_plugin_preserves_the_remaining_declared_order() {
        let root = tempfile::tempdir().unwrap();
        let first = write_local_package(root.path(), "first", b"first artifact");
        let second = write_local_package(root.path(), "second", b"second artifact");
        let manager = PluginManager::new(PluginManagerOptions::new(
            root.path(),
            root.path().join("agent"),
        ))
        .unwrap();
        manager
            .install(first.display().to_string(), None, InstallScope::Global)
            .await
            .unwrap();
        manager
            .install(second.display().to_string(), None, InstallScope::Global)
            .await
            .unwrap();

        manager.remove("first", InstallScope::Global).unwrap();

        let remaining = manager.list(InstallScope::Global).unwrap();
        assert_eq!(
            remaining
                .iter()
                .map(|plugin| plugin.id.as_str())
                .collect::<Vec<_>>(),
            ["second"]
        );
        assert!(
            root.path()
                .join("agent/plugins/installed/0000-second/plugin.dylib")
                .is_file()
        );
    }

    #[tokio::test]
    async fn package_manifest_rejects_runtime_plugin_dependencies() {
        let root = tempfile::tempdir().unwrap();
        let package = write_local_package(root.path(), "dependent", b"native plugin");
        let mut manifest = fs::read_to_string(package.join("pi-plugin.toml")).unwrap();
        manifest.push_str("\n[dependencies]\nshared = \"^1\"\n");
        fs::write(package.join("pi-plugin.toml"), manifest).unwrap();
        let manager = PluginManager::new(PluginManagerOptions::new(
            root.path(),
            root.path().join("agent"),
        ))
        .unwrap();

        let error = manager
            .install(package.display().to_string(), None, InstallScope::Global)
            .await
            .unwrap_err();

        assert!(matches!(error, PluginManagerError::InvalidData { .. }));
    }

    #[tokio::test]
    async fn static_registry_selects_the_highest_version_and_host_artifact() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let frontend = b"frontend native artifact";
        let routes = HashMap::from([
            (
                "/index.json".to_string(),
                serde_json::to_vec(&serde_json::json!({
                    "schema": 1,
                    "plugins": {
                        "frontend-check": [
                            {"version": "1.0.0", "manifest": "frontend-1.0.json"},
                            {"version": "1.2.0", "manifest": "frontend-1.2.json"}
                        ]
                    }
                }))
                .unwrap(),
            ),
            (
                "/frontend-1.2.json".to_string(),
                serde_json::to_vec(&serde_json::json!({
                    "schema": 1,
                    "id": "frontend-check",
                    "version": "1.2.0",
                    "kind": "plugin",
                    "artifacts": [{
                        "target": "test-target",
                        "url": "frontend.dylib",
                        "sha256": sha256_hex(frontend)
                    }]
                }))
                .unwrap(),
            ),
            ("/frontend.dylib".to_string(), frontend.to_vec()),
        ]);
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = vec![0_u8; 8192];
                let size = stream.read(&mut request).await.unwrap();
                let request = String::from_utf8_lossy(&request[..size]);
                let path = request
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap();
                let (status, body) = routes
                    .get(path)
                    .map_or(("404 Not Found", Vec::new()), |body| {
                        ("200 OK", body.clone())
                    });
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.write_all(&body).await.unwrap();
            }
        });
        let root = tempfile::tempdir().unwrap();
        let mut options = PluginManagerOptions::new(root.path(), root.path().join("agent"));
        options.target = "test-target".to_string();
        options.registry = Some(format!("{base}/index.json"));
        let manager = PluginManager::new(options).unwrap();
        let cloned = manager.clone();
        assert!(manager.client.peek().is_none());
        assert!(manager.client.ptr_eq(&cloned.client));

        let installed = manager
            .install("registry:frontend-check@^1", None, InstallScope::Global)
            .await
            .unwrap();

        assert_eq!(installed.version, "1.2.0");
        assert!(matches!(manager.client.peek(), Some(Ok(_))));
        assert!(matches!(cloned.client.peek(), Some(Ok(_))));
        assert_eq!(
            manager
                .list(InstallScope::Global)
                .unwrap()
                .iter()
                .map(|plugin| (plugin.id.as_str(), plugin.version.as_str()))
                .collect::<Vec<_>>(),
            [("frontend-check", "1.2.0")]
        );
        assert_eq!(manager.sync(InstallScope::Global).await.unwrap().len(), 1);
        server.abort();
    }

    #[test]
    fn artifact_hash_mismatch_is_rejected() {
        let expected = sha256_hex(b"expected artifact");

        let error =
            verify_hash(b"substituted artifact", &expected, "release artifact").unwrap_err();

        assert!(matches!(
            error,
            PluginManagerError::HashMismatch {
                location,
                expected: actual_expected,
                ..
            } if location == "release artifact" && actual_expected == expected
        ));
    }

    #[test]
    fn lock_artifact_paths_are_validated_before_use() {
        let root = tempfile::tempdir().unwrap();
        let agent_dir = root.path().join("agent");
        fs::create_dir_all(&agent_dir).unwrap();
        fs::write(
            agent_dir.join("plugins.lock"),
            serde_json::to_vec(&serde_json::json!({
                "schema": 1,
                "target": HOST_TARGET,
                "plugins": [{
                    "id": "unsafe-plugin",
                    "version": "1.0.0",
                    "kind": "plugin",
                    "source": "fixture",
                    "target": HOST_TARGET,
                    "sha256": "../../outside",
                    "artifact": "plugin.dylib",
                    "options": {}
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        let manager =
            PluginManager::new(PluginManagerOptions::new(root.path(), &agent_dir)).unwrap();

        let error = manager.list(InstallScope::Global).unwrap_err();

        assert!(matches!(error, PluginManagerError::InvalidData { .. }));
    }

    fn hex_encode(bytes: &[u8]) -> String {
        use std::fmt::Write as _;
        let mut out = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            let _ = write!(out, "{byte:02x}");
        }
        out
    }

    #[tokio::test]
    async fn redirect_to_non_loopback_http_or_private_ip_is_rejected_while_loopback_redirect_works()
    {
        let artifact = b"loopback redirected artifact";
        let artifact_sha = sha256_hex(artifact);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let moved_manifest = serde_json::to_vec(&serde_json::json!({
            "schema": 1,
            "id": "redirected-ok",
            "version": "1.0.0",
            "kind": "plugin",
            "artifacts": [{
                "target": "test-target",
                "url": "plugin.dylib",
                "sha256": artifact_sha
            }]
        }))
        .unwrap();
        let base_for_server = base.clone();
        let artifact_vec = artifact.to_vec();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut request = vec![0_u8; 8192];
                let size = stream.read(&mut request).await.unwrap();
                let request = String::from_utf8_lossy(&request[..size]);
                let path = request
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or("/");
                let response = match path {
                    "/evil-http.json" => {
                        "HTTP/1.1 302 Found\r\nLocation: http://192.0.2.1/evil.dylib\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .as_bytes()
                            .to_vec()
                    }
                    "/evil-link-local.json" => {
                        "HTTP/1.1 302 Found\r\nLocation: https://169.254.169.254/latest/meta-data\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .as_bytes()
                            .to_vec()
                    }
                    "/evil-rfc1918.json" => {
                        "HTTP/1.1 302 Found\r\nLocation: https://10.0.0.1/evil.dylib\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .as_bytes()
                            .to_vec()
                    }
                    "/loopback-hop.json" => format!(
                        "HTTP/1.1 302 Found\r\nLocation: {base_for_server}/moved-release.json\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                    .into_bytes(),
                    "/moved-release.json" => {
                        let mut resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            moved_manifest.len()
                        )
                        .into_bytes();
                        resp.extend_from_slice(&moved_manifest);
                        resp
                    }
                    "/plugin.dylib" => {
                        let mut resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            artifact_vec.len()
                        )
                        .into_bytes();
                        resp.extend_from_slice(&artifact_vec);
                        resp
                    }
                    _ => b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_vec(),
                };
                let _ = stream.write_all(&response).await;
            }
        });

        let root = tempfile::tempdir().unwrap();
        let mut options = PluginManagerOptions::new(root.path(), root.path().join("agent"));
        options.target = "test-target".to_string();
        let manager = PluginManager::new(options).unwrap();

        for blocked_path in [
            "/evil-http.json",
            "/evil-link-local.json",
            "/evil-rfc1918.json",
        ] {
            let err = tokio::time::timeout(
                std::time::Duration::from_millis(800),
                manager.install(format!("{base}{blocked_path}"), None, InstallScope::Global),
            )
            .await
            .expect("redirect policy must reject disallowed target before attempting TCP connect")
            .unwrap_err();
            assert!(
                matches!(err, PluginManagerError::Download { .. }),
                "expected Download error from redirect policy for {blocked_path}, got {err:?}"
            );
        }

        let installed = manager
            .install(
                format!("{base}/loopback-hop.json"),
                None,
                InstallScope::Global,
            )
            .await
            .unwrap();
        assert_eq!(installed.id, "redirected-ok");
        server.abort();
    }

    #[test]
    fn redirect_hop_validation_blocks_https_downgrade_and_non_public_ssrf_targets() {
        let remote_origin = [Url::parse("https://plugins.example.com/release.json").unwrap()];
        let https_loopback = [Url::parse("https://localhost:8443/release.json").unwrap()];
        let http_loopback = [Url::parse("http://127.0.0.1:8080/release.json").unwrap()];

        // Public HTTPS -> Public HTTPS is permitted up to MAX_REDIRECT_HOPS (5), rejected on 6th.
        let five_hops = vec![
            Url::parse("https://plugins.example.com/release.json").unwrap();
            MAX_REDIRECT_HOPS
        ];
        assert!(
            validate_redirect_hop(
                &five_hops,
                &Url::parse("https://cdn.example.com/artifacts/plugin.dylib").unwrap(),
            )
            .is_ok()
        );
        let six_hops = vec![
            Url::parse("https://plugins.example.com/release.json").unwrap();
            MAX_REDIRECT_HOPS + 1
        ];
        assert_eq!(
            validate_redirect_hop(
                &six_hops,
                &Url::parse("https://cdn.example.com/artifacts/plugin.dylib").unwrap(),
            ),
            Err("too many redirects")
        );
        // Loopback HTTP -> Loopback HTTP (including IPv6 loopback) is permitted.
        assert!(
            validate_redirect_hop(
                &http_loopback,
                &Url::parse("http://[::1]:8080/artifacts/plugin.dylib").unwrap(),
            )
            .is_ok()
        );

        // HTTPS -> HTTP downgrade is always rejected, even when targeting loopback.
        for downgraded in [
            "http://cdn.example.com/plugin.dylib",
            "http://localhost:8080/plugin.dylib",
            "http://127.0.0.1:8080/plugin.dylib",
            "http://[::1]:8080/plugin.dylib",
        ] {
            assert!(
                validate_redirect_hop(&remote_origin, &Url::parse(downgraded).unwrap()).is_err(),
                "expected HTTPS->HTTP downgrade {downgraded} to be rejected"
            );
            assert!(
                validate_redirect_hop(&https_loopback, &Url::parse(downgraded).unwrap()).is_err(),
                "expected loopback HTTPS->HTTP downgrade {downgraded} to be rejected"
            );
        }

        // Non-loopback origin -> loopback / RFC1918 / link-local / CGNAT / unspecified / multicast
        // is rejected even over HTTPS.
        for ssrf_target in [
            "https://localhost/internal",
            "https://api.localhost/internal",
            "https://127.0.0.1/internal",
            "https://[::1]/internal",
            "https://[::ffff:127.0.0.1]/internal",
            "https://10.0.0.1/internal",
            "https://172.16.12.34/internal",
            "https://192.168.1.1/internal",
            "https://100.64.0.1/internal",
            "https://169.254.169.254/latest/meta-data",
            "https://[::ffff:169.254.169.254]/latest/meta-data",
            "https://[fe80::1]/internal",
            "https://[fd12:3456:789a::1]/internal",
            "https://0.0.0.0/internal",
            "https://[::]/internal",
            "https://224.0.0.1/internal",
            "ftp://cdn.example.com/plugin.dylib",
        ] {
            assert!(
                validate_redirect_hop(&remote_origin, &Url::parse(ssrf_target).unwrap()).is_err(),
                "expected SSRF redirect target {ssrf_target} to be rejected"
            );
        }
    }

    #[tokio::test]
    async fn pinned_sha256_and_ed25519_public_key_enforce_fail_closed_verification() {
        use base64::Engine as _;
        use ring::signature::{Ed25519KeyPair, KeyPair as _};

        let artifact = b"signed native plugin binary";
        let artifact_sha = sha256_hex(artifact);
        let key_pair = Ed25519KeyPair::from_seed_unchecked(&[7_u8; 32]).unwrap();
        let public_key_hex = hex_encode(key_pair.public_key().as_ref());
        let public_key_url_b64 =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key_pair.public_key().as_ref());

        let canonical_msg = format!("pi-plugin-v1:signed-plugin:1.2.0:test-target:{artifact_sha}");
        let signature = key_pair.sign(canonical_msg.as_bytes());
        let sig_std_b64 = base64::engine::general_purpose::STANDARD.encode(signature.as_ref());
        let sig_hex = hex_encode(signature.as_ref());
        let mut tampered_sig_bytes = signature.as_ref().to_vec();
        tampered_sig_bytes[0] ^= 0xff;
        let tampered_sig_hex = hex_encode(&tampered_sig_bytes);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let routes = HashMap::from([
            (
                "/signed-b64.json".to_string(),
                serde_json::to_vec(&serde_json::json!({
                    "schema": 1,
                    "id": "signed-plugin",
                    "version": "1.2.0",
                    "kind": "plugin",
                    "artifacts": [{
                        "target": "test-target",
                        "url": "signed.dylib",
                        "sha256": artifact_sha,
                        "signature": sig_std_b64
                    }]
                }))
                .unwrap(),
            ),
            (
                "/signed-hex.json".to_string(),
                serde_json::to_vec(&serde_json::json!({
                    "schema": 1,
                    "id": "signed-plugin",
                    "version": "1.2.0",
                    "kind": "plugin",
                    "artifacts": [{
                        "target": "test-target",
                        "url": "signed.dylib",
                        "sha256": artifact_sha,
                        "signature": sig_hex
                    }]
                }))
                .unwrap(),
            ),
            (
                "/tampered-sig.json".to_string(),
                serde_json::to_vec(&serde_json::json!({
                    "schema": 1,
                    "id": "signed-plugin",
                    "version": "1.2.0",
                    "kind": "plugin",
                    "artifacts": [{
                        "target": "test-target",
                        "url": "signed.dylib",
                        "sha256": artifact_sha,
                        "signature": tampered_sig_hex
                    }]
                }))
                .unwrap(),
            ),
            (
                "/unsigned.json".to_string(),
                serde_json::to_vec(&serde_json::json!({
                    "schema": 1,
                    "id": "signed-plugin",
                    "version": "1.2.0",
                    "kind": "plugin",
                    "artifacts": [{
                        "target": "test-target",
                        "url": "signed.dylib",
                        "sha256": artifact_sha
                    }]
                }))
                .unwrap(),
            ),
            ("/signed.dylib".to_string(), artifact.to_vec()),
        ]);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut request = vec![0_u8; 8192];
                let size = stream.read(&mut request).await.unwrap();
                let request = String::from_utf8_lossy(&request[..size]);
                let path = request
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or("/");
                let (status, body) = routes
                    .get(path)
                    .map_or(("404 Not Found", Vec::new()), |body| {
                        ("200 OK", body.clone())
                    });
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            }
        });

        let root = tempfile::tempdir().unwrap();
        let agent_dir = root.path().join("agent");
        fs::create_dir_all(&agent_dir).unwrap();
        let mut options = PluginManagerOptions::new(root.path(), &agent_dir);
        options.target = "test-target".to_string();
        let manager = PluginManager::new(options).unwrap();

        // 1. Pinned sha256 mismatch fails closed.
        let wrong_sha = "0".repeat(64);
        fs::write(
            agent_dir.join("plugins.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema": 1,
                "plugins": [{
                    "id": "signed-plugin",
                    "source": format!("{base}/unsigned.json"),
                    "sha256": wrong_sha
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        let err = manager.sync(InstallScope::Global).await.unwrap_err();
        assert!(matches!(err, PluginManagerError::HashMismatch { .. }));

        // 2. Valid hex public_key + valid base64 signature + matching uppercase sha256 succeeds
        //    and survives subsequent `manager.install(...)`.
        fs::write(
            agent_dir.join("plugins.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema": 1,
                "plugins": [{
                    "id": "signed-plugin",
                    "source": format!("{base}/signed-b64.json"),
                    "sha256": artifact_sha.to_ascii_uppercase(),
                    "public_key": public_key_hex
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        let synced = manager.sync(InstallScope::Global).await.unwrap();
        assert_eq!(synced.len(), 1);
        assert_eq!(synced[0].sha256, artifact_sha);

        manager
            .install(
                format!("{base}/signed-b64.json"),
                None,
                InstallScope::Global,
            )
            .await
            .unwrap();
        let persisted_intent: serde_json::Value =
            serde_json::from_slice(&fs::read(agent_dir.join("plugins.json")).unwrap()).unwrap();
        assert_eq!(
            persisted_intent["plugins"][0]["sha256"].as_str(),
            Some(artifact_sha.to_ascii_uppercase().as_str())
        );
        assert_eq!(
            persisted_intent["plugins"][0]["public_key"].as_str(),
            Some(public_key_hex.as_str())
        );

        // 3. Valid URL-safe base64 public_key + valid hex signature succeeds.
        fs::write(
            agent_dir.join("plugins.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema": 1,
                "plugins": [{
                    "id": "signed-plugin",
                    "source": format!("{base}/signed-hex.json"),
                    "public_key": public_key_url_b64
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(manager.sync(InstallScope::Global).await.unwrap().len(), 1);

        // 4. Tampered signature fails closed.
        fs::write(
            agent_dir.join("plugins.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema": 1,
                "plugins": [{
                    "id": "signed-plugin",
                    "source": format!("{base}/tampered-sig.json"),
                    "public_key": public_key_hex
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            manager.sync(InstallScope::Global).await.unwrap_err(),
            PluginManagerError::InvalidData { .. }
        ));

        // 5. Missing signature when public_key is pinned fails closed.
        fs::write(
            agent_dir.join("plugins.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema": 1,
                "plugins": [{
                    "id": "signed-plugin",
                    "source": format!("{base}/unsigned.json"),
                    "public_key": public_key_hex
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            manager.sync(InstallScope::Global).await.unwrap_err(),
            PluginManagerError::InvalidData { .. }
        ));

        // 6. Malformed public_key fails closed.
        fs::write(
            agent_dir.join("plugins.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema": 1,
                "plugins": [{
                    "id": "signed-plugin",
                    "source": format!("{base}/signed-b64.json"),
                    "public_key": "not-a-valid-ed25519-key"
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            manager.sync(InstallScope::Global).await.unwrap_err(),
            PluginManagerError::InvalidData { .. }
        ));

        server.abort();
    }

    #[tokio::test]
    async fn resolve_url_allows_same_origin_private_https_and_reconcile_verifies_pinned_public_key_against_lock()
     {
        // 1. Same-origin relative URL on explicit enterprise/LAN private HTTPS IP must resolve,
        //    whereas cross-origin jumps to another private IP must still fail closed.
        let resolved = resolve_url("https://10.0.0.5:8443/releases/v1.json", "plugin.dylib")
            .expect("same-origin relative URL on explicit private HTTPS origin must resolve");
        assert_eq!(resolved, "https://10.0.0.5:8443/releases/plugin.dylib");
        assert!(
            resolve_url(
                "https://10.0.0.5:8443/releases/v1.json",
                "https://10.0.0.6:8443/plugin.dylib"
            )
            .is_err(),
            "cross-origin redirect/reference to another private IP must be rejected"
        );

        // 1b. DNS resolution validator blocks non-localhost domains resolving to loopback,
        //     cloud metadata link-local, or cross-origin private RFC1918 addresses.
        assert!(
            validate_resolved_domain_ips(
                "169-254-169-254.attacker.example",
                ["169.254.169.254".parse().unwrap()],
                true,
            )
            .is_err(),
            "DNS resolution to cloud metadata link-local must always fail closed"
        );
        assert!(
            validate_resolved_domain_ips(
                "rebind.attacker.example",
                ["127.0.0.1".parse().unwrap()],
                true,
            )
            .is_err(),
            "DNS resolution of external domain to loopback must always fail closed"
        );
        assert!(
            validate_resolved_domain_ips("internal.corp", ["10.0.0.5".parse().unwrap()], false,)
                .is_err(),
            "cross-origin DNS resolution to RFC1918 private IP must fail closed"
        );
        assert!(
            validate_resolved_domain_ips("internal.corp", ["10.0.0.5".parse().unwrap()], true,)
                .is_ok(),
            "explicit same-origin enterprise HTTPS domain may resolve to private IP"
        );
        assert!(
            validate_resolved_domain_ips(
                "cdn.example.com",
                ["93.184.216.34".parse().unwrap()],
                false,
            )
            .is_ok()
        );

        // 2. When `plugins.json` pins `public_key` (without `sha256`), a pre-populated
        //    `plugins.lock` + `store/sha256/<sha>` lacking a valid Ed25519 signature MUST NOT
        //    short-circuit `prepare_reconcile(..., force=false)` into activating an unsigned binary.
        let sandbox = tempfile::tempdir().unwrap();
        let project_dir = sandbox.path().join("project");
        let agent_dir = sandbox.path().join("agent");
        let pi_dir = project_dir.join(".pi");
        fs::create_dir_all(pi_dir.join("plugins/store/sha256")).unwrap();
        fs::create_dir_all(&agent_dir).unwrap();

        let rng = ring::rand::SystemRandom::new();
        let pkcs8 = ring::signature::Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
        let key_pair = ring::signature::Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
        let public_key_hex: String = ring::signature::KeyPair::public_key(&key_pair)
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();

        let fake_bytes = b"unsigned-tampered-dylib";
        let fake_sha = sha256_hex(fake_bytes);
        fs::write(
            pi_dir.join("plugins/store/sha256").join(&fake_sha),
            fake_bytes,
        )
        .unwrap();

        let intent_val = serde_json::json!({
            "schema": 1,
            "plugins": [{
                "id": "pinned-pub",
                "source": "http://127.0.0.1:9/unreachable-release.json",
                "public_key": public_key_hex
            }]
        });
        fs::write(
            pi_dir.join("plugins.json"),
            serde_json::to_vec(&intent_val).unwrap(),
        )
        .unwrap();
        let intent_parsed = read_intent(&pi_dir.join("plugins.json")).unwrap();
        let digest = intent_digest(&intent_parsed).unwrap();

        let target = "aarch64-apple-darwin";
        let forged_lock = serde_json::json!({
            "schema": 1,
            "target": target,
            "intent_sha256": digest,
            "plugins": [{
                "id": "pinned-pub",
                "version": "0.1.0",
                "kind": "plugin",
                "source": "http://127.0.0.1:9/unreachable-release.json",
                "target": target,
                "sha256": fake_sha,
                "artifact": "libpinned_pub.dylib",
                "options": {}
            }]
        });
        fs::write(
            pi_dir.join("plugins.lock"),
            serde_json::to_vec(&forged_lock).unwrap(),
        )
        .unwrap();

        let mut opts = PluginManagerOptions::new(&project_dir, &agent_dir);
        opts.target = target.to_owned();
        let manager = PluginManager::new(opts).unwrap();
        let reconcile_res = manager.prepare_reconcile(InstallScope::Project).await;
        assert!(
            reconcile_res.is_err(),
            "prepare_reconcile must reject unsigned lock entry when public_key is pinned"
        );
    }
}
