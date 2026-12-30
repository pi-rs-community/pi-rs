#![deny(unsafe_op_in_unsafe_fn)]

mod cabi_adapter;

use std::collections::{HashMap, HashSet};
use std::mem::ManuallyDrop;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use libloading::{Library, Symbol};
use pi_agent::PiRuntimeBuilder;
#[cfg(feature = "channel-abi")]
use pi_channel_sdk::ChannelPlugin;
use pi_plugin::{Plugin, PrepareContext};
use pi_plugin_abi::{
    CSlice, PI_C_ABI_VERSION_V1, PI_PLUGIN_VTABLE_SYMBOL, PluginVTableFnV1, PluginVTableV1,
};
use pi_provider_core::ProviderPlugin;
use serde::Deserialize;
use sha2::{Digest, Sha256};

#[cfg(feature = "channel-abi")]
use crate::native::wire::ChannelDescribeWire;
use crate::native::wire::{PluginDescribeWire, ProviderDescribeWire};
use crate::native::{NATIVE_PLUGIN_ABI_VERSION, NativePluginKind, PluginOptionsValue};
#[cfg(feature = "channel-abi")]
use cabi_adapter::CAbiChannelAdapter;
use cabi_adapter::{CAbiInstance, CAbiPluginAdapter, CAbiProviderPluginAdapter};

const MANIFEST_FILE_NAME: &str = "pi-plugin.toml";
pub const DEFAULT_ARTIFACT_CACHE_TTL: std::time::Duration =
    std::time::Duration::from_secs(24 * 60 * 60);

fn pinned_library_registry() -> &'static Mutex<HashMap<PathBuf, Arc<PinnedLibrary>>> {
    static LIBRARIES: OnceLock<Mutex<HashMap<PathBuf, Arc<PinnedLibrary>>>> = OnceLock::new();
    LIBRARIES.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Removes unreferenced `<agent_dir>/cache/plugins/artifacts/<sha256>` directories older than `max_age`.
pub fn prune_stale_artifact_cache(
    agent_dir: &Path,
    active_digests: &HashSet<String>,
    max_age: std::time::Duration,
) -> usize {
    let cache_root = agent_dir.join("cache/plugins/artifacts");
    let Ok(entries) = std::fs::read_dir(&cache_root) else {
        return 0;
    };
    let pinned_dirs: HashSet<PathBuf> = pinned_library_registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .keys()
        .filter_map(|path| path.parent().map(Path::to_path_buf))
        .collect();
    let now = std::time::SystemTime::now();
    let mut removed = 0usize;
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_dir() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if active_digests.contains(name) || pinned_dirs.contains(&path) {
            continue;
        }
        let is_expired = if max_age.is_zero() {
            true
        } else {
            entry
                .metadata()
                .ok()
                .and_then(|meta| meta.modified().ok())
                .and_then(|mtime| now.duration_since(mtime).ok())
                .is_some_and(|age| age >= max_age)
        };
        if is_expired && std::fs::remove_dir_all(&path).is_ok() {
            removed += 1;
        }
    }
    removed
}

#[derive(Debug, thiserror::Error)]
pub enum NativePluginError {
    #[error("cannot access native plugin path {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse native plugin manifest {path}: {message}")]
    ManifestParse { path: PathBuf, message: String },
    #[error("unsupported native plugin manifest schema {schema} at {path}")]
    ManifestSchema { path: PathBuf, schema: u32 },
    #[error("native plugin artifact must be a relative path inside {package_dir}: {artifact}")]
    InvalidArtifactPath {
        package_dir: PathBuf,
        artifact: PathBuf,
    },
    #[error("failed to load native plugin {path}: {message}")]
    LibraryLoad { path: PathBuf, message: String },
    #[error("native plugin {path} does not export {symbol}: {message}")]
    MissingSymbol {
        path: PathBuf,
        symbol: &'static str,
        message: String,
    },
    #[error("native plugin {path} returned a null vtable")]
    NullDescriptor { path: PathBuf },
    #[error("native plugin {path} uses C-ABI v{actual}; host requires C-ABI v{expected}")]
    AbiMismatch {
        path: PathBuf,
        expected: u32,
        actual: u32,
    },
    #[error("native plugin {path} has invalid descriptor field {field}: {message}")]
    InvalidDescriptor {
        path: PathBuf,
        field: &'static str,
        message: String,
    },
    #[error("native plugin manifest {path} declares {field}={declared}, binary reports {actual}")]
    ManifestMismatch {
        path: PathBuf,
        field: &'static str,
        declared: String,
        actual: String,
    },
    #[error("duplicate native {kind} plugin id: {id}")]
    DuplicatePlugin { kind: &'static str, id: String },
    #[error("native plugin {id} failed to initialize: {message}")]
    Initialization { id: String, message: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativePluginDiagnostic {
    pub path: PathBuf,
    pub message: String,
}

#[derive(Default)]
pub struct NativePluginDiscovery {
    pub plugins: NativePlugins,
    pub diagnostics: Vec<NativePluginDiagnostic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativePluginDescriptor {
    pub id: String,
    pub version: String,
    pub kind: NativePluginKind,
    pub artifact: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativePluginLoaderOptions {
    pub cwd: PathBuf,
    pub agent_dir: PathBuf,
    pub project_trusted: bool,
    pub explicit_paths: Vec<PathBuf>,
}

impl NativePluginLoaderOptions {
    pub fn new(cwd: impl Into<PathBuf>, agent_dir: impl Into<PathBuf>) -> Self {
        Self {
            cwd: cwd.into(),
            agent_dir: agent_dir.into(),
            project_trusted: false,
            explicit_paths: Vec::new(),
        }
    }
}

pub struct NativePluginLoader {
    options: NativePluginLoaderOptions,
}

impl NativePluginLoader {
    pub fn new(options: NativePluginLoaderOptions) -> Self {
        Self { options }
    }

    pub fn discover(&self) -> Result<NativePlugins, NativePluginError> {
        let mut sources = discover_manifests(&self.options.agent_dir.join("plugins"))?;
        if self.options.project_trusted {
            let root = self.options.cwd.join(".pi/plugins");
            sources.extend(discover_manifests(&root)?);
        }
        sources.extend(self.options.explicit_paths.iter().cloned());

        let mut plugins = NativePlugins::default();
        let mut identities = HashSet::new();
        let mut active_digests = HashSet::new();
        for source in sources {
            let (loaded, digest) = self.load_source(source)?;
            active_digests.insert(digest);
            let descriptor = loaded.descriptor().clone();
            let identity = (descriptor.kind, descriptor.id.clone());
            if !identities.insert(identity) {
                return Err(NativePluginError::DuplicatePlugin {
                    kind: kind_name(descriptor.kind),
                    id: descriptor.id,
                });
            }
            match loaded {
                LoadedFactory::Plugin(factory) => plugins.plugins.push(factory),
                LoadedFactory::Provider(factory) => plugins.provider.push(factory),
                #[cfg(feature = "channel-abi")]
                LoadedFactory::Channel(factory) => plugins.channel.push(factory),
                #[cfg(not(feature = "channel-abi"))]
                LoadedFactory::SkippedChannel(descriptor) => {
                    plugins.skipped_channels.push(descriptor);
                }
            }
        }
        let _ = prune_stale_artifact_cache(
            &self.options.agent_dir,
            &active_digests,
            DEFAULT_ARTIFACT_CACHE_TTL,
        );
        Ok(plugins)
    }

    /// Discovers and loads native plugins without aborting on individual plugin errors.
    ///
    /// Broken manifests, incompatible ABIs, unreadable artifacts, and duplicate plugin
    /// identities are recorded as diagnostics and skipped so healthy plugins still load.
    pub fn discover_with_diagnostics(&self) -> NativePluginDiscovery {
        let mut discovery = NativePluginDiscovery::default();
        let mut sources = Vec::new();
        let user_root = self.options.agent_dir.join("plugins");
        match discover_manifests(&user_root) {
            Ok(manifests) => sources.extend(manifests),
            Err(error) => discovery.diagnostics.push(NativePluginDiagnostic {
                path: user_root,
                message: error.to_string(),
            }),
        }
        if self.options.project_trusted {
            let project_root = self.options.cwd.join(".pi/plugins");
            match discover_manifests(&project_root) {
                Ok(manifests) => sources.extend(manifests),
                Err(error) => discovery.diagnostics.push(NativePluginDiagnostic {
                    path: project_root,
                    message: error.to_string(),
                }),
            }
        }
        sources.extend(self.options.explicit_paths.iter().cloned());

        let mut identities = HashSet::new();
        let mut active_digests = HashSet::new();
        for source in sources {
            let (loaded, digest) = match self.load_source(source.clone()) {
                Ok(loaded) => loaded,
                Err(error) => {
                    discovery.diagnostics.push(NativePluginDiagnostic {
                        path: source,
                        message: error.to_string(),
                    });
                    continue;
                }
            };
            active_digests.insert(digest);
            let descriptor = loaded.descriptor().clone();
            let identity = (descriptor.kind, descriptor.id.clone());
            if !identities.insert(identity) {
                let duplicate = NativePluginError::DuplicatePlugin {
                    kind: kind_name(descriptor.kind),
                    id: descriptor.id,
                };
                discovery.diagnostics.push(NativePluginDiagnostic {
                    path: source,
                    message: duplicate.to_string(),
                });
                continue;
            }
            match loaded {
                LoadedFactory::Plugin(factory) => discovery.plugins.plugins.push(factory),
                LoadedFactory::Provider(factory) => discovery.plugins.provider.push(factory),
                #[cfg(feature = "channel-abi")]
                LoadedFactory::Channel(factory) => discovery.plugins.channel.push(factory),
                #[cfg(not(feature = "channel-abi"))]
                LoadedFactory::SkippedChannel(descriptor) => {
                    discovery.plugins.skipped_channels.push(descriptor);
                }
            }
        }
        let _ = prune_stale_artifact_cache(
            &self.options.agent_dir,
            &active_digests,
            DEFAULT_ARTIFACT_CACHE_TTL,
        );
        discovery
    }

    fn load_source(&self, path: PathBuf) -> Result<(LoadedFactory, String), NativePluginError> {
        let path = if path.is_dir() {
            path.join(MANIFEST_FILE_NAME)
        } else {
            path
        };
        let is_manifest = path
            .file_name()
            .is_some_and(|name| name == MANIFEST_FILE_NAME);
        let resolved = if is_manifest {
            resolve_manifest(&path)?
        } else {
            ResolvedPackage {
                artifact: canonicalize(&path)?,
                options: PluginOptionsValue::Object(serde_json::Map::new()),
                expected: None,
            }
        };
        load_library(resolved, &self.options.agent_dir)
    }
}

#[derive(Clone, Default)]
pub struct NativePlugins {
    plugins: Vec<NativePluginFactory>,
    provider: Vec<NativeProviderPluginFactory>,
    #[cfg(feature = "channel-abi")]
    channel: Vec<NativeChannelPluginFactory>,
    #[cfg(not(feature = "channel-abi"))]
    skipped_channels: Vec<NativePluginDescriptor>,
}

pub type LoadedNativePlugins = NativePlugins;

impl NativePlugins {
    pub fn is_empty(&self) -> bool {
        #[cfg(feature = "channel-abi")]
        let channels_empty = self.channel.is_empty();
        #[cfg(not(feature = "channel-abi"))]
        let channels_empty = self.skipped_channels.is_empty();
        self.plugins.is_empty() && self.provider.is_empty() && channels_empty
    }

    pub fn descriptors(&self) -> Vec<NativePluginDescriptor> {
        let base = self
            .plugins
            .iter()
            .map(NativePluginFactory::descriptor)
            .chain(
                self.provider
                    .iter()
                    .map(NativeProviderPluginFactory::descriptor),
            );
        #[cfg(feature = "channel-abi")]
        {
            base.chain(
                self.channel
                    .iter()
                    .map(NativeChannelPluginFactory::descriptor),
            )
            .cloned()
            .collect()
        }
        #[cfg(not(feature = "channel-abi"))]
        {
            base.chain(self.skipped_channels.iter()).cloned().collect()
        }
    }

    /// Registers session/agent and provider plugins onto `builder`.
    ///
    /// Daemon-level [`NativeChannelPluginFactory`] entries are intentionally skipped here so
    /// standalone `pi-cli` and per-session runtimes incur zero channel plugin construction or I/O.
    pub fn apply_runtime(&self, mut builder: PiRuntimeBuilder) -> PiRuntimeBuilder {
        for factory in &self.plugins {
            let factory = factory.clone();
            builder = builder.prepare_plugin_with(move |context| factory.create(context));
        }
        for factory in &self.provider {
            let factory = factory.clone();
            builder = builder.prepare_provider_with(move |context| factory.create(context));
        }
        builder
    }

    /// Registers session/agent and provider plugins onto `builder`, degrading individual
    /// initialization failures into diagnostics instead of aborting runtime construction.
    pub fn apply_runtime_resilient(
        &self,
        mut builder: PiRuntimeBuilder,
        diagnostics: Arc<Mutex<Vec<NativePluginDiagnostic>>>,
    ) -> PiRuntimeBuilder {
        for factory in &self.plugins {
            let factory = factory.clone();
            let diagnostics = Arc::clone(&diagnostics);
            builder = builder.prepare_plugin_with(move |context| match factory.create(context) {
                Ok(plugin) => Ok::<_, NativePluginError>(plugin),
                Err(error) => {
                    diagnostics
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(NativePluginDiagnostic {
                            path: factory.descriptor().artifact.clone(),
                            message: error.to_string(),
                        });
                    Ok(None)
                }
            });
        }
        for factory in &self.provider {
            let factory = factory.clone();
            let diagnostics = Arc::clone(&diagnostics);
            builder = builder.prepare_provider_with(move |context| match factory.create(context) {
                Ok(provider) => Ok::<_, NativePluginError>(provider),
                Err(error) => {
                    diagnostics
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(NativePluginDiagnostic {
                            path: factory.descriptor().artifact.clone(),
                            message: error.to_string(),
                        });
                    Ok(None)
                }
            });
        }
        builder
    }

    pub fn plugin_factories(&self) -> &[NativePluginFactory] {
        &self.plugins
    }

    pub fn provider_factories(&self) -> &[NativeProviderPluginFactory] {
        &self.provider
    }

    #[cfg(feature = "channel-abi")]
    pub fn channel_factories(&self) -> &[NativeChannelPluginFactory] {
        &self.channel
    }
}

pub(super) struct PinnedLibrary {
    _library: ManuallyDrop<Library>,
}

struct FactoryCommon {
    library: Arc<PinnedLibrary>,
    vtable: PluginVTableV1,
    descriptor: NativePluginDescriptor,
    options: PluginOptionsValue,
}

#[derive(Clone)]
pub struct NativePluginFactory {
    common: Arc<FactoryCommon>,
}

impl NativePluginFactory {
    pub fn descriptor(&self) -> &NativePluginDescriptor {
        &self.common.descriptor
    }

    pub fn create(
        &self,
        context: &PrepareContext,
    ) -> Result<Option<Arc<dyn Plugin>>, NativePluginError> {
        let Some(instance) = CAbiInstance::create(
            Arc::clone(&self.common.library),
            self.common.vtable,
            &self.common.descriptor.id,
            context,
            &self.common.options,
        )?
        else {
            return Ok(None);
        };
        let describe: PluginDescribeWire = instance.describe()?;
        Ok(Some(Arc::new(CAbiPluginAdapter::new(instance, describe))))
    }
}

#[derive(Clone)]
pub struct NativeProviderPluginFactory {
    common: Arc<FactoryCommon>,
}

impl NativeProviderPluginFactory {
    pub fn descriptor(&self) -> &NativePluginDescriptor {
        &self.common.descriptor
    }

    pub fn create(
        &self,
        context: &PrepareContext,
    ) -> Result<Option<Arc<dyn ProviderPlugin>>, NativePluginError> {
        let Some(instance) = CAbiInstance::create(
            Arc::clone(&self.common.library),
            self.common.vtable,
            &self.common.descriptor.id,
            context,
            &self.common.options,
        )?
        else {
            return Ok(None);
        };
        let describe: ProviderDescribeWire = instance.describe()?;
        Ok(Some(Arc::new(CAbiProviderPluginAdapter::new(
            instance, describe,
        ))))
    }
}

#[cfg(feature = "channel-abi")]
#[derive(Clone)]
pub struct NativeChannelPluginFactory {
    common: Arc<FactoryCommon>,
}

#[cfg(feature = "channel-abi")]
impl NativeChannelPluginFactory {
    pub fn descriptor(&self) -> &NativePluginDescriptor {
        &self.common.descriptor
    }

    pub fn create(
        &self,
        context: &PrepareContext,
    ) -> Result<Option<Arc<dyn ChannelPlugin>>, NativePluginError> {
        let Some(instance) = CAbiInstance::create(
            Arc::clone(&self.common.library),
            self.common.vtable,
            &self.common.descriptor.id,
            context,
            &self.common.options,
        )?
        else {
            return Ok(None);
        };
        let describe: ChannelDescribeWire = instance.describe()?;
        Ok(Some(Arc::new(CAbiChannelAdapter::new(instance, describe))))
    }
}

enum LoadedFactory {
    Plugin(NativePluginFactory),
    Provider(NativeProviderPluginFactory),
    #[cfg(feature = "channel-abi")]
    Channel(NativeChannelPluginFactory),
    #[cfg(not(feature = "channel-abi"))]
    SkippedChannel(NativePluginDescriptor),
}

impl LoadedFactory {
    fn descriptor(&self) -> &NativePluginDescriptor {
        match self {
            Self::Plugin(factory) => factory.descriptor(),
            Self::Provider(factory) => factory.descriptor(),
            #[cfg(feature = "channel-abi")]
            Self::Channel(factory) => factory.descriptor(),
            #[cfg(not(feature = "channel-abi"))]
            Self::SkippedChannel(descriptor) => descriptor,
        }
    }
}

struct ResolvedPackage {
    artifact: PathBuf,
    options: PluginOptionsValue,
    expected: Option<ExpectedDescriptor>,
}

struct ExpectedDescriptor {
    manifest_path: PathBuf,
    id: String,
    version: String,
    kind: NativePluginKind,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    schema: u32,
    plugin: ManifestPlugin,
    #[serde(default)]
    options: toml::Table,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestPlugin {
    id: String,
    version: String,
    kind: String,
    artifact: PathBuf,
}

fn resolve_manifest(path: &Path) -> Result<ResolvedPackage, NativePluginError> {
    let contents = std::fs::read_to_string(path).map_err(|source| NativePluginError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let manifest: Manifest =
        toml::from_str(&contents).map_err(|error| NativePluginError::ManifestParse {
            path: path.to_path_buf(),
            message: error.to_string(),
        })?;
    if manifest.schema != 1 {
        return Err(NativePluginError::ManifestSchema {
            path: path.to_path_buf(),
            schema: manifest.schema,
        });
    }
    let kind =
        parse_kind(&manifest.plugin.kind).ok_or_else(|| NativePluginError::ManifestParse {
            path: path.to_path_buf(),
            message: format!(
                "unknown plugin kind {}; expected plugin, provider, or channel",
                manifest.plugin.kind
            ),
        })?;
    let package_dir = canonicalize(path.parent().unwrap_or_else(|| Path::new(".")))?;
    if manifest.plugin.artifact.is_absolute() {
        return Err(NativePluginError::InvalidArtifactPath {
            package_dir,
            artifact: manifest.plugin.artifact,
        });
    }
    let artifact = canonicalize(&package_dir.join(&manifest.plugin.artifact))?;
    if !artifact.starts_with(&package_dir) {
        return Err(NativePluginError::InvalidArtifactPath {
            package_dir,
            artifact,
        });
    }
    let options = serde_json::to_value(toml::Value::Table(manifest.options)).map_err(|error| {
        NativePluginError::ManifestParse {
            path: path.to_path_buf(),
            message: format!("options cannot be represented as JSON: {error}"),
        }
    })?;
    Ok(ResolvedPackage {
        artifact,
        options,
        expected: Some(ExpectedDescriptor {
            manifest_path: path.to_path_buf(),
            id: manifest.plugin.id,
            version: manifest.plugin.version,
            kind,
        }),
    })
}

fn load_library(
    package: ResolvedPackage,
    agent_dir: &Path,
) -> Result<(LoadedFactory, String), NativePluginError> {
    let load_path = snapshot_artifact(&package.artifact, agent_dir)?;
    let digest = load_path
        .parent()
        .and_then(|dir| dir.file_name())
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_owned();
    let pinned = pinned_library(&load_path, &package.artifact)?;
    let vtable: PluginVTableV1 = {
        // SAFETY: `PI_PLUGIN_VTABLE_SYMBOL` is the stable C-ABI v1 entry point (`extern "C"`).
        let vtable_fn: Symbol<'_, PluginVTableFnV1> = unsafe {
            pinned
                ._library
                .get(PI_PLUGIN_VTABLE_SYMBOL)
                .map_err(|error| NativePluginError::MissingSymbol {
                    path: package.artifact.clone(),
                    symbol: "pi_plugin_vtable_v1",
                    message: error.to_string(),
                })?
        };
        // SAFETY: The C-ABI vtable getter takes no inputs and returns a static pointer.
        let pointer = unsafe { vtable_fn() };
        if pointer.is_null() {
            return Err(NativePluginError::NullDescriptor {
                path: package.artifact,
            });
        }
        // SAFETY: Read only the 2-field prefix (`struct_size`, `abi_version`) before reading the
        // rest of `PluginVTableV1` so older/smaller or mismatched vtables never read out of bounds.
        let struct_size = unsafe { std::ptr::addr_of!((*pointer).struct_size).read() };
        if struct_size < std::mem::size_of::<usize>() + std::mem::size_of::<u32>() {
            return Err(NativePluginError::InvalidDescriptor {
                path: package.artifact,
                field: "struct_size",
                message: format!("vtable struct_size {struct_size} is truncated"),
            });
        }
        let abi_version = unsafe { std::ptr::addr_of!((*pointer).abi_version).read() };
        verify_abi_version(&package.artifact, abi_version)?;
        if struct_size < pi_plugin_abi::PI_PLUGIN_VTABLE_V1_BASE_SIZE {
            return Err(NativePluginError::InvalidDescriptor {
                path: package.artifact,
                field: "struct_size",
                message: format!(
                    "vtable struct_size {struct_size} is smaller than base v1 size {}",
                    pi_plugin_abi::PI_PLUGIN_VTABLE_V1_BASE_SIZE
                ),
            });
        }
        // SAFETY: `struct_size >= PI_PLUGIN_VTABLE_V1_BASE_SIZE`, so all base fields through
        // `invoke_async` are in-bounds; `invoke_sync` is only read when `struct_size` covers it.
        unsafe {
            PluginVTableV1 {
                struct_size,
                abi_version,
                kind: std::ptr::addr_of!((*pointer).kind).read(),
                id: std::ptr::addr_of!((*pointer).id).read(),
                version: std::ptr::addr_of!((*pointer).version).read(),
                hook_mask: std::ptr::addr_of!((*pointer).hook_mask).read(),
                options_schema: std::ptr::addr_of!((*pointer).options_schema).read(),
                create: std::ptr::addr_of!((*pointer).create).read(),
                destroy: std::ptr::addr_of!((*pointer).destroy).read(),
                describe: std::ptr::addr_of!((*pointer).describe).read(),
                invoke_async: std::ptr::addr_of!((*pointer).invoke_async).read(),
                invoke_sync: if struct_size >= std::mem::size_of::<PluginVTableV1>() {
                    std::ptr::addr_of!((*pointer).invoke_sync).read()
                } else {
                    None
                },
            }
        }
    };

    let kind = NativePluginKind::from_u32(vtable.kind).ok_or_else(|| {
        NativePluginError::InvalidDescriptor {
            path: package.artifact.clone(),
            field: "kind",
            message: vtable.kind.to_string(),
        }
    })?;
    let id = vtable_string(&package.artifact, "id", vtable.id)?;
    validate_plugin_id(&package.artifact, &id)?;
    let version = vtable_string(&package.artifact, "version", vtable.version)?;
    if let Some(expected) = &package.expected {
        verify_manifest(expected, &id, &version, kind)?;
    }

    let descriptor = NativePluginDescriptor {
        id,
        version,
        kind,
        artifact: package.artifact,
    };
    let common = Arc::new(FactoryCommon {
        library: pinned,
        vtable,
        descriptor,
        options: package.options,
    });

    let loaded = match kind {
        NativePluginKind::Plugin => LoadedFactory::Plugin(NativePluginFactory { common }),
        NativePluginKind::Provider => {
            LoadedFactory::Provider(NativeProviderPluginFactory { common })
        }
        #[cfg(feature = "channel-abi")]
        NativePluginKind::Channel => LoadedFactory::Channel(NativeChannelPluginFactory { common }),
        #[cfg(not(feature = "channel-abi"))]
        NativePluginKind::Channel => LoadedFactory::SkippedChannel(common.descriptor.clone()),
    };
    Ok((loaded, digest))
}

fn verify_abi_version(path: &Path, actual: u32) -> Result<(), NativePluginError> {
    if actual == PI_C_ABI_VERSION_V1 {
        Ok(())
    } else {
        Err(NativePluginError::AbiMismatch {
            path: path.to_path_buf(),
            expected: NATIVE_PLUGIN_ABI_VERSION,
            actual,
        })
    }
}

fn snapshot_artifact(artifact: &Path, agent_dir: &Path) -> Result<PathBuf, NativePluginError> {
    let contents = std::fs::read(artifact).map_err(|source| NativePluginError::Io {
        path: artifact.to_path_buf(),
        source,
    })?;
    let mut hasher = Sha256::new();
    hasher.update(&contents);
    let digest = {
        use std::fmt::Write as _;
        let bytes = hasher.finalize();
        let mut hex = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            let _ = write!(hex, "{byte:02x}");
        }
        hex
    };
    let file_name = artifact
        .file_name()
        .ok_or_else(|| NativePluginError::InvalidArtifactPath {
            package_dir: artifact
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf(),
            artifact: artifact.to_path_buf(),
        })?;
    let snapshot_dir = agent_dir.join("cache/plugins/artifacts").join(&digest);
    create_dir_all(&snapshot_dir)?;
    let snapshot = snapshot_dir.join(file_name);
    if snapshot.exists() {
        return Ok(snapshot);
    }

    static NEXT_TEMPORARY: AtomicU64 = AtomicU64::new(0);
    let temporary = snapshot_dir.join(format!(
        ".{}.{}.{}.tmp",
        file_name.to_string_lossy(),
        std::process::id(),
        NEXT_TEMPORARY.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(&temporary, contents).map_err(|source| NativePluginError::Io {
        path: temporary.clone(),
        source,
    })?;
    if let Err(source) = std::fs::rename(&temporary, &snapshot) {
        if snapshot.exists() {
            let _ = std::fs::remove_file(&temporary);
        } else {
            return Err(NativePluginError::Io {
                path: snapshot,
                source,
            });
        }
    }
    Ok(snapshot)
}

fn pinned_library(
    load_path: &Path,
    source_path: &Path,
) -> Result<Arc<PinnedLibrary>, NativePluginError> {
    let libraries = pinned_library_registry();
    let mut libraries = libraries
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(library) = libraries.get(load_path) {
        return Ok(Arc::clone(library));
    }

    // SAFETY: Loading external C-ABI v1 dynamic libraries is the explicit purpose of this loader.
    // The library stays pinned in process memory (`ManuallyDrop<Library>`) while content-hashed
    // snapshot paths allow loading freshly rebuilt versions on `/reload`.
    let library =
        unsafe { Library::new(load_path) }.map_err(|error| NativePluginError::LibraryLoad {
            path: source_path.to_path_buf(),
            message: error.to_string(),
        })?;
    let library = Arc::new(PinnedLibrary {
        _library: ManuallyDrop::new(library),
    });
    libraries.insert(load_path.to_path_buf(), Arc::clone(&library));
    Ok(library)
}

fn vtable_string(
    path: &Path,
    field: &'static str,
    bytes: CSlice,
) -> Result<String, NativePluginError> {
    // SAFETY: Vtable slices point to immutable static UTF-8 bytes inside the pinned library.
    let bytes = unsafe { bytes.as_slice() };
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|error| NativePluginError::InvalidDescriptor {
            path: path.to_path_buf(),
            field,
            message: error.to_string(),
        })
}

fn validate_plugin_id(path: &Path, id: &str) -> Result<(), NativePluginError> {
    if !id.is_empty()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Ok(());
    }
    Err(NativePluginError::InvalidDescriptor {
        path: path.to_path_buf(),
        field: "id",
        message: "expected ASCII letters, digits, '.', '_' or '-'".to_string(),
    })
}

fn verify_manifest(
    expected: &ExpectedDescriptor,
    id: &str,
    version: &str,
    kind: NativePluginKind,
) -> Result<(), NativePluginError> {
    verify_manifest_field(&expected.manifest_path, "id", &expected.id, id)?;
    verify_manifest_field(
        &expected.manifest_path,
        "version",
        &expected.version,
        version,
    )?;
    verify_manifest_field(
        &expected.manifest_path,
        "kind",
        kind_name(expected.kind),
        kind_name(kind),
    )
}

fn verify_manifest_field(
    path: &Path,
    field: &'static str,
    declared: &str,
    actual: &str,
) -> Result<(), NativePluginError> {
    if declared == actual {
        Ok(())
    } else {
        Err(NativePluginError::ManifestMismatch {
            path: path.to_path_buf(),
            field,
            declared: declared.to_string(),
            actual: actual.to_string(),
        })
    }
}

fn parse_kind(kind: &str) -> Option<NativePluginKind> {
    match kind {
        "plugin" => Some(NativePluginKind::Plugin),
        "provider" => Some(NativePluginKind::Provider),
        "channel" => Some(NativePluginKind::Channel),
        _ => None,
    }
}

fn kind_name(kind: NativePluginKind) -> &'static str {
    match kind {
        NativePluginKind::Plugin => "plugin",
        NativePluginKind::Provider => "provider",
        NativePluginKind::Channel => "channel",
    }
}

fn discover_manifests(root: &Path) -> Result<Vec<PathBuf>, NativePluginError> {
    if !root.exists() {
        return Ok(Vec::new());
    }
    let mut manifests = Vec::new();
    discover_manifests_at_depth(root, 0, &mut manifests)?;
    manifests.sort();
    Ok(manifests)
}

fn discover_manifests_at_depth(
    directory: &Path,
    depth: usize,
    manifests: &mut Vec<PathBuf>,
) -> Result<(), NativePluginError> {
    if depth > 2 {
        return Ok(());
    }
    let entries = std::fs::read_dir(directory).map_err(|source| NativePluginError::Io {
        path: directory.to_path_buf(),
        source,
    })?;
    for entry in entries {
        let entry = entry.map_err(|source| NativePluginError::Io {
            path: directory.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        if path.is_dir() {
            if path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with('.'))
            {
                continue;
            }
            discover_manifests_at_depth(&path, depth + 1, manifests)?;
        } else if path
            .file_name()
            .is_some_and(|name| name == MANIFEST_FILE_NAME)
        {
            manifests.push(path);
        }
    }
    Ok(())
}

fn canonicalize(path: &Path) -> Result<PathBuf, NativePluginError> {
    std::fs::canonicalize(path).map_err(|source| NativePluginError::Io {
        path: path.to_path_buf(),
        source,
    })
}

fn create_dir_all(path: &Path) -> Result<(), NativePluginError> {
    std::fs::create_dir_all(path).map_err(|source| NativePluginError::Io {
        path: path.to_path_buf(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_mismatched_c_abi_versions() {
        let path = Path::new("legacy-plugin.dylib");
        for actual in [0, 2, 53] {
            let error = verify_abi_version(path, actual).unwrap_err();
            assert!(matches!(
                error,
                NativePluginError::AbiMismatch {
                    expected: PI_C_ABI_VERSION_V1,
                    actual: rejected,
                    ..
                } if rejected == actual
            ));
        }
        assert!(verify_abi_version(path, PI_C_ABI_VERSION_V1).is_ok());
    }

    #[test]
    fn missing_discovery_root_is_empty() {
        let root = tempfile::tempdir().unwrap();
        let options = NativePluginLoaderOptions::new(root.path(), root.path().join("agent"));
        assert!(
            NativePluginLoader::new(options)
                .discover()
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn manifest_artifact_cannot_escape_package() {
        let root = tempfile::tempdir().unwrap();
        let package = root.path().join("package");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(root.path().join("outside.dylib"), b"not a library").unwrap();
        let manifest = package.join(MANIFEST_FILE_NAME);
        std::fs::write(
            &manifest,
            r#"schema = 1
[plugin]
id = "escape"
version = "0.1.0"
kind = "plugin"
artifact = "../outside.dylib"
"#,
        )
        .unwrap();

        assert!(matches!(
            resolve_manifest(&manifest),
            Err(NativePluginError::InvalidArtifactPath { .. })
        ));
    }

    #[test]
    fn package_manifest_rejects_runtime_plugin_dependencies() {
        let root = tempfile::tempdir().unwrap();
        let package = root.path().join("package");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(package.join("plugin.dylib"), b"fixture").unwrap();
        std::fs::write(
            package.join("pi-plugin.toml"),
            r#"schema = 1
[plugin]
id = "example"
version = "1.0.0"
kind = "plugin"
artifact = "plugin.dylib"

[dependencies]
shared = "^1"
"#,
        )
        .unwrap();

        assert!(matches!(
            resolve_manifest(&package.join("pi-plugin.toml")),
            Err(NativePluginError::ManifestParse { .. })
        ));
    }

    #[test]
    fn discovery_ignores_hidden_transaction_directories() {
        let root = tempfile::tempdir().unwrap();
        for directory in ["installed/0000-live", ".installed-backup/0000-old"] {
            let directory = root.path().join(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join("pi-plugin.toml"), "fixture").unwrap();
        }

        let manifests = discover_manifests(root.path()).unwrap();

        assert_eq!(
            manifests,
            [root.path().join("installed/0000-live/pi-plugin.toml")]
        );
    }

    #[test]
    fn project_plugins_are_not_touched_before_trust() {
        let root = tempfile::tempdir().unwrap();
        let package = root.path().join("project/.pi/plugins/untrusted");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(package.join("plugin.dylib"), b"not a dynamic library").unwrap();
        std::fs::write(
            package.join(MANIFEST_FILE_NAME),
            r#"schema = 1
[plugin]
id = "untrusted"
version = "0.1.0"
kind = "plugin"
artifact = "plugin.dylib"
"#,
        )
        .unwrap();
        let agent_dir = root.path().join("agent");
        let options = NativePluginLoaderOptions::new(root.path().join("project"), &agent_dir);
        assert!(
            NativePluginLoader::new(options)
                .discover()
                .unwrap()
                .is_empty()
        );

        let mut options = NativePluginLoaderOptions::new(root.path().join("project"), &agent_dir);
        options.project_trusted = true;
        assert!(matches!(
            NativePluginLoader::new(options).discover(),
            Err(NativePluginError::LibraryLoad { .. })
        ));
    }

    #[test]
    fn discover_with_diagnostics_isolates_broken_plugins_without_failing() {
        let root = tempfile::tempdir().unwrap();
        let agent_dir = root.path().join("agent");
        let project_dir = root.path().join("project");

        let bad_toml_dir = agent_dir.join("plugins/bad-toml");
        std::fs::create_dir_all(&bad_toml_dir).unwrap();
        let bad_toml_manifest = bad_toml_dir.join(MANIFEST_FILE_NAME);
        std::fs::write(&bad_toml_manifest, "not = [valid toml").unwrap();

        let bad_lib_dir = agent_dir.join("plugins/bad-lib");
        std::fs::create_dir_all(&bad_lib_dir).unwrap();
        let bad_lib_manifest = bad_lib_dir.join(MANIFEST_FILE_NAME);
        std::fs::write(bad_lib_dir.join("plugin.dylib"), b"not a dynamic library").unwrap();
        std::fs::write(
            &bad_lib_manifest,
            r#"schema = 1
[plugin]
id = "bad-lib"
version = "0.1.0"
kind = "plugin"
artifact = "plugin.dylib"
"#,
        )
        .unwrap();

        let proj_bad_dir = project_dir.join(".pi/plugins/untrusted-bad");
        std::fs::create_dir_all(&proj_bad_dir).unwrap();
        let proj_bad_manifest = proj_bad_dir.join(MANIFEST_FILE_NAME);
        std::fs::write(proj_bad_dir.join("plugin.dylib"), b"not a dynamic library").unwrap();
        std::fs::write(
            &proj_bad_manifest,
            r#"schema = 1
[plugin]
id = "untrusted-bad"
version = "0.1.0"
kind = "plugin"
artifact = "plugin.dylib"
"#,
        )
        .unwrap();

        let untrusted =
            NativePluginLoader::new(NativePluginLoaderOptions::new(&project_dir, &agent_dir))
                .discover_with_diagnostics();
        assert!(untrusted.plugins.is_empty());
        assert_eq!(untrusted.diagnostics.len(), 2);
        assert!(
            untrusted
                .diagnostics
                .iter()
                .any(|d| d.path == bad_toml_manifest)
        );
        assert!(
            untrusted
                .diagnostics
                .iter()
                .any(|d| d.path == bad_lib_manifest)
        );

        let mut trusted_opts = NativePluginLoaderOptions::new(&project_dir, &agent_dir);
        trusted_opts.project_trusted = true;
        let trusted = NativePluginLoader::new(trusted_opts).discover_with_diagnostics();
        assert!(trusted.plugins.is_empty());
        assert_eq!(trusted.diagnostics.len(), 3);
        assert!(
            trusted
                .diagnostics
                .iter()
                .any(|d| d.path == proj_bad_manifest)
        );
    }

    #[test]
    fn artifact_snapshots_are_content_addressed() {
        let root = tempfile::tempdir().unwrap();
        let artifact = root.path().join("plugin.dylib");
        let agent_dir = root.path().join("agent");
        std::fs::write(&artifact, b"first build").unwrap();

        let first = snapshot_artifact(&artifact, &agent_dir).unwrap();
        let repeated = snapshot_artifact(&artifact, &agent_dir).unwrap();
        std::fs::write(&artifact, b"second build").unwrap();
        let second = snapshot_artifact(&artifact, &agent_dir).unwrap();

        assert_eq!(first, repeated);
        assert_ne!(first, second);
        assert_eq!(std::fs::read(first).unwrap(), b"first build");
        assert_eq!(std::fs::read(second).unwrap(), b"second build");
    }

    #[cfg(feature = "channel-abi")]
    #[tokio::test]
    async fn loads_native_channel_plugin_for_daemon_while_skipping_it_in_session_runtime() {
        use std::process::Command;
        use std::time::Duration;

        use pi_agent::PiRuntime;
        use pi_channel_sdk::{
            ChannelPluginDriver, ChannelRuntimeContext, InboundEnvelope, InboxAdmitError,
            InboxReceipt, InboxSink, LiveProgressTarget, OutboundDelivery, OutboundLevel,
            RunProgressStage, RunProgressView, ThreadKey,
        };
        use pi_core::AbortHandle;

        #[derive(Default)]
        struct RecordingInbox {
            envelopes: Mutex<Vec<InboundEnvelope>>,
        }

        #[pi_plugin::prelude::async_trait]
        impl InboxSink for RecordingInbox {
            async fn admit(
                &self,
                envelope: InboundEnvelope,
            ) -> Result<InboxReceipt, InboxAdmitError> {
                let mut guard = self.envelopes.lock().unwrap();
                let id = format!("inbox-{}", guard.len() + 1);
                guard.push(envelope);
                Ok(InboxReceipt::accepted(id))
            }
        }

        let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(Path::parent)
            .expect("pi-plugin-manager must live under workspace root");
        let cache_dir = std::env::current_exe()
            .unwrap()
            .parent()
            .and_then(Path::parent)
            .unwrap()
            .join("native-channel-example-cache");
        let status = Command::new(env!("CARGO"))
            .args([
                "build",
                "-p",
                "pi-plugin-manager",
                "--no-default-features",
                "--example",
                "native-channel",
                "--features",
                "channel-abi",
                "--locked",
                "--quiet",
            ])
            .current_dir(workspace_root)
            .arg("--target-dir")
            .arg(&cache_dir)
            .status()
            .expect("spawn cargo build for native-channel example");
        assert!(status.success(), "native-channel example must compile");

        let dylib_name = format!(
            "{}native_channel{}",
            std::env::consts::DLL_PREFIX,
            std::env::consts::DLL_SUFFIX
        );
        let built_dylib = cache_dir.join("debug/examples").join(&dylib_name);
        assert!(built_dylib.is_file());

        let temp = tempfile::tempdir().unwrap();
        let agent_dir = temp.path().join("agent");
        let pkg_dir = agent_dir.join("plugins/fixture-channel/0.1.0");
        std::fs::create_dir_all(&pkg_dir).unwrap();
        std::fs::copy(&built_dylib, pkg_dir.join(&dylib_name)).unwrap();
        std::fs::write(
            pkg_dir.join(MANIFEST_FILE_NAME),
            format!(
                r#"schema = 1
[plugin]
id = "fixture-channel"
version = "{}"
kind = "channel"
artifact = "{}"

[options]
channel_id = "fixture-channel"
greeting = "booted-from-cdylib"
"#,
                env!("CARGO_PKG_VERSION"),
                dylib_name,
            ),
        )
        .unwrap();

        let loaded =
            NativePluginLoader::new(NativePluginLoaderOptions::new(temp.path(), &agent_dir))
                .discover()
                .expect("discover native channel plugin");
        assert_eq!(loaded.channel_factories().len(), 1);
        assert_eq!(loaded.plugin_factories().len(), 0);
        assert_eq!(loaded.provider_factories().len(), 0);
        assert_eq!(loaded.descriptors()[0].kind, NativePluginKind::Channel);

        let session_runtime = loaded
            .apply_runtime(PiRuntime::builder())
            .build()
            .expect("session runtime builds while ignoring channel plugins");
        assert!(
            session_runtime.plugin_driver().plugin_order().is_empty(),
            "apply_runtime must register 0 session plugins for Channel libraries"
        );

        let prepare_ctx = PrepareContext::default();
        let driver = ChannelPluginDriver::prepare(
            &prepare_ctx,
            loaded.channel_factories().iter().map(|factory| {
                let factory = factory.clone();
                move |ctx: &PrepareContext| {
                    factory
                        .create(ctx)
                        .map_err(|err| pi_plugin::PrepareError::initialization(err.to_string()))
                }
            }),
        )
        .expect("daemon driver prepares native channel plugin");
        assert_eq!(driver.channel_ids(), vec!["fixture-channel"]);

        let inbox = Arc::new(RecordingInbox::default());
        let runtime_ctx = ChannelRuntimeContext::new(Arc::clone(&inbox) as Arc<dyn InboxSink>);
        driver.start_all(runtime_ctx).await;

        for _ in 0..50 {
            if !inbox.envelopes.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(inbox.envelopes.lock().unwrap().len(), 1);

        let (_abort, signal) = AbortHandle::new();
        let receipt = driver
            .deliver(
                OutboundDelivery::new(
                    "out-1",
                    ThreadKey::new("fixture-channel", "conv-boot"),
                    OutboundLevel::DirectReply,
                    "reply across cdylib",
                ),
                signal.clone(),
            )
            .await
            .expect("deliver across cdylib succeeds");
        assert_eq!(
            receipt.external_message_id.as_deref(),
            Some("fixture-msg-1")
        );

        driver
            .update_live_progress(
                &LiveProgressTarget {
                    thread: ThreadKey::new("fixture-channel", "conv-boot"),
                    external_message_id: receipt.external_message_id,
                    run_id: "run-1".to_string(),
                },
                &RunProgressView {
                    stage: RunProgressStage::StreamingResponse,
                    ..RunProgressView::default()
                },
                signal.clone(),
            )
            .await
            .expect("live progress across cdylib succeeds");

        let ctx_msgs = driver
            .read_thread_context(&ThreadKey::new("fixture-channel", "conv-boot"), 10, signal)
            .await
            .expect("read_thread_context across cdylib succeeds");
        assert_eq!(ctx_msgs.len(), 1);
        assert_eq!(ctx_msgs[0].text, "reply across cdylib");

        driver.shutdown(Duration::from_secs(1)).await;
    }

    #[test]
    fn prune_stale_artifact_cache_removes_unreferenced_digests_and_keeps_active_ones() {
        let temp = tempfile::tempdir().unwrap();
        let agent_dir = temp.path().join("agent");
        let cache_root = agent_dir.join("cache/plugins/artifacts");
        let active_digest = "a".repeat(64);
        let stale_digest = "b".repeat(64);
        let active_dir = cache_root.join(&active_digest);
        let stale_dir = cache_root.join(&stale_digest);
        std::fs::create_dir_all(&active_dir).unwrap();
        std::fs::create_dir_all(&stale_dir).unwrap();
        std::fs::write(active_dir.join("libactive.so"), b"active").unwrap();
        std::fs::write(stale_dir.join("libstale.so"), b"stale").unwrap();

        let active = HashSet::from([active_digest]);
        let pruned =
            super::prune_stale_artifact_cache(&agent_dir, &active, std::time::Duration::ZERO);
        assert_eq!(pruned, 1);
        assert!(active_dir.exists(), "active digest must remain intact");
        assert!(
            !stale_dir.exists(),
            "stale unreferenced digest directory must be removed"
        );
    }
}
