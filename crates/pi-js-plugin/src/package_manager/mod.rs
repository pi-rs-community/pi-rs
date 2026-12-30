//! Pi-compatible discovery and installation orchestration for JavaScript extensions.

use std::collections::HashSet;
mod discovery;
mod git;
mod npm;
mod source;

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use futures::future::join_all;
use pi_settings::{PackageSource, SettingsContext, SettingsManager, SettingsScope, SettingsValues};
use thiserror::Error;

use discovery::{
    ExtensionMetadata, ResolvedExtension, add_extension, apply_patterns, collect_extension_files,
    collect_package_contents, collect_package_extensions, dedupe_paths, dedupe_prompt_resources,
    dedupe_skill_resources, discover_extensions, expand_resolved_extension,
    is_enabled_by_overrides, is_pattern, sort_and_dedupe,
};
use npm::{installed_npm_matches, installed_npm_version, latest_npm_version};
use source::{
    DeltaBase, NpmSource, ParsedSource, ScopedPackage, SourceScope, absolute_clean,
    canonical_or_original, offline_from_environment, parse_source, posix_path, resolve_path,
};

const CONFIG_DIRECTORY: &str = ".pi";
const IGNORE_FILE_NAMES: [&str; 3] = [".gitignore", ".ignore", ".fdignore"];

/// Everything the package manager needs to resolve one candidate generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveRequest {
    pub cwd: PathBuf,
    pub agent_dir: PathBuf,
    pub project_trusted: bool,
    pub explicit_sources: Vec<String>,
    pub discover_extensions: bool,
    pub offline: bool,
}

/// Scope of a resolved package resource.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedResourceScope {
    Workspace,
    Project,
    User,
    Temporary,
}

/// Origin of a resolved package resource.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedResourceOrigin {
    Package,
    TopLevel,
}

/// One resolved skill file along with its package provenance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSkillResource {
    pub path: PathBuf,
    pub source: String,
    pub scope: ResolvedResourceScope,
    pub origin: ResolvedResourceOrigin,
    pub base_dir: PathBuf,
    pub explicit_cli: bool,
}

/// One resolved prompt template file along with its package provenance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedPromptResource {
    pub path: PathBuf,
    pub source: String,
    pub scope: ResolvedResourceScope,
    pub origin: ResolvedResourceOrigin,
    pub base_dir: PathBuf,
    pub explicit_cli: bool,
}

/// A fully resolved, ordered JavaScript extension load list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolution {
    pub extension_paths: Vec<PathBuf>,
    pub extension_identities: Vec<ResolvedExtensionIdentity>,
    pub skill_paths: Vec<PathBuf>,
    pub skill_resources: Vec<ResolvedSkillResource>,
    pub prompt_paths: Vec<PathBuf>,
    pub prompt_resources: Vec<ResolvedPromptResource>,
    pub theme_paths: Vec<PathBuf>,
}

#[derive(Debug, Clone, Default)]
struct ResolvedPackageResources {
    skills: Vec<ResolvedSkillResource>,
    prompts: Vec<ResolvedPromptResource>,
    themes: Vec<PathBuf>,
}

/// User-facing identity for one or more resolved extension entry points.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ResolvedExtensionIdentity {
    Package(String),
    Path(PathBuf),
}

/// Settings scope used by JavaScript package management commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PackageScope {
    User,
    Project,
}

/// One package-management request. Keeping this dispatcher in the package
/// manager prevents CLI frontends from reimplementing source and settings policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManageOperation {
    Install { source: String, scope: PackageScope },
    Remove { source: String, scope: PackageScope },
    Update { source: Option<String> },
    List,
}

/// A configured package as rendered by `pi list`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfiguredPackage {
    pub source: String,
    pub scope: PackageScope,
    pub filtered: bool,
    pub installed_path: Option<PathBuf>,
}

/// Result of a package-management request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManageResult {
    Installed {
        source: String,
        scope: PackageScope,
    },
    Removed {
        source: String,
        scope: PackageScope,
        configured: bool,
    },
    Updated {
        sources: Vec<String>,
    },
    Listed {
        packages: Vec<ConfiguredPackage>,
    },
}

#[derive(Debug, Error)]
pub enum PackageManagerError {
    #[error("JavaScript extension does not exist: {0}")]
    MissingExplicitSource(PathBuf),
    #[error("refusing to use path outside package install root: {0}")]
    UnsafeManagedPath(PathBuf),
    #[error("cannot prepare package directory {path}: {source}")]
    PrepareDirectory {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("cannot run package command {command}: {source}")]
    SpawnCommand {
        command: String,
        #[source]
        source: std::io::Error,
    },
    #[error("package command failed ({command}): {message}")]
    CommandFailed { command: String, message: String },
    #[error("invalid npmCommand: first array entry must be non-empty")]
    InvalidNpmCommand,
    #[error("project is not trusted; refusing to manage project packages")]
    ProjectNotTrusted,
    #[error("path does not exist: {0}")]
    MissingLocalSource(PathBuf),
    #[error(transparent)]
    Settings(#[from] pi_settings::SettingsError),
    #[error("cannot write settings {path}: {source}")]
    WriteSettings {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("No matching package found for {0}")]
    NoMatchingPackage(String),
    #[error("cannot determine an update target for git package {0}")]
    MissingGitUpdateTarget(PathBuf),
}

/// Deep module that owns Pi's JavaScript extension discovery and package policy.
pub struct PackageManager {
    cwd: PathBuf,
    agent_dir: PathBuf,
    project_trusted: bool,
    explicit_sources: Vec<String>,
    discover_extensions: bool,
    offline: bool,
    settings_manager: SettingsManager,
    settings_context: SettingsContext,
    user_settings: SettingsValues,
    project_settings: SettingsValues,
    workspace_settings: SettingsValues,
}

impl PackageManager {
    pub fn new(request: ResolveRequest) -> Self {
        let settings_manager = SettingsManager::new(&request.agent_dir);
        Self::with_settings(request, settings_manager)
    }

    /// Uses a product-owned settings manager so discovery and management
    /// commands share its trust, recovery, and persistence behavior.
    pub fn with_settings(request: ResolveRequest, settings_manager: SettingsManager) -> Self {
        let settings_context = SettingsContext::new(&request.cwd, request.project_trusted);
        Self::with_settings_context(request, settings_manager, settings_context)
    }

    /// Uses an explicit [`SettingsContext`] (including any active workspace-preset overlay).
    pub fn with_settings_context(
        request: ResolveRequest,
        settings_manager: SettingsManager,
        mut settings_context: SettingsContext,
    ) -> Self {
        let cwd = absolute_clean(&request.cwd, None);
        let agent_dir = absolute_clean(&request.agent_dir, Some(&cwd));
        settings_context.cwd = cwd.clone();
        settings_context.project_trusted = request.project_trusted;
        let settings = settings_manager.load(&settings_context);
        Self {
            cwd,
            agent_dir,
            project_trusted: request.project_trusted,
            explicit_sources: request.explicit_sources,
            discover_extensions: request.discover_extensions,
            offline: request.offline || offline_from_environment(),
            settings_manager,
            settings_context,
            user_settings: settings.global().clone(),
            project_settings: settings.project().clone(),
            workspace_settings: settings.workspace().clone(),
        }
    }

    /// Runs a Pi-compatible JavaScript package-management operation.
    pub async fn manage(
        &mut self,
        operation: ManageOperation,
    ) -> Result<ManageResult, PackageManagerError> {
        match operation {
            ManageOperation::Install { source, scope } => {
                self.ensure_management_scope(scope)?;
                self.install_source(&source, scope.into()).await?;
                self.add_source_to_settings(&source, scope)?;
                Ok(ManageResult::Installed { source, scope })
            }
            ManageOperation::Remove { source, scope } => {
                self.ensure_management_scope(scope)?;
                self.remove_source(&source, scope.into()).await?;
                let configured = self.remove_source_from_settings(&source, scope)?;
                Ok(ManageResult::Removed {
                    source,
                    scope,
                    configured,
                })
            }
            ManageOperation::Update { source } => {
                let sources = self.update_sources(source.as_deref()).await?;
                Ok(ManageResult::Updated { sources })
            }
            ManageOperation::List => Ok(ManageResult::Listed {
                packages: self.list_configured_packages().await,
            }),
        }
    }

    /// Reads skill resources from already installed configured packages only.
    /// Settings browsing must not install packages or execute lifecycle scripts.
    pub fn installed_skill_paths(&self) -> Vec<PathBuf> {
        self.installed_skill_resources()
            .into_iter()
            .map(|entry| entry.path)
            .collect()
    }

    /// Reads skill resources with package provenance from already installed configured packages only.
    pub fn installed_skill_resources(&self) -> Vec<ResolvedSkillResource> {
        let sources = self.configured_packages();
        let mut resources = ResolvedPackageResources::default();
        let mut extensions = Vec::new();
        for entry in &sources {
            let base = self.find_delta_base(entry, &sources);
            let (source, scope) = base
                .as_ref()
                .map_or((entry.package.source(), entry.scope), |base| {
                    (base.source.as_str(), base.scope)
                });
            if let Some(path) = self.installed_path(source, scope) {
                collect_package_contents(
                    &path,
                    &mut extensions,
                    &mut resources,
                    entry.package.filter(),
                    ExtensionMetadata::package(entry.package.source(), entry.scope),
                );
            }
        }
        dedupe_skill_resources(resources.skills)
    }

    /// Resolves explicit CLI sources first, then all configured sources in Pi precedence.
    pub async fn resolve(&self) -> Result<Resolution, PackageManagerError> {
        let (explicit, mut explicit_resources) =
            self.resolve_explicit(&self.explicit_sources).await?;
        let (configured, configured_resources) = self.resolve_configured().await?;

        let mut seen_paths = HashSet::new();
        let extensions: Vec<_> = explicit
            .into_iter()
            .chain(configured)
            .filter(|entry| seen_paths.insert(canonical_or_original(&entry.path)))
            .collect();
        let mut seen_identities = HashSet::new();
        let extension_identities = extensions
            .iter()
            .map(ResolvedExtension::identity)
            .filter(|identity| seen_identities.insert(identity.clone()))
            .collect();
        let extension_paths = extensions.into_iter().map(|entry| entry.path).collect();
        for skill in &mut explicit_resources.skills {
            skill.explicit_cli = true;
        }
        for prompt in &mut explicit_resources.prompts {
            prompt.explicit_cli = true;
        }
        explicit_resources
            .skills
            .extend(configured_resources.skills);
        explicit_resources
            .prompts
            .extend(configured_resources.prompts);
        explicit_resources
            .themes
            .extend(configured_resources.themes);
        let skill_resources = dedupe_skill_resources(explicit_resources.skills);
        let skill_paths = skill_resources
            .iter()
            .map(|entry| entry.path.clone())
            .collect();
        let prompt_resources = dedupe_prompt_resources(explicit_resources.prompts);
        let prompt_paths = prompt_resources
            .iter()
            .map(|entry| entry.path.clone())
            .collect();
        Ok(Resolution {
            extension_paths,
            extension_identities,
            skill_paths,
            skill_resources,
            prompt_paths,
            prompt_resources,
            theme_paths: dedupe_paths(explicit_resources.themes),
        })
    }

    /// Returns whether this request can require a JavaScript runtime.
    ///
    /// This is a side-effect-free startup probe for native-only adapters. It
    /// applies trust, discovery, automatic-entry, package override, and
    /// `--no-extensions` policy without installing or updating packages.
    /// Configured npm/git packages that are not installed are treated
    /// conservatively as requiring the host because their manifests cannot be
    /// inspected until the normal Node-hosted resolution transaction.
    pub fn requires_javascript_host(&self) -> bool {
        if !self.explicit_sources.is_empty() {
            return true;
        }
        if !self.discover_extensions {
            return false;
        }
        self.configured_packages_require_javascript_host()
            || self.configured_local_entries_require_javascript_host()
    }

    fn configured_packages_require_javascript_host(&self) -> bool {
        let packages = self.configured_packages();
        let mut extensions = Vec::new();
        let mut unresolved_package = false;
        for entry in &packages {
            let shadowed_by_higher_delta = packages.iter().any(|candidate| {
                candidate.scope.outweighs(entry.scope)
                    && candidate.package.is_autoload_delta()
                    && self.package_identity(candidate.package.source(), candidate.scope)
                        == self.package_identity(entry.package.source(), entry.scope)
            });
            if shadowed_by_higher_delta || !entry.package.may_enable_extensions() {
                continue;
            }

            let source = entry.package.source();
            let filter = entry.package.filter();
            let delta_base = self.find_delta_base(entry, &packages);
            let (resolved_source, resolved_scope) =
                delta_base.as_ref().map_or((source, entry.scope), |base| {
                    (base.source.as_str(), base.scope)
                });
            let metadata = ExtensionMetadata::package(source, entry.scope);
            match parse_source(resolved_source) {
                ParsedSource::Local(local) => {
                    let path = resolve_path(&local.path, &self.base_directory(resolved_scope));
                    let Ok(metadata_fs) = fs::metadata(&path) else {
                        continue;
                    };
                    let add_directly = metadata_fs.is_file()
                        || (metadata_fs.is_dir()
                            && !collect_package_extensions(
                                &path,
                                &mut extensions,
                                filter,
                                metadata.clone(),
                            ));
                    if add_directly {
                        add_extension(&mut extensions, path, metadata, true);
                    }
                }
                ParsedSource::Npm(npm) => {
                    let Ok(root) = self.npm_install_root(resolved_scope) else {
                        unresolved_package = true;
                        continue;
                    };
                    let installed = root.join("node_modules").join(&npm.name);
                    if installed_npm_matches(&npm, &installed) {
                        collect_package_extensions(&installed, &mut extensions, filter, metadata);
                    } else if !self.offline {
                        unresolved_package = true;
                    }
                }
                ParsedSource::Git(git) => match self.git_install_path(&git, resolved_scope) {
                    Ok(installed) if installed.exists() => {
                        collect_package_extensions(&installed, &mut extensions, filter, metadata);
                    }
                    Ok(_) if !self.offline => unresolved_package = true,
                    Ok(_) => {}
                    Err(_) => unresolved_package = true,
                },
            }
        }
        unresolved_package
            || sort_and_dedupe(extensions)
                .into_iter()
                .filter(|entry| entry.enabled)
                .flat_map(expand_resolved_extension)
                .next()
                .is_some()
    }

    fn configured_packages(&self) -> Vec<ScopedPackage> {
        let mut packages = Vec::new();
        packages.extend(
            self.workspace_settings
                .packages
                .iter()
                .cloned()
                .map(|package| ScopedPackage::new(package, SourceScope::Workspace)),
        );
        if self.project_trusted {
            packages.extend(
                self.project_settings
                    .packages
                    .iter()
                    .cloned()
                    .map(|package| ScopedPackage::new(package, SourceScope::Project)),
            );
        }
        packages.extend(
            self.user_settings
                .packages
                .iter()
                .cloned()
                .map(|package| ScopedPackage::new(package, SourceScope::User)),
        );
        self.dedupe_packages(packages)
    }

    fn configured_local_entries_require_javascript_host(&self) -> bool {
        let mut extensions = Vec::new();
        self.resolve_local_entries(
            &self.workspace_settings.extensions,
            &mut extensions,
            SourceScope::Workspace,
            &self.cwd,
        );
        if self.project_trusted {
            self.resolve_local_entries(
                &self.project_settings.extensions,
                &mut extensions,
                SourceScope::Project,
                &self.cwd.join(CONFIG_DIRECTORY),
            );
        }
        self.resolve_local_entries(
            &self.user_settings.extensions,
            &mut extensions,
            SourceScope::User,
            &self.agent_dir,
        );
        if self.project_trusted {
            self.add_automatic_entries(
                &self.cwd.join(CONFIG_DIRECTORY).join("extensions"),
                &self.project_settings.extensions,
                &mut extensions,
                SourceScope::Project,
                &self.cwd.join(CONFIG_DIRECTORY),
            );
        }
        self.add_automatic_entries(
            &self.agent_dir.join("extensions"),
            &self.user_settings.extensions,
            &mut extensions,
            SourceScope::User,
            &self.agent_dir,
        );
        sort_and_dedupe(extensions)
            .into_iter()
            .any(|entry| entry.enabled)
    }

    fn ensure_management_scope(&self, scope: PackageScope) -> Result<(), PackageManagerError> {
        if scope == PackageScope::Project && !self.project_trusted {
            return Err(PackageManagerError::ProjectNotTrusted);
        }
        Ok(())
    }

    async fn install_source(
        &self,
        source: &str,
        scope: SourceScope,
    ) -> Result<(), PackageManagerError> {
        match parse_source(source) {
            ParsedSource::Npm(source) => self.install_npm(&source, scope).await,
            ParsedSource::Git(source) => {
                let target = self.git_install_path(&source, scope)?;
                if target.exists() {
                    self.update_git(&source, scope).await
                } else {
                    self.install_git(&source, scope).await
                }
            }
            ParsedSource::Local(source) => {
                let path = resolve_path(&source.path, &self.cwd);
                if path.exists() {
                    Ok(())
                } else {
                    Err(PackageManagerError::MissingLocalSource(path))
                }
            }
        }
    }

    async fn remove_source(
        &self,
        source: &str,
        scope: SourceScope,
    ) -> Result<(), PackageManagerError> {
        match parse_source(source) {
            ParsedSource::Npm(source) => self.uninstall_npm(&source, scope).await,
            ParsedSource::Git(source) => self.remove_git(&source, scope),
            ParsedSource::Local(_) => Ok(()),
        }
    }

    fn add_source_to_settings(
        &mut self,
        source: &str,
        scope: PackageScope,
    ) -> Result<bool, PackageManagerError> {
        let resolved_scope = scope.into();
        let normalized = self.normalize_source_for_settings(source, resolved_scope);
        let identity = self.package_identity(source, SourceScope::Temporary);
        let mut packages = self.settings_for_scope(resolved_scope).packages.clone();
        if let Some(index) = packages.iter().position(|existing| {
            self.package_identity(existing.source(), resolved_scope) == identity
        }) {
            if packages[index].source() == normalized {
                return Ok(false);
            }
            packages[index].set_source(normalized);
        } else {
            packages.push(PackageSource::String(normalized));
        }
        self.replace_packages(resolved_scope, packages)?;
        Ok(true)
    }

    fn remove_source_from_settings(
        &mut self,
        source: &str,
        scope: PackageScope,
    ) -> Result<bool, PackageManagerError> {
        let resolved_scope = scope.into();
        let identity = self.package_identity(source, SourceScope::Temporary);
        let packages = self.settings_for_scope(resolved_scope).packages.clone();
        let next: Vec<_> = packages
            .iter()
            .filter(|existing| self.package_identity(existing.source(), resolved_scope) != identity)
            .cloned()
            .collect();
        if next.len() == packages.len() {
            return Ok(false);
        }
        self.replace_packages(resolved_scope, next)?;
        Ok(true)
    }

    fn normalize_source_for_settings(&self, source: &str, scope: SourceScope) -> String {
        let ParsedSource::Local(local) = parse_source(source) else {
            return source.to_string();
        };
        let resolved = resolve_path(&local.path, &self.cwd);
        pathdiff::diff_paths(&resolved, self.base_directory(scope)).map_or_else(
            || posix_path(&resolved),
            |relative| {
                if relative.as_os_str().is_empty() {
                    ".".to_string()
                } else {
                    posix_path(&relative)
                }
            },
        )
    }

    async fn list_configured_packages(&self) -> Vec<ConfiguredPackage> {
        let mut packages = Vec::new();
        self.append_configured_packages(&mut packages, SourceScope::User)
            .await;
        if self.project_trusted {
            self.append_configured_packages(&mut packages, SourceScope::Project)
                .await;
        }
        packages
    }

    async fn append_configured_packages(
        &self,
        output: &mut Vec<ConfiguredPackage>,
        scope: SourceScope,
    ) {
        for package in &self.settings_for_scope(scope).packages {
            let source = package.source();
            output.push(ConfiguredPackage {
                source: source.to_string(),
                scope: scope.into(),
                filtered: package.filter().is_some(),
                installed_path: self.installed_path_async(source, scope).await,
            });
        }
    }

    fn installed_path(&self, source: &str, scope: SourceScope) -> Option<PathBuf> {
        let path = match parse_source(source) {
            ParsedSource::Npm(source) => self.npm_install_path_cached(&source, scope),
            ParsedSource::Git(source) => self.git_install_path(&source, scope).ok()?,
            ParsedSource::Local(source) => resolve_path(&source.path, &self.base_directory(scope)),
        };
        path.exists().then_some(path)
    }

    async fn installed_path_async(&self, source: &str, scope: SourceScope) -> Option<PathBuf> {
        let path = match parse_source(source) {
            ParsedSource::Npm(source) => self.npm_install_path_async(&source, scope).await,
            ParsedSource::Git(source) => self.git_install_path(&source, scope).ok()?,
            ParsedSource::Local(source) => resolve_path(&source.path, &self.base_directory(scope)),
        };
        path.exists().then_some(path)
    }

    async fn update_sources(
        &self,
        requested: Option<&str>,
    ) -> Result<Vec<String>, PackageManagerError> {
        let identity =
            requested.map(|source| self.package_identity(source, SourceScope::Temporary));
        let mut matched = Vec::new();
        for scope in [SourceScope::User, SourceScope::Project] {
            if scope == SourceScope::Project && !self.project_trusted {
                continue;
            }
            for package in &self.settings_for_scope(scope).packages {
                if identity.as_ref().is_some_and(|identity| {
                    self.package_identity(package.source(), scope) != *identity
                }) {
                    continue;
                }
                matched.push((package.source().to_string(), scope));
            }
        }
        if let Some(source) = requested
            && matched.is_empty()
        {
            return Err(PackageManagerError::NoMatchingPackage(
                self.no_matching_package_source(source),
            ));
        }
        if self.offline {
            return Ok(matched.into_iter().map(|(source, _)| source).collect());
        }

        let mut npm = Vec::new();
        let mut git = Vec::new();
        for (source, scope) in &matched {
            match parse_source(source) {
                ParsedSource::Npm(parsed) if !parsed.pinned => npm.push((parsed, *scope)),
                ParsedSource::Git(parsed) => git.push((parsed, *scope)),
                ParsedSource::Npm(_) | ParsedSource::Local(_) => {}
            }
        }
        let checks = join_all(npm.into_iter().map(|(source, scope)| async move {
            let should_update = self.should_update_npm(&source, scope).await;
            (source, scope, should_update)
        }))
        .await;
        let mut user_npm = Vec::new();
        let mut project_npm = Vec::new();
        for (source, scope, should_update) in checks {
            if !should_update {
                continue;
            }
            if scope == SourceScope::User {
                user_npm.push(source);
            } else {
                project_npm.push(source);
            }
        }
        let npm_updates = async {
            let user = async {
                if user_npm.is_empty() {
                    Ok(())
                } else {
                    self.update_npm_batch(&user_npm, SourceScope::User).await
                }
            };
            let project = async {
                if project_npm.is_empty() {
                    Ok(())
                } else {
                    self.update_npm_batch(&project_npm, SourceScope::Project)
                        .await
                }
            };
            let (user, project) = futures::join!(user, project);
            user?;
            project
        };
        let git_updates = async {
            let results = join_all(
                git.iter()
                    .map(|(source, scope)| self.update_git(source, *scope)),
            )
            .await;
            for result in results {
                result?;
            }
            Ok::<(), PackageManagerError>(())
        };
        let (npm_result, git_result) = futures::join!(npm_updates, git_updates);
        npm_result?;
        git_result?;
        Ok(matched.into_iter().map(|(source, _)| source).collect())
    }

    fn no_matching_package_source(&self, requested: &str) -> String {
        let requested = requested.trim();
        for scope in [SourceScope::User, SourceScope::Project] {
            if scope == SourceScope::Project && !self.project_trusted {
                continue;
            }
            for package in &self.settings_for_scope(scope).packages {
                let configured = package.source();
                let suggested = match parse_source(configured) {
                    ParsedSource::Npm(source) => {
                        requested == source.name || requested == source.spec
                    }
                    ParsedSource::Git(source) => {
                        let shorthand = format!("{}/{}", source.host, source.path);
                        requested == shorthand
                            || source.reference.as_ref().is_some_and(|reference| {
                                requested == format!("{shorthand}@{reference}")
                            })
                    }
                    ParsedSource::Local(_) => false,
                };
                if suggested {
                    return format!("{requested}. Did you mean {configured}?");
                }
            }
        }
        requested.to_string()
    }

    async fn should_update_npm(&self, source: &NpmSource, scope: SourceScope) -> bool {
        let Ok(root) = self.npm_install_root(scope) else {
            return true;
        };
        let installed = root.join("node_modules").join(&source.name);
        let Some(installed_version) = installed_npm_version(&installed) else {
            return true;
        };
        let lookup = if source.version.is_some() {
            &source.spec
        } else {
            &source.name
        };
        let arguments = vec![
            "view".to_string(),
            lookup.to_string(),
            "version".to_string(),
            "--json".to_string(),
        ];
        let Ok(Ok(output)) = tokio::time::timeout(
            Duration::from_secs(10),
            self.run_npm_capture(&arguments, Some(&self.cwd)),
        )
        .await
        else {
            return true;
        };
        latest_npm_version(&output).is_none_or(|target| target > installed_version)
    }

    async fn update_npm_batch(
        &self,
        sources: &[NpmSource],
        scope: SourceScope,
    ) -> Result<(), PackageManagerError> {
        let specs: Vec<_> = sources
            .iter()
            .map(|source| {
                source.version.as_ref().map_or_else(
                    || format!("{}@latest", source.name),
                    |_| source.spec.clone(),
                )
            })
            .collect();
        self.install_npm_specs(&specs, scope).await
    }

    fn settings_for_scope(&self, scope: SourceScope) -> &SettingsValues {
        match scope {
            SourceScope::Workspace => &self.workspace_settings,
            SourceScope::User | SourceScope::Temporary => &self.user_settings,
            SourceScope::Project => &self.project_settings,
        }
    }

    fn replace_packages(
        &mut self,
        scope: SourceScope,
        packages: Vec<PackageSource>,
    ) -> Result<(), PackageManagerError> {
        if scope == SourceScope::Project && !self.project_trusted {
            return Err(PackageManagerError::ProjectNotTrusted);
        }
        let settings_scope = match scope {
            SourceScope::Workspace | SourceScope::User | SourceScope::Temporary => {
                SettingsScope::Global
            }
            SourceScope::Project => SettingsScope::Project,
        };
        let settings = self.settings_manager.replace_packages(
            &self.settings_context,
            settings_scope,
            &packages,
        )?;
        self.user_settings = settings.global().clone();
        self.project_settings = settings.project().clone();
        self.workspace_settings = settings.workspace().clone();
        Ok(())
    }

    async fn resolve_configured(
        &self,
    ) -> Result<(Vec<ResolvedExtension>, ResolvedPackageResources), PackageManagerError> {
        let mut extensions = Vec::new();
        let mut resources = ResolvedPackageResources::default();
        let packages = self.configured_packages();
        self.resolve_package_sources(&packages, &mut extensions, &mut resources, false)
            .await?;

        if self.discover_extensions {
            self.resolve_local_entries(
                &self.workspace_settings.extensions,
                &mut extensions,
                SourceScope::Workspace,
                &self.cwd,
            );
        }
        if self.discover_extensions && self.project_trusted {
            self.resolve_local_entries(
                &self.project_settings.extensions,
                &mut extensions,
                SourceScope::Project,
                &self.cwd.join(CONFIG_DIRECTORY),
            );
        }
        if self.discover_extensions {
            self.resolve_local_entries(
                &self.user_settings.extensions,
                &mut extensions,
                SourceScope::User,
                &self.agent_dir,
            );
        }
        if self.discover_extensions && self.project_trusted {
            self.add_automatic_entries(
                &self.cwd.join(CONFIG_DIRECTORY).join("extensions"),
                &self.project_settings.extensions,
                &mut extensions,
                SourceScope::Project,
                &self.cwd.join(CONFIG_DIRECTORY),
            );
        }
        if self.discover_extensions {
            self.add_automatic_entries(
                &self.agent_dir.join("extensions"),
                &self.user_settings.extensions,
                &mut extensions,
                SourceScope::User,
                &self.agent_dir,
            );
        }

        let extensions = if self.discover_extensions {
            sort_and_dedupe(extensions)
                .into_iter()
                .filter(|entry| entry.enabled)
                .flat_map(expand_resolved_extension)
                .collect()
        } else {
            Vec::new()
        };
        Ok((extensions, resources))
    }

    async fn resolve_explicit(
        &self,
        sources: &[String],
    ) -> Result<(Vec<ResolvedExtension>, ResolvedPackageResources), PackageManagerError> {
        let packages: Vec<_> = sources
            .iter()
            .cloned()
            .map(PackageSource::String)
            .map(|package| ScopedPackage::new(package, SourceScope::Temporary))
            .collect();
        let mut extensions = Vec::new();
        let mut resources = ResolvedPackageResources::default();
        self.resolve_package_sources(&packages, &mut extensions, &mut resources, true)
            .await?;
        Ok((
            sort_and_dedupe(extensions)
                .into_iter()
                .filter(|entry| entry.enabled)
                .flat_map(expand_resolved_extension)
                .collect(),
            resources,
        ))
    }

    fn resolve_local_entries(
        &self,
        entries: &[String],
        extensions: &mut Vec<ResolvedExtension>,
        scope: SourceScope,
        base_directory: &Path,
    ) {
        let plain: Vec<_> = entries.iter().filter(|entry| !is_pattern(entry)).collect();
        let patterns: Vec<_> = entries
            .iter()
            .filter(|entry| is_pattern(entry))
            .cloned()
            .collect();
        let paths: Vec<_> = plain
            .into_iter()
            .map(|entry| resolve_path(entry, base_directory))
            .collect();
        let files = collect_extension_files(&paths);
        let enabled = apply_patterns(&files, &patterns, base_directory);
        let metadata = ExtensionMetadata::top_level("local", scope);
        for path in files {
            add_extension(
                extensions,
                path.clone(),
                metadata.clone(),
                enabled.contains(&path),
            );
        }
    }

    fn add_automatic_entries(
        &self,
        directory: &Path,
        overrides: &[String],
        extensions: &mut Vec<ResolvedExtension>,
        scope: SourceScope,
        base_directory: &Path,
    ) {
        let metadata = ExtensionMetadata::top_level("auto", scope);
        for path in discover_extensions(directory) {
            let enabled = is_enabled_by_overrides(&path, overrides, base_directory);
            add_extension(extensions, path, metadata.clone(), enabled);
        }
    }

    fn dedupe_packages(&self, packages: Vec<ScopedPackage>) -> Vec<ScopedPackage> {
        let mut result: Vec<ScopedPackage> = Vec::new();
        let mut identities: Vec<String> = Vec::new();
        for entry in packages {
            let identity = self.package_identity(entry.package.source(), entry.scope);
            if let Some(index) = identities.iter().position(|seen| seen == &identity) {
                let existing = &result[index];
                if existing.scope.outweighs(entry.scope) && existing.package.is_autoload_delta() {
                    result.push(entry);
                } else if existing.scope == entry.scope || entry.scope.outweighs(existing.scope) {
                    result[index] = entry;
                }
            } else {
                identities.push(identity);
                result.push(entry);
            }
        }
        result
    }

    async fn resolve_package_sources(
        &self,
        sources: &[ScopedPackage],
        extensions: &mut Vec<ResolvedExtension>,
        resources: &mut ResolvedPackageResources,
        explicit: bool,
    ) -> Result<(), PackageManagerError> {
        for entry in sources {
            let source = entry.package.source();
            let filter = entry.package.filter();
            let delta_base = self.find_delta_base(entry, sources);
            let (resolved_source, resolved_scope) =
                delta_base.as_ref().map_or((source, entry.scope), |base| {
                    (base.source.as_str(), base.scope)
                });
            let parsed = parse_source(resolved_source);
            let metadata = ExtensionMetadata::package(source, entry.scope);

            match parsed {
                ParsedSource::Local(local) => {
                    let path = resolve_path(&local.path, &self.base_directory(resolved_scope));
                    if !path.exists() {
                        if explicit {
                            return Err(PackageManagerError::MissingExplicitSource(path));
                        }
                        continue;
                    }
                    let Ok(metadata_fs) = fs::metadata(&path) else {
                        continue;
                    };
                    let add_directly = metadata_fs.is_file()
                        || (metadata_fs.is_dir()
                            && !collect_package_contents(
                                &path,
                                extensions,
                                resources,
                                filter,
                                metadata.clone(),
                            ));
                    if add_directly {
                        add_extension(extensions, path, metadata, true);
                    }
                }
                ParsedSource::Npm(npm) => {
                    let mut installed = self.npm_install_path_async(&npm, resolved_scope).await;
                    if !installed_npm_matches(&npm, &installed) {
                        if self.offline {
                            continue;
                        }
                        self.install_npm(&npm, resolved_scope).await?;
                        installed = self.npm_install_path_async(&npm, resolved_scope).await;
                    }
                    collect_package_contents(&installed, extensions, resources, filter, metadata);
                }
                ParsedSource::Git(git) => {
                    let installed = self.git_install_path(&git, resolved_scope)?;
                    if !installed.exists() {
                        if self.offline {
                            continue;
                        }
                        self.install_git(&git, resolved_scope).await?;
                    } else if resolved_scope == SourceScope::Temporary
                        && !git.pinned
                        && !self.offline
                    {
                        self.refresh_temporary_git(&installed).await;
                    }
                    collect_package_contents(&installed, extensions, resources, filter, metadata);
                }
            }
        }
        Ok(())
    }

    fn find_delta_base(
        &self,
        entry: &ScopedPackage,
        sources: &[ScopedPackage],
    ) -> Option<DeltaBase> {
        if !matches!(entry.scope, SourceScope::Workspace | SourceScope::Project)
            || !entry.package.is_autoload_delta()
        {
            return None;
        }
        let identity = self.package_identity(entry.package.source(), entry.scope);
        sources
            .iter()
            .find(|candidate| {
                entry.scope.outweighs(candidate.scope)
                    && !candidate.package.is_autoload_delta()
                    && self.package_identity(candidate.package.source(), candidate.scope)
                        == identity
            })
            .map(|candidate| DeltaBase {
                source: candidate.package.source().to_string(),
                scope: candidate.scope,
            })
    }

    fn package_identity(&self, source: &str, scope: SourceScope) -> String {
        match parse_source(source) {
            ParsedSource::Npm(npm) => format!("npm:{}", npm.name),
            ParsedSource::Git(git) => format!("git:{}/{}", git.host, git.path),
            ParsedSource::Local(local) => format!(
                "local:{}",
                resolve_path(&local.path, &self.base_directory(scope)).display()
            ),
        }
    }

    fn base_directory(&self, scope: SourceScope) -> PathBuf {
        match scope {
            SourceScope::Workspace => self.cwd.clone(),
            SourceScope::Project => self.cwd.join(CONFIG_DIRECTORY),
            SourceScope::User => self.agent_dir.clone(),
            SourceScope::Temporary => self.cwd.clone(),
        }
    }
}

#[cfg(test)]
mod path_tests {
    use super::source::normalize_windows_shell_path;

    #[test]
    fn installed_skill_paths_use_package_filters_without_installing_missing_sources() {
        let dir = tempfile::tempdir().unwrap();
        let agent = dir.path().join("agent");
        let package = dir.path().join("package");
        std::fs::create_dir_all(&agent).unwrap();
        std::fs::create_dir_all(package.join("skills/example")).unwrap();
        std::fs::write(
            package.join("package.json"),
            r#"{"pi":{"skills":["skills"]}}"#,
        )
        .unwrap();
        std::fs::write(
            package.join("skills/example/SKILL.md"),
            "---\nname: example\ndescription: Example\n---",
        )
        .unwrap();
        std::fs::write(agent.join("settings.json"), serde_json::json!({"packages":[package.to_string_lossy(),"npm:nonexistent-offline-skill-fixture"]}).to_string()).unwrap();
        let manager = super::PackageManager::new(super::ResolveRequest {
            cwd: dir.path().into(),
            agent_dir: agent.clone(),
            project_trusted: false,
            explicit_sources: Vec::new(),
            discover_extensions: false,
            offline: false,
        });
        assert!(!manager.installed_skill_paths().is_empty());
        assert!(!agent.join("npm").exists());
    }

    #[tokio::test]
    async fn resolve_tracks_prompt_resource_provenance_and_explicit_cli_flag() {
        let dir = tempfile::tempdir().unwrap();
        let agent = dir.path().join("agent");
        let explicit_pkg = dir.path().join("explicit-pkg");
        let configured_pkg = dir.path().join("configured-pkg");
        std::fs::create_dir_all(&agent).unwrap();
        std::fs::create_dir_all(explicit_pkg.join("prompts")).unwrap();
        std::fs::create_dir_all(configured_pkg.join("prompts")).unwrap();
        std::fs::write(
            explicit_pkg.join("package.json"),
            r#"{"pi":{"prompts":["prompts"]}}"#,
        )
        .unwrap();
        std::fs::write(
            configured_pkg.join("package.json"),
            r#"{"pi":{"prompts":["prompts"]}}"#,
        )
        .unwrap();
        let explicit_prompt = explicit_pkg.join("prompts/cli_one.md");
        let configured_prompt = configured_pkg.join("prompts/cfg_one.md");
        std::fs::write(&explicit_prompt, "CLI package prompt").unwrap();
        std::fs::write(&configured_prompt, "Configured package prompt").unwrap();
        std::fs::write(
            agent.join("settings.json"),
            serde_json::json!({ "packages": [configured_pkg.to_string_lossy()] }).to_string(),
        )
        .unwrap();

        let manager = super::PackageManager::new(super::ResolveRequest {
            cwd: dir.path().into(),
            agent_dir: agent,
            project_trusted: true,
            explicit_sources: vec![explicit_pkg.to_string_lossy().into_owned()],
            discover_extensions: true,
            offline: true,
        });
        let resolution = manager.resolve().await.unwrap();

        assert_eq!(resolution.prompt_resources.len(), 2);
        assert_eq!(resolution.prompt_paths.len(), 2);

        let first = &resolution.prompt_resources[0];
        assert_eq!(first.path, explicit_prompt);
        assert!(first.explicit_cli);
        assert_eq!(first.scope, super::ResolvedResourceScope::Temporary);
        assert_eq!(first.origin, super::ResolvedResourceOrigin::Package);
        assert_eq!(first.base_dir, explicit_pkg);

        let second = &resolution.prompt_resources[1];
        assert_eq!(second.path, configured_prompt);
        assert!(!second.explicit_cli);
        assert_eq!(second.scope, super::ResolvedResourceScope::User);
        assert_eq!(second.origin, super::ResolvedResourceOrigin::Package);
        assert_eq!(second.base_dir, configured_pkg);
    }

    #[tokio::test]
    async fn resolve_tracks_skill_resource_provenance_explicit_cli_and_ignore_files() {
        let dir = tempfile::tempdir().unwrap();
        let agent = dir.path().join("agent");
        let explicit_pkg = dir.path().join("explicit-skill-pkg");
        let configured_pkg = dir.path().join("configured-skill-pkg");
        std::fs::create_dir_all(&agent).unwrap();
        std::fs::create_dir_all(explicit_pkg.join("skills/cli-skill")).unwrap();
        std::fs::create_dir_all(configured_pkg.join("skills/cfg-skill")).unwrap();
        std::fs::create_dir_all(configured_pkg.join("skills/ignored-skill")).unwrap();
        std::fs::write(
            explicit_pkg.join("package.json"),
            r#"{"pi":{"skills":["skills"]}}"#,
        )
        .unwrap();
        std::fs::write(
            configured_pkg.join("package.json"),
            r#"{"pi":{"skills":["skills"]}}"#,
        )
        .unwrap();
        std::fs::write(configured_pkg.join("skills/.gitignore"), "ignored-skill/\n").unwrap();
        let explicit_skill = explicit_pkg.join("skills/cli-skill/SKILL.md");
        let configured_skill = configured_pkg.join("skills/cfg-skill/SKILL.md");
        std::fs::write(
            &explicit_skill,
            "---\nname: cli-skill\ndescription: CLI package skill\n---\nbody",
        )
        .unwrap();
        std::fs::write(
            &configured_skill,
            "---\nname: cfg-skill\ndescription: Configured package skill\n---\nbody",
        )
        .unwrap();
        std::fs::write(
            configured_pkg.join("skills/ignored-skill/SKILL.md"),
            "---\nname: ignored-skill\ndescription: Should be ignored\n---\nbody",
        )
        .unwrap();
        std::fs::write(
            agent.join("settings.json"),
            serde_json::json!({ "packages": [configured_pkg.to_string_lossy()] }).to_string(),
        )
        .unwrap();

        let manager = super::PackageManager::new(super::ResolveRequest {
            cwd: dir.path().into(),
            agent_dir: agent,
            project_trusted: true,
            explicit_sources: vec![explicit_pkg.to_string_lossy().into_owned()],
            discover_extensions: true,
            offline: true,
        });
        let resolution = manager.resolve().await.unwrap();

        assert_eq!(resolution.skill_resources.len(), 2);
        assert_eq!(resolution.skill_paths.len(), 2);

        let first = &resolution.skill_resources[0];
        assert_eq!(first.path, explicit_skill);
        assert!(first.explicit_cli);
        assert_eq!(first.scope, super::ResolvedResourceScope::Temporary);
        assert_eq!(first.origin, super::ResolvedResourceOrigin::Package);
        assert_eq!(first.base_dir, explicit_pkg);

        let second = &resolution.skill_resources[1];
        assert_eq!(second.path, configured_skill);
        assert!(!second.explicit_cli);
        assert_eq!(second.scope, super::ResolvedResourceScope::User);
        assert_eq!(second.origin, super::ResolvedResourceOrigin::Package);
        assert_eq!(second.base_dir, configured_pkg);

        let installed = manager.installed_skill_resources();
        assert_eq!(installed.len(), 1);
        assert_eq!(installed[0].path, configured_skill);
        assert_eq!(installed[0].origin, super::ResolvedResourceOrigin::Package);
    }

    #[test]
    fn windows_shell_paths_cover_msys_cygwin_and_wsl_shapes() {
        assert_eq!(normalize_windows_shell_path("/c/work/pi"), "C:\\work\\pi");
        assert_eq!(
            normalize_windows_shell_path("/mnt/d/work/pi"),
            "D:\\work\\pi"
        );
        assert_eq!(
            normalize_windows_shell_path("/cygdrive/e/work/pi"),
            "E:\\work\\pi"
        );
        assert_eq!(
            normalize_windows_shell_path("//server/share"),
            "//server/share"
        );
    }
}
