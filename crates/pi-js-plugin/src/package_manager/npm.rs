use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use node_semver::Version;
use tokio::process::Command;

use crate::package_manager::source::{NpmSource, SourceScope};
use crate::package_manager::{CONFIG_DIRECTORY, PackageManager, PackageManagerError};

const NPM_CAPTURE_TIMEOUT: Duration = Duration::from_secs(10);

fn npm_capture_cache() -> &'static Mutex<HashMap<Vec<String>, Option<String>>> {
    static CACHE: OnceLock<Mutex<HashMap<Vec<String>, Option<String>>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

impl PackageManager {
    pub(crate) fn npm_command(&self) -> Result<(&str, &[String]), PackageManagerError> {
        let configured = self
            .workspace_settings
            .npm_command
            .as_ref()
            .or_else(|| {
                self.project_trusted
                    .then_some(self.project_settings.npm_command.as_ref())
                    .flatten()
            })
            .or(self.user_settings.npm_command.as_ref());
        match configured {
            Some(command) => command
                .split_first()
                .filter(|(program, _)| !program.is_empty())
                .map(|(program, arguments)| (program.as_str(), arguments))
                .ok_or(PackageManagerError::InvalidNpmCommand),
            None => Ok(("npm", &[])),
        }
    }

    pub(crate) fn package_manager_name(&self) -> Result<String, PackageManagerError> {
        let (program, arguments) = self.npm_command()?;
        let executable = arguments
            .iter()
            .rposition(|argument| argument == "--")
            .and_then(|index| arguments.get(index + 1))
            .map_or(program, String::as_str);
        Ok(Path::new(executable)
            .file_name()
            .and_then(OsStr::to_str)
            .unwrap_or_default()
            .trim_end_matches(".cmd")
            .trim_end_matches(".exe")
            .to_ascii_lowercase())
    }

    pub(crate) fn npm_install_root(
        &self,
        scope: SourceScope,
    ) -> Result<PathBuf, PackageManagerError> {
        match scope {
            SourceScope::Temporary => self.temporary_directory("npm", ""),
            SourceScope::Project => Ok(self.cwd.join(CONFIG_DIRECTORY).join("npm")),
            SourceScope::Workspace | SourceScope::User => Ok(self.agent_dir.join("npm")),
        }
    }

    pub(crate) fn npm_install_path_cached(
        &self,
        source: &NpmSource,
        scope: SourceScope,
    ) -> PathBuf {
        let root = match self.npm_install_root(scope) {
            Ok(root) => root,
            Err(_) => return self.agent_dir.join("npm/node_modules").join(&source.name),
        };
        let managed = root.join("node_modules").join(&source.name);
        if scope != SourceScope::User || managed.exists() {
            return managed;
        }
        self.legacy_global_npm_path_cached(&source.name)
            .filter(|path| path.exists())
            .unwrap_or(managed)
    }

    pub(crate) async fn npm_install_path_async(
        &self,
        source: &NpmSource,
        scope: SourceScope,
    ) -> PathBuf {
        let root = match self.npm_install_root(scope) {
            Ok(root) => root,
            Err(_) => return self.agent_dir.join("npm/node_modules").join(&source.name),
        };
        let managed = root.join("node_modules").join(&source.name);
        if scope != SourceScope::User || managed.exists() {
            return managed;
        }
        self.legacy_global_npm_path_async(&source.name)
            .await
            .filter(|path| path.exists())
            .unwrap_or(managed)
    }

    fn npm_cache_key(&self, arguments: &[&str]) -> Option<Vec<String>> {
        let (program, prefix) = self.npm_command().ok()?;
        let mut key = Vec::with_capacity(1 + prefix.len() + arguments.len());
        key.push(program.to_string());
        key.extend(prefix.iter().cloned());
        key.extend(arguments.iter().map(|arg| (*arg).to_string()));
        Some(key)
    }

    fn read_cached_npm_capture(&self, arguments: &[&str]) -> Option<Option<String>> {
        let key = self.npm_cache_key(arguments)?;
        npm_capture_cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key)
            .cloned()
    }

    async fn run_npm_capture_cached_async(&self, arguments: &[&str]) -> Option<String> {
        let (program, prefix) = self.npm_command().ok()?;
        let key = self.npm_cache_key(arguments)?;
        if let Some(cached) = npm_capture_cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key)
            .cloned()
        {
            return cached;
        }
        let mut command = Command::new(program);
        command.args(prefix).args(arguments).kill_on_drop(true);
        let result = match tokio::time::timeout(NPM_CAPTURE_TIMEOUT, command.output()).await {
            Ok(Ok(output)) if output.status.success() => {
                Some(String::from_utf8_lossy(&output.stdout).into_owned())
            }
            _ => None,
        };
        npm_capture_cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key, result.clone());
        result
    }

    fn parse_legacy_global_path(
        manager: &str,
        output: &str,
        package_name: &str,
    ) -> Option<PathBuf> {
        if manager == "pnpm" {
            let entries: serde_json::Value = serde_json::from_str(output).ok()?;
            return entries.as_array().and_then(|entries| {
                entries.iter().find_map(|entry| {
                    entry
                        .get("dependencies")?
                        .get(package_name)?
                        .get("path")?
                        .as_str()
                        .map(PathBuf::from)
                })
            });
        }
        if manager == "bun" {
            return PathBuf::from(output.trim()).parent().map(|parent| {
                parent
                    .join("install/global/node_modules")
                    .join(package_name)
            });
        }
        Some(PathBuf::from(output.trim()).join(package_name))
    }

    fn legacy_global_npm_path_cached(&self, package_name: &str) -> Option<PathBuf> {
        let manager = self.package_manager_name().ok()?;
        if manager == "pnpm"
            && let Some(Some(output)) =
                self.read_cached_npm_capture(&["list", "-g", "--depth", "0", "--json"])
            && let Some(path) = Self::parse_legacy_global_path("pnpm", &output, package_name)
        {
            return Some(path);
        }
        if manager == "bun" {
            let output = self.read_cached_npm_capture(&["pm", "bin", "-g"])??;
            return Self::parse_legacy_global_path("bun", &output, package_name);
        }
        let output = self.read_cached_npm_capture(&["root", "-g"])??;
        Self::parse_legacy_global_path("npm", &output, package_name)
    }

    async fn legacy_global_npm_path_async(&self, package_name: &str) -> Option<PathBuf> {
        let manager = self.package_manager_name().ok()?;
        if manager == "pnpm"
            && let Some(output) = self
                .run_npm_capture_cached_async(&["list", "-g", "--depth", "0", "--json"])
                .await
            && let Some(path) = Self::parse_legacy_global_path("pnpm", &output, package_name)
        {
            return Some(path);
        }
        if manager == "bun" {
            let bin = self
                .run_npm_capture_cached_async(&["pm", "bin", "-g"])
                .await?;
            return Self::parse_legacy_global_path("bun", &bin, package_name);
        }
        let root = self.run_npm_capture_cached_async(&["root", "-g"]).await?;
        Self::parse_legacy_global_path("npm", &root, package_name)
    }

    pub(crate) async fn install_npm(
        &self,
        source: &NpmSource,
        scope: SourceScope,
    ) -> Result<(), PackageManagerError> {
        self.install_npm_specs(std::slice::from_ref(&source.spec), scope)
            .await
    }

    pub(crate) async fn install_npm_specs(
        &self,
        specs: &[String],
        scope: SourceScope,
    ) -> Result<(), PackageManagerError> {
        let root = self.npm_install_root(scope)?;
        ensure_package_directory(&root)?;
        let manager = self.package_manager_name()?;
        let mut arguments = vec!["install".to_string()];
        arguments.extend_from_slice(specs);
        if manager == "bun" {
            arguments.extend([
                "--cwd".to_string(),
                root.display().to_string(),
                "--omit=peer".to_string(),
            ]);
        } else if manager == "pnpm" {
            arguments.extend([
                "--prefix".to_string(),
                root.display().to_string(),
                "--config.auto-install-peers=false".to_string(),
                "--config.strict-peer-dependencies=false".to_string(),
                "--config.strict-dep-builds=false".to_string(),
            ]);
        } else {
            arguments.extend([
                "--prefix".to_string(),
                root.display().to_string(),
                "--legacy-peer-deps".to_string(),
            ]);
        }
        self.run_npm(&arguments, None).await
    }

    pub(crate) async fn uninstall_npm(
        &self,
        source: &NpmSource,
        scope: SourceScope,
    ) -> Result<(), PackageManagerError> {
        let root = self.npm_install_root(scope)?;
        if !root.exists() {
            return Ok(());
        }
        let manager = self.package_manager_name()?;
        let mut arguments = vec!["uninstall".to_string(), source.name.clone()];
        if manager == "bun" {
            arguments.extend(["--cwd".to_string(), root.display().to_string()]);
        } else {
            arguments.extend(["--prefix".to_string(), root.display().to_string()]);
            if manager != "pnpm" {
                arguments.push("--legacy-peer-deps".to_string());
            }
        }
        self.run_npm(&arguments, None).await
    }

    pub(crate) async fn run_npm(
        &self,
        arguments: &[String],
        cwd: Option<&Path>,
    ) -> Result<(), PackageManagerError> {
        let (program, prefix) = self.npm_command()?;
        let mut all_arguments = prefix.to_vec();
        all_arguments.extend_from_slice(arguments);
        self.run_command_strings(program, &all_arguments, cwd, false)
            .await
    }

    pub(crate) async fn run_npm_capture(
        &self,
        arguments: &[String],
        cwd: Option<&Path>,
    ) -> Result<String, PackageManagerError> {
        let (program, prefix) = self.npm_command()?;
        let mut all_arguments = prefix.to_vec();
        all_arguments.extend_from_slice(arguments);
        self.run_command_capture_strings(program, &all_arguments, cwd, false)
            .await
    }
}

pub(crate) fn installed_npm_version(installed: &Path) -> Option<Version> {
    let contents = fs::read(installed.join("package.json")).ok()?;
    let value: serde_json::Value = serde_json::from_slice(&contents).ok()?;
    Version::parse(value.get("version")?.as_str()?).ok()
}

pub(crate) fn latest_npm_version(output: &str) -> Option<Version> {
    let value: serde_json::Value = serde_json::from_str(output).ok()?;
    match value {
        serde_json::Value::String(version) => Version::parse(&version).ok(),
        serde_json::Value::Array(versions) => versions
            .into_iter()
            .filter_map(|version| {
                version
                    .as_str()
                    .and_then(|value| Version::parse(value).ok())
            })
            .max(),
        _ => None,
    }
}

pub(crate) fn installed_npm_matches(source: &NpmSource, installed: &Path) -> bool {
    let Ok(contents) = fs::read(installed.join("package.json")) else {
        return false;
    };
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&contents) else {
        return false;
    };
    let Some(version) = value.get("version").and_then(serde_json::Value::as_str) else {
        return false;
    };
    let Ok(version) = Version::parse(version) else {
        return false;
    };
    source
        .range
        .as_ref()
        .is_none_or(|range| range.satisfies(&version))
}

pub(crate) fn ensure_package_directory(directory: &Path) -> Result<(), PackageManagerError> {
    fs::create_dir_all(directory).map_err(|source| PackageManagerError::PrepareDirectory {
        path: directory.to_path_buf(),
        source,
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(directory, fs::Permissions::from_mode(0o700));
    }
    let ignore = directory.join(".gitignore");
    if !ignore.exists() {
        fs::write(&ignore, "*\n!.gitignore\n").map_err(|source| {
            PackageManagerError::PrepareDirectory {
                path: ignore,
                source,
            }
        })?;
    }
    let package = directory.join("package.json");
    if !package.exists() {
        fs::write(
            &package,
            "{\n  \"name\": \"pi-extensions\",\n  \"private\": true\n}\n",
        )
        .map_err(|source| PackageManagerError::PrepareDirectory {
            path: package,
            source,
        })?;
    }
    Ok(())
}
