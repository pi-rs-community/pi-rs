use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use tokio::process::Command;

use crate::package_manager::source::{
    GitSource, SourceScope, absolute_clean, format_command, managed_path,
};
use crate::package_manager::{CONFIG_DIRECTORY, PackageManager, PackageManagerError};

impl PackageManager {
    pub(crate) fn git_install_path(
        &self,
        source: &GitSource,
        scope: SourceScope,
    ) -> Result<PathBuf, PackageManagerError> {
        if scope == SourceScope::Temporary {
            return self.temporary_directory(&format!("git-{}", source.host), &source.path);
        }
        let root = if scope == SourceScope::Project {
            self.cwd.join(CONFIG_DIRECTORY).join("git")
        } else {
            self.agent_dir.join("git")
        };
        managed_path(&root, &[&source.host, &source.path])
    }

    pub(crate) fn temporary_directory(
        &self,
        prefix: &str,
        suffix: &str,
    ) -> Result<PathBuf, PackageManagerError> {
        let base = self.agent_dir.join("tmp/extensions").join(prefix);
        let hash = hex::encode(Sha256::digest(format!("{prefix}-{suffix}").as_bytes()));
        managed_path(&base, &[&hash[..8], suffix])
    }

    pub(crate) async fn install_git(
        &self,
        source: &GitSource,
        scope: SourceScope,
    ) -> Result<(), PackageManagerError> {
        let target = self.git_install_path(source, scope)?;
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).map_err(|source| PackageManagerError::PrepareDirectory {
                path: parent.to_path_buf(),
                source,
            })?;
        }
        let clone = self
            .run_command(
                "git",
                &["clone", &source.repo, &target.display().to_string()],
                None,
                true,
            )
            .await;
        if let Err(error) = clone {
            let _ = fs::remove_dir_all(&target);
            return Err(error);
        }
        let result = async {
            if let Some(reference) = &source.reference {
                self.run_command("git", &["checkout", reference], Some(&target), true)
                    .await?;
            }
            self.install_git_dependencies(&target).await
        }
        .await;
        if result.is_err() {
            let _ = fs::remove_dir_all(&target);
        }
        result
    }

    pub(crate) async fn refresh_temporary_git(&self, target: &Path) {
        if self
            .run_command("git", &["pull", "--ff-only"], Some(target), true)
            .await
            .is_ok()
        {
            let _ = self.install_git_dependencies(target).await;
        }
    }

    pub(crate) async fn update_git(
        &self,
        source: &GitSource,
        scope: SourceScope,
    ) -> Result<(), PackageManagerError> {
        let target = self.git_install_path(source, scope)?;
        if !target.exists() {
            return self.install_git(source, scope).await;
        }
        if let Some(reference) = &source.reference {
            self.ensure_git_ref(&target, &["fetch", "origin", reference], "FETCH_HEAD")
                .await?;
            return Ok(());
        }
        let upstream = self
            .run_command_capture(
                "git",
                &[
                    "rev-parse",
                    "--abbrev-ref",
                    "--symbolic-full-name",
                    "@{upstream}",
                ],
                Some(&target),
                true,
            )
            .await
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let upstream = match upstream {
            Some(upstream) => Some(upstream),
            None => self
                .run_command_capture(
                    "git",
                    &["symbolic-ref", "refs/remotes/origin/HEAD"],
                    Some(&target),
                    true,
                )
                .await
                .ok()
                .map(|value| value.trim().trim_start_matches("refs/remotes/").to_string())
                .filter(|value| !value.is_empty()),
        }
        .ok_or_else(|| PackageManagerError::MissingGitUpdateTarget(target.clone()))?;
        let branch = upstream.strip_prefix("origin/").unwrap_or(&upstream);
        let fetch_spec = format!("+refs/heads/{branch}:refs/remotes/origin/{branch}");
        self.ensure_git_ref(
            &target,
            &["fetch", "--prune", "--no-tags", "origin", &fetch_spec],
            &format!("origin/{branch}"),
        )
        .await
    }

    async fn ensure_git_ref(
        &self,
        target: &Path,
        fetch_arguments: &[&str],
        reference: &str,
    ) -> Result<(), PackageManagerError> {
        self.run_command("git", fetch_arguments, Some(target), true)
            .await?;
        let local = self
            .run_command_capture("git", &["rev-parse", "HEAD"], Some(target), true)
            .await?;
        let commit_reference = format!("{reference}^{{commit}}");
        let remote = self
            .run_command_capture("git", &["rev-parse", &commit_reference], Some(target), true)
            .await?;
        let marker = git_update_marker(target);
        if local.trim() == remote.trim() {
            if marker.exists() {
                self.clean_and_install_git_dependencies(target, &marker)
                    .await?;
            } else if git_dependencies_missing(target) {
                self.install_git_dependencies(target).await?;
            }
            return Ok(());
        }
        fs::write(&marker, "").map_err(|source| PackageManagerError::WriteSettings {
            path: marker.clone(),
            source,
        })?;
        self.run_command(
            "git",
            &["reset", "--hard", &commit_reference],
            Some(target),
            true,
        )
        .await?;
        self.clean_and_install_git_dependencies(target, &marker)
            .await
    }

    async fn clean_and_install_git_dependencies(
        &self,
        target: &Path,
        marker: &Path,
    ) -> Result<(), PackageManagerError> {
        self.run_command("git", &["clean", "-fdx"], Some(target), true)
            .await?;
        self.install_git_dependencies(target).await?;
        fs::remove_file(marker).map_err(|source| PackageManagerError::WriteSettings {
            path: marker.to_path_buf(),
            source,
        })
    }

    pub(crate) fn remove_git(
        &self,
        source: &GitSource,
        scope: SourceScope,
    ) -> Result<(), PackageManagerError> {
        let target = self.git_install_path(source, scope)?;
        if target.exists() {
            fs::remove_dir_all(&target).map_err(|source| PackageManagerError::WriteSettings {
                path: target.clone(),
                source,
            })?;
        }
        let marker = git_update_marker(&target);
        if marker.exists() {
            fs::remove_file(&marker).map_err(|source| PackageManagerError::WriteSettings {
                path: marker,
                source,
            })?;
        }
        let root = match scope {
            SourceScope::Project => self.cwd.join(CONFIG_DIRECTORY).join("git"),
            SourceScope::Workspace | SourceScope::User => self.agent_dir.join("git"),
            SourceScope::Temporary => return Ok(()),
        };
        prune_empty_parents(&target, &root);
        Ok(())
    }

    async fn install_git_dependencies(&self, target: &Path) -> Result<(), PackageManagerError> {
        if !target.join("package.json").exists() {
            return Ok(());
        }
        let configured = self.workspace_settings.npm_command.is_some()
            || (self.project_trusted && self.project_settings.npm_command.is_some())
            || self.user_settings.npm_command.is_some();
        let arguments = if configured {
            vec!["install".to_string()]
        } else {
            vec!["install".to_string(), "--omit=dev".to_string()]
        };
        self.run_npm(&arguments, Some(target)).await
    }

    pub(crate) async fn run_command(
        &self,
        program: &str,
        arguments: &[&str],
        cwd: Option<&Path>,
        disable_git_prompt: bool,
    ) -> Result<(), PackageManagerError> {
        let arguments: Vec<_> = arguments
            .iter()
            .map(|argument| argument.to_string())
            .collect();
        self.run_command_strings_with_env(program, &arguments, cwd, disable_git_prompt)
            .await
    }

    pub(crate) async fn run_command_strings(
        &self,
        program: &str,
        arguments: &[String],
        cwd: Option<&Path>,
        disable_git_prompt: bool,
    ) -> Result<(), PackageManagerError> {
        self.run_command_strings_with_env(program, arguments, cwd, disable_git_prompt)
            .await
    }

    async fn run_command_strings_with_env(
        &self,
        program: &str,
        arguments: &[String],
        cwd: Option<&Path>,
        disable_git_prompt: bool,
    ) -> Result<(), PackageManagerError> {
        let mut command = Command::new(program);
        command.args(arguments);
        if let Some(cwd) = cwd {
            command.current_dir(cwd);
        }
        if disable_git_prompt {
            command.env("GIT_TERMINAL_PROMPT", "0");
        }
        let display = format_command(program, arguments);
        let output =
            command
                .output()
                .await
                .map_err(|source| PackageManagerError::SpawnCommand {
                    command: display.clone(),
                    source,
                })?;
        if output.status.success() {
            return Ok(());
        }
        let message = String::from_utf8_lossy(&output.stderr).trim().to_string();
        Err(PackageManagerError::CommandFailed {
            command: display,
            message: if message.is_empty() {
                output.status.to_string()
            } else {
                message
            },
        })
    }

    pub(crate) async fn run_command_capture(
        &self,
        program: &str,
        arguments: &[&str],
        cwd: Option<&Path>,
        disable_git_prompt: bool,
    ) -> Result<String, PackageManagerError> {
        let arguments: Vec<_> = arguments
            .iter()
            .map(|argument| argument.to_string())
            .collect();
        self.run_command_capture_strings(program, &arguments, cwd, disable_git_prompt)
            .await
    }

    pub(crate) async fn run_command_capture_strings(
        &self,
        program: &str,
        arguments: &[String],
        cwd: Option<&Path>,
        disable_git_prompt: bool,
    ) -> Result<String, PackageManagerError> {
        let mut command = Command::new(program);
        command.args(arguments);
        if let Some(cwd) = cwd {
            command.current_dir(cwd);
        }
        if disable_git_prompt {
            command.env("GIT_TERMINAL_PROMPT", "0");
        }
        let display = format_command(program, arguments);
        let output =
            command
                .output()
                .await
                .map_err(|source| PackageManagerError::SpawnCommand {
                    command: display.clone(),
                    source,
                })?;
        if output.status.success() {
            return Ok(String::from_utf8_lossy(&output.stdout).into_owned());
        }
        let message = String::from_utf8_lossy(&output.stderr).trim().to_string();
        Err(PackageManagerError::CommandFailed {
            command: display,
            message: if message.is_empty() {
                output.status.to_string()
            } else {
                message
            },
        })
    }
}

fn git_update_marker(target: &Path) -> PathBuf {
    let name = target
        .file_name()
        .and_then(OsStr::to_str)
        .unwrap_or("package");
    target.with_file_name(format!(".{name}.pi-update-incomplete"))
}

fn git_dependencies_missing(target: &Path) -> bool {
    let Ok(contents) = fs::read(target.join("package.json")) else {
        return false;
    };
    let Ok(manifest) = serde_json::from_slice::<serde_json::Value>(&contents) else {
        return false;
    };
    let Some(dependencies) = manifest
        .get("dependencies")
        .and_then(|value| value.as_object())
    else {
        return false;
    };
    dependencies
        .keys()
        .any(|name| !target.join("node_modules").join(name).exists())
}

fn prune_empty_parents(target: &Path, root: &Path) {
    let root = absolute_clean(root, None);
    let mut current = target.parent().map(Path::to_path_buf);
    while let Some(directory) = current {
        if directory == root || !directory.starts_with(&root) {
            break;
        }
        let empty = fs::read_dir(&directory)
            .ok()
            .is_some_and(|mut entries| entries.next().is_none());
        if !empty || fs::remove_dir(&directory).is_err() {
            break;
        }
        current = directory.parent().map(Path::to_path_buf);
    }
}
