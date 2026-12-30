use std::fs;
use std::path::{Path, PathBuf};

use node_semver::{Range as VersionRange, Version};
use path_clean::PathClean;
use percent_encoding::percent_decode_str;
use pi_settings::PackageSource;
use url::Url;

use crate::package_manager::{PackageManagerError, PackageScope};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SourceScope {
    Workspace,
    Project,
    User,
    Temporary,
}

impl SourceScope {
    pub(crate) fn outweighs(self, other: Self) -> bool {
        let rank = |scope| match scope {
            Self::Workspace => 3u8,
            Self::Project => 2u8,
            Self::User => 1u8,
            Self::Temporary => 0u8,
        };
        rank(self) > rank(other)
    }
}

impl From<PackageScope> for SourceScope {
    fn from(scope: PackageScope) -> Self {
        match scope {
            PackageScope::User => Self::User,
            PackageScope::Project => Self::Project,
        }
    }
}

impl From<SourceScope> for PackageScope {
    fn from(scope: SourceScope) -> Self {
        match scope {
            SourceScope::Project => Self::Project,
            SourceScope::Workspace | SourceScope::User | SourceScope::Temporary => Self::User,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ScopedPackage {
    pub(crate) package: PackageSource,
    pub(crate) scope: SourceScope,
}

impl ScopedPackage {
    pub(crate) fn new(package: PackageSource, scope: SourceScope) -> Self {
        Self { package, scope }
    }
}

pub(crate) struct DeltaBase {
    pub(crate) source: String,
    pub(crate) scope: SourceScope,
}

#[derive(Debug, Clone)]
pub(crate) struct NpmSource {
    pub(crate) spec: String,
    pub(crate) name: String,
    pub(crate) version: Option<String>,
    pub(crate) range: Option<VersionRange>,
    pub(crate) pinned: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct LocalSource {
    pub(crate) path: String,
}

#[derive(Debug, Clone)]
pub(crate) struct GitSource {
    pub(crate) repo: String,
    pub(crate) host: String,
    pub(crate) path: String,
    pub(crate) reference: Option<String>,
    pub(crate) pinned: bool,
}

pub(crate) enum ParsedSource {
    Npm(NpmSource),
    Local(LocalSource),
    Git(GitSource),
}

pub(crate) fn parse_source(source: &str) -> ParsedSource {
    if let Some(spec) = source.strip_prefix("npm:") {
        let spec = spec.trim().to_string();
        let (name, version) = parse_npm_spec(&spec);
        let range = version
            .as_deref()
            .and_then(|version| VersionRange::parse(version).ok());
        let pinned = version
            .as_deref()
            .is_some_and(|version| Version::parse(version).is_ok());
        return ParsedSource::Npm(NpmSource {
            spec,
            name,
            version,
            range,
            pinned,
        });
    }
    if is_local_path(source) {
        return ParsedSource::Local(LocalSource {
            path: source.to_string(),
        });
    }
    parse_git_source(source).map_or_else(
        || {
            ParsedSource::Local(LocalSource {
                path: source.to_string(),
            })
        },
        ParsedSource::Git,
    )
}

pub(crate) fn parse_npm_spec(spec: &str) -> (String, Option<String>) {
    let separator = if spec.starts_with('@') {
        spec.find('/')
            .and_then(|slash| spec[slash + 1..].find('@').map(|at| slash + 1 + at))
    } else {
        spec.rfind('@').filter(|index| *index > 0)
    };
    separator.map_or_else(
        || (spec.to_string(), None),
        |index| {
            (
                spec[..index].to_string(),
                Some(spec[index + 1..].to_string()),
            )
        },
    )
}

pub(crate) fn is_local_path(source: &str) -> bool {
    let source = source.trim();
    !["npm:", "git:", "github:", "http:", "https:", "ssh:"]
        .iter()
        .any(|prefix| source.starts_with(prefix))
}

fn parse_git_source(source: &str) -> Option<GitSource> {
    let source = source.trim();
    let prefixed = source.starts_with("git:");
    let value = if prefixed {
        source.strip_prefix("git:")?.trim()
    } else {
        source
    };
    if !prefixed
        && !["http://", "https://", "ssh://", "git://"]
            .iter()
            .any(|prefix| value.to_ascii_lowercase().starts_with(prefix))
    {
        return None;
    }
    let (repo_without_ref, reference) = split_git_ref(value);
    let (repo, host, path) = if let Some(captures) = parse_scp_like(&repo_without_ref) {
        (repo_without_ref, captures.0, captures.1)
    } else if repo_without_ref.contains("://") {
        let parsed = Url::parse(&repo_without_ref).ok()?;
        (
            repo_without_ref,
            parsed.host_str()?.to_string(),
            parsed.path().trim_start_matches('/').to_string(),
        )
    } else {
        let (host, path) = repo_without_ref.split_once('/')?;
        if !host.contains('.') && host != "localhost" {
            return None;
        }
        (
            format!("https://{repo_without_ref}"),
            host.to_string(),
            path.to_string(),
        )
    };
    build_git_source(repo, host, path, reference)
}

fn split_git_ref(value: &str) -> (String, Option<String>) {
    if let Some((repo, reference)) = value.rsplit_once('#')
        && !repo.is_empty()
        && !reference.is_empty()
    {
        return (repo.to_string(), Some(reference.to_string()));
    }
    if let Some((host, path)) = parse_scp_like(value) {
        if let Some(index) = path.find('@') {
            let repo_path = &path[..index];
            let reference = &path[index + 1..];
            if !repo_path.is_empty() && !reference.is_empty() {
                return (
                    format!("git@{host}:{repo_path}"),
                    Some(reference.to_string()),
                );
            }
        }
        return (value.to_string(), None);
    }
    if value.contains("://") {
        if let Ok(mut parsed) = Url::parse(value) {
            let path = parsed.path().trim_start_matches('/');
            if let Some(index) = path.find('@') {
                let repo_path = &path[..index];
                let reference = &path[index + 1..];
                if !repo_path.is_empty() && !reference.is_empty() {
                    let repo_path = repo_path.to_string();
                    let reference = reference.to_string();
                    parsed.set_path(&format!("/{repo_path}"));
                    return (
                        parsed.as_str().trim_end_matches('/').to_string(),
                        Some(reference),
                    );
                }
            }
        }
        return (value.to_string(), None);
    }
    let Some(slash) = value.find('/') else {
        return (value.to_string(), None);
    };
    let path = &value[slash + 1..];
    let Some(index) = path.find('@') else {
        return (value.to_string(), None);
    };
    let repo_path = &path[..index];
    let reference = &path[index + 1..];
    if repo_path.is_empty() || reference.is_empty() {
        return (value.to_string(), None);
    }
    (
        format!("{}/{}", &value[..slash], repo_path),
        Some(reference.to_string()),
    )
}

fn parse_scp_like(value: &str) -> Option<(String, String)> {
    let value = value.strip_prefix("git@")?;
    let (host, path) = value.split_once(':')?;
    Some((host.to_string(), path.to_string()))
}

fn build_git_source(
    repo: String,
    host: String,
    path: String,
    reference: Option<String>,
) -> Option<GitSource> {
    let path = path
        .trim_start_matches('/')
        .trim_end_matches(".git")
        .to_string();
    if host.is_empty()
        || path.split('/').count() < 2
        || unsafe_git_part(&host, false)
        || unsafe_git_part(&path, true)
    {
        return None;
    }
    Some(GitSource {
        repo,
        host,
        path,
        pinned: reference.is_some(),
        reference,
    })
}

fn unsafe_git_part(value: &str, allow_slash: bool) -> bool {
    let decoded = percent_decode_str(value).decode_utf8().ok();
    [Some(value), decoded.as_deref()]
        .into_iter()
        .flatten()
        .any(|candidate| {
            candidate.contains('\0')
                || candidate.contains('\\')
                || candidate.starts_with('/')
                || (!allow_slash && candidate.contains('/'))
                || candidate.split('/').any(|part| part == "..")
        })
}

pub(crate) fn managed_path(root: &Path, parts: &[&str]) -> Result<PathBuf, PackageManagerError> {
    let root = absolute_clean(root, None);
    let mut path = root.clone();
    for part in parts {
        if !part.is_empty() {
            path.push(part);
        }
    }
    let path = path.clean();
    if path != root && !path.starts_with(&root) {
        return Err(PackageManagerError::UnsafeManagedPath(path));
    }
    Ok(path)
}

pub(crate) fn resolve_path(input: &str, base: &Path) -> PathBuf {
    let mut normalized: String = input
        .trim()
        .chars()
        .map(|character| {
            if matches!(
                character,
                '\u{00a0}' | '\u{2000}'..='\u{200a}' | '\u{202f}' | '\u{205f}' | '\u{3000}'
            ) {
                ' '
            } else {
                character
            }
        })
        .collect();
    #[cfg(windows)]
    {
        normalized = normalize_windows_shell_path(&normalized);
    }
    if normalized == "~" {
        normalized = home_directory().display().to_string();
    } else if normalized.starts_with("~/") || normalized.starts_with("~\\") {
        normalized = home_directory()
            .join(&normalized[2..])
            .display()
            .to_string();
    } else if normalized.starts_with("file://")
        && let Ok(url) = Url::parse(&normalized)
        && let Ok(path) = url.to_file_path()
    {
        return path.clean();
    }
    absolute_clean(Path::new(&normalized), Some(base))
}

#[cfg(any(windows, test))]
pub(crate) fn normalize_windows_shell_path(path: &str) -> String {
    if !path.starts_with('/') || path.starts_with("//") || path.contains('\\') {
        return path.to_string();
    }
    let components: Vec<_> = path.trim_start_matches('/').split('/').collect();
    let (drive, suffix) = match components.as_slice() {
        [prefix, drive, rest @ ..] if matches!(*prefix, "mnt" | "cygdrive") => (*drive, rest),
        [drive, rest @ ..] => (*drive, rest),
        _ => return path.to_string(),
    };
    if drive.len() != 1 || !drive.as_bytes()[0].is_ascii_alphabetic() {
        return path.to_string();
    }
    let suffix = suffix.join("\\");
    format!("{}:\\{suffix}", drive.to_ascii_uppercase())
}

pub(crate) fn absolute_clean(path: &Path, base: Option<&Path>) -> PathBuf {
    if path.is_absolute() {
        path.clean()
    } else {
        base.map_or_else(
            || {
                std::env::current_dir()
                    .unwrap_or_default()
                    .join(path)
                    .clean()
            },
            |base| base.join(path).clean(),
        )
    }
}

fn home_directory() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_default()
}

pub(crate) fn canonical_or_original(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

pub(crate) fn posix_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

pub(crate) fn offline_from_environment() -> bool {
    std::env::var("PI_OFFLINE").is_ok_and(|value| {
        value == "1" || value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("yes")
    })
}

pub(crate) fn format_command(program: &str, arguments: &[String]) -> String {
    std::iter::once(program)
        .chain(arguments.iter().map(String::as_str))
        .collect::<Vec<_>>()
        .join(" ")
}
