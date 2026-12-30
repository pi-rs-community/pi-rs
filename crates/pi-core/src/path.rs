use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};

/// Resolves the user's home directory using `HOME` → `USERPROFILE` → `HOMEDRIVE` + `HOMEPATH`.
pub fn user_home_dir_from(lookup: impl Fn(&str) -> Option<OsString>) -> Option<PathBuf> {
    lookup("HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            lookup("USERPROFILE")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
        })
        .or_else(|| {
            let mut drive = lookup("HOMEDRIVE").filter(|value| !value.is_empty())?;
            let home_path = lookup("HOMEPATH").filter(|value| !value.is_empty())?;
            if !matches!(home_path.as_encoded_bytes().first(), Some(b'\\' | b'/')) {
                drive.push(std::path::MAIN_SEPARATOR_STR);
            }
            drive.push(home_path);
            Some(PathBuf::from(drive))
        })
}

/// Resolves the current process user's home directory across Unix and Windows.
pub fn user_home_dir() -> Option<PathBuf> {
    user_home_dir_from(|key| std::env::var_os(key))
}

/// Expands a leading `~`, `~/...`, or `~\...` against `user_home_dir_from(lookup)`.
pub fn expand_tilde_with(path: &Path, lookup: impl Fn(&str) -> Option<OsString>) -> PathBuf {
    if path == Path::new("~") {
        return user_home_dir_from(lookup).unwrap_or_else(|| path.to_path_buf());
    }
    if let Ok(rest) = path.strip_prefix("~") {
        if let Some(home) = user_home_dir_from(lookup) {
            return if rest.as_os_str().is_empty() {
                home
            } else {
                home.join(rest)
            };
        }
        return path.to_path_buf();
    }
    if let Some(raw) = path.to_str()
        && let Some(rest) = raw.strip_prefix("~\\")
        && let Some(home) = user_home_dir_from(lookup)
    {
        return if rest.is_empty() {
            home
        } else {
            home.join(rest)
        };
    }
    path.to_path_buf()
}

/// Expands a leading `~`, `~/...`, or `~\...` against [`user_home_dir`].
pub fn expand_tilde(path: &Path) -> PathBuf {
    expand_tilde_with(path, |key| std::env::var_os(key))
}

/// Returns `path` unchanged when absolute, otherwise resolves it from the
/// process working directory. If the directory cannot be read, preserves the
/// historical fallback of resolving from `.`.
pub fn absolute_from_current_dir(path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    }
}

/// Renders a path with `/` separators for text formats that are platform-neutral.
pub fn slash_path(path: impl AsRef<Path>) -> String {
    let lossy = path.as_ref().to_string_lossy();
    if lossy.as_bytes().contains(&b'\\') {
        lossy.replace('\\', "/")
    } else {
        lossy.into_owned()
    }
}

/// Lexically normalizes `.` and `..` path segments without touching the filesystem or resolving symlinks.
pub fn normalize_lexical(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if matches!(
                    normalized.components().next_back(),
                    Some(Component::Normal(_))
                ) {
                    normalized.pop();
                } else if !matches!(
                    normalized.components().next_back(),
                    Some(Component::RootDir | Component::Prefix(_))
                ) {
                    normalized.push(component.as_os_str());
                }
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    if normalized.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        normalized
    }
}

#[cfg(test)]
mod tests {
    use super::{
        absolute_from_current_dir, expand_tilde, expand_tilde_with, normalize_lexical, slash_path,
        user_home_dir, user_home_dir_from,
    };
    use std::ffi::OsString;
    use std::path::{Path, PathBuf};

    #[test]
    fn absolute_paths_are_preserved() {
        let path = if cfg!(windows) {
            Path::new(r"C:\workspace")
        } else {
            Path::new("/workspace")
        };
        assert_eq!(absolute_from_current_dir(path), path.to_path_buf());
    }

    #[test]
    fn slash_path_and_lexical_normalization_preserve_semantics() {
        assert_eq!(slash_path(r"dir\child"), "dir/child");
        assert_eq!(
            normalize_lexical(Path::new("/a/b/../c/./d")),
            Path::new("/a/c/d")
        );
        assert_eq!(normalize_lexical(Path::new("")), Path::new("."));
    }

    #[test]
    fn windows_userprofile_and_homedrive_fallbacks_resolve_home_and_expand_tilde() {
        const CHILD_ENV: &str = "PI_CORE_PATH_USERPROFILE_CHILD";
        if std::env::var_os(CHILD_ENV).is_some() {
            assert_eq!(user_home_dir(), Some(PathBuf::from(r"C:\Users\alice")));
            assert_eq!(
                expand_tilde(Path::new("~/project")),
                PathBuf::from(r"C:\Users\alice").join("project")
            );
            return;
        }

        let userprofile_only = |key: &str| match key {
            "USERPROFILE" => Some(OsString::from(r"C:\Users\alice")),
            _ => None,
        };
        assert_eq!(
            user_home_dir_from(userprofile_only),
            Some(PathBuf::from(r"C:\Users\alice"))
        );
        assert_eq!(
            expand_tilde_with(Path::new("~"), userprofile_only),
            PathBuf::from(r"C:\Users\alice")
        );
        assert_eq!(
            expand_tilde_with(Path::new("~/project"), userprofile_only),
            PathBuf::from(r"C:\Users\alice").join("project")
        );
        assert_eq!(
            expand_tilde_with(Path::new(r"~\project"), userprofile_only),
            PathBuf::from(r"C:\Users\alice").join("project")
        );

        let homedrive_only = |key: &str| match key {
            "HOME" => Some(OsString::new()),
            "HOMEDRIVE" => Some(OsString::from("C:")),
            "HOMEPATH" => Some(OsString::from(r"\Users\alice")),
            _ => None,
        };
        assert_eq!(
            user_home_dir_from(homedrive_only),
            Some(PathBuf::from(r"C:\Users\alice"))
        );

        let home_wins = |key: &str| match key {
            "HOME" => Some(OsString::from("/home/alice")),
            "USERPROFILE" => Some(OsString::from(r"C:\Users\alice")),
            _ => None,
        };
        assert_eq!(
            user_home_dir_from(home_wins),
            Some(PathBuf::from("/home/alice"))
        );
        assert_eq!(
            expand_tilde_with(Path::new("~bob/project"), home_wins),
            PathBuf::from("~bob/project")
        );
        assert_eq!(
            expand_tilde_with(Path::new("~/project"), |_| None),
            PathBuf::from("~/project")
        );

        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "path::tests::windows_userprofile_and_homedrive_fallbacks_resolve_home_and_expand_tilde",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .env_remove("HOME")
            .env_remove("HOMEDRIVE")
            .env_remove("HOMEPATH")
            .env("USERPROFILE", r"C:\Users\alice")
            .output()
            .expect("spawn child test process");
        assert!(
            output.status.success(),
            "child process failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
