use std::path::{Component, Path, PathBuf};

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
    use super::{absolute_from_current_dir, normalize_lexical, slash_path};
    use std::path::Path;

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
}
