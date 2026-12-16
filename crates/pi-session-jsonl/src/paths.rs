use std::path::{Path, PathBuf};

/// Normalizes existing paths and gives not-yet-created session files a stable
/// identity by canonicalizing their nearest existing ancestor.
pub fn comparable_path(path: &Path) -> PathBuf {
    if let Ok(canonical) = std::fs::canonicalize(path) {
        return canonical;
    }
    let absolute = std::path::absolute(path).unwrap_or_else(|_| {
        if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()
                .map(|cwd| cwd.join(path))
                .unwrap_or_else(|_| path.to_path_buf())
        }
    });
    let mut tail = Vec::new();
    let mut cursor = absolute.as_path();
    while let (Some(parent), Some(file_name)) = (cursor.parent(), cursor.file_name()) {
        tail.push(file_name);
        if let Ok(mut canonical) = std::fs::canonicalize(parent) {
            for component in tail.into_iter().rev() {
                canonical.push(component);
            }
            return canonical;
        }
        cursor = parent;
    }
    absolute
}

pub fn isolated_session_directory(owner: &Path) -> PathBuf {
    let stem = owner
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or("session");
    owner
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(stem)
        .join("isolated")
}

pub fn isolated_session_path(owner: &Path, child_session_id: &str) -> PathBuf {
    isolated_session_directory(owner).join(format!("{child_session_id}.jsonl"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn comparable_path_canonicalizes_the_parent_of_a_missing_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("missing.jsonl");

        assert_eq!(
            comparable_path(&path),
            directory
                .path()
                .canonicalize()
                .unwrap()
                .join("missing.jsonl")
        );

        let nested = directory.path().join("owner/isolated/child.jsonl");
        assert_eq!(
            comparable_path(&nested),
            directory
                .path()
                .canonicalize()
                .unwrap()
                .join("owner/isolated/child.jsonl")
        );
    }
}
