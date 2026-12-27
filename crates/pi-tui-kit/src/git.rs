//! Fast, non-blocking `.git/HEAD` branch resolution for standard repos and git worktrees.

use std::path::Path;

/// Walks upward from `cwd` looking for `.git` (directory or gitdir worktree pointer) and returns
/// the current branch name or short 7-character detached HEAD hash.
pub fn detect_git_branch(cwd: &Path) -> Option<String> {
    let mut current = Some(cwd);
    while let Some(dir) = current {
        let dot_git = dir.join(".git");
        if dot_git.is_dir() {
            return read_head_branch(&dot_git.join("HEAD"));
        }
        if dot_git.is_file()
            && let Ok(pointer) = std::fs::read_to_string(&dot_git)
            && let Some(raw_gitdir) = pointer.trim().strip_prefix("gitdir:")
        {
            let gitdir = raw_gitdir.trim();
            let resolved = if Path::new(gitdir).is_absolute() {
                Path::new(gitdir).to_path_buf()
            } else {
                dir.join(gitdir)
            };
            return read_head_branch(&resolved.join("HEAD"));
        }
        current = dir.parent();
    }
    None
}

/// Parses a `.git/HEAD` file into a branch name (`refs/heads/...` stripped) or short SHA.
pub fn read_head_branch(head_path: &Path) -> Option<String> {
    let raw = std::fs::read_to_string(head_path).ok()?;
    let trimmed = raw.trim();
    if let Some(reference) = trimmed.strip_prefix("ref:") {
        let reference = reference.trim();
        let branch = reference
            .strip_prefix("refs/heads/")
            .unwrap_or(reference)
            .trim();
        return (!branch.is_empty()).then(|| branch.to_string());
    }
    if trimmed.len() >= 7 && trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
        return Some(trimmed[..7].to_string());
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_branch_detached_head_and_worktree_pointer() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        let nested = repo.join("a").join("b");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(repo.join(".git/HEAD"), "ref: refs/heads/feat/tui\n").unwrap();
        assert_eq!(detect_git_branch(&nested).as_deref(), Some("feat/tui"));

        std::fs::write(
            repo.join(".git/HEAD"),
            "0123456789abcdef0123456789abcdef01234567\n",
        )
        .unwrap();
        assert_eq!(detect_git_branch(&nested).as_deref(), Some("0123456"));

        let wt = dir.path().join("wt");
        let gitdir = dir.path().join("real-gitdir");
        std::fs::create_dir_all(&wt).unwrap();
        std::fs::create_dir_all(&gitdir).unwrap();
        std::fs::write(gitdir.join("HEAD"), "ref: refs/heads/worktree-branch\n").unwrap();
        std::fs::write(wt.join(".git"), format!("gitdir: {}\n", gitdir.display())).unwrap();
        assert_eq!(detect_git_branch(&wt).as_deref(), Some("worktree-branch"));
    }
}
