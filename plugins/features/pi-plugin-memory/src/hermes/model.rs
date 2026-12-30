//! Shared domain value objects and errors used across Hermes storage and provider modules.

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::hermes::core_memory::standing::StandingError;

#[derive(Debug, Error)]
pub(crate) enum StoreError {
    #[error("invalid memory target {0}; use memory or user")]
    InvalidTarget(String),
    #[error("memory storage error: {0}")]
    Io(#[from] std::io::Error),
    #[error("standing instruction error: {0}")]
    Standing(#[from] StandingError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum MemoryTarget {
    Memory,
    User,
}

impl MemoryTarget {
    pub(crate) const ALL: [Self; 2] = [Self::Memory, Self::User];

    pub(crate) fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "memory" => Ok(Self::Memory),
            "user" => Ok(Self::User),
            other => Err(StoreError::InvalidTarget(other.to_string())),
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::User => "user",
        }
    }
}

/// Resolve every existing symbolic-link component while still returning a stable target
/// for a not-yet-created or dangling-link destination.
pub(crate) fn canonical_storage_path(path: &Path) -> Result<PathBuf, std::io::Error> {
    const MAX_SYMLINK_DEPTH: usize = 40;

    let mut pending = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    for _ in 0..=MAX_SYMLINK_DEPTH {
        let (mut current, parts) = split_absolute_path(&pending);
        let mut restarted = false;
        for (index, part) in parts.iter().enumerate() {
            if part == ".." {
                current.pop();
                continue;
            }
            if part == "." {
                continue;
            }
            let candidate = current.join(part);
            match fs::symlink_metadata(&candidate) {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    let target = fs::read_link(&candidate)?;
                    pending = if target.is_absolute() {
                        target
                    } else {
                        current.join(target)
                    };
                    for remainder in &parts[index + 1..] {
                        pending.push(remainder);
                    }
                    restarted = true;
                    break;
                }
                Ok(_) => current = candidate,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    current = fs::canonicalize(&current).unwrap_or(current);
                    current.push(part);
                    for remainder in &parts[index + 1..] {
                        current.push(remainder);
                    }
                    return Ok(current);
                }
                Err(error) => return Err(error),
            }
        }
        if !restarted {
            return fs::canonicalize(&current).or(Ok(current));
        }
    }

    Err(std::io::Error::other(format!(
        "Symbolic link loop detected while resolving {}",
        path.display()
    )))
}

fn split_absolute_path(path: &Path) -> (PathBuf, Vec<OsString>) {
    let mut root = PathBuf::new();
    let mut parts = Vec::new();
    for component in path.components() {
        match component {
            std::path::Component::Prefix(prefix) => root.push(prefix.as_os_str()),
            std::path::Component::RootDir => root.push(std::path::MAIN_SEPARATOR_STR),
            std::path::Component::CurDir => parts.push(OsString::from(".")),
            std::path::Component::ParentDir => parts.push(OsString::from("..")),
            std::path::Component::Normal(part) => parts.push(part.to_os_string()),
        }
    }
    (root, parts)
}
