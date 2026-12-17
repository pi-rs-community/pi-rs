fn host_target() {
    println!("cargo:rerun-if-env-changed=TARGET");
    let target = std::env::var("TARGET").unwrap_or_else(|_| "unknown-target".to_string());
    println!("cargo:rustc-env=PI_PLUGIN_HOST_TARGET={target}");
}

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn emit_rerun_if_exists(path: &Path) {
    if path.exists() {
        println!("cargo:rerun-if-changed={}", path.display());
    }
}

fn git_path(root: &Path, flag: &str) -> Option<PathBuf> {
    let output = Command::new("git")
        .args(["rev-parse", flag])
        .current_dir(root)
        .output()
        .ok()
        .filter(|output| output.status.success())?;
    let raw = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if raw.is_empty() {
        return None;
    }
    let path = PathBuf::from(raw);
    Some(if path.is_absolute() {
        path
    } else {
        root.join(path)
    })
}

fn authoring() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let git_dir = git_path(&root, "--git-dir").unwrap_or_else(|| root.join(".git"));
    let common_dir = git_path(&root, "--git-common-dir").unwrap_or_else(|| git_dir.clone());
    let head = git_dir.join("HEAD");
    emit_rerun_if_exists(&head);
    if let Ok(contents) = fs::read_to_string(&head)
        && let Some(reference) = contents.trim().strip_prefix("ref:")
    {
        let rel = reference.trim();
        let in_git_dir = git_dir.join(rel);
        if in_git_dir.exists() {
            emit_rerun_if_exists(&in_git_dir);
        } else {
            emit_rerun_if_exists(&common_dir.join(rel));
        }
    }
    emit_rerun_if_exists(&common_dir.join("refs"));
    emit_rerun_if_exists(&common_dir.join("packed-refs"));
    let revision = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(&root)
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_string())
        .unwrap_or_default();
    println!("cargo:rustc-env=PI_PLUGIN_SOURCE_REVISION={revision}");
    let rustc = std::env::var_os("RUSTC").expect("Cargo supplies RUSTC");
    let output = Command::new(rustc)
        .arg("--version")
        .output()
        .expect("rustc --version");
    let version = String::from_utf8(output.stdout).expect("rustc version is UTF-8");
    let version = version
        .split_whitespace()
        .nth(1)
        .expect("rustc release version");
    println!("cargo:rustc-env=PI_PLUGIN_RUST_VERSION={version}");
}

fn main() {
    host_target();
    if std::env::var_os("CARGO_FEATURE_AUTHORING").is_some() {
        authoring();
    }
}
