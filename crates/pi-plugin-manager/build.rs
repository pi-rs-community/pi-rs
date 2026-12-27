use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

const ABI_SOURCE_ROOTS: &[&str] = &[
    "crates/pi-core",
    "crates/pi-macros",
    "crates/pi-contract",
    "crates/pi-provider-core",
    "domains/daemon/channel-sdk",
    "crates/pi-plugin-manager/src/native.rs",
];

fn host_target() {
    println!("cargo:rerun-if-env-changed=TARGET");
    let target = std::env::var("TARGET").unwrap_or_else(|_| "unknown-target".to_string());
    println!("cargo:rustc-env=PI_PLUGIN_HOST_TARGET={target}");
}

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

fn abi_fingerprints() {
    for variable in [
        "RUSTC",
        "TARGET",
        "PROFILE",
        "OPT_LEVEL",
        "DEBUG",
        "CARGO_ENCODED_RUSTFLAGS",
        "CARGO_CFG_PANIC",
        "CARGO_CFG_TARGET_FEATURE",
    ] {
        println!("cargo:rerun-if-env-changed={variable}");
    }

    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let workspace = manifest_dir
        .parent()
        .and_then(Path::parent)
        .expect("pi-plugin-manager must live under the pi-rs workspace");
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    let rustc_version = Command::new(rustc)
        .arg("-vV")
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).into_owned())
        .unwrap_or_else(|| "unknown-rustc".to_string());

    let mut hash = Fnv1a64::new();
    hash.field("sdk-version", env!("CARGO_PKG_VERSION").as_bytes());
    hash.field("rustc", rustc_version.as_bytes());
    for variable in [
        "TARGET",
        "PROFILE",
        "OPT_LEVEL",
        "DEBUG",
        "CARGO_ENCODED_RUSTFLAGS",
        "CARGO_CFG_PANIC",
        "CARGO_CFG_TARGET_FEATURE",
    ] {
        hash.field(
            variable,
            std::env::var(variable).unwrap_or_default().as_bytes(),
        );
    }

    let mut inputs = [workspace.join("Cargo.toml"), workspace.join("Cargo.lock")]
        .into_iter()
        .filter(|path| path.is_file())
        .collect::<Vec<_>>();
    for root in ABI_SOURCE_ROOTS {
        let root = workspace.join(root);
        println!("cargo:rerun-if-changed={}", root.display());
        collect_abi_inputs(&root, &mut inputs);
    }
    inputs.sort();
    inputs.dedup();
    for path in inputs {
        println!("cargo:rerun-if-changed={}", path.display());
        let relative = path.strip_prefix(workspace).unwrap_or(&path);
        hash.field("path", relative.to_string_lossy().as_bytes());
        hash.field(
            "contents",
            &fs::read(&path).unwrap_or_else(|error| {
                panic!(
                    "failed to read ABI fingerprint input {}: {error}",
                    path.display()
                )
            }),
        );
    }

    println!(
        "cargo:rustc-env=PI_PLUGIN_BUILD_FINGERPRINT={:016x}",
        hash.finish()
    );

    if std::env::var_os("CARGO_FEATURE_RATATUI_ABI").is_some() {
        const RATATUI_ABI_STR: &str = "8";
        let mut ratatui_hash = Fnv1a64::new();
        ratatui_hash.field("ratatui-abi", RATATUI_ABI_STR.as_bytes());
        ratatui_hash.field("sdk-version", env!("CARGO_PKG_VERSION").as_bytes());
        ratatui_hash.field("rustc", rustc_version.as_bytes());
        for variable in [
            "TARGET",
            "PROFILE",
            "OPT_LEVEL",
            "DEBUG",
            "CARGO_ENCODED_RUSTFLAGS",
            "CARGO_CFG_PANIC",
            "CARGO_CFG_TARGET_FEATURE",
        ] {
            ratatui_hash.field(
                variable,
                std::env::var(variable).unwrap_or_default().as_bytes(),
            );
        }
        let lock_path = workspace.join("Cargo.lock");
        if lock_path.is_file() {
            let lock_contents = fs::read_to_string(&lock_path).unwrap_or_else(|error| {
                panic!(
                    "failed to read Cargo.lock for Ratatui ABI fingerprint {}: {error}",
                    lock_path.display()
                )
            });
            for pkg_block in
                extract_lock_packages(&lock_contents, &["ratatui-core", "ratatui-widgets"])
            {
                ratatui_hash.field("lock-package", pkg_block.as_bytes());
            }
        }
        let tui_sdk_root = workspace.join("crates/pi-tui-sdk");
        println!("cargo:rerun-if-changed={}", tui_sdk_root.display());
        let mut ratatui_inputs = Vec::new();
        collect_abi_inputs(&tui_sdk_root, &mut ratatui_inputs);
        ratatui_inputs.sort();
        ratatui_inputs.dedup();
        for path in ratatui_inputs {
            println!("cargo:rerun-if-changed={}", path.display());
            let relative = path.strip_prefix(workspace).unwrap_or(&path);
            ratatui_hash.field("path", relative.to_string_lossy().as_bytes());
            ratatui_hash.field(
                "contents",
                &fs::read(&path).unwrap_or_else(|error| {
                    panic!(
                        "failed to read Ratatui ABI fingerprint input {}: {error}",
                        path.display()
                    )
                }),
            );
        }
        println!(
            "cargo:rustc-env=PI_PLUGIN_RATATUI_FINGERPRINT={:016x}",
            ratatui_hash.finish()
        );
        println!("cargo:rustc-env=PI_PLUGIN_RATATUI_ABI_EXPECTED={RATATUI_ABI_STR}");
    } else {
        println!("cargo:rustc-env=PI_PLUGIN_RATATUI_FINGERPRINT=");
        println!("cargo:rustc-env=PI_PLUGIN_RATATUI_ABI_EXPECTED=");
    }
}

fn extract_lock_packages(lock_contents: &str, names: &[&str]) -> Vec<String> {
    let mut blocks = Vec::new();
    for section in lock_contents.split("[[package]]").skip(1) {
        let trimmed = section.trim();
        let name_line = trimmed
            .lines()
            .find(|line| line.trim_start().starts_with("name = "));
        if let Some(line) = name_line
            && names
                .iter()
                .any(|target| line.contains(&format!("\"{target}\"")))
        {
            blocks.push(trimmed.to_string());
        }
    }
    blocks.sort();
    blocks
}

fn collect_abi_inputs(root: &Path, inputs: &mut Vec<PathBuf>) {
    if !root.exists() {
        return;
    }
    if root.is_file() {
        inputs.push(root.to_path_buf());
        return;
    }
    let mut entries = fs::read_dir(root)
        .unwrap_or_else(|error| panic!("failed to scan ABI source {}: {error}", root.display()))
        .map(|entry| {
            entry
                .expect("ABI source directory entry must be readable")
                .path()
        })
        .collect::<Vec<_>>();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            if !matches!(
                path.file_name().and_then(|name| name.to_str()),
                Some("target")
            ) {
                collect_abi_inputs(&path, inputs);
            }
        } else if matches!(
            path.file_name().and_then(|name| name.to_str()),
            Some("Cargo.toml" | "build.rs")
        ) || path.extension().is_some_and(|extension| extension == "rs")
        {
            inputs.push(path);
        }
    }
}

struct Fnv1a64(u64);

impl Fnv1a64 {
    const fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    fn field(&mut self, name: &str, value: &[u8]) {
        self.write(name.as_bytes());
        self.write(&[0]);
        self.write(&(value.len() as u64).to_le_bytes());
        self.write(value);
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u64::from(*byte);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }

    const fn finish(self) -> u64 {
        self.0
    }
}

fn main() {
    host_target();
    if std::env::var_os("CARGO_FEATURE_ABI").is_some() {
        abi_fingerprints();
    }
    if std::env::var_os("CARGO_FEATURE_AUTHORING").is_some() {
        authoring();
    }
}
