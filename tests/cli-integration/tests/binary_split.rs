//! Integration tests for Milestone 1 Task 5:
//! - `pi-cli` dependency tree excludes all daemon/channel/schedule crates
//! - `pi daemon|attach|approve|reject` forwards to `pi-daemon` when present and prints
//!   actionable opt-in installation guidance (`@pi-rs/daemon` / `--with-daemon`) when absent
//! - Thin native `pi-launcher` invokes `pi_rs_native_main` directly via `pi-napi` without Node

use std::path::PathBuf;
use std::process::Command;
use std::sync::Once;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn ensure_thin_launcher_and_napi_built() -> (PathBuf, PathBuf) {
    let launcher_name = if cfg!(windows) {
        "pi-launcher.exe"
    } else {
        "pi-launcher"
    };
    let lib_name = if cfg!(target_os = "macos") {
        "libpi_napi.dylib"
    } else if cfg!(windows) {
        "pi_napi.dll"
    } else {
        "libpi_napi.so"
    };
    let launcher = repo_root().join("target/debug").join(launcher_name);
    let napi_lib = repo_root().join("target/debug").join(lib_name);
    static BUILD_ONCE: Once = Once::new();
    BUILD_ONCE.call_once(|| {
        if !launcher.is_file() || !napi_lib.is_file() {
            let status = Command::new("cargo")
                .current_dir(repo_root())
                .args(["build", "-p", "pi-launcher", "-p", "pi-napi"])
                .status()
                .expect("run cargo build -p pi-launcher -p pi-napi");
            assert!(
                status.success(),
                "cargo build -p pi-launcher -p pi-napi failed"
            );
        }
    });
    (launcher, napi_lib)
}

fn run_thin_pi_in_isolated_dir(args: &[&str], path_env: &std::path::Path) -> std::process::Output {
    let (launcher_src, napi_lib) = ensure_thin_launcher_and_napi_built();
    let isolated_bin = tempfile::tempdir().unwrap();
    let isolated_pi = isolated_bin
        .path()
        .join(if cfg!(windows) { "pi.exe" } else { "pi" });
    std::fs::copy(&launcher_src, &isolated_pi).expect("copy thin launcher into isolated dir");

    Command::new(&isolated_pi)
        .args(args)
        .env("PATH", path_env)
        .env("PI_RS_NATIVE_BINDING", &napi_lib)
        .env_remove("PI_DAEMON_BIN")
        .output()
        .expect("spawn isolated thin pi")
}

#[test]
fn pi_cli_dependency_tree_excludes_daemon_and_forwards_daemon_subcommands() {
    let tree = Command::new("cargo")
        .current_dir(repo_root())
        .args(["tree", "-p", "pi-cli", "--edges", "normal"])
        .output()
        .expect("run cargo tree -p pi-cli");
    assert!(
        tree.status.success(),
        "cargo tree failed: {}",
        String::from_utf8_lossy(&tree.stderr)
    );
    let stdout = String::from_utf8_lossy(&tree.stdout);
    for forbidden in [
        "pi-daemon",
        "pi-daemon-bin",
        "pi-daemon-store",
        "pi-plugin-feishu",
        "pi-plugin-schedule",
        "pi-channel-sdk",
        "axum",
        "croner",
    ] {
        assert!(
            !stdout.contains(forbidden),
            "pi-cli normal dependency tree must not depend on `{forbidden}`"
        );
    }

    // Without pi-daemon in sibling dir or PATH, `pi daemon status` prints actionable opt-in install hint.
    let empty_dir = tempfile::tempdir().unwrap();
    let out = run_thin_pi_in_isolated_dir(&["daemon", "status"], empty_dir.path());
    assert!(
        !out.status.success(),
        "expected non-zero exit when pi-daemon is missing"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("--with-daemon") && stderr.contains("@pi-rs/daemon"),
        "expected actionable opt-in daemon install hint, got stderr={stderr:?}"
    );

    // With a fake pi-daemon in PATH, `pi daemon status --json` forwards argv directly.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let bin_dir = tempfile::tempdir().unwrap();
        let fake_daemon = bin_dir.path().join("pi-daemon");
        std::fs::write(
            &fake_daemon,
            "#!/bin/sh\nprintf 'FORWARDED:%s\\n' \"$*\"\nexit 0\n",
        )
        .unwrap();
        let mut perms = std::fs::metadata(&fake_daemon).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&fake_daemon, perms).unwrap();

        let forwarded =
            run_thin_pi_in_isolated_dir(&["daemon", "status", "--json"], bin_dir.path());
        assert!(
            forwarded.status.success(),
            "expected forwarded pi-daemon exit 0, stderr={}",
            String::from_utf8_lossy(&forwarded.stderr)
        );
        let fwd_stdout = String::from_utf8_lossy(&forwarded.stdout);
        assert!(
            fwd_stdout.contains("FORWARDED:status --json"),
            "expected stripped `daemon` prefix forwarded to pi-daemon, got {fwd_stdout:?}"
        );
    }
}

#[test]
fn thin_launcher_invokes_pi_napi_native_main_directly_without_node() {
    let (launcher, napi_lib) = ensure_thin_launcher_and_napi_built();
    assert!(
        launcher.is_file(),
        "expected built thin launcher at {} (cargo build -p pi-launcher)",
        launcher.display()
    );
    assert!(
        napi_lib.is_file(),
        "expected built pi-napi shared library at {}",
        napi_lib.display()
    );

    let out = Command::new(&launcher)
        .arg("--version")
        .env("PI_RS_NATIVE_BINDING", &napi_lib)
        .output()
        .expect("spawn thin pi-launcher --version");
    assert!(
        out.status.success(),
        "thin launcher --version failed: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.starts_with("pi "),
        "expected `pi <version>` from thin launcher, got {stdout:?}"
    );
}
