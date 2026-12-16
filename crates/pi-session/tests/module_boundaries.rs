use std::fs;
use std::path::{Path, PathBuf};

fn collect_non_test_runtime_sources(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries = fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("failed to read {}: {error}", dir.display()))
        .map(|entry| entry.expect("dir entry"))
        .collect::<Vec<_>>();
    entries.sort_by_key(|entry| entry.path());
    for entry in entries {
        let path = entry.path();
        let file_name = entry.file_name();
        let name = file_name.to_string_lossy();
        if path.is_dir() {
            if name == "tests" {
                continue;
            }
            collect_non_test_runtime_sources(&path, out);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
            if name == "tests.rs" || name.ends_with("_tests.rs") {
                continue;
            }
            out.push(path);
        }
    }
}

#[test]
fn runtime_module_does_not_reference_management() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let runtime_dir = manifest_dir.join("src/runtime");
    let mut files = Vec::new();
    collect_non_test_runtime_sources(&runtime_dir, &mut files);
    assert!(
        !files.is_empty(),
        "expected non-test Rust sources under {}",
        runtime_dir.display()
    );

    let forbidden = [
        "crate::management",
        "management::",
        "WeakPiSession",
        "PiSession",
        "WeakSession",
        "SessionManager",
        "MultiSessionManager",
        "SessionSlot",
        "ManagedOwnerLatch",
    ];

    let mut violations = Vec::new();
    for path in files {
        let content = fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", path.display()));
        let relative = path.strip_prefix(&manifest_dir).unwrap_or(&path);
        for (index, line) in content.lines().enumerate() {
            for token in forbidden {
                if line.contains(token) {
                    violations.push(format!(
                        "{}:{} contains `{token}`: {}",
                        relative.display(),
                        index + 1,
                        line.trim()
                    ));
                }
            }
        }
    }

    assert!(
        violations.is_empty(),
        "src/runtime must not reference management types or modules:\n{}",
        violations.join("\n")
    );
}
