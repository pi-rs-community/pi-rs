#[cfg(unix)]
#[tokio::test]
async fn npm_global_root_lookup_is_cached_and_async() {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    use pi_js_plugin::package_manager::{PackageManager, ResolveRequest};

    let root = tempfile::tempdir().unwrap();
    let agent_dir = root.path().join("agent");
    let cwd = root.path().join("project");
    let global_node_modules = root.path().join("global_node_modules");
    let pkg_dir = global_node_modules.join("cached-probe-ext");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&pkg_dir).unwrap();
    fs::write(
        pkg_dir.join("package.json"),
        r#"{"name":"cached-probe-ext","version":"1.0.0","pi":{"extensions":["index.js"]}}"#,
    )
    .unwrap();
    fs::write(pkg_dir.join("index.js"), "export default function() {}\n").unwrap();

    let count_file = root.path().join("npm-call-count.txt");
    let fake_npm = root.path().join("fake-npm.sh");
    fs::write(
        &fake_npm,
        format!(
            "#!/bin/sh\necho x >> \"{}\"\nif [ \"$1\" = \"root\" ] && [ \"$2\" = \"-g\" ]; then\n  printf '%s\\n' \"{}\"\n  exit 0\nfi\nexit 1\n",
            count_file.display(),
            global_node_modules.display()
        ),
    )
    .unwrap();
    let mut perms = fs::metadata(&fake_npm).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&fake_npm, perms).unwrap();

    fs::write(
        agent_dir.join("settings.json"),
        serde_json::json!({
            "npmCommand": [fake_npm.to_string_lossy()],
            "packages": ["npm:cached-probe-ext@1.0.0"]
        })
        .to_string(),
    )
    .unwrap();

    let request = ResolveRequest {
        cwd: cwd.clone(),
        agent_dir: agent_dir.clone(),
        project_trusted: true,
        explicit_sources: Vec::new(),
        discover_extensions: true,
        offline: true,
    };

    let first = PackageManager::new(request.clone())
        .resolve()
        .await
        .unwrap();
    let second = PackageManager::new(request).resolve().await.unwrap();
    assert_eq!(first.extension_paths.len(), 1);
    assert_eq!(second.extension_paths, first.extension_paths);

    let count = fs::read_to_string(&count_file)
        .unwrap_or_default()
        .lines()
        .count();
    assert_eq!(
        count, 1,
        "global npm root lookup must be cached across PackageManager resolutions, got {count} calls"
    );
}
