use std::fs;
use std::path::PathBuf;

use clap::Parser;
use pi_settings::SettingsManager;
use serde_json::json;

use pi_cli::test_support::Cli;
use pi_cli::test_support::{
    ensure_javascript_host_available, javascript_host_required, prepare_session_launch,
    resolve_app_config,
};

fn cli(arguments: &[&str]) -> Cli {
    Cli::try_parse_pi_from(
        arguments
            .iter()
            .map(|argument| (*argument).to_string())
            .collect(),
    )
    .unwrap()
}

#[test]
fn explicit_skills_resolve_from_startup_cwd() {
    let directory = tempfile::tempdir().unwrap();
    let cwd = std::fs::canonicalize(directory.path()).unwrap();
    let absolute = cwd.join("external/SKILL.md");
    let cli = Cli::try_parse_from([
        "pi",
        "--cwd",
        cwd.to_str().unwrap(),
        "--agent-dir",
        cwd.to_str().unwrap(),
        "--skill",
        "library with spaces",
        "--skill",
        absolute.to_str().unwrap(),
        "--skill",
        "~/skills",
    ])
    .unwrap();
    let config = resolve_app_config(&cli).unwrap();
    let home_skill = std::env::var_os("HOME").map_or_else(
        || cwd.join("~/skills"),
        |home| PathBuf::from(home).join("skills"),
    );
    assert_eq!(
        config.explicit_skill_paths,
        [cwd.join("library with spaces"), absolute, home_skill]
    );
}

#[test]
fn acp_session_directory_is_independent_of_model_and_skill_root() {
    let directory = tempfile::tempdir().unwrap();
    let sessions = directory.path().join("investigation-sessions");
    let agent = directory.path().join("agent-resources");
    let cli = Cli::try_parse_from([
        "pi",
        "--acp",
        "--session-dir",
        sessions.to_str().unwrap(),
        "--agent-dir",
        agent.to_str().unwrap(),
        "--cwd",
        directory.path().to_str().unwrap(),
    ])
    .unwrap();
    let config = resolve_app_config(&cli).unwrap();
    assert_eq!(config.session_path.parent(), Some(sessions.as_path()));
    assert_eq!(config.agent_dir, agent);
    assert!(!sessions.exists());

    let cli = Cli::try_parse_from([
        "pi",
        "--session-dir",
        sessions.to_str().unwrap(),
        "--session",
        "explicit.jsonl",
        "--cwd",
        directory.path().to_str().unwrap(),
    ])
    .unwrap();
    assert_eq!(
        resolve_app_config(&cli).unwrap().session_path,
        PathBuf::from("explicit.jsonl")
    );
}

#[test]
fn resolving_a_new_session_does_not_create_its_directory() {
    let directory = tempfile::tempdir().unwrap();
    let session_path = directory.path().join("agent/sessions/new.jsonl");
    let parsed = cli(&[
        "--cwd",
        directory.path().to_str().unwrap(),
        "--agent-dir",
        directory.path().join("agent").to_str().unwrap(),
        "--session",
        session_path.to_str().unwrap(),
        "--base-url",
        "https://example.test/v1",
    ]);

    resolve_app_config(&parsed).unwrap();

    assert!(!session_path.parent().unwrap().exists());
}

#[tokio::test]
async fn default_startup_allocates_a_deferred_project_session() {
    let directory = tempfile::tempdir().unwrap();
    let agent_dir = directory.path().join("agent");
    let parsed = cli(&[
        "--cwd",
        directory.path().to_str().unwrap(),
        "--agent-dir",
        agent_dir.to_str().unwrap(),
    ]);
    let mut config = resolve_app_config(&parsed).unwrap();
    let target = pi_session_jsonl::JsonlSessionRepo::new(agent_dir.join("sessions"))
        .allocate_new(&config.cwd)
        .unwrap();

    let launch = prepare_session_launch(&parsed, &mut config, None)
        .await
        .unwrap();

    assert_eq!(config.session_path.parent(), target.path.parent());
    let id = launch.create_session_id.expect("allocated session ID");
    assert!(
        config
            .session_path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .ends_with(&format!("_{id}.jsonl"))
    );
    assert!(launch.resumed_journal.is_none());
    assert!(!agent_dir.join("sessions").exists());
}

#[tokio::test]
async fn startup_keeps_the_custom_session_directory_without_adding_a_cwd_bucket() {
    let directory = tempfile::tempdir().unwrap();
    let agent_dir = directory.path().join("agent");
    let sessions = directory.path().join("custom-sessions");
    let parsed = cli(&[
        "--cwd",
        directory.path().to_str().unwrap(),
        "--agent-dir",
        agent_dir.to_str().unwrap(),
    ]);
    let mut config = resolve_app_config(&parsed).unwrap();
    let session_dir_override = sessions.to_str();
    config.apply_session_dir_setting(session_dir_override, false);
    let configured_path = config.session_path.clone();

    let launch = prepare_session_launch(&parsed, &mut config, session_dir_override)
        .await
        .unwrap();

    assert_eq!(config.session_path, configured_path);
    assert_eq!(config.session_path.parent(), Some(sessions.as_path()));
    assert!(launch.resumed_journal.is_none());
    assert!(!sessions.exists());
}

#[test]
fn session_dir_setting_rehomes_only_implicit_new_sessions() {
    let directory = tempfile::tempdir().unwrap();
    let cli = Cli::try_parse_from([
        "pi",
        "--cwd",
        directory.path().to_str().unwrap(),
        "--agent-dir",
        directory.path().join("agent").to_str().unwrap(),
    ])
    .unwrap();
    let mut config = resolve_app_config(&cli).unwrap();
    let original_name = config.session_path.file_name().unwrap().to_owned();

    config.apply_session_dir_setting(Some("custom-sessions"), false);

    assert_eq!(
        config.session_path,
        PathBuf::from("custom-sessions").join(original_name)
    );

    let explicit = directory.path().join("explicit.jsonl");
    config.session_path = explicit.clone();
    config.apply_session_dir_setting(Some("ignored"), true);
    assert_eq!(config.session_path, explicit);
}

#[test]
fn mcp_disable_flags_preserve_explicit_javascript_extensions() {
    let no_mcp = Cli::try_parse_from(["pi", "--no-mcp", "-e", "explicit.ts"]).unwrap();
    let config = resolve_app_config(&no_mcp).unwrap();
    assert!(!config.load_mcp_config);
    assert!(config.discover_extensions);
    assert_eq!(config.extensions, ["explicit.ts"]);

    let no_extensions =
        Cli::try_parse_from(["pi", "--no-extensions", "-e", "explicit.ts"]).unwrap();
    let config = resolve_app_config(&no_extensions).unwrap();
    assert!(!config.load_mcp_config);
    assert!(!config.discover_extensions);
    assert_eq!(config.extensions, ["explicit.ts"]);
}

#[test]
fn tools_flag_parses_comma_separated_allowlist() {
    let cli = Cli::try_parse_from(["pi", "--tools", "read,grep"]).unwrap();
    let config = resolve_app_config(&cli).unwrap();
    assert_eq!(
        config.selected_tools,
        Some(vec!["read".to_string(), "grep".to_string()])
    );
}

#[test]
fn ephemeral_mcp_flag_and_env_merge_without_writing_disk() {
    let cli = Cli::try_parse_from([
        "pi",
        "--no-mcp",
        "--mcp-server",
        r#"pie_browser={"url":"http://127.0.0.1:43123/mcp","exposure":"direct"}"#,
    ])
    .unwrap();
    let config = resolve_app_config(&cli).unwrap();
    assert!(!config.load_mcp_config);
    assert_eq!(config.ephemeral_mcp_servers.len(), 1);
    assert_eq!(config.ephemeral_mcp_servers[0].name, "pie_browser");

    let merged = pi_cli::test_support::resolve_ephemeral_mcp_servers(
        Some(
            r#"{"pie_browser":{"url":"http://127.0.0.1:1/mcp"},"extra":{"url":"http://127.0.0.1:2/mcp"}}"#,
        ),
        &[r#"pie_browser={"url":"http://127.0.0.1:99/mcp"}"#.to_owned()],
    )
    .unwrap();
    assert_eq!(merged.len(), 2);
    let browser = merged.iter().find(|s| s.name == "pie_browser").unwrap();
    assert!(browser.config_json.contains(":99/mcp"));
}

#[test]
fn native_adapter_rejects_active_javascript_configuration() {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().join("project");
    let agent_dir = root.path().join("agent");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&agent_dir).unwrap();
    fs::write(
        agent_dir.join("settings.json"),
        serde_json::to_vec(&json!({"packages": ["npm:todo-extension"]})).unwrap(),
    )
    .unwrap();
    let config = resolve_app_config(&cli(&[
        "--cwd",
        cwd.to_str().unwrap(),
        "--agent-dir",
        agent_dir.to_str().unwrap(),
    ]))
    .unwrap();
    let settings = SettingsManager::new(&agent_dir);

    let error = ensure_javascript_host_available(&config, true, false, &settings).unwrap_err();
    assert!(error.contains("native-only Rust adapter"));
    assert!(error.contains("./scripts/pi-dev"));
    assert!(error.contains("--no-extensions"));
    assert!(ensure_javascript_host_available(&config, true, true, &settings).is_ok());

    let disabled = resolve_app_config(&cli(&[
        "--cwd",
        cwd.to_str().unwrap(),
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "--no-extensions",
    ]))
    .unwrap();
    assert!(ensure_javascript_host_available(&disabled, true, false, &settings).is_ok());
}

#[test]
fn workspace_and_add_dir_flags_resolve_preset_cwd_and_extra_roots() {
    let root = tempfile::tempdir().unwrap();
    let root_canonical = fs::canonicalize(root.path()).unwrap();
    let agent_dir = root_canonical.join("agent");
    let service_dir = root_canonical.join("service");
    let extra_dir = root_canonical.join("extra");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&service_dir).unwrap();
    fs::create_dir_all(&extra_dir).unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        serde_json::to_vec(&json!([
            {
                "name": "svc",
                "primaryRoot": service_dir,
                "roots": []
            }
        ]))
        .unwrap(),
    )
    .unwrap();

    let parsed = cli(&[
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "--workspace",
        "svc",
        "--add-dir",
        "../extra",
    ]);
    let config = resolve_app_config(&parsed).unwrap();
    assert_eq!(config.cwd, service_dir);
    assert_eq!(config.workspace_preset.as_deref(), Some("svc"));
    assert_eq!(config.additional_dirs, vec![extra_dir]);
}

#[test]
fn cwd_override_with_workspace_preset_isolates_primary_while_retaining_supplemental_roots() {
    let root = tempfile::tempdir().unwrap();
    let root_canonical = fs::canonicalize(root.path()).unwrap();
    let agent_dir = root_canonical.join("agent");
    let main_repo = root_canonical.join("main-repo");
    let worktree_dir = root_canonical.join("worktree-branch");
    let shared_repo = root_canonical.join("shared-repo");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&main_repo).unwrap();
    fs::create_dir_all(&worktree_dir).unwrap();
    fs::create_dir_all(&shared_repo).unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        serde_json::to_vec(&json!([
            {
                "name": "fullstack",
                "primaryRoot": main_repo,
                "roots": [
                    { "name": "shared", "path": shared_repo }
                ]
            }
        ]))
        .unwrap(),
    )
    .unwrap();

    let parsed = cli(&[
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "--cwd",
        worktree_dir.to_str().unwrap(),
        "--workspace",
        "fullstack",
    ]);
    let config = resolve_app_config(&parsed).unwrap();
    assert_eq!(config.cwd, worktree_dir);
    assert_eq!(config.workspace_preset.as_deref(), Some("fullstack"));

    let resolved = pi_coding::load_coding_workspace(&config).unwrap();
    assert_eq!(resolved.spec.cwd(), worktree_dir.as_path());
    assert_eq!(resolved.spec.primary_root().path, worktree_dir);
    let root_paths: Vec<_> = resolved
        .spec
        .roots()
        .iter()
        .map(|r| r.path.clone())
        .collect();
    assert_eq!(root_paths, vec![worktree_dir, shared_repo]);
}

#[test]
fn workspace_preset_settings_feed_config_and_tui_settings_state() {
    let root = tempfile::tempdir().unwrap();
    let root_canonical = fs::canonicalize(root.path()).unwrap();
    let agent_dir = root_canonical.join("agent");
    let service_dir = root_canonical.join("service");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(service_dir.join(".pi")).unwrap();
    fs::write(
        service_dir.join(".pi/settings.json"),
        serde_json::to_vec(&json!({
            "hideThinkingBlock": true,
            "enabledModels": ["anthropic/claude-sonnet-4-5"]
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        serde_json::to_vec(&json!([
            {
                "name": "svc-fast",
                "primaryRoot": service_dir,
                "settings": {
                    "hideThinkingBlock": true,
                    "enabledModels": ["anthropic/claude-haiku-4-5"],
                    "packages": ["npm:todo-extension"]
                }
            },
            {
                "name": "svc-plain",
                "primaryRoot": service_dir
            }
        ]))
        .unwrap(),
    )
    .unwrap();

    let parsed = cli(&[
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "--workspace",
        "svc-fast",
    ]);
    let config = resolve_app_config(&parsed).unwrap();
    let settings = SettingsManager::new(&agent_dir);
    assert!(javascript_host_required(&config, false, &settings));

    let ui = pi_tui_runtime::settings_view::UiSettingsState::load_with_preset(
        &agent_dir,
        &service_dir,
        true,
        Some("svc-fast"),
    );
    assert!(ui.hide_thinking_block);
    assert_eq!(
        ui.enabled_models.as_deref(),
        Some(&["anthropic/claude-haiku-4-5".to_string()][..])
    );

    // A preset without inline `settings` still skips `<cwd>/.pi/settings.json`.
    let plain_ui = pi_tui_runtime::settings_view::UiSettingsState::load_with_preset(
        &agent_dir,
        &service_dir,
        true,
        Some("svc-plain"),
    );
    assert!(!plain_ui.hide_thinking_block);
    assert_eq!(plain_ui.enabled_models, None);
}

#[tokio::test]
async fn workspace_startup_and_session_id_allocate_inside_workspace_bucket_and_expand_default() {
    let root = tempfile::tempdir().unwrap();
    let root_canonical = fs::canonicalize(root.path()).unwrap();
    let agent_dir = root_canonical.join("agent");
    let repo_dir = root_canonical.join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&repo_dir).unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        serde_json::to_vec(&json!([
            {
                "name": "review",
                "primaryRoot": repo_dir,
                "default": true
            },
            {
                "name": "impl",
                "primaryRoot": repo_dir
            }
        ]))
        .unwrap(),
    )
    .unwrap();

    // `--workspace default` canonicalizes to `review` and allocates inside `--workspace-review--`.
    let default_cli = cli(&[
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "--workspace",
        "default",
    ]);
    let mut default_cfg = resolve_app_config(&default_cli).unwrap();
    assert_eq!(default_cfg.workspace_preset.as_deref(), Some("review"));
    let _ = prepare_session_launch(&default_cli, &mut default_cfg, None)
        .await
        .unwrap();
    assert_eq!(
        default_cfg.session_path.parent(),
        Some(agent_dir.join("sessions/--workspace-review--").as_path())
    );

    // Same `--session-id` across two same-repo presets resolves into separate workspace buckets.
    let review_id_cli = cli(&[
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "--workspace",
        "review",
        "--session-id",
        "shared-id",
    ]);
    let mut review_id_cfg = resolve_app_config(&review_id_cli).unwrap();
    let _ = prepare_session_launch(&review_id_cli, &mut review_id_cfg, None)
        .await
        .unwrap();
    assert_eq!(
        review_id_cfg.session_path.parent(),
        Some(agent_dir.join("sessions/--workspace-review--").as_path())
    );

    let impl_id_cli = cli(&[
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "--workspace",
        "impl",
        "--session-id",
        "shared-id",
    ]);
    let mut impl_id_cfg = resolve_app_config(&impl_id_cli).unwrap();
    let _ = prepare_session_launch(&impl_id_cli, &mut impl_id_cfg, None)
        .await
        .unwrap();
    assert_eq!(
        impl_id_cfg.session_path.parent(),
        Some(agent_dir.join("sessions/--workspace-impl--").as_path())
    );
}

#[test]
fn prompt_template_cli_flags_wire_into_app_config() {
    let root = tempfile::tempdir().unwrap();
    let root_canonical = fs::canonicalize(root.path()).unwrap();
    let agent_dir = root_canonical.join("agent");
    let project_dir = root_canonical.join("project");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&project_dir).unwrap();

    let parsed = cli(&[
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "--cwd",
        project_dir.to_str().unwrap(),
        "-np",
        "--prompt-template",
        "prompts/custom.md",
        "--prompt-template",
        "extra-prompts",
    ]);
    let config = resolve_app_config(&parsed).unwrap();
    assert!(!config.discover_prompt_templates);
    assert_eq!(
        config.explicit_prompt_paths,
        vec![
            project_dir.join("prompts/custom.md"),
            project_dir.join("extra-prompts"),
        ]
    );
}

#[test]
fn skill_cli_flags_wire_into_app_config() {
    let root = tempfile::tempdir().unwrap();
    let root_canonical = fs::canonicalize(root.path()).unwrap();
    let agent_dir = root_canonical.join("agent");
    let project_dir = root_canonical.join("project");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&project_dir).unwrap();

    let parsed = cli(&[
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "--cwd",
        project_dir.to_str().unwrap(),
        "-ns",
        "--skill",
        "skills/custom/SKILL.md",
        "--skill",
        "extra-skills",
    ]);
    let config = resolve_app_config(&parsed).unwrap();
    assert!(!config.discover_skills);
    assert_eq!(
        config.explicit_skill_paths,
        vec![
            project_dir.join("skills/custom/SKILL.md"),
            project_dir.join("extra-skills"),
        ]
    );
}

#[test]
fn native_fast_path_skips_node_exec_without_extensions_and_resolves_handoff_when_required() {
    let root = tempfile::tempdir().unwrap();
    let root_canonical = fs::canonicalize(root.path()).unwrap();
    let agent_dir = root_canonical.join("agent");
    let project_dir = root_canonical.join("project");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&project_dir).unwrap();
    let launcher = root_canonical.join("pi-node-launcher.js");
    fs::write(&launcher, "#!/usr/bin/env node\n").unwrap();

    let settings = SettingsManager::new(&agent_dir);

    // 1. Zero JS extensions configured -> pure Rust fast path (None -> 0 Node processes spawned).
    let zero_ext_cli = cli(&[
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "--cwd",
        project_dir.to_str().unwrap(),
    ]);
    let zero_cfg = resolve_app_config(&zero_ext_cli).unwrap();
    assert!(
        pi_cli::test_support::resolve_js_host_exec_plan(
            &zero_cfg,
            true,
            false,
            &settings,
            Some(&launcher),
            false,
        )
        .is_none(),
        "zero-extension runs must stay pure Rust without spawning Node"
    );

    // 2. Explicit JS extension configured -> native binary resolves Node+NAPI exec handoff.
    let ext_file = project_dir.join("hello.ts");
    fs::write(&ext_file, "export default function() {}").unwrap();
    let with_ext_cli = cli(&[
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "--cwd",
        project_dir.to_str().unwrap(),
        "-e",
        ext_file.to_str().unwrap(),
    ]);
    let with_ext_cfg = resolve_app_config(&with_ext_cli).unwrap();
    let plan = pi_cli::test_support::resolve_js_host_exec_plan(
        &with_ext_cfg,
        true,
        false,
        &settings,
        Some(&launcher),
        false,
    )
    .expect("native binary must resolve Node+NAPI launcher when JS extensions are active");
    assert_eq!(plan.entrypoint, launcher);

    // 3. Already inside Node+NAPI host (`js_host_available = true`) or recursion guard -> None.
    assert!(
        pi_cli::test_support::resolve_js_host_exec_plan(
            &with_ext_cfg,
            true,
            true,
            &settings,
            Some(&launcher),
            false,
        )
        .is_none()
    );
    assert!(
        pi_cli::test_support::resolve_js_host_exec_plan(
            &with_ext_cfg,
            true,
            false,
            &settings,
            Some(&launcher),
            true,
        )
        .is_none()
    );
}
