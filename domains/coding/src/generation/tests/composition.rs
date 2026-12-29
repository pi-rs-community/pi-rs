#[cfg(feature = "ratatui")]
use pi_tui_sdk::TuiFrozenRegistriesExt;
use std::sync::Arc;

use pi::SubagentRuntime;
use pi::runtime::{PiRuntime, QueueMode, RuntimeError};
use pi::session::{
    self as pi_session, CompactionSettings as SessionCompactionSettings, Session,
    SessionGenerationOverlay, SessionOptions,
};
use pi_core::{ModelId, ProviderId, ThinkingBudgets, ThinkingLevel};
use pi_js_plugin::JsPluginGeneration;
use pi_plugin_manager::loader::NativePlugins;
use pi_settings::{QueueModeSetting, ThinkingLevelSetting};

use super::super::composition::{
    ActiveMemoryFlags, GenerationComponents, RuntimeBuildInput, additional_active_tools,
    prepare_memory,
};
use crate::Config;
use crate::host::FeaturesPlugin;
use crate::host::disk_bridge::load_provider_catalog_config;
use crate::host::settings::{
    GenerationSettings, initial_model_request, session_compaction_settings, settings_queue_mode,
};
use crate::test_support::{app_config, json_value};
use pi::providers::catalog::{
    self as pi_provider_catalog, BuiltinProviderSet, DynamicProviderCandidate,
    DynamicProviderOverlay,
};

fn build_test_runtime(
    config: &Config,
    settings: &GenerationSettings,
    project_trusted: bool,
    native_plugins: &NativePlugins,
    js_generation: Option<&JsPluginGeneration>,
    dynamic_providers: Option<&DynamicProviderCandidate>,
) -> Result<PiRuntime, RuntimeError> {
    build_runtime_with_codex_credentials(
        config,
        settings,
        project_trusted,
        native_plugins,
        js_generation,
        dynamic_providers,
        None,
    )
}

fn build_runtime_with_codex_credentials(
    config: &Config,
    settings: &GenerationSettings,
    project_trusted: bool,
    native_plugins: &NativePlugins,
    js_generation: Option<&JsPluginGeneration>,
    dynamic_providers: Option<&DynamicProviderCandidate>,
    codex_credentials: Option<pi_wire_openai::CodexCredentials>,
) -> Result<PiRuntime, RuntimeError> {
    let catalog_config = load_provider_catalog_config(config, &settings.values, None);
    GenerationComponents {
        features: FeaturesPlugin::new(
            pi_settings::SettingsManager::new(&config.agent_dir),
            pi_settings::SettingsContext::new(&config.cwd, project_trusted),
            config.features,
        ),
        workspace_plugin: crate::host::load_coding_workspace(config)
            .map_err(RuntimeError::Build)?
            .into_plugin(),
        native: native_plugins,
        javascript: js_generation,
        mcp: None,
        memory: None,
        subagents: &SubagentRuntime::default(),
        background_tasks: None,
        budget_service: None,
        budget_origin_override: None,
        is_subagent: false,
        permission_controller: None,
        workspace_cache: None,
    }
    .build_runtime(RuntimeBuildInput {
        config,
        settings,
        catalog_config: Some(&catalog_config),
        runtime_scope: catalog_config.runtime_scope(),
        project_trusted,
        context: Arc::new(pi_contract::UnavailablePluginContext),
        overlay: &SessionGenerationOverlay::default(),
        dynamic_providers,
        builtin_providers: BuiltinProviderSet::prepare_with_overrides(
            &catalog_config,
            codex_credentials,
            None,
        )?,
        cached_model_runtime: None,
        telemetry: pi_telemetry::TelemetryContext::noop(),
        base_tool_lease: None,
        #[cfg(feature = "ratatui")]
        tui_overlay_launcher: pi_tui_sdk::TuiOverlayLauncher::unavailable(),
    })
    .map(|built| built.runtime)
}

async fn build_runtime_with_first_party_memory(
    config: &Config,
    settings: &GenerationSettings,
) -> Result<PiRuntime, RuntimeError> {
    let memory =
        prepare_memory(config, settings, false, None, false, None).map_err(RuntimeError::Build)?;
    let catalog_config = load_provider_catalog_config(config, &settings.values, None);
    GenerationComponents {
        features: FeaturesPlugin::new(
            pi_settings::SettingsManager::new(&config.agent_dir),
            pi_settings::SettingsContext::new(&config.cwd, false),
            config.features,
        ),
        workspace_plugin: crate::host::load_coding_workspace(config)
            .map_err(RuntimeError::Build)?
            .into_plugin(),
        native: &NativePlugins::default(),
        javascript: None,
        mcp: None,
        memory: memory.as_ref(),
        subagents: &SubagentRuntime::default(),
        background_tasks: None,
        budget_service: None,
        budget_origin_override: None,
        is_subagent: false,
        permission_controller: None,
        workspace_cache: None,
    }
    .build_runtime(RuntimeBuildInput {
        config,
        settings,
        catalog_config: Some(&catalog_config),
        runtime_scope: catalog_config.runtime_scope(),
        project_trusted: false,
        context: Arc::new(pi_contract::UnavailablePluginContext),
        overlay: &SessionGenerationOverlay::default(),
        dynamic_providers: None,
        builtin_providers: BuiltinProviderSet::prepare_with_overrides(
            &catalog_config,
            Some(pi_wire_openai::CodexCredentials::default()),
            None,
        )?,
        cached_model_runtime: None,
        telemetry: pi_telemetry::TelemetryContext::noop(),
        base_tool_lease: None,
        #[cfg(feature = "ratatui")]
        tui_overlay_launcher: pi_tui_sdk::TuiOverlayLauncher::unavailable(),
    })
    .map(|built| built.runtime)
}

#[tokio::test]
async fn prepared_memory_is_retained_by_both_runtime_and_session_registrations() {
    for drop_runtime_first in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = app_config(directory.path(), None);
        config.features = crate::Features {
            memory: true,
            ..crate::Features::none()
        };
        let mut settings = GenerationSettings::default();
        settings.values.features.memory = true;
        let (runtime, session_plugins, provider) = {
            let memory = prepare_memory(&config, &settings, false, None, false, None)
                .unwrap()
                .unwrap();
            let memory_arc = memory.as_plugin_arc();
            let provider = Arc::downgrade(&memory_arc);
            drop(memory_arc);
            let components = GenerationComponents {
                features: FeaturesPlugin::new(
                    pi_settings::SettingsManager::new(&config.agent_dir),
                    pi_settings::SettingsContext::new(&config.cwd, false),
                    config.features,
                ),
                workspace_plugin: crate::host::load_coding_workspace(&config)
                    .unwrap()
                    .into_plugin(),
                native: &NativePlugins::default(),
                javascript: None,
                mcp: None,
                memory: Some(&memory),
                subagents: &SubagentRuntime::default(),
                background_tasks: None,
                budget_service: None,
                budget_origin_override: None,
                is_subagent: false,
                permission_controller: None,
                workspace_cache: None,
            };
            let catalog_config = load_provider_catalog_config(&config, &settings.values, None);
            let runtime = components
                .build_runtime(RuntimeBuildInput {
                    config: &config,
                    settings: &settings,
                    catalog_config: Some(&catalog_config),
                    runtime_scope: catalog_config.runtime_scope(),
                    project_trusted: false,
                    context: Arc::new(pi_contract::UnavailablePluginContext),
                    overlay: &SessionGenerationOverlay::default(),
                    dynamic_providers: None,
                    builtin_providers: BuiltinProviderSet::prepare_with_overrides(
                        &catalog_config,
                        Some(pi_wire_openai::CodexCredentials::default()),
                        None,
                    )
                    .unwrap(),
                    cached_model_runtime: None,
                    telemetry: pi_telemetry::TelemetryContext::noop(),
                    base_tool_lease: None,
                    #[cfg(feature = "ratatui")]
                    tui_overlay_launcher: pi_tui_sdk::TuiOverlayLauncher::unavailable(),
                })
                .unwrap()
                .runtime;
            let session_plugins = runtime.plugin_driver();
            // The runtime and this view retain the same driver and prepared provider.
            (runtime, session_plugins, provider)
        };
        assert!(provider.upgrade().is_some());
        if drop_runtime_first {
            drop(runtime);
            assert!(
                provider.upgrade().is_some(),
                "session registrations must retain the same provider"
            );
            drop(session_plugins);
        } else {
            drop(session_plugins);
            assert!(
                provider.upgrade().is_some(),
                "runtime registrations must retain the same provider"
            );
            drop(runtime);
        }
        assert!(
            provider.upgrade().is_none(),
            "component view must not create an extra lifetime owner"
        );
    }
}

#[test]
fn javascript_provider_candidate_is_compiled_into_the_runtime_generation() {
    let directory = tempfile::tempdir().unwrap();
    let overlay = DynamicProviderOverlay::default();
    let candidate = overlay
        .candidate(&[pi_provider_catalog::DynamicProviderSeed::registered(
            "extension-provider",
            serde_json::json!({
                "baseUrl": "https://extension.example/v1",
                "apiKey": "test-key",
                "api": "openai-responses",
                "models": [{
                    "id": "extension-model",
                    "name": "Extension Model",
                    "reasoning": true,
                    "input": ["text"],
                    "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0},
                    "contextWindow": 64000,
                    "maxTokens": 4096
                }]
            }),
        )])
        .unwrap();

    let runtime = build_runtime_with_codex_credentials(
        &app_config(directory.path(), None),
        &GenerationSettings::default(),
        false,
        &NativePlugins::default(),
        None,
        Some(&candidate),
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();
    let model = runtime
        .model(
            &ProviderId::new("extension-provider"),
            &ModelId::new("extension-model"),
        )
        .unwrap();

    assert_eq!(model.name, "Extension Model");
    assert_eq!(model.context_window, 64_000);
    assert_eq!(
        model.base_url.as_deref(),
        Some("https://extension.example/v1")
    );
}

fn jwt(account_id: &str) -> String {
    use base64::Engine;

    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
        serde_json::json!({
            "https://api.openai.com/auth": {"chatgpt_account_id": account_id}
        })
        .to_string(),
    );
    format!("header.{payload}.signature")
}

#[test]
fn tool_search_is_registered_inactive_without_mcp_and_can_be_selected_explicitly() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = app_config(directory.path(), None);
    config.features = crate::Features::none();
    let mut settings = GenerationSettings::default();
    for tools in [
        None,
        Some(vec!["tool_search".to_string()]),
        Some(Vec::new()),
    ] {
        settings.values.default_tools = tools.clone();
        let runtime = build_runtime_with_codex_credentials(
            &config,
            &settings,
            false,
            &NativePlugins::default(),
            None,
            None,
            Some(pi_wire_openai::CodexCredentials::default()),
        )
        .unwrap();
        assert_eq!(
            runtime
                .tool_specs()
                .iter()
                .filter(|tool| tool.name == "tool_search")
                .count(),
            1
        );
        assert_eq!(
            runtime.active_tools(),
            tools.unwrap_or_else(|| ["read", "bash", "edit", "write"]
                .map(str::to_string)
                .to_vec())
        );
        assert!(
            !additional_active_tools(
                &runtime,
                config.effective_features(&settings.values),
                ActiveMemoryFlags::default(),
                false,
                None,
                &[],
            )
            .contains(&"tool_search".to_string())
        );
    }
}

#[test]
fn coding_runtime_omits_schedule_and_tolerates_legacy_schedule_setting() {
    let directory = tempfile::tempdir().expect("tempdir");
    let config = app_config(directory.path(), None);
    std::fs::create_dir_all(&config.agent_dir).expect("mkdir agent_dir");
    std::fs::write(
        config.agent_dir.join("settings.json"),
        r#"{"features":{"schedule":true,"subagents":true}}"#,
    )
    .expect("write settings");
    let manager = pi_settings::SettingsManager::new(&config.agent_dir);
    let loaded = manager.load(&pi_settings::SettingsContext::new(&config.cwd, false));
    assert!(
        loaded.diagnostics().is_empty(),
        "legacy features.schedule must not emit parse errors: {:?}",
        loaded.diagnostics()
    );

    let settings = GenerationSettings {
        values: loaded.effective().clone(),
        ..GenerationSettings::default()
    };
    let runtime = build_runtime_with_codex_credentials(
        &config,
        &settings,
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();
    assert!(!runtime.active_tools().iter().any(|tool| tool == "schedule"));
    assert!(
        !runtime
            .command_specs()
            .iter()
            .any(|command| command.name == "schedule")
    );
    assert!(!directory.path().join("schedule").exists());
}

#[test]
fn product_runtime_registers_the_agent_collaboration_tools() {
    let directory = tempfile::tempdir().unwrap();
    let config = app_config(directory.path(), None);
    let mut settings = GenerationSettings::default();
    settings.values.features.subagents = true;
    let runtime = build_runtime_with_codex_credentials(
        &config,
        &settings,
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();

    for name in [
        "spawn_agent",
        "send_message",
        "followup_task",
        "wait_agent",
        "pause_agent",
        "resume_agent",
        "interrupt_agent",
        "list_agents",
    ] {
        assert!(runtime.active_tools().iter().any(|tool| tool == name));
    }
    assert!(!runtime.active_tools().iter().any(|tool| tool == "subagent"));
    let spec = runtime
        .tool_specs()
        .into_iter()
        .find(|spec| spec.name == "spawn_agent")
        .expect("spawn_agent should be registered");
    let parameters = json_value(&spec.parameters);
    assert_eq!(
        parameters["properties"]["agent"]["enum"],
        serde_json::json!([
            "scout",
            "worker",
            "developer",
            "coder",
            "implementer",
            "develop",
            "reviewer",
            "oracle",
            "advisor",
            "delegate"
        ])
    );
    assert!(parameters.get("oneOf").is_none());
    assert!(parameters["properties"].get("stages").is_none());
}

#[tokio::test]
async fn product_runtime_registers_hermes_memory_tools_commands_and_skills() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(directory.path().join("memory/hermes/skills/deploy-demo")).unwrap();
    std::fs::write(
        directory.path().join("memory.json"),
        r#"{"version": 1, "provider": "hermes"}"#,
    )
    .unwrap();
    std::fs::write(
        directory
            .path()
            .join("memory/hermes/skills/deploy-demo/SKILL.md"),
        "---\nname: deploy-demo\ndescription: Deploy the demo safely\n---\n\n## Procedure\n1. Run tests\n",
    )
    .unwrap();
    let config = app_config(directory.path(), None);
    let mut settings = GenerationSettings::default();
    settings.values.features.memory = true;
    let runtime = build_runtime_with_first_party_memory(&config, &settings)
        .await
        .unwrap();
    assert!(runtime.active_tools().iter().any(|tool| tool == "memory"));
    assert!(
        runtime
            .active_tools()
            .iter()
            .any(|tool| tool == "session_search")
    );
    assert!(
        runtime
            .active_tools()
            .iter()
            .any(|tool| tool == "skill_manage")
    );
    assert!(
        runtime
            .command_specs()
            .iter()
            .any(|command| command.name == "skill:deploy-demo")
    );
    for command in [
        "memory",
        "memory-consolidate",
        "memory-insights",
        "memory-preview-context",
    ] {
        assert!(
            runtime
                .command_specs()
                .iter()
                .any(|registered| registered.name == command),
            "expected Hermes command {command}"
        );
    }
    std::fs::write(
        directory.path().join("memory.json"),
        r#"{"version": 1, "enabled": false}"#,
    )
    .unwrap();
    let disabled = build_runtime_with_first_party_memory(&config, &settings)
        .await
        .unwrap();
    assert!(
        !disabled
            .tool_specs()
            .iter()
            .any(|tool| tool.name == "memory")
    );
    assert!(
        !disabled
            .command_specs()
            .iter()
            .any(|command| command.name.starts_with("memory-"))
    );
}

#[tokio::test]
async fn removed_local_memory_provider_is_rejected() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("memory.json"),
        r#"{"version": 1, "provider": "local"}"#,
    )
    .unwrap();
    let config = app_config(directory.path(), None);
    let mut settings = GenerationSettings::default();
    settings.values.features.memory = true;

    let error = match build_runtime_with_first_party_memory(&config, &settings).await {
        Ok(_) => panic!("the removed local provider must not be accepted"),
        Err(error) => error,
    };

    assert_eq!(
        error.to_string(),
        "runtime build failed: memory.json selects unknown provider local; registered providers: hermes, wiki"
    );
}

#[test]
fn trusted_project_markdown_agents_extend_the_subagent_catalog() {
    let directory = tempfile::tempdir().unwrap();
    let agent_dir = directory.path().join("agent");
    let project = directory.path().join("project");
    std::fs::create_dir_all(project.join(".git")).unwrap();
    std::fs::create_dir_all(project.join(".pi/agents")).unwrap();
    std::fs::write(
        project.join(".pi/agents/project-scout.md"),
        "---\nname: project-scout\ndescription: Project-only scout\nsystemPromptMode: append\n---\nInspect this project.",
    )
    .unwrap();
    let mut config = app_config(&agent_dir, None);
    config.cwd = project;
    let mut settings = GenerationSettings::default();
    settings.values.features.subagents = true;

    let build = |project_trusted| {
        build_runtime_with_codex_credentials(
            &config,
            &settings,
            project_trusted,
            &NativePlugins::default(),
            None,
            None,
            Some(pi_wire_openai::CodexCredentials::default()),
        )
        .unwrap()
    };
    let trusted = build(true);
    let trusted_spec = trusted
        .tool_specs()
        .into_iter()
        .find(|spec| spec.name == "spawn_agent")
        .unwrap();
    let trusted_parameters = json_value(&trusted_spec.parameters);
    assert!(
        trusted_parameters["properties"]["agent"]["enum"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("project-scout"))
    );

    let untrusted = build(false);
    let untrusted_spec = untrusted
        .tool_specs()
        .into_iter()
        .find(|spec| spec.name == "spawn_agent")
        .unwrap();
    let untrusted_parameters = json_value(&untrusted_spec.parameters);
    assert!(
        !untrusted_parameters["properties"]["agent"]["enum"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("project-scout"))
    );
}

#[test]
fn current_settings_configure_runtime_tools_thinking_queues_and_compaction() {
    let directory = tempfile::tempdir().unwrap();
    let config = app_config(directory.path(), None);
    let mut settings = GenerationSettings::default();
    settings.values.default_thinking_level = Some(ThinkingLevelSetting::High);
    settings.values.thinking_budgets = Some(pi_settings::ThinkingBudgetsSettings {
        minimal: Some(111),
        low: None,
        medium: None,
        high: Some(999),
    });
    settings.values.default_tools = Some(vec!["read".to_string(), "not-registered".to_string()]);
    settings.values.steering_mode = QueueModeSetting::All;
    settings.values.follow_up_mode = QueueModeSetting::OneAtATime;
    settings.values.compaction = pi_settings::CompactionSettings {
        enabled: false,
        reserve_tokens: 123,
        keep_recent_tokens: 456,
    };

    let runtime = build_runtime_with_codex_credentials(
        &config,
        &settings,
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();
    let state = runtime.agent().state();

    assert_eq!(state.thinking_level, ThinkingLevel::High);
    assert_eq!(
        runtime.agent().thinking_budgets(),
        Some(ThinkingBudgets {
            minimal: Some(111),
            low: None,
            medium: None,
            high: Some(999),
        })
    );
    assert_eq!(state.active_tools, ["read"]);
    assert_eq!(
        settings_queue_mode(settings.values.steering_mode),
        QueueMode::All
    );
    assert_eq!(
        settings_queue_mode(settings.values.follow_up_mode),
        QueueMode::OneAtATime
    );
    assert_eq!(
        session_compaction_settings(settings.values.compaction),
        SessionCompactionSettings {
            enabled: false,
            reserve_tokens: 123,
            keep_recent_tokens: 456,
        }
    );
}

#[test]
fn codex_catalog_is_registered_even_when_another_provider_is_selected() {
    let directory = tempfile::tempdir().unwrap();
    let config = app_config(directory.path(), None);

    let runtime = build_runtime_with_codex_credentials(
        &config,
        &GenerationSettings::default(),
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();

    assert!(
        runtime
            .model(
                &ProviderId::new("openai-codex"),
                &ModelId::new("gpt-5.6-sol")
            )
            .is_some()
    );
    assert!(runtime.available_models().is_empty());
}

#[test]
fn xai_catalog_is_registered_but_unavailable_without_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let config = app_config(directory.path(), None);

    let runtime = build_runtime_with_codex_credentials(
        &config,
        &GenerationSettings::default(),
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();

    let model = runtime
        .model(&ProviderId::new("xai"), &ModelId::new("grok-4.6"))
        .unwrap();
    assert_eq!(model.context_window, 500_000);
    assert!(
        runtime
            .available_models()
            .iter()
            .all(|model| model.provider != ProviderId::new("xai"))
    );
}

#[test]
fn explicit_xai_selection_uses_cli_credentials_without_duplicate_registration() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = app_config(directory.path(), Some("grok-4.6"));
    config.provider = "xai".to_string();
    config.requested_provider = Some("xai".to_string());
    config.api_key = Some("xai-test-token".to_string());

    let runtime = build_runtime_with_codex_credentials(
        &config,
        &GenerationSettings::default(),
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();

    assert_eq!(runtime.agent().state().provider_id.as_str(), "xai");
    assert_eq!(runtime.agent().state().model_id.as_str(), "grok-4.6");
    assert!(runtime.available_models().iter().any(|model| {
        model.provider == ProviderId::new("xai") && model.id == ModelId::new("grok-4.6")
    }));
}

#[test]
fn stored_google_api_key_registers_and_selects_builtin_catalog() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("auth.json"),
        serde_json::json!({
            "google": {"type": "api_key", "key": "gemini-test-key"}
        })
        .to_string(),
    )
    .unwrap();
    let mut config = app_config(directory.path(), Some("gemini-3.1-pro-preview"));
    config.provider = "google".to_string();
    config.requested_provider = Some("google".to_string());

    let runtime = build_runtime_with_codex_credentials(
        &config,
        &GenerationSettings::default(),
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();

    let model = runtime
        .model(
            &ProviderId::new("google"),
            &ModelId::new("gemini-3.1-pro-preview"),
        )
        .expect("the built-in Google catalog must be registered");
    assert_eq!(model.context_window, 1_048_576);
    assert_eq!(runtime.agent().state().provider_id.as_str(), "google");
    assert!(runtime.available_models().iter().any(|model| {
        model.provider == ProviderId::new("google")
            && model.id == ModelId::new("gemini-3.1-pro-preview")
    }));
}

#[test]
fn expanded_provider_catalogs_use_stored_auth_and_copilot_account_filtering() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("auth.json"),
        serde_json::json!({
            "amazon-bedrock": {"type": "api_key", "key": "bedrock-bearer"},
            "google-vertex": {"type": "api_key", "key": "vertex-key"},
            "mistral": {"type": "api_key", "key": "mistral-key"},
            "openrouter": {
                "type": "oauth",
                "access": "openrouter-key",
                "refresh": "",
                "expires": 9_007_199_254_740_991_f64
            },
            "github-copilot": {
                "type": "oauth",
                "access": "copilot-token",
                "refresh": "github-token",
                "expires": 4_102_444_800_000_f64,
                "availableModelIds": ["gemini-3.8-flash"]
            }
        })
        .to_string(),
    )
    .unwrap();

    let runtime = build_runtime_with_codex_credentials(
        &app_config(directory.path(), None),
        &GenerationSettings::default(),
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();

    for (provider, model) in [
        ("amazon-bedrock", "amazon.nova-2-lite-v1:0"),
        ("azure-openai-responses", "gpt-5.4"),
        ("google-vertex", "gemini-2.5-flash"),
        ("mistral", "mistral-small-latest"),
        ("openrouter", "openai/gpt-5.4"),
        ("github-copilot", "gemini-3.8-flash"),
    ] {
        assert!(
            runtime
                .model(&ProviderId::new(provider), &ModelId::new(model))
                .is_some(),
            "missing {provider}/{model}"
        );
    }
    for provider in [
        "amazon-bedrock",
        "google-vertex",
        "mistral",
        "openrouter",
        "github-copilot",
    ] {
        assert!(
            runtime
                .available_models()
                .iter()
                .any(|model| model.provider == ProviderId::new(provider)),
            "{provider} should be available"
        );
    }
    assert!(
        runtime
            .model(&ProviderId::new("github-copilot"), &ModelId::new("gpt-5.4"))
            .is_none()
    );
}

#[test]
fn anthropic_catalog_is_registered_and_cli_credentials_select_claude() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = app_config(directory.path(), Some("claude-sonnet-4-6"));
    config.provider = "anthropic".to_string();
    config.requested_provider = Some("anthropic".to_string());
    config.api_key = Some("anthropic-test-token".to_string());

    let runtime = build_runtime_with_codex_credentials(
        &config,
        &GenerationSettings::default(),
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();

    assert_eq!(runtime.agent().state().provider_id.as_str(), "anthropic");
    assert_eq!(
        runtime.agent().state().model_id.as_str(),
        "claude-sonnet-4-6"
    );
}

#[test]
fn stored_codex_oauth_credential_makes_the_catalog_available() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("auth.json"),
        serde_json::json!({
            "openai-codex": {
                "type": "oauth",
                "access": jwt("acct-stored"),
                "refresh": "refresh-token",
                "expires": 4_102_444_800_000_f64,
                "accountId": "acct-stored"
            }
        })
        .to_string(),
    )
    .unwrap();
    let mut config = app_config(directory.path(), Some("gpt-5.6-sol"));
    config.provider = "openai-codex".to_string();
    config.requested_provider = Some("openai-codex".to_string());

    let runtime = build_runtime_with_codex_credentials(
        &config,
        &GenerationSettings::default(),
        false,
        &NativePlugins::default(),
        None,
        None,
        None,
    )
    .unwrap();

    assert_eq!(runtime.agent().state().provider_id.as_str(), "openai-codex");
    assert!(runtime.available_models().iter().any(|model| {
        model.provider == ProviderId::new("openai-codex") && model.id == ModelId::new("gpt-5.6-sol")
    }));
}

#[test]
fn openai_codex_provider_loads_its_builtin_model_catalog() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = app_config(directory.path(), Some("gpt-5.6-sol"));
    config.provider = "openai-codex".to_string();
    config.requested_provider = Some("openai-codex".to_string());
    config.base_url = "https://chatgpt.com/backend-api".to_string();

    let runtime = build_runtime_with_codex_credentials(
        &config,
        &GenerationSettings::default(),
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();

    let model = runtime
        .model(
            &ProviderId::new("openai-codex"),
            &ModelId::new("gpt-5.6-sol"),
        )
        .unwrap();
    assert_eq!(model.context_window, 272_000);
    assert_eq!(runtime.agent().state().model_id.as_str(), "gpt-5.6-sol");
}

#[test]
fn models_json_catalog_owns_the_initial_provider_and_model() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("models.json"),
        r#"{
          "providers": {
            "catalog-provider": {
              "baseUrl": "https://catalog.example/v1",
              "api": "openai-completions",
              "apiKey": "test-key",
              "models": [
                { "id": "catalog-first", "name": "Catalog First" },
                { "id": "catalog-requested", "name": "Catalog Requested" }
              ]
            }
          }
        }"#,
    )
    .unwrap();

    let runtime = build_test_runtime(
        &app_config(directory.path(), None),
        &GenerationSettings::default(),
        true,
        &NativePlugins::default(),
        None,
        None,
    )
    .unwrap();
    let state = runtime.agent().state();

    assert_eq!(state.provider_id.as_str(), "catalog-provider");
    assert_eq!(state.model_id.as_str(), "catalog-first");
}

#[test]
fn requested_model_id_resolves_to_its_models_json_provider() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("models.json"),
        r#"{
          "providers": {
            "catalog-provider": {
              "baseUrl": "https://catalog.example/v1",
              "api": "openai-completions",
              "apiKey": "test-key",
              "models": [
                { "id": "catalog-first" },
                { "id": "catalog-requested" }
              ]
            }
          }
        }"#,
    )
    .unwrap();

    let runtime = build_test_runtime(
        &app_config(directory.path(), Some("catalog-requested")),
        &GenerationSettings::default(),
        true,
        &NativePlugins::default(),
        None,
        None,
    )
    .unwrap();
    let state = runtime.agent().state();

    assert_eq!(state.provider_id.as_str(), "catalog-provider");
    assert_eq!(state.model_id.as_str(), "catalog-requested");
}

#[test]
fn missing_models_json_keeps_the_cli_fallback() {
    let directory = tempfile::tempdir().unwrap();

    let runtime = build_runtime_with_codex_credentials(
        &app_config(directory.path(), None),
        &GenerationSettings::default(),
        true,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();
    let state = runtime.agent().state();

    assert_eq!(state.provider_id.as_str(), "openai-compatible");
    assert_eq!(state.model_id.as_str(), "gpt-4o-mini");
}

#[tokio::test]
async fn explicit_model_wins_over_the_model_saved_in_a_resumed_session() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("models.json"),
        r#"{
          "providers": {
            "catalog-provider": {
              "baseUrl": "https://catalog.example/v1",
              "api": "openai-completions",
              "apiKey": "test-key",
              "models": [
                { "id": "alpha" },
                { "id": "beta" }
              ]
            }
          }
        }"#,
    )
    .unwrap();
    let path = directory.path().join("resume.jsonl");
    let settings = GenerationSettings::default();

    pi_session_jsonl::create_jsonl_journal(
        &path,
        crate::SessionHeaderWorkspaceExt::with_cwd(
            pi_session::SessionHeader::new("resume"),
            directory.path(),
        )
        .unwrap(),
        &[],
    )
    .await
    .unwrap();
    let original = Session::open_standalone(
        build_test_runtime(
            &app_config(directory.path(), None),
            &settings,
            true,
            &NativePlugins::default(),
            None,
            None,
        )
        .unwrap(),
        pi_session_jsonl::open_jsonl_journal(&path).await.unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    original
        .config()
        .set_model(ProviderId::new("catalog-provider"), ModelId::new("beta"))
        .await
        .unwrap();
    original.close().await.unwrap();

    let config = app_config(directory.path(), Some("alpha"));
    let resumed = Session::open_standalone(
        build_test_runtime(
            &config,
            &settings,
            true,
            &NativePlugins::default(),
            None,
            None,
        )
        .unwrap(),
        pi_session_jsonl::open_jsonl_journal(&path).await.unwrap(),
        SessionOptions::default().initial_model(initial_model_request(
            config.requested_provider.as_deref(),
            config.model.as_deref(),
            &settings.values,
        )),
    )
    .await
    .unwrap();
    let state = resumed.snapshot().agent;

    assert_eq!(state.provider_id.as_str(), "catalog-provider");
    assert_eq!(state.model_id.as_str(), "alpha");
    resumed.close().await.unwrap();
}

#[tokio::test]
async fn default_tools_replaces_base_tools_while_appending_enabled_feature_tools_without_duplicates()
 {
    let directory = tempfile::tempdir().unwrap();
    let config = app_config(directory.path(), None);

    let mut subagents_and_hashline = GenerationSettings::default();
    subagents_and_hashline.values.default_tools = Some(vec!["grep".to_string()]);
    subagents_and_hashline.values.features.subagents = true;
    subagents_and_hashline.values.features.hashline = true;
    let runtime = build_runtime_with_codex_credentials(
        &config,
        &subagents_and_hashline,
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();
    assert_eq!(
        runtime.active_tools(),
        [
            "grep",
            "hashline_edit",
            "spawn_agent",
            "send_message",
            "followup_task",
            "wait_agent",
            "pause_agent",
            "resume_agent",
            "interrupt_agent",
            "list_agents",
        ]
    );

    // Feature tool names in `defaultTools` neither enable disabled features nor reorder enabled ones.
    let mut disabled_feature_named = GenerationSettings::default();
    disabled_feature_named.values.default_tools =
        Some(vec!["spawn_agent".to_string(), "grep".to_string()]);
    let disabled_runtime = build_runtime_with_codex_credentials(
        &config,
        &disabled_feature_named,
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();
    assert_eq!(disabled_runtime.active_tools(), ["grep"]);

    let mut enabled_feature_named = disabled_feature_named;
    enabled_feature_named.values.features.subagents = true;
    let enabled_runtime = build_runtime_with_codex_credentials(
        &config,
        &enabled_feature_named,
        false,
        &NativePlugins::default(),
        None,
        None,
        Some(pi_wire_openai::CodexCredentials::default()),
    )
    .unwrap();
    assert_eq!(
        enabled_runtime.active_tools(),
        [
            "grep",
            "spawn_agent",
            "send_message",
            "followup_task",
            "wait_agent",
            "pause_agent",
            "resume_agent",
            "interrupt_agent",
            "list_agents",
        ]
    );

    // `defaultTools: []` selects zero ordinary base tools while keeping all enabled feature tools.
    // Default (no `memory.json`) activates `WikiMemory` (`wiki_note_save`), while explicit
    // `"provider": "hermes"` activates the six Hermes memory tools.
    let mut empty_base_all_features = GenerationSettings::default();
    empty_base_all_features.values.default_tools = Some(Vec::new());
    empty_base_all_features.values.features.hashline = true;
    empty_base_all_features.values.features.subagents = true;
    empty_base_all_features.values.features.memory = true;
    let default_memory_runtime =
        build_runtime_with_first_party_memory(&config, &empty_base_all_features)
            .await
            .unwrap();
    assert_eq!(
        default_memory_runtime.active_tools(),
        [
            "hashline_edit",
            "spawn_agent",
            "send_message",
            "followup_task",
            "wait_agent",
            "pause_agent",
            "resume_agent",
            "interrupt_agent",
            "list_agents",
            "session_search",
            "skill_view",
            "skills_list",
            "skill_manage",
            "wiki_note_save",
        ]
    );
    assert!(
        additional_active_tools(
            &default_memory_runtime,
            config.effective_features(&empty_base_all_features.values),
            ActiveMemoryFlags {
                hermes: false,
                wiki_note_save: true,
            },
            false,
            None,
            &[],
        )
        .is_empty(),
        "first-party wiki feature tool must not be treated as a third-party addition on session resume"
    );

    std::fs::create_dir_all(&config.agent_dir).unwrap();
    std::fs::write(
        config.agent_dir.join("memory.json"),
        r#"{"version":1,"provider":"hermes"}"#,
    )
    .unwrap();
    let memory_runtime = build_runtime_with_first_party_memory(&config, &empty_base_all_features)
        .await
        .unwrap();
    assert_eq!(
        memory_runtime.active_tools(),
        [
            "hashline_edit",
            "spawn_agent",
            "send_message",
            "followup_task",
            "wait_agent",
            "pause_agent",
            "resume_agent",
            "interrupt_agent",
            "list_agents",
            "memory",
            "session_search",
            "skill_view",
            "skills_list",
            "skill_manage",
        ]
    );
    assert!(
        additional_active_tools(
            &memory_runtime,
            config.effective_features(&empty_base_all_features.values),
            ActiveMemoryFlags {
                hermes: true,
                wiki_note_save: false,
            },
            false,
            None,
            &[],
        )
        .is_empty(),
        "first-party feature tools must not be treated as third-party additions on session resume"
    );
}

#[test]
fn cli_tool_flags_bound_active_tools_even_when_features_and_plugin_tools_are_enabled() {
    use async_trait::async_trait;
    use pi_contract::{Plugin, RegisterContext, Tool, ToolContext, ToolError, ToolUpdateSink};
    use pi_core::{PluginId, ToolCallId, ToolExecutionMode, ToolResult, ToolSpec};

    struct OverlayToolPlugin;
    #[pi_contract::plugin]
    impl Plugin for OverlayToolPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("overlay-tool-plugin")
        }

        fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
            context.register_tool(Arc::new(OverlayTool))
        }
    }

    struct OverlayTool;
    #[async_trait]
    impl Tool for OverlayTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                output_schema: None,
                constrained_sampling: None,
                name: "custom_overlay_tool".to_string(),
                label: "custom_overlay_tool".to_string(),
                description: "Overlay direct tool".to_string(),
                parameters: crate::test_support::raw_json(
                    &serde_json::json!({"type":"object","properties":{}}),
                ),
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            _context: ToolContext,
            _tool_call_id: ToolCallId,
            _input: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            Ok(ToolResult::text("ok"))
        }
    }

    let directory = tempfile::tempdir().unwrap();
    let overlay = SessionGenerationOverlay::new().with_plugin(|| Arc::new(OverlayToolPlugin));
    let build_with_overlay = |config: &Config, settings: &GenerationSettings| {
        let catalog_config = load_provider_catalog_config(config, &settings.values, None);
        GenerationComponents {
            features: FeaturesPlugin::new(
                pi_settings::SettingsManager::new(&config.agent_dir),
                pi_settings::SettingsContext::new(&config.cwd, false),
                config.features,
            ),
            workspace_plugin: crate::host::load_coding_workspace(config)
                .unwrap()
                .into_plugin(),
            native: &NativePlugins::default(),
            javascript: None,
            mcp: None,
            memory: None,
            subagents: &SubagentRuntime::default(),
            background_tasks: None,
            budget_service: None,
            budget_origin_override: None,
            is_subagent: false,
            permission_controller: None,
            workspace_cache: None,
        }
        .build_runtime(RuntimeBuildInput {
            config,
            settings,
            catalog_config: Some(&catalog_config),
            runtime_scope: catalog_config.runtime_scope(),
            project_trusted: false,
            context: Arc::new(pi_contract::UnavailablePluginContext),
            overlay: &overlay,
            dynamic_providers: None,
            builtin_providers: BuiltinProviderSet::prepare_with_overrides(
                &catalog_config,
                Some(pi_wire_openai::CodexCredentials::default()),
                None,
            )
            .unwrap(),
            cached_model_runtime: None,
            telemetry: pi_telemetry::TelemetryContext::noop(),
            base_tool_lease: None,
            #[cfg(feature = "ratatui")]
            tui_overlay_launcher: pi_tui_sdk::TuiOverlayLauncher::unavailable(),
        })
        .unwrap()
    };

    let mut settings = GenerationSettings::default();
    settings.values.default_tools = Some(vec!["grep".to_string()]);
    settings.values.features.subagents = true;
    settings.values.features.hashline = true;

    // Without CLI overrides, base + enabled features + third-party direct tools are active.
    let base_config = app_config(directory.path(), None);
    let default_built = build_with_overlay(&base_config, &settings);
    assert_eq!(
        default_built.resolved_base_tools.as_deref(),
        Some(&["grep".to_string()][..])
    );
    assert_eq!(
        default_built.runtime.active_tools(),
        [
            "grep",
            "hashline_edit",
            "spawn_agent",
            "send_message",
            "followup_task",
            "wait_agent",
            "pause_agent",
            "resume_agent",
            "interrupt_agent",
            "list_agents",
            "custom_overlay_tool",
        ]
    );

    // `--tools grep` selects only `grep` even when features and third-party plugins are enabled.
    let mut selected_config = app_config(directory.path(), None);
    selected_config.selected_tools = Some(vec!["grep".to_string()]);
    let selected_built = build_with_overlay(&selected_config, &settings);
    assert!(selected_built.resolved_base_tools.is_none());
    assert_eq!(selected_built.runtime.active_tools(), ["grep"]);

    // `--tools spawn_agent` cannot register or activate tools for a disabled feature.
    let mut disabled_feature_settings = GenerationSettings::default();
    disabled_feature_settings.values.features.subagents = false;
    let mut disabled_selected_config = app_config(directory.path(), None);
    disabled_selected_config.selected_tools = Some(vec!["spawn_agent".to_string()]);
    let disabled_selected =
        build_with_overlay(&disabled_selected_config, &disabled_feature_settings);
    assert!(disabled_selected.runtime.active_tools().is_empty());

    // `--no-tools` disables all tools regardless of settings, features, or plugins.
    let mut no_tools_config = app_config(directory.path(), None);
    no_tools_config.disable_tools = true;
    let no_tools_built = build_with_overlay(&no_tools_config, &settings);
    assert!(no_tools_built.resolved_base_tools.is_none());
    assert!(no_tools_built.runtime.active_tools().is_empty());
}

#[test]
fn projects_skill_collision_as_startup_warning() {
    let collision_diag = pi::skills::SkillDiagnostic {
        kind: pi::skills::SkillDiagnosticKind::Collision,
        message: "name \"shared\" collision; winner: /winner/SKILL.md".to_string(),
        path: std::path::PathBuf::from("/loser/SKILL.md"),
        collision: Some(pi::skills::SkillCollision {
            name: "shared".to_string(),
            winner_path: std::path::PathBuf::from("/winner/SKILL.md"),
        }),
    };
    let projected = crate::generation::composition::skill_startup_diagnostic(&collision_diag);
    assert_eq!(projected.category, "Skill warnings");
    assert_eq!(projected.message, "\"shared\" collision:");
    assert_eq!(projected.winner.as_deref(), Some("/winner/SKILL.md"));
    assert_eq!(projected.loser.as_deref(), Some("/loser/SKILL.md"));

    let warning_diag = pi::skills::SkillDiagnostic {
        kind: pi::skills::SkillDiagnosticKind::Warning,
        message: "description is required".to_string(),
        path: std::path::PathBuf::from("/broken/SKILL.md"),
        collision: None,
    };
    let projected_warning = crate::generation::composition::skill_startup_diagnostic(&warning_diag);
    assert_eq!(projected_warning.category, "Skill warnings");
    assert_eq!(projected_warning.message, "description is required");
    assert_eq!(projected_warning.winner, None);
    assert_eq!(projected_warning.loser.as_deref(), Some("/broken/SKILL.md"));
}

#[tokio::test]
async fn test_coding_provider_wiki_mounts_wiki_plugin_and_excludes_hermes_tools_and_skill_roots() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = app_config(directory.path(), None);
    config.features = crate::Features {
        memory: true,
        skills: true,
        ..crate::Features::none()
    };
    std::fs::create_dir_all(&config.agent_dir).unwrap();
    std::fs::write(
        config.agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":true,"provider":"wiki"}"#,
    )
    .unwrap();
    // Place a skill inside Hermes managed global skill dir to confirm Wiki mode does NOT load it
    let hermes_skill_dir = config
        .agent_dir
        .join("memory")
        .join("hermes")
        .join("skills")
        .join("hermes-only-skill");
    std::fs::create_dir_all(&hermes_skill_dir).unwrap();
    std::fs::write(
        hermes_skill_dir.join("SKILL.md"),
        "---\nname: hermes-only-skill\ndescription: Hermes managed skill\n---\n# Body\n",
    )
    .unwrap();

    let mut settings = GenerationSettings::default();
    settings.values.features.memory = true;
    settings.values.features.skills = true;

    let runtime = build_runtime_with_first_party_memory(&config, &settings)
        .await
        .expect("wiki provider runtime should build cleanly");
    let active = runtime.active_tools();
    assert!(
        active.iter().any(|t| t == "wiki_note_save"),
        "wiki_note_save should be active; got {active:?}"
    );
    let registered: Vec<String> = runtime.tool_specs().into_iter().map(|s| s.name).collect();
    for forbidden in ["memory", "memory_search"] {
        assert!(
            !registered.iter().any(|t| t == forbidden),
            "Hermes-only tool `{forbidden}` must not register under provider=wiki"
        );
    }
    assert!(
        registered.iter().any(|t| t == "session_search"),
        "orthogonal session_search must register under provider=wiki"
    );
    assert!(
        registered.iter().any(|t| t == "skill_manage"),
        "skills-owned skill_manage must register under provider=wiki"
    );
    assert!(
        !runtime
            .command_specs()
            .into_iter()
            .any(|cmd| cmd.name == "skill:hermes-only-skill"),
        "Hermes managed skill roots must not load when provider=wiki"
    );
}

#[tokio::test]
async fn test_coding_memory_defaults_to_wiki_and_supports_explicit_hermes_or_disabled() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = app_config(directory.path(), None);
    config.features = crate::Features {
        memory: true,
        skills: true,
        ..crate::Features::none()
    };
    std::fs::create_dir_all(config.agent_dir.join("memory/hermes/skills/hermes-managed")).unwrap();
    std::fs::write(
        config
            .agent_dir
            .join("memory/hermes/skills/hermes-managed/SKILL.md"),
        "---\nname: hermes-managed\ndescription: Managed by Hermes only\n---\nBody\n",
    )
    .unwrap();

    let mut settings = GenerationSettings::default();
    settings.values.features.memory = true;
    settings.values.features.skills = true;

    // 1. Default (no memory.json) activates WikiMemoryPlugin and excludes Hermes tools/skills
    let default_rt = build_runtime_with_first_party_memory(&config, &settings)
        .await
        .expect("default wiki runtime");
    let default_tools: Vec<String> = default_rt
        .tool_specs()
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert!(default_tools.iter().any(|t| t == "wiki_note_save"));
    assert!(default_tools.iter().any(|t| t == "session_search"));
    assert!(default_tools.iter().any(|t| t == "skill_manage"));
    assert!(!default_tools.iter().any(|t| t == "memory"));
    let default_commands: Vec<String> = default_rt
        .command_specs()
        .into_iter()
        .map(|cmd| cmd.name)
        .collect();
    assert!(
        default_commands.iter().any(|name| name == "dream"),
        "WikiMemoryPlugin must register /dream when active"
    );
    assert!(
        !default_commands
            .iter()
            .any(|name| name == "skill:hermes-managed")
    );

    // 2. Explicit `"provider": "hermes"` activates HermesMemoryPlugin
    std::fs::write(
        config.agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":true,"provider":"hermes"}"#,
    )
    .unwrap();
    let hermes_rt = build_runtime_with_first_party_memory(&config, &settings)
        .await
        .expect("explicit hermes runtime");
    let hermes_tools: Vec<String> = hermes_rt.tool_specs().into_iter().map(|s| s.name).collect();
    assert!(hermes_tools.iter().any(|t| t == "memory"));
    assert!(!hermes_tools.iter().any(|t| t == "wiki_note_save"));
    let hermes_commands: Vec<String> = hermes_rt
        .command_specs()
        .into_iter()
        .map(|cmd| cmd.name)
        .collect();
    assert!(
        hermes_commands
            .iter()
            .any(|name| name == "skill:hermes-managed")
    );
    assert!(
        !hermes_commands.iter().any(|name| name == "dream"),
        "Hermes provider must not register Wiki /dream command"
    );

    // 3. Explicit `enabled: false` disables memory completely
    std::fs::write(
        config.agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();
    let disabled_rt = build_runtime_with_first_party_memory(&config, &settings)
        .await
        .expect("disabled memory runtime");
    let disabled_tools: Vec<String> = disabled_rt
        .tool_specs()
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert!(!disabled_tools.iter().any(|t| t == "memory"));
    assert!(!disabled_tools.iter().any(|t| t == "wiki_note_save"));
    assert!(
        !disabled_rt
            .command_specs()
            .into_iter()
            .any(|cmd| cmd.name == "dream"),
        "disabled memory must not register /dream command"
    );
}

#[cfg(feature = "ratatui")]
#[test]
fn ratatui_runtime_registers_builtin_tidy_and_starline_opt_in_with_file_stores() {
    let dir = tempfile::tempdir().unwrap();
    let config = app_config(dir.path(), None);
    let settings = GenerationSettings::default();

    let runtime = build_test_runtime(
        &config,
        &settings,
        false,
        &NativePlugins::default(),
        None,
        None,
    )
    .expect("ratatui runtime should build cleanly");
    let commands: Vec<String> = runtime
        .command_specs()
        .into_iter()
        .map(|cmd| cmd.name)
        .collect();
    assert!(commands.iter().any(|name| name == "tidy"), "{commands:?}");
    assert!(
        commands.iter().any(|name| name == "starline"),
        "{commands:?}"
    );
    assert!(!runtime.registries().tui_registry().is_empty());
    assert!(!config.agent_dir.join("tidy.json").exists());
    assert!(!config.agent_dir.join("starline.json").exists());

    // Global tidy/starline files load while untrusted malformed project files are ignored.
    std::fs::create_dir_all(&config.agent_dir).unwrap();
    std::fs::create_dir_all(config.cwd.join(".pi")).unwrap();
    std::fs::write(
        config.agent_dir.join("tidy.json"),
        r#"{"enabled": true, "style": "frame"}"#,
    )
    .unwrap();
    std::fs::write(
        config.agent_dir.join("starline.json"),
        r#"{"enabled": true, "icons": {"mode": "ascii"}}"#,
    )
    .unwrap();
    std::fs::write(config.cwd.join(".pi").join("tidy.json"), "{broken").unwrap();
    std::fs::write(config.cwd.join(".pi").join("starline.json"), "{broken").unwrap();

    let reloaded = build_test_runtime(
        &config,
        &settings,
        false,
        &NativePlugins::default(),
        None,
        None,
    )
    .expect("untrusted malformed project tidy/starline files must be ignored");
    assert!(!reloaded.registries().tui_registry().is_empty());
}

#[cfg(feature = "ratatui")]
#[test]
fn ratatui_builtin_tidy_and_starline_yield_to_js_commands_when_disabled() {
    struct NoopJsDispatcher;

    #[async_trait::async_trait]
    impl pi_js_plugin::JsCallbackDispatcher for NoopJsDispatcher {
        async fn invoke(
            &self,
            _invocation: pi_js_plugin::JsInvocation,
            _context: pi_contract::PluginContextHandle,
        ) -> Result<serde_json::Value, pi_js_plugin::JsCallbackError> {
            Ok(serde_json::Value::Null)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let config = app_config(dir.path(), None);
    let settings = GenerationSettings::default();
    let manifest = serde_json::from_value(serde_json::json!({
        "generationId": "js-tui-override",
        "agentPlugins": [{
            "id": "js-custom-tui",
            "commands": [
                {
                    "callbackId": "cmd-tidy",
                    "name": "tidy",
                    "invocationName": "tidy",
                    "description": "JS tidy"
                },
                {
                    "callbackId": "cmd-starline",
                    "name": "starline",
                    "invocationName": "starline",
                    "description": "JS starline"
                }
            ]
        }]
    }))
    .unwrap();
    let js_generation = JsPluginGeneration::prepare(manifest, Arc::new(NoopJsDispatcher)).unwrap();

    let runtime = build_test_runtime(
        &config,
        &settings,
        false,
        &NativePlugins::default(),
        Some(&js_generation),
        None,
    )
    .expect("disabled built-in tidy/starline should yield to JS commands without collision");
    let tidy_cmd = runtime
        .command_specs()
        .into_iter()
        .find(|cmd| cmd.name == "tidy")
        .expect("JS /tidy command should be registered");
    assert_eq!(tidy_cmd.description, "JS tidy");
    let starline_cmd = runtime
        .command_specs()
        .into_iter()
        .find(|cmd| cmd.name == "starline")
        .expect("JS /starline command should be registered");
    assert_eq!(starline_cmd.description, "JS starline");

    // Global starline.json omitting "enabled" must still stay disabled and yield to JS /starline,
    // while explicit "enabled": true in global tidy.json activates built-in tidy and collides with JS /tidy.
    std::fs::create_dir_all(&config.agent_dir).unwrap();
    std::fs::write(
        config.agent_dir.join("starline.json"),
        r#"{"icons": {"mode": "ascii"}}"#,
    )
    .unwrap();
    let still_yields = build_test_runtime(
        &config,
        &settings,
        false,
        &NativePlugins::default(),
        Some(&js_generation),
        None,
    )
    .expect("starline.json without enabled=true must still yield to JS /starline");
    assert_eq!(
        still_yields
            .command_specs()
            .into_iter()
            .find(|cmd| cmd.name == "starline")
            .unwrap()
            .description,
        "JS starline"
    );

    // Untrusted .pi/tidy.json enabling tidy must be ignored (still yields to JS /tidy),
    // while trusted .pi/tidy.json enabling tidy activates built-in tidy and stops yielding.
    std::fs::create_dir_all(config.cwd.join(".pi")).unwrap();
    std::fs::write(
        config.cwd.join(".pi").join("tidy.json"),
        r#"{"enabled": true}"#,
    )
    .unwrap();
    let untrusted = build_test_runtime(
        &config,
        &settings,
        false,
        &NativePlugins::default(),
        Some(&js_generation),
        None,
    )
    .expect("untrusted .pi/tidy.json must not enable built-in tidy");
    assert_eq!(
        untrusted
            .command_specs()
            .into_iter()
            .find(|cmd| cmd.name == "tidy")
            .unwrap()
            .description,
        "JS tidy"
    );
    let trusted_collision = build_test_runtime(
        &config,
        &settings,
        true,
        &NativePlugins::default(),
        Some(&js_generation),
        None,
    );
    assert!(
        trusted_collision.is_err(),
        "trusted .pi/tidy.json enabling built-in tidy must stop yielding and collide with JS /tidy"
    );

    // Explicitly enabling global starline.json also stops yielding to JS /starline.
    std::fs::remove_file(config.cwd.join(".pi").join("tidy.json")).unwrap();
    std::fs::write(
        config.agent_dir.join("starline.json"),
        r#"{"enabled": true, "icons": {"mode": "ascii"}}"#,
    )
    .unwrap();
    let enabled_starline_collision = build_test_runtime(
        &config,
        &settings,
        false,
        &NativePlugins::default(),
        Some(&js_generation),
        None,
    );
    assert!(
        enabled_starline_collision.is_err(),
        "global starline.json with enabled=true must activate built-in starline and collide with JS /starline"
    );
}

#[cfg(feature = "ratatui")]
#[test]
fn ratatui_builtin_tidy_and_starline_yield_to_external_native_descriptors() {
    use pi_plugin_manager::loader::NativePluginDescriptor;

    let external = vec![NativePluginDescriptor {
        id: "tidy".to_string(),
        version: "0.2.0".to_string(),
        kind: pi_plugin_manager::native::NativePluginKind::Plugin,
        artifact: std::path::PathBuf::from("/tmp/libtidy.dylib"),
    }];
    assert!(!super::super::composition::should_register_builtin_tui_plugin(&external, "tidy",));
    assert!(super::super::composition::should_register_builtin_tui_plugin(&external, "starline",));
}

#[cfg(not(feature = "ratatui"))]
#[test]
fn headless_runtime_omits_builtin_tidy_and_starline() {
    let dir = tempfile::tempdir().unwrap();
    let config = app_config(dir.path(), None);
    let settings = GenerationSettings::default();
    let runtime = build_test_runtime(
        &config,
        &settings,
        false,
        &NativePlugins::default(),
        None,
        None,
    )
    .expect("headless runtime should build cleanly");
    let commands: Vec<String> = runtime
        .command_specs()
        .into_iter()
        .map(|cmd| cmd.name)
        .collect();
    assert!(!commands.iter().any(|name| name == "tidy"), "{commands:?}");
    assert!(
        !commands.iter().any(|name| name == "starline"),
        "{commands:?}"
    );
}

#[test]
fn bg_task_activates_only_with_detachable_base_tools_or_explicit_selection() {
    let directory = tempfile::tempdir().unwrap();
    let registry = Arc::new(pi_coding_tools::support::background::BackgroundTaskRegistry::new());
    let build = |config: &Config, settings: &GenerationSettings| {
        let catalog_config = load_provider_catalog_config(config, &settings.values, None);
        GenerationComponents {
            features: FeaturesPlugin::new(
                pi_settings::SettingsManager::new(&config.agent_dir),
                pi_settings::SettingsContext::new(&config.cwd, false),
                config.features,
            ),
            workspace_plugin: crate::host::load_coding_workspace(config)
                .unwrap()
                .into_plugin(),
            native: &NativePlugins::default(),
            javascript: None,
            mcp: None,
            memory: None,
            subagents: &SubagentRuntime::default(),
            background_tasks: Some(&registry),
            budget_service: None,
            budget_origin_override: None,
            is_subagent: false,
            permission_controller: None,
            workspace_cache: None,
        }
        .build_runtime(RuntimeBuildInput {
            config,
            settings,
            catalog_config: Some(&catalog_config),
            runtime_scope: catalog_config.runtime_scope(),
            project_trusted: false,
            context: Arc::new(pi_contract::UnavailablePluginContext),
            overlay: &SessionGenerationOverlay::default(),
            dynamic_providers: None,
            builtin_providers: pi::providers::catalog::BuiltinProviderSet::prepare_with_overrides(
                &catalog_config,
                Some(pi_wire_openai::CodexCredentials::default()),
                None,
            )
            .unwrap(),
            cached_model_runtime: None,
            telemetry: pi_telemetry::TelemetryContext::noop(),
            base_tool_lease: None,
            #[cfg(feature = "ratatui")]
            tui_overlay_launcher: pi_tui_sdk::TuiOverlayLauncher::unavailable(),
        })
        .unwrap()
    };

    let base_config = app_config(directory.path(), None);

    // Default base tools include `bash`, so `bg_task` is activated alongside them
    // and stays classified as first-party (not a third-party addition on resume).
    let default_settings = GenerationSettings::default();
    let default_built = build(&base_config, &default_settings);
    assert_eq!(
        default_built.runtime.active_tools(),
        ["read", "bash", "edit", "write", "bg_task"]
    );
    assert!(
        additional_active_tools(
            &default_built.runtime,
            base_config.effective_features(&default_settings.values),
            ActiveMemoryFlags::default(),
            true,
            None,
            &[],
        )
        .is_empty()
    );

    // Restricted presets without `bash`/`powershell`/`codemode` must not leak `bg_task`.
    let mut read_only = GenerationSettings::default();
    read_only.values.default_tools = Some(vec!["read".into(), "grep".into()]);
    let read_only_built = build(&base_config, &read_only);
    assert_eq!(read_only_built.runtime.active_tools(), ["read", "grep"]);

    // Explicit `defaultTools` with any detachable tool (`codemode`, `bash`, `powershell`)
    // automatically pairs with `bg_task`.
    let mut with_codemode = GenerationSettings::default();
    with_codemode.values.default_tools = Some(vec!["read".into(), "codemode".into()]);
    let codemode_built = build(&base_config, &with_codemode);
    assert_eq!(
        codemode_built.runtime.active_tools(),
        ["read", "codemode", "bg_task"]
    );

    // Explicit CLI `--tools` selection remains exact.
    let mut cli_bash_only = app_config(directory.path(), None);
    cli_bash_only.selected_tools = Some(vec!["bash".into()]);
    assert_eq!(
        build(&cli_bash_only, &default_settings)
            .runtime
            .active_tools(),
        ["bash"]
    );
    let mut cli_with_bg = app_config(directory.path(), None);
    cli_with_bg.selected_tools = Some(vec!["bash".into(), "bg_task".into()]);
    assert_eq!(
        build(&cli_with_bg, &default_settings)
            .runtime
            .active_tools(),
        ["bash", "bg_task"]
    );
}
