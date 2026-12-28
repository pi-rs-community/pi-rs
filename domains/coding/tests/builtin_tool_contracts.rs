//! Shared built-in declaration contracts from legacy builtin-tool-strict-mode.
//! Test the native Tool/registry/provider boundary rather than JS wrapper identity.
use pi_provider_core::ProviderRegistriesBuilderExt;
use std::{process::Command, sync::Arc};

use async_trait::async_trait;
use pi_agent::{Agent, AgentOptions, AgentRuntime};
use pi_contract::{
    Plugin, RegisterContext, RegistriesBuilder, Tool, ToolContext, ToolError, ToolUpdateSink,
};
use pi_core::{
    AbortHandle, ConstrainedSampling, PluginId, ToolCallId, ToolDeclaration, ToolResult,
    ToolSchemaStrict, ToolSpec,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn, raw_json_value};
use serde_json::{Value, json, value::RawValue};

fn json_value(raw: &RawValue) -> Value {
    serde_json::from_str(raw.get()).expect("test raw JSON must decode")
}

fn strict_tools() -> Vec<Arc<dyn Tool>> {
    vec![
        Arc::new(pi_coding_tools::read::ReadTool),
        Arc::new(pi_coding_tools::bash::BashTool),
        Arc::new(pi_coding_tools::powershell::PowerShellTool),
        Arc::new(pi_coding_tools::edit::EditTool),
        Arc::new(pi_coding_tools::write::WriteTool),
    ]
}

#[test]
fn builtin_strict_sampling_is_independent_of_the_experimental_environment() {
    const CHILD: &str = "PI_TOOL_PARITY_STRICT_CHILD";
    if std::env::var_os(CHILD).is_none() {
        for experimental in [None, Some("0"), Some("1")] {
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .arg("--exact")
                .arg("builtin_strict_sampling_is_independent_of_the_experimental_environment")
                .env(CHILD, "1")
                .env_remove("PI_EXPERIMENTAL");
            if let Some(value) = experimental {
                command.env("PI_EXPERIMENTAL", value);
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "PI_EXPERIMENTAL={experimental:?}: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    }
    for tool in strict_tools() {
        let spec = tool.spec();
        assert_eq!(
            spec.constrained_sampling,
            Some(ConstrainedSampling::JsonSchema {
                strict: ToolSchemaStrict::Prefer,
            }),
            "{}",
            spec.name
        );
        assert_eq!(
            ToolDeclaration::from(&spec).constrained_sampling,
            spec.constrained_sampling
        );
    }
    for spec in [
        pi_coding_tools::grep::GrepTool.spec(),
        pi_coding_tools::find::FindTool.spec(),
        pi_coding_tools::ls::LsTool.spec(),
    ] {
        assert_eq!(spec.constrained_sampling, None, "{}", spec.name);
    }
    assert_eq!(
        json_value(&pi_coding_tools::read::ReadTool.spec().parameters)["required"],
        json!(["path"])
    );
    assert_eq!(
        json_value(&pi_coding_tools::bash::BashTool.spec().parameters)["required"],
        json!(["command"])
    );
}

struct NonStrictTool(Arc<dyn Tool>);

#[async_trait]
impl Tool for NonStrictTool {
    fn spec(&self) -> ToolSpec {
        let mut spec = self.0.spec();
        spec.constrained_sampling = Some(ConstrainedSampling::Disabled);
        spec
    }

    async fn prepare_arguments(
        &self,
        context: &ToolContext,
        args: Arc<RawValue>,
    ) -> Result<Arc<RawValue>, ToolError> {
        self.0.prepare_arguments(context, args).await
    }

    fn validate_arguments(&self, args: &Arc<RawValue>) -> Result<(), ToolError> {
        self.0.validate_arguments(args)
    }

    async fn execute(
        &self,
        context: ToolContext,
        id: ToolCallId,
        args: Arc<RawValue>,
        updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        self.0.execute(context, id, args, updates).await
    }
}

struct NonStrictPlugin;

#[pi_contract::plugin]
impl Plugin for NonStrictPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("non-strict-builtins")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
        for tool in strict_tools() {
            context.register_tool(Arc::new(NonStrictTool(tool)))?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn explicit_sampling_opt_out_preserves_tool_contract_and_execution() {
    for original in strict_tools() {
        let original_spec = original.spec();
        let tool = NonStrictTool(original.clone());
        let mut expected = original_spec.clone();
        expected.constrained_sampling = Some(ConstrainedSampling::Disabled);
        assert_eq!(tool.spec(), expected);
        assert_eq!(original.spec(), original_spec);
        assert_eq!(
            serde_json::to_value(ToolDeclaration::from(&tool.spec())).unwrap()["constrainedSampling"],
            false
        );
    }
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("sample.txt"), "still works").unwrap();
    let (_, signal) = AbortHandle::new();
    let context = pi_workspace::standalone_tool_context(directory.path(), signal);
    let edit = NonStrictTool(Arc::new(pi_coding_tools::edit::EditTool));
    let arguments = edit
        .prepare_arguments(
            &context,
            raw_json_value(&json!({"path":"sample.txt", "oldText":"still", "newText":"always"})),
        )
        .await
        .unwrap();
    assert_eq!(
        json_value(&arguments)["edits"],
        json!([{"oldText":"still", "newText":"always"}])
    );
    edit.validate_arguments(&arguments).unwrap();
    let (updates, _) = ToolUpdateSink::channel();
    edit.execute(context.clone(), ToolCallId::new("edit"), arguments, updates)
        .await
        .unwrap();
    let (updates, _) = ToolUpdateSink::channel();
    let result = NonStrictTool(Arc::new(pi_coding_tools::read::ReadTool))
        .execute(
            context,
            ToolCallId::new("read"),
            raw_json_value(&json!({"path":"sample.txt"})),
            updates,
        )
        .await
        .unwrap();
    assert_eq!(result.content, ToolResult::text("always works").content);
}

#[tokio::test]
async fn registered_sampling_overrides_survive_active_loadout_and_provider_projection() {
    for active in [
        vec![],
        vec!["read"],
        vec!["read", "bash", "powershell", "edit", "write"],
    ] {
        let provider = Arc::new(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "ok".into(),
        )]));
        let requests = provider.provider();
        let (plugins, providers, registries) = RegistriesBuilder::new()
            .register_plugin_sets(vec![Arc::new(NonStrictPlugin)], vec![provider])
            .unwrap();
        let runtime = Arc::new(AgentRuntime::new(
            1,
            "unchanged system prompt",
            Arc::new(registries),
            Arc::new(plugins),
            Arc::new(providers),
        ));
        let agent = Agent::with_runtime(
            AgentOptions {
                active_tools: active.iter().map(|name| (*name).into()).collect(),
                ..Default::default()
            },
            runtime,
        );
        agent.prompt("declare tools").await.unwrap();
        let request = &requests.requests()[0];
        assert_eq!(request.system_prompt, "unchanged system prompt");
        assert_eq!(
            request
                .tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            active
        );
        assert!(
            request
                .tools
                .iter()
                .all(|tool| tool.constrained_sampling == Some(ConstrainedSampling::Disabled))
        );
    }
}

#[tokio::test]
async fn builtin_coding_tools_declare_expected_replay_policy() {
    use pi_coding::{Config, CreateSessionOptionsWorkspaceExt, Features, Pi, WorkspacePlugin};
    use pi_core::ToolReplay;
    use pi_session::CreateSessionOptions;

    // 1. Direct built-in tool contracts.
    assert_eq!(
        pi_coding_tools::read::ReadTool.replay_policy(),
        ToolReplay::Safe
    );
    assert_eq!(
        pi_coding_tools::grep::GrepTool.replay_policy(),
        ToolReplay::Safe
    );
    assert_eq!(
        pi_coding_tools::find::FindTool.replay_policy(),
        ToolReplay::Safe
    );
    assert_eq!(
        pi_coding_tools::ls::LsTool.replay_policy(),
        ToolReplay::Safe
    );
    assert_eq!(
        pi_plugin_tool_search::tool_search_tool().replay_policy(),
        ToolReplay::Safe
    );

    assert_eq!(
        pi_coding_tools::write::WriteTool.replay_policy(),
        ToolReplay::Never
    );
    assert_eq!(
        pi_coding_tools::edit::EditTool.replay_policy(),
        ToolReplay::Never
    );
    assert_eq!(
        pi_coding_tools::bash::BashTool.replay_policy(),
        ToolReplay::Never
    );
    assert_eq!(
        pi_coding_tools::powershell::PowerShellTool.replay_policy(),
        ToolReplay::Never
    );

    // 2. Full Coding runtime generation (ConfiguredReadPlugin, ConfiguredGrepPlugin,
    // HashlineEditPlugin, ConfiguredCodemodePlugin, ToolSearchPlugin, etc.).
    let directory = tempfile::tempdir().unwrap();
    let agent = directory.path().join("agent");
    let cwd = directory.path().join("project");
    std::fs::create_dir_all(&agent).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::write(
        agent.join("settings.json"),
        r#"{"features":{"hashline":true}}"#,
    )
    .unwrap();

    let mut config = Config::new(cwd.clone(), agent);
    config.features = Features::none();
    config.features.hashline = true;
    config.discover_extensions = false;
    config.trust_override = Some(false);
    let pi = Pi::builder(config).build().unwrap();
    let session = pi
        .sessions()
        .create_session(
            CreateSessionOptions::ephemeral()
                .with_cwd(&cwd)
                .expect("attach test cwd"),
        )
        .await
        .unwrap();
    let tool_infos = session.catalog().tool_infos();

    for safe_name in ["read", "grep", "find", "ls", "tool_search", "codemode"] {
        let info = tool_infos
            .iter()
            .find(|info| info.spec.name == safe_name)
            .unwrap_or_else(|| panic!("expected built-in tool {safe_name}"));
        assert_eq!(
            info.replay,
            ToolReplay::Safe,
            "{safe_name} must declare ToolReplay::Safe"
        );
    }

    for never_name in ["write", "edit", "hashline_edit", "bash", "powershell"] {
        let info = tool_infos
            .iter()
            .find(|info| info.spec.name == never_name)
            .unwrap_or_else(|| panic!("expected built-in tool {never_name}"));
        assert_eq!(
            info.replay,
            ToolReplay::Never,
            "{never_name} must declare ToolReplay::Never"
        );
    }

    // 3. WorkspaceBoundTool wrappers registered by standalone WorkspacePlugin.
    let (_driver, ws_registries) = RegistriesBuilder::new()
        .register_plugins(vec![Arc::new(
            WorkspacePlugin::default().read_write().with_bash(true),
        )])
        .unwrap();
    for safe_name in ["read", "grep", "find", "ls"] {
        assert_eq!(
            ws_registries.tool(safe_name).unwrap().replay_policy(),
            ToolReplay::Safe,
            "WorkspaceBoundTool<{safe_name}> must forward ToolReplay::Safe"
        );
    }
    for never_name in ["write", "edit", "bash"] {
        assert_eq!(
            ws_registries.tool(never_name).unwrap().replay_policy(),
            ToolReplay::Never,
            "WorkspaceBoundTool<{never_name}> must preserve ToolReplay::Never"
        );
    }
}
