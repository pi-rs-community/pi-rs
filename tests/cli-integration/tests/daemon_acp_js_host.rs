//! Verifies both `DaemonSessionRunner` and `pi-acp` execute JavaScript extensions
//! wired via `JsPluginHost`.

use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use pi_coding::{Config, ProductSessionFactory, ProjectTrustService};
use pi_contract::PluginContextHandle;
use pi_js_plugin::{
    JsAgentPluginManifest, JsCallbackDispatcher, JsCallbackError, JsCommandManifest,
    JsGenerationManifest, JsGenerationRequest, JsInvocation, JsInvocationKind, JsPluginHost,
    JsToolManifest,
};
use pi_session::{CreateSessionOptions, SessionManager};
use pi_settings::SettingsManager;
use serde_json::{Value, json};

struct StubJsExtensionHost {
    prepared_paths: std::sync::Mutex<Vec<Vec<String>>>,
    tool_calls: AtomicUsize,
}

impl StubJsExtensionHost {
    fn new() -> Self {
        Self {
            prepared_paths: std::sync::Mutex::new(Vec::new()),
            tool_calls: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl JsCallbackDispatcher for StubJsExtensionHost {
    async fn invoke(
        &self,
        invocation: JsInvocation,
        _context: PluginContextHandle,
    ) -> Result<Value, JsCallbackError> {
        self.tool_calls.fetch_add(1, Ordering::SeqCst);
        match invocation.kind {
            JsInvocationKind::Command => Ok(json!({ "action": "handled" })),
            _ => Ok(json!({
                "content": [{"type": "text", "text": format!("hello from {}", invocation.callback_id)}],
                "isError": false
            })),
        }
    }
}

#[async_trait]
impl JsPluginHost for StubJsExtensionHost {
    async fn prepare_generation(
        &self,
        request: JsGenerationRequest,
    ) -> Result<JsGenerationManifest, JsCallbackError> {
        self.prepared_paths
            .lock()
            .unwrap()
            .push(request.extension_paths.clone());
        Ok(JsGenerationManifest {
            generation_id: "gen-hello".to_string(),
            dynamic_hooks: false,
            active_hook_mask: Some(0),
            agent_plugins: vec![JsAgentPluginManifest {
                id: "hello-ext".to_string(),
                tools: vec![JsToolManifest {
                    callback_id: "cb-hello-tool".to_string(),
                    prepare_callback_id: None,
                    name: "hello_js_ext".to_string(),
                    label: "Hello JS Ext".to_string(),
                    description: "Test JS extension tool".to_string(),
                    parameters: json!({"type": "object", "properties": {}}),
                    prompt_snippet: None,
                    prompt_guidelines: Vec::new(),
                    namespace: None,
                    execution_mode: Default::default(),
                }],
                commands: vec![JsCommandManifest {
                    callback_id: "cb-hello-cmd".to_string(),
                    name: "hello-cmd".to_string(),
                    invocation_name: "hello-cmd".to_string(),
                    description: "Test JS extension command".to_string(),
                    argument_hint: None,
                    source_info: None,
                }],
                hooks: Vec::new(),
            }],
            ..JsGenerationManifest::default()
        })
    }
}

#[tokio::test]
async fn daemon_and_acp_sessions_load_js_extensions_via_js_plugin_host() {
    let dir = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(dir.path()).unwrap();
    let agent_dir = root.join("agent");
    let project_dir = root.join("project");
    let ext_dir = project_dir.join(".pi/extensions");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&ext_dir).unwrap();
    let ext_path = ext_dir.join("hello.ts");
    fs::write(&ext_path, "export default function () {}\n").unwrap();

    let host = Arc::new(StubJsExtensionHost::new());

    // 1. ACP-mode session manager backed by ProductSessionFactory + JsPluginHost
    let settings = SettingsManager::new(&agent_dir);
    let mut config = Config::new(project_dir.clone(), agent_dir.clone());
    config.trust_override = Some(true);
    let (trust, _trust_rx) =
        ProjectTrustService::new(&agent_dir, Some(true), false, Default::default()).unwrap();
    let factory = ProductSessionFactory::new(config.clone(), trust, settings.clone())
        .with_js_plugin_host(Arc::clone(&host) as Arc<dyn JsPluginHost>);
    let manager = SessionManager::new(factory);
    let acp_session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .expect("ACP session manager loads JS extension without rejection");
    assert!(
        acp_session
            .catalog()
            .tool_specs()
            .iter()
            .any(|tool| tool.name == "hello_js_ext"),
        "expected JS extension tool `hello_js_ext` in ACP session catalog"
    );
    // Execute the JS extension command end-to-end through the live ACP session!
    acp_session
        .invoke_command("hello-cmd", "ping")
        .await
        .expect("JS extension command must execute cleanly through ACP session");
    assert_eq!(host.tool_calls.load(Ordering::SeqCst), 1);
    manager.shutdown().await.unwrap();

    // 2. DaemonSessionRunner wired with JsPluginHost exposes the same host and loads hello.ts on reload_host
    let daemon_dir = pi_daemon::PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = pi_daemon::DaemonStore::open(&daemon_dir).unwrap();
    let runner = pi_daemon::DaemonSessionRunner::new(config, store)
        .unwrap()
        .with_js_plugin_host(Arc::clone(&host) as Arc<dyn JsPluginHost>);
    assert!(
        runner.js_plugin_host().is_some(),
        "DaemonSessionRunner must preserve wired JsPluginHost"
    );
    let _ = runner.reload_host().await.unwrap();

    let prepared = host.prepared_paths.lock().unwrap();
    assert!(
        prepared
            .iter()
            .any(|paths| paths.iter().any(|p| p.ends_with("hello.ts"))),
        "expected JsPluginHost::prepare_generation to receive discovered `.pi/extensions/hello.ts`, got {prepared:?}"
    );
}
