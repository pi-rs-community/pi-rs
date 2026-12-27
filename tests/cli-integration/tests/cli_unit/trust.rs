use std::fs;

use pi_contract::PresentationMode;
use pi_settings::SettingsManager;

use pi_cli::test_support::{Cli, resolve_app_config};
use pi_cli::test_support::{
    evaluate_noninteractive_project_trust, resolve_project_trust_with_js_host,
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

struct MockProjectTrustHost {
    outcome: pi_js_plugin::JsProjectTrustOutcome,
    requests: std::sync::Mutex<Vec<pi_js_plugin::JsProjectTrustRequest>>,
}

impl MockProjectTrustHost {
    fn new(outcome: pi_js_plugin::JsProjectTrustOutcome) -> Self {
        Self {
            outcome,
            requests: std::sync::Mutex::new(Vec::new()),
        }
    }
}

#[async_trait::async_trait]
impl pi_js_plugin::JsCallbackDispatcher for MockProjectTrustHost {
    async fn invoke(
        &self,
        _invocation: pi_js_plugin::JsInvocation,
        _context: pi_js_plugin::PluginContextHandle,
    ) -> Result<serde_json::Value, pi_js_plugin::JsCallbackError> {
        unreachable!("not used in project_trust tests")
    }
}

#[async_trait::async_trait]
impl pi_js_plugin::JsPluginHost for MockProjectTrustHost {
    async fn prepare_generation(
        &self,
        _request: pi_js_plugin::JsGenerationRequest,
    ) -> Result<pi_js_plugin::JsGenerationManifest, pi_js_plugin::JsCallbackError> {
        unreachable!("not used in project_trust tests")
    }

    async fn evaluate_project_trust(
        &self,
        request: pi_js_plugin::JsProjectTrustRequest,
    ) -> Result<pi_js_plugin::JsProjectTrustOutcome, pi_js_plugin::JsCallbackError> {
        self.requests.lock().unwrap().push(request);
        Ok(self.outcome.clone())
    }
}

#[tokio::test]
async fn project_trust_hook_handles_decisions_persistence_and_fallthrough() {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().join("project");
    let agent_dir = root.path().join("agent");
    let ext_path = root.path().join("global-ext.ts");
    fs::create_dir_all(cwd.join(".pi/skills")).unwrap();
    fs::create_dir_all(&agent_dir).unwrap();
    fs::write(&ext_path, "export default function() {}\n").unwrap();

    let cli_args = cli(&[
        "--cwd",
        cwd.to_str().unwrap(),
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "-e",
        ext_path.to_str().unwrap(),
    ]);
    let config = resolve_app_config(&cli_args).unwrap();
    let settings = SettingsManager::new(&agent_dir);

    // 1. Yes without remember -> trusted=true, does not write trust.json.
    let host_yes = MockProjectTrustHost::new(pi_js_plugin::JsProjectTrustOutcome {
        decision: Some(pi_js_plugin::JsProjectTrustDecision::Yes),
        remember: false,
        errors: Vec::new(),
    });
    let resolved =
        resolve_project_trust_with_js_host(&cli_args, &config, false, &settings, Some(&host_yes))
            .await
            .unwrap();
    assert!(resolved.trusted());
    assert!(!agent_dir.join("trust.json").exists());
    assert_eq!(host_yes.requests.lock().unwrap().len(), 1);
    assert_eq!(
        host_yes.requests.lock().unwrap()[0].mode,
        PresentationMode::Print
    );

    // 2. No with remember=true -> trusted=false and persisted in trust.json.
    let host_no_remember = MockProjectTrustHost::new(pi_js_plugin::JsProjectTrustOutcome {
        decision: Some(pi_js_plugin::JsProjectTrustDecision::No),
        remember: true,
        errors: Vec::new(),
    });
    let resolved = resolve_project_trust_with_js_host(
        &cli_args,
        &config,
        false,
        &settings,
        Some(&host_no_remember),
    )
    .await
    .unwrap();
    assert!(!resolved.trusted());
    assert!(agent_dir.join("trust.json").exists());

    // 3. Undecided (decision=None) falls through to persisted store (false).
    let host_undecided = MockProjectTrustHost::new(pi_js_plugin::JsProjectTrustOutcome::default());
    let resolved = resolve_project_trust_with_js_host(
        &cli_args,
        &config,
        false,
        &settings,
        Some(&host_undecided),
    )
    .await
    .unwrap();
    assert!(!resolved.trusted());

    // Save trusted=true via remember=true, then verify undecided reads true from trust.json.
    let host_yes_remember = MockProjectTrustHost::new(pi_js_plugin::JsProjectTrustOutcome {
        decision: Some(pi_js_plugin::JsProjectTrustDecision::Yes),
        remember: true,
        errors: Vec::new(),
    });
    let resolved = resolve_project_trust_with_js_host(
        &cli_args,
        &config,
        false,
        &settings,
        Some(&host_yes_remember),
    )
    .await
    .unwrap();
    assert!(resolved.trusted());

    let resolved = resolve_project_trust_with_js_host(
        &cli_args,
        &config,
        false,
        &settings,
        Some(&host_undecided),
    )
    .await
    .unwrap();
    assert!(resolved.trusted());

    // 4. trust_override (--approve) skips invoking the JS host.
    let cli_trusted = cli(&[
        "--cwd",
        cwd.to_str().unwrap(),
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "-e",
        ext_path.to_str().unwrap(),
        "--approve",
    ]);
    let trusted_config = resolve_app_config(&cli_trusted).unwrap();
    let host_skipped = MockProjectTrustHost::new(pi_js_plugin::JsProjectTrustOutcome::default());
    let resolved = resolve_project_trust_with_js_host(
        &cli_trusted,
        &trusted_config,
        false,
        &settings,
        Some(&host_skipped),
    )
    .await
    .unwrap();
    assert!(resolved.trusted());
    assert!(host_skipped.requests.lock().unwrap().is_empty());

    // 5. Empty project without trust-requiring resources skips invoking the JS host.
    let empty_cwd = root.path().join("empty");
    fs::create_dir_all(&empty_cwd).unwrap();
    let cli_empty = cli(&[
        "--cwd",
        empty_cwd.to_str().unwrap(),
        "--agent-dir",
        agent_dir.to_str().unwrap(),
        "-e",
        ext_path.to_str().unwrap(),
    ]);
    let empty_config = resolve_app_config(&cli_empty).unwrap();
    let resolved = resolve_project_trust_with_js_host(
        &cli_empty,
        &empty_config,
        false,
        &settings,
        Some(&host_skipped),
    )
    .await
    .unwrap();
    assert!(resolved.trusted());
    assert!(host_skipped.requests.lock().unwrap().is_empty());

    // 6. Non-interactive helper respects saved trust and explicit overrides.
    let (_service, noninteractive_trusted) =
        evaluate_noninteractive_project_trust(&agent_dir, &cwd, None, &settings).unwrap();
    assert!(noninteractive_trusted);
    let (_service, overridden_false) =
        evaluate_noninteractive_project_trust(&agent_dir, &cwd, Some(false), &settings).unwrap();
    assert!(!overridden_false);
}
