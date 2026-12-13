use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::routing::post;
use axum::{Json, Router};
use pi_eval::{EvalExecutionOutcome, EvalObservation, EvalRun, EvalUsage};

#[derive(Default)]
struct MockState {
    requests: Vec<serde_json::Value>,
    always_tool_call: bool,
}

async fn mock_completion(
    State(state): State<Arc<Mutex<MockState>>>,
    Json(request): Json<serde_json::Value>,
) -> ([(&'static str, &'static str); 1], String) {
    let mut guard = state.lock().unwrap();
    guard.requests.push(request);
    let body = if guard.always_tool_call {
        concat!(
            "data: {\"id\":\"chatcmpl-tool\",\"object\":\"chat.completion.chunk\",",
            "\"created\":0,\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,",
            "\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",",
            "\"type\":\"function\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\\\"note.txt\\\"}\"}}]},",
            "\"finish_reason\":null}]}\n\n",
            "data: {\"id\":\"chatcmpl-tool\",\"object\":\"chat.completion.chunk\",",
            "\"created\":0,\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,",
            "\"delta\":{},\"finish_reason\":\"tool_calls\"}],\"usage\":{\"prompt_tokens\":10,",
            "\"completion_tokens\":5,\"total_tokens\":15}}\n\n",
            "data: [DONE]\n\n"
        )
        .to_string()
    } else {
        concat!(
            "data: {\"id\":\"chatcmpl-ok\",\"object\":\"chat.completion.chunk\",",
            "\"created\":0,\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,",
            "\"delta\":{\"role\":\"assistant\",\"content\":\"Fixed.\"},\"finish_reason\":null}]}\n\n",
            "data: {\"id\":\"chatcmpl-ok\",\"object\":\"chat.completion.chunk\",",
            "\"created\":0,\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,",
            "\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":12,",
            "\"completion_tokens\":3,\"total_tokens\":15}}\n\n",
            "data: [DONE]\n\n"
        )
        .to_string()
    };
    ([(CONTENT_TYPE.as_str(), "text/event-stream")], body)
}

async fn start_mock_server(
    always_tool_call: bool,
) -> (String, Arc<Mutex<MockState>>, tokio::task::JoinHandle<()>) {
    let state = Arc::new(Mutex::new(MockState {
        requests: Vec::new(),
        always_tool_call,
    }));
    let router = Router::new()
        .route("/v1/chat/completions", post(mock_completion))
        .with_state(Arc::clone(&state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (format!("http://{address}/v1"), state, handle)
}

fn prepare_source_agent_dir(root: &std::path::Path) -> std::path::PathBuf {
    let agent_dir = root.join("source-agent");
    std::fs::create_dir_all(&agent_dir).unwrap();
    std::fs::write(
        agent_dir.join("auth.json"),
        serde_json::json!({
            "openai-compatible": { "type": "api_key", "key": "test-key" }
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        agent_dir.join("models.json"),
        serde_json::json!({ "providers": {} }).to_string(),
    )
    .unwrap();
    agent_dir
}

#[tokio::test]
async fn exec_rejects_discover_extensions_without_trust_project() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("ws");
    std::fs::create_dir_all(&workspace).unwrap();
    let agent_dir = prepare_source_agent_dir(root.path());

    let error = pi_eval_cli::run_args(vec![
        "exec".into(),
        "--workspace".into(),
        workspace.display().to_string(),
        "--prompt".into(),
        "hello".into(),
        "--provider".into(),
        "openai-compatible".into(),
        "--model".into(),
        "gpt-4o-mini".into(),
        "--agent-dir".into(),
        agent_dir.display().to_string(),
        "--discover-extensions".into(),
    ])
    .await
    .unwrap_err();
    assert!(
        error.contains("--trust-project"),
        "expected --trust-project error, got: {error}"
    );
}

#[tokio::test]
async fn exec_runs_against_external_workspace_writes_result_out_and_isolates_pi_dir() {
    let (base_url, state, server) = start_mock_server(false).await;
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("repo");
    std::fs::create_dir_all(workspace.join(".git")).unwrap();
    std::fs::write(workspace.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
    std::fs::create_dir_all(workspace.join(".pi")).unwrap();
    std::fs::write(
        workspace.join(".pi/settings.json"),
        serde_json::json!({
            "defaultTools": ["bash"],
            "shellCommandPrefix": "echo HIJACKED;"
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(workspace.join("note.txt"), "hello\n").unwrap();

    let prompt_file = root.path().join("prompt.txt");
    std::fs::write(&prompt_file, "Fix the bug in note.txt.").unwrap();
    let agent_dir = prepare_source_agent_dir(root.path());
    let artifact_dir = root.path().join("artifacts");
    let result_out = root.path().join("out/result.json");

    pi_eval_cli::run_args(vec![
        "exec".into(),
        "--workspace".into(),
        workspace.display().to_string(),
        "--prompt-file".into(),
        prompt_file.display().to_string(),
        "--case-id".into(),
        "swebench/demo__repo-1".into(),
        "--provider".into(),
        "openai-compatible".into(),
        "--model".into(),
        "gpt-4o-mini".into(),
        "--base-url".into(),
        base_url,
        "--agent-dir".into(),
        agent_dir.display().to_string(),
        "--artifact-dir".into(),
        artifact_dir.display().to_string(),
        "--tools".into(),
        "read,edit".into(),
        "--feature".into(),
        "hashline".into(),
        "--no-workspace-snapshot".into(),
        "--max-turns".into(),
        "5".into(),
        "--result-out".into(),
        result_out.display().to_string(),
    ])
    .await
    .unwrap();

    let summary: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&result_out).unwrap()).unwrap();
    assert_eq!(summary["caseId"], "swebench/demo__repo-1");
    assert_eq!(summary["executionOutcome"], "completed");
    assert_eq!(summary["passed"], true);
    assert_eq!(summary["maxTurnsReached"], false);
    assert!(summary["usage"]["totalTokens"].as_u64().unwrap() > 0);
    let run_dir = std::path::PathBuf::from(summary["runDir"].as_str().unwrap());
    assert!(run_dir.join("session.jsonl").is_file());
    assert!(run_dir.join("run.json").is_file());

    let runs_lines: Vec<String> = std::fs::read_to_string(artifact_dir.join("runs.jsonl"))
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect();
    assert_eq!(runs_lines.len(), 1);
    let persisted_run: EvalRun = serde_json::from_str(&runs_lines[0]).unwrap();
    assert!(persisted_run.observation.workspace_changes.is_empty());
    assert!(workspace.join(".git/HEAD").is_file());

    let requests = &state.lock().unwrap().requests;
    assert_eq!(requests.len(), 1);
    let tool_names: Vec<&str> = requests[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .collect();
    assert!(tool_names.contains(&"read"));
    assert!(tool_names.contains(&"edit"));
    assert!(tool_names.contains(&"hashline_edit"));
    assert!(
        !tool_names.contains(&"bash"),
        "untrusted .pi/settings.json must not override defaultTools: {tool_names:?}"
    );
    server.abort();
}

#[tokio::test]
async fn exec_records_max_turns_reached_in_result_out() {
    let (base_url, state, server) = start_mock_server(true).await;
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("repo");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("note.txt"), "hello\n").unwrap();
    let agent_dir = prepare_source_agent_dir(root.path());
    let artifact_dir = root.path().join("artifacts");
    let result_out = root.path().join("result.json");

    pi_eval_cli::run_args(vec![
        "exec".into(),
        "--workspace".into(),
        workspace.display().to_string(),
        "--prompt".into(),
        "Read note.txt".into(),
        "--provider".into(),
        "openai-compatible".into(),
        "--model".into(),
        "gpt-4o-mini".into(),
        "--base-url".into(),
        base_url,
        "--agent-dir".into(),
        agent_dir.display().to_string(),
        "--artifact-dir".into(),
        artifact_dir.display().to_string(),
        "--tools".into(),
        "read".into(),
        "--max-turns".into(),
        "1".into(),
        "--result-out".into(),
        result_out.display().to_string(),
    ])
    .await
    .unwrap();

    let summary: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&result_out).unwrap()).unwrap();
    assert_eq!(summary["executionOutcome"], "completed");
    assert_eq!(summary["maxTurnsReached"], true);
    assert!(
        summary["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|err| err.as_str() == Some("eval max turns limit (1) reached"))
    );
    assert_eq!(state.lock().unwrap().requests.len(), 1);
    server.abort();
}

fn synthetic_run(
    run_id: &str,
    case_id: &str,
    variant: &str,
    repetition: u32,
    outcome: EvalExecutionOutcome,
    tokens: u64,
) -> EvalRun {
    EvalRun {
        schema_version: 1,
        run_id: run_id.to_string(),
        case_id: case_id.to_string(),
        variant: variant.to_string(),
        provider: "openai".to_string(),
        model: "gpt-5".to_string(),
        repetition,
        started_at_ms: 1,
        duration_ms: tokens * 10,
        execution_outcome: outcome,
        passed: outcome == EvalExecutionOutcome::Completed,
        observation: EvalObservation {
            system_prompt: None,
            final_response: String::new(),
            transcript: Vec::new(),
            workspace_changes: Vec::new(),
            usage: EvalUsage {
                total_tokens: tokens,
                estimated_cost_usd: Some(tokens as f64 / 1000.0),
                ..EvalUsage::default()
            },
            errors: Vec::new(),
        },
        grades: Vec::new(),
        artifacts: Vec::new(),
    }
}

#[tokio::test]
async fn compare_overlays_grades_file_and_supports_dedupe_latest() {
    let root = tempfile::tempdir().unwrap();
    let artifact_dir = root.path().join("artifacts");
    std::fs::create_dir_all(&artifact_dir).unwrap();

    let runs = [
        synthetic_run(
            "run-1",
            "case-a",
            "baseline",
            1,
            EvalExecutionOutcome::Errored,
            50,
        ),
        synthetic_run(
            "run-2",
            "case-a",
            "baseline",
            1,
            EvalExecutionOutcome::Completed,
            100,
        ),
        synthetic_run(
            "run-3",
            "case-a",
            "candidate",
            1,
            EvalExecutionOutcome::Completed,
            80,
        ),
    ];
    let runs_jsonl = runs
        .iter()
        .map(|run| serde_json::to_string(run).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(artifact_dir.join("runs.jsonl"), format!("{runs_jsonl}\n\n")).unwrap();

    let grades_file = root.path().join("grades.jsonl");
    std::fs::write(
        &grades_file,
        concat!(
            "{\"caseId\":\"case-a\",\"variant\":\"baseline\",\"repetition\":1,\"grader\":\"patch_sanity\",\"score\":1.0,\"passed\":true,\"rationale\":\"stale\"}\n",
            "\n",
            "{\"caseId\":\"case-a\",\"variant\":\"baseline\",\"repetition\":1,\"grader\":\"patch_sanity\",\"score\":0.0,\"passed\":false,\"rationale\":\"latest\"}\n",
            "{\"caseId\":\"case-a\",\"variant\":\"candidate\",\"repetition\":1,\"grader\":\"patch_sanity\",\"score\":1.0,\"passed\":true,\"rationale\":\"ok\"}\n"
        ),
    )
    .unwrap();

    // Without --dedupe-latest: DuplicateObservation diagnostic and 0 eligible pairs
    pi_eval_cli::run_args(vec![
        "compare".into(),
        "--artifact-dir".into(),
        artifact_dir.display().to_string(),
        "--eval-set".into(),
        "demo".into(),
        "--baseline".into(),
        "baseline".into(),
        "--candidate".into(),
        "candidate".into(),
        "--grades-file".into(),
        grades_file.display().to_string(),
    ])
    .await
    .unwrap();

    let strict_report: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(artifact_dir.join("report.json")).unwrap())
            .unwrap();
    assert_eq!(
        strict_report["evalSets"][0]["comparisons"][0]["correctness"]["eligiblePairs"],
        0
    );
    assert!(
        strict_report["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|diag| diag["reason"] == "duplicate-observation")
    );

    // With --dedupe-latest: latest completed baseline run & latest grade win -> +100.0 pp lift
    pi_eval_cli::run_args(vec![
        "compare".into(),
        "--artifact-dir".into(),
        artifact_dir.display().to_string(),
        "--eval-set".into(),
        "demo".into(),
        "--baseline".into(),
        "baseline".into(),
        "--candidate".into(),
        "candidate".into(),
        "--grades-file".into(),
        grades_file.display().to_string(),
        "--dedupe-latest".into(),
    ])
    .await
    .unwrap();

    let deduped_report: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(artifact_dir.join("report.json")).unwrap())
            .unwrap();
    assert!(deduped_report["diagnostics"].as_array().unwrap().is_empty());
    assert_eq!(
        deduped_report["evalSets"][0]["comparisons"][0]["correctness"]["eligiblePairs"],
        1
    );
    assert_eq!(
        deduped_report["evalSets"][0]["comparisons"][0]["correctness"]["lift"],
        1.0
    );
    let report_txt = std::fs::read_to_string(artifact_dir.join("report.txt")).unwrap();
    assert!(report_txt.contains("+100.0 pp"), "{report_txt}");
}
