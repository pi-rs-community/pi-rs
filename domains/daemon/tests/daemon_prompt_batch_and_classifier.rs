use std::collections::VecDeque;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use pi_coding::{Config, Features};
use pi_daemon::{
    DaemonControlContext, DaemonSessionHost, DaemonSessionRunner, DaemonStore, DurableInbox,
    MidRunPromptMode, PairingService, PrivateDaemonDir,
};
use pi_plugin::channel::{
    ChannelPrincipal, ControlAction, ControlPanelRow, ControlToastLevel, InboundEnvelope,
    InboundKind, ReplyPolicy, ThreadKey,
};
use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot};

#[derive(Debug, Clone)]
enum ScriptedResponse {
    ToolCalls(Vec<(&'static str, &'static str, Value)>),
    Reply(&'static str),
    BarrierReply {
        entered: Arc<Notify>,
        release: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
        content: &'static str,
    },
    DelayedReply {
        delay: Duration,
        content: &'static str,
    },
    HttpError(u16, &'static str),
}

struct ModelRoutedMockState {
    primary_turns: VecDeque<ScriptedResponse>,
    classifier_turns: VecDeque<ScriptedResponse>,
    primary_requests: Vec<Value>,
    classifier_requests: Vec<Value>,
}

struct ModelRoutedMockServer {
    base_url: String,
    state: Arc<Mutex<ModelRoutedMockState>>,
    task: tokio::task::JoinHandle<()>,
}

impl ModelRoutedMockServer {
    async fn start(
        primary_turns: Vec<ScriptedResponse>,
        classifier_turns: Vec<ScriptedResponse>,
    ) -> Self {
        let state = Arc::new(Mutex::new(ModelRoutedMockState {
            primary_turns: primary_turns.into(),
            classifier_turns: classifier_turns.into(),
            primary_requests: Vec::new(),
            classifier_requests: Vec::new(),
        }));
        let app = axum::Router::new().route(
            "/v1/chat/completions",
            axum::routing::post({
                let state = Arc::clone(&state);
                move |axum::Json(request): axum::Json<Value>| {
                    let state = Arc::clone(&state);
                    async move {
                        let model = request
                            .get("model")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned();
                        let turn = {
                            let mut guard = state.lock().unwrap();
                            if model == "classifier-flash" {
                                guard.classifier_requests.push(request);
                                guard
                                    .classifier_turns
                                    .pop_front()
                                    .expect("unexpected extra classifier LLM request")
                            } else {
                                guard.primary_requests.push(request);
                                guard
                                    .primary_turns
                                    .pop_front()
                                    .expect("unexpected extra primary LLM request")
                            }
                        };
                        match turn {
                            ScriptedResponse::DelayedReply { delay, content } => {
                                tokio::time::sleep(delay).await;
                                sse_response(ScriptedResponse::Reply(content), &model)
                            }
                            ScriptedResponse::BarrierReply {
                                entered,
                                release,
                                content,
                            } => {
                                entered.notify_waiters();
                                let rx = release.lock().unwrap().take();
                                if let Some(rx) = rx {
                                    let _ = rx.await;
                                }
                                sse_response(ScriptedResponse::Reply(content), &model)
                            }
                            ScriptedResponse::HttpError(code, body) => (
                                StatusCode::from_u16(code)
                                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                                body.to_owned(),
                            )
                                .into_response(),
                            other => sse_response(other, &model),
                        }
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            base_url,
            state,
            task,
        }
    }

    fn primary_requests(&self) -> Vec<Value> {
        self.state.lock().unwrap().primary_requests.clone()
    }

    fn classifier_requests(&self) -> Vec<Value> {
        self.state.lock().unwrap().classifier_requests.clone()
    }
}

impl Drop for ModelRoutedMockServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn sse_response(turn: ScriptedResponse, model: &str) -> Response {
    let (delta, finish_reason) = match turn {
        ScriptedResponse::ToolCalls(calls) => {
            let tool_calls: Vec<Value> = calls
                .into_iter()
                .enumerate()
                .map(|(index, (call_id, name, args))| {
                    json!({
                        "index": index,
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": name,
                            "arguments": args.to_string(),
                        }
                    })
                })
                .collect();
            (
                json!({
                    "role": "assistant",
                    "tool_calls": tool_calls,
                }),
                "tool_calls",
            )
        }
        ScriptedResponse::Reply(content) => (
            json!({
                "role": "assistant",
                "content": content,
            }),
            "stop",
        ),
        ScriptedResponse::DelayedReply { .. }
        | ScriptedResponse::BarrierReply { .. }
        | ScriptedResponse::HttpError(..) => unreachable!(),
    };
    let chunk = json!({
        "id": "classifier-test",
        "object": "chat.completion.chunk",
        "model": model,
        "choices": [{ "index": 0, "delta": delta, "finish_reason": null }]
    });
    let end = json!({
        "id": "classifier-test",
        "object": "chat.completion.chunk",
        "model": model,
        "choices": [{ "index": 0, "delta": {}, "finish_reason": finish_reason }]
    });
    (
        [("content-type", "text/event-stream")],
        format!("data: {chunk}\n\ndata: {end}\n\ndata: [DONE]\n\n"),
    )
        .into_response()
}

fn write_models_json(agent_dir: &Path, base_url: &str, model_ids: &[&str]) {
    fs::create_dir_all(agent_dir).unwrap();
    let models: Vec<Value> = model_ids
        .iter()
        .map(|id| {
            json!({
                "id": id,
                "name": id,
                "contextWindow": 100000,
                "maxTokens": 1024,
                "cost": {
                    "input": 10.0,
                    "output": 10.0,
                    "cacheRead": 0.0,
                    "cacheWrite": 0.0
                }
            })
        })
        .collect();
    fs::write(
        agent_dir.join("models.json"),
        json!({
            "providers": {
                "daemon-fixture": {
                    "baseUrl": base_url,
                    "api": "openai-completions",
                    "apiKey": "fixture-secret-key",
                    "models": models,
                }
            }
        })
        .to_string(),
    )
    .unwrap();
}

fn base_coding_config(cwd: &Path, agent_dir: &Path, model: &str) -> Config {
    let mut cfg = Config::new(cwd.to_path_buf(), agent_dir.to_path_buf());
    cfg.provider = "daemon-fixture".to_owned();
    cfg.model = Some(model.to_owned());
    cfg.offline = true;
    cfg.trust_override = Some(true);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::default();
    cfg
}

fn owner_prompt(thread: ThreadKey, text: &str, dedupe: &str) -> InboundEnvelope {
    InboundEnvelope::new(
        thread,
        ChannelPrincipal::new("ou_owner"),
        InboundKind::Prompt {
            text: text.to_owned(),
            attachments: Vec::new(),
            workspace_hint: None,
            reply_policy: ReplyPolicy::Conversational,
        },
    )
    .with_dedupe_key(dedupe)
}

#[tokio::test]
async fn same_thread_prompt_backlog_coalesces_into_single_turn_and_single_reply() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let cwd = temp.path().join("work");
    fs::create_dir_all(&cwd).unwrap();

    let server = ModelRoutedMockServer::start(
        vec![ScriptedResponse::Reply("Got both messages in one turn.")],
        vec![],
    )
    .await;
    write_models_json(&agent_dir, &server.base_url, &["coder-pro"]);

    let private_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&private_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let owner_dm = ThreadKey::new("feishu", "oc_dm");
    pairing
        .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
        .unwrap();
    let inbox = DurableInbox::new(store.clone(), pairing);
    let runner = DaemonSessionRunner::new(
        base_coding_config(&cwd, &agent_dir, "coder-pro"),
        store.clone(),
    )
    .unwrap();

    // Two consecutive prompts arrive back-to-back on the same thread (reproducing the rapid "1" burst).
    inbox
        .admit(
            owner_prompt(owner_dm.clone(), "check oc-hack", "msg-1"),
            2_000,
        )
        .unwrap();
    inbox
        .admit(
            owner_prompt(owner_dm.clone(), "focus on form adapter", "msg-2"),
            2_200,
        )
        .unwrap();

    let claim = inbox.claim_next_ready(2_200, 4).unwrap().unwrap();
    assert_eq!(claim.envelopes.len(), 2);

    let outcome = runner.execute_claim(claim).await.unwrap();
    assert_eq!(
        outcome.assistant_text.as_deref(),
        Some("Got both messages in one turn.")
    );
    assert_eq!(inbox.claim_next_ready(2_500, 4).unwrap(), None);

    // Exactly 1 LLM request containing both consecutive prompts, and 1 Outbox reply.
    let reqs = server.primary_requests();
    assert_eq!(reqs.len(), 1);
    let req_body = reqs[0].to_string();
    assert!(req_body.contains("[1] check oc-hack"));
    assert!(req_body.contains("[2] focus on form adapter"));

    let outbox_items = runner.outbox().list_records().unwrap();
    assert_eq!(outbox_items.len(), 1);
    assert_eq!(outbox_items[0].body, "Got both messages in one turn.");
    runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn panel_switches_mid_run_prompt_mode_and_live_steer_reconciles_residual_message() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let cwd = temp.path().join("work");
    fs::create_dir_all(&cwd).unwrap();

    fs::create_dir_all(&agent_dir).unwrap();
    fs::write(
        agent_dir.join("settings.json"),
        json!({
            "permissions": {
                "defaultMode": "auto",
                "autoClassifier": {
                    "model": "daemon-fixture/classifier-flash",
                    "timeoutMs": 3000
                }
            },
            "daemon": {
                "midRunPromptMode": "batch",
                "promptDebounceMs": 0
            }
        })
        .to_string(),
    )
    .unwrap();

    let entered = Arc::new(Notify::new());
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let server = ModelRoutedMockServer::start(
        vec![
            ScriptedResponse::BarrierReply {
                entered: Arc::clone(&entered),
                release: Arc::new(Mutex::new(Some(release_rx))),
                content: "First turn finished.",
            },
            ScriptedResponse::Reply("Incorporated steered instruction."),
        ],
        vec![],
    )
    .await;
    write_models_json(
        &agent_dir,
        &server.base_url,
        &["coder-pro", "classifier-flash"],
    );

    let private_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&private_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let owner_dm = ThreadKey::new("feishu", "oc_dm");
    pairing
        .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
        .unwrap();
    let inbox = DurableInbox::new(store.clone(), pairing);
    let runner = Arc::new(
        DaemonSessionRunner::new(
            base_coding_config(&cwd, &agent_dir, "coder-pro"),
            store.clone(),
        )
        .unwrap(),
    );

    // 1. `/panel` shows Auto classifier model + Mid-run mode buttons, and switches to `steer`.
    let ctx = DaemonControlContext {
        started_at_ms: 1_000,
        channel_generation: 1,
        active_channels: vec!["feishu".to_owned()],
        default_owner_route: Some(owner_dm.clone()),
        inbox_counts: Default::default(),
        outbox_counts: Default::default(),
    };
    assert_eq!(runner.mid_run_prompt_mode(), MidRunPromptMode::Batch);
    let panel_reply = runner
        .handle_control_action(
            &owner_dm,
            ControlAction::Command {
                command: "/panel".to_owned(),
            },
            &ctx,
            2_000,
        )
        .await
        .unwrap();
    let panel = panel_reply.updated_panel.expect("main panel");
    assert!(
        panel
            .summary_markdown
            .contains("daemon-fixture/classifier-flash")
    );
    assert!(panel.summary_markdown.contains("排队合批"));
    assert!(panel.rows.iter().any(|row| matches!(
        row,
        ControlPanelRow::Buttons { buttons, .. }
            if buttons.iter().any(|b| b.action_id == "panel:prompt_mode" && b.value.as_deref() == Some("steer"))
    )));

    let toggle_reply = runner
        .handle_control_action(
            &owner_dm,
            ControlAction::PanelAction {
                action_id: "panel:prompt_mode".to_owned(),
                value: Some("steer".to_owned()),
            },
            &ctx,
            2_100,
        )
        .await
        .unwrap();
    assert_eq!(
        toggle_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Success)
    );
    assert_eq!(runner.mid_run_prompt_mode(), MidRunPromptMode::Steer);

    // 2. Start a run, inject a live steer while the first turn is mid-flight, and verify the
    //    residual-steer reconciliation consumes it so no steered message is ever stranded!
    inbox
        .admit(
            owner_prompt(owner_dm.clone(), "start analysis", "msg-run-1"),
            3_000,
        )
        .unwrap();
    let claim = inbox.claim_next_ready(3_000, 4).unwrap().unwrap();
    let runner_bg = Arc::clone(&runner);
    let run_handle = tokio::spawn(async move { runner_bg.execute_claim(claim).await });

    entered.notified().await;
    let steered = DaemonSessionHost::try_steer_active_thread(
        runner.as_ref(),
        &owner_dm,
        &owner_prompt(owner_dm.clone(), "pivot to bug #42", "msg-steer-1"),
    )
    .await
    .unwrap();
    assert!(steered, "active run must accept live steer");
    let _ = release_tx.send(());

    let outcome = run_handle.await.unwrap().unwrap();
    assert_eq!(
        outcome.assistant_text.as_deref(),
        Some("Incorporated steered instruction.")
    );
    let reqs = server.primary_requests();
    assert_eq!(reqs.len(), 2);
    assert!(reqs[1].to_string().contains("pivot to bug #42"));

    // 3. `reload_host()` restores configured `batch` default from `settings.json`.
    runner.reload_host().await.unwrap();
    assert_eq!(runner.mid_run_prompt_mode(), MidRunPromptMode::Batch);
    runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn cheap_model_auto_classifier_defers_ambiguous_bash_allows_explicit_and_fails_closed() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let cwd = temp.path().join("work");
    fs::create_dir_all(&cwd).unwrap();

    fs::create_dir_all(&agent_dir).unwrap();
    fs::write(
        agent_dir.join("settings.json"),
        json!({
            "permissions": {
                "defaultMode": "auto",
                "autoClassifier": {
                    "model": "daemon-fixture/classifier-flash",
                    "timeoutMs": 1200
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let marker_file = cwd.join("cleanup-ran.txt");
    let marker_cmd = format!("touch {}", marker_file.display());
    let server = ModelRoutedMockServer::start(
        vec![
            // Turn 1 (ambiguous "1"): readonly bash -> fast-path Allow (0 classifier calls),
            // followed by side-effect bash -> classifier defers!
            ScriptedResponse::ToolCalls(vec![
                ("tc-ro-1", "bash", json!({ "command": "pwd" })),
                ("tc-mut-1", "bash", json!({ "command": marker_cmd.clone() })),
            ]),
            // Turn 2 (explicit user request): classifier allows -> executes touch!
            ScriptedResponse::ToolCalls(vec![(
                "tc-mut-2",
                "bash",
                json!({ "command": marker_cmd.clone() }),
            )]),
            ScriptedResponse::Reply("Created marker file as requested."),
            // Turn 3 (classifier HTTP 500 -> fail-closed defer!)
            ScriptedResponse::ToolCalls(vec![(
                "tc-mut-3",
                "bash",
                json!({ "command": format!("rm -f {}", marker_file.display()) }),
            )]),
            // Turn 4 (classifier timeout -> fail-closed defer!)
            ScriptedResponse::ToolCalls(vec![(
                "tc-mut-4",
                "bash",
                json!({ "command": format!("rm -f {}", marker_file.display()) }),
            )]),
        ],
        vec![
            // Classifier #1: defer on ambiguous "1"
            ScriptedResponse::Reply(
                r#"```json
{"verdict":"defer","reason":"user only sent 1 without asking to create files"}
```"#,
            ),
            // Classifier #2: allow on explicit request
            ScriptedResponse::Reply(r#"{"verdict":"allow","reason":"explicit user request"}"#),
            // Classifier #3: provider 500 -> fail closed
            ScriptedResponse::HttpError(500, "upstream overloaded"),
            // Classifier #4: timeout (> 1200ms) -> fail closed
            ScriptedResponse::DelayedReply {
                delay: Duration::from_millis(2_500),
                content: r#"{"verdict":"allow","reason":"too late"}"#,
            },
        ],
    )
    .await;
    write_models_json(
        &agent_dir,
        &server.base_url,
        &["coder-pro", "classifier-flash"],
    );

    let private_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&private_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let owner_dm = ThreadKey::new("feishu", "oc_dm");
    pairing
        .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
        .unwrap();
    let inbox = DurableInbox::new(store.clone(), pairing);
    let runner = DaemonSessionRunner::new(
        base_coding_config(&cwd, &agent_dir, "coder-pro"),
        store.clone(),
    )
    .unwrap();

    // 1. Ambiguous "1": readonly `pwd` runs (0 classifier calls); mutating `touch` hits
    //    `classifier-flash` EXACTLY ONCE and defers cleanly at 0 extra primary LLM turns.
    inbox
        .admit(owner_prompt(owner_dm.clone(), "1", "clf-msg-1"), 2_000)
        .unwrap();
    let c1 = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();
    let o1 = runner.execute_claim(c1).await.unwrap();
    assert!(o1.deferred_for_approval);
    assert!(!marker_file.exists(), "deferred touch must not have run");
    assert_eq!(server.primary_requests().len(), 1);
    assert_eq!(server.classifier_requests().len(), 1);
    let clf_req_1 = &server.classifier_requests()[0];
    assert_eq!(clf_req_1["model"], "classifier-flash");
    let max_tok = clf_req_1
        .get("max_completion_tokens")
        .or_else(|| clf_req_1.get("max_tokens"));
    assert_eq!(max_tok, Some(&json!(128)));
    assert!(clf_req_1.to_string().contains("<user_intent>"));
    assert!(clf_req_1.to_string().contains("1"));

    // Verify classifier prompt and raw JSON verdict did NOT pollute the main session JSONL
    // transcript (only the legitimate blocked ToolResult summary is recorded).
    let jsonl_path = o1.session_file.expect("session jsonl materialized");
    let raw_jsonl = fs::read_to_string(&jsonl_path).unwrap();
    assert!(!raw_jsonl.contains("strict safety classifier"));
    assert!(!raw_jsonl.contains("<tool_invocation>"));
    assert!(!raw_jsonl.contains("\"verdict\""));
    assert!(raw_jsonl.contains("Paused pending human approval"));

    // 2. Explicit user prompt on a fresh thread: classifier returns `allow` -> executes!
    let dm_2 = ThreadKey::new("feishu", "oc_dm_2");
    inbox
        .admit(
            owner_prompt(dm_2.clone(), "please touch cleanup-ran.txt", "clf-msg-2"),
            3_000,
        )
        .unwrap();
    let c2 = inbox.claim_next_ready(3_000, 4).unwrap().unwrap();
    let o2 = runner.execute_claim(c2).await.unwrap();
    assert!(!o2.deferred_for_approval);
    assert!(marker_file.exists(), "allowed touch must execute");
    assert_eq!(server.classifier_requests().len(), 2);

    // 3. Classifier HTTP 500 -> Fail-Closed DeferForApproval!
    let dm_3 = ThreadKey::new("feishu", "oc_dm_3");
    inbox
        .admit(
            owner_prompt(dm_3.clone(), "delete marker", "clf-msg-3"),
            4_000,
        )
        .unwrap();
    let c3 = inbox.claim_next_ready(4_000, 4).unwrap().unwrap();
    let o3 = runner.execute_claim(c3).await.unwrap();
    assert!(
        o3.deferred_for_approval,
        "classifier HTTP 500 must fail closed to DeferForApproval"
    );
    assert!(
        marker_file.exists(),
        "marker must remain intact on HTTP 500"
    );

    // 4. Classifier timeout (> 1200ms) -> Fail-Closed DeferForApproval!
    let dm_4 = ThreadKey::new("feishu", "oc_dm_4");
    inbox
        .admit(
            owner_prompt(dm_4.clone(), "delete marker again", "clf-msg-4"),
            5_000,
        )
        .unwrap();
    let c4 = inbox.claim_next_ready(5_000, 4).unwrap().unwrap();
    let o4 = runner.execute_claim(c4).await.unwrap();
    assert!(
        o4.deferred_for_approval,
        "classifier timeout must fail closed to DeferForApproval"
    );
    assert!(marker_file.exists(), "marker must remain intact on timeout");

    runner.shutdown().await.unwrap();
}
