use std::collections::VecDeque;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::response::IntoResponse;
use pi_coding::{Config, Features};
use pi_daemon::{
    DaemonControlContext, DaemonSessionHost, DaemonSessionRunner, DaemonStore, DreamOutcomeStatus,
    DurableInbox, OwnerPermissionMode, PairingService, PermissionConfig, PermissionRuleSet,
    PrivateDaemonDir, WorkspaceEnterMode,
};
use pi_plugin::channel::{
    ChannelLogLevel, ChannelLogSink, ChannelPrincipal, ControlAction, ControlPanelRow,
    ControlToastLevel, InboundEnvelope, InboundKind, ReplyPolicy, ThreadKey,
};
use pi_plugin_workspace::NamedWorkspacePreset;
use pi_session_jsonl::read_jsonl;
use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot};

#[derive(Debug, Clone)]
enum ScriptedTurn {
    ToolCalls(Vec<(&'static str, &'static str, Value)>),
    Reply(&'static str),
    DelayedReply {
        delay: Duration,
        content: &'static str,
    },
    BarrierReply {
        entered: Arc<Notify>,
        release: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
        content: &'static str,
    },
}

struct MockOpenAiState {
    turns: VecDeque<ScriptedTurn>,
    captured_requests: Vec<Value>,
}

struct MockOpenAiServer {
    base_url: String,
    state: Arc<Mutex<MockOpenAiState>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockOpenAiServer {
    async fn start(turns: Vec<ScriptedTurn>) -> Self {
        let state = Arc::new(Mutex::new(MockOpenAiState {
            turns: turns.into(),
            captured_requests: Vec::new(),
        }));
        let app = axum::Router::new().route(
            "/v1/chat/completions",
            axum::routing::post({
                let state = Arc::clone(&state);
                move |axum::Json(request): axum::Json<Value>| {
                    let state = Arc::clone(&state);
                    async move {
                        let turn = {
                            let mut guard = state.lock().unwrap();
                            guard.captured_requests.push(request);
                            guard
                                .turns
                                .pop_front()
                                .expect("unexpected extra LLM request in control panel test")
                        };
                        match turn {
                            ScriptedTurn::DelayedReply { delay, content } => {
                                tokio::time::sleep(delay).await;
                                sse_response(ScriptedTurn::Reply(content))
                            }
                            ScriptedTurn::BarrierReply {
                                entered,
                                release,
                                content,
                            } => {
                                entered.notify_waiters();
                                let rx = release.lock().unwrap().take();
                                if let Some(rx) = rx {
                                    let _ = rx.await;
                                }
                                sse_response(ScriptedTurn::Reply(content))
                            }
                            other => sse_response(other),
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

    fn request_count(&self) -> usize {
        self.state.lock().unwrap().captured_requests.len()
    }

    fn captured_requests(&self) -> Vec<Value> {
        self.state.lock().unwrap().captured_requests.clone()
    }
}

impl Drop for MockOpenAiServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn sse_response(turn: ScriptedTurn) -> impl IntoResponse {
    let (delta, finish_reason) = match turn {
        ScriptedTurn::ToolCalls(calls) => {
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
        ScriptedTurn::Reply(content) => (
            json!({
                "role": "assistant",
                "content": content,
            }),
            "stop",
        ),
        ScriptedTurn::DelayedReply { .. } | ScriptedTurn::BarrierReply { .. } => unreachable!(),
    };
    let chunk = json!({
        "id": "panel-test",
        "object": "chat.completion.chunk",
        "model": "test-model",
        "choices": [{ "index": 0, "delta": delta, "finish_reason": null }]
    });
    let end = json!({
        "id": "panel-test",
        "object": "chat.completion.chunk",
        "model": "test-model",
        "choices": [{ "index": 0, "delta": {}, "finish_reason": finish_reason }]
    });
    (
        [("content-type", "text/event-stream")],
        format!("data: {chunk}\n\ndata: {end}\n\ndata: [DONE]\n\n"),
    )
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
                    "input": 1000.0,
                    "output": 1000.0,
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

fn setup_daemon(
    cwd: &Path,
    agent_dir: &Path,
    model: &str,
) -> (
    DaemonStore,
    PairingService,
    DurableInbox,
    DaemonSessionRunner,
) {
    let dir = PrivateDaemonDir::open(agent_dir).unwrap();
    let store = DaemonStore::open(&dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let thread = ThreadKey::new("feishu", "chat-1");
    pairing
        .bind_owner("feishu", "ou_owner", &thread, true, 1_000)
        .unwrap();
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let cfg = base_coding_config(cwd, agent_dir, model);
    let runner = DaemonSessionRunner::new(cfg, store.clone()).unwrap();
    (store, pairing, inbox, runner)
}

fn control_ctx(thread: &ThreadKey) -> DaemonControlContext {
    DaemonControlContext {
        started_at_ms: 1_000,
        channel_generation: 3,
        active_channels: vec!["feishu".to_owned()],
        default_owner_route: Some(thread.clone()),
        ..Default::default()
    }
}

#[derive(Default)]
struct CaptureLogSink {
    entries: Mutex<Vec<(ChannelLogLevel, String, String)>>,
}

impl ChannelLogSink for CaptureLogSink {
    fn log(&self, level: ChannelLogLevel, component: &str, message: &str) {
        self.entries
            .lock()
            .unwrap()
            .push((level, component.to_owned(), message.to_owned()));
    }
}

#[tokio::test]
async fn panel_and_mode_buttons_switch_runtime_mode_and_reset_on_reload() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let cwd = temp.path().join("cwd");
    fs::create_dir_all(&cwd).unwrap();
    write_models_json(&agent_dir, "http://127.0.0.1:9/v1", &["model-a"]);

    let sink = Arc::new(CaptureLogSink::default());
    let (_, _, _, runner) = setup_daemon(&cwd, &agent_dir, "model-a");
    let runner = runner
        .with_permission_mode(OwnerPermissionMode::Auto)
        .with_log_sink(Arc::clone(&sink) as Arc<dyn ChannelLogSink>);

    let thread = ThreadKey::new("feishu", "chat-1");
    let ctx = control_ctx(&thread);

    let reply = runner
        .handle_control_action(
            &thread,
            ControlAction::Command {
                command: "/panel".to_owned(),
            },
            &ctx,
            5_000,
        )
        .await
        .unwrap();
    let panel = reply.updated_panel.expect("main panel");
    assert!(!runner.is_permission_mode_runtime_override());
    assert!(
        !panel
            .badge
            .as_deref()
            .unwrap_or_default()
            .contains("（运行时）")
    );

    let mode_row = panel
        .rows
        .iter()
        .find_map(|row| match row {
            ControlPanelRow::Buttons { buttons, .. }
                if buttons.iter().any(|b| b.action_id == "panel:mode") =>
            {
                Some(buttons)
            }
            _ => None,
        })
        .expect("permission mode button row");
    assert_eq!(mode_row.len(), 6);
    let mode_values: Vec<Option<&str>> = mode_row.iter().map(|b| b.value.as_deref()).collect();
    assert_eq!(
        mode_values,
        vec![
            Some("plan"),
            Some("default"),
            Some("acceptEdits"),
            Some("auto"),
            Some("dontAsk"),
            Some("bypass")
        ]
    );
    assert!(
        mode_row
            .iter()
            .find(|b| b.value.as_deref() == Some("auto"))
            .unwrap()
            .active
    );

    // Must include model & workspace select rows and utility buttons.
    assert!(panel.rows.iter().any(|r| matches!(
        r,
        ControlPanelRow::Select { action_id, .. } if action_id == "panel:model"
    )));
    assert!(panel.rows.iter().any(|r| matches!(
        r,
        ControlPanelRow::Select { action_id, .. } if action_id == "panel:workspace"
    )));
    assert!(panel.rows.iter().any(|r| match r {
        ControlPanelRow::Buttons { buttons, .. } => {
            buttons.iter().any(|b| b.action_id == "panel:refresh")
                && buttons.iter().any(|b| b.action_id == "panel:dream")
                && buttons
                    .iter()
                    .any(|b| b.action_id == "panel:view" && b.value.as_deref() == Some("budget"))
                && buttons.iter().any(|b| {
                    b.action_id == "panel:view" && b.value.as_deref() == Some("jobs_approvals")
                })
        }
        _ => false,
    }));

    // Click `panel:mode` -> `bypass`.
    let bypass_reply = runner
        .handle_control_action(
            &thread,
            ControlAction::PanelAction {
                action_id: "panel:mode".to_owned(),
                value: Some("bypass".to_owned()),
            },
            &ctx,
            6_000,
        )
        .await
        .unwrap();
    assert_eq!(runner.permission_mode(), OwnerPermissionMode::Bypass);
    assert!(runner.is_permission_mode_runtime_override());
    let bypass_panel = bypass_reply.updated_panel.unwrap();
    assert!(
        bypass_panel
            .badge
            .as_deref()
            .unwrap_or_default()
            .contains("（运行时）")
    );
    assert!(bypass_panel.summary_markdown.contains("（运行时）"));

    // Click `panel:mode` -> `plan`.
    let plan_reply = runner
        .handle_control_action(
            &thread,
            ControlAction::PanelAction {
                action_id: "panel:mode".to_owned(),
                value: Some("plan".to_owned()),
            },
            &ctx,
            7_000,
        )
        .await
        .unwrap();
    assert_eq!(runner.permission_mode(), OwnerPermissionMode::Plan);
    assert!(runner.is_permission_mode_runtime_override());
    assert!(
        plan_reply
            .updated_panel
            .unwrap()
            .badge
            .as_deref()
            .unwrap_or_default()
            .contains("（运行时）")
    );

    // Reload resets runtime override back to configured default (`Auto`).
    runner.reload_host().await.unwrap();
    assert_eq!(runner.permission_mode(), OwnerPermissionMode::Auto);
    assert!(!runner.is_permission_mode_runtime_override());

    let refreshed = runner
        .handle_control_action(
            &thread,
            ControlAction::PanelAction {
                action_id: "panel:refresh".to_owned(),
                value: None,
            },
            &ctx,
            8_000,
        )
        .await
        .unwrap()
        .updated_panel
        .unwrap();
    assert!(
        !refreshed
            .badge
            .as_deref()
            .unwrap_or_default()
            .contains("（运行时）")
    );
    assert!(
        sink.entries
            .lock()
            .unwrap()
            .iter()
            .any(|(_, component, _)| component == "daemon.control")
    );
}

#[tokio::test]
async fn model_switch_handles_idle_cached_evicted_new_and_busy_threads() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let cwd = temp.path().join("cwd");
    fs::create_dir_all(&cwd).unwrap();

    let entered = Arc::new(Notify::new());
    let (release_tx, release_rx) = oneshot::channel();
    let release_holder = Arc::new(Mutex::new(Some(release_rx)));

    let server = MockOpenAiServer::start(vec![
        ScriptedTurn::Reply("from model-b on new thread"),
        ScriptedTurn::Reply("from model-b after eviction"),
        ScriptedTurn::BarrierReply {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release_holder),
            content: "finished busy turn",
        },
    ])
    .await;
    write_models_json(&agent_dir, &server.base_url, &["model-a", "model-b"]);

    let dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let thread_new = ThreadKey::new("feishu", "thread-new");
    let thread_busy = ThreadKey::new("feishu", "thread-busy");
    pairing
        .bind_owner("feishu", "ou_owner", &thread_new, true, 1_000)
        .unwrap();
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let runner = Arc::new(
        DaemonSessionRunner::new(base_coding_config(&cwd, &agent_dir, "model-a"), store)
            .unwrap()
            .with_idle_ttl(Duration::from_millis(10)),
    );
    let ctx = control_ctx(&thread_new);

    // 1. Brand-new thread: switching model does NOT cold-boot a session and applies on first wake.
    let new_reply = runner
        .handle_control_action(
            &thread_new,
            ControlAction::PanelAction {
                action_id: "panel:model".to_owned(),
                value: Some("daemon-fixture/model-b".to_owned()),
            },
            &ctx,
            2_000,
        )
        .await
        .unwrap();
    assert_eq!(
        new_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Success)
    );
    assert!(runner.active_sessions().is_empty());
    assert!(
        new_reply
            .updated_panel
            .as_ref()
            .unwrap()
            .summary_markdown
            .contains("daemon-fixture/model-b")
    );

    inbox
        .admit(
            InboundEnvelope::new(
                thread_new.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Prompt {
                    text: "hello on model-b".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("msg-new-1"),
            2_100,
        )
        .unwrap();
    let claim1 = inbox.claim_next_ready(2_100, 4).unwrap().unwrap();
    let outcome1 = runner.execute_claim(claim1).await.unwrap();
    assert_eq!(
        server.captured_requests()[0]["model"].as_str(),
        Some("model-b")
    );
    let jsonl_path = outcome1.session_file.expect("materialized jsonl");
    let doc1 = read_jsonl(&jsonl_path).unwrap();
    assert_eq!(
        doc1.context()
            .unwrap()
            .model
            .map(|m| format!("{}/{}", m.provider, m.model_id)),
        Some("daemon-fixture/model-b".to_owned())
    );

    // 2. Idle cached thread: switching model updates `.jsonl` immediately via `set_model_with_hooks`.
    assert_eq!(runner.active_sessions().len(), 1);
    let idle_reply = runner
        .handle_control_action(
            &thread_new,
            ControlAction::PanelAction {
                action_id: "panel:model".to_owned(),
                value: Some("daemon-fixture/model-a".to_owned()),
            },
            &ctx,
            2_200,
        )
        .await
        .unwrap();
    assert_eq!(
        idle_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Success)
    );
    let doc2 = read_jsonl(&jsonl_path).unwrap();
    assert_eq!(
        doc2.context()
            .unwrap()
            .model
            .map(|m| format!("{}/{}", m.provider, m.model_id)),
        Some("daemon-fixture/model-a".to_owned())
    );

    // 3. Evicted thread: after idle TTL eviction, switching stores pending override without cold-booting,
    //    and applies via `set_model_with_hooks` on next wake.
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert_eq!(runner.evict_idle_sessions().await, 1);
    assert!(runner.active_sessions().is_empty());

    let evicted_reply = runner
        .handle_control_action(
            &thread_new,
            ControlAction::Command {
                command: "/model daemon-fixture/model-b".to_owned(),
            },
            &ctx,
            2_300,
        )
        .await
        .unwrap();
    assert_eq!(
        evicted_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Success)
    );
    assert!(runner.active_sessions().is_empty());

    inbox
        .admit(
            InboundEnvelope::new(
                thread_new.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Prompt {
                    text: "wake after eviction".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("msg-evict-2"),
            2_400,
        )
        .unwrap();
    let claim2 = inbox.claim_next_ready(2_400, 4).unwrap().unwrap();
    runner.execute_claim(claim2).await.unwrap();
    assert_eq!(
        server.captured_requests()[1]["model"].as_str(),
        Some("model-b")
    );
    let doc3 = read_jsonl(&jsonl_path).unwrap();
    assert_eq!(
        doc3.context()
            .unwrap()
            .model
            .map(|m| format!("{}/{}", m.provider, m.model_id)),
        Some("daemon-fixture/model-b".to_owned())
    );

    // 4. Busy thread: rejects with warning toast and `updated_panel: None` without disrupting active run.
    inbox
        .admit(
            InboundEnvelope::new(
                thread_busy.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Prompt {
                    text: "long running prompt".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("msg-busy-1"),
            2_500,
        )
        .unwrap();
    let busy_claim = inbox.claim_next_ready(2_500, 4).unwrap().unwrap();
    let runner_bg = Arc::clone(&runner);
    let busy_handle = tokio::spawn(async move { runner_bg.execute_claim(busy_claim).await });
    entered.notified().await;

    let busy_reply = runner
        .handle_control_action(
            &thread_busy,
            ControlAction::PanelAction {
                action_id: "panel:model".to_owned(),
                value: Some("daemon-fixture/model-b".to_owned()),
            },
            &ctx,
            2_600,
        )
        .await
        .unwrap();
    assert_eq!(
        busy_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Warning)
    );
    assert!(busy_reply.updated_panel.is_none());

    let _ = release_tx.send(());
    let busy_outcome = busy_handle.await.unwrap().unwrap();
    assert_eq!(
        busy_outcome.assistant_text.as_deref(),
        Some("finished busy turn")
    );
    assert_eq!(
        server.captured_requests()[2]["model"].as_str(),
        Some("model-a")
    );

    // 5. Unknown model returns Warning toast.
    let unknown_reply = runner
        .handle_control_action(
            &thread_new,
            ControlAction::PanelAction {
                action_id: "panel:model".to_owned(),
                value: Some("daemon-fixture/nonexistent".to_owned()),
            },
            &ctx,
            2_700,
        )
        .await
        .unwrap();
    assert_eq!(
        unknown_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Warning)
    );
    assert!(unknown_reply.updated_panel.is_none());
}

#[tokio::test]
async fn workspace_switch_updates_idle_and_cold_threads_and_rejects_busy_thread() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let cwd = root.join("cwd");
    let ws_alpha = root.join("ws-alpha");
    let ws_beta = root.join("ws-beta");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&ws_alpha).unwrap();
    fs::create_dir_all(&ws_beta).unwrap();

    let entered = Arc::new(Notify::new());
    let (release_tx, release_rx) = oneshot::channel();
    let release_holder = Arc::new(Mutex::new(Some(release_rx)));

    let server = MockOpenAiServer::start(vec![
        ScriptedTurn::Reply("alpha ready"),
        ScriptedTurn::BarrierReply {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release_holder),
            content: "busy ws turn done",
        },
    ])
    .await;
    write_models_json(&agent_dir, &server.base_url, &["model-a"]);
    fs::write(
        agent_dir.join("workspaces.json"),
        json!([
            { "name": "alpha", "primaryRoot": ws_alpha },
            { "name": "beta", "primaryRoot": ws_beta }
        ])
        .to_string(),
    )
    .unwrap();

    let dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let thread_cold = ThreadKey::new("feishu", "ws-cold");
    let thread_busy = ThreadKey::new("feishu", "ws-busy");
    pairing
        .bind_owner("feishu", "ou_owner", &thread_cold, true, 1_000)
        .unwrap();
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let runner = Arc::new(
        DaemonSessionRunner::new(base_coding_config(&cwd, &agent_dir, "model-a"), store).unwrap(),
    );
    let ctx = control_ctx(&thread_cold);

    // 1. Cold thread: sets pending override without booting a session; applies ReadOnly on first wake.
    let cold_reply = runner
        .handle_control_action(
            &thread_cold,
            ControlAction::PanelAction {
                action_id: "panel:workspace".to_owned(),
                value: Some("alpha".to_owned()),
            },
            &ctx,
            2_000,
        )
        .await
        .unwrap();
    assert_eq!(
        cold_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Success)
    );
    assert!(runner.active_sessions().is_empty());

    inbox
        .admit(
            InboundEnvelope::new(
                thread_cold.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Prompt {
                    text: "check alpha".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("ws-msg-1"),
            2_100,
        )
        .unwrap();
    let claim1 = inbox.claim_next_ready(2_100, 4).unwrap().unwrap();
    let outcome1 = runner.execute_claim(claim1).await.unwrap();
    assert_eq!(outcome1.active_workspace.as_deref(), Some("alpha"));
    assert_eq!(
        fs::canonicalize(&outcome1.active_cwd).unwrap(),
        fs::canonicalize(&ws_alpha).unwrap()
    );

    // Verify persisted sidecar uses ReadOnly mode.
    let sidecar = fs::read_dir(runner.sessions_dir())
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".workspace.json"))
        })
        .expect("workspace sidecar persisted");
    let sidecar_json: Value = serde_json::from_str(&fs::read_to_string(&sidecar).unwrap()).unwrap();
    assert_eq!(
        serde_json::from_value::<WorkspaceEnterMode>(sidecar_json["mode"].clone()).unwrap(),
        WorkspaceEnterMode::ReadOnly
    );

    // 2. Idle cached thread: switch to `beta`, then clear with `__clear__`.
    let beta_reply = runner
        .handle_control_action(
            &thread_cold,
            ControlAction::Command {
                command: "/workspace beta".to_owned(),
            },
            &ctx,
            2_200,
        )
        .await
        .unwrap();
    assert_eq!(
        beta_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Success)
    );
    assert_eq!(
        runner.active_sessions()[0].active_workspace.as_deref(),
        Some("beta")
    );
    assert_eq!(
        fs::canonicalize(&runner.active_sessions()[0].active_cwd).unwrap(),
        fs::canonicalize(&ws_beta).unwrap()
    );

    let clear_reply = runner
        .handle_control_action(
            &thread_cold,
            ControlAction::PanelAction {
                action_id: "panel:workspace".to_owned(),
                value: Some("__clear__".to_owned()),
            },
            &ctx,
            2_300,
        )
        .await
        .unwrap();
    assert_eq!(
        clear_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Success)
    );
    assert_eq!(runner.active_sessions()[0].active_workspace, None);
    assert_eq!(
        runner.active_sessions()[0].active_cwd,
        runner.home_dir().to_path_buf()
    );
    assert!(!sidecar.exists());

    // 3. Unknown preset is rejected.
    let unknown_reply = runner
        .handle_control_action(
            &thread_cold,
            ControlAction::PanelAction {
                action_id: "panel:workspace".to_owned(),
                value: Some("no-such-ws".to_owned()),
            },
            &ctx,
            2_400,
        )
        .await
        .unwrap();
    assert_eq!(
        unknown_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Warning)
    );
    assert!(unknown_reply.updated_panel.is_none());

    // 4. Busy thread rejects workspace switch.
    inbox
        .admit(
            InboundEnvelope::new(
                thread_busy.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Prompt {
                    text: "stay busy".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("ws-busy-1"),
            2_500,
        )
        .unwrap();
    let busy_claim = inbox.claim_next_ready(2_500, 4).unwrap().unwrap();
    let runner_bg = Arc::clone(&runner);
    let busy_handle = tokio::spawn(async move { runner_bg.execute_claim(busy_claim).await });
    entered.notified().await;

    let busy_reply = runner
        .handle_control_action(
            &thread_busy,
            ControlAction::PanelAction {
                action_id: "panel:workspace".to_owned(),
                value: Some("alpha".to_owned()),
            },
            &ctx,
            2_600,
        )
        .await
        .unwrap();
    assert_eq!(
        busy_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Warning)
    );
    assert!(busy_reply.updated_panel.is_none());

    let _ = release_tx.send(());
    let _ = busy_handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn budget_view_and_panel_work_at_100_percent_budget_exhaustion() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let cwd = temp.path().join("cwd");
    fs::create_dir_all(&cwd).unwrap();

    // Seed an active budget cycle and exhaust it via 1 scripted turn with high token usage.
    let server = MockOpenAiServer::start(vec![ScriptedTurn::Reply("turn 1")]).await;
    write_models_json(&agent_dir, &server.base_url, &["model-a"]);
    fs::write(
        agent_dir.join("budget.json"),
        json!({
            "enabled": true,
            "warnAt": 0.8,
            "global": {
                "start": "2025-01-01",
                "end": "2025-01-31",
                "autoRenew": true,
                "limitUsd": 0.01
            }
        })
        .to_string(),
    )
    .unwrap();

    let (_, _, _, runner) = setup_daemon(&cwd, &agent_dir, "model-a");
    let budget = pi_plugin_budget::BudgetService::from_agent_dir(&agent_dir);
    let sync_msg = budget.sync_cycle_spend(None, 0.02).unwrap();
    assert!(sync_msg.contains("$0.02"));

    let thread = ThreadKey::new("feishu", "chat-1");
    let ctx = control_ctx(&thread);

    assert_eq!(server.request_count(), 0);
    let panel_reply = runner
        .handle_control_action(
            &thread,
            ControlAction::Command {
                command: "/panel".to_owned(),
            },
            &ctx,
            3_000,
        )
        .await
        .unwrap();
    let panel = panel_reply.updated_panel.unwrap();
    assert!(panel.summary_markdown.contains("[BLOCKED]"));
    assert!(!panel.summary_markdown.contains("fixture-secret-key"));

    let budget_cmd = runner
        .handle_control_action(
            &thread,
            ControlAction::Command {
                command: "/budget".to_owned(),
            },
            &ctx,
            3_100,
        )
        .await
        .unwrap();
    let budget_view = runner
        .handle_control_action(
            &thread,
            ControlAction::PanelAction {
                action_id: "panel:view".to_owned(),
                value: Some("budget".to_owned()),
            },
            &ctx,
            3_200,
        )
        .await
        .unwrap();

    for reply in [budget_cmd, budget_view] {
        let p = reply.updated_panel.unwrap();
        assert!(p.summary_markdown.contains("Budget gate"));
        assert!(p.summary_markdown.contains("$0.02"));
        assert!(!p.summary_markdown.contains("fixture-secret-key"));
    }
    assert_eq!(server.request_count(), 0);
}

#[tokio::test]
async fn jobs_approvals_view_lists_schedule_jobs_and_pending_approvals() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let cwd = temp.path().join("cwd");
    fs::create_dir_all(&cwd).unwrap();

    let server = MockOpenAiServer::start(vec![ScriptedTurn::ToolCalls(vec![(
        "call-bash-1",
        "bash",
        json!({ "command": "touch danger.txt" }),
    )])])
    .await;
    write_models_json(&agent_dir, &server.base_url, &["model-a"]);

    // Seed a schedule job directly into `<agent_dir>/schedule/jobs.json`.
    fs::create_dir_all(agent_dir.join("schedule")).unwrap();
    fs::write(
        agent_dir.join("schedule/jobs.json"),
        json!({
            "version": 1,
            "jobs": [{
                "id": "0194f0a1-7b2c-7000-8000-111122223333",
                "name": "nightly-ci-watch",
                "cwd": cwd,
                "prompt": "check CI status",
                "schedule": { "kind": "interval", "milliseconds": 60000 },
                "options": {},
                "enabled": true,
                "next_run_at": 10000,
                "manual_requested": false,
                "timeout_seconds": 60,
                "max_runs": null,
                "runs": 0,
                "notify": true,
                "chain_depth": 0
            }],
            "runs": []
        })
        .to_string(),
    )
    .unwrap();

    let (_, _, inbox, runner) = setup_daemon(&cwd, &agent_dir, "model-a");
    let runner = runner.with_permission_mode(OwnerPermissionMode::Default);
    let thread = ThreadKey::new("feishu", "chat-1");

    // Trigger one deferred tool approval in `Default` mode.
    inbox
        .admit(
            InboundEnvelope::new(
                thread.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Prompt {
                    text: "create danger.txt".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("appr-seed-1"),
            2_000,
        )
        .unwrap();
    let claim = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();
    let outcome = runner.execute_claim(claim).await.unwrap();
    assert!(outcome.deferred_for_approval);

    let ctx = control_ctx(&thread);
    let view = runner
        .handle_control_action(
            &thread,
            ControlAction::PanelAction {
                action_id: "panel:view".to_owned(),
                value: Some("jobs_approvals".to_owned()),
            },
            &ctx,
            3_000,
        )
        .await
        .unwrap();

    let panel = view.updated_panel.unwrap();
    assert!(panel.summary_markdown.contains("nightly-ci-watch"));
    assert!(panel.summary_markdown.contains("bash"));
    assert!(panel.rows.iter().any(|row| match row {
        ControlPanelRow::Buttons { buttons, .. } => buttons.iter().any(|btn| {
            btn.action_id == "panel:view"
                && btn.value.as_deref() == Some("main")
                && btn.label.contains("← 返回主面板")
        }),
        _ => false,
    }));
}

#[tokio::test]
async fn dream_action_returns_synchronously_under_100ms_and_handles_no_activity_and_force() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let cwd = temp.path().join("cwd");
    fs::create_dir_all(&cwd).unwrap();

    let server = MockOpenAiServer::start(vec![ScriptedTurn::DelayedReply {
        delay: Duration::from_millis(250),
        content: "Dreaming consolidated 0 sessions.",
    }])
    .await;
    write_models_json(&agent_dir, &server.base_url, &["model-a"]);

    let (_, _, _, runner) = setup_daemon(&cwd, &agent_dir, "model-a");
    let thread = ThreadKey::new("feishu", "chat-1");
    let ctx = control_ctx(&thread);

    // 1. Auto dream with no incremental activity -> instant 0-Token skip toast under 100ms.
    let t0 = Instant::now();
    let auto_reply = runner
        .handle_control_action(
            &thread,
            ControlAction::PanelAction {
                action_id: "panel:dream".to_owned(),
                value: Some("auto".to_owned()),
            },
            &ctx,
            5_000,
        )
        .await
        .unwrap();
    assert!(t0.elapsed() < Duration::from_millis(100));
    assert_eq!(
        auto_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Info)
    );
    assert!(auto_reply.updated_panel.is_none());
    assert_eq!(server.request_count(), 0);

    // 2. Force dream spawns background `run_dream` and returns sync toast immediately under 100ms.
    let t1 = Instant::now();
    let force_reply = runner
        .handle_control_action(
            &thread,
            ControlAction::PanelAction {
                action_id: "panel:dream".to_owned(),
                value: Some("force".to_owned()),
            },
            &ctx,
            6_000,
        )
        .await
        .unwrap();
    assert!(
        t1.elapsed() < Duration::from_millis(100),
        "panel:dream force took too long: {:?}",
        t1.elapsed()
    );
    assert_eq!(
        force_reply
            .toast
            .as_ref()
            .map(|t| (t.level, t.message.as_str())),
        Some((ControlToastLevel::Success, "🧠 已启动后台 Dreaming 整理"))
    );

    // While background Dreaming holds `dream_lock`, a second trigger gets an instant running toast.
    let concurrent_reply = runner
        .handle_control_action(
            &thread,
            ControlAction::Command {
                command: "/dream force".to_owned(),
            },
            &ctx,
            6_010,
        )
        .await
        .unwrap();
    assert_eq!(
        concurrent_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Info)
    );
    assert!(concurrent_reply.updated_panel.is_none());

    // Wait for background Dreaming to finish and emit Outbox completion summary.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let records = runner.outbox().list_records().unwrap();
        if records
            .iter()
            .any(|rec| rec.target.as_ref() == Some(&thread) && rec.body.contains("Dreaming"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for dream outbox summary"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert_eq!(server.request_count(), 1);
    let dream_state = runner.dreaming_state().unwrap().unwrap();
    assert_eq!(
        dream_state.last_status,
        DreamOutcomeStatus::Completed.as_str()
    );
}

#[tokio::test]
async fn model_and_workspace_dropdowns_sort_and_cap_at_60_items() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let cwd = temp.path().join("cwd");
    fs::create_dir_all(&cwd).unwrap();

    let model_names: Vec<String> = (0..70).map(|i| format!("m-{i:03}")).collect();
    let model_refs: Vec<&str> = model_names.iter().map(String::as_str).collect();
    write_models_json(&agent_dir, "http://127.0.0.1:9/v1", &model_refs);
    fs::write(
        agent_dir.join("settings.json"),
        json!({
            "defaultProvider": "daemon-fixture",
            "defaultModel": "m-055",
            "enabledModels": ["daemon-fixture/m-042", "daemon-fixture/m-017"]
        })
        .to_string(),
    )
    .unwrap();

    let (_, _, _, mut runner) = setup_daemon(&cwd, &agent_dir, "m-055");
    for i in 0..70 {
        runner = runner.with_workspace_preset(NamedWorkspacePreset {
            name: format!("ws-{i:03}"),
            cwd: cwd.clone(),
            roots: Vec::new(),
            confine_to_roots: false,
            default: false,
            description: None,
            instructions: None,
            instructions_file: None,
            base_ref: None,
            allowlisted_build_commands: Vec::new(),
            settings: None,
        });
    }

    let thread = ThreadKey::new("feishu", "chat-1");
    let ctx = control_ctx(&thread);

    // Select a high-index workspace so we verify current workspace is kept inside the 60-item cap.
    runner
        .handle_control_action(
            &thread,
            ControlAction::PanelAction {
                action_id: "panel:workspace".to_owned(),
                value: Some("ws-065".to_owned()),
            },
            &ctx,
            2_000,
        )
        .await
        .unwrap();

    let panel = runner
        .handle_control_action(
            &thread,
            ControlAction::Command {
                command: "/panel".to_owned(),
            },
            &ctx,
            2_100,
        )
        .await
        .unwrap()
        .updated_panel
        .unwrap();

    let (model_selected, model_opts) = panel
        .rows
        .iter()
        .find_map(|row| match row {
            ControlPanelRow::Select {
                action_id,
                selected_value,
                options,
                ..
            } if action_id == "panel:model" => Some((selected_value.clone(), options)),
            _ => None,
        })
        .expect("model select");
    assert_eq!(model_selected.as_deref(), Some("daemon-fixture/m-055"));
    assert_eq!(model_opts.len(), 60);
    assert_eq!(model_opts[0].value, "daemon-fixture/m-055");
    assert_eq!(model_opts[1].value, "daemon-fixture/m-042");
    assert_eq!(model_opts[2].value, "daemon-fixture/m-017");

    let (ws_selected, ws_opts) = panel
        .rows
        .iter()
        .find_map(|row| match row {
            ControlPanelRow::Select {
                action_id,
                selected_value,
                options,
                ..
            } if action_id == "panel:workspace" => Some((selected_value.clone(), options)),
            _ => None,
        })
        .expect("workspace select");
    assert_eq!(ws_selected.as_deref(), Some("ws-065"));
    assert_eq!(ws_opts.len(), 60);
    assert_eq!(ws_opts[0].value, "ws-065");
    assert_eq!(ws_opts.last().unwrap().value, "__clear__");
}

#[tokio::test]
async fn shared_permission_config_reload_and_slash_shortcuts_work_via_host_trait() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let cwd = temp.path().join("cwd");
    fs::create_dir_all(&cwd).unwrap();

    let server = MockOpenAiServer::start(vec![
        ScriptedTurn::ToolCalls(vec![(
            "call-write-1",
            "write",
            json!({ "path": "notes/blocked.md", "content": "x" }),
        )]),
        ScriptedTurn::Reply("denied in plan"),
        ScriptedTurn::ToolCalls(vec![(
            "call-write-2",
            "write",
            json!({ "path": "notes/allowed.md", "content": "y" }),
        )]),
        ScriptedTurn::Reply("wrote in bypass"),
    ])
    .await;
    write_models_json(&agent_dir, &server.base_url, &["model-a"]);

    let dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let thread = ThreadKey::new("feishu", "chat-1");
    pairing
        .bind_owner("feishu", "ou_owner", &thread, true, 1_000)
        .unwrap();
    let inbox = DurableInbox::new(store.clone(), pairing);

    let shared_cfg = Arc::new(std::sync::RwLock::new(PermissionConfig::new(
        OwnerPermissionMode::Plan,
        PermissionRuleSet::default(),
    )));
    let reload_epoch = Arc::new(AtomicU64::new(1));
    let runner = DaemonSessionRunner::new(base_coding_config(&cwd, &agent_dir, "model-a"), store)
        .unwrap()
        .with_shared_permission_config(Arc::clone(&shared_cfg))
        .with_permission_config_reload_epoch(Arc::clone(&reload_epoch));
    let host: Arc<dyn DaemonSessionHost> = Arc::new(runner);
    let ctx = control_ctx(&thread);

    // 1. In `Plan` mode, `write` is denied.
    inbox
        .admit(
            InboundEnvelope::new(
                thread.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Prompt {
                    text: "try write in plan".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("perm-1"),
            2_000,
        )
        .unwrap();
    let c1 = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();
    host.execute_claim(c1).await.unwrap();

    // Switch cached session live to `Bypass` via `DaemonSessionHost::handle_control_action`.
    host.handle_control_action(
        &thread,
        ControlAction::PanelAction {
            action_id: "panel:mode".to_owned(),
            value: Some("bypass".to_owned()),
        },
        &ctx,
        2_100,
    )
    .await
    .unwrap();
    assert_eq!(shared_cfg.read().unwrap().mode, OwnerPermissionMode::Bypass);

    inbox
        .admit(
            InboundEnvelope::new(
                thread.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Prompt {
                    text: "write in bypass".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("perm-2"),
            2_200,
        )
        .unwrap();
    let c2 = inbox.claim_next_ready(2_200, 4).unwrap().unwrap();
    let out2 = host.execute_claim(c2).await.unwrap();
    assert!(!out2.deferred_for_approval);
    assert!(
        server.captured_requests()[3]
            .to_string()
            .contains("Successfully wrote")
            || out2.active_cwd.join("notes/allowed.md").is_file()
    );

    // Simulate `ChannelDiscoveryConfig::build_factories` updating `shared_cfg` from disk to `Default`
    // and bumping the shared reload epoch right before `reload_host()` runs.
    shared_cfg.write().unwrap().mode = OwnerPermissionMode::Default;
    reload_epoch.fetch_add(1, Ordering::Release);
    host.reload_host().await.unwrap();
    assert_eq!(
        shared_cfg.read().unwrap().mode,
        OwnerPermissionMode::Default
    );

    // Subsequent runtime override + standalone `reload_host()` must now restore `Default` (new baseline).
    host.handle_control_action(
        &thread,
        ControlAction::Command {
            command: "/mode bypass".to_owned(),
        },
        &ctx,
        2_300,
    )
    .await
    .unwrap();
    assert_eq!(shared_cfg.read().unwrap().mode, OwnerPermissionMode::Bypass);
    host.reload_host().await.unwrap();
    assert_eq!(
        shared_cfg.read().unwrap().mode,
        OwnerPermissionMode::Default
    );

    // 2. Verify remaining slash shortcuts (`/help`, `/status`, `/jobs`, `/approvals`, no-arg `/mode`/`/model`/`/workspace`).
    let help = host
        .handle_control_action(
            &thread,
            ControlAction::Command {
                command: "/help".to_owned(),
            },
            &ctx,
            2_400,
        )
        .await
        .unwrap();
    assert!(
        help.updated_panel
            .as_ref()
            .unwrap()
            .summary_markdown
            .contains("/panel")
    );
    assert!(
        help.updated_panel
            .as_ref()
            .unwrap()
            .summary_markdown
            .contains("/dream")
    );

    for cmd in [
        "/status",
        "/mode",
        "/model",
        "/workspace",
        "/jobs",
        "/approvals",
    ] {
        let reply = host
            .handle_control_action(
                &thread,
                ControlAction::Command {
                    command: cmd.to_owned(),
                },
                &ctx,
                2_500,
            )
            .await
            .unwrap();
        assert!(reply.updated_panel.is_some(), "expected panel for {cmd}");
    }
}

#[tokio::test]
async fn reload_host_distinguishes_standalone_revert_from_factory_reload_matching_override() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let cwd = temp.path().join("cwd");
    fs::create_dir_all(&cwd).unwrap();
    write_models_json(&agent_dir, "http://127.0.0.1:9/v1", &["model-a"]);

    let dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&dir).unwrap();
    let shared_cfg = Arc::new(std::sync::RwLock::new(PermissionConfig::new(
        OwnerPermissionMode::Plan,
        PermissionRuleSet::default(),
    )));
    let reload_epoch = Arc::new(AtomicU64::new(1));
    let runner = DaemonSessionRunner::new(base_coding_config(&cwd, &agent_dir, "model-a"), store)
        .unwrap()
        .with_shared_permission_config(Arc::clone(&shared_cfg))
        .with_permission_config_reload_epoch(Arc::clone(&reload_epoch));

    let thread = ThreadKey::new("feishu", "chat-reload");
    let ctx = control_ctx(&thread);

    // (a) Standalone reload_host() (epoch unchanged) reverts runtime Bypass -> Plan and clears override.
    runner
        .handle_control_action(
            &thread,
            ControlAction::PanelAction {
                action_id: "panel:mode".to_owned(),
                value: Some("bypass".to_owned()),
            },
            &ctx,
            1_000,
        )
        .await
        .unwrap();
    assert_eq!(runner.permission_mode(), OwnerPermissionMode::Bypass);
    assert!(runner.is_permission_mode_runtime_override());

    runner.reload_host().await.unwrap();
    assert_eq!(runner.permission_mode(), OwnerPermissionMode::Plan);
    assert_eq!(shared_cfg.read().unwrap().mode, OwnerPermissionMode::Plan);
    assert!(!runner.is_permission_mode_runtime_override());

    // (b) Runtime override to Bypass followed by operator persisting Bypass and running factory reload
    //     (shared_cfg.mode = Bypass + epoch.fetch_add(1)) MUST adopt Bypass as the new baseline.
    runner
        .handle_control_action(
            &thread,
            ControlAction::PanelAction {
                action_id: "panel:mode".to_owned(),
                value: Some("bypass".to_owned()),
            },
            &ctx,
            2_000,
        )
        .await
        .unwrap();
    assert_eq!(runner.permission_mode(), OwnerPermissionMode::Bypass);
    assert!(runner.is_permission_mode_runtime_override());

    shared_cfg.write().unwrap().mode = OwnerPermissionMode::Bypass;
    reload_epoch.fetch_add(1, Ordering::Release);
    runner.reload_host().await.unwrap();
    assert_eq!(runner.permission_mode(), OwnerPermissionMode::Bypass);
    assert_eq!(shared_cfg.read().unwrap().mode, OwnerPermissionMode::Bypass);
    assert!(!runner.is_permission_mode_runtime_override());

    // Verify Bypass actually became the new configured baseline by switching to Default and running
    // a standalone reload_host() (epoch unchanged) -> reverts back to Bypass, not Plan!
    runner
        .handle_control_action(
            &thread,
            ControlAction::Command {
                command: "/mode default".to_owned(),
            },
            &ctx,
            3_000,
        )
        .await
        .unwrap();
    assert_eq!(runner.permission_mode(), OwnerPermissionMode::Default);
    assert!(runner.is_permission_mode_runtime_override());

    runner.reload_host().await.unwrap();
    assert_eq!(runner.permission_mode(), OwnerPermissionMode::Bypass);
    assert!(!runner.is_permission_mode_runtime_override());
}

#[tokio::test]
async fn control_panel_rejects_model_and_workspace_switches_while_thread_turn_gate_held_before_cache_insert()
 {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let cwd = root.join("cwd");
    let ws_alpha = root.join("ws-alpha");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&ws_alpha).unwrap();

    let server = MockOpenAiServer::start(vec![ScriptedTurn::Reply("still on model-a")]).await;
    write_models_json(&agent_dir, &server.base_url, &["model-a", "model-b"]);
    fs::write(
        agent_dir.join("workspaces.json"),
        json!([{ "name": "alpha", "primaryRoot": ws_alpha }]).to_string(),
    )
    .unwrap();

    let (_, _, inbox, runner) = setup_daemon(&cwd, &agent_dir, "model-a");
    let cold_thread = ThreadKey::new("feishu", "cold-startup-race");
    let ctx = control_ctx(&cold_thread);
    assert!(runner.active_sessions().is_empty());

    // Simulate in-flight cold-boot / pre-prompt claim execution BEFORE `cache` contains `cold_thread`.
    let turn_gate_guard = runner.lock_thread_turn_gate(&cold_thread).await;

    let started = Instant::now();
    let model_reply = runner
        .handle_control_action(
            &cold_thread,
            ControlAction::PanelAction {
                action_id: "panel:model".to_owned(),
                value: Some("daemon-fixture/model-b".to_owned()),
            },
            &ctx,
            2_000,
        )
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_millis(100));
    assert_eq!(
        model_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Warning)
    );
    assert!(model_reply.updated_panel.is_none());

    let started_ws = Instant::now();
    let ws_reply = runner
        .handle_control_action(
            &cold_thread,
            ControlAction::PanelAction {
                action_id: "panel:workspace".to_owned(),
                value: Some("alpha".to_owned()),
            },
            &ctx,
            2_050,
        )
        .await
        .unwrap();
    assert!(started_ws.elapsed() < Duration::from_millis(100));
    assert_eq!(
        ws_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Warning)
    );
    assert!(ws_reply.updated_panel.is_none());

    // Non-mutating panel views/refresh/mode must remain responsive without deadlocking on the turn gate.
    let panel_while_held = runner
        .handle_control_action(
            &cold_thread,
            ControlAction::PanelAction {
                action_id: "panel:refresh".to_owned(),
                value: None,
            },
            &ctx,
            2_080,
        )
        .await
        .unwrap();
    assert!(panel_while_held.updated_panel.is_some());

    drop(turn_gate_guard);

    // Neither `pending_model_overrides` nor `pending_workspace_overrides` was mutated.
    let after_panel = runner
        .handle_control_action(
            &cold_thread,
            ControlAction::Command {
                command: "/panel".to_owned(),
            },
            &ctx,
            2_100,
        )
        .await
        .unwrap()
        .updated_panel
        .unwrap();
    assert!(
        after_panel
            .summary_markdown
            .contains("`daemon-fixture/model-a`")
    );
    assert!(!after_panel.summary_markdown.contains("model-b"));
    assert!(!after_panel.summary_markdown.contains("alpha"));
    assert!(!after_panel.summary_markdown.contains("待生效"));

    // Executing a real claim now still uses `model-a` and `home` (`active_workspace == None`).
    let pairing = PairingService::new(runner.store().clone());
    pairing
        .bind_owner("feishu", "ou_owner", &cold_thread, true, 2_150)
        .unwrap();
    inbox
        .admit(
            InboundEnvelope::new(
                cold_thread.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Prompt {
                    text: "hello".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("gate-check-1"),
            2_200,
        )
        .unwrap();
    let claim = inbox.claim_next_ready(2_200, 4).unwrap().unwrap();
    let outcome = runner.execute_claim(claim).await.unwrap();
    assert_eq!(outcome.active_workspace, None);
    assert_eq!(
        server.captured_requests()[0]["model"].as_str(),
        Some("model-a")
    );
}

#[tokio::test]
async fn panel_signals_view_lists_rules_and_toggles_pause_in_sqlite_without_mutating_signals_json()
{
    use pi_daemon::{DaemonEngine, DaemonEngineOptions, DurableOutbox, SignalConfig, SignalRouter};
    use pi_plugin::AbortSignal;
    use pi_plugin::channel::{
        ChannelDeliveryError, ChannelPlugin, ChannelPluginDriver, ChannelRuntimeContext,
        OutboundDelivery, OutboundReceipt,
    };

    struct PanelSignalChannel {
        runtime: Mutex<Option<ChannelRuntimeContext>>,
        started: Arc<Notify>,
        delivered: Mutex<Vec<OutboundDelivery>>,
        delivered_notify: Arc<Notify>,
    }

    impl PanelSignalChannel {
        fn new() -> Self {
            Self {
                runtime: Mutex::new(None),
                started: Arc::new(Notify::new()),
                delivered: Mutex::new(Vec::new()),
                delivered_notify: Arc::new(Notify::new()),
            }
        }
    }

    #[async_trait::async_trait]
    impl ChannelPlugin for PanelSignalChannel {
        type Options = ();

        fn channel_id(&self) -> &str {
            "feishu"
        }

        async fn start(
            &self,
            runtime: ChannelRuntimeContext,
            cancel: AbortSignal,
        ) -> Result<(), pi_plugin::PluginError> {
            *self.runtime.lock().unwrap() = Some(runtime);
            self.started.notify_waiters();
            cancel.wait().await;
            Ok(())
        }

        async fn deliver(
            &self,
            item: OutboundDelivery,
            _signal: AbortSignal,
        ) -> Result<OutboundReceipt, ChannelDeliveryError> {
            self.delivered.lock().unwrap().push(item);
            self.delivered_notify.notify_waiters();
            Ok(OutboundReceipt::with_message_id("om_panel_card_1"))
        }
    }

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let cwd = root.join("cwd");
    fs::create_dir_all(&cwd).unwrap();

    let server = MockOpenAiServer::start(vec![ScriptedTurn::Reply("signal triage complete")]).await;
    write_models_json(&agent_dir, &server.base_url, &["model-a"]);

    let signals_path = agent_dir.join("signals.json");
    let signals_json = json!({
        "schema": 1,
        "rules": [
            {
                "id": "rule-1",
                "enabled": true,
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_alert_group",
                    "label": "Argos Alerts"
                },
                "match": {
                    "senderKind": "botOnly",
                    "keywordsAny": ["P0"]
                },
                "dispatch": "wake",
                "ceiling": {
                    "permissionMode": "plan",
                    "workspaceAccess": "none",
                    "replyPolicy": "alwaysReport",
                    "outputTarget": "ownerDm"
                },
                "limits": {
                    "cooldownSeconds": 0,
                    "maxWakesPerDay": 10
                }
            },
            {
                "id": "rule-2",
                "enabled": true,
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_release_group",
                    "label": "Release Broadcast"
                },
                "match": {
                    "keywordsAny": ["RELEASE"]
                },
                "dispatch": "forward",
                "limits": {
                    "cooldownSeconds": 0,
                    "maxWakesPerDay": 25
                }
            }
        ]
    });
    fs::write(
        &signals_path,
        serde_json::to_string_pretty(&signals_json).unwrap(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&signals_path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let original_signals_bytes = fs::read(&signals_path).unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let owner_dm = ThreadKey::new("feishu", "oc_owner_dm");
    pairing
        .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
        .unwrap();
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing);
    let sig_cfg = pi_daemon::load_signals_config(&agent_dir).unwrap().unwrap();
    let signal_router = Arc::new(
        SignalRouter::new(sig_cfg, inbox.clone(), outbox).with_coalesce_window_override_ms(0),
    );

    let runner = Arc::new(
        DaemonSessionRunner::new(
            base_coding_config(&cwd, &agent_dir, "model-a"),
            store.clone(),
        )
        .unwrap()
        .with_signal_router(Arc::clone(&signal_router)),
    );
    let channel = Arc::new(PanelSignalChannel::new());
    let driver = Arc::new(ChannelPluginDriver::new(vec![channel.clone()]).unwrap());
    let started_wait = channel.started.notified();
    tokio::pin!(started_wait);
    started_wait.as_mut().enable();

    let bound = DaemonEngine::bind_with_dir(
        daemon_dir,
        store,
        driver,
        Arc::clone(&runner) as Arc<dyn DaemonSessionHost>,
        None,
        DaemonEngineOptions {
            idle_check_interval: Duration::from_millis(20),
            outbox_dispatch_interval: Duration::from_millis(20),
            signal_router: Some(Arc::clone(&signal_router)),
            ..DaemonEngineOptions::default()
        },
    )
    .unwrap();
    let spawned = bound.spawn();
    tokio::time::timeout(Duration::from_secs(2), started_wait)
        .await
        .expect("channel started");
    let runtime = channel.runtime.lock().unwrap().clone().unwrap();

    // 1. Open main `/panel` and verify `[📡 值守规则]` button exists.
    let delivered_wait = channel.delivered_notify.notified();
    tokio::pin!(delivered_wait);
    delivered_wait.as_mut().enable();
    let panel_cmd_receipt = runtime
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Control {
                    action: ControlAction::Command {
                        command: "/panel".to_owned(),
                    },
                },
            )
            .with_dedupe_key("panel-main-1"),
        )
        .await
        .unwrap();
    assert!(!panel_cmd_receipt.ignored);
    tokio::time::timeout(Duration::from_secs(2), delivered_wait)
        .await
        .expect("main panel delivered");
    let main_panel = channel
        .delivered
        .lock()
        .unwrap()
        .last()
        .and_then(|d| d.control_panel.clone())
        .expect("main panel payload");
    let has_signals_view_btn = main_panel.rows.iter().any(|row| match row {
        ControlPanelRow::Buttons { buttons, .. } => buttons.iter().any(|b| {
            b.action_id == "panel:view"
                && b.value.as_deref() == Some("signals")
                && b.label.contains("值守规则")
        }),
        _ => false,
    });
    assert!(
        has_signals_view_btn,
        "main /panel must include `[📡 值守规则]` button: {main_panel:?}"
    );

    // 2. Click `panel:view("signals")` -> lists rules with toggle buttons.
    let view_receipt = runtime
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Control {
                    action: ControlAction::PanelAction {
                        action_id: "panel:view".to_owned(),
                        value: Some("signals".to_owned()),
                    },
                },
            )
            .with_dedupe_key("panel-view-signals-1"),
        )
        .await
        .unwrap();
    let signals_panel = view_receipt
        .sync_reply
        .expect("sync reply for signals view")
        .updated_panel
        .expect("signals panel");
    assert!(signals_panel.summary_markdown.contains("rule-1"));
    assert!(signals_panel.summary_markdown.contains("rule-2"));
    assert!(signals_panel.summary_markdown.contains("0/10"));
    assert!(signals_panel.rows.iter().any(|row| match row {
        ControlPanelRow::Buttons { buttons, .. } => buttons.iter().any(|b| {
            b.action_id == "panel:signal_toggle" && b.value.as_deref() == Some("rule-1")
        }),
        _ => false,
    }));

    // 3. Non-Owner click on `panel:signal_toggle("rule-1")` is ignored (`receipt.ignored`) and leaves pause unchanged.
    let non_owner_receipt = runtime
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("ou_attacker"),
                InboundKind::Control {
                    action: ControlAction::PanelAction {
                        action_id: "panel:signal_toggle".to_owned(),
                        value: Some("rule-1".to_owned()),
                    },
                },
            )
            .with_dedupe_key("non-owner-toggle-1"),
        )
        .await
        .unwrap();
    assert!(non_owner_receipt.ignored);
    assert!(non_owner_receipt.sync_reply.is_none());
    assert!(!signal_router.rule_store().is_paused("rule-1").unwrap());

    // 4. Owner clicks `panel:signal_toggle("rule-1")` -> pauses in SQLite without mutating `signals.json`.
    let pause_receipt = runtime
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Control {
                    action: ControlAction::PanelAction {
                        action_id: "panel:signal_toggle".to_owned(),
                        value: Some("rule-1".to_owned()),
                    },
                },
            )
            .with_dedupe_key("owner-toggle-pause-1"),
        )
        .await
        .unwrap();
    let pause_reply = pause_receipt.sync_reply.expect("pause sync reply");
    assert_eq!(
        pause_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Success)
    );
    let paused_panel = pause_reply
        .updated_panel
        .expect("updated panel after pause");
    assert!(paused_panel.summary_markdown.contains("已暂停"));
    assert!(signal_router.rule_store().is_paused("rule-1").unwrap());
    assert_eq!(fs::read(&signals_path).unwrap(), original_signals_bytes);

    // Matching signal while paused is dropped at 0 LLM calls.
    let skipped_sig = runtime
        .admit(
            InboundEnvelope::new(
                ThreadKey::new("feishu", "oc_alert_group"),
                ChannelPrincipal::new("cli_argos"),
                InboundKind::ObservedSignal {
                    title: Some("P0 Error".to_owned()),
                    body: "P0 database timeout".to_owned(),
                    sender_is_bot: true,
                    sender_ids: vec!["cli_argos".to_owned()],
                    message_type: Some("interactive".to_owned()),
                    source_label: None,
                },
            )
            .with_dedupe_key("sig-while-paused"),
        )
        .await
        .unwrap();
    assert!(skipped_sig.ignored);
    assert_eq!(server.request_count(), 0);

    // 5. Owner clicks `panel:signal_toggle("rule-1")` again -> resumes in SQLite and signal triggers LLM.
    let resume_receipt = runtime
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Control {
                    action: ControlAction::PanelAction {
                        action_id: "panel:signal_toggle".to_owned(),
                        value: Some("rule-1".to_owned()),
                    },
                },
            )
            .with_dedupe_key("owner-toggle-resume-1"),
        )
        .await
        .unwrap();
    let resume_reply = resume_receipt.sync_reply.expect("resume sync reply");
    assert_eq!(
        resume_reply.toast.as_ref().map(|t| t.level),
        Some(ControlToastLevel::Success)
    );
    assert!(!signal_router.rule_store().is_paused("rule-1").unwrap());
    assert_eq!(fs::read(&signals_path).unwrap(), original_signals_bytes);

    let delivered_sig_wait = channel.delivered_notify.notified();
    tokio::pin!(delivered_sig_wait);
    delivered_sig_wait.as_mut().enable();
    let resumed_sig = runtime
        .admit(
            InboundEnvelope::new(
                ThreadKey::new("feishu", "oc_alert_group"),
                ChannelPrincipal::new("cli_argos"),
                InboundKind::ObservedSignal {
                    title: Some("P0 Error".to_owned()),
                    body: "P0 database timeout".to_owned(),
                    sender_is_bot: true,
                    sender_ids: vec!["cli_argos".to_owned()],
                    message_type: Some("interactive".to_owned()),
                    source_label: None,
                },
            )
            .with_dedupe_key("sig-after-resume"),
        )
        .await
        .unwrap();
    assert!(!resumed_sig.ignored);
    tokio::time::timeout(Duration::from_secs(5), delivered_sig_wait)
        .await
        .expect("resumed signal wake delivered");
    assert_eq!(server.request_count(), 1);

    // 6. `/signals` slash shortcut opens signals panel.
    let delivered_slash_wait = channel.delivered_notify.notified();
    tokio::pin!(delivered_slash_wait);
    delivered_slash_wait.as_mut().enable();
    let slash_sig_receipt = runtime
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Control {
                    action: ControlAction::Command {
                        command: "/signals".to_owned(),
                    },
                },
            )
            .with_dedupe_key("cmd-signals-1"),
        )
        .await
        .unwrap();
    assert!(!slash_sig_receipt.ignored);
    tokio::time::timeout(Duration::from_secs(2), delivered_slash_wait)
        .await
        .expect("/signals panel delivered");
    let slash_panel = channel
        .delivered
        .lock()
        .unwrap()
        .last()
        .and_then(|d| d.control_panel.clone())
        .expect("/signals control panel");
    assert!(slash_panel.summary_markdown.contains("rule-1"));

    // 7. Reload with > 6 rules (8 rules): toggle buttons cap cleanly at 6, prioritize recent match, and emit CLI hint.
    let many_rules: Vec<Value> = (1..=8)
        .map(|i| {
            json!({
                "id": format!("rule-{i}"),
                "enabled": true,
                "source": {
                    "channel": "feishu",
                    "conversationId": format!("oc_group_{i}")
                },
                "match": {
                    "keywordsAny": [format!("KW_{i}")]
                },
                "dispatch": "forward"
            })
        })
        .collect();
    signal_router.reload(
        SignalConfig::from_json_str(&json!({ "schema": 1, "rules": many_rules }).to_string())
            .unwrap(),
    );
    // Match rule-8 so it has the freshest `last_matched_at_ms` and enters the top 6 buttons.
    let _ = signal_router
        .route_observed_signal(
            InboundEnvelope::new(
                ThreadKey::new("feishu", "oc_group_8"),
                ChannelPrincipal::new("cli_bot"),
                InboundKind::ObservedSignal {
                    title: None,
                    body: "KW_8".to_owned(),
                    sender_is_bot: true,
                    sender_ids: vec![],
                    message_type: Some("text".to_owned()),
                    source_label: None,
                },
            )
            .with_dedupe_key("many-rules-hit-8"),
            10_000,
        )
        .unwrap();

    let overflow_reply = runner
        .handle_control_action(
            &owner_dm,
            ControlAction::PanelAction {
                action_id: "panel:view".to_owned(),
                value: Some("signals".to_owned()),
            },
            &control_ctx(&owner_dm),
            11_000,
        )
        .await
        .unwrap()
        .updated_panel
        .unwrap();
    let toggle_buttons: Vec<&str> = overflow_reply
        .rows
        .iter()
        .flat_map(|row| match row {
            ControlPanelRow::Buttons { buttons, .. } => buttons
                .iter()
                .filter(|b| b.action_id == "panel:signal_toggle")
                .filter_map(|b| b.value.as_deref())
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect();
    assert_eq!(
        toggle_buttons.len(),
        6,
        "must cap signal toggle buttons at 6, got {toggle_buttons:?}"
    );
    assert!(
        toggle_buttons.contains(&"rule-8"),
        "recently matched rule-8 must be prioritized in top 6 buttons: {toggle_buttons:?}"
    );
    assert!(
        overflow_reply
            .summary_markdown
            .contains("pi daemon signals"),
        "overflow view must display CLI hint: {}",
        overflow_reply.summary_markdown
    );

    // Pausing an enabled zero-match rule in top 6 keeps it visible in top 6 so user can immediately click Resume.
    let overflow_pause_panel = runner
        .handle_control_action(
            &owner_dm,
            ControlAction::PanelAction {
                action_id: "panel:signal_toggle".to_owned(),
                value: Some("rule-1".to_owned()),
            },
            &control_ctx(&owner_dm),
            12_000,
        )
        .await
        .unwrap()
        .updated_panel
        .unwrap();
    let toggle_buttons_after_pause: Vec<(&str, &str)> = overflow_pause_panel
        .rows
        .iter()
        .flat_map(|row| match row {
            ControlPanelRow::Buttons { buttons, .. } => buttons
                .iter()
                .filter(|b| b.action_id == "panel:signal_toggle")
                .filter_map(|b| b.value.as_deref().map(|v| (v, b.label.as_str())))
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect();
    assert!(
        toggle_buttons_after_pause
            .iter()
            .any(|(id, label)| *id == "rule-1" && label.contains("恢复")),
        "pausing zero-match rule-1 must keep its Resume button in top 6: {toggle_buttons_after_pause:?}"
    );

    spawned.stop_and_join().await.unwrap();
}

#[tokio::test]
async fn test_panel_displays_wiki_revision_and_handles_dream_apply_discard_rollback_with_owner_auth()
 {
    use pi_core::AbortSignal;
    use pi_daemon::{DaemonEngine, DaemonEngineOptions, PairingService};
    use pi_plugin::channel::{
        ChannelDeliveryError, ChannelPlugin, ChannelPluginDriver, ChannelRuntimeContext,
        OutboundDelivery, OutboundReceipt,
    };
    use pi_plugin_memory_wiki::{
        CursorTable, StagingReport, StagingRunStatus, acquire_publish_lock, save_staging_report,
    };
    use tokio::sync::Notify;

    struct WikiPanelChannel {
        runtime: Mutex<Option<ChannelRuntimeContext>>,
        started_notify: Arc<Notify>,
        delivered: Mutex<Vec<OutboundDelivery>>,
        delivered_notify: Arc<Notify>,
    }

    impl WikiPanelChannel {
        fn new() -> Self {
            Self {
                runtime: Mutex::new(None),
                started_notify: Arc::new(Notify::new()),
                delivered: Mutex::new(Vec::new()),
                delivered_notify: Arc::new(Notify::new()),
            }
        }
    }

    #[async_trait::async_trait]
    impl ChannelPlugin for WikiPanelChannel {
        type Options = ();

        fn channel_id(&self) -> &str {
            "feishu"
        }

        async fn start(
            &self,
            runtime: ChannelRuntimeContext,
            cancel: AbortSignal,
        ) -> Result<(), pi_plugin::PluginError> {
            *self.runtime.lock().unwrap() = Some(runtime);
            self.started_notify.notify_waiters();
            cancel.wait().await;
            Ok(())
        }

        async fn deliver(
            &self,
            item: OutboundDelivery,
            _signal: AbortSignal,
        ) -> Result<OutboundReceipt, ChannelDeliveryError> {
            self.delivered.lock().unwrap().push(item);
            self.delivered_notify.notify_waiters();
            Ok(OutboundReceipt::with_message_id("om_wiki_panel_1"))
        }
    }

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let cwd = root.join("cwd");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&agent_dir).unwrap();
    fs::write(
        agent_dir.join("memory.json"),
        json!({
            "version": 1,
            "enabled": true,
            "provider": "wiki",
            "providers": {
                "wiki": {
                    "dreaming": {
                        "minSessions": 1,
                        "publishMode": "review"
                    }
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let runner = Arc::new(
        DaemonSessionRunner::new(base_coding_config(&cwd, &agent_dir, "m-1"), store.clone())
            .unwrap(),
    );
    let owner_dm = ThreadKey::new("feishu", "dm-owner");
    pairing
        .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
        .unwrap();

    let wiki = runner.wiki_store();

    // Publish initial rev-1 so rollback has an earlier revision target after rev-2 is applied.
    let (base0, ws0, snap0) = wiki.prepare_staging_workspace("seed-rev-1").unwrap();
    fs::write(ws0.join("pages/init.md"), "# Init\nInitial page.\n").unwrap();
    fs::write(
        ws0.join("index.md"),
        "# Memory Wiki Index\n- [Init](pages/init.md)\n",
    )
    .unwrap();
    wiki.publish_staging_workspace("seed-rev-1", base0, &snap0, 2_000)
        .unwrap();

    // Seed a staged `pending_review` run (`dream-rev-2`) ready to apply.
    let (base1, ws1, snap1) = wiki.prepare_staging_workspace("dream-rev-2").unwrap();
    fs::write(ws1.join("pages/ops.md"), "# Ops\nNew runbook.\n").unwrap();
    fs::write(
        ws1.join("index.md"),
        "# Memory Wiki Index\n- [Init](pages/init.md)\n- [Ops](pages/ops.md)\n",
    )
    .unwrap();
    {
        let lock = acquire_publish_lock(wiki.store_dir()).unwrap();
        let mut cursors = CursorTable::load(wiki.store_dir()).unwrap();
        let cand_path = wiki
            .staging_root()
            .join("dream-rev-2")
            .join("candidates")
            .join("s-apply.md");
        fs::write(&cand_path, "- Durable ops note\n").unwrap();
        cursors.record_phase1_analyzed(
            "s-apply",
            "daemon",
            agent_dir.join("daemon/sessions/s-apply.jsonl"),
            128,
            2_500,
            cand_path,
            2_500,
        );
        cursors.save_locked(wiki.store_dir(), &lock).unwrap();
    }
    save_staging_report(
        wiki.store_dir(),
        &StagingReport {
            run_id: "dream-rev-2".to_owned(),
            base_revision: base1,
            published_revision: None,
            focus: None,
            status: StagingRunStatus::PendingReview,
            summary_markdown: Some("Added Ops runbook".to_owned()),
            diff_markdown: Some("- + `pages/ops.md`".to_owned()),
            added_pages: vec!["pages/ops.md".to_owned()],
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
            analyzed_sessions: vec!["s-apply".to_owned()],
            pre_run_committed_offsets: std::collections::BTreeMap::from([(
                "s-apply".to_owned(),
                0,
            )]),
            inbox_snapshot: snap1,
            created_at_ms: 3_000,
            resolved_at_ms: None,
            error: None,
        },
    )
    .unwrap();

    let channel = Arc::new(WikiPanelChannel::new());
    let driver = Arc::new(
        ChannelPluginDriver::new(vec![Arc::clone(&channel) as Arc<dyn ChannelPlugin>]).unwrap(),
    );
    let started_wait = channel.started_notify.notified();
    tokio::pin!(started_wait);
    started_wait.as_mut().enable();

    let bound = DaemonEngine::bind_with_dir(
        daemon_dir,
        store,
        driver,
        Arc::clone(&runner) as Arc<dyn DaemonSessionHost>,
        None,
        DaemonEngineOptions {
            idle_check_interval: Duration::from_millis(50),
            outbox_dispatch_interval: Duration::from_millis(20),
            ..DaemonEngineOptions::default()
        },
    )
    .unwrap();
    let spawned = bound.spawn();
    tokio::time::timeout(Duration::from_secs(2), started_wait)
        .await
        .expect("channel started");
    let runtime = channel.runtime.lock().unwrap().clone().unwrap();

    // 1. Open `/panel`: summary shows `Wiki rev-1 · 1 页` and inline Apply / Discard buttons.
    let delivered_wait = channel.delivered_notify.notified();
    tokio::pin!(delivered_wait);
    delivered_wait.as_mut().enable();
    runtime
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Control {
                    action: ControlAction::Command {
                        command: "/panel".to_owned(),
                    },
                },
            )
            .with_dedupe_key("wiki-panel-open-1"),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), delivered_wait)
        .await
        .expect("main panel delivered");
    let main_panel = channel
        .delivered
        .lock()
        .unwrap()
        .last()
        .and_then(|d| d.control_panel.clone())
        .expect("main panel payload");
    assert!(
        main_panel.summary_markdown.contains("Wiki rev-1 · 1 页"),
        "panel summary must display Wiki rev-1 · 1 页: {}",
        main_panel.summary_markdown
    );
    let has_apply = main_panel.rows.iter().any(|row| match row {
        ControlPanelRow::Buttons { buttons, .. } => buttons.iter().any(|b| {
            b.action_id == "panel:dream_apply" && b.value.as_deref() == Some("dream-rev-2")
        }),
        _ => false,
    });
    let has_discard = main_panel.rows.iter().any(|row| match row {
        ControlPanelRow::Buttons { buttons, .. } => buttons.iter().any(|b| {
            b.action_id == "panel:dream_discard" && b.value.as_deref() == Some("dream-rev-2")
        }),
        _ => false,
    });
    assert!(
        has_apply && has_discard,
        "expected Apply & Discard buttons in {main_panel:?}"
    );

    // 2. Non-Owner clicking `panel:dream_apply` is rejected and leaves rev-1 untouched.
    let non_owner = runtime
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("ou_intruder"),
                InboundKind::Control {
                    action: ControlAction::PanelAction {
                        action_id: "panel:dream_apply".to_owned(),
                        value: Some("dream-rev-2".to_owned()),
                    },
                },
            )
            .with_dedupe_key("wiki-apply-intruder"),
        )
        .await
        .unwrap();
    assert!(non_owner.ignored);
    assert!(non_owner.sync_reply.is_none());
    assert_eq!(wiki.current_revision().unwrap().unwrap().revision, 1);

    // 3. Owner clicking `panel:dream_apply` returns synchronously (<3s) with updated panel & rev-2 published.
    let t_apply = Instant::now();
    let apply_receipt = runtime
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Control {
                    action: ControlAction::PanelAction {
                        action_id: "panel:dream_apply".to_owned(),
                        value: Some("dream-rev-2".to_owned()),
                    },
                },
            )
            .with_dedupe_key("wiki-apply-owner"),
        )
        .await
        .unwrap();
    assert!(t_apply.elapsed() < Duration::from_secs(3));
    let applied_panel = apply_receipt
        .sync_reply
        .expect("sync reply for dream_apply")
        .updated_panel
        .expect("updated panel after apply");
    assert!(
        applied_panel.summary_markdown.contains("Wiki rev-2 · 2 页"),
        "expected rev-2 after apply: {}",
        applied_panel.summary_markdown
    );
    assert_eq!(wiki.current_revision().unwrap().unwrap().revision, 2);
    let cursors_after_apply = CursorTable::load(wiki.store_dir()).unwrap();
    assert_eq!(
        cursors_after_apply
            .sessions
            .get("s-apply")
            .unwrap()
            .committed_byte_offset,
        128
    );

    // 4. Owner clicking `panel:dream_rollback` switches pointer back to rev-1 and refreshes panel.
    let rollback_receipt = runtime
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Control {
                    action: ControlAction::PanelAction {
                        action_id: "panel:dream_rollback".to_owned(),
                        value: Some("1".to_owned()),
                    },
                },
            )
            .with_dedupe_key("wiki-rollback-owner"),
        )
        .await
        .unwrap();
    let rolled_panel = rollback_receipt
        .sync_reply
        .expect("sync reply for rollback")
        .updated_panel
        .expect("updated panel after rollback");
    assert!(rolled_panel.summary_markdown.contains("Wiki rev-1 · 1 页"));
    assert_eq!(wiki.current_revision().unwrap().unwrap().revision, 1);

    // 5. Stage another pending_review run and click `panel:dream_discard`: marks discarded & advances committed offset.
    let (base2, _ws2, snap2) = wiki.prepare_staging_workspace("dream-discard-3").unwrap();
    {
        let lock = acquire_publish_lock(wiki.store_dir()).unwrap();
        let mut cursors = CursorTable::load(wiki.store_dir()).unwrap();
        let cand_path = wiki
            .staging_root()
            .join("dream-discard-3")
            .join("candidates")
            .join("s-discard.md");
        fs::write(&cand_path, "- Unwanted draft\n").unwrap();
        cursors.record_phase1_analyzed(
            "s-discard",
            "daemon",
            agent_dir.join("daemon/sessions/s-discard.jsonl"),
            256,
            5_000,
            cand_path,
            5_000,
        );
        cursors.save_locked(wiki.store_dir(), &lock).unwrap();
    }
    save_staging_report(
        wiki.store_dir(),
        &StagingReport {
            run_id: "dream-discard-3".to_owned(),
            base_revision: base2,
            published_revision: None,
            focus: None,
            status: StagingRunStatus::PendingReview,
            summary_markdown: Some("Draft to discard".to_owned()),
            diff_markdown: None,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
            analyzed_sessions: vec!["s-discard".to_owned()],
            pre_run_committed_offsets: std::collections::BTreeMap::from([(
                "s-discard".to_owned(),
                0,
            )]),
            inbox_snapshot: snap2,
            created_at_ms: 5_000,
            resolved_at_ms: None,
            error: None,
        },
    )
    .unwrap();

    let discard_receipt = runtime
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("ou_owner"),
                InboundKind::Control {
                    action: ControlAction::PanelAction {
                        action_id: "panel:dream_discard".to_owned(),
                        value: Some("dream-discard-3".to_owned()),
                    },
                },
            )
            .with_dedupe_key("wiki-discard-owner"),
        )
        .await
        .unwrap();
    assert!(
        discard_receipt
            .sync_reply
            .expect("sync reply for discard")
            .updated_panel
            .is_some()
    );
    assert_eq!(wiki.current_revision().unwrap().unwrap().revision, 1);
    let cursors_after_discard = CursorTable::load(wiki.store_dir()).unwrap();
    assert_eq!(
        cursors_after_discard
            .sessions
            .get("s-discard")
            .unwrap()
            .committed_byte_offset,
        256
    );
    assert_eq!(cursors_after_discard.pending_reduce_count(), 0);

    spawned.stop_and_join().await.unwrap();
}
