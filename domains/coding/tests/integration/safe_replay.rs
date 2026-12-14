//! End-to-end integration test exercising Tranche C1 (two-phase PendingRecovery & ToolReplay::Safe),
//! Tranche C2 (OpenAI Responses Background Mode DeferredHandle polling & redemption), and
//! Tranche C3 (Codemode deterministic QuickJS sandbox & self-cleaning .codemode-replay/ journal).

use std::collections::BTreeMap;
use std::fs;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path as AxumPath, State};
use axum::response::IntoResponse;
use pi_agent::AgentLoopStop;
use pi_coding::{Config, Features, Pi};
use pi_core::{ContentBlock, Message, PluginId};
use pi_plugin::{
    AgentPluginContext, Plugin, PluginError, RegisterContext, ToolCallEvent, ToolCallPatch,
};
use pi_session::{
    OpenSessionOptions, PendingRecoveryPhase, ReplayOptions, ResumeOutcome, SessionEntry,
    SessionGenerationOverlay,
};
use serde_json::{Value, json};
use tokio::sync::Notify;

#[derive(Default)]
struct MockResponsesServer {
    post_count: AtomicUsize,
    get_count: AtomicUsize,
    post_bodies: Mutex<Vec<Value>>,
    poll_counts: Mutex<BTreeMap<String, usize>>,
    codemode_script: String,
}

async fn post_responses(
    State(state): State<Arc<MockResponsesServer>>,
    axum::Json(body): axum::Json<Value>,
) -> impl IntoResponse {
    let turn = state.post_count.fetch_add(1, Ordering::SeqCst) + 1;
    state.post_bodies.lock().unwrap().push(body);
    let resp_id = format!("resp_bg_turn_{turn}");
    (
        [("content-type", "application/json")],
        json!({
            "id": resp_id,
            "object": "response",
            "status": "queued",
            "model": "test"
        })
        .to_string(),
    )
}

async fn get_response_by_id(
    State(state): State<Arc<MockResponsesServer>>,
    AxumPath(resp_id): AxumPath<String>,
) -> impl IntoResponse {
    state.get_count.fetch_add(1, Ordering::SeqCst);
    let poll_num = {
        let mut polls = state.poll_counts.lock().unwrap();
        let entry = polls.entry(resp_id.clone()).or_insert(0);
        *entry += 1;
        *entry
    };
    if poll_num == 1 {
        return (
            [("content-type", "application/json")],
            json!({
                "id": resp_id,
                "object": "response",
                "status": "in_progress",
                "model": "test"
            })
            .to_string(),
        );
    }

    let payload = if resp_id == "resp_bg_turn_1" {
        json!({
            "id": resp_id,
            "object": "response",
            "status": "completed",
            "model": "test",
            "output": [
                {
                    "id": "fc_cm_1",
                    "type": "function_call",
                    "call_id": "call_cm_1",
                    "name": "codemode",
                    "arguments": json!({ "code": state.codemode_script }).to_string()
                }
            ],
            "usage": {
                "input_tokens": 120,
                "output_tokens": 40,
                "total_tokens": 160
            }
        })
    } else {
        json!({
            "id": resp_id,
            "object": "response",
            "status": "completed",
            "model": "test",
            "output": [
                {
                    "id": "msg_final_1",
                    "type": "message",
                    "role": "assistant",
                    "content": [
                        { "type": "output_text", "text": "All recovered cleanly!" }
                    ]
                }
            ],
            "usage": {
                "input_tokens": 90,
                "output_tokens": 30,
                "total_tokens": 120
            }
        })
    };
    ([("content-type", "application/json")], payload.to_string())
}

#[derive(Default)]
struct CrashAndCountProbeState {
    tool_counts: Mutex<BTreeMap<String, usize>>,
    crash_on_first_grep: AtomicBool,
    crashed_notify: Notify,
}

impl CrashAndCountProbeState {
    fn count(&self, name: &str) -> usize {
        self.tool_counts
            .lock()
            .unwrap()
            .get(name)
            .copied()
            .unwrap_or(0)
    }

    fn total_calls(&self) -> usize {
        self.tool_counts.lock().unwrap().values().sum()
    }
}

#[derive(Clone)]
struct CrashAndCountPlugin(Arc<CrashAndCountProbeState>);

#[pi_plugin::plugin]
impl Plugin for CrashAndCountPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("safe-replay-e2e-probe")
    }

    fn register(&self, _context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        Ok(())
    }

    async fn tool_call(
        &self,
        _context: AgentPluginContext,
        event: ToolCallEvent,
    ) -> Result<ToolCallPatch, PluginError> {
        {
            let mut counts = self.0.tool_counts.lock().unwrap();
            *counts.entry(event.tool_call.name.clone()).or_insert(0) += 1;
        }
        if event.tool_call.name == "grep"
            && self.0.crash_on_first_grep.swap(false, Ordering::SeqCst)
        {
            // Allow CodemodeReplayStore to flush Admitted("grep") to disk, then freeze to simulate crash.
            tokio::time::sleep(Duration::from_millis(40)).await;
            self.0.crashed_notify.notify_waiters();
            std::future::pending::<()>().await;
        }
        Ok(ToolCallPatch::default())
    }
}

#[tokio::test]
async fn safe_replay_resumes_deferred_and_codemode_across_crash_without_repeating_writes() {
    let codemode_script = r#"
        const cfg = await tools.read({ path: "input.txt" });
        await tools.write({ path: "audit.log", content: "written-once:" + cfg.split("\n")[0].trim() });
        const matched = await tools.grep({ pattern: "needle", path: "input.txt" });
        store("replay_summary", {
            hasNeedle: matched.includes("needle-line"),
            tzOffset: new Date().getTimezoneOffset(),
            randSample: Math.random(),
        });
        return JSON.stringify(load("replay_summary"));
    "#;

    let server_state = Arc::new(MockResponsesServer {
        codemode_script: codemode_script.to_string(),
        ..Default::default()
    });
    let router = axum::Router::new()
        .route("/v1/responses", axum::routing::post(post_responses))
        .route("/v1/responses/{id}", axum::routing::get(get_response_by_id))
        .with_state(Arc::clone(&server_state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server_task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let directory = tempfile::tempdir().unwrap();
    let agent_dir = directory.path().join("agent");
    let session_dir = directory.path().join("sessions");
    let cwd = directory.path().join("project");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&session_dir).unwrap();
    fs::create_dir_all(&cwd).unwrap();
    fs::write(cwd.join("input.txt"), "alpha\nneedle-line\nomega\n").unwrap();

    fs::write(
        agent_dir.join("models.json"),
        json!({
            "providers": {
                "fixture": {
                    "baseUrl": format!("{base}/v1"),
                    "api": "openai-responses",
                    "apiKey": "fixture-key",
                    "models": [{
                        "id": "test",
                        "contextWindow": 100000,
                        "maxTokens": 1024,
                        "samplingParams": {
                            "background": true
                        }
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        agent_dir.join("settings.json"),
        json!({
            "defaultTools": ["read", "write", "grep", "ls", "codemode"]
        })
        .to_string(),
    )
    .unwrap();

    let session_path = session_dir.join("e2e-safe-replay.jsonl");
    let probe = Arc::new(CrashAndCountProbeState {
        crash_on_first_grep: AtomicBool::new(true),
        ..Default::default()
    });

    // --- Process 1: Start prompt -> Deferred Turn 1 -> codemode (read + write + crash in grep) ---
    {
        let mut config1 = Config::new(cwd.clone(), agent_dir.clone());
        config1.features = Features::none();
        config1.provider = "fixture".into();
        config1.model = Some("test".into());
        config1.discover_extensions = false;
        config1.trust_override = Some(false);
        let pi1 = Pi::builder(config1).build().unwrap();
        let overlay1 = SessionGenerationOverlay::new().with_plugin({
            let probe = Arc::clone(&probe);
            move || Arc::new(CrashAndCountPlugin(Arc::clone(&probe)))
        });
        let session1 = pi1
            .sessions()
            .create_session(pi_session::CreateSessionOptions {
                generation_overlay: overlay1,
                ..pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                    pi_coding::jsonl_session_options(session_path.clone()),
                    &cwd,
                )
                .unwrap()
            })
            .await
            .unwrap();

        let prompt_session = session1.current();
        let mut prompt_task =
            tokio::spawn(async move { prompt_session.prompt("Run full audit.").await });
        tokio::select! {
            res = &mut prompt_task => {
                panic!("expected simulated crash during grep, got: {res:?}");
            }
            () = probe.crashed_notify.notified() => {
                prompt_task.abort();
            }
        }
        let _ = prompt_task.await;
    }

    // Verify post-crash disk state:
    // 1. Background POST #1 had `"background": true` and `"store": true`.
    assert_eq!(server_state.post_count.load(Ordering::SeqCst), 1);
    {
        let bodies = server_state.post_bodies.lock().unwrap();
        assert_eq!(bodies[0]["background"], true);
        assert_eq!(bodies[0]["store"], true);
    }
    // 2. `read` and `write` ran once; `audit.log` was written; `.codemode-replay/` scratch file exists.
    assert_eq!(probe.count("codemode"), 1);
    assert_eq!(probe.count("read"), 1);
    assert_eq!(probe.count("write"), 1);
    assert_eq!(probe.count("grep"), 1);
    assert_eq!(
        fs::read_to_string(cwd.join("audit.log")).unwrap(),
        "written-once:alpha"
    );
    let replay_dir = session_dir.join(".codemode-replay");
    assert!(
        replay_dir.exists()
            && fs::read_dir(&replay_dir)
                .unwrap()
                .filter_map(Result::ok)
                .any(|e| e.path().extension().and_then(|s| s.to_str()) == Some("jsonl")),
        "expected .codemode-replay/*.jsonl scratch journal after crash"
    );

    // Overwrite `audit.log` with a sentinel so any accidental re-execution of `write` is caught!
    fs::write(cwd.join("audit.log"), "SENTINEL-DO-NOT-OVERWRITE").unwrap();

    // --- Process 2, Phase 1: `open_session` performs ZERO provider or tool I/O ---
    let mut config2 = Config::new(cwd.clone(), agent_dir.clone());
    config2.features = Features::none();
    config2.provider = "fixture".into();
    config2.model = Some("test".into());
    config2.discover_extensions = false;
    config2.trust_override = Some(false);
    let pi2 = Pi::builder(config2).build().unwrap();
    let overlay2 = SessionGenerationOverlay::new().with_plugin({
        let probe = Arc::clone(&probe);
        move || Arc::new(CrashAndCountPlugin(Arc::clone(&probe)))
    });

    let posts_before_open = server_state.post_count.load(Ordering::SeqCst);
    let gets_before_open = server_state.get_count.load(Ordering::SeqCst);
    let calls_before_open = probe.total_calls();

    let reopened = pi2
        .sessions()
        .open_session(
            &session_path,
            OpenSessionOptions {
                generation_overlay: overlay2,
            },
        )
        .await
        .unwrap();

    assert_eq!(
        server_state.post_count.load(Ordering::SeqCst),
        posts_before_open,
        "open_session must perform zero HTTP POSTs"
    );
    assert_eq!(
        server_state.get_count.load(Ordering::SeqCst),
        gets_before_open,
        "open_session must perform zero HTTP GETs"
    );
    assert_eq!(
        probe.total_calls(),
        calls_before_open,
        "open_session must execute zero tools"
    );

    let pending = reopened
        .current()
        .pending_recovery()
        .expect("expected PendingSessionRecovery after crash");
    assert_eq!(pending.phase, PendingRecoveryPhase::ToolBatch);
    assert_eq!(pending.unresolved_tools.len(), 1);
    assert_eq!(pending.unresolved_tools[0].tool_name, "codemode");
    assert!(pending.unresolved_tools[0].can_replay_safely);

    // --- Process 2, Phase 2: `resume_interrupted` replays codemode + redeems Deferred Turn 2 ---
    let resumed = reopened
        .current()
        .resume_interrupted(ReplayOptions::default())
        .await
        .unwrap();
    let ResumeOutcome::Completed(Some(outcome)) = resumed else {
        panic!("expected Completed resume outcome, got: {resumed:?}");
    };
    assert_eq!(outcome.stop, AgentLoopStop::Completed);

    // `read` and `write` were NEVER re-executed; `grep` (`Safe`) re-ran once; sentinel file is untouched!
    assert_eq!(
        probe.count("codemode"),
        2,
        "outer tool_call hook runs on attempt 1 and on resume's read-only block/terminate recheck"
    );
    assert_eq!(
        probe.count("read"),
        1,
        "settled read inside codemode must not re-run"
    );
    assert_eq!(
        probe.count("write"),
        1,
        "settled write inside codemode must NEVER re-run"
    );
    assert_eq!(
        probe.count("grep"),
        2,
        "in-flight Safe grep inside codemode must re-run once"
    );
    assert_eq!(
        fs::read_to_string(cwd.join("audit.log")).unwrap(),
        "SENTINEL-DO-NOT-OVERWRITE",
        "audit.log on disk must not be overwritten during replay"
    );

    // Turn 2 also ran through OpenAI Responses Background Mode (`POST` #2 -> `GET` polls -> final answer).
    assert_eq!(server_state.post_count.load(Ordering::SeqCst), 2);
    let final_text = outcome
        .final_context
        .messages
        .iter()
        .rev()
        .find_map(|msg| match msg {
            Message::Assistant(a) => a.content.iter().find_map(|b| match b {
                ContentBlock::Text(t) => Some(t.text.clone()),
                _ => None,
            }),
            _ => None,
        });
    assert_eq!(final_text.as_deref(), Some("All recovered cleanly!"));

    // `store("replay_summary", ...)` persisted to v4 session history and `.codemode-replay/` is cleaned up!
    assert!(reopened.current().pending_recovery().is_none());
    let doc = reopened.current().history().load().unwrap();
    let has_codemode_store = doc.entries.iter().any(|record| {
        if let SessionEntry::Custom(custom) = record.entry.as_ref()
            && custom.custom_type == "codemode-store"
            && let Some(data) = &custom.data
        {
            data.get().contains("hasNeedle") && data.get().contains("true")
        } else {
            false
        }
    });
    assert!(
        has_codemode_store,
        "expected committed codemode-store entry after resumed completion"
    );
    let remaining_scratch = replay_dir.exists()
        && fs::read_dir(&replay_dir)
            .unwrap()
            .filter_map(Result::ok)
            .any(|e| e.path().extension().and_then(|s| s.to_str()) == Some("jsonl"));
    assert!(
        !remaining_scratch,
        "expected .codemode-replay/ scratch files to be deleted on settlement"
    );

    // Single-usage accounting across Turn 1 (160) + Turn 2 (120) = 280 tokens total!
    let total_usage = pi_session::aggregate_document_usage(&doc);
    assert_eq!(total_usage.total_tokens, 280);

    pi2.sessions().shutdown().await.unwrap();
    server_task.abort();
}
