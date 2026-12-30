use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use pi_channel_sdk::{ChannelPrincipal, InboundEnvelope, InboundKind, OutboundLevel, ThreadKey};
use pi_coding::{Config, Features};
use pi_daemon::{
    DaemonSessionRunner, DaemonStore, DurableInbox, DurableOutbox, PairingService,
    PrivateDaemonDir, TIMER_CHANNEL_ID, TIMER_PRINCIPAL_ID,
};
use pi_plugin_budget::BudgetService;
use serde_json::Value;

use crate::common::{
    base_coding_config as shared_coding_config, sse_text_response, write_budget_json,
    write_models_json_with,
};

#[derive(Clone)]
enum MockReply {
    Text {
        content: String,
        prompt_tokens: u64,
        completion_tokens: u64,
    },
}

struct BudgetMockServer {
    base_url: String,
    captured: Arc<Mutex<Vec<Value>>>,
    task: tokio::task::JoinHandle<()>,
}

impl BudgetMockServer {
    async fn start(handler: impl Fn(&Value) -> MockReply + Send + Sync + 'static) -> Self {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let handler: Arc<dyn Fn(&Value) -> MockReply + Send + Sync> = Arc::new(handler);
        let app = axum::Router::new().route(
            "/v1/chat/completions",
            axum::routing::post({
                let captured = Arc::clone(&captured);
                let handler = Arc::clone(&handler);
                move |axum::Json(req): axum::Json<Value>| {
                    let captured = Arc::clone(&captured);
                    let handler = Arc::clone(&handler);
                    async move {
                        captured.lock().unwrap().push(req.clone());
                        let MockReply::Text {
                            content,
                            prompt_tokens,
                            completion_tokens,
                        } = handler(&req);
                        sse_text_response(
                            "budget-test",
                            "priced-model",
                            &content,
                            Some((prompt_tokens, completion_tokens)),
                        )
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
            captured,
            task,
        }
    }

    fn request_count(&self) -> usize {
        self.captured.lock().unwrap().len()
    }
}

impl Drop for BudgetMockServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Rate: $1,000 per 1,000,000 tokens -> 1 token == $0.001 (so 850 tokens == $0.85).
fn write_priced_models_json(agent_dir: &Path, base_url: &str) {
    write_models_json_with(
        agent_dir,
        "budget-fixture",
        base_url,
        "fixture-key",
        &["priced-model"],
        Some(1000.0),
    );
}

fn base_coding_config(cwd: &Path, agent_dir: &Path, subagents: bool) -> Config {
    let mut features = Features::none();
    features.subagents = subagents;
    shared_coding_config(cwd, agent_dir, "budget-fixture", "priced-model", features)
}

#[tokio::test]
async fn daemon_budget_breach_sends_deduplicated_owner_digest_and_never_retries() {
    let temp = tempfile::tempdir().unwrap();
    let cwd = temp.path().join("repo");
    let agent_dir = temp.path().join("agent");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&agent_dir).unwrap();

    // Cap is $0.00 (already at 100% breach before Wake 1).
    let server = BudgetMockServer::start(|_| {
        panic!("daemon must never call provider when budget is already exhausted")
    })
    .await;

    write_priced_models_json(&agent_dir, &server.base_url);
    write_budget_json(&agent_dir, 200.0, 0.0);
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing.clone());

    let owner_thread = ThreadKey::new("local-webhook", "dm-owner");
    pairing
        .bind_owner("local-webhook", "owner-alice", &owner_thread, true, 1_000)
        .unwrap();

    let cfg = base_coding_config(&cwd, &agent_dir, false);
    let runner = DaemonSessionRunner::new(cfg, store).unwrap();

    // Run two consecutive background timer wakes while budget is exhausted.
    for (idx, ts_ms) in [(1, 2_000_i64), (2, 3_000_i64)] {
        let timer_thread = ThreadKey::new(TIMER_CHANNEL_ID, format!("job:job-{idx}"));
        inbox
            .admit_trusted(
                InboundEnvelope::new(
                    timer_thread,
                    ChannelPrincipal::new(TIMER_PRINCIPAL_ID).with_verified_owner(true),
                    InboundKind::TimerWake {
                        job_id: format!("job-{idx}"),
                        job_name: format!("nightly-{idx}"),
                        prompt: "run scheduled sweep".into(),
                        workspace_hint: None,
                        chain_depth: 0,
                        timeout_seconds: None,
                        cwd: None,
                        workspace: None,
                        options: None,
                    },
                )
                .with_dedupe_key(format!("wake-{idx}")),
                ts_ms,
            )
            .unwrap();
        let claim = inbox.claim_next_ready(ts_ms, 4).unwrap().unwrap();
        let _outcome = runner.execute_claim(claim).await.unwrap();
    }

    assert_eq!(server.request_count(), 0);
    let budget_digests: Vec<_> = outbox
        .list_records()
        .unwrap()
        .into_iter()
        .filter(|r| {
            r.level == OutboundLevel::Digest
                && r.target.as_ref() == Some(&owner_thread)
                && r.body.contains("Budget limit reached")
        })
        .collect();
    assert_eq!(
        budget_digests.len(),
        1,
        "expected exactly 1 deduplicated Digest budget alert across 2 wakes, got: {budget_digests:?}"
    );

    runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn daemon_warn_threshold_enqueues_owner_digest_and_records_daemon_origin() {
    let temp = tempfile::tempdir().unwrap();
    let cwd = temp.path().join("repo");
    let agent_dir = temp.path().join("agent");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&agent_dir).unwrap();

    // Wake 1 spends 850 tokens = $0.85 (crossing 80% warnAt of $1.00 window); Wake 2 spends 50 tokens = $0.05 ($0.90 total, still >= 80% so warn is latched).
    let call_idx = Arc::new(Mutex::new(0_u32));
    let server = BudgetMockServer::start({
        let call_idx = Arc::clone(&call_idx);
        move |_| {
            let mut g = call_idx.lock().unwrap();
            *g += 1;
            let tokens = if *g == 1 { 850 } else { 50 };
            MockReply::Text {
                content: "No urgent anomalies.".into(),
                prompt_tokens: tokens,
                completion_tokens: 0,
            }
        }
    })
    .await;

    write_priced_models_json(&agent_dir, &server.base_url);
    write_budget_json(&agent_dir, 200.0, 1.00);
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing.clone());

    let owner_thread = ThreadKey::new("local-webhook", "dm-owner");
    pairing
        .bind_owner("local-webhook", "owner-alice", &owner_thread, true, 1_000)
        .unwrap();

    let cfg = base_coding_config(&cwd, &agent_dir, false);
    let runner = DaemonSessionRunner::new(cfg, store).unwrap();

    for (idx, ts_ms) in [(1, 2_000_i64), (2, 3_000_i64)] {
        let timer_thread = ThreadKey::new(TIMER_CHANNEL_ID, "job:monitor");
        inbox
            .admit_trusted(
                InboundEnvelope::new(
                    timer_thread,
                    ChannelPrincipal::new(TIMER_PRINCIPAL_ID).with_verified_owner(true),
                    InboundKind::TimerWake {
                        job_id: "monitor".into(),
                        job_name: "monitor".into(),
                        prompt: "check health".into(),
                        workspace_hint: None,
                        chain_depth: 0,
                        timeout_seconds: None,
                        cwd: None,
                        workspace: None,
                        options: None,
                    },
                )
                .with_dedupe_key(format!("warn-wake-{idx}")),
                ts_ms,
            )
            .unwrap();
        let claim = inbox.claim_next_ready(ts_ms, 4).unwrap().unwrap();
        let _ = runner.execute_claim(claim).await.unwrap();
    }

    assert_eq!(server.request_count(), 2);
    let warn_digests: Vec<_> = outbox
        .list_records()
        .unwrap()
        .into_iter()
        .filter(|r| {
            r.level == OutboundLevel::Digest
                && r.target.as_ref() == Some(&owner_thread)
                && r.body.contains("Budget warning")
        })
        .collect();
    assert_eq!(warn_digests.len(), 1);

    let report = BudgetService::from_agent_dir(&agent_dir)
        .status_report()
        .unwrap();
    assert!(report.contains("[daemon]"), "report: {report}");

    runner.shutdown().await.unwrap();
}
