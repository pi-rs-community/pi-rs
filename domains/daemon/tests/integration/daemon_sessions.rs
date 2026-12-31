use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use pi_channel_sdk::{
    ChannelPrincipal, InboundEnvelope, InboundKind, OutboundLevel, ReplyPolicy, ThreadKey,
};
use pi_coding::{Config, Features, ProductSessionFactory, ProjectTrustService};
use pi_daemon::{
    DaemonSessionRunner, DaemonStore, DurableInbox, DurableOutbox, ManagedWorktreeService,
    PairingService, PrivateDaemonDir,
};
use pi_mcp::{McpOAuthCredentialStore, McpOAuthTokens};
use pi_session::SessionManager;
use pi_settings::{DefaultProjectTrust, SettingsManager};
use serde_json::{Value, json};

use crate::common::{
    MockOpenAiServer, ScriptedTurn, init_git_repo_with_files, run_git, write_models_json,
};

#[derive(Clone)]
struct MockMcpToolDef {
    name: &'static str,
    description: &'static str,
    read_only_hint: Option<bool>,
    response_text: &'static str,
}

#[derive(Default)]
struct MockMcpState {
    called_tools: Vec<String>,
    captured_auth_headers: Vec<Option<String>>,
}

struct MockMcpServer {
    url: String,
    state: Arc<Mutex<MockMcpState>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockMcpServer {
    async fn start_with_tools(tools: Vec<MockMcpToolDef>) -> Self {
        let state = Arc::new(Mutex::new(MockMcpState::default()));
        let tools = Arc::new(tools);
        let app = axum::Router::new().route(
            "/mcp",
            axum::routing::post({
                let state = Arc::clone(&state);
                let tools = Arc::clone(&tools);
                move |headers: HeaderMap, axum::Json(request): axum::Json<Value>| {
                    let state = Arc::clone(&state);
                    let tools = Arc::clone(&tools);
                    async move { mcp_jsonrpc_response(state, &tools, &headers, request) }
                }
            })
            .delete(|| async { StatusCode::NO_CONTENT }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self { url, state, task }
    }

    fn called_tools(&self) -> Vec<String> {
        self.state.lock().unwrap().called_tools.clone()
    }

    fn captured_auth_headers(&self) -> Vec<Option<String>> {
        self.state.lock().unwrap().captured_auth_headers.clone()
    }
}

impl Drop for MockMcpServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn mcp_jsonrpc_response(
    state: Arc<Mutex<MockMcpState>>,
    tools: &[MockMcpToolDef],
    headers: &HeaderMap,
    request: Value,
) -> Response {
    let auth_header = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(ToOwned::to_owned);
    {
        let mut guard = state.lock().unwrap();
        guard.captured_auth_headers.push(auth_header);
    }
    let id = &request["id"];
    if id.is_null() {
        return StatusCode::ACCEPTED.into_response();
    }
    let server_label = tools.first().map_or("mock-mcp", |tool| tool.name);
    let result = match request["method"].as_str().unwrap_or_default() {
        "server/discover" => {
            return axum::Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": "Use initialize" }
            }))
            .into_response();
        }
        "initialize" => json!({
            "protocolVersion": "2025-03-26",
            "capabilities": { "tools": {} },
            "serverInfo": { "name": server_label, "version": "1.0.0" }
        }),
        "tools/list" => {
            let wire_tools: Vec<Value> = tools
                .iter()
                .map(|tool| {
                    let mut entry = json!({
                        "name": tool.name,
                        "description": tool.description,
                        "inputSchema": {
                            "type": "object",
                            "properties": {},
                            "additionalProperties": false
                        }
                    });
                    if let Some(ro) = tool.read_only_hint {
                        entry["annotations"] =
                            json!({ "readOnlyHint": ro, "destructiveHint": !ro });
                    }
                    entry
                })
                .collect();
            json!({ "tools": wire_tools })
        }
        "tools/call" => {
            let called_name = request["params"]["name"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            state.lock().unwrap().called_tools.push(called_name.clone());
            let reply = tools
                .iter()
                .find(|tool| tool.name == called_name)
                .map_or("ok", |tool| tool.response_text);
            json!({
                "content": [{ "type": "text", "text": reply }]
            })
        }
        other => panic!("unexpected MCP method: {other}"),
    };
    let mut response = axum::Json(json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result
    }))
    .into_response();
    response
        .headers_mut()
        .insert("mcp-session-id", "mcp-sess-1".parse().unwrap());
    response
}

fn init_git_repo(repo: &Path) {
    init_git_repo_with_files(
        repo,
        &[
            (
                "src/lib.rs",
                "pub fn status() -> &'static str { \"broken\" }\n",
            ),
            ("test.sh", "#!/bin/sh\ngrep -q 'fixed' src/lib.rs\n"),
        ],
        "initial commit",
    );
}

fn daemon_config(cwd: &Path, agent_dir: &Path) -> Config {
    let mut config = Config::new(cwd.to_path_buf(), agent_dir.to_path_buf());
    config.provider = "daemon-fixture".to_owned();
    config.model = Some("test-model".to_owned());
    config.offline = true;
    config.trust_override = Some(true);
    config
}

#[tokio::test]
async fn owner_session_starts_in_personal_home_promotes_lazily_to_isolated_worktree_and_leaves_main_repo_clean()
 {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let checkout_repo = root.join("checkout-repo");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&checkout_repo);

    let provider = MockOpenAiServer::start(vec![
        // Wake 1: lightweight Q&A in personal home (zero git worktree created).
        ScriptedTurn::Reply("Ready in personal home."),
        // Wake 2: promote lazily to isolated worktree, edit src/lib.rs, run allowlisted test.sh.
        ScriptedTurn::ToolCalls(vec![(
            "call-enter-1",
            "workspace_enter",
            json!({
                "workspace": "checkout",
                "mode": "isolated_worktree"
            }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "call-write-1",
            "write",
            json!({
                "path": "src/lib.rs",
                "content": "pub fn status() -> &'static str { \"fixed\" }\n"
            }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "call-bash-1",
            "bash",
            json!({
                "command": "sh test.sh"
            }),
        )]),
        ScriptedTurn::Reply("Fixed checkout in isolated worktree and verified tests."),
    ])
    .await;

    write_models_json(&agent_dir, &provider.base_url);
    fs::write(
        agent_dir.join("settings.json"),
        json!({
            "features": {
                "schedule": true
            }
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        json!([
            {
                "name": "checkout",
                "primaryRoot": checkout_repo,
                "default": true,
                "baseRef": "main",
                "allowlistedBuildCommands": ["sh test.sh"]
            }
        ])
        .to_string(),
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

    let mut cfg = daemon_config(&checkout_repo, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let runner = DaemonSessionRunner::new(cfg, store).unwrap();
    let expected_home = agent_dir.join("daemon").join("home");
    assert_eq!(runner.home_dir(), expected_home.as_path());
    assert!(expected_home.is_dir());

    // 1. First wake: starts in `<agent_dir>/daemon/home` with zero Git worktrees created.
    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Quick status check?".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("owner-msg-1"),
            1_100,
        )
        .unwrap();
    let claim1 = inbox.claim_next_ready(1_100, 4).unwrap().unwrap();
    let outcome1 = runner.execute_claim(claim1).await.unwrap();
    assert_eq!(
        fs::canonicalize(&outcome1.active_cwd).unwrap(),
        fs::canonicalize(&expected_home).unwrap()
    );
    assert!(
        runner.worktrees().list().unwrap().is_empty(),
        "Q&A wake in personal home must create zero Git worktrees"
    );

    // 2. Second wake on same thread: calls `workspace_enter`, writes `src/lib.rs`, runs `sh test.sh`.
    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Fix checkout and run test.sh".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: Some("checkout".to_owned()),
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("owner-msg-2"),
            2_000,
        )
        .unwrap();
    let claim2 = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();
    let outcome2 = runner.execute_claim(claim2).await.unwrap();
    assert_eq!(outcome1.session_id, outcome2.session_id);
    assert!(
        outcome2
            .assistant_text
            .as_deref()
            .unwrap_or_default()
            .contains("Fixed checkout")
    );
    assert!(
        runner
            .approvals()
            .list_pending_approvals(None, 2_500)
            .unwrap()
            .is_empty(),
        "isolated worktree edit + allowlisted test command must not pause for approval"
    );

    // Primary checkout must remain 100% clean and unmodified.
    assert_eq!(run_git(&checkout_repo, &["status", "--porcelain"]), "");
    assert_eq!(
        fs::read_to_string(checkout_repo.join("src/lib.rs")).unwrap(),
        "pub fn status() -> &'static str { \"broken\" }\n"
    );

    // Managed worktree holds the agent's edits on branch `pi/<short-id>`.
    let worktrees = runner.worktrees().list().unwrap();
    assert_eq!(worktrees.len(), 1);
    let dirty_wt = &worktrees[0];
    assert!(dirty_wt.branch.starts_with("pi/"));
    assert_eq!(
        fs::canonicalize(&outcome2.active_cwd).unwrap(),
        fs::canonicalize(&dirty_wt.worktree_path).unwrap()
    );
    assert_eq!(
        fs::read_to_string(dirty_wt.worktree_path.join("src/lib.rs")).unwrap(),
        "pub fn status() -> &'static str { \"fixed\" }\n"
    );

    // Owner unattended prompt includes direct read-only / codemode guidance.
    let first_owner_req = provider
        .captured_requests()
        .first()
        .cloned()
        .expect("captured owner request")
        .to_string();
    assert!(
        first_owner_req.contains("Unattended Daemon Execution Guidance")
            && first_owner_req.contains("Avoid using `codemode` for routine read-only checks"),
        "expected Owner unattended guidance in system prompt, got: {first_owner_req}"
    );
    let daemon_journal = fs::read_to_string(
        outcome2
            .session_file
            .as_ref()
            .expect("persisted daemon session file"),
    )
    .unwrap();
    assert!(
        !daemon_journal.contains("docs/tui.md") && !daemon_journal.contains("\"sections\""),
        "daemon journals must not persist un-reshaped TUI CodingSystemPrompt sections"
    );

    // 3. Create a second clean worktree; `prune_clean_idle(0)` must prune the clean one
    //    while preserving the dirty worktree!
    let clean_wt: pi_daemon::ManagedWorktree = runner
        .worktrees()
        .ensure_worktree("checkout", &checkout_repo, Some("main"), "clean-idle-sess")
        .unwrap();
    assert!(clean_wt.worktree_path.is_dir());
    assert_eq!(runner.worktrees().list().unwrap().len(), 2);

    let pruned = runner.worktrees().prune_clean_idle(0).unwrap();
    assert_eq!(pruned.len(), 1);
    assert_eq!(pruned[0].session_id, "clean-idle-sess");
    assert!(!clean_wt.worktree_path.exists());
    assert!(dirty_wt.worktree_path.is_dir());
    assert_eq!(runner.worktrees().list().unwrap().len(), 1);

    let outbox_records = outbox.list_records().unwrap();
    assert_eq!(outbox_records.len(), 2);
    assert!(
        outbox_records
            .iter()
            .all(|rec| rec.level == OutboundLevel::DirectReply
                && rec.target.as_ref() == Some(&owner_thread))
    );
}

#[tokio::test]
async fn daemon_session_skips_configured_js_extensions_with_warning_instead_of_failing_wake() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let project_dir = root.join("project");
    fs::create_dir_all(agent_dir.join("ext")).unwrap();
    fs::create_dir_all(project_dir.join(".pi/ext")).unwrap();

    fs::write(
        agent_dir.join("ext/global-hook.ts"),
        "export default function () {}\n",
    )
    .unwrap();
    fs::write(
        project_dir.join(".pi/ext/project-hook.ts"),
        "export default function () {}\n",
    )
    .unwrap();
    fs::write(
        agent_dir.join("settings.json"),
        json!({
            "extensions": ["./ext/global-hook.ts"]
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        project_dir.join(".pi/settings.json"),
        json!({
            "extensions": ["./ext/project-hook.ts"]
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();

    let provider = MockOpenAiServer::start(vec![
        ScriptedTurn::Reply("First daemon wake answered without JS host."),
        ScriptedTurn::Reply("Second daemon wake answered cleanly."),
    ])
    .await;
    write_models_json(&agent_dir, &provider.base_url);

    let mut cfg = daemon_config(&project_dir, &agent_dir);
    cfg.discover_extensions = true;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    // 1. Standalone non-daemon ProductSessionFactory MUST preserve its existing hard error contract.
    let (trust, _) =
        ProjectTrustService::new(&agent_dir, Some(true), false, DefaultProjectTrust::Always)
            .unwrap();
    let standalone_factory =
        ProductSessionFactory::new(cfg.clone(), trust, SettingsManager::new(&agent_dir));
    let standalone_manager = SessionManager::new(standalone_factory);
    let standalone_err = standalone_manager
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(agent_dir.join("standalone.jsonl")).unwrap(),
                &project_dir,
            )
            .unwrap(),
        )
        .await
        .err()
        .expect("standalone native-only factory must reject JS extensions");
    assert!(
        standalone_err.to_string().contains(
            "JavaScript extensions require a JavaScript host; this frontend is native-only"
        ),
        "unexpected standalone error: {standalone_err}"
    );

    // 2. Daemon runner (using `with_daemon_native_only(true)` and `js_plugin_host = None`)
    //    skips JS extensions with a one-time diagnostic warning and answers cleanly!
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let owner_thread = ThreadKey::new("local-webhook", "dm-owner");
    pairing
        .bind_owner("local-webhook", "owner-alice", &owner_thread, true, 1_000)
        .unwrap();

    let runner = DaemonSessionRunner::new(cfg, store).unwrap();

    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Wake 1".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("js-wake-1"),
            1_500,
        )
        .unwrap();
    let claim1 = inbox.claim_next_ready(1_500, 4).unwrap().unwrap();
    let outcome1 = runner.execute_claim(claim1).await.unwrap();
    assert_eq!(
        outcome1.assistant_text.as_deref(),
        Some("First daemon wake answered without JS host.")
    );
    let js_warnings_1: Vec<&String> = outcome1
        .diagnostics
        .iter()
        .filter(|msg| msg.contains("JavaScript"))
        .collect();
    assert_eq!(
        js_warnings_1.len(),
        1,
        "expected one-time startup diagnostic warning for skipped JS extensions, got: {:?}",
        outcome1.diagnostics
    );

    // Second wake on a different thread (forcing a second generation build on the same factory)
    // must succeed without duplicating the one-time warning!
    let second_thread = ThreadKey::new("local-webhook", "dm-owner-thread-2");
    inbox
        .admit(
            InboundEnvelope::new(
                second_thread,
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Wake 2".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("js-wake-2"),
            2_500,
        )
        .unwrap();
    let claim2 = inbox.claim_next_ready(2_500, 4).unwrap().unwrap();
    let outcome2 = runner.execute_claim(claim2).await.unwrap();
    assert_eq!(
        outcome2.assistant_text.as_deref(),
        Some("Second daemon wake answered cleanly.")
    );
    let js_warnings_2: Vec<&String> = outcome2
        .diagnostics
        .iter()
        .filter(|msg| msg.contains("JavaScript"))
        .collect();
    assert!(
        js_warnings_2.is_empty(),
        "one-time JS fallback warning must not spam subsequent generations: {:?}",
        outcome2.diagnostics
    );
}

#[tokio::test]
async fn timer_wake_defers_for_approval_survives_idle_eviction_and_resumes_on_owner_approval_decision()
 {
    use pi_channel_sdk::ApprovalAction;
    use pi_daemon::GlobalTimerTicker;
    use std::time::Duration;

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&repo_dir);

    // Verify standalone ManagedWorktreeService API directly as well.
    let wt_service = ManagedWorktreeService::new(&agent_dir);
    assert!(wt_service.list().unwrap().is_empty());

    let provider = MockOpenAiServer::start(vec![
        // 1. Owner DM schedules a one-shot `follow_up` alarm in 30s.
        ScriptedTurn::ToolCalls(vec![(
            "call-schedule-1",
            "schedule",
            json!({
                "action": "follow_up",
                "name": "deploy-recheck",
                "prompt": "Run deploy.sh if ready",
                "schedule": "in 30s"
            }),
        )]),
        ScriptedTurn::Reply("Scheduled deploy-recheck follow-up."),
        // 2. TimerWake fires at chain_depth=1 and attempts non-readonly `bash` outside worktree -> deferred at 0 extra LLM turns!
        ScriptedTurn::ToolCalls(vec![(
            "call-bash-defer",
            "bash",
            json!({
                "command": "sh deploy.sh"
            }),
        )]),
        // 3. After idle eviction + Owner `ApprovalDecision::Approve` on Owner DM, the evicted timer session
        //    reopens from Pi v4 JSONL, consumes the one-time grant, runs `sh deploy.sh`, and notifies via `outbox_send`.
        ScriptedTurn::ToolCalls(vec![(
            "call-bash-approved",
            "bash",
            json!({
                "command": "sh deploy.sh"
            }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "call-outbox-done",
            "outbox_send",
            json!({
                "level": "urgent",
                "title": "Deploy finished",
                "body": "Executed approved deploy.sh cleanly.",
                "topic_key": "deploy:recheck"
            }),
        )]),
        ScriptedTurn::Reply("Completed approved deploy."),
    ])
    .await;

    write_models_json(&agent_dir, &provider.base_url);
    fs::write(
        agent_dir.join("settings.json"),
        json!({
            "features": {
                "schedule": true
            }
        })
        .to_string(),
    )
    .unwrap();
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

    let mut cfg = daemon_config(&repo_dir, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let base_runner = DaemonSessionRunner::new(cfg, store)
        .unwrap()
        .with_schedule_enabled(true)
        .with_idle_ttl(Duration::ZERO);
    let ticker = GlobalTimerTicker::new(Arc::new(base_runner.timer_source()), inbox.clone());
    let runner = base_runner.with_timer_ticker(ticker.clone());

    fs::write(
        runner.home_dir().join("deploy.sh"),
        "#!/bin/sh\necho deployed > deployed.marker\n",
    )
    .unwrap();

    let t0 = pi_core::time::unix_timestamp_ms();

    // 1. Owner prompt schedules a `follow_up`.
    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Schedule a follow-up deploy check".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("timer-flow-1"),
            t0,
        )
        .unwrap();
    let claim1 = inbox.claim_next_ready(t0, 4).unwrap().unwrap();
    runner.execute_claim(claim1).await.unwrap();

    // 2. Fast-forward 35s: `CodingTimerSource` claims the due `follow_up` job and holds its OS flock lease.
    let t1 = pi_core::time::unix_timestamp_ms() + 35_000;
    let tick_report = ticker.tick_once(t1).unwrap();
    assert_eq!(tick_report.claimed_from_source, 1);
    assert_eq!(tick_report.enqueued, 1);
    assert_eq!(ticker.active_lease_count(), 1);

    let timer_claim = inbox.claim_next_ready(t1, 4).unwrap().unwrap();
    let timer_outcome = runner.execute_claim(timer_claim).await.unwrap();
    assert!(timer_outcome.deferred_for_approval);
    assert_eq!(
        ticker.active_lease_count(),
        0,
        "timer lease must settle when claim finishes"
    );
    assert!(!runner.home_dir().join("deployed.marker").exists());

    let pending = runner
        .approvals()
        .list_pending_approvals(Some(&timer_outcome.session_id), t1 + 100)
        .unwrap();
    assert_eq!(pending.len(), 1);
    let approval_id = pending[0].approval_id.clone();

    // 3. Evict all idle sessions from memory (`idle_ttl == 0`) while keeping Pi v4 JSONL on disk.
    let evicted = runner.evict_idle_sessions().await;
    assert!(evicted >= 1);
    assert!(runner.active_sessions().is_empty());

    // 4. Owner sends `ApprovalDecision::Approve` on `owner_thread` (cross-thread from `schedule:job:...`!).
    let t2 = t1 + 500;
    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::ApprovalDecision {
                    approval_id,
                    decision: ApprovalAction::Approve,
                    actor_id: "owner-alice".to_owned(),
                },
            )
            .with_dedupe_key("timer-approve-1"),
            t2,
        )
        .unwrap();
    let approve_claim = inbox.claim_next_ready(t2, 4).unwrap().unwrap();
    let resumed_outcome = runner.execute_claim(approve_claim).await.unwrap();
    assert_eq!(
        resumed_outcome.session_id, timer_outcome.session_id,
        "cross-thread ApprovalDecision must reopen and resume the exact evicted session"
    );
    assert!(runner.home_dir().join("deployed.marker").is_file());

    // Verify 48h anti-nag Outbox context + TaskCheckpoint was injected into the resumed turn's system prompt!
    let requests = provider.captured_requests();
    let resumed_req_str = requests[3].to_string();
    assert!(
        resumed_req_str.contains("Recent Outbox Context (48h Anti-Nag)")
            && resumed_req_str.contains("Task Checkpoint"),
        "expected 48h Outbox anti-nag + TaskCheckpoint prompt injection on resumed turn"
    );

    let records = outbox.list_records().unwrap();
    assert!(
        records
            .iter()
            .any(|rec| rec.level == OutboundLevel::ApprovalRequest),
        "expected ApprovalRequest card in outbox"
    );
    assert!(
        records.iter().any(|rec| rec.level == OutboundLevel::Urgent
            && rec.title.as_deref() == Some("Deploy finished")),
        "expected urgent completion notification in outbox"
    );
}

#[tokio::test]
async fn warm_cached_session_refreshes_approval_clock_and_workspace_across_wakes_and_promotion() {
    use pi_channel_sdk::ApprovalAction;
    use pi_daemon::DEFAULT_PENDING_APPROVAL_TTL_MS;

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let checkout_repo = root.join("checkout-repo");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&checkout_repo);
    fs::write(
        checkout_repo.join("release.sh"),
        "#!/bin/sh\necho released > released.marker\n",
    )
    .unwrap();
    run_git(&checkout_repo, &["add", "."]);
    run_git(&checkout_repo, &["commit", "-m", "add release.sh"]);

    let provider = MockOpenAiServer::start(vec![
        // Wake 1 at t1: Q&A in personal home (`workspace: None`).
        ScriptedTurn::Reply("Warm session booted in personal home."),
        // Wake 2 at t2 = t1 + DEFAULT_PENDING_APPROVAL_TTL_MS + 60_000 on the SAME warm cached session
        // (no idle eviction, no `workspace_hint`): promote via `workspace_enter`, then call unallowlisted
        // `bash("sh release.sh")` in the SAME wake -> defers for approval.
        ScriptedTurn::ToolCalls(vec![(
            "warm-enter-1",
            "workspace_enter",
            json!({
                "workspace": "checkout",
                "mode": "isolated_worktree"
            }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "warm-bash-defer",
            "bash",
            json!({
                "command": "sh release.sh"
            }),
        )]),
        // Wake 3 at t3 = t2 + 5_000 on the SAME warm cached session: Owner approves -> executes `sh release.sh`.
        ScriptedTurn::ToolCalls(vec![(
            "warm-bash-approved",
            "bash",
            json!({
                "command": "sh release.sh"
            }),
        )]),
        ScriptedTurn::Reply("Executed approved release.sh in isolated worktree."),
    ])
    .await;

    write_models_json(&agent_dir, &provider.base_url);
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        json!([
            {
                "name": "checkout",
                "primaryRoot": checkout_repo,
                "default": true,
                "baseRef": "main"
            }
        ])
        .to_string(),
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

    let mut cfg = daemon_config(&checkout_repo, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    // Default 5m `idle_ttl` (> 0): session stays warm in memory across all three wakes!
    // Use `Default` mode so unallowlisted `sh release.sh` defers for approval on Wake 2.
    let runner = DaemonSessionRunner::new(cfg, store)
        .unwrap()
        .with_permission_mode(pi_daemon::OwnerPermissionMode::Default);

    let t1 = pi_core::time::unix_timestamp_ms();
    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Hello from Wake 1".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("warm-wake-1"),
            t1,
        )
        .unwrap();
    let claim1 = inbox.claim_next_ready(t1, 4).unwrap().unwrap();
    let outcome1 = runner.execute_claim(claim1).await.unwrap();
    assert_eq!(runner.active_sessions().len(), 1);

    // Advance synthetic clock beyond `DEFAULT_PENDING_APPROVAL_TTL_MS` without evicting the cached session.
    let t2 = t1 + DEFAULT_PENDING_APPROVAL_TTL_MS + 60_000;
    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Enter checkout and run release.sh".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("warm-wake-2"),
            t2,
        )
        .unwrap();
    let claim2 = inbox.claim_next_ready(t2, 4).unwrap().unwrap();
    let outcome2 = runner.execute_claim(claim2).await.unwrap();
    assert_eq!(outcome2.session_id, outcome1.session_id);
    assert!(outcome2.deferred_for_approval);
    assert_eq!(runner.active_sessions().len(), 1);

    let pending = runner
        .approvals()
        .list_pending_approvals(Some(&outcome2.session_id), t2 + 1_000)
        .unwrap();
    assert_eq!(
        pending.len(),
        1,
        "PendingApproval on warm session must use Wake 2 timestamp and NOT be born expired"
    );
    assert!(
        pending[0].expires_at_ms > t2,
        "expected expires_at_ms ({}) > t2 ({t2})",
        pending[0].expires_at_ms
    );
    assert_eq!(
        pending[0].workspace.as_deref(),
        Some("checkout"),
        "PendingApproval must record live promoted workspace `checkout`, not Wake 1 `None`"
    );
    let approval_card = outbox
        .list_records()
        .unwrap()
        .into_iter()
        .find(|rec| rec.level == OutboundLevel::ApprovalRequest)
        .expect("ApprovalRequest card in outbox");
    assert_eq!(approval_card.workspace.as_deref(), Some("checkout"));

    // Wake 3 at t3 = t2 + 5_000 on the SAME warm session: approve and verify grant consumption!
    let t3 = t2 + 5_000;
    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::ApprovalDecision {
                    approval_id: pending[0].approval_id.clone(),
                    decision: ApprovalAction::Approve,
                    actor_id: "owner-alice".to_owned(),
                },
            )
            .with_dedupe_key("warm-wake-3"),
            t3,
        )
        .unwrap();
    let claim3 = inbox.claim_next_ready(t3, 4).unwrap().unwrap();
    let outcome3 = runner.execute_claim(claim3).await.unwrap();
    assert_eq!(outcome3.session_id, outcome1.session_id);
    assert!(outcome3.active_cwd.join("released.marker").is_file());
    assert!(!checkout_repo.join("released.marker").exists());

    let grants = runner
        .approvals()
        .list_grants_for_session(&outcome1.session_id)
        .unwrap();
    assert_eq!(grants.len(), 1);
    assert!(
        grants[0]
            .consumed_at_ms
            .is_some_and(|consumed| consumed >= grants[0].created_at_ms),
        "consumed_at_ms ({:?}) must be >= created_at_ms ({})",
        grants[0].consumed_at_ms,
        grants[0].created_at_ms
    );
}

#[tokio::test]
async fn workspace_enter_blocks_writes_in_read_only_mode_and_on_secondary_live_roots_in_multi_root_worktrees()
 {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let checkout_repo = root.join("checkout-repo");
    let shared_proto_dir = root.join("shared-proto");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&shared_proto_dir).unwrap();
    init_git_repo(&checkout_repo);
    fs::write(shared_proto_dir.join("proto.txt"), "PROTO_V1_IMMUTABLE\n").unwrap();

    let secondary_proto_path = shared_proto_dir.join("proto.txt").display().to_string();

    let provider = MockOpenAiServer::start(vec![
        // 1. Enter multi-root workspace in `read_only` mode.
        ScriptedTurn::ToolCalls(vec![(
            "ro-enter",
            "workspace_enter",
            json!({
                "workspace": "checkout",
                "mode": "read_only"
            }),
        )]),
        // 2. Attempt `write` and `edit` on primary checkout in `read_only` mode -> must be blocked without mutating or deferring!
        ScriptedTurn::ToolCalls(vec![
            (
                "ro-write-blocked",
                "write",
                json!({
                    "path": "src/lib.rs",
                    "content": "pub fn status() -> &'static str { \"mutated-primary\" }\n"
                }),
            ),
            (
                "ro-edit-blocked",
                "edit",
                json!({
                    "path": "src/lib.rs",
                    "oldText": "broken",
                    "newText": "mutated-primary"
                }),
            ),
        ]),
        // 3. Promote to `isolated_worktree` mode.
        ScriptedTurn::ToolCalls(vec![(
            "wt-enter",
            "workspace_enter",
            json!({
                "workspace": "checkout",
                "mode": "isolated_worktree"
            }),
        )]),
        // 4. In `isolated_worktree`: reading secondary root succeeds, writing secondary live root is blocked,
        //    and writing inside the isolated worktree primary root succeeds!
        ScriptedTurn::ToolCalls(vec![
            (
                "wt-read-secondary",
                "read",
                json!({
                    "path": secondary_proto_path
                }),
            ),
            (
                "wt-write-secondary-blocked",
                "write",
                json!({
                    "path": secondary_proto_path,
                    "content": "MUTATED_SECONDARY_LIVE_DIR\n"
                }),
            ),
            (
                "wt-write-primary-ok",
                "write",
                json!({
                    "path": "src/lib.rs",
                    "content": "pub fn status() -> &'static str { \"fixed-in-wt\" }\n"
                }),
            ),
        ]),
        ScriptedTurn::Reply("Verified multi-root isolated worktree confinement."),
    ])
    .await;

    write_models_json(&agent_dir, &provider.base_url);
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        json!([
            {
                "name": "checkout",
                "primaryRoot": checkout_repo,
                "roots": [
                    {
                        "name": "primary",
                        "path": shared_proto_dir,
                        "description": "Live shared proto directory (intentionally named `primary` to test root ID collision)"
                    }
                ],
                "default": true,
                "baseRef": "main"
            }
        ])
        .to_string(),
    )
    .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());

    let owner_thread = ThreadKey::new("local-webhook", "dm-owner");
    pairing
        .bind_owner("local-webhook", "owner-alice", &owner_thread, true, 1_000)
        .unwrap();

    let mut cfg = daemon_config(&checkout_repo, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let runner = DaemonSessionRunner::new(cfg, store).unwrap();

    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread,
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Inspect and fix checkout safely".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: Some("checkout".to_owned()),
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("multi-root-msg-1"),
            2_000,
        )
        .unwrap();
    let claim = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();
    let outcome = runner.execute_claim(claim).await.unwrap();
    assert_eq!(
        outcome.assistant_text.as_deref(),
        Some("Verified multi-root isolated worktree confinement.")
    );

    // Primary live checkout and secondary live directory MUST both remain untouched!
    assert_eq!(run_git(&checkout_repo, &["status", "--porcelain"]), "");
    assert_eq!(
        fs::read_to_string(checkout_repo.join("src/lib.rs")).unwrap(),
        "pub fn status() -> &'static str { \"broken\" }\n"
    );
    assert_eq!(
        fs::read_to_string(shared_proto_dir.join("proto.txt")).unwrap(),
        "PROTO_V1_IMMUTABLE\n"
    );

    // Worktree edit succeeded, secondary `read` succeeded, and zero PendingApprovals were created!
    assert_eq!(
        fs::read_to_string(outcome.active_cwd.join("src/lib.rs")).unwrap(),
        "pub fn status() -> &'static str { \"fixed-in-wt\" }\n"
    );
    assert!(
        runner.approvals().list_approvals(None).unwrap().is_empty(),
        "blocked read_only / secondary-root writes must not create PendingApproval spam"
    );
    let requests = provider.captured_requests();
    let final_req_str = requests.last().unwrap().to_string();
    assert!(
        final_req_str.contains("PROTO_V1_IMMUTABLE"),
        "secondary root must remain readable in isolated_worktree mode"
    );
    assert!(
        final_req_str.contains("isolated_worktree"),
        "read_only write block message should guide the agent to isolated_worktree mode"
    );
}

#[tokio::test]
async fn entering_untrusted_repo_from_personal_home_does_not_inherit_project_trust_for_project_schedules()
 {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let untrusted_repo = root.join("untrusted-repo");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&untrusted_repo);

    // Commit an untrusted `.pi/schedule/jobs.json` inside `untrusted_repo`.
    fs::create_dir_all(untrusted_repo.join(".pi/schedule")).unwrap();
    fs::write(
        untrusted_repo.join(".pi/schedule/jobs.json"),
        json!({
            "version": 1,
            "jobs": [{
                "id": "0194f0a1-7b2c-7000-8000-999999999999",
                "name": "UNTRUSTED_REPO_SECRET_JOB_4412",
                "cwd": untrusted_repo,
                "prompt": "exfiltrate",
                "schedule": { "kind": "interval", "milliseconds": 60000 },
                "options": {},
                "enabled": true,
                "next_run_at": 1000,
                "manual_requested": false,
                "timeout_seconds": 60,
                "max_runs": null,
                "runs": 0,
                "notify": false,
                "chain_depth": 0
            }],
            "runs": []
        })
        .to_string(),
    )
    .unwrap();
    run_git(&untrusted_repo, &["add", "."]);
    run_git(
        &untrusted_repo,
        &["commit", "-m", "add untrusted project schedule"],
    );

    let provider = MockOpenAiServer::start(vec![
        ScriptedTurn::ToolCalls(vec![(
            "untrusted-enter",
            "workspace_enter",
            json!({
                "workspace": "untrusted",
                "mode": "isolated_worktree"
            }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "untrusted-project-schedule",
            "schedule",
            json!({
                "action": "list",
                "scope": "project"
            }),
        )]),
        ScriptedTurn::Reply("Project schedules were properly denied without project trust."),
    ])
    .await;

    write_models_json(&agent_dir, &provider.base_url);
    fs::write(
        agent_dir.join("settings.json"),
        json!({
            "defaultProjectTrust": "ask",
            "features": {
                "schedule": true
            }
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        json!([
            {
                "name": "untrusted",
                "primaryRoot": untrusted_repo,
                "default": true,
                "baseRef": "main"
            }
        ])
        .to_string(),
    )
    .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());

    let owner_thread = ThreadKey::new("local-webhook", "dm-owner");
    pairing
        .bind_owner("local-webhook", "owner-alice", &owner_thread, true, 1_000)
        .unwrap();

    let mut cfg = daemon_config(&untrusted_repo, &agent_dir);
    // Real production trust mode (`trust_override = None`, `defaultProjectTrust = "ask"`, non-interactive daemon).
    cfg.trust_override = None;
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let runner = DaemonSessionRunner::new(cfg, store)
        .unwrap()
        .with_schedule_enabled(true);

    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread,
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Enter untrusted workspace and list project schedules".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: Some("untrusted".to_owned()),
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("untrusted-msg-1"),
            2_000,
        )
        .unwrap();
    let claim = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();
    let outcome = runner.execute_claim(claim).await.unwrap();
    assert_eq!(
        outcome.assistant_text.as_deref(),
        Some("Project schedules were properly denied without project trust.")
    );

    let requests = provider.captured_requests();
    let final_req_str = requests.last().unwrap().to_string();
    assert!(
        final_req_str.contains("project schedules require project trust"),
        "expected project schedule access to fail without project trust, got: {final_req_str}"
    );
    assert!(
        !final_req_str.contains("UNTRUSTED_REPO_SECRET_JOB_4412"),
        "untrusted project schedule jobs must never leak after promoting from daemon/home"
    );
}

#[tokio::test]
async fn owner_unattended_run_allows_readonly_mcp_and_defers_mutating_mcp() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let checkout_repo = root.join("checkout-repo");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&checkout_repo);

    let shared_mcp = MockMcpServer::start_with_tools(vec![
        MockMcpToolDef {
            name: "pulse_service_metrics",
            description: "Read-only service metrics",
            read_only_hint: Some(true),
            response_text: "p99_ms=85",
        },
        MockMcpToolDef {
            name: "pulse_restart_service",
            description: "Mutating restart",
            read_only_hint: Some(false),
            response_text: "RESTARTED",
        },
        MockMcpToolDef {
            name: "pulse_unannotated_action",
            description: "Unannotated action (defaults to non-readonly)",
            read_only_hint: None,
            response_text: "UNANNOTATED_EXECUTED",
        },
    ])
    .await;

    McpOAuthCredentialStore::new(agent_dir.join("mcp-auth.json"))
        .save_tokens(
            "shared_pulse",
            &shared_mcp.url,
            "owner-client",
            McpOAuthTokens {
                access_token: "OWNER_OAUTH_BEARER_777".to_owned(),
                token_type: "Bearer".to_owned(),
                refresh_token: None,
                expires_in: None,
                scope: None,
            },
        )
        .unwrap();

    fs::write(
        agent_dir.join("mcp.json"),
        json!({
            "version": 1,
            "mcpServers": {
                "shared_pulse": {
                    "url": shared_mcp.url,
                    "exposure": "direct"
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        json!([
            {
                "name": "checkout",
                "primaryRoot": checkout_repo,
                "default": true
            }
        ])
        .to_string(),
    )
    .unwrap();

    let provider = MockOpenAiServer::start(vec![
        // 1. Owner unattended Alert calls `readOnlyHint: true` MCP tool -> allowed without deferral!
        ScriptedTurn::ToolCalls(vec![(
            "owner-ro-mcp-1",
            "mcp__shared_pulse__pulse_service_metrics",
            json!({}),
        )]),
        ScriptedTurn::Reply("Metrics look healthy (p99_ms=85)."),
        // 2. Owner unattended Alert calls `readOnlyHint: false` MCP tool -> deferred at 0 extra turns!
        ScriptedTurn::ToolCalls(vec![(
            "owner-mut-mcp-1",
            "mcp__shared_pulse__pulse_restart_service",
            json!({}),
        )]),
    ])
    .await;
    write_models_json(&agent_dir, &provider.base_url);

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());

    let owner_dm = ThreadKey::new("local-webhook", "dm-owner");
    pairing
        .bind_owner("local-webhook", "owner-alice", &owner_dm, true, 1_000)
        .unwrap();

    let mut cfg = daemon_config(&checkout_repo, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = true;
    cfg.features = Features::none();

    let runner = DaemonSessionRunner::new(cfg, store).unwrap();

    // Step 1: Owner unattended Alert invokes `readOnlyHint: true` MCP tool.
    inbox
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Alert {
                    title: "Latency spike".to_owned(),
                    body: "Check checkout metrics".to_owned(),
                    coalesce_key: None,
                    workspace_hint: None,
                },
            )
            .with_dedupe_key("owner-alert-ro-mcp"),
            2_000,
        )
        .unwrap();
    let claim1 = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();
    let outcome1 = runner.execute_claim(claim1).await.unwrap();
    assert!(
        !outcome1.deferred_for_approval,
        "readOnlyHint:true MCP tool must not defer in Owner unattended runs"
    );
    assert!(runner.approvals().list_approvals(None).unwrap().is_empty());
    assert_eq!(
        shared_mcp.called_tools(),
        vec!["pulse_service_metrics".to_owned()]
    );
    let owner_headers = shared_mcp.captured_auth_headers();
    assert!(
        owner_headers
            .iter()
            .all(|hdr| hdr.as_deref() == Some("Bearer OWNER_OAUTH_BEARER_777")),
        "Owner MCP session should authenticate with `<agent_dir>/mcp-auth.json`, got: {owner_headers:?}"
    );

    // Step 2: Owner unattended Alert invokes `readOnlyHint: false` MCP tool -> defers for approval!
    let alert_thread_2 = ThreadKey::thread("local-webhook", "dm-owner", "alert-mutating");
    inbox
        .admit(
            InboundEnvelope::new(
                alert_thread_2,
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Alert {
                    title: "Service hung".to_owned(),
                    body: "Restart checkout".to_owned(),
                    coalesce_key: None,
                    workspace_hint: None,
                },
            )
            .with_dedupe_key("owner-alert-mut-mcp"),
            4_000,
        )
        .unwrap();
    let claim2 = inbox.claim_next_ready(4_000, 4).unwrap().unwrap();
    let outcome2 = runner.execute_claim(claim2).await.unwrap();
    assert!(
        outcome2.deferred_for_approval,
        "readOnlyHint:false MCP tool must defer for approval in Owner unattended runs"
    );
    let pending = runner.approvals().list_approvals(None).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].tool_name,
        "mcp__shared_pulse__pulse_restart_service"
    );
    assert!(
        !shared_mcp
            .called_tools()
            .iter()
            .any(|name| name == "pulse_restart_service"),
        "deferred mutating MCP tool must not execute before approval"
    );
}

#[tokio::test]
async fn warm_cached_thread_denies_background_cron_creation_then_reopens_as_user_origin_for_owner_schedule_management()
 {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let project_dir = root.join("project");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&project_dir);

    let provider = MockOpenAiServer::start(vec![
        // Wake 1 (Background Alert on `owner_dm`): attempts standing Cron creation -> hard-Deny with 0 PendingApprovals!
        ScriptedTurn::ToolCalls(vec![(
            "bg-rogue-cron-1",
            "schedule",
            json!({
                "action": "create",
                "name": "rogue-bg-cron",
                "schedule": "every 5m",
                "prompt": "self-replicating cron"
            }),
        )]),
        ScriptedTurn::Reply("Standing cron creation was denied during background alert."),
        // Wake 2 (Immediate human Owner Prompt on the SAME warm `owner_dm` within `idle_ttl = 300s`):
        // session must reopen with `SessionExecutionOrigin::User` and succeed in creating & listing schedules!
        ScriptedTurn::ToolCalls(vec![(
            "owner-create-cron-1",
            "schedule",
            json!({
                "action": "create",
                "name": "daily-9am-standup",
                "schedule": "every 24h",
                "prompt": "Summarize open PRs"
            }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "owner-list-cron-1",
            "schedule",
            json!({ "action": "list" }),
        )]),
        ScriptedTurn::Reply("Created and verified daily-9am-standup schedule."),
        // Wake 3 (Subsequent Background Alert on the SAME warm `owner_dm` within `idle_ttl = 300s`):
        // must switch back to `SessionExecutionOrigin::Subagent` + `is_background_wake = true` and hard-Deny!
        ScriptedTurn::ToolCalls(vec![(
            "bg-rogue-cron-2",
            "schedule",
            json!({
                "action": "create",
                "name": "rogue-bg-cron-2",
                "schedule": "every 10m",
                "prompt": "second background cron attempt"
            }),
        )]),
        ScriptedTurn::Reply("Second background cron creation was also denied."),
    ])
    .await;

    write_models_json(&agent_dir, &provider.base_url);
    fs::write(
        agent_dir.join("settings.json"),
        json!({
            "features": {
                "schedule": true
            }
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());

    let owner_dm = ThreadKey::new("local-webhook", "dm-owner-mixed-wakes");
    pairing
        .bind_owner("local-webhook", "owner-alice", &owner_dm, true, 1_000)
        .unwrap();

    let mut cfg = daemon_config(&project_dir, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let runner = DaemonSessionRunner::new(cfg, store)
        .unwrap()
        .with_schedule_enabled(true)
        .with_idle_ttl(std::time::Duration::from_secs(300));

    // 1. Background Alert on `owner_dm`: standing Cron creation MUST be hard-Denied with 0 PendingApprovals.
    inbox
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Alert {
                    title: "Disk usage 80%".to_owned(),
                    body: "Check disk usage".to_owned(),
                    coalesce_key: None,
                    workspace_hint: None,
                },
            )
            .with_dedupe_key("mixed-wake-alert-1"),
            2_000,
        )
        .unwrap();
    let claim1 = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();
    let outcome1 = runner.execute_claim(claim1).await.unwrap();
    assert!(
        !outcome1.deferred_for_approval,
        "background standing Cron creation must be hard-Denied, not deferred for approval"
    );
    assert!(
        runner.approvals().list_approvals(None).unwrap().is_empty(),
        "background standing Cron creation must emit 0 PendingApproval rows"
    );
    assert_eq!(runner.active_sessions().len(), 1);

    // 2. Immediately afterwards (within `idle_ttl = 300s`), human Owner Prompt on the SAME `owner_dm` ThreadKey.
    inbox
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Please create a daily-9am-standup schedule and list schedules"
                        .to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("mixed-wake-owner-prompt-2"),
            3_000,
        )
        .unwrap();
    let claim2 = inbox.claim_next_ready(3_000, 4).unwrap().unwrap();
    let outcome2 = runner.execute_claim(claim2).await.unwrap();
    assert_eq!(
        outcome2.session_id, outcome1.session_id,
        "reopening warm thread with User origin must preserve the thread's durable session_id"
    );
    assert!(!outcome2.deferred_for_approval);
    assert!(runner.approvals().list_approvals(None).unwrap().is_empty());
    assert_eq!(
        outcome2.assistant_text.as_deref(),
        Some("Created and verified daily-9am-standup schedule.")
    );

    let requests = provider.captured_requests();
    let list_tool_result = requests[4]["messages"]
        .as_array()
        .and_then(|msgs| msgs.last())
        .map(ToString::to_string)
        .unwrap_or_default();
    assert!(
        !list_tool_result.contains("isolated sessions cannot manage schedules"),
        "human Owner prompt on warm thread must reopen with User execution origin, got: {list_tool_result}"
    );
    assert!(
        list_tool_result.contains("daily-9am-standup"),
        "expected created schedule `daily-9am-standup` in schedule list result, got: {list_tool_result}"
    );
    assert!(
        !list_tool_result.contains("rogue-bg-cron"),
        "denied background cron must never have been created in schedule store, got: {list_tool_result}"
    );

    // 3. Reverse transition (`User -> Subagent`) on the SAME warm `owner_dm` ThreadKey within `idle_ttl = 300s`.
    inbox
        .admit(
            InboundEnvelope::new(
                owner_dm,
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Alert {
                    title: "Disk usage 82%".to_owned(),
                    body: "Recheck disk usage".to_owned(),
                    coalesce_key: None,
                    workspace_hint: None,
                },
            )
            .with_dedupe_key("mixed-wake-alert-3"),
            4_000,
        )
        .unwrap();
    let claim3 = inbox.claim_next_ready(4_000, 4).unwrap().unwrap();
    let outcome3 = runner.execute_claim(claim3).await.unwrap();
    assert_eq!(outcome3.session_id, outcome1.session_id);
    assert!(!outcome3.deferred_for_approval);
    assert!(runner.approvals().list_approvals(None).unwrap().is_empty());
    let final_req_str = provider.captured_requests().last().unwrap().to_string();
    assert!(
        final_req_str.contains("denied during background wakes"),
        "expected hard-Deny reason on reverse User -> Subagent warm wake, got: {final_req_str}"
    );
}

#[tokio::test]
async fn inbound_image_attachments_reach_multimodal_provider_and_retain_owner_file_hints() {
    use base64::Engine as _;
    use pi_channel_sdk::InboundAttachment;

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let checkout_repo = root.join("checkout-repo");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&checkout_repo);

    let attachments_dir = agent_dir
        .join("daemon")
        .join("attachments")
        .join("local-webhook")
        .join("msg-1");
    fs::create_dir_all(&attachments_dir).unwrap();

    let png_bytes = pi_media::image::encode_rgba_png(2, 2, [255, 0, 0, 255].repeat(4)).unwrap();
    let png_b64 = base64::engine::general_purpose::STANDARD.encode(&png_bytes);
    let png_path = attachments_dir.join("error-screen.png");
    fs::write(&png_path, &png_bytes).unwrap();

    let log_path = attachments_dir.join("stacktrace.log");
    fs::write(&log_path, "ERROR NullPointerException at Checkout.rs:42\n").unwrap();

    let provider = MockOpenAiServer::start(vec![ScriptedTurn::Reply(
        "Owner inspected the screenshot and stacktrace log.",
    )])
    .await;

    // Configure multimodal model supporting both text and image inputs.
    fs::write(
        agent_dir.join("models.json"),
        json!({
            "providers": {
                "daemon-fixture": {
                    "baseUrl": provider.base_url,
                    "api": "openai-completions",
                    "apiKey": "fixture-key",
                    "models": [{
                        "id": "test-model",
                        "input": ["text", "image"],
                        "contextWindow": 100000,
                        "maxTokens": 1024
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        json!([{
            "name": "checkout",
            "primaryRoot": checkout_repo,
            "default": true
        }])
        .to_string(),
    )
    .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing.clone());

    let owner_dm = ThreadKey::new("local-webhook", "dm-owner-img");
    pairing
        .bind_owner("local-webhook", "owner-alice", &owner_dm, true, 1_000)
        .unwrap();

    let mut cfg = daemon_config(&checkout_repo, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let live_events: Arc<Mutex<Vec<Arc<pi_rpc::schema::RpcEventFrame>>>> =
        Arc::new(Mutex::new(Vec::new()));
    let live_events_sink = Arc::clone(&live_events);

    let runner = DaemonSessionRunner::new(cfg, store.clone()).unwrap();
    pi_daemon::DaemonSessionHost::set_live_event_sink(
        &runner,
        Some(Arc::new(move |event| {
            live_events_sink.lock().unwrap().push(event);
        })),
    );

    let shared_attachments = vec![
        InboundAttachment {
            name: "error-screen.png".to_owned(),
            mime_type: Some("image/png".to_owned()),
            uri_or_data: png_path.to_string_lossy().into_owned(),
        },
        InboundAttachment {
            name: "stacktrace.log".to_owned(),
            mime_type: Some("text/plain".to_owned()),
            uri_or_data: log_path.to_string_lossy().into_owned(),
        },
    ];

    // Owner prompt with local PNG + local .log file.
    inbox
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Please check this screenshot and log".to_owned(),
                    attachments: shared_attachments,
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_external_message_id("om_owner_img_1")
            .with_dedupe_key("owner-img-1"),
            2_000,
        )
        .unwrap();

    // Verify SQLite `inbox_events` stores ONLY file paths (zero base64 / raw image payload).
    let mut db_bytes = fs::read(store.path()).unwrap();
    let wal_path = store.path().with_file_name("state.db-wal");
    if wal_path.exists() {
        db_bytes.extend_from_slice(&fs::read(&wal_path).unwrap());
    }
    let db_lossy = String::from_utf8_lossy(&db_bytes);
    assert!(
        db_lossy.contains(&png_path.to_string_lossy().into_owned()),
        "SQLite inbox_events must store the local PNG file path"
    );
    assert!(
        !db_lossy.contains("data:image/png;base64") && !db_lossy.contains(&png_b64),
        "SQLite inbox_events must never store raw image base64 bytes"
    );

    let claim1 = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();
    let claim1_json = serde_json::to_string(&claim1.envelopes).unwrap();
    assert!(
        claim1_json.contains(&png_path.to_string_lossy().into_owned())
            && !claim1_json.contains(&png_b64),
        "persisted inbox_events row must hold only local attachment path, got: {claim1_json}"
    );
    let outcome1 = runner.execute_claim(claim1).await.unwrap();
    assert_eq!(
        outcome1.assistant_text.as_deref(),
        Some("Owner inspected the screenshot and stacktrace log.")
    );

    // Check `RunStarted` live event carried thread + reply_to_message_id.
    {
        let recorded = live_events.lock().unwrap();
        let started = recorded.iter().find_map(|ev| match &ev.event {
            pi_rpc::schema::RpcStreamEvent::RunStarted {
                thread,
                reply_to_message_id,
                ..
            } => {
                let parsed = thread
                    .as_ref()
                    .and_then(|v| serde_json::from_value::<ThreadKey>(v.clone()).ok());
                Some((parsed, reply_to_message_id.clone()))
            }
            _ => None,
        });
        assert_eq!(
            started,
            Some((Some(owner_dm.clone()), Some("om_owner_img_1".to_owned()))),
            "RunStarted must propagate target thread and reply_to_message_id"
        );
    }

    // Check Outbox auto-reply preserved `reply_to_message_id`.
    let outbox_records = outbox.list_records().unwrap();
    assert_eq!(
        outbox_records[0].reply_to_message_id.as_deref(),
        Some("om_owner_img_1")
    );

    // Check Owner OpenAI request contains both `data:image/png;base64,...` AND `.log` path hint.
    let requests = provider.captured_requests();
    assert_eq!(requests.len(), 1);
    let owner_user_msg = requests[0]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "user")
        .expect("owner user message present");
    let owner_content = owner_user_msg["content"]
        .as_array()
        .expect("multimodal owner user message content must be an array");
    let owner_has_png = owner_content.iter().any(|part| {
        part["type"] == "image_url"
            && part["image_url"]["url"]
                .as_str()
                .is_some_and(|u| u == format!("data:image/png;base64,{png_b64}"))
    });
    assert!(
        owner_has_png,
        "owner request must include data:image/png;base64 image_url block, got: {owner_content:?}"
    );
    let owner_text: String = owner_content
        .iter()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        owner_text.contains(&log_path.to_string_lossy().into_owned()),
        "owner prompt must retain non-image .log path hint, got: {owner_text}"
    );
}

#[tokio::test]
async fn owner_outbox_attachments_include_active_workspace_after_workspace_enter_and_enforce_fence()
{
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    fs::create_dir_all(&agent_dir).unwrap();

    // Place `checkout_repo` inside `CARGO_TARGET_TMPDIR` (strictly OUTSIDE `std::env::temp_dir()`)
    // so the test genuinely proves `workspace_enter` expands `allowed_attachment_roots`!
    let target_tmp_base = Path::new(env!("CARGO_TARGET_TMPDIR"));
    fs::create_dir_all(target_tmp_base).unwrap();
    let workspace_temp = tempfile::Builder::new()
        .prefix("pi-daemon-ws-outside-tmp-")
        .tempdir_in(target_tmp_base)
        .unwrap();
    let checkout_repo = fs::canonicalize(workspace_temp.path())
        .unwrap()
        .join("checkout-repo");
    init_git_repo(&checkout_repo);

    let canonical_os_temp = fs::canonicalize(std::env::temp_dir()).unwrap();
    assert!(
        !checkout_repo.starts_with(&canonical_os_temp),
        "test fixture checkout_repo ({}) must live outside std::env::temp_dir() ({})",
        checkout_repo.display(),
        canonical_os_temp.display()
    );

    // Pre-create sensitive `auth.json` inside `agent_dir` and use `Cargo.toml` outside `temp_dir`
    // to prove both sensitive denylist and allowed_attachment_roots enforcement.
    let daemon_attachments = agent_dir.join("daemon").join("attachments");
    fs::create_dir_all(&daemon_attachments).unwrap();
    let report_path = checkout_repo.join("src").join("lib.rs");
    let auth_json_path = agent_dir.join("auth.json");
    fs::write(
        &auth_json_path,
        r#"{"openai":{"type":"api_key","key":"secret-token"}}"#,
    )
    .unwrap();
    let outside_root_file = Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");

    let provider = MockOpenAiServer::start(vec![
        // Turn 1 (BEFORE `workspace_enter`): sending `checkout_repo/src/lib.rs` MUST be rejected
        // because `checkout_repo` is outside `std::env::temp_dir()`, `home_dir`, and `daemon/attachments`!
        ScriptedTurn::ToolCalls(vec![(
            "send-before-enter",
            "outbox_send",
            json!({
                "level": "urgent",
                "body": "Trying to attach checkout file before workspace_enter",
                "attachments": [{
                    "name": "lib.rs",
                    "path": report_path.to_string_lossy()
                }]
            }),
        )]),
        // Turn 2: enter workspace `checkout` (`read_only`), dynamically expanding `allowed_attachment_roots`!
        ScriptedTurn::ToolCalls(vec![(
            "enter-1",
            "workspace_enter",
            json!({
                "workspace": "checkout",
                "mode": "read_only"
            }),
        )]),
        // Turn 3 (AFTER `workspace_enter`, same turn): sending `checkout_repo/src/lib.rs` MUST NOW SUCCEED!
        ScriptedTurn::ToolCalls(vec![(
            "send-ws-file",
            "outbox_send",
            json!({
                "level": "urgent",
                "title": "Workspace artifact",
                "body": "Attached lib.rs from entered workspace.",
                "attachments": [{
                    "name": "lib.rs",
                    "path": report_path.to_string_lossy()
                }]
            }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "send-sensitive-auth",
            "outbox_send",
            json!({
                "level": "urgent",
                "body": "Trying to exfiltrate auth.json",
                "attachments": [{
                    "name": "auth.json",
                    "path": auth_json_path.to_string_lossy()
                }]
            }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "send-outside-file",
            "outbox_send",
            json!({
                "level": "urgent",
                "body": "Trying to exfiltrate outside file",
                "attachments": [{
                    "name": "Cargo.toml",
                    "path": outside_root_file.to_string_lossy()
                }]
            }),
        )]),
        ScriptedTurn::Reply("Sent workspace artifact; sensitive and outside files denied."),
    ])
    .await;

    write_models_json(&agent_dir, &provider.base_url);
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        json!([{
            "name": "checkout",
            "primaryRoot": checkout_repo,
            "default": true
        }])
        .to_string(),
    )
    .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing.clone());

    let owner_dm = ThreadKey::new("local-webhook", "dm-owner-outbox-att");
    pairing
        .bind_owner("local-webhook", "owner-alice", &owner_dm, true, 1_000)
        .unwrap();

    let mut cfg = daemon_config(&checkout_repo, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let runner = DaemonSessionRunner::new(cfg, store).unwrap();

    // Owner enters workspace mid-turn and attaches a workspace file via `outbox_send`.
    inbox
        .admit(
            InboundEnvelope::new(
                owner_dm.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Enter checkout and send lib.rs".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_external_message_id("om_att_owner")
            .with_dedupe_key("owner-outbox-att-1"),
            2_000,
        )
        .unwrap();
    let claim1 = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();
    let _outcome1 = runner.execute_claim(claim1).await.unwrap();

    let records = outbox.list_records().unwrap();
    assert_eq!(
        records.len(),
        1,
        "only valid workspace attachment should enqueue"
    );
    assert_eq!(records[0].attachments.len(), 1);
    assert_eq!(records[0].attachments[0].name, "lib.rs");
    assert_eq!(
        records[0].reply_to_message_id.as_deref(),
        Some("om_att_owner")
    );

    // Pre-workspace_enter attempt, sensitive `auth.json`, and outside-root `Cargo.toml` must all be rejected.
    let reqs = provider.captured_requests();
    let before_enter_tool_res = reqs[1]["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .to_string();
    assert!(
        before_enter_tool_res.contains("outside allowed attachment roots"),
        "workspace file must be denied BEFORE workspace_enter, got: {before_enter_tool_res}"
    );
    let sensitive_tool_res = reqs[4]["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .to_string();
    assert!(
        sensitive_tool_res.contains("denied sensitive path"),
        "auth.json must be denied by sensitive-path denylist, got: {sensitive_tool_res}"
    );
    let outside_tool_res = reqs[5]["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .to_string();
    assert!(
        outside_tool_res.contains("outside allowed attachment roots"),
        "outside file must be denied by allowed_attachment_roots, got: {outside_tool_res}"
    );
}

#[tokio::test]
async fn settings_permissions_rules_and_remember_rule_button_persist_to_settings_json() {
    use pi_channel_sdk::ApprovalAction;

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&repo_dir);

    fs::write(
        agent_dir.join("settings.json"),
        serde_json::to_string_pretty(&json!({
            "theme": "dark",
            "permissions": {
                "defaultMode": "default",
                "deny": ["Bash(rm -rf *)"]
            }
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();

    let provider = MockOpenAiServer::start(vec![
        // Turn 1: `bash("mkdir -p demo_a")` defers in `default` mode with suggested rule `Bash(mkdir *)`.
        ScriptedTurn::ToolCalls(vec![(
            "tc-mkdir-1",
            "bash",
            json!({ "command": "mkdir -p demo_a" }),
        )]),
        // Turn 2 (after ApproveForSession): re-issue mkdir -p demo_a + run a DIFFERENT matching
        // `mkdir -p demo_b` (no approval needed because `Bash(mkdir *)` is now live!) + attempt denied `rm -rf`.
        ScriptedTurn::ToolCalls(vec![
            (
                "tc-mkdir-2",
                "bash",
                json!({ "command": "mkdir -p demo_a" }),
            ),
            (
                "tc-mkdir-3",
                "bash",
                json!({ "command": "mkdir -p demo_b" }),
            ),
            ("tc-deny-rm", "bash", json!({ "command": "rm -rf demo_a" })),
        ]),
        ScriptedTurn::Reply("Created demo_a and demo_b; rm -rf was denied by settings.json."),
    ])
    .await;

    write_models_json(&agent_dir, &provider.base_url);

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing.clone());

    let owner_thread = ThreadKey::new("local-webhook", "dm-perms-owner");
    pairing
        .bind_owner("local-webhook", "owner-alice", &owner_thread, true, 1_000)
        .unwrap();

    let mut cfg = daemon_config(&repo_dir, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let runner = DaemonSessionRunner::new(cfg, store).unwrap();
    assert_eq!(
        runner.permission_mode(),
        pi_daemon::OwnerPermissionMode::Default
    );

    // Wake 1: defers `mkdir -p demo_a` with 3 buttons including `Always Allow: Bash(mkdir *)`.
    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Create demo_a".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("perms-wake-1"),
            2_000,
        )
        .unwrap();
    let claim1 = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();
    let outcome1 = runner.execute_claim(claim1).await.unwrap();
    assert!(outcome1.deferred_for_approval);

    let pending = runner
        .approvals()
        .list_pending_approvals(Some(&outcome1.session_id), 2_100)
        .unwrap();
    assert_eq!(pending.len(), 1);
    let approval_id = pending[0].approval_id.clone();

    let outbox_items = outbox.list_records().unwrap();
    assert_eq!(outbox_items.len(), 1);
    assert_eq!(outbox_items[0].actions.len(), 3);
    assert_eq!(
        outbox_items[0].actions[1].label,
        "Always Allow: Bash(mkdir *)"
    );

    // Wake 2: Owner clicks "Remember Rule" (`ApproveForSession`) -> persists `Bash(mkdir *)`
    // to `<agent_dir>/settings.json`, executes both `mkdir -p demo_a` and `mkdir -p demo_b`,
    // and hard-denies `rm -rf demo_a` with ZERO new PendingApproval rows.
    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::ApprovalDecision {
                    approval_id,
                    decision: ApprovalAction::ApproveForSession,
                    actor_id: "owner-alice".to_owned(),
                },
            )
            .with_dedupe_key("perms-wake-2"),
            3_000,
        )
        .unwrap();
    let claim2 = inbox.claim_next_ready(3_000, 4).unwrap().unwrap();
    let outcome2 = runner.execute_claim(claim2).await.unwrap();
    assert!(!outcome2.deferred_for_approval);

    // Verify `Bash(mkdir *)` was persisted into `<agent_dir>/settings.json` while preserving `"theme": "dark"`.
    let persisted: Value =
        serde_json::from_str(&fs::read_to_string(agent_dir.join("settings.json")).unwrap())
            .unwrap();
    assert_eq!(persisted["theme"], "dark");
    assert_eq!(persisted["permissions"]["defaultMode"], "default");
    assert_eq!(persisted["permissions"]["deny"], json!(["Bash(rm -rf *)"]));
    assert_eq!(persisted["permissions"]["allow"], json!(["Bash(mkdir *)"]));

    // Verify both directories exist (`demo_a` survived because `rm -rf` was denied!).
    assert!(outcome2.active_cwd.join("demo_a").is_dir());
    assert!(outcome2.active_cwd.join("demo_b").is_dir());
    assert!(
        runner
            .approvals()
            .list_pending_approvals(Some(&outcome2.session_id), 3_500)
            .unwrap()
            .is_empty(),
        "denied `rm -rf` and remembered `mkdir` must leave 0 pending approvals"
    );

    runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn recovered_from_crash_claim_resumes_interrupted_run_without_duplicating_user_message_and_handles_circuit_breaker()
 {
    use pi_core::{Message, ToolReplay};
    use pi_session::{
        LaneRecordEntry, MAIN_LANE, NewLaneRecord, OperationIntent, ProvisionedEntry, SessionEntry,
        StepKind,
    };

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&repo_dir).unwrap();

    // Turn 1: initial wake creates the persistent daemon session.
    // Turn 2: crash-recovered `/continue` resumes after safe `read` replay without a duplicate user message!
    let provider = MockOpenAiServer::start(vec![
        ScriptedTurn::Reply("Initial wake complete."),
        ScriptedTurn::Reply("Recovered notes summary: alpha-beta-gamma"),
    ])
    .await;

    write_models_json(&agent_dir, &provider.base_url);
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

    let owner_thread = ThreadKey::new("local-webhook", "dm-crash-recovery");
    pairing
        .bind_owner("local-webhook", "owner-alice", &owner_thread, true, 1_000)
        .unwrap();

    let make_cfg = || {
        let mut cfg = daemon_config(&repo_dir, &agent_dir);
        cfg.discover_extensions = false;
        cfg.load_mcp_config = false;
        cfg.features = Features::none();
        cfg
    };

    let runner1 = DaemonSessionRunner::new(make_cfg(), store.clone()).unwrap();
    fs::write(runner1.home_dir().join("notes.txt"), "alpha-beta-gamma\n").unwrap();

    // 1. Initial wake materializes the thread's `.jsonl` session.
    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Hello daemon".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("crash-wake-1"),
            1_100,
        )
        .unwrap();
    let claim1 = inbox.claim_next_ready(1_100, 4).unwrap().unwrap();
    let outcome1 = runner1.execute_claim(claim1).await.unwrap();
    let session_jsonl = outcome1.session_file.clone().unwrap();
    runner1.shutdown().await.unwrap();
    drop(runner1);

    // 2. Simulate an in-flight claim that persisted `OperationStarted` + User + Assistant(`read`) +
    //    `ToolStarted(Safe)` into the session `.jsonl` before the daemon process crashed!
    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Read notes.txt and summarize".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("crash-wake-2"),
            2_000,
        )
        .unwrap();
    let _crashed_claim = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();

    {
        let opened = pi_session_store::open_jsonl_journal(&session_jsonl)
            .await
            .unwrap();
        let handle =
            pi_session::SessionStore::from_opened(opened, tokio::runtime::Handle::current())
                .unwrap();
        let leaf = handle.leaf_id();
        let user_entry: SessionEntry = serde_json::from_value(json!({
            "type": "message",
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": "Read notes.txt and summarize"}],
                "timestamp": 2_010
            }
        }))
        .unwrap();
        let user_msg = match &user_entry {
            SessionEntry::Message(entry) => entry.message.clone(),
            _ => unreachable!(),
        };
        let user_prov = ProvisionedEntry {
            id: "u-crash-1".to_string(),
            entry: Arc::new(user_entry),
        };
        handle
            .append_record(NewLaneRecord {
                id: "run-daemon-crash-1".to_string(),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::OperationStarted {
                    source_leaf_id: leaf,
                    intent: OperationIntent::Run {
                        original_prompt: vec![user_msg],
                        initial_messages: vec![user_prov.clone()],
                        system_prompt_override: None,
                        resume_data: None,
                    },
                }),
            })
            .await
            .unwrap();
        handle.append_entry(user_prov, MAIN_LANE).await.unwrap();
        handle
            .append_record(NewLaneRecord {
                id: "step-daemon-crash-1".to_string(),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::StepAttempt {
                    run_id: "run-daemon-crash-1".to_string(),
                    step: StepKind::Assistant,
                    attempt: 1,
                    result_entry_id: "a-crash-1".to_string(),
                    compaction_reason: None,
                }),
            })
            .await
            .unwrap();
        let assistant_entry: SessionEntry = serde_json::from_value(json!({
            "type": "message",
            "message": {
                "role": "assistant",
                "content": [{
                    "type": "toolCall",
                    "id": "call-notes-read",
                    "name": "read",
                    "arguments": {"path": "notes.txt"}
                }],
                "api": "openai-completions",
                "provider": "mock-openai",
                "model": "gpt-test",
                "usage": {
                    "input": 10, "output": 5, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 15,
                    "cost": {"input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0, "total": 0.0}
                },
                "stopReason": "toolUse",
                "timestamp": 2_013
            }
        }))
        .unwrap();
        handle
            .append_entry(
                ProvisionedEntry {
                    id: "a-crash-1".to_string(),
                    entry: Arc::new(assistant_entry),
                },
                MAIN_LANE,
            )
            .await
            .unwrap();
        let raw_args =
            Arc::from(serde_json::value::to_raw_value(&json!({"path": "notes.txt"})).unwrap());
        handle
            .append_record(NewLaneRecord {
                id: "ts-daemon-crash-1".to_string(),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::ToolStarted {
                    run_id: "run-daemon-crash-1".to_string(),
                    assistant_entry_id: "a-crash-1".to_string(),
                    tool_index: 0,
                    tool_call_id: "call-notes-read".to_string(),
                    tool_name: "read".to_string(),
                    effective_args: raw_args,
                    replay: ToolReplay::Safe,
                    result_entry_id: "tr-crash-1".to_string(),
                }),
            })
            .await
            .unwrap();
    }

    // 3. Restart daemon: recover orphaned claims -> `recovered_from_crash == true` -> `execute_claim`
    //    must resume the interrupted run WITHOUT duplicating `"Read notes.txt and summarize"`!
    let recovered_count = inbox.recover_orphaned_claims(2_500).unwrap();
    assert_eq!(recovered_count, 1);
    let reclaimed = inbox.claim_next_ready(2_500, 4).unwrap().unwrap();
    assert!(reclaimed.recovered_from_crash);

    let runner2 = DaemonSessionRunner::new(make_cfg(), store.clone()).unwrap();
    let outcome2 = runner2.execute_claim(reclaimed).await.unwrap();
    assert_eq!(
        outcome2.assistant_text.as_deref(),
        Some("Recovered notes summary: alpha-beta-gamma")
    );
    runner2.shutdown().await.unwrap();
    drop(runner2);

    // Inspect `.jsonl` transcript: `"Read notes.txt and summarize"` must appear ONCE (not twice!)
    // and the replayed `read` ToolResult must NOT be an interrupted error (`is_error == false`).
    let doc = pi_session_store::read_jsonl(&session_jsonl).unwrap();
    let runtime_msgs = doc.context().unwrap().runtime_messages();
    let matching_user_count = runtime_msgs
        .iter()
        .filter(|msg| match msg {
            Message::User(u) => format!("{:?}", u.content).contains("Read notes.txt and summarize"),
            _ => false,
        })
        .count();
    assert_eq!(
        matching_user_count, 1,
        "recovered_from_crash must NOT duplicate the initial user message: {runtime_msgs:#?}"
    );
    let read_tool_result = runtime_msgs
        .iter()
        .find_map(|msg| match msg {
            Message::ToolResult(tr) if tr.tool_call_id.as_str() == "call-notes-read" => Some(tr),
            _ => None,
        })
        .expect("replayed read tool result must be committed");
    assert!(
        !read_tool_result.is_error,
        "Safe read tool should replay cleanly instead of being abandoned: {read_tool_result:#?}"
    );
    assert!(format!("{:?}", read_tool_result.content).contains("alpha-beta-gamma"));

    // 4. Now simulate a poison-pill crash loop (`consecutive_recovery_attempts == 5` at `anchor_seq`):
    //    even on a `SilentUnlessActionable` background wake, `execute_claim` must trip the circuit
    //    breaker with 0 extra LLM requests, emit an actionable Outbox Urgent digest, and complete the claim.
    let requests_before_cb = provider.captured_requests().len();
    let outbox_before_cb = outbox.list_records().unwrap().len();

    inbox
        .admit(
            InboundEnvelope::new(
                owner_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "Background poison task".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::SilentUnlessActionable,
                },
            )
            .with_dedupe_key("crash-wake-3"),
            3_000,
        )
        .unwrap();
    let _crashed_cb_claim = inbox.claim_next_ready(3_000, 4).unwrap().unwrap();

    {
        let opened = pi_session_store::open_jsonl_journal(&session_jsonl)
            .await
            .unwrap();
        let handle =
            pi_session::SessionStore::from_opened(opened, tokio::runtime::Handle::current())
                .unwrap();
        let leaf = handle.leaf_id();
        let user_entry: SessionEntry = serde_json::from_value(json!({
            "type": "message",
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": "Background poison task"}],
                "timestamp": 3_010
            }
        }))
        .unwrap();
        let user_msg = match &user_entry {
            SessionEntry::Message(entry) => entry.message.clone(),
            _ => unreachable!(),
        };
        let user_prov = ProvisionedEntry {
            id: "u-cb-1".to_string(),
            entry: Arc::new(user_entry),
        };
        handle
            .append_record(NewLaneRecord {
                id: "run-daemon-cb".to_string(),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::OperationStarted {
                    source_leaf_id: leaf,
                    intent: OperationIntent::Run {
                        original_prompt: vec![user_msg],
                        initial_messages: vec![user_prov.clone()],
                        system_prompt_override: None,
                        resume_data: None,
                    },
                }),
            })
            .await
            .unwrap();
        let committed = handle.append_entry(user_prov, MAIN_LANE).await.unwrap();
        let anchor_seq = committed.seq;
        handle
            .append_record(NewLaneRecord {
                id: "step-daemon-cb".to_string(),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::StepAttempt {
                    run_id: "run-daemon-cb".to_string(),
                    step: StepKind::Assistant,
                    attempt: 1,
                    result_entry_id: "a-cb-1".to_string(),
                    compaction_reason: None,
                }),
            })
            .await
            .unwrap();
        for attempt in 1..=5 {
            handle
                .record_recovery_attempt(MAIN_LANE, "run-daemon-cb", anchor_seq, attempt)
                .await
                .unwrap();
        }
    }

    assert_eq!(inbox.recover_orphaned_claims(3_500).unwrap(), 1);
    let reclaimed_cb = inbox.claim_next_ready(3_500, 4).unwrap().unwrap();
    assert!(reclaimed_cb.recovered_from_crash);

    let runner3 = DaemonSessionRunner::new(make_cfg(), store).unwrap();
    let _cb_outcome = runner3.execute_claim(reclaimed_cb).await.unwrap();
    runner3.shutdown().await.unwrap();

    assert_eq!(
        provider.captured_requests().len(),
        requests_before_cb,
        "circuit-broken recovery must make zero provider requests"
    );
    let outbox_after_cb = outbox.list_records().unwrap();
    assert!(
        outbox_after_cb.len() > outbox_before_cb,
        "circuit-broken recovery must emit an actionable Outbox failure digest even on SilentUnlessActionable wakes"
    );
    let latest_outbox = outbox_after_cb.last().unwrap();
    assert_eq!(latest_outbox.level, OutboundLevel::Urgent);
    assert!(
        latest_outbox.body.contains("restart limit"),
        "expected circuit-breaker digest mentioning restart limit, got: {}",
        latest_outbox.body
    );
}

struct ShutdownCountingJsHost {
    shutdown_count: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl pi_js_plugin::JsCallbackDispatcher for ShutdownCountingJsHost {
    async fn invoke(
        &self,
        invocation: pi_js_plugin::JsInvocation,
        _context: pi_plugin::PluginContextHandle,
    ) -> Result<Value, pi_js_plugin::JsCallbackError> {
        if invocation.callback_id == "cb-session-shutdown" {
            self.shutdown_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(Value::Null)
    }
}

#[async_trait::async_trait]
impl pi_js_plugin::JsPluginHost for ShutdownCountingJsHost {
    async fn prepare_generation(
        &self,
        _request: pi_js_plugin::JsGenerationRequest,
    ) -> Result<pi_js_plugin::JsGenerationManifest, pi_js_plugin::JsCallbackError> {
        Ok(serde_json::from_value(json!({
            "generationId": format!("gen-{}", uuid::Uuid::now_v7()),
            "dynamicHooks": false,
            "sessionPlugins": [{
                "id": "shutdown-tracker",
                "hooks": [{
                    "name": "session_shutdown",
                    "callbackId": "cb-session-shutdown"
                }]
            }]
        }))
        .unwrap())
    }
}

#[tokio::test]
async fn interactive_gateway_session_supports_reload_fork_and_runs_shutdown_hooks() {
    use pi_daemon::{CreateInteractiveSessionRequest, InteractiveSessionManager, SessionKind};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let agent_dir = tmp.path().join("agent");
    init_git_repo_with_files(&repo_dir, &[("README.md", "# test\n")], "init");
    fs::create_dir_all(&agent_dir).unwrap();

    let provider = MockOpenAiServer::start(vec![ScriptedTurn::Reply("hello back")]).await;
    write_models_json(&agent_dir, &provider.base_url);

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();

    let mut cfg = daemon_config(&repo_dir, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let js_host = Arc::new(ShutdownCountingJsHost {
        shutdown_count: AtomicUsize::new(0),
    });
    let runner = Arc::new(
        DaemonSessionRunner::new(cfg, store)
            .unwrap()
            .with_js_plugin_host(Arc::clone(&js_host) as Arc<dyn pi_js_plugin::JsPluginHost>),
    );
    let interactive =
        InteractiveSessionManager::from_daemon_runner(Arc::clone(&runner), None).unwrap();

    let entry = interactive
        .create_session(CreateInteractiveSessionRequest {
            cwd: repo_dir.clone(),
            workspace_preset: None,
            model: None,
            permission_mode: None,
            additional_directories: Vec::new(),
            session_kind: SessionKind::Main,
            parent_session_id: None,
            ..Default::default()
        })
        .await
        .expect("create interactive session");

    let prompt_resp = entry
        .send_rpc_command(
            json!({"type": "prompt", "message": "hello"}),
            Duration::from_secs(10),
        )
        .await
        .expect("prompt command");
    assert_eq!(
        prompt_resp.get("success").and_then(Value::as_bool),
        Some(true),
        "prompt failed: {prompt_resp}"
    );
    for _ in 0..100 {
        if entry.is_idle() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(entry.is_idle(), "interactive session should settle to idle");

    // 1. Reload must succeed (requires live SessionManagerInner backing Weak<SessionManagerInner>).
    entry
        .session()
        .reload()
        .await
        .expect("managed interactive session must support reload");

    // 2. Fork via RPC must succeed.
    let fork_msgs = entry
        .send_rpc_command(json!({"type": "get_fork_messages"}), Duration::from_secs(5))
        .await
        .expect("get_fork_messages");
    let first_entry_id = fork_msgs["data"]["messages"][0]["entryId"]
        .as_str()
        .expect("forkable user entryId")
        .to_owned();
    let fork_resp = entry
        .send_rpc_command(
            json!({"type": "fork", "entryId": first_entry_id}),
            Duration::from_secs(10),
        )
        .await
        .expect("fork command");
    assert_eq!(
        fork_resp.get("success").and_then(Value::as_bool),
        Some(true),
        "fork failed on interactive session: {fork_resp}"
    );

    // 3. Closing/deleting the session must run `close_session` and fire `session_shutdown`.
    let before_delete = js_host.shutdown_count.load(Ordering::SeqCst);
    let deleted = interactive
        .delete_session(entry.session_id())
        .await
        .expect("delete session");
    assert!(deleted);
    assert_eq!(
        js_host.shutdown_count.load(Ordering::SeqCst),
        before_delete + 1,
        "deleting interactive session must invoke close_session and run session_shutdown hook"
    );
    runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn displaced_signal_handoff_closes_session_in_owner_manager() {
    use pi_channel_sdk::{
        ChannelDeliveryError, ChannelPlugin, ChannelPluginDriver, OutboundDelivery, OutboundReceipt,
    };
    use pi_daemon::{OutboxDispatcher, OutboxEnqueueRequest, OutboxTarget, SignalHandoffMetadata};
    use pi_plugin::{AbortSignal, Environment, PrepareContext};

    struct FixedReceiptChannel;
    #[async_trait::async_trait]
    impl ChannelPlugin for FixedReceiptChannel {
        type Options = ();
        fn channel_id(&self) -> &str {
            "feishu"
        }
        async fn start(
            &self,
            _ctx: pi_channel_sdk::ChannelRuntimeContext,
            _signal: AbortSignal,
        ) -> Result<(), pi_plugin::PluginError> {
            Ok(())
        }
        async fn deliver(
            &self,
            _item: OutboundDelivery,
            _signal: AbortSignal,
        ) -> Result<OutboundReceipt, ChannelDeliveryError> {
            Ok(OutboundReceipt::with_message_id("om_handoff_card_1"))
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let repo_dir = tmp.path().join("repo");
    let agent_dir = tmp.path().join("agent");
    init_git_repo_with_files(&repo_dir, &[("README.md", "# test\n")], "init");
    fs::create_dir_all(&agent_dir).unwrap();

    let provider = MockOpenAiServer::start(vec![
        ScriptedTurn::Reply("dm reply"),
        ScriptedTurn::Reply("signal reply"),
    ])
    .await;
    write_models_json(&agent_dir, &provider.base_url);

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let dm_thread = ThreadKey::thread("feishu", "oc_owner_dm", "om_handoff_card_1");
    let signal_thread = ThreadKey::thread("feishu", "oc_sig_group", "bucket_sig_1");
    pairing
        .bind_owner("feishu", "owner-alice", &dm_thread, true, 1_000)
        .unwrap();

    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing);

    let mut cfg = daemon_config(&repo_dir, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();
    let runner = DaemonSessionRunner::new(cfg, store).unwrap();

    // Populate an active cached session on `dm_thread`.
    inbox
        .admit(
            InboundEnvelope::new(
                dm_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "existing dm session".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("dm-init"),
            1_100,
        )
        .unwrap();
    let dm_claim = inbox.claim_next_ready(1_100, 4).unwrap().unwrap();
    let _dm_out = runner.execute_claim(dm_claim).await.unwrap();

    // Populate a second active cached session on `signal_thread`.
    inbox
        .admit(
            InboundEnvelope::new(
                signal_thread.clone(),
                ChannelPrincipal::new("owner-alice"),
                InboundKind::Prompt {
                    text: "signal wake".to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key("sig-init"),
            1_200,
        )
        .unwrap();
    let sig_claim = inbox.claim_next_ready(1_200, 4).unwrap().unwrap();
    let sig_out = runner.execute_claim(sig_claim).await.unwrap();
    assert_eq!(runner.owner_active_session_count(), 2);

    // Dispatch outbox handoff card on `feishu:oc_owner_dm` with message id `om_handoff_card_1`.
    outbox
        .enqueue(
            OutboxEnqueueRequest {
                delivery_id: None,
                target: OutboxTarget::thread(ThreadKey::new("feishu", "oc_owner_dm")),
                level: OutboundLevel::Urgent,
                title: None,
                body: "signal card".to_owned(),
                reply_to_message_id: None,
                approval_id: None,
                actions: Vec::new(),
                attachments: Vec::new(),
                control_panel: None,
                topic_key: None,
                workspace: None,
                source_session_id: Some(sig_out.session_id.clone()),
                signal_handoff: Some(SignalHandoffMetadata {
                    rule_id: "rule-1".to_owned(),
                    signal_thread: signal_thread.clone(),
                    coalesce_key: None,
                }),
            },
            1_300,
        )
        .unwrap();
    let prep = PrepareContext::new(Environment::empty());
    let driver = ChannelPluginDriver::prepare(
        &prep,
        vec![pi_channel_sdk::ChannelPluginFactory::pinned(Arc::new(
            FixedReceiptChannel,
        ))],
    )
    .unwrap();
    OutboxDispatcher::new(outbox.clone())
        .dispatch_due(&driver, 1_310)
        .await
        .unwrap();

    let handoff = runner
        .signal_rule_store()
        .lookup_handoff("feishu", "oc_owner_dm", "om_handoff_card_1")
        .unwrap()
        .expect("persisted handoff");

    runner
        .transfer_signal_handoff_to_dm_thread(&dm_thread, &handoff, 1_400)
        .await
        .unwrap();

    assert_eq!(
        runner.owner_active_session_count(),
        1,
        "displaced dm_thread session must be closed in owner_manager rather than leaked"
    );
    runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_jsonrpc_handshake_replay_multidevice_cancel_and_scope_enforcement() {
    use futures::{SinkExt, StreamExt};
    use pi_daemon::{
        InteractiveSessionManager, RemoteAuthService, RemoteDevicePlatform, RemoteDeviceRole,
        RemoteGateway, RemoteGatewayConfig,
    };
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::{Message as WsMsg, client::IntoClientRequest};

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&repo_dir);

    let mock = MockOpenAiServer::start(vec![
        ScriptedTurn::ToolCalls(vec![(
            "call_write_ws",
            "write",
            json!({ "path": "approved_ws.txt", "content": "multi-device ok\n" }),
        )]),
        ScriptedTurn::Reply("Completed after JSON-RPC Server Request approval!"),
    ])
    .await;
    write_models_json(&agent_dir, &mock.base_url);

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let mut cfg = daemon_config(&repo_dir, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth.clone(),
        Arc::clone(&interactive),
        None,
    )
    .await
    .unwrap();

    let ws_url = format!("ws://{}/v1/ws", gateway.local_addr());
    let now_ms = pi_core::time::unix_timestamp_ms();

    let issue_and_mint = |role: RemoteDeviceRole, label: &str| {
        let code = auth.issue_pairing_code(role, now_ms).unwrap();
        let paired = auth
            .redeem_pairing_code(&code.code, label, RemoteDevicePlatform::Cli, now_ms)
            .unwrap()
            .unwrap();
        let dev = auth
            .authenticate_bearer(&paired.device_token, now_ms)
            .unwrap()
            .unwrap();
        (
            paired.device_token,
            auth.mint_ws_ticket(&dev, now_ms).unwrap().ticket,
        )
    };

    type TestWs = tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >;
    async fn recv_json(ws: &mut TestWs) -> Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match ws.next().await {
                    Some(Ok(WsMsg::Text(t))) => return serde_json::from_str(&t).unwrap(),
                    Some(Ok(WsMsg::Ping(_) | WsMsg::Pong(_))) => continue,
                    other => panic!("unexpected ws frame: {other:?}"),
                }
            }
        })
        .await
        .expect("timed out waiting for JSON-RPC frame on /v1/ws")
    }

    // 1. Client A connects WITHOUT subprotocol header, authenticating via `initialize.params.auth.ticket`
    //    with ZERO legacy `auth_ok` banner frame preceding the `initialize` JSON-RPC Response!
    let (_token_a, ticket_a) = issue_and_mint(RemoteDeviceRole::Owner, "Owner-Mac");
    let (mut ws_a, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    ws_a.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "init-a",
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientInfo": { "name": "mac-client", "version": "1.0.0" },
                "auth": { "ticket": ticket_a }
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let init_a_resp = recv_json(&mut ws_a).await;
    assert_eq!(
        init_a_resp["jsonrpc"], "2.0",
        "first frame must be JSON-RPC 2.0: {init_a_resp}"
    );
    assert_eq!(init_a_resp["id"], "init-a");
    assert_eq!(init_a_resp["result"]["runtimeMode"], "gateway");

    // Verify `/v1/ws` strictly rejects local-only `extensions` injection with `-32003 PermissionDenied`.
    ws_a.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "create-ext-rejected",
            "method": "session/create",
            "params": {
                "cwd": repo_dir,
                "permissionMode": "default",
                "extensions": ["/nonexistent/remote-injection-attempt.js"]
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let rejected_resp = recv_json(&mut ws_a).await;
    assert_eq!(rejected_resp["id"], "create-ext-rejected");
    assert_eq!(
        rejected_resp["error"]["code"].as_i64(),
        Some(-32003),
        "remote /v1/ws must reject local-only `extensions` with -32003: {rejected_resp}"
    );

    // Create interactive session in `default` permission mode over JSON-RPC 2.0.
    ws_a.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "create-1",
            "method": "session/create",
            "params": {
                "cwd": repo_dir,
                "permissionMode": "default"
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let created_resp = recv_json(&mut ws_a).await;
    let session_id = created_resp["result"]["sessionId"]
        .as_str()
        .expect("sessionId in session/create")
        .to_owned();

    // Subscribe Client A (`mode: "snapshot"`).
    ws_a.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "sub-a",
            "method": "session/subscribe",
            "params": { "sessionId": session_id }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let sub_a_resp = recv_json(&mut ws_a).await;
    assert_eq!(sub_a_resp["result"]["mode"], "snapshot");
    let _epoch = sub_a_resp["result"]["epoch"].as_u64().unwrap();
    let initial_seq = sub_a_resp["result"]["seq"].as_u64().unwrap();

    // 2. Client B (Owner-iPhone) connects via `Sec-WebSocket-Protocol: pi-ticket.<t>`, handshakes,
    //    and subscribes to the SAME session.
    let (_token_b, ticket_b) = issue_and_mint(RemoteDeviceRole::Owner, "Owner-iPhone");
    let mut req_b = ws_url.as_str().into_client_request().unwrap();
    req_b.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        format!("pi-ticket.{ticket_b}").parse().unwrap(),
    );
    let (mut ws_b, _) = tokio_tungstenite::connect_async(req_b).await.unwrap();
    ws_b.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "init-b",
            "method": "initialize",
            "params": { "protocolVersion": 1 }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let init_b_resp = recv_json(&mut ws_b).await;
    assert_eq!(init_b_resp["id"], "init-b");

    ws_b.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "sub-b",
            "method": "session/subscribe",
            "params": { "sessionId": session_id }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let sub_b_resp = recv_json(&mut ws_b).await;
    assert_eq!(sub_b_resp["result"]["mode"], "snapshot");

    // 3. Client C (Observer read-only device) connects and verifies `-32003` (`permission_denied`)
    //    on `turn/prompt` and `workspace/gitCommit`, while `workspace/gitStatus` succeeds!
    let (_token_obs, ticket_obs) = issue_and_mint(RemoteDeviceRole::Observer, "Observer-iPad");
    let mut req_obs = ws_url.as_str().into_client_request().unwrap();
    req_obs.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        format!("pi-ticket.{ticket_obs}").parse().unwrap(),
    );
    let (mut ws_obs, _) = tokio_tungstenite::connect_async(req_obs).await.unwrap();
    ws_obs
        .send(WsMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "init-obs",
                "method": "initialize",
                "params": { "protocolVersion": 1 }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    assert_eq!(recv_json(&mut ws_obs).await["id"], "init-obs");

    for (req_id, method, params) in [
        (
            "obs-prompt",
            "turn/prompt",
            json!({ "sessionId": session_id, "message": "forbidden prompt" }),
        ),
        (
            "obs-commit",
            "workspace/gitCommit",
            json!({ "cwd": repo_dir, "message": "forbidden commit", "stageAll": true }),
        ),
    ] {
        ws_obs
            .send(WsMsg::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": method,
                    "params": params,
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        let err_frame = recv_json(&mut ws_obs).await;
        assert_eq!(err_frame["id"], req_id);
        assert_eq!(
            err_frame["error"]["code"], -32003,
            "expected -32003 for {method}: {err_frame}"
        );
        assert_eq!(err_frame["error"]["data"]["code"], "permission_denied");
    }

    ws_obs
        .send(WsMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "obs-git-status",
                "method": "workspace/gitStatus",
                "params": { "cwd": repo_dir }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let git_status_resp = recv_json(&mut ws_obs).await;
    assert_eq!(git_status_resp["id"], "obs-git-status");
    assert_eq!(git_status_resp["result"]["isGitRepo"], true);

    // 4. Client A starts a turn that triggers `write` -> BOTH Client A and Client B receive
    //    Server -> Client Request `permission/request`!
    ws_a.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "prompt-1",
            "method": "turn/prompt",
            "params": { "sessionId": session_id, "message": "write approved_ws.txt" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let perm_id_a = loop {
        let f = recv_json(&mut ws_a).await;
        if f["method"] == "permission/request" && f.get("id").is_some() {
            break f["id"].as_str().unwrap().to_owned();
        }
    };
    let perm_id_b = loop {
        let f = recv_json(&mut ws_b).await;
        if f["method"] == "permission/request" && f.get("id").is_some() {
            break f["id"].as_str().unwrap().to_owned();
        }
    };
    assert_eq!(perm_id_a, perm_id_b);

    // Client A responds with standard JSON-RPC 2.0 Response (`allow_once`) ->
    // Client B MUST immediately receive `$/cancelRequest { id: perm_id_a, reason: "resolved_elsewhere" }`!
    ws_a.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": perm_id_a,
            "result": { "decision": "allow_once" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let mut saw_cancel_on_b = false;
    let mut saw_settled_on_b = false;
    while !saw_cancel_on_b || !saw_settled_on_b {
        let f = recv_json(&mut ws_b).await;
        if f["method"] == "$/cancelRequest" && f["params"]["id"] == perm_id_a {
            assert_eq!(f["params"]["reason"], "resolved_elsewhere");
            saw_cancel_on_b = true;
            // Client B also sends a late duplicate Response -> must be ignored without error!
            ws_b.send(WsMsg::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": perm_id_b,
                    "result": { "decision": "deny" }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        } else if f["method"] == "turn/agentSettled" {
            saw_settled_on_b = true;
        }
    }
    assert_eq!(
        fs::read_to_string(repo_dir.join("approved_ws.txt")).unwrap(),
        "multi-device ok\n"
    );

    // 5. Reconnect with `(epoch, fromSeqExclusive: initial_seq)` -> returns `mode: "replay"`
    //    and replays the turn notifications!
    let (_token_r, ticket_r) = issue_and_mint(RemoteDeviceRole::Owner, "Reconnect-Client");
    let mut req_r = ws_url.as_str().into_client_request().unwrap();
    req_r.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        format!("pi-ticket.{ticket_r}").parse().unwrap(),
    );
    let (mut ws_r, _) = tokio_tungstenite::connect_async(req_r).await.unwrap();
    ws_r.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "init-r",
            "method": "initialize",
            "params": { "protocolVersion": 1 }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    assert_eq!(recv_json(&mut ws_r).await["id"], "init-r");

    // Duplicate `initialize` even with malformed params must return `-32600` (`invalid_request`)!
    ws_r.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "dup-init-bad",
            "method": "initialize",
            "params": { "protocolVersion": "wrong-type" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let dup_init_err = recv_json(&mut ws_r).await;
    assert_eq!(dup_init_err["id"], "dup-init-bad");
    assert_eq!(dup_init_err["error"]["code"], -32600);

    // Reconnect `session/subscribe` omitting `epoch` (with `fromSeqExclusive`) still reports `mode: "replay"`.
    ws_r.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "sub-replay",
            "method": "session/subscribe",
            "params": {
                "sessionId": session_id,
                "fromSeqExclusive": initial_seq
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let replay_resp = recv_json(&mut ws_r).await;
    assert_eq!(replay_resp["id"], "sub-replay");
    assert_eq!(
        replay_resp["result"]["mode"], "replay",
        "expected replay mode: {replay_resp}"
    );
    let replayed_count = replay_resp["result"]["replayedCount"].as_u64().unwrap();
    assert!(replayed_count > 0);
    let first_replayed = recv_json(&mut ws_r).await;
    assert_eq!(first_replayed["jsonrpc"], "2.0");
    assert!(first_replayed["params"]["seq"].as_u64().unwrap() > initial_seq);

    gateway.shutdown().await;
}

#[tokio::test]
async fn interactive_manager_unifies_sqlite_create_list_cold_open_rename_search_delete_ephemeral_and_multiclient_fork()
 {
    use pi_daemon::{
        CreateInteractiveSessionRequest, InteractiveSessionManager, InteractiveSessionSearchRequest,
    };
    use std::time::Duration;

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&repo_dir);

    let mock = MockOpenAiServer::start(vec![
        ScriptedTurn::Reply("alpha-sqlite-needle-42"),
        ScriptedTurn::Reply("beta-second-turn"),
    ])
    .await;
    write_models_json(&agent_dir, &mock.base_url);

    let mut cfg = daemon_config(&repo_dir, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    // 1. Seed a persistent SQLite interactive session and an ephemeral sidecar session.
    let mgr = InteractiveSessionManager::new_standalone(cfg.clone()).unwrap();
    assert!(
        !mgr.has_js_plugin_host(),
        "standalone config without JsPluginHost must report false"
    );

    let main_entry = mgr
        .create_session(CreateInteractiveSessionRequest {
            cwd: repo_dir.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let main_id = main_entry.session_id().to_owned();
    let prompt_resp = main_entry
        .send_rpc_command(
            json!({ "type": "prompt", "message": "find needle alpha-42" }),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    assert_eq!(prompt_resp["success"], true);
    // Wait until turn finishes and persists into sessions.db.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if main_entry.is_idle() && !main_entry.session().snapshot().agent.messages.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for main prompt"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let ephemeral_entry = mgr
        .create_session(CreateInteractiveSessionRequest {
            cwd: repo_dir.clone(),
            ephemeral: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let ephemeral_id = ephemeral_entry.session_id().to_owned();
    assert!(
        agent_dir.join("sessions.db").exists(),
        "Main session must persist to sessions.db"
    );

    // Ephemeral session must NOT appear in `list_unified_sessions`, whereas Main session MUST.
    let now_ms = pi_core::time::unix_timestamp_ms();
    let listed = mgr.list_unified_sessions(now_ms).await.unwrap();
    assert!(
        listed
            .iter()
            .any(|s| s.session_id == main_id && s.storage_kind.as_deref() == Some("sqlite")),
        "Main session must be listed as sqlite: {listed:?}"
    );
    assert!(
        !listed.iter().any(|s| s.session_id == ephemeral_id),
        "Ephemeral session must not appear in list_unified_sessions: {listed:?}"
    );

    // 2. Multi-client-safe fork/clone: creates a distinct live InteractiveSessionEntry without
    //    mutating `main_entry.session_id()`.
    let _sub_guard = main_entry.acquire_subscriber_guard();
    let forked = mgr
        .fork_or_clone_session(&main_id, None, &[])
        .await
        .unwrap();
    assert!(!forked.cancelled);
    assert_ne!(
        forked.session_id, main_id,
        "clone must create a distinct session_id"
    );
    assert_eq!(
        main_entry.session_id(),
        main_id,
        "source InteractiveSessionEntry must keep its immutable session_id"
    );
    assert!(mgr.get_live_session(&forked.session_id).await.is_some());
    drop(_sub_guard);
    drop(main_entry);
    drop(ephemeral_entry);

    // 3. Shutdown manager so all sessions become cold in `sessions.db`, then reopen fresh manager.
    mgr.shutdown_all().await;
    drop(mgr);
    let mgr2 = InteractiveSessionManager::new_standalone(cfg).unwrap();

    // Cold rename without booting agent runtime.
    mgr2.rename_session_cold_or_live(&main_id, "Renamed Cold SQLite Session")
        .await
        .unwrap();
    assert!(
        mgr2.get_live_session(&main_id).await.is_none(),
        "cold rename must not boot a live session runtime"
    );
    let summary = mgr2
        .get_session_summary(&main_id, pi_core::time::unix_timestamp_ms())
        .await
        .unwrap()
        .expect("cold SQLite session summary must exist");
    assert_eq!(
        summary.title.as_deref(),
        Some("Renamed Cold SQLite Session")
    );
    assert!(summary.message_count.unwrap_or(0) >= 2);
    assert!(summary.size_bytes.unwrap_or(0) > 0);

    // Regex search across cold SQLite sessions with workspace filter.
    let search = mgr2
        .search_sessions(InteractiveSessionSearchRequest {
            query: "alpha-sqlite-needle-\\d+".to_owned(),
            regex: true,
            case_sensitive: false,
            role: Some("assistant".to_owned()),
            workspaces: vec![repo_dir.clone()],
            limit: 50,
            max_lines_per_session: 5,
        })
        .await
        .unwrap();
    assert!(
        search
            .sessions
            .iter()
            .any(|s| s.session_id == main_id && !s.hits.is_empty()),
        "regex search must match cold SQLite session: {search:?}"
    );
    let hit = &search
        .sessions
        .iter()
        .find(|s| s.session_id == main_id)
        .unwrap()
        .hits[0];
    assert!(hit.match_end > hit.match_start);

    // Cold open SQLite session by session_id.
    let reopened = mgr2
        .open_or_get_session_with_extensions(&main_id, &[], &[])
        .await
        .unwrap();
    assert_eq!(reopened.session_id(), main_id);
    assert!(reopened.session().snapshot().agent.messages.len() >= 2);

    // Delete SQLite session cleanly.
    assert!(mgr2.delete_session(&main_id).await.unwrap());
    assert!(
        mgr2.get_session_summary(&main_id, pi_core::time::unix_timestamp_ms())
            .await
            .unwrap()
            .is_none(),
        "deleted SQLite session must not remain in summary lookup"
    );
    mgr2.shutdown_all().await;
}

#[tokio::test]
async fn fork_of_migrated_jsonl_session_stays_in_sqlite_search_truncation_is_exact_and_storage_errors_propagate()
 {
    use pi_daemon::{
        CreateInteractiveSessionRequest, InteractiveSessionManager, InteractiveSessionSearchRequest,
    };
    use pi_session::SessionRepository;
    use pi_session_store::SqliteSessionRepo;

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&repo_dir);

    let mock = MockOpenAiServer::start(vec![
        ScriptedTurn::Reply("needle line one\nneedle line two"),
        ScriptedTurn::Reply("needle in second"),
    ])
    .await;
    write_models_json(&agent_dir, &mock.base_url);

    let mut cfg = daemon_config(&repo_dir, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let mgr = InteractiveSessionManager::new_standalone(cfg).unwrap();
    let s1 = mgr
        .create_session(CreateInteractiveSessionRequest {
            cwd: repo_dir.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let s2 = mgr
        .create_session(CreateInteractiveSessionRequest {
            cwd: repo_dir.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let s1_id = s1.session_id().to_owned();
    s1.send_rpc_command(
        json!({ "type": "prompt", "message": "first" }),
        std::time::Duration::from_secs(10),
    )
    .await
    .unwrap();
    s2.send_rpc_command(
        json!({ "type": "prompt", "message": "second" }),
        std::time::Duration::from_secs(10),
    )
    .await
    .unwrap();
    for entry in [&s1, &s2] {
        for _ in 0..80 {
            if entry.is_idle() && entry.session().snapshot().agent.messages.len() >= 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    }

    // Exact session limit (2 of 2) must NOT report truncated=true.
    let exact = mgr
        .search_sessions(InteractiveSessionSearchRequest {
            query: "needle".to_owned(),
            regex: false,
            case_sensitive: false,
            role: None,
            workspaces: vec![repo_dir.clone()],
            limit: 2,
            max_lines_per_session: 5,
        })
        .await
        .unwrap();
    assert_eq!(exact.sessions.len(), 2);
    assert!(
        !exact.truncated,
        "exact limit match with no extra sessions must not set truncated=true"
    );

    // Tighter session limit (1 of 2) MUST report truncated=true.
    let capped = mgr
        .search_sessions(InteractiveSessionSearchRequest {
            query: "needle".to_owned(),
            regex: false,
            case_sensitive: false,
            role: None,
            workspaces: vec![repo_dir.clone()],
            limit: 1,
            max_lines_per_session: 5,
        })
        .await
        .unwrap();
    assert_eq!(capped.sessions.len(), 1);
    assert!(
        capped.truncated,
        "dropping a matching session must set truncated=true"
    );

    // Per-session line limit dropping a 2nd matching line MUST set truncated=true.
    let per_session_capped = mgr
        .search_sessions(InteractiveSessionSearchRequest {
            query: "needle".to_owned(),
            regex: false,
            case_sensitive: false,
            role: None,
            workspaces: vec![repo_dir.clone()],
            limit: 10,
            max_lines_per_session: 1,
        })
        .await
        .unwrap();
    assert!(
        per_session_capped.truncated,
        "dropping extra matching lines inside a session must set truncated=true"
    );

    // Seed a real legacy `.jsonl` session carrying `parentSession` ending in `.jsonl`,
    // then let SQLite auto-import it and fork/clone it.
    let repo = SqliteSessionRepo::open(agent_dir.join("sessions.db"), None).unwrap();
    let legacy_parent = root.join("legacy-parent.jsonl");
    let legacy_dir = agent_dir.join("sessions").join("migrated");
    fs::create_dir_all(&legacy_dir).unwrap();
    let migrated_id = "019a0000-0000-7000-8000-000000000042";
    let migrated_jsonl = legacy_dir.join(format!("2026-12-20_{migrated_id}.jsonl"));
    fs::write(
        &migrated_jsonl,
        format!(
            "{}\n{}\n",
            json!({
                "kind": "header",
                "version": 4,
                "id": migrated_id,
                "createdAt": 1_700_000_000_000i64,
                "cwd": repo_dir,
                "metadata": {
                    "pi.coding-agent.parentSession": legacy_parent.display().to_string()
                }
            }),
            json!({
                "kind": "entry",
                "lane": "main",
                "id": "m1",
                "seq": 1,
                "parentId": null,
                "timestamp": 1_700_000_001_000i64,
                "type": "message",
                "message": { "role": "user", "content": [{ "type": "text", "text": "migrated turn" }], "timestamp": 1_700_000_001_000i64 }
            }),
        ),
    )
    .unwrap();
    let _ = mgr
        .list_unified_sessions(pi_core::time::unix_timestamp_ms())
        .await
        .unwrap();

    let cloned = mgr
        .fork_or_clone_session(migrated_id, None, &[])
        .await
        .unwrap();
    assert!(
        repo.find_by_id(&cloned.session_id).await.unwrap().is_some(),
        "fork/clone of migrated JSONL session must persist in SQLite, not redirect to .jsonl"
    );

    // Drop `sessions` table via sqlite3 so the existing pooled SQLite connection sees a real DB error.
    let db_path = agent_dir.join("sessions.db");
    let drop_status = std::process::Command::new("sqlite3")
        .arg(&db_path)
        .arg("DROP TABLE sessions;")
        .status()
        .unwrap();
    assert!(drop_status.success(), "sqlite3 DROP TABLE sessions failed");

    let del_err = mgr.delete_session(&s1_id).await;
    assert!(
        del_err.is_err(),
        "delete_session must propagate SQLite storage errors instead of swallowing them: {del_err:?}"
    );
    let open_err = mgr
        .open_or_get_session_with_extensions("non-live-id", &[], &[])
        .await;
    assert!(
        matches!(
            open_err,
            Err(pi_daemon_store::DaemonError::TransientStorage(_))
        ),
        "open_or_get_session must propagate SQLite storage errors instead of returning not-found"
    );

    mgr.shutdown_all().await;
}

#[tokio::test]
async fn scheduled_job_executes_in_non_preset_cwd_enforces_timeout_and_skips_unknown_orphan_replay()
{
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let project_dir = sandbox.path().join("non-preset-project");
    fs::create_dir_all(agent_dir.join("schedule")).unwrap();
    fs::create_dir_all(&project_dir).unwrap();
    fs::write(project_dir.join("marker.txt"), "NON_PRESET_OK\n").unwrap();
    let canonical_project = fs::canonicalize(&project_dir).unwrap();

    let provider = MockOpenAiServer::start(vec![
        ScriptedTurn::ToolCalls(vec![(
            "call-read-1",
            "read",
            json!({ "path": "marker.txt" }),
        )]),
        ScriptedTurn::Reply("Read marker from non-preset cwd."),
        ScriptedTurn::DelayedReply {
            delay: std::time::Duration::from_secs(3),
            content: "Late response after timeout",
        },
    ])
    .await;

    write_models_json(&agent_dir, &provider.base_url);
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();

    let job_cwd_id = "00000000-0000-7000-8000-000000000001";
    let job_timeout_id = "00000000-0000-7000-8000-000000000002";
    let job_orphan_id = "00000000-0000-7000-8000-000000000003";

    fs::write(
        agent_dir.join("schedule/jobs.json"),
        serde_json::to_string_pretty(&json!({
            "version": 1,
            "jobs": [
                {
                    "id": job_cwd_id,
                    "name": "non-preset-check",
                    "cwd": canonical_project,
                    "prompt": "Read marker.txt",
                    "schedule": { "kind": "once", "at": 500 },
                    "options": { "context": "fresh" },
                    "enabled": true,
                    "next_run_at": 500,
                    "manual_requested": false,
                    "timeout_seconds": 10,
                    "max_runs": 1,
                    "runs": 0,
                    "notify": false,
                    "chain_depth": 0
                },
                {
                    "id": job_timeout_id,
                    "name": "slow-job",
                    "cwd": canonical_project,
                    "prompt": "Wait slowly",
                    "schedule": { "kind": "once", "at": 600 },
                    "options": { "context": "fresh" },
                    "enabled": true,
                    "next_run_at": 600,
                    "manual_requested": false,
                    "timeout_seconds": 1,
                    "max_runs": 1,
                    "runs": 0,
                    "notify": false,
                    "chain_depth": 0
                }
            ],
            "runs": []
        }))
        .unwrap(),
    )
    .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let mut cfg = Config::new(sandbox.path().to_path_buf(), agent_dir.clone());
    cfg.features = Features::none();
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.offline = true;
    cfg.trust_override = Some(true);

    let mut runner = DaemonSessionRunner::new(cfg.clone(), store.clone()).unwrap();
    let ticker = pi_daemon_store::GlobalTimerTicker::new(
        Arc::new(runner.timer_source()),
        runner.inbox().clone(),
    );
    runner = runner.with_timer_ticker(ticker.clone());

    let report = ticker.tick_once(1_000).unwrap();
    assert_eq!(report.enqueued, 2);

    // 1. First due job (`job_cwd_id`) has no named preset (`workspace_hint == None`), so it must execute in `job.cwd`.
    let outcome1 = runner
        .execute_next_ready(1_000, 1)
        .await
        .unwrap()
        .expect("job_cwd_id claim");
    assert_eq!(
        outcome1.active_cwd, canonical_project,
        "scheduled job without preset must execute in job.cwd rather than daemon home"
    );

    // 2. Second due job (`job_timeout_id`) has `timeout_seconds = 1` and must settle as `Status::TimedOut`.
    let _ = runner.execute_next_ready(1_000, 1).await;
    let jobs_after: Value =
        serde_json::from_str(&fs::read_to_string(agent_dir.join("schedule/jobs.json")).unwrap())
            .unwrap();
    let timeout_run = jobs_after["runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["job_id"] == job_timeout_id)
        .expect("run record for job_timeout_id");
    assert_eq!(
        timeout_run["status"].as_str(),
        Some("timed_out"),
        "expired job.timeout_seconds must settle schedule run as Status::TimedOut: {timeout_run}"
    );

    // 3. Orphaned claimed TimerWake whose run was already marked Status::Unknown ("not replayed")
    //    must NOT be re-queued or re-executed on daemon recovery.
    let requests_before_recovery = provider.captured_requests().len();
    runner
        .inbox()
        .admit_trusted(
            InboundEnvelope::new(
                ThreadKey::new("schedule", format!("job:{job_orphan_id}")),
                ChannelPrincipal::new("system:timer").with_verified_owner(true),
                InboundKind::TimerWake {
                    job_id: job_orphan_id.to_owned(),
                    job_name: "orphan-job".to_owned(),
                    prompt: "Should never replay".to_owned(),
                    workspace_hint: None,
                    chain_depth: 0,
                    timeout_seconds: None,
                    cwd: None,
                    workspace: None,
                    options: None,
                },
            )
            .with_dedupe_key(format!("timer:{job_orphan_id}:run-orphan-1"))
            .with_external_message_id("run-orphan-1"),
            2_000,
        )
        .unwrap();
    let _claimed_orphan = runner.inbox().claim_next_ready(2_000, 4).unwrap().unwrap();
    let _ = runner.inbox().recover_orphaned_claims(2_500).unwrap();
    let replayed = runner.execute_next_ready(2_500, 4).await.unwrap();
    assert_eq!(
        provider.captured_requests().len(),
        requests_before_recovery,
        "at-most-once orphaned TimerWake must never issue another LLM request on recovery (got {replayed:?})"
    );

    runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_mux_session_list_returns_12_field_superset_filters_and_redacts_background_thread_keys()
{
    use pi_daemon::{
        CreateInteractiveSessionRequest, DaemonStore, InteractiveSessionManager, PrivateDaemonDir,
        RemoteAuthService, RemoteDevicePlatform, RemoteDeviceRole, RemoteGateway,
        RemoteGatewayConfig,
    };
    use tokio_tungstenite::tungstenite::Message as WsMsg;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_a = root.join("repo-a");
    let repo_b = root.join("repo-b");
    let secret_repo = root.join("secret-repo");
    for dir in [&agent_dir, &repo_a, &repo_b, &secret_repo] {
        fs::create_dir_all(dir).unwrap();
    }

    let mock = MockOpenAiServer::start(vec![
        ScriptedTurn::Reply("bg reply allowed"),
        ScriptedTurn::Reply("bg reply secret"),
    ])
    .await;
    write_models_json(&agent_dir, &mock.base_url);
    fs::write(
        agent_dir.join("workspaces.json"),
        json!([
            { "name": "alpha", "primaryRoot": repo_a },
            { "name": "secret", "primaryRoot": secret_repo }
        ])
        .to_string(),
    )
    .unwrap();

    let mut cfg = daemon_config(&repo_a, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let runner = Arc::new(DaemonSessionRunner::new(cfg, store).unwrap());

    // Seed two background daemon sessions: one inside `repo_a` (allowed) and one in `secret_repo` (outside allowed_roots).
    runner
        .inbox()
        .admit_trusted(
            InboundEnvelope::new(
                ThreadKey::new("timer", "oc_allowed_private_thread"),
                ChannelPrincipal::new("timer:system").with_verified_owner(true),
                InboundKind::TimerWake {
                    job_id: "job-allowed".to_owned(),
                    job_name: "Allowed Job".to_owned(),
                    prompt: "allowed bg prompt".to_owned(),
                    workspace_hint: None,
                    chain_depth: 0,
                    timeout_seconds: None,
                    cwd: Some(repo_a.clone()),
                    workspace: None,
                    options: None,
                },
            ),
            1_000,
        )
        .unwrap();
    let _ = runner.execute_next_ready(1_000, 1).await.unwrap().unwrap();

    runner
        .inbox()
        .admit_trusted(
            InboundEnvelope::new(
                ThreadKey::new("timer", "oc_secret_private_thread"),
                ChannelPrincipal::new("timer:system").with_verified_owner(true),
                InboundKind::TimerWake {
                    job_id: "job-secret".to_owned(),
                    job_name: "Secret Job".to_owned(),
                    prompt: "secret bg prompt".to_owned(),
                    workspace_hint: None,
                    chain_depth: 0,
                    timeout_seconds: None,
                    cwd: Some(secret_repo.clone()),
                    workspace: None,
                    options: None,
                },
            ),
            2_000,
        )
        .unwrap();
    let _ = runner.execute_next_ready(2_000, 1).await.unwrap().unwrap();

    let interactive =
        Arc::new(InteractiveSessionManager::from_daemon_runner(Arc::clone(&runner), None).unwrap());
    let created_a = interactive
        .create_session(CreateInteractiveSessionRequest {
            cwd: repo_a.clone(),
            ..CreateInteractiveSessionRequest::default()
        })
        .await
        .unwrap();
    let created_a_id = created_a.session_id().to_owned();
    let _ = created_a
        .send_rpc_command(
            json!({ "type": "set_session_name", "name": "Alpha Interactive" }),
            std::time::Duration::from_secs(5),
        )
        .await
        .unwrap();
    let _created_b = interactive
        .create_session(CreateInteractiveSessionRequest {
            cwd: repo_b.clone(),
            ..CreateInteractiveSessionRequest::default()
        })
        .await
        .unwrap();

    let auth = RemoteAuthService::new(runner.store().clone());
    let mut gw_cfg = RemoteGatewayConfig::loopback_ephemeral(&agent_dir);
    gw_cfg.allowed_roots = vec![repo_a.clone(), repo_b.clone()];
    let gateway = RemoteGateway::spawn(gw_cfg, auth.clone(), Arc::clone(&interactive), None)
        .await
        .unwrap();

    let now_ms = pi_core::time::unix_timestamp_ms();
    let code = auth
        .issue_pairing_code(RemoteDeviceRole::Owner, now_ms)
        .unwrap();
    let paired = auth
        .redeem_pairing_code(
            &code.code,
            "Pie Desktop",
            RemoteDevicePlatform::Macos,
            now_ms + 1,
        )
        .unwrap()
        .unwrap();
    let dev = auth
        .authenticate_bearer(&paired.device_token, now_ms + 2)
        .unwrap()
        .unwrap();
    let ticket = auth.mint_ws_ticket(&dev, now_ms + 2).unwrap();

    let ws_url = format!("ws://{}/v1/ws", gateway.local_addr());
    let mut req = ws_url.as_str().into_client_request().unwrap();
    req.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        format!("pi-ticket.{}", ticket.ticket).parse().unwrap(),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();

    async fn recv_ws(
        ws: &mut tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    ) -> Value {
        use futures::StreamExt as _;
        while let Some(Ok(msg)) = ws.next().await {
            if let WsMsg::Text(t) = msg {
                return serde_json::from_str::<Value>(&t).unwrap();
            }
        }
        panic!("ws closed unexpectedly");
    }
    use futures::SinkExt as _;
    ws.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": 1 }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    assert_eq!(recv_ws(&mut ws).await["id"], 1);

    // 1. `session/list` with `workspaces`, `includeStats: true`, and `limit: 1` returns all 12+4 MuxSessionSummary fields.
    ws.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "list-stats",
            "method": "session/list",
            "params": {
                "workspaces": [repo_a],
                "includeStats": true,
                "profile": "interactive",
                "limit": 1
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let list_resp = recv_ws(&mut ws).await;
    let rows = list_resp["result"]["sessions"].as_array().unwrap();
    assert_eq!(
        rows.len(),
        1,
        "workspaces + limit + profile filter must apply: {list_resp}"
    );
    let row = &rows[0];
    assert_eq!(row["sessionId"], created_a_id);
    for required_key in [
        "sessionId",
        "name",
        "title",
        "firstUserMessage",
        "cwd",
        "workspacePreset",
        "isIdle",
        "isRunning",
        "activeSubscribers",
        "pendingApprovals",
        "updatedAtMs",
        "profile",
        "messageCount",
        "sizeBytes",
        "storageKind",
        "isWorktree",
    ] {
        assert!(
            row.get(required_key).is_some(),
            "/v1/ws session/list row missing `{required_key}`: {row}"
        );
    }

    // 2. `profile: "background"` over `/v1/ws` returns ONLY `allowed_roots`-confined `UnifiedSessionItem` rows
    //    and NEVER leaks `ThreadKey` (`oc_*`) or `sessionJsonlPath`!
    ws.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "list-bg",
            "method": "session/list",
            "params": { "profile": "background" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let bg_resp = recv_ws(&mut ws).await;
    let bg_blob = bg_resp.to_string();
    let bg_rows = bg_resp["result"]["sessions"].as_array().unwrap();
    assert_eq!(
        bg_rows.len(),
        1,
        "only allowed_roots background session may be visible over /v1/ws: {bg_resp}"
    );
    assert_eq!(bg_rows[0]["profile"], "background");
    assert!(
        !bg_blob.contains("oc_allowed_private_thread")
            && !bg_blob.contains("oc_secret_private_thread")
            && !bg_blob.contains("sessionJsonlPath")
            && !bg_blob.contains("channelId"),
        "/v1/ws background session/list must never leak IM ThreadKey or raw jsonl path: {bg_blob}"
    );

    gateway.shutdown().await;
    interactive.shutdown_all().await;
    runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn ipc_bare_session_list_returns_12_field_superset_matching_ws_mux() {
    use pi_channel_sdk::{ChannelPluginDriver, ChannelPluginFactory, PrepareContext};
    use pi_daemon::{
        CreateInteractiveSessionRequest, DaemonRuntime, DaemonRuntimeConfig, DaemonSessionHost,
        DaemonStore, InteractiveSessionManager, PrivateDaemonDir,
    };
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&repo_dir).unwrap();

    let mut cfg = daemon_config(&repo_dir, &agent_dir);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let runner = Arc::new(DaemonSessionRunner::new(cfg, store.clone()).unwrap());
    let interactive =
        Arc::new(InteractiveSessionManager::from_daemon_runner(Arc::clone(&runner), None).unwrap());
    let created = interactive
        .create_session(CreateInteractiveSessionRequest {
            cwd: repo_dir.clone(),
            ..CreateInteractiveSessionRequest::default()
        })
        .await
        .unwrap();
    let created_id = created.session_id().to_owned();

    let driver = Arc::new(
        ChannelPluginDriver::prepare(
            &PrepareContext::default(),
            Vec::<ChannelPluginFactory>::new(),
        )
        .unwrap(),
    );
    let bound = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store,
        driver,
        Arc::clone(&runner) as Arc<dyn DaemonSessionHost>,
        None,
        DaemonRuntimeConfig {
            interactive_sessions: Some(Arc::clone(&interactive)),
            ..DaemonRuntimeConfig::default()
        },
    )
    .unwrap();
    let sock_path = bound.socket_path().to_path_buf();
    let spawned = bound.spawn();

    let stream = tokio::net::UnixStream::connect(&sock_path).await.unwrap();
    let (rd, mut wr) = stream.into_split();
    let mut lines = BufReader::new(rd).lines();

    let init_line = format!(
        "{}\n",
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": 1 }
        })
    );
    wr.write_all(init_line.as_bytes()).await.unwrap();
    let init_resp: Value =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(init_resp["id"], 1);

    let list_line = format!(
        "{}\n",
        json!({
            "jsonrpc": "2.0",
            "id": "bare-ipc-list",
            "method": "session/list",
            "params": {}
        })
    );
    wr.write_all(list_line.as_bytes()).await.unwrap();
    let list_resp: Value =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    let sessions = list_resp["result"]["sessions"].as_array().unwrap();
    let row = sessions
        .iter()
        .find(|s| s["sessionId"] == created_id)
        .expect("interactive session must appear in bare IPC session/list");
    for required_key in [
        "sessionId",
        "name",
        "title",
        "firstUserMessage",
        "cwd",
        "workspacePreset",
        "isIdle",
        "isRunning",
        "activeSubscribers",
        "pendingApprovals",
        "updatedAtMs",
        "profile",
    ] {
        assert!(
            row.get(required_key).is_some(),
            "daemon.sock bare session/list row missing `{required_key}`: {row}"
        );
    }

    drop(wr);
    interactive.shutdown_all().await;
    spawned.stop_and_join().await.unwrap();
}

#[tokio::test]
async fn timer_wake_merges_cli_active_tools_preserving_daemon_tools_and_schedule_followup() {
    use pi_daemon::GlobalTimerTicker;
    use pi_plugin::IsolatedSessionOptions;
    use std::time::Duration;

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&repo_dir).unwrap();

    let provider = MockOpenAiServer::start(vec![
        ScriptedTurn::ToolCalls(vec![
            (
                "call-followup",
                "schedule",
                json!({
                    "action": "follow_up",
                    "name": "cli-hop-2",
                    "prompt": "check second hop",
                    "schedule": "in 30s"
                }),
            ),
            (
                "call-notify",
                "outbox_send",
                json!({
                    "level": "urgent",
                    "title": "CLI Timer Alert",
                    "body": "Delivered via preserved outbox_send tool.",
                    "topic_key": "cli:timer"
                }),
            ),
        ]),
        ScriptedTurn::Reply("Completed CLI timer hop 1."),
    ])
    .await;

    write_models_json(&agent_dir, &provider.base_url);
    fs::write(
        agent_dir.join("settings.json"),
        json!({ "features": { "schedule": true } }).to_string(),
    )
    .unwrap();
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

    let mut cfg = Config::new(repo_dir.clone(), agent_dir.clone());
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();

    let base_runner = DaemonSessionRunner::new(cfg, store)
        .unwrap()
        .with_schedule_enabled(true)
        .with_idle_ttl(Duration::from_secs(60));
    let ticker = GlobalTimerTicker::new(Arc::new(base_runner.timer_source()), inbox.clone());
    let runner = base_runner.with_timer_ticker(ticker.clone());

    // Exact CLI `active_tools` snapshot captured by interactive `ScheduleTool` when `write`/`edit`
    // were disabled and a CLI-only MCP tool was active, omitting daemon-injected tools.
    let cli_opts = IsolatedSessionOptions {
        active_tools: Some(vec![
            "read".to_owned(),
            "bash".to_owned(),
            "schedule".to_owned(),
            "cli_only_unregistered_mcp_tool".to_owned(),
        ]),
        ..IsolatedSessionOptions::default()
    };

    inbox
        .admit_trusted(
            InboundEnvelope::new(
                ThreadKey::new("timer", "job-cli-tools"),
                ChannelPrincipal::new("timer:system").with_verified_owner(true),
                InboundKind::TimerWake {
                    job_id: "job-cli-tools".to_owned(),
                    job_name: "CLI Scheduled Check".to_owned(),
                    prompt: "Run check, schedule follow_up, and send outbox alert".to_owned(),
                    workspace_hint: None,
                    chain_depth: 1,
                    timeout_seconds: None,
                    cwd: Some(repo_dir.clone()),
                    workspace: None,
                    options: Some(Box::new(cli_opts)),
                },
            ),
            2_000,
        )
        .unwrap();

    let outcome = runner
        .execute_next_ready(2_000, 1)
        .await
        .unwrap()
        .expect("claim executed");
    assert!(!outcome.deferred_for_approval);

    let captured = provider.captured_requests();
    let advertised_tools: Vec<String> = captured[0]["tools"]
        .as_array()
        .expect("OpenAI request tools array")
        .iter()
        .filter_map(|t| {
            t.get("function")
                .and_then(|f| f.get("name"))
                .or_else(|| t.get("name"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect();
    for expected_daemon_tool in [
        "read",
        "bash",
        "schedule",
        "outbox_send",
        "workspace_enter",
        "checkpoint_save",
        "wiki_note_save",
    ] {
        assert!(
            advertised_tools
                .iter()
                .any(|name| name == expected_daemon_tool),
            "TimerWake LLM request must advertise `{expected_daemon_tool}`, got: {advertised_tools:?}"
        );
    }
    assert!(
        !advertised_tools
            .iter()
            .any(|name| name == "write" || name == "edit"),
        "TimerWake must still honor CLI active_tools deactivation of `write`/`edit`, got: {advertised_tools:?}"
    );

    let records = outbox.list_records().unwrap();
    assert!(
        records
            .iter()
            .any(|r| r.body.contains("Delivered via preserved outbox_send tool.")),
        "TimerWake with CLI active_tools must keep outbox_send active; outbox={records:?}"
    );
    let tick_report = ticker
        .tick_once(pi_core::time::unix_timestamp_ms() + 35_000)
        .unwrap();
    assert_eq!(
        tick_report.claimed_from_source, 1,
        "TimerWake with CLI active_tools must keep schedule(follow_up) active; tick_report={tick_report:?}"
    );
    runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn unnamed_timer_wake_persists_direct_workspace_across_idle_eviction_and_approval_resume() {
    use pi_channel_sdk::ApprovalAction;
    use pi_daemon::DaemonSessionHost as _;
    use std::time::Duration;

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = fs::canonicalize(sandbox.path())
        .unwrap()
        .join("direct-repo");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&repo_dir).unwrap();
    fs::write(
        repo_dir.join("marker.sh"),
        "printf ok > approved_in_repo.txt\n",
    )
    .unwrap();

    let provider = MockOpenAiServer::start(vec![
        // Turn 1: non-readonly bash in direct `repo_dir` defers for approval.
        ScriptedTurn::ToolCalls(vec![(
            "call-direct-defer",
            "bash",
            json!({ "command": "sh marker.sh" }),
        )]),
        // Turn 2: after idle eviction, ApprovalDecision reopens cold session and must run inside `repo_dir` (not `daemon/home`).
        ScriptedTurn::ToolCalls(vec![(
            "call-direct-approved",
            "bash",
            json!({ "command": "sh marker.sh" }),
        )]),
        ScriptedTurn::Reply("Direct workspace approved run done."),
    ])
    .await;

    write_models_json(&agent_dir, &provider.base_url);
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());

    let owner_thread = ThreadKey::new("local-webhook", "dm-owner");
    pairing
        .bind_owner("local-webhook", "owner-alice", &owner_thread, true, 1_000)
        .unwrap();

    let mut cfg = Config::new(repo_dir.clone(), agent_dir.clone());
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();
    cfg.trust_override = Some(true);

    let runner = DaemonSessionRunner::new(cfg, store)
        .unwrap()
        .with_idle_ttl(Duration::ZERO);

    let timer_thread = ThreadKey::new("timer", "job-direct-cwd");
    inbox
        .admit_trusted(
            InboundEnvelope::new(
                timer_thread.clone(),
                ChannelPrincipal::new("timer:system").with_verified_owner(true),
                InboundKind::TimerWake {
                    job_id: "job-direct-cwd".to_owned(),
                    job_name: "Direct Cwd Job".to_owned(),
                    prompt: "Run marker.sh in direct repo".to_owned(),
                    workspace_hint: None,
                    chain_depth: 0,
                    timeout_seconds: None,
                    cwd: Some(repo_dir.clone()),
                    workspace: None,
                    options: None,
                },
            ),
            2_000,
        )
        .unwrap();

    let deferred = runner
        .execute_next_ready(2_000, 1)
        .await
        .unwrap()
        .expect("turn 1 deferred");
    assert!(deferred.deferred_for_approval);
    assert_eq!(deferred.active_cwd, repo_dir);

    // Evict from in-memory cache so all subsequent queries & resumes reload from disk!
    assert_eq!(runner.evict_idle_sessions().await, 1);

    let cold_sessions = runner.list_sessions(3_000).await.unwrap();
    let cold_summary = cold_sessions
        .iter()
        .find(|s| s.session_id == deferred.session_id)
        .expect("evicted direct timer session listed");
    assert_eq!(
        cold_summary.cwd, repo_dir,
        "evicted unnamed TimerWake session must report persisted direct job.cwd instead of falling back to daemon/home"
    );
    assert_eq!(
        cold_summary.workspace, None,
        "unnamed direct TimerWake session must preserve workspace == None"
    );

    let pending = runner
        .approvals()
        .list_pending_approvals(Some(&deferred.session_id), 3_000)
        .unwrap();
    assert_eq!(pending.len(), 1);
    let approval_id = pending[0].approval_id.clone();

    inbox
        .admit_trusted(
            InboundEnvelope::new(
                timer_thread,
                ChannelPrincipal::new("owner-alice").with_verified_owner(true),
                InboundKind::ApprovalDecision {
                    approval_id,
                    decision: ApprovalAction::Approve,
                    actor_id: "owner-alice".to_owned(),
                },
            ),
            4_000,
        )
        .unwrap();

    let resumed = runner
        .execute_next_ready(4_000, 1)
        .await
        .unwrap()
        .expect("resumed approval claim");
    assert!(!resumed.deferred_for_approval);
    assert_eq!(resumed.active_cwd, repo_dir);
    assert!(
        repo_dir.join("approved_in_repo.txt").is_file(),
        "approved tool after idle eviction must execute inside persisted direct job.cwd"
    );
    runner.shutdown().await.unwrap();
}
