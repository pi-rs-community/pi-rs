use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use pi_plugin_memory::{
    CursorTable, StagingReport, StagingRunStatus, WikiMemoryConfig, WikiMemoryStore,
    acquire_publish_lock, atomic_write_private_file_0600, save_staging_report,
};
use serde_json::{Value, json};

fn run_pi(cwd: &Path, agent_dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(cwd)
        .arg("--agent-dir")
        .arg(agent_dir)
        .args(args)
        .output()
        .expect("run pi binary")
}

fn parse_stdout_json(out: &Output) -> Value {
    assert!(
        out.status.success(),
        "expected success, got status {:?}\nstdout: {}\nstderr: {}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("valid JSON output")
}

#[test]
fn test_offline_pi_memory_status_history_apply_discard_rollback_without_daemon() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let cwd = root.join("cwd");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&cwd).unwrap();

    // 0. Default (no `memory.json`, no `settings.json`): `provider` defaults to `"wiki"`,
    //    while `featureEnabled` and `enabled` reflect `features.memory == false`.
    let default_status =
        parse_stdout_json(&run_pi(&cwd, &agent_dir, &["memory", "status", "--json"]));
    assert_eq!(default_status["provider"], "wiki");
    assert_eq!(default_status["featureEnabled"], false);
    assert_eq!(default_status["enabled"], false);

    // Enabling `features.memory: true` activates Wiki memory without `memory.json`.
    fs::write(
        agent_dir.join("settings.json"),
        json!({ "features": { "memory": true } }).to_string(),
    )
    .unwrap();
    let enabled_status =
        parse_stdout_json(&run_pi(&cwd, &agent_dir, &["memory", "status", "--json"]));
    assert_eq!(enabled_status["provider"], "wiki");
    assert_eq!(enabled_status["featureEnabled"], true);
    assert_eq!(enabled_status["enabled"], true);

    fs::write(
        agent_dir.join("memory.json"),
        json!({
            "version": 1,
            "enabled": true,
            "provider": "wiki",
            "providers": {
                "wiki": {
                    "dreaming": {
                        "publishMode": "review",
                        "minSessions": 1
                    }
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let cfg = WikiMemoryConfig::default_for_agent_dir(&agent_dir).unwrap();
    let store = WikiMemoryStore::open(cfg).unwrap();

    // Stage pending_review run #1
    let (base1, ws1, snap1) = store.prepare_staging_workspace("dream-cli-1").unwrap();
    atomic_write_private_file_0600(&ws1.join("pages/ops.md"), b"# Ops\nCLI offline apply.\n")
        .unwrap();
    atomic_write_private_file_0600(
        &ws1.join("index.md"),
        b"# Memory Wiki Index\n- [Ops](pages/ops.md)\n",
    )
    .unwrap();
    {
        let lock = acquire_publish_lock(store.store_dir()).unwrap();
        let mut cursors = CursorTable::load(store.store_dir()).unwrap();
        let cand = store
            .staging_root()
            .join("dream-cli-1")
            .join("candidates")
            .join("s1.md");
        atomic_write_private_file_0600(&cand, b"- Ops note\n").unwrap();
        cursors.record_phase1_analyzed(
            "s1",
            "interactive",
            agent_dir.join("sessions/s1.jsonl"),
            120,
            1_000,
            cand,
            1_000,
        );
        cursors.save_locked(store.store_dir(), &lock).unwrap();
    }
    save_staging_report(
        store.store_dir(),
        &StagingReport {
            run_id: "dream-cli-1".to_owned(),
            base_revision: base1,
            published_revision: None,
            focus: None,
            status: StagingRunStatus::PendingReview,
            summary_markdown: Some("Added ops.md".to_owned()),
            diff_markdown: Some("- + `pages/ops.md`".to_owned()),
            added_pages: vec!["pages/ops.md".to_owned()],
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
            analyzed_sessions: vec!["s1".to_owned()],
            pre_run_committed_offsets: BTreeMap::from([("s1".to_owned(), 0)]),
            inbox_snapshot: snap1,
            created_at_ms: 1_000,
            resolved_at_ms: None,
            error: None,
        },
    )
    .unwrap();

    // 1. `pi memory status --json` operates strictly locally with no daemon IPC coupling.
    let status_json = parse_stdout_json(&run_pi(&cwd, &agent_dir, &["memory", "status", "--json"]));
    assert_eq!(status_json["provider"], "wiki");
    assert!(
        status_json.get("daemonOnline").is_none(),
        "`pi memory status` must remain decoupled from daemon IPC"
    );
    assert!(status_json["currentRevision"].is_null());
    assert_eq!(status_json["pendingReviewRunId"], "dream-cli-1");

    // 2. `pi memory apply dream-cli-1 --json` -> publishes rev-000001 offline
    let apply1 = parse_stdout_json(&run_pi(
        &cwd,
        &agent_dir,
        &["memory", "apply", "dream-cli-1", "--json"],
    ));
    assert_eq!(apply1["action"], "apply");
    assert_eq!(apply1["revision"], 1);
    assert_eq!(store.current_revision().unwrap().unwrap().revision, 1);

    // 3. `pi memory history --json` -> lists rev-1
    let hist = parse_stdout_json(&run_pi(&cwd, &agent_dir, &["memory", "history", "--json"]));
    assert_eq!(hist["revisions"].as_array().unwrap().len(), 1);
    assert_eq!(hist["revisions"][0]["revision"], 1);

    // 4. Stage & apply rev-2, then `pi memory rollback --json` -> back to rev-1
    let (base2, ws2, snap2) = store.prepare_staging_workspace("dream-cli-2").unwrap();
    atomic_write_private_file_0600(&ws2.join("pages/ci.md"), b"# CI\nUse cargo fmt.\n").unwrap();
    atomic_write_private_file_0600(
        &ws2.join("index.md"),
        b"# Memory Wiki Index\n- [Ops](pages/ops.md)\n- [CI](pages/ci.md)\n",
    )
    .unwrap();
    save_staging_report(
        store.store_dir(),
        &StagingReport {
            run_id: "dream-cli-2".to_owned(),
            base_revision: base2,
            published_revision: None,
            focus: None,
            status: StagingRunStatus::PendingReview,
            summary_markdown: Some("Added ci.md".to_owned()),
            diff_markdown: Some("- + `pages/ci.md`".to_owned()),
            added_pages: vec!["pages/ci.md".to_owned()],
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
            analyzed_sessions: Vec::new(),
            pre_run_committed_offsets: BTreeMap::new(),
            inbox_snapshot: snap2,
            created_at_ms: 2_000,
            resolved_at_ms: None,
            error: None,
        },
    )
    .unwrap();
    let apply2 = parse_stdout_json(&run_pi(
        &cwd,
        &agent_dir,
        &["memory", "apply", "dream-cli-2", "--json"],
    ));
    assert_eq!(apply2["revision"], 2);
    assert_eq!(store.current_revision().unwrap().unwrap().revision, 2);

    let rollback = parse_stdout_json(&run_pi(&cwd, &agent_dir, &["memory", "rollback", "--json"]));
    assert_eq!(rollback["action"], "rollback");
    assert_eq!(rollback["revision"], 1);
    assert_eq!(store.current_revision().unwrap().unwrap().revision, 1);

    // 5. Stage pending_review run #3 and `pi memory discard dream-cli-3 --json`
    let (base3, _ws3, snap3) = store.prepare_staging_workspace("dream-cli-3").unwrap();
    {
        let lock = acquire_publish_lock(store.store_dir()).unwrap();
        let mut cursors = CursorTable::load(store.store_dir()).unwrap();
        let cand = store
            .staging_root()
            .join("dream-cli-3")
            .join("candidates")
            .join("s2.md");
        atomic_write_private_file_0600(&cand, b"- Unwanted draft\n").unwrap();
        cursors.record_phase1_analyzed(
            "s2",
            "interactive",
            agent_dir.join("sessions/s2.jsonl"),
            256,
            3_000,
            cand,
            3_000,
        );
        cursors.save_locked(store.store_dir(), &lock).unwrap();
    }
    save_staging_report(
        store.store_dir(),
        &StagingReport {
            run_id: "dream-cli-3".to_owned(),
            base_revision: base3,
            published_revision: None,
            focus: None,
            status: StagingRunStatus::PendingReview,
            summary_markdown: Some("Discard draft".to_owned()),
            diff_markdown: None,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
            analyzed_sessions: vec!["s2".to_owned()],
            pre_run_committed_offsets: BTreeMap::from([("s2".to_owned(), 0)]),
            inbox_snapshot: snap3,
            created_at_ms: 3_000,
            resolved_at_ms: None,
            error: None,
        },
    )
    .unwrap();

    let discard = parse_stdout_json(&run_pi(
        &cwd,
        &agent_dir,
        &["memory", "discard", "dream-cli-3", "--json"],
    ));
    assert_eq!(discard["action"], "discard");
    assert_eq!(discard["revision"], 1);
    assert_eq!(store.current_revision().unwrap().unwrap().revision, 1);

    let cursors_after = CursorTable::load(store.store_dir()).unwrap();
    assert_eq!(
        cursors_after
            .sessions
            .get("s2")
            .unwrap()
            .committed_byte_offset,
        256
    );
    assert_eq!(cursors_after.pending_reduce_count(), 0);
}

#[tokio::test]
async fn test_offline_pi_memory_dream_dry_run_and_publish_without_daemon() {
    use axum::response::IntoResponse;

    fn extract_backticked_after(text: &str, marker: &str) -> Option<String> {
        let rest = text.split_once(marker)?.1;
        let start = rest.find('`')?;
        let after = &rest[start + 1..];
        let end = after.find('`')?;
        Some(after[..end].to_owned())
    }

    fn request_first_user_text(req: &Value) -> String {
        req.get("messages")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|m| m.get("role").and_then(Value::as_str) == Some("user"))
            .filter_map(|m| m.get("content"))
            .filter_map(|c| {
                c.as_str().map(str::to_owned).or_else(|| {
                    c.as_array().map(|parts| {
                        parts
                            .iter()
                            .filter_map(|p| p.get("text").and_then(Value::as_str))
                            .collect::<Vec<_>>()
                            .join("\n")
                    })
                })
            })
            .next()
            .unwrap_or_default()
    }

    fn count_tool_messages(req: &Value) -> usize {
        req.get("messages")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|m| m.get("role").and_then(Value::as_str) == Some("tool"))
            .count()
    }

    fn sse_json(delta: Value, finish_reason: &str) -> impl IntoResponse {
        let chunk = json!({
            "id": "offline-dream-test",
            "object": "chat.completion.chunk",
            "created": 1_750_000_000_u64,
            "model": "test-model",
            "choices": [{
                "index": 0,
                "delta": delta,
                "finish_reason": finish_reason,
            }]
        });
        let body = format!("data: {chunk}\n\ndata: [DONE]\n\n");
        ([("content-type", "text/event-stream; charset=utf-8")], body)
    }

    let counter = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let app = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post({
            let counter = std::sync::Arc::clone(&counter);
            move |axum::Json(req): axum::Json<Value>| {
                let idx = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move {
                    let first_user = request_first_user_text(&req);
                    let tool_replies = count_tool_messages(&req);
                    if first_user.contains("You are `transcript-analyzer`") {
                        let cand_path = extract_backticked_after(
                            &first_user,
                            "Sole writable output file:",
                        )
                        .expect("analyzer candidate path");
                        if tool_replies == 0 {
                            return sse_json(
                                json!({
                                    "role": "assistant",
                                    "tool_calls": [{
                                        "index": 0,
                                        "id": format!("off-an-{idx}"),
                                        "type": "function",
                                        "function": {
                                            "name": "write",
                                            "arguments": json!({
                                                "path": cand_path,
                                                "content": "- 2025-06-21: Offline CLI dream finding\n"
                                            }).to_string()
                                        }
                                    }]
                                }),
                                "tool_calls",
                            );
                        }
                        return sse_json(
                            json!({"role": "assistant", "content": "Analyzed offline."}),
                            "stop",
                        );
                    }

                    if first_user.contains("You are `memory-organizer`") {
                        let ws_root = extract_backticked_after(
                            &first_user,
                            "Writable Staging Wiki root:",
                        )
                        .expect("organizer workspace root");
                        if tool_replies == 0 {
                            return sse_json(
                                json!({
                                    "role": "assistant",
                                    "tool_calls": [
                                        {
                                            "index": 0,
                                            "id": format!("off-org-p-{idx}"),
                                            "type": "function",
                                            "function": {
                                                "name": "write",
                                                "arguments": json!({
                                                    "path": format!("{ws_root}/pages/offline.md"),
                                                    "content": "# Offline Dream\n\nConsolidated without pi-daemon.\n"
                                                }).to_string()
                                            }
                                        },
                                        {
                                            "index": 1,
                                            "id": format!("off-org-i-{idx}"),
                                            "type": "function",
                                            "function": {
                                                "name": "write",
                                                "arguments": json!({
                                                    "path": format!("{ws_root}/index.md"),
                                                    "content": "# Memory Wiki Index\n\n- [Offline Dream](pages/offline.md)\n"
                                                }).to_string()
                                            }
                                        }
                                    ]
                                }),
                                "tool_calls",
                            );
                        }
                        return sse_json(
                            json!({"role": "assistant", "content": "Consolidated offline."}),
                            "stop",
                        );
                    }

                    panic!("unexpected offline dream prompt: {first_user}");
                }
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server_task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let cwd = root.join("cwd");
    fs::create_dir_all(agent_dir.join("sessions/demo-proj")).unwrap();
    fs::create_dir_all(&cwd).unwrap();

    fs::write(
        agent_dir.join("models.json"),
        json!({
            "providers": {
                "offline-mock": {
                    "baseUrl": base_url,
                    "api": "openai-completions",
                    "apiKey": "fixture-key",
                    "models": [{
                        "id": "test-model",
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
        agent_dir.join("settings.json"),
        json!({
            "defaultProvider": "offline-mock",
            "defaultModel": "test-model"
        })
        .to_string(),
    )
    .unwrap();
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
                        "publishMode": "auto",
                        "sessionSources": ["interactive"]
                    }
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    // Write one interactive Pi v4 session JSONL (with no running daemon / no daemon.sock)
    let session_path = agent_dir.join("sessions/demo-proj/offline-s1.jsonl");
    let session_body = format!(
        "{}\n{}\n{}\n",
        json!({"type":"session","version":4,"id":"offline-s1","timestamp":"2025-06-21T00:00:00Z","cwd":cwd}),
        json!({"type":"message","id":"m1","timestamp":"2025-06-21T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":"Remember offline dreaming works without daemon."}]}}),
        json!({"type":"message","id":"m2","timestamp":"2025-06-21T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"Noted."}]}})
    );
    fs::write(&session_path, session_body).unwrap();

    // 1. Offline `--dry-run --json` produces diff preview without publishing or advancing cursors
    let cwd_dry = cwd.clone();
    let agent_dry = agent_dir.clone();
    let dry_out = tokio::task::spawn_blocking(move || {
        run_pi(
            &cwd_dry,
            &agent_dry,
            &[
                "--offline",
                "--no-extensions",
                "--no-mcp",
                "memory",
                "dream",
                "--dry-run",
                "--json",
            ],
        )
    })
    .await
    .unwrap();
    let dry_json = parse_stdout_json(&dry_out);
    assert_eq!(dry_json["status"], "dry_run");
    assert!(dry_json["publishedRevision"].is_null());
    assert!(
        dry_json["diffPreview"]
            .as_str()
            .unwrap_or("")
            .contains("pages/offline.md")
    );

    let cfg = WikiMemoryConfig::default_for_agent_dir(&agent_dir).unwrap();
    let store = WikiMemoryStore::open(cfg).unwrap();
    assert!(store.current_revision().unwrap().is_none());
    assert!(
        CursorTable::load(store.store_dir())
            .unwrap()
            .sessions
            .is_empty()
    );

    // 2. Real offline `pi memory dream --json` publishes rev-000001 and commits cursor
    let cwd_live = cwd.clone();
    let agent_live = agent_dir.clone();
    let live_out = tokio::task::spawn_blocking(move || {
        run_pi(
            &cwd_live,
            &agent_live,
            &[
                "--offline",
                "--no-extensions",
                "--no-mcp",
                "memory",
                "dream",
                "--json",
            ],
        )
    })
    .await
    .unwrap();
    let live_json = parse_stdout_json(&live_out);
    assert_eq!(live_json["status"], "completed");
    assert_eq!(live_json["publishedRevision"], 1);
    let rev_dir = store.current_revision_dir().unwrap().unwrap();
    assert!(
        fs::read_to_string(rev_dir.join("pages/offline.md"))
            .unwrap()
            .contains("Consolidated without pi-daemon")
    );
    let cursors = CursorTable::load(store.store_dir()).unwrap();
    assert!(cursors.sessions.contains_key("offline-s1"));

    server_task.abort();
}
