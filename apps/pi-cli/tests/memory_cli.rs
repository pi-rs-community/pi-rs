use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use pi_plugin_memory_wiki::{
    CursorTable, StagingReport, StagingRunStatus, WikiMemoryConfig, WikiMemoryStore,
    acquire_publish_lock, save_staging_report,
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
    fs::write(ws1.join("pages/ops.md"), "# Ops\nCLI offline apply.\n").unwrap();
    fs::write(
        ws1.join("index.md"),
        "# Memory Wiki Index\n- [Ops](pages/ops.md)\n",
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
        fs::write(&cand, "- Ops note\n").unwrap();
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

    // 1. `pi memory status --json` (no running daemon)
    let status_json = parse_stdout_json(&run_pi(&cwd, &agent_dir, &["memory", "status", "--json"]));
    assert_eq!(status_json["terminalProvider"], "wiki");
    assert_eq!(status_json["daemonOnline"], false);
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
    fs::write(ws2.join("pages/ci.md"), "# CI\nUse cargo fmt.\n").unwrap();
    fs::write(
        ws2.join("index.md"),
        "# Memory Wiki Index\n- [Ops](pages/ops.md)\n- [CI](pages/ci.md)\n",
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
        fs::write(&cand, "- Unwanted draft\n").unwrap();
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
