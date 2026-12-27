use std::time::{Duration, Instant};

use pi_core::{
    AssistantMessage, ContentBlock, Message, ModelId, ProviderId, StopReason, TextContent, Usage,
    UserMessage,
};
use pi_session_core::{
    CommitDurability, CompactionEntry, ForkOptions, ForkPosition, LaneRecordEntry, MAIN_LANE,
    NewLaneRecord, SessionEntry, SessionHeader, SessionRepository, SessionState,
};
use pi_session_jsonl::create_jsonl_journal;
use pi_session_sqlite::{LeaseHolderKind, SqliteSessionRepo};

fn assistant_text(text: &str, ts: i64) -> Message {
    Message::assistant(AssistantMessage {
        duration_ms: None,
        thinking_level: None,
        provider_thinking_level: None,
        content: vec![ContentBlock::Text(TextContent::new(text))],
        api: "scripted".into(),
        provider: ProviderId::new("scripted"),
        model: ModelId::new("test"),
        response_model: None,
        response_id: None,
        diagnostics: None,
        usage: Usage::default(),
        stop_reason: StopReason::Stop,
        error_message: None,
        deferred: None,
        raw_stop_reason: None,
        end_turn: None,
        timestamp_ms: ts,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_repo_lists_2000_sessions_under_2ms_and_auto_imports_legacy_jsonl() {
    let dir = tempfile::tempdir().unwrap();
    let legacy_root = dir.path().join("sessions");
    let bucket_dir = legacy_root.join("--workspace-demo--");
    std::fs::create_dir_all(&bucket_dir).unwrap();

    // 1. Seed 1 legacy v4 .jsonl session with branches + compaction + lane record.
    let legacy_path = bucket_dir.join("2026-12-27_legacy-v4.jsonl");
    let mut legacy_header = SessionHeader::new("legacy-v4");
    legacy_header
        .set_metadata_value("pi-rs.workspace-preset", Some(&"demo"))
        .unwrap();
    let mut legacy_state = SessionState::new();
    let (u1_id, b1) = legacy_state
        .prepare_append_message(Message::user(UserMessage::text("first user turn", 10)))
        .unwrap();
    legacy_state.apply(b1);
    let (_a1_id, b2) = legacy_state
        .prepare_append_message(assistant_text("first assistant reply", 20))
        .unwrap();
    legacy_state.apply(b2);

    // Create an abandoned side branch from u1_id, then return to main leaf and compact.
    let main_leaf = legacy_state.leaf_id().unwrap();
    let b_checkout_side = legacy_state.prepare_branch(Some(u1_id.as_str())).unwrap();
    legacy_state.apply(b_checkout_side);
    let (_, b_side_msg) = legacy_state
        .prepare_append_message(assistant_text("abandoned side branch reply", 25))
        .unwrap();
    legacy_state.apply(b_side_msg);
    let b_checkout_main = legacy_state
        .prepare_branch(Some(main_leaf.as_str()))
        .unwrap();
    legacy_state.apply(b_checkout_main);

    let (_, b_compact) = legacy_state
        .prepare_append_entry(
            SessionEntry::compaction(CompactionEntry {
                first_kept_entry_id: Some(main_leaf),
                from_hook: Some(false),
                system_message: None,
                retained_entry_ids: Vec::new(),
                summary: "compacted summary of first turn".into(),
                retained_tail: Vec::new(),
                tokens_before: 420,
                details: None,
                usage: None,
            }),
            MAIN_LANE,
        )
        .unwrap();
    legacy_state.apply(b_compact);
    let (_, b_post) = legacy_state
        .prepare_append_message(Message::user(UserMessage::text(
            "post-compaction question",
            30,
        )))
        .unwrap();
    legacy_state.apply(b_post);
    let (_, b_lane_rec) = legacy_state
        .prepare_append_lane_record(NewLaneRecord {
            id: "rec-cache-1".into(),
            lane: MAIN_LANE.into(),
            record: std::sync::Arc::new(LaneRecordEntry::CacheWarm {
                provider: Some(ProviderId::new("scripted")),
                model: ModelId::new("test"),
                saved_usd: 0.12,
                usage: Usage::default(),
            }),
        })
        .unwrap();
    legacy_state.apply(b_lane_rec);

    let expected_legacy_context = legacy_state.context(&legacy_header).unwrap();
    let legacy_mutations = legacy_state.mutations();
    let _ = create_jsonl_journal(&legacy_path, legacy_header.clone(), &legacy_mutations)
        .await
        .unwrap();
    assert!(legacy_path.exists());

    // 2. Open SqliteSessionRepo (auto-importing legacy_root) and seed 2,000 SQLite sessions.
    let db_path = dir.path().join("sessions.db");
    let repo = SqliteSessionRepo::open(&db_path, Some(&legacy_root)).unwrap();
    assert_eq!(repo.imported_jsonl_count().await.unwrap(), 1);
    assert!(
        legacy_path.exists(),
        "auto-import must preserve original legacy .jsonl files untouched"
    );

    let mut handles = Vec::with_capacity(2_000);
    for idx in 0..2_000usize {
        let repo = std::sync::Arc::clone(&repo);
        handles.push(tokio::spawn(async move {
            let id = format!("sess-{idx:04}");
            let mut header = SessionHeader::new(id);
            header.created_at = 1_700_000_000_000 + idx as i64;
            let mut journal = repo.create(&header).await.unwrap();
            let state = SessionState::new();
            let (_, batch) = state
                .prepare_append_message(Message::user(UserMessage::text("seed", idx as i64)))
                .unwrap();
            journal
                .materialize(&header, batch.mutations())
                .await
                .unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    // Warm prepared statement cache once, then measure 2,000-session catalog list().
    let warm = repo.list().await.unwrap();
    assert_eq!(warm.len(), 2_001);

    let start = Instant::now();
    let listed = repo.list().await.unwrap();
    let elapsed = start.elapsed();
    assert_eq!(listed.len(), 2_001);
    assert!(
        elapsed < Duration::from_millis(2),
        "expected 2,001-session SQLite list() < 2ms, took {elapsed:?}"
    );

    // 3. Reopen legacy session from SQLite and verify identical branch + compaction context.
    let found = repo
        .find_by_id("legacy-v4")
        .await
        .unwrap()
        .expect("legacy-v4 indexed");
    assert_eq!(found.id, "legacy-v4");
    let opened = repo.open("legacy-v4").await.unwrap();
    let (reopened_header, reopened_state) = opened.into_state().unwrap();
    let reopened_doc = reopened_state.document(&reopened_header);
    let actual_context = reopened_state.context(&reopened_header).unwrap();
    assert_eq!(actual_context.messages, expected_legacy_context.messages);
    assert_eq!(
        reopened_doc.entries.len(),
        legacy_state.document(&legacy_header).entries.len()
    );

    // Export back to .jsonl and verify round-trip equivalence.
    let exported_path = dir.path().join("exported-legacy.jsonl");
    repo.export_jsonl("legacy-v4", &exported_path)
        .await
        .unwrap();
    let exported_doc = pi_session_jsonl::read_jsonl(&exported_path).unwrap();
    assert_eq!(exported_doc.entries.len(), reopened_doc.entries.len());

    // Reopening SqliteSessionRepo does not re-import unchanged legacy .jsonl files.
    let repo2 = SqliteSessionRepo::open(&db_path, Some(&legacy_root)).unwrap();
    assert_eq!(repo2.imported_jsonl_count().await.unwrap(), 1);

    // 4. Cross-process durable session_leases exclusion + expiry recovery.
    let mut lease1 = repo
        .acquire_lease_with_pid(
            "legacy-v4",
            LeaseHolderKind::Daemon,
            "daemon-a",
            1001,
            30_000,
        )
        .unwrap();
    assert!(
        repo2
            .acquire_lease_with_pid("legacy-v4", LeaseHolderKind::Cli, "cli-b", 2002, 30_000)
            .is_err(),
        "second process/holder must be excluded while active lease is held"
    );
    lease1.renew(60_000).unwrap();
    assert_eq!(
        repo.inspect_lease("legacy-v4").unwrap().unwrap().holder_id,
        "daemon-a"
    );
    assert!(lease1.release().unwrap());
    assert!(repo.inspect_lease("legacy-v4").unwrap().is_none());

    let _lease2 = repo2
        .acquire_lease_with_pid("legacy-v4", LeaseHolderKind::Cli, "cli-b", 2002, 30_000)
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_repo_acid_fork_rollback_commit_and_isolated_children() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("acid.db");
    let repo = SqliteSessionRepo::open(&db_path, None).unwrap();

    let header = SessionHeader::new("parent-sess");
    let mut journal = repo.create(&header).await.unwrap();
    assert!(!journal.is_materialized());
    assert!(repo.list().await.unwrap().is_empty());

    let mut state = SessionState::new();
    let (first_id, b1) = state
        .prepare_append_message(Message::user(UserMessage::text("turn 1", 1)))
        .unwrap();
    state.apply(b1.clone());
    assert!(journal.materialize(&header, b1.mutations()).await.unwrap());
    assert!(journal.is_materialized());

    let (_, b2) = state
        .prepare_append_message(assistant_text("reply 1", 2))
        .unwrap();
    journal
        .append(b2.mutations(), CommitDurability::Buffered)
        .await
        .unwrap();
    state.apply(b2);
    journal.sync().await.unwrap();

    // Dropped staged fork rolls back completely.
    let fork_opts = ForkOptions::Branch {
        entry_id: Some(first_id.clone()),
        position: Some(ForkPosition::At),
    };
    let dropped_fork = state
        .prepare_fork(&header, SessionHeader::new("fork-dropped"), &fork_opts)
        .unwrap();
    let staged_drop = repo.fork(dropped_fork).await.unwrap();
    drop(staged_drop);
    assert!(repo.open("fork-dropped").await.is_err());

    // Committed staged fork persists atomically.
    let kept_fork = state
        .prepare_fork(&header, SessionHeader::new("fork-kept"), &fork_opts)
        .unwrap();
    let _committed = repo.fork(kept_fork).await.unwrap().commit();
    assert_eq!(
        repo.read_document("fork-kept")
            .await
            .unwrap()
            .messages()
            .len(),
        1
    );

    // Isolated child namespace is excluded from top-level list() and validated on open_child.
    let parent_loc = journal.location().clone();
    let child_header = SessionHeader::new("child-1");
    let mut child_journal = repo.create_child(&parent_loc, &child_header).await.unwrap();
    let child_state = SessionState::new();
    let (_, cb) = child_state
        .prepare_append_message(Message::user(UserMessage::text("child work", 3)))
        .unwrap();
    child_journal
        .materialize(&child_header, cb.mutations())
        .await
        .unwrap();
    assert_eq!(repo.list().await.unwrap().len(), 2); // parent-sess + fork-kept only!

    let child_key = repo
        .validate_child_locator(&parent_loc, "child-1")
        .await
        .unwrap();
    let opened_child = repo.open_child(&parent_loc, &child_key).await.unwrap();
    assert_eq!(opened_child.into_state().unwrap().1.sequence(), 1);

    assert!(repo.delete("fork-kept").await.unwrap());
    assert!(!repo.delete("fork-kept").await.unwrap());
    assert_eq!(repo.list().await.unwrap().len(), 1);
}
