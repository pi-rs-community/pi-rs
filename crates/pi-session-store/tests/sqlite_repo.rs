use std::time::{Duration, Instant};

use pi_core::{
    AssistantMessage, ContentBlock, Message, ModelId, ProviderId, StopReason, TextContent, Usage,
    UserMessage,
};
use pi_session_core::{
    CommitDurability, CompactionEntry, ForkOptions, ForkPosition, LaneRecordEntry, MAIN_LANE,
    NewLaneRecord, SessionEntry, SessionHeader, SessionRepository, SessionState,
};
use pi_session_store::create_jsonl_journal;
use pi_session_store::{LeaseHolderKind, SqliteSessionRepo};

fn assistant_text(text: &str, ts: i64) -> Message {
    Message::assistant(AssistantMessage {
        duration_ms: None,
        ttft_ms: None,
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
    let exported_doc = pi_session_store::read_jsonl(&exported_path).unwrap();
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

#[tokio::test]
async fn sqlite_repo_enforces_cross_holder_open_leases_and_delete_clears_lease() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("sessions.db");

    let repo_cli = SqliteSessionRepo::open(&db_path, None).unwrap();
    let header = SessionHeader::new("leased-sess");
    let mut journal = repo_cli.create(&header).await.unwrap();
    let state = SessionState::new();
    let (_, b1) = state
        .prepare_append_message(Message::user(UserMessage::text("turn 1", 1)))
        .unwrap();
    journal.materialize(&header, b1.mutations()).await.unwrap();
    let storage_key = journal.location().storage_key().unwrap().to_owned();
    drop(journal);

    // Simulate a live daemon PID holding a lease on `leased-sess`.
    let daemon_lease = repo_cli
        .acquire_lease_with_pid(
            "leased-sess",
            LeaseHolderKind::Daemon,
            "daemon",
            999_999,
            30_000,
        )
        .unwrap();

    // Opening `leased-sess` for writing via `SessionRepository::open` MUST fail while daemon holds lease.
    let err = repo_cli
        .open("leased-sess")
        .await
        .expect_err("CLI open must fail deterministically while daemon lease is active");
    assert!(
        err.to_string().contains("currently leased"),
        "expected lease collision error, got {err}"
    );

    // Read-only `read_document` and `export_jsonl` remain permitted while leased.
    let readonly_doc = repo_cli.read_document("leased-sess").await.unwrap();
    assert_eq!(readonly_doc.messages().len(), 1);

    // Once daemon releases the lease (`--takeover`), CLI `open` succeeds and acquires a live CLI lease.
    assert!(daemon_lease.release().unwrap());
    let opened = repo_cli
        .open("leased-sess")
        .await
        .expect("CLI open must succeed after daemon lease release");
    let active = repo_cli
        .inspect_lease("leased-sess")
        .unwrap()
        .expect("opened writable SqliteJournal must hold active lease");
    assert_eq!(active.holder_kind, LeaseHolderKind::Cli);
    drop(opened);

    // Re-acquire a lease and delete by `sqlite://...` storage_key: delete MUST clear `session_leases`.
    let _held = repo_cli
        .acquire_lease_with_pid(
            "leased-sess",
            LeaseHolderKind::Daemon,
            "daemon",
            888_888,
            30_000,
        )
        .unwrap();
    assert!(repo_cli.delete(&storage_key).await.unwrap());
    assert!(
        repo_cli.inspect_lease("leased-sess").unwrap().is_none(),
        "deleting session by storage_key must also purge its session_leases row"
    );
}

#[tokio::test]
async fn sqlite_repo_discovers_deep_nested_and_post_open_jsonl_skips_corrupt_once_and_omits_duplicate_compaction_tail()
 {
    let dir = tempfile::tempdir().unwrap();
    let sessions_root = dir.path().join("sessions");
    let deep_dir = sessions_root.join("org").join("team").join("project");
    std::fs::create_dir_all(&deep_dir).unwrap();

    // 1. Seed a deeply nested (depth = 3) legacy .jsonl file and a corrupt .jsonl file before open.
    let deep_jsonl = deep_dir.join("2026-12-27_deep-sess.jsonl");
    let deep_header = SessionHeader::new("deep-sess");
    let deep_state = SessionState::new();
    let (_, db) = deep_state
        .prepare_append_message(Message::user(UserMessage::text("from deep folder", 10)))
        .unwrap();
    let _ = create_jsonl_journal(&deep_jsonl, deep_header, db.mutations())
        .await
        .unwrap();

    let corrupt_jsonl = sessions_root.join("corrupt.jsonl");
    std::fs::write(&corrupt_jsonl, b"{not valid jsonl\n").unwrap();

    let db_path = dir.path().join("sessions.db");
    let repo = SqliteSessionRepo::open(&db_path, Some(&sessions_root)).unwrap();

    assert!(
        repo.find_by_id("deep-sess").await.unwrap().is_some(),
        "deeply nested legacy .jsonl session must be imported"
    );
    assert_eq!(
        repo.imported_jsonl_count().await.unwrap(),
        2,
        "corrupt .jsonl file must be stamped in imported_jsonl_files so it is not re-read on every sync"
    );

    // 2. Write a new .jsonl file AFTER `SqliteSessionRepo::open()` -> `repo.list()` must discover it!
    let post_open_jsonl = sessions_root.join("2026-12-27_post-open.jsonl");
    let post_header = SessionHeader::new("post-open");
    let post_state = SessionState::new();
    let (_, pb) = post_state
        .prepare_append_message(Message::user(UserMessage::text("added after open", 20)))
        .unwrap();
    let _ = create_jsonl_journal(&post_open_jsonl, post_header, pb.mutations())
        .await
        .unwrap();

    let listed = repo.list().await.unwrap();
    assert!(
        listed.iter().any(|s| s.id == "post-open"),
        "repo.list() must discover legacy .jsonl files added after SqliteSessionRepo::open()"
    );

    // 3. Compaction persisted to SQLite with `retained_entry_ids` omits duplicate `retainedTail` JSON on disk
    //    and shares arena `Arc` allocations upon reload.
    let comp_header = SessionHeader::new("compact-dedup");
    let mut comp_journal = repo.create(&comp_header).await.unwrap();
    let mut comp_state = SessionState::new();
    let (_r1_id, b1) = comp_state
        .prepare_append_message(Message::user(UserMessage::text("old msg", 1)))
        .unwrap();
    comp_state.apply(b1.clone());
    comp_journal
        .materialize(&comp_header, b1.mutations())
        .await
        .unwrap();
    let kept_user_msg = Message::user(UserMessage::text("kept tail msg", 2));
    let kept_agent_msg =
        pi_session_core::AgentMessage::from_message(kept_user_msg.clone()).unwrap();
    let (r2_id, b2) = comp_state.prepare_append_message(kept_user_msg).unwrap();
    comp_state.apply(b2.clone());
    comp_journal
        .append(b2.mutations(), CommitDurability::Buffered)
        .await
        .unwrap();
    let (_, bc) = comp_state
        .prepare_append_entry(
            SessionEntry::compaction(CompactionEntry {
                first_kept_entry_id: Some(r2_id.clone()),
                from_hook: None,
                system_message: None,
                retained_entry_ids: vec![Some(r2_id.clone())],
                summary: "summary of r1".to_owned(),
                retained_tail: vec![kept_agent_msg],
                tokens_before: 100,
                details: None,
                usage: None,
            }),
            MAIN_LANE,
        )
        .unwrap();
    comp_state.apply(bc.clone());
    comp_journal
        .append(bc.mutations(), CommitDurability::Buffered)
        .await
        .unwrap();
    comp_journal.sync().await.unwrap();
    drop(comp_journal);

    let raw_conn = rusqlite::Connection::open(&db_path).unwrap();
    let raw_payload: String = raw_conn
        .query_row(
            "SELECT payload_json FROM session_entries WHERE session_id = 'compact-dedup' AND kind = 'compaction'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        !raw_payload.contains("kept tail msg"),
        "SQLite compaction payload_json must omit duplicate retainedTail message payload when retained_entry_ids is complete: {raw_payload}"
    );

    let reopened = repo.open("compact-dedup").await.unwrap();
    let (_, reopened_state) = reopened.into_state().unwrap();
    let ctx = reopened_state.context(&comp_header).unwrap();
    assert_eq!(ctx.messages.len(), 2);

    // Rehydrated `retained_tail` shares the exact `Arc<UserMessage>` allocation with the arena entry.
    let doc = reopened_state.document(&comp_header);
    let arena_user = match doc.entries[1].entry.as_ref() {
        SessionEntry::Message(m) => match m.message.as_standard().unwrap() {
            Message::User(u) => u,
            _ => unreachable!(),
        },
        _ => unreachable!(),
    };
    let tail_user = match doc.entries[2].entry.as_ref() {
        SessionEntry::Compaction(c) => match c.retained_tail[0].as_standard().unwrap() {
            Message::User(u) => u,
            _ => unreachable!(),
        },
        _ => unreachable!(),
    };
    assert!(
        std::sync::Arc::ptr_eq(arena_user, tail_user),
        "reloaded compaction retained_tail must share the exact Arc allocation with the arena entry"
    );
}

#[tokio::test]
async fn legacy_isolated_subdirectory_imports_as_isolated_child_excluded_from_list() {
    let dir = tempfile::tempdir().unwrap();
    let legacy_root = dir.path().join("sessions");
    let bucket_dir = legacy_root.join("--workspace-demo--");
    let parent_stem = "2026-12-21T12-51-17-130Z_parent-iso-1";
    let parent_file = bucket_dir.join(format!("{parent_stem}.jsonl"));
    let child_file = bucket_dir
        .join(parent_stem)
        .join("isolated")
        .join("child-iso-1.jsonl");
    std::fs::create_dir_all(child_file.parent().unwrap()).unwrap();

    let parent_header = SessionHeader::new("parent-iso-1");
    let mut parent_state = SessionState::new();
    let (_, pb) = parent_state
        .prepare_append_message(Message::user(UserMessage::text("main prompt", 10)))
        .unwrap();
    parent_state.apply(pb);
    let parent_jsonl =
        pi_session_core::encode_session_jsonl(&parent_header, &parent_state.mutations()).unwrap();
    std::fs::write(&parent_file, parent_jsonl).unwrap();

    let child_header = SessionHeader::new("child-iso-1");
    let mut child_state = SessionState::new();
    let (_, cb) = child_state
        .prepare_append_message(Message::user(UserMessage::text(
            "<!-- pi-rs-agent:agent-iso-1 -->\nreview task",
            20,
        )))
        .unwrap();
    child_state.apply(cb);
    let child_jsonl =
        pi_session_core::encode_session_jsonl(&child_header, &child_state.mutations()).unwrap();
    std::fs::write(&child_file, child_jsonl).unwrap();

    let db_path = dir.path().join("sessions.db");
    let repo = SqliteSessionRepo::open(&db_path, Some(&legacy_root)).unwrap();

    let top_level = repo.list().await.unwrap();
    let top_ids: Vec<&str> = top_level.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(
        top_ids,
        vec!["parent-iso-1"],
        "legacy <parent>/isolated/<child>.jsonl must NOT appear in top-level repo.list()"
    );

    let children = repo.list_isolated_children("parent-iso-1").await.unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].id, "child-iso-1");
    let child_meta = children[0]
        .metadata
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw.get()).ok());
    assert_eq!(
        child_meta
            .as_ref()
            .and_then(|v| v.get("pi-rs.session-kind"))
            .and_then(serde_json::Value::as_str),
        Some("subagent")
    );

    let (loaded_header, loaded_state) = repo.load_readonly_state("child-iso-1").unwrap();
    assert_eq!(loaded_header.id, "child-iso-1");
    assert_eq!(
        loaded_state.context(&loaded_header).unwrap().messages.len(),
        1
    );
}

#[tokio::test]
async fn repairs_previously_misclassified_isolated_subagents_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("sessions.db");

    // Seed an existing DB with one real main session and two misclassified subagents
    // (both persisted with `isolated_parent_key = NULL`):
    // - `child-imported`: recorded in `imported_jsonl_files` under `<parent>/isolated/`
    // - `child-untracked`: no `imported_jsonl_files` row, first user message starts with `<!-- pi-rs-agent:`
    {
        let repo = SqliteSessionRepo::open(&db_path, None).unwrap();
        for (sid, text) in [
            ("parent-repair-1", "normal user prompt"),
            ("child-imported", "<!-- pi-rs-agent:a1 -->\nimported child"),
            (
                "child-untracked",
                "<!-- pi-rs-agent:a2 -->\nuntracked child",
            ),
        ] {
            let h = SessionHeader::new(sid);
            let mut journal = repo.create(&h).await.unwrap();
            let mut state = SessionState::new();
            let (_, batch) = state
                .prepare_append_message(Message::user(UserMessage::text(text, 100)))
                .unwrap();
            state.apply(batch.clone());
            journal.materialize(&h, batch.mutations()).await.unwrap();
            journal.sync().await.unwrap();
        }
        repo.flush().await.unwrap();
    }

    // Record `child-imported` as having been imported from a legacy `/isolated/` path.
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO imported_jsonl_files (path, mtime_ns, size, session_id)
             VALUES (?1, 1, 10, 'child-imported')",
            [
                "/tmp/sessions/--demo--/2026-12-21T12-51-17-130Z_parent-repair-1/isolated/child-imported.jsonl",
            ],
        )
        .unwrap();
    }

    // Reopening the repository must automatically repair both misclassified subagents in-place.
    let reopened = SqliteSessionRepo::open(&db_path, None).unwrap();
    let top_level = reopened.list().await.unwrap();
    let top_ids: Vec<&str> = top_level.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(
        top_ids,
        vec!["parent-repair-1"],
        "repaired subagent rows must be excluded from repo.list()"
    );

    let children = reopened
        .list_isolated_children("parent-repair-1")
        .await
        .unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].id, "child-imported");

    // Both repaired children must remain readable via read-only lookup for subagent transcript viewing.
    assert_eq!(
        reopened.load_readonly_state("child-imported").unwrap().0.id,
        "child-imported"
    );
    assert_eq!(
        reopened
            .load_readonly_state("child-untracked")
            .unwrap()
            .0
            .id,
        "child-untracked"
    );
}

#[tokio::test]
async fn stolen_lease_blocks_stale_writer_append() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("sessions.db");

    // 1. Open/materialize session with `repo_a` using a short 50ms lease TTL.
    let repo_a = SqliteSessionRepo::open_with_lease_owner(
        &db_path,
        None,
        LeaseHolderKind::Cli,
        "writer-a",
        50,
    )
    .unwrap();
    let header = SessionHeader::new("fenced-sess");
    let mut journal_a = repo_a.create(&header).await.unwrap();
    let mut state_a = SessionState::new();
    let (_, b1) = state_a
        .prepare_append_message(Message::user(UserMessage::text("turn 1 from a", 10)))
        .unwrap();
    state_a.apply(b1.clone());
    journal_a
        .materialize(&header, b1.mutations())
        .await
        .unwrap();

    // Legitimate single-owner expired-but-unstolen lease must still renew smoothly on append.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let (_, b2_a) = state_a
        .prepare_append_message(assistant_text("turn 1 reply from a", 20))
        .unwrap();
    journal_a
        .append(b2_a.mutations(), CommitDurability::Buffered)
        .await
        .expect("expired but unstolen single-owner lease must renew atomically on append");
    state_a.apply(b2_a);
    assert_eq!(
        repo_a
            .inspect_lease("fenced-sess")
            .unwrap()
            .expect("append must refresh expires_at_ms")
            .holder_id,
        "writer-a"
    );

    // 2. Let `repo_a`'s lease expire again, then have `repo_b` take over the session.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let repo_b = SqliteSessionRepo::open_with_lease_owner(
        &db_path,
        None,
        LeaseHolderKind::Cli,
        "writer-b",
        60_000,
    )
    .unwrap();
    let opened_b = repo_b
        .open("fenced-sess")
        .await
        .expect("repo_b must acquire expired lease");
    let (header_b, mut state_b, _, mut journal_b) = opened_b.into_state_and_journal().unwrap();

    // 3. Stale `journal_a.append(...)` MUST be fenced out with `HistoryError::Storage`.
    let (_, stale_batch) = state_a
        .prepare_append_message(Message::user(UserMessage::text("stale turn from a", 30)))
        .unwrap();
    let err = journal_a
        .append(stale_batch.mutations(), CommitDurability::Durable)
        .await
        .expect_err("stale writer_a append must fail after writer_b took over lease");
    assert!(
        matches!(err, pi_session_core::HistoryError::Storage(_)),
        "expected HistoryError::Storage fencing error, got {err:?}"
    );
    let sync_err = journal_a
        .sync()
        .await
        .expect_err("stale writer_a sync must also fail after writer_b took over lease");
    assert!(
        matches!(sync_err, pi_session_core::HistoryError::Storage(_)),
        "expected HistoryError::Storage on stale sync, got {sync_err:?}"
    );

    // 4. `repo_b` must still be able to append its own turn cleanly with uncorrupted sequence/entries.
    let (_, b3_b) = state_b
        .prepare_append_message(Message::user(UserMessage::text("turn 2 from b", 40)))
        .unwrap();
    journal_b
        .append(b3_b.mutations(), CommitDurability::Durable)
        .await
        .expect("active lease owner writer_b must append cleanly");
    state_b.apply(b3_b);
    drop(journal_a);

    let doc = repo_b.read_document(&header_b.id).await.unwrap();
    let rendered = format!("{:?}", doc.messages());
    assert!(rendered.contains("turn 1 from a"));
    assert!(rendered.contains("turn 1 reply from a"));
    assert!(rendered.contains("turn 2 from b"));
    assert!(
        !rendered.contains("stale turn from a"),
        "stale writer mutation must never be persisted: {rendered}"
    );

    // 5. Even after `repo_b` drops `journal_b` (releasing the `session_leases` row),
    //    stale `journal_a2` whose lease was previously stolen & released must STILL be fenced out.
    drop(journal_b);
    assert!(repo_b.inspect_lease("fenced-sess").unwrap().is_none());

    let opened_a2 = repo_a.open("fenced-sess").await.unwrap();
    let (_, mut state_a2, _, mut journal_a2) = opened_a2.into_state_and_journal().unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    // `repo_b` briefly opens, appends a turn, and closes (deleting the lease row).
    {
        let opened_b2 = repo_b.open("fenced-sess").await.unwrap();
        let (_, state_b2, _, mut journal_b2) = opened_b2.into_state_and_journal().unwrap();
        let (_, b_turn) = state_b2
            .prepare_append_message(assistant_text("ephemeral cli turn from b", 50))
            .unwrap();
        journal_b2
            .append(b_turn.mutations(), CommitDurability::Durable)
            .await
            .unwrap();
    }
    assert!(repo_b.inspect_lease("fenced-sess").unwrap().is_none());

    // Advance `state_a2` by two dummy turns in-memory so `seq` wouldn't even collide on the second turn,
    // verifying fencing happens at the lease check rather than relying on `seq` PK collision.
    let (_, dummy1) = state_a2
        .prepare_append_message(assistant_text("skip-seq", 55))
        .unwrap();
    state_a2.apply(dummy1);
    let (_, stale_non_colliding) = state_a2
        .prepare_append_message(Message::user(UserMessage::text(
            "non-colliding stale turn",
            60,
        )))
        .unwrap();
    let err2 = journal_a2
        .append(stale_non_colliding.mutations(), CommitDurability::Durable)
        .await
        .expect_err("stale writer must fail even after thief closed and released lease row");
    assert!(matches!(err2, pi_session_core::HistoryError::Storage(_)));
}
