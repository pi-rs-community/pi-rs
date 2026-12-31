use super::*;
use async_trait::async_trait;
use pi::session::{SessionHeader, SessionState};
use pi_core::{AssistantMessage, ContentBlock, Message, ToolCall, UserMessage};

fn sample_ephemeral_mcp() -> EphemeralMcpServer {
    EphemeralMcpServer::new("pie_browser", r#"{"url":"http://127.0.0.1:19999/mcp"}"#)
}

async fn seed_sqlite_session_with_legacy_schedule_tool(agent_dir: &Path) -> String {
    let repo = SqliteSessionRepo::open_with_lease_owner(
        agent_dir.join("sessions.db"),
        None,
        LeaseHolderKind::Cli,
        "seed-cli",
        60_000,
    )
    .unwrap();
    let sid = Uuid::now_v7().to_string();
    let mut header = SessionHeader::new(sid.clone());
    header.created_at = 1_000;
    header.extra.insert(
        "cwd".to_owned(),
        Arc::from(RawValue::from_string(serde_json::to_string(&agent_dir).unwrap()).unwrap()),
    );
    let mut journal = repo.create(&header).await.unwrap();
    let mut state = SessionState::new();
    let (_uid, user_batch) = state
        .prepare_append_message(Message::User(Arc::new(UserMessage::text(
            "remind me tomorrow",
            1_001,
        ))))
        .unwrap();
    let user_muts = user_batch.mutations().to_vec();
    state.apply(user_batch);

    let args_raw = Arc::from(
        RawValue::from_string(r#"{"action":"create","prompt":"ping"}"#.to_owned()).unwrap(),
    );
    let mut assistant: AssistantMessage = serde_json::from_value(json!({
        "role": "assistant",
        "content": [],
        "api": "openai-completions",
        "provider": "openai",
        "model": "gpt-4o-mini",
        "usage": {
            "input": 10,
            "output": 5,
            "cacheRead": 0,
            "cacheWrite": 0,
            "totalTokens": 15,
            "cost": { "input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0, "total": 0.0 }
        },
        "stopReason": "toolUse",
        "timestamp": 1002
    }))
    .unwrap();
    assistant
        .content
        .push(ContentBlock::ToolCall(Box::new(ToolCall::new(
            "call_sched_1",
            "schedule",
            args_raw,
        ))));
    let (_aid, asst_batch) = state
        .prepare_append_message(Message::Assistant(Arc::new(assistant)))
        .unwrap();
    let asst_muts = asst_batch.mutations().to_vec();
    state.apply(asst_batch);

    let mut backlog = Vec::new();
    backlog.extend(user_muts);
    backlog.extend(asst_muts);
    journal.materialize(&header, &backlog).await.unwrap();
    drop(journal);
    repo.flush().await.unwrap();
    sid
}

#[tokio::test]
async fn cold_history_reads_sqlite_without_acquiring_lease_or_booting_session() {
    let dir = tempfile::tempdir().unwrap();
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
    let sid = seed_sqlite_session_with_legacy_schedule_tool(dir.path()).await;

    let history = pool.get_cold_history(&sid, true).await.unwrap();
    assert_eq!(history.session_id, sid);
    assert!(!history.is_live);
    assert_eq!(pool.live_session_count(), 0);
    assert!(
        pool.sqlite_repo()
            .unwrap()
            .active_lease(&sid)
            .unwrap()
            .is_none()
    );
    assert!(
        history
            .messages
            .iter()
            .any(|m| m.to_string().contains("schedule")),
        "historical schedule tool call must be preserved verbatim"
    );
}

#[tokio::test]
async fn remote_confined_rejects_local_only_session_parameters() {
    let dir = tempfile::tempdir().unwrap();
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
    let trust = TransportTrust::RemoteConfined {
        allowed_roots: vec![dir.path().to_path_buf()],
    };

    let mut req_mcp = CreateMuxSessionRequest::new(dir.path().to_path_buf());
    req_mcp.ephemeral_mcp_servers.push(sample_ephemeral_mcp());
    assert!(matches!(
        pool.create_session(req_mcp, &trust).await,
        Err(MuxError::PermissionDenied(_))
    ));

    let mut req_ext = CreateMuxSessionRequest::new(dir.path().to_path_buf());
    req_ext.extensions.push(dir.path().join("ext.ts"));
    assert!(matches!(
        pool.create_session(req_ext, &trust).await,
        Err(MuxError::PermissionDenied(_))
    ));

    let mut req_prompt = CreateMuxSessionRequest::new(dir.path().to_path_buf());
    req_prompt.system_prompt = Some("custom".to_owned());
    assert!(matches!(
        pool.create_session(req_prompt, &trust).await,
        Err(MuxError::PermissionDenied(_))
    ));

    let mut req_trust = CreateMuxSessionRequest::new(dir.path().to_path_buf());
    req_trust.trust_override = Some(true);
    assert!(matches!(
        pool.create_session(req_trust, &trust).await,
        Err(MuxError::PermissionDenied(_))
    ));

    let mut sub_req = SubscribeMuxSessionRequest::for_id("any-session");
    sub_req.ephemeral_mcp_servers.push(sample_ephemeral_mcp());
    assert!(matches!(
        pool.open_or_get_session(sub_req, &trust).await,
        Err(MuxError::PermissionDenied(_))
    ));
}

#[tokio::test]
async fn sqlite_sidecar_stays_hidden_from_main_list_until_promoted() {
    let dir = tempfile::tempdir().unwrap();
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
    let main = pool
        .create_session(
            CreateMuxSessionRequest::new(dir.path().to_path_buf()),
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();
    let mut sc_req = CreateMuxSessionRequest::new(dir.path().to_path_buf());
    sc_req.session_kind = SessionKind::Sidecar;
    sc_req.isolated_parent_session_id = Some(main.session_id.clone());
    let sc = pool
        .create_session(sc_req, &TransportTrust::LocalTrusted)
        .await
        .unwrap();

    let main_list = pool
        .list_sessions(None, Some(SessionProfile::Interactive), true)
        .await
        .unwrap();
    assert!(main_list.iter().all(|s| s.session_id != sc.session_id));
    let sidecars = pool.list_sidecars(&main.session_id).await.unwrap();
    assert_eq!(sidecars.len(), 1);
    assert_eq!(sidecars[0].session_id, sc.session_id);

    let promoted = pool.promote_sidecar_session(&sc.session_id).await.unwrap();
    assert_eq!(promoted.session_kind, SessionKind::Main);
    let main_list_after = pool
        .list_sessions(None, Some(SessionProfile::Interactive), true)
        .await
        .unwrap();
    assert!(
        main_list_after
            .iter()
            .any(|s| s.session_id == promoted.session_id)
    );
}

#[tokio::test]
async fn focused_idle_tab_parks_lease_allowing_external_cli_turn_and_resyncs_on_resubscribe() {
    let dir = tempfile::tempdir().unwrap();
    let policy = IdleParkPolicy {
        focused_idle: Duration::from_millis(80),
        unfocused_idle: Duration::from_millis(30),
    };
    let pool_a = CodingSessionPool::open_local_with_policy_for_test(dir.path(), policy).unwrap();
    let created = pool_a
        .create_session(
            CreateMuxSessionRequest::new(dir.path().to_path_buf()),
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();
    // Seed a persisted session in SQLite so it exists on disk before parking.
    let sid = seed_sqlite_session_with_legacy_schedule_tool(dir.path()).await;
    let _ = created;
    let mut sub = pool_a
        .subscribe_session(
            SubscribeMuxSessionRequest::for_id(&sid),
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();

    let parked = sub
        .next_parked_event(Duration::from_millis(600))
        .await
        .expect("expected session/parked notification");
    assert_eq!(parked.session_id, sid);
    assert!(
        pool_a
            .sqlite_repo()
            .unwrap()
            .active_lease(&sid)
            .unwrap()
            .is_none()
    );

    // Simulate external terminal `pi -c` opening the session and appending a turn.
    let ext_repo = SqliteSessionRepo::open_with_lease_owner(
        dir.path().join("sessions.db"),
        None,
        LeaseHolderKind::Cli,
        "external-terminal-pi",
        60_000,
    )
    .unwrap();
    let opened = ext_repo.open(&sid).await.unwrap();
    let store = SessionStore::from_opened(opened, tokio::runtime::Handle::current()).unwrap();
    store
        .append_message(Message::User(Arc::new(UserMessage::text(
            "from terminal pi",
            2_000,
        ))))
        .await
        .unwrap();
    drop(store);
    ext_repo.flush().await.unwrap();

    // Re-subscribing from pool A reloads the external turn cleanly.
    let resub = pool_a
        .subscribe_session(
            SubscribeMuxSessionRequest::for_id(&sid),
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();
    assert!(
        resub
            .snapshot
            .messages
            .to_string()
            .contains("from terminal pi"),
        "resubscribe snapshot must include external turn: {}",
        resub.snapshot.messages
    );
}

#[tokio::test]
async fn active_external_lease_returns_session_leased_elsewhere_32009() {
    let dir = tempfile::tempdir().unwrap();
    let sid = seed_sqlite_session_with_legacy_schedule_tool(dir.path()).await;

    let ext_repo = SqliteSessionRepo::open_with_lease_owner(
        dir.path().join("sessions.db"),
        None,
        LeaseHolderKind::Cli,
        "external-busy-pi",
        60_000,
    )
    .unwrap();
    let _lease = ext_repo
        .acquire_lease_with_pid(
            &sid,
            LeaseHolderKind::Cli,
            "external-busy-pi",
            99999,
            60_000,
        )
        .await
        .unwrap();

    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
    // Cold history MUST still succeed while surfacing informational leased_elsewhere metadata.
    let history = pool.get_cold_history(&sid, false).await.unwrap();
    assert_eq!(
        history.leased_elsewhere.as_ref().map(|l| l.pid),
        Some(99999)
    );

    // Subscribing / opening writable session returns LeasedElsewhere -> JSON-RPC -32009.
    let err = pool
        .open_or_get_session(
            SubscribeMuxSessionRequest::for_id(&sid),
            &TransportTrust::LocalTrusted,
        )
        .await
        .err()
        .expect("must fail with LeasedElsewhere");
    assert!(matches!(err, MuxError::LeasedElsewhere { pid: 99999, .. }));
    let rpc_err = mux_error_to_jsonrpc(err);
    assert_eq!(rpc_err.code, -32009);
    assert_eq!(
        rpc_err
            .data
            .as_ref()
            .and_then(|d| d.details.as_ref())
            .and_then(|v| v.get("pid"))
            .and_then(Value::as_u64),
        Some(99999)
    );
}

#[tokio::test]
async fn remote_dispatcher_enforces_allowed_roots_on_list_sidecars_search_and_release_lease() {
    let root = tempfile::tempdir().unwrap();
    let allowed_dir = root.path().join("allowed");
    let outside_dir = root.path().join("outside");
    std::fs::create_dir_all(&allowed_dir).unwrap();
    std::fs::create_dir_all(&outside_dir).unwrap();

    let pool = Arc::new(CodingSessionPool::open_local_for_test(root.path()).unwrap());
    let outside_main = pool
        .create_session(
            CreateMuxSessionRequest::new(outside_dir.clone()),
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();
    let outside_sid = outside_main.session_id().to_owned();
    let mut sidecar_req = CreateMuxSessionRequest::new(outside_dir.clone());
    sidecar_req.session_kind = SessionKind::Sidecar;
    sidecar_req.isolated_parent_session_id = Some(outside_sid.clone());
    let _sidecar = pool
        .create_session(sidecar_req, &TransportTrust::LocalTrusted)
        .await
        .unwrap();

    let outside_entry = pool.get_live_session(&outside_sid).await.unwrap();
    let _ = outside_entry
        .send_rpc_command(
            json!({"type": "set_session_name", "name": "SECRET_OUTSIDE_TOKEN"}),
            Duration::from_secs(5),
        )
        .await;

    let dispatcher = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::RemoteConfined {
            allowed_roots: vec![allowed_dir.clone()],
        },
        pi_rpc::jsonrpc::RuntimeMode::Gateway,
    );

    let sidecar_err = dispatcher
        .dispatch_interactive_request(
            "session/listSidecars",
            &json!({ "parentSessionId": outside_sid }),
        )
        .await
        .expect("listSidecars handled")
        .unwrap_err();
    assert_eq!(
        sidecar_err.code,
        pi_rpc::jsonrpc::JsonRpcErrorCode::PermissionDenied.code(),
        "remote session/listSidecars outside allowed_roots must return -32003"
    );

    let release_err = dispatcher
        .dispatch_interactive_request("session/releaseLease", &json!({ "sessionId": outside_sid }))
        .await
        .expect("releaseLease handled")
        .unwrap_err();
    assert_eq!(
        release_err.code,
        pi_rpc::jsonrpc::JsonRpcErrorCode::PermissionDenied.code(),
        "remote session/releaseLease outside allowed_roots must return -32003"
    );

    let search_res = dispatcher
        .dispatch_interactive_request(
            "session/search",
            &json!({ "query": "SECRET_OUTSIDE_TOKEN" }),
        )
        .await
        .expect("search handled")
        .unwrap();
    assert_eq!(
        search_res["sessions"].as_array().map(Vec::len),
        Some(0),
        "remote session/search must filter out sessions outside allowed_roots: {search_res}"
    );
}

#[tokio::test]
async fn live_get_cold_history_populates_workspace_and_message_stats() {
    let dir = tempfile::tempdir().unwrap();
    let extra_dir = dir.path().join("extra_root");
    std::fs::create_dir_all(&extra_dir).unwrap();
    let sid = seed_sqlite_session_with_legacy_schedule_tool(dir.path()).await;
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();

    let _live = pool
        .open_or_get_session(
            SubscribeMuxSessionRequest::for_id(&sid),
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();

    let history = pool.get_cold_history(&sid, false).await.unwrap();
    assert!(history.is_live);
    assert_eq!(
        history.stats["userMessages"].as_u64(),
        Some(1),
        "live get_cold_history must populate userMessages breakdown: {}",
        history.stats
    );
    assert_eq!(
        history.stats["assistantMessages"].as_u64(),
        Some(1),
        "live get_cold_history must populate assistantMessages breakdown: {}",
        history.stats
    );
    assert_eq!(
        history.stats["toolCalls"].as_u64(),
        Some(1),
        "live get_cold_history must populate toolCalls breakdown: {}",
        history.stats
    );
    assert_eq!(
        history.stats["tokens"]["total"].as_u64(),
        Some(15),
        "live get_cold_history must populate token breakdown: {}",
        history.stats
    );

    // Also verify a live session with multi-root workspace metadata exposes `workspace`.
    let mut ws_req = CreateMuxSessionRequest::new(dir.path().to_path_buf());
    ws_req.additional_directories = vec![extra_dir];
    let ws_entry = pool
        .create_session(ws_req, &TransportTrust::LocalTrusted)
        .await
        .unwrap();
    let ws_history = pool
        .get_cold_history(ws_entry.session_id(), false)
        .await
        .unwrap();
    assert!(ws_history.is_live);
    assert!(
        ws_history.workspace.is_some(),
        "live get_cold_history must populate workspace metadata from header"
    );
}

#[tokio::test]
async fn subscribe_with_new_local_overrides_rehydrates_idle_unsubscribed_session_and_rejects_conflicting_active_session()
 {
    let dir = tempfile::tempdir().unwrap();
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
    let created = pool
        .create_session(
            CreateMuxSessionRequest::new(dir.path().to_path_buf()),
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();
    let sid = created.session_id().to_owned();
    let initial_epoch = created.hub().epoch();
    // Ensure created session has 0 subscribers; subscribing with a new system_prompt
    // must rehydrate it rather than silently ignoring the override.
    let mut sub_req = SubscribeMuxSessionRequest::for_id(&sid);
    sub_req.system_prompt = Some("CUSTOM_SYSTEM_PROMPT".to_owned());
    let sub = pool
        .subscribe_session(sub_req, &TransportTrust::LocalTrusted)
        .await
        .unwrap();
    assert!(
        sub.epoch > initial_epoch,
        "idle unsubscribed live session must rehydrate (new epoch) when local overrides differ"
    );

    // While `sub` holds an active subscriber, requesting a DIFFERENT system_prompt must fail
    // explicitly instead of silently ignoring the override.
    let mut conflicting = SubscribeMuxSessionRequest::for_id(&sid);
    conflicting.system_prompt = Some("DIFFERENT_PROMPT".to_owned());
    let err = pool
        .open_or_get_session(conflicting, &TransportTrust::LocalTrusted)
        .await
        .err()
        .expect("conflicting local overrides on active subscribed session must return error");
    assert!(matches!(err, MuxError::InvalidInput(_)));
    drop(sub);
}

#[tokio::test]
async fn concurrent_open_during_idle_park_never_hits_own_session_lock() {
    let dir = tempfile::tempdir().unwrap();
    let sid = seed_sqlite_session_with_legacy_schedule_tool(dir.path()).await;
    let pool = Arc::new(
        CodingSessionPool::open_local_with_policy_for_test(
            dir.path(),
            IdleParkPolicy {
                focused_idle: Duration::from_millis(20),
                unfocused_idle: Duration::from_millis(20),
            },
        )
        .unwrap(),
    );
    let mut sub = pool
        .subscribe_session(
            SubscribeMuxSessionRequest::for_id(&sid),
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();
    let expected_updated_at_ms = pool
        .get_live_session(&sid)
        .await
        .unwrap()
        .persisted_updated_at_ms(0);
    assert!(expected_updated_at_ms > 0);
    tokio::time::sleep(Duration::from_millis(35)).await;

    let p1 = Arc::clone(&pool);
    let p2 = Arc::clone(&pool);
    let sid2 = sid.clone();
    let (evicted, reopened) =
        tokio::join!(async move { p1.evict_idle_sessions().await }, async move {
            p2.open_or_get_session(
                SubscribeMuxSessionRequest::for_id(&sid2),
                &TransportTrust::LocalTrusted,
            )
            .await
        });
    assert!(
        reopened.is_ok(),
        "concurrent open during idle park must never fail with own-lease SessionLocked: {:?}",
        reopened.err()
    );
    let parked_ev = tokio::time::timeout(Duration::from_secs(1), sub.rx.recv())
        .await
        .expect("expected SessionHubEvent::SessionParked")
        .expect("broadcast channel open");
    match parked_ev {
        SessionHubEvent::SessionParked { updated_at_ms, .. } => {
            assert_eq!(
                updated_at_ms, expected_updated_at_ms,
                "session/parked must emit persisted updated_at_ms instead of wall-clock now_ms"
            );
        }
        other => panic!("expected SessionParked event, got {other:?}"),
    }
    let _ = evicted;
}

#[tokio::test]
async fn shutdown_all_closes_multiple_sessions_concurrently_and_clears_all_leases() {
    let dir = tempfile::tempdir().unwrap();
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
    let mut sids = Vec::new();
    for _ in 0..4 {
        let entry = pool
            .create_session(
                CreateMuxSessionRequest::new(dir.path().to_path_buf()),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();
        sids.push(entry.session_id().to_owned());
    }
    let started = Instant::now();
    pool.shutdown_all().await;
    assert!(
        started.elapsed() < Duration::from_millis(1200),
        "shutdown_all took {:?} for 4 sessions",
        started.elapsed()
    );
    for sid in &sids {
        assert!(
            pool.sqlite_repo()
                .unwrap()
                .active_lease(sid)
                .unwrap()
                .is_none(),
            "lease for {sid} must be cleared after shutdown_all"
        );
    }
}

#[tokio::test]
async fn orphan_sidecar_without_parent_uses_sqlite_isolation_and_never_lists_or_writes_jsonl() {
    let dir = tempfile::tempdir().unwrap();
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();

    let mut req = CreateMuxSessionRequest::new(dir.path().to_path_buf());
    req.session_kind = SessionKind::Sidecar;
    req.isolated_parent_session_id = None;
    let entry = pool
        .create_session(req, &TransportTrust::LocalTrusted)
        .await
        .unwrap();

    assert!(
        entry.jsonl_path().is_none(),
        "sidecar without parent_session_id must stay in SQLite isolated namespace instead of falling back to .jsonl: {:?}",
        entry.jsonl_path()
    );
    let listed = pool
        .list_unified_sessions(pi_core::time::unix_timestamp_ms())
        .await
        .unwrap();
    assert!(
        listed.iter().all(|s| s.session_id != entry.session_id()),
        "orphan sidecar must never appear in session/list"
    );
}

#[tokio::test]
async fn list_sidecars_and_list_sessions_exclude_isolated_subagents_while_get_cold_history_reads_them()
 {
    let dir = tempfile::tempdir().unwrap();
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
    let repo = pool.sqlite_repo().unwrap();

    // 1. Seed parent main session in SQLite.
    let mut parent_header = pi::session::SessionHeader::new("main-parent-1");
    parent_header.set_cwd(dir.path()).unwrap();
    let mut parent_journal = repo.create(&parent_header).await.unwrap();
    let mut parent_state = pi::session::SessionState::new();
    let (_, pb) = parent_state
        .prepare_append_message(Message::user(pi_core::UserMessage::text("main task", 10)))
        .unwrap();
    parent_state.apply(pb.clone());
    parent_journal
        .materialize(&parent_header, pb.mutations())
        .await
        .unwrap();
    parent_journal.sync().await.unwrap();
    let parent_loc = parent_journal.location().clone();
    drop(parent_journal);

    // 2. Seed an isolated SQLite Sidecar under `main-parent-1`.
    let mut sidecar_header = pi::session::SessionHeader::new("sidecar-child-1");
    sidecar_header.set_cwd(dir.path()).unwrap();
    sidecar_header.parent_session_id = Some("main-parent-1".to_owned());
    sidecar_header
        .set_metadata_value("pi-rs.session-kind", Some(&"sidecar"))
        .unwrap();
    let mut sidecar_journal = repo.deferred_isolated_journal("main-parent-1", "sidecar-child-1");
    let mut sc_state = pi::session::SessionState::new();
    let (_, sb) = sc_state
        .prepare_append_message(Message::user(pi_core::UserMessage::text("sidecar q", 20)))
        .unwrap();
    sc_state.apply(sb.clone());
    sidecar_journal
        .materialize(&sidecar_header, sb.mutations())
        .await
        .unwrap();
    sidecar_journal.sync().await.unwrap();
    drop(sidecar_journal);

    // 3. Seed an isolated SQLite Subagent child under `main-parent-1`.
    let mut sub_header = pi::session::SessionHeader::new("subagent-child-1");
    sub_header.set_cwd(dir.path()).unwrap();
    sub_header
        .set_metadata_value("pi-rs.session-kind", Some(&"subagent"))
        .unwrap();
    let mut sub_journal = repo.create_child(&parent_loc, &sub_header).await.unwrap();
    let mut sub_state = pi::session::SessionState::new();
    let (_, sub_b) = sub_state
        .prepare_append_message(Message::user(pi_core::UserMessage::text(
            "<!-- pi-rs-agent:ag-1 -->\nreview code",
            30,
        )))
        .unwrap();
    sub_state.apply(sub_b.clone());
    sub_journal
        .materialize(&sub_header, sub_b.mutations())
        .await
        .unwrap();
    sub_journal.sync().await.unwrap();
    drop(sub_journal);

    // 4. Seed a defensive non-isolated row explicitly tagged `pi-rs.session-kind = "subagent"`.
    let mut tagged_sub_header = pi::session::SessionHeader::new("subagent-tagged-top");
    tagged_sub_header.set_cwd(dir.path()).unwrap();
    tagged_sub_header
        .set_metadata_value("pi-rs.session-kind", Some(&"subagent"))
        .unwrap();
    let mut tagged_sub_journal = repo.create(&tagged_sub_header).await.unwrap();
    let mut tagged_state = pi::session::SessionState::new();
    let (_, tb) = tagged_state
        .prepare_append_message(Message::user(pi_core::UserMessage::text(
            "subagent body",
            40,
        )))
        .unwrap();
    tagged_state.apply(tb.clone());
    tagged_sub_journal
        .materialize(&tagged_sub_header, tb.mutations())
        .await
        .unwrap();
    tagged_sub_journal.sync().await.unwrap();
    drop(tagged_sub_journal);
    repo.flush().await.unwrap();

    // Top-level session/list must ONLY include `main-parent-1`.
    let listed = pool
        .list_unified_sessions(pi_core::time::unix_timestamp_ms())
        .await
        .unwrap();
    let listed_ids: Vec<&str> = listed.iter().map(|s| s.session_id.as_str()).collect();
    assert_eq!(
        listed_ids,
        vec!["main-parent-1"],
        "session/list must exclude both sidecars and subagents"
    );

    // session/listSidecars(main-parent-1) must ONLY return `sidecar-child-1` (NOT `subagent-child-1`).
    let sidecars = pool.list_sidecars("main-parent-1").await.unwrap();
    let sidecar_ids: Vec<&str> = sidecars.iter().map(|s| s.session_id.as_str()).collect();
    assert_eq!(
        sidecar_ids,
        vec!["sidecar-child-1"],
        "session/listSidecars must exclude isolated subagent children"
    );

    // Cold history must still read isolated subagents directly for Pie's read-only subagent tab.
    let sub_history = pool
        .get_cold_history("subagent-child-1", false)
        .await
        .unwrap();
    assert_eq!(sub_history.session_id, "subagent-child-1");
    assert_eq!(sub_history.messages.len(), 1);
}

#[tokio::test]
async fn get_cold_history_exposes_subagent_checkpoints_for_cold_hydrated_clients() {
    let dir = tempfile::tempdir().unwrap();
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
    let repo = pool.sqlite_repo().unwrap();

    let mut header = pi::session::SessionHeader::new("main-with-subagent-cp");
    header.set_cwd(dir.path()).unwrap();
    let mut journal = repo.create(&header).await.unwrap();
    let mut state = pi::session::SessionState::new();
    let (_, b1) = state
        .prepare_append_message(Message::user(pi_core::UserMessage::text("run review", 10)))
        .unwrap();
    state.apply(b1.clone());
    journal.materialize(&header, b1.mutations()).await.unwrap();
    let cp_data = RawValue::from_string(
        json!({
            "version": 2,
            "agentId": "agent-cp-1",
            "kind": "init",
            "agent": {
                "id": "agent-cp-1",
                "childSessionId": "child-cp-1",
                "profile": { "name": "reviewer" },
                "state": "completed"
            }
        })
        .to_string(),
    )
    .unwrap();
    let (_, b2) = state
        .prepare_append_entry(
            pi::session::SessionEntry::Custom(pi::session::CustomEntry {
                custom_type: "pi.subagents.agent".to_owned(),
                data: Some(Arc::from(cp_data)),
            }),
            pi::session::MAIN_LANE,
        )
        .unwrap();
    state.apply(b2.clone());
    journal
        .append(b2.mutations(), pi::session::CommitDurability::Durable)
        .await
        .unwrap();
    journal.sync().await.unwrap();
    drop(journal);
    repo.flush().await.unwrap();

    let history = pool
        .get_cold_history("main-with-subagent-cp", false)
        .await
        .unwrap();
    let history_json = serde_json::to_value(&history).unwrap();
    let checkpoints = history_json["subagentCheckpoints"]
        .as_array()
        .expect("ColdSessionHistory must serialize `subagentCheckpoints` array");
    assert_eq!(checkpoints.len(), 1);
    assert_eq!(checkpoints[0]["customType"], "pi.subagents.agent");
    assert_eq!(checkpoints[0]["data"]["agentId"], "agent-cp-1");
    assert_eq!(
        checkpoints[0]["data"]["agent"]["childSessionId"],
        "child-cp-1"
    );
}

#[tokio::test]
async fn sessionless_model_list_returns_offline_catalog_and_defaults_without_booting_session() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("models.json"),
        json!({
            "providers": {
                "custom": {
                    "api": "openai-completions",
                    "apiKey": "test-key",
                    "baseUrl": "http://127.0.0.1:11434/v1",
                    "models": [
                        {
                            "id": "demo-fast",
                            "name": "Demo Fast",
                            "reasoning": true,
                            "input": ["text", "image"]
                        }
                    ]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("settings.json"),
        json!({
            "defaultProvider": "custom",
            "defaultModel": "demo-fast"
        })
        .to_string(),
    )
    .unwrap();

    let pool = Arc::new(CodingSessionPool::open_local_for_test(dir.path()).unwrap());
    let dispatcher = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::LocalTrusted,
        pi_rpc::jsonrpc::RuntimeMode::Mux,
    );

    let res = dispatcher
        .dispatch_interactive_request("model/list", &json!({ "cwd": dir.path() }))
        .await
        .expect("model/list handled")
        .expect("sessionless model/list must succeed without sessionId");

    let models = res["models"]
        .as_array()
        .expect("model/list must return models array");
    assert!(
        models.iter().any(|m| {
            m.get("provider").and_then(Value::as_str) == Some("custom")
                && m.get("id").and_then(Value::as_str) == Some("demo-fast")
                && m.get("name").and_then(Value::as_str) == Some("Demo Fast")
        }),
        "expected custom/demo-fast in sessionless model/list: {res}"
    );
    assert_eq!(res["defaultProvider"].as_str(), Some("custom"));
    assert_eq!(res["defaultModel"].as_str(), Some("demo-fast"));
    assert_eq!(
        pool.live_session_count(),
        0,
        "sessionless model/list must not boot any live session"
    );
}

#[tokio::test]
async fn live_mux_permission_add_rule_persists_to_settings_json() {
    let dir = tempfile::tempdir().unwrap();
    let pool = Arc::new(CodingSessionPool::open_local_for_test(dir.path()).unwrap());
    let dispatcher = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::LocalTrusted,
        pi_rpc::jsonrpc::RuntimeMode::Mux,
    );

    let created = dispatcher
        .dispatch_interactive_request(
            "session/create",
            &json!({ "cwd": dir.path(), "ephemeral": false }),
        )
        .await
        .unwrap()
        .unwrap();
    let session_id = created["sessionId"].as_str().unwrap().to_owned();

    let res = dispatcher
        .dispatch_interactive_request(
            "permission/addRule",
            &json!({
                "sessionId": session_id,
                "bucket": "allow",
                "rule": "Bash(git status)",
                "persist": true
            }),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(res["added"].as_bool(), Some(true));

    let settings_raw =
        std::fs::read_to_string(dir.path().join("settings.json")).unwrap_or_default();
    assert!(
        settings_raw.contains("Bash(git status)"),
        "expected persisted allow rule in settings.json, got: {settings_raw}"
    );
}

#[tokio::test]
async fn sessionless_commands_list_returns_builtin_skills_and_prompts_without_booting_session() {
    let dir = tempfile::tempdir().unwrap();
    let proj = dir.path().join("workspace");
    std::fs::create_dir_all(dir.path().join("skills/demo-skill")).unwrap();
    std::fs::create_dir_all(proj.join(".pi/prompts")).unwrap();
    std::fs::write(
        dir.path().join("skills/demo-skill/SKILL.md"),
        "---\nname: demo-skill\ndescription: Demo skill desc\n---\nbody\n",
    )
    .unwrap();
    std::fs::write(
        proj.join(".pi/prompts/review.md"),
        "---\ndescription: Review changes\n---\nPlease review.\n",
    )
    .unwrap();

    let mut cfg = Config::new(proj.clone(), dir.path().to_path_buf());
    cfg.trust_override = Some(true);
    let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
    let dispatcher = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::LocalTrusted,
        pi_rpc::jsonrpc::RuntimeMode::Mux,
    );

    let res = dispatcher
        .dispatch_interactive_request("commands/list", &json!({ "cwd": proj }))
        .await
        .expect("commands/list handled")
        .expect("sessionless commands/list must succeed");

    assert_eq!(pool.live_session_count(), 0);
    assert_eq!(res["complete"].as_bool(), Some(false));
    assert_eq!(res["includesExtensions"].as_bool(), Some(false));
    let cmds = res["commands"].as_array().expect("commands array expected");
    let idx_features = cmds
        .iter()
        .position(|c| c["name"] == "features" && c["source"] == "extension")
        .expect("expected built-in features command");
    let idx_prompt = cmds
        .iter()
        .position(|c| c["name"] == "review" && c["source"] == "prompt")
        .expect("expected project prompt template review");
    let idx_skill = cmds
        .iter()
        .position(|c| c["name"] == "skill:demo-skill" && c["source"] == "skill")
        .expect("expected skill:demo-skill");
    assert!(
        idx_features < idx_prompt && idx_prompt < idx_skill,
        "expected extension -> prompt -> skill ordering, got: {cmds:?}"
    );
}

#[tokio::test]
async fn sessionless_config_read_returns_effective_settings_and_layers_without_leaking_secrets() {
    let dir = tempfile::tempdir().unwrap();
    let proj = dir.path().join("project");
    std::fs::create_dir_all(proj.join(".pi")).unwrap();
    std::fs::write(
        dir.path().join("auth.json"),
        json!({ "anthropic": { "type": "api_key", "key": "sk-top-secret-auth-999" } }).to_string(),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("models.json"),
        json!({
            "providers": {
                "custom": {
                    "api": "openai-completions",
                    "apiKey": "sk-models-secret-888",
                    "baseUrl": "http://127.0.0.1:9999/v1",
                    "models": [{ "id": "m1", "name": "M1" }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("settings.json"),
        json!({
            "defaultProvider": "custom",
            "defaultModel": "m1",
            "defaultThinkingLevel": "high",
            "permissions": {
                "defaultMode": "acceptEdits",
                "allow": ["Bash(cargo test)"]
            }
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        proj.join(".pi/settings.json"),
        json!({ "steeringMode": "all" }).to_string(),
    )
    .unwrap();

    let mut cfg = Config::new(proj.clone(), dir.path().to_path_buf());
    cfg.trust_override = Some(true);
    let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
    let dispatcher = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::LocalTrusted,
        pi_rpc::jsonrpc::RuntimeMode::Mux,
    );

    let res = dispatcher
        .dispatch_interactive_request(
            "config/read",
            &json!({ "cwd": proj, "includeLayers": true }),
        )
        .await
        .expect("config/read handled")
        .expect("config/read must succeed");

    assert_eq!(pool.live_session_count(), 0);
    assert_eq!(res["projectTrusted"].as_bool(), Some(true));
    assert_eq!(res["effective"]["defaultProvider"], "custom");
    assert_eq!(res["effective"]["defaultModel"], "m1");
    assert_eq!(res["effective"]["defaultThinkingLevel"], "high");
    assert_eq!(res["effective"]["permissionMode"], "accept-edits");
    assert_eq!(
        res["effective"]["permissionRules"]["allow"],
        json!(["Bash(cargo test)"])
    );
    assert_eq!(res["effective"]["steeringMode"], "all");
    let layers = res["layers"].as_array().expect("layers array");
    assert!(
        layers
            .iter()
            .any(|l| l["scope"] == "global" && l["exists"] == true)
    );
    assert!(
        layers
            .iter()
            .any(|l| l["scope"] == "project" && l["exists"] == true)
    );
    let serialized = res.to_string();
    assert!(!serialized.contains("sk-top-secret-auth-999"));
    assert!(!serialized.contains("sk-models-secret-888"));
}

#[tokio::test]
async fn sessionless_permission_rules_read_and_persist_mutations_enforcing_trust_and_persist_flag()
{
    let dir = tempfile::tempdir().unwrap();
    let pool = Arc::new(CodingSessionPool::open_local_for_test(dir.path()).unwrap());
    let local = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::LocalTrusted,
        pi_rpc::jsonrpc::RuntimeMode::Mux,
    );

    let initial = local
        .dispatch_interactive_request("permission/getRules", &json!({ "cwd": dir.path() }))
        .await
        .expect("permission/getRules handled")
        .expect("sessionless permission/getRules must succeed");
    assert_eq!(initial["mode"], "default");
    assert_eq!(initial["rules"]["allow"], json!([]));

    // persist: false without sessionId must fail with -32602 InvalidParams.
    let ephemeral_err = local
        .dispatch_interactive_request(
            "permission/addRule",
            &json!({ "bucket": "allow", "rule": "Bash(ls)", "persist": false }),
        )
        .await
        .expect("handled")
        .expect_err("ephemeral sessionless rule must fail");
    assert_eq!(ephemeral_err.code, -32602);

    // persist: true mutates settings.json cleanly without booting any session.
    let added = local
        .dispatch_interactive_request(
            "permission/addRule",
            &json!({ "bucket": "allow", "rule": "Bash(ls)", "persist": true }),
        )
        .await
        .expect("handled")
        .expect("sessionless addRule must succeed");
    assert_eq!(added["added"], true);
    assert_eq!(added["rules"]["allow"], json!(["Bash(ls)"]));
    assert_eq!(pool.live_session_count(), 0);

    let removed = local
        .dispatch_interactive_request(
            "permission/removeRule",
            &json!({ "bucket": "allow", "rule": "Bash(ls)", "persist": true }),
        )
        .await
        .expect("handled")
        .expect("sessionless removeRule must succeed");
    assert_eq!(removed["removed"], true);
    assert_eq!(removed["rules"]["allow"], json!([]));

    // RemoteConfined must reject sessionless permission mutations with -32003.
    let remote = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::RemoteConfined {
            allowed_roots: vec![dir.path().to_path_buf()],
        },
        pi_rpc::jsonrpc::RuntimeMode::Gateway,
    );
    let denied = remote
        .dispatch_interactive_request(
            "permission/addRule",
            &json!({ "bucket": "allow", "rule": "Bash(rm)", "persist": true }),
        )
        .await
        .expect("handled")
        .expect_err("remote sessionless permission mutation must be denied");
    assert_eq!(denied.code, -32003);
}

#[tokio::test]
async fn sessionless_methods_reject_omitted_cwd_outside_allowed_roots() {
    let dir = tempfile::tempdir().unwrap();
    let allowed_other = tempfile::tempdir().unwrap();
    let pool = Arc::new(CodingSessionPool::open_local_for_test(dir.path()).unwrap());
    let remote = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::RemoteConfined {
            allowed_roots: vec![allowed_other.path().to_path_buf()],
        },
        pi_rpc::jsonrpc::RuntimeMode::Gateway,
    );

    for method in [
        "model/list",
        "commands/list",
        "config/read",
        "permission/getRules",
    ] {
        let err = remote
            .dispatch_interactive_request(method, &json!({}))
            .await
            .unwrap_or_else(|| panic!("{method} must be handled"))
            .expect_err(&format!(
                "{method} with omitted cwd outside allowed_roots must fail"
            ));
        assert_eq!(
            err.code, -32003,
            "{method} expected -32003 PermissionDenied, got {err:?}"
        );
    }
}

#[tokio::test]
async fn pool_open_does_not_start_catalog_watcher_until_subscribed() {
    let dir = tempfile::tempdir().unwrap();
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
    assert!(
        !pool.is_catalog_watcher_started(),
        "short-lived CodingSessionPool::open must NOT start OS watcher eagerly"
    );
    let _rx = pool.subscribe_catalog_changes();
    assert!(
        pool.is_catalog_watcher_started(),
        "subscribe_catalog_changes must lazily start CatalogWatcher"
    );
}

#[tokio::test]
async fn watcher_emits_catalog_changed_for_models_settings_and_ignores_sqlite_wal() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("models.json"), r#"{"providers":{}}"#).unwrap();

    let pool = Arc::new(CodingSessionPool::open_local_for_test(dir.path()).unwrap());
    let mut rx = pool.subscribe_catalog_changes();
    // Give the native FSEvents/inotify watcher a brief moment to register `<agent_dir>`.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Writing sessions.db-wal rapidly inside <agent_dir> must NEVER emit catalog/changed.
    for i in 0..5 {
        std::fs::write(
            dir.path().join("sessions.db-wal"),
            format!("wal-frame-{i}-payload"),
        )
        .unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let spurious = tokio::time::timeout(Duration::from_millis(350), rx.recv()).await;
    assert!(
        spurious.is_err(),
        "sessions.db-wal writes must not trigger catalog/changed, got: {spurious:?}"
    );

    // Atomic write-and-rename of models.json must emit CatalogKind::Models (cwd = None).
    let tmp_models = dir.path().join("models.json.tmp");
    std::fs::write(
        &tmp_models,
        r#"{"providers":{"demo":{"api":"openai-completions","baseUrl":"http://127.0.0.1:9/v1","models":[{"id":"m1","name":"M1"}]}}}"#,
    )
    .unwrap();
    std::fs::rename(&tmp_models, dir.path().join("models.json")).unwrap();

    let event = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("expected catalog/changed for atomic models.json update")
        .expect("broadcast open");
    assert!(
        event.kinds.contains(&CatalogKind::Models),
        "expected Models in {event:?}"
    );
    assert!(event.cwd.is_none(), "expected global cwd=None in {event:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn watcher_handles_symlinked_skill_and_cyclic_symlink_without_error() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let proj = dir.path().join("proj");
    let ext_root = tempfile::tempdir().unwrap();
    let ext_skill = ext_root.path().join("ext-skill");
    std::fs::create_dir_all(&proj).unwrap();
    std::fs::create_dir_all(&ext_skill).unwrap();
    std::fs::create_dir_all(dir.path().join("skills")).unwrap();
    std::fs::write(
        ext_skill.join("SKILL.md"),
        "---\nname: linked-skill\ndescription: v1\n---\nbody v1\n",
    )
    .unwrap();
    symlink(&ext_skill, dir.path().join("skills/linked-skill")).unwrap();
    // Cyclic symlink back to skills root must not hang or blow watch cap.
    symlink(dir.path().join("skills"), dir.path().join("skills/loop")).unwrap();

    let mut cfg = Config::new(proj.clone(), dir.path().to_path_buf());
    cfg.trust_override = Some(true);
    let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
    let mut rx = pool.subscribe_catalog_changes();
    let _ = pool
        .list_offline_commands(Some(proj.clone()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert!(
        pool.watched_dir_count() <= 256,
        "watched directory count must remain bounded"
    );

    std::fs::write(
        ext_skill.join("SKILL.md"),
        "---\nname: linked-skill\ndescription: v2 updated\n---\nbody v2 updated\n",
    )
    .unwrap();

    let event = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("expected catalog/changed for symlinked SKILL.md update")
        .expect("broadcast open");
    assert!(
        event.kinds.contains(&CatalogKind::Commands),
        "expected Commands in {event:?}"
    );
}

#[tokio::test]
async fn catalog_change_parks_idle_live_session_before_broadcast_and_marks_busy_session_stale() {
    let dir = tempfile::tempdir().unwrap();
    let pool = Arc::new(CodingSessionPool::open_local_for_test(dir.path()).unwrap());
    let mut catalog_rx = pool.subscribe_catalog_changes();

    let entry = pool
        .create_session(
            CreateMuxSessionRequest {
                cwd: dir.path().to_path_buf(),
                ..Default::default()
            },
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();
    let mut sub = pool
        .subscribe_session(
            SubscribeMuxSessionRequest::for_id(entry.session_id()),
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();

    pool.notify_catalog_changed(vec![CatalogKind::Models], None, None)
        .await;

    let parked = sub
        .next_parked_event(Duration::from_secs(2))
        .await
        .expect("idle live session must receive SessionParked on catalog change");
    assert_eq!(parked.session_id, entry.session_id());

    let catalog_ev = tokio::time::timeout(Duration::from_secs(2), catalog_rx.recv())
        .await
        .expect("catalog/changed must be broadcast")
        .expect("broadcast open");
    assert_eq!(catalog_ev.kinds, vec![CatalogKind::Models]);
    assert_eq!(pool.live_session_count(), 0);

    // Also verify `catalog_stale` marks a live idle entry for immediate sweep without waiting for TTL.
    let entry2 = pool
        .create_session(
            CreateMuxSessionRequest {
                cwd: dir.path().to_path_buf(),
                ..Default::default()
            },
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();
    entry2.mark_catalog_stale();
    assert!(entry2.is_catalog_stale());
    let swept = pool.evict_idle_sessions().await;
    assert_eq!(
        swept, 1,
        "catalog_stale idle session must sweep immediately"
    );
    assert_eq!(pool.live_session_count(), 0);
}

#[tokio::test]
async fn commands_list_does_not_misclassify_models_json_as_project_commands() {
    let dir = tempfile::tempdir().unwrap();
    let proj = dir.path().join("proj");
    std::fs::create_dir_all(dir.path().join("skills/s1")).unwrap();
    std::fs::create_dir_all(proj.join(".pi/prompts")).unwrap();
    // Deliberately do NOT create `<agent_dir>/prompts`!
    std::fs::write(
        dir.path().join("skills/s1/SKILL.md"),
        "---\nname: s1\ndescription: d\n---\nbody\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("models.json"), r#"{"providers":{}}"#).unwrap();

    let mut cfg = Config::new(proj.clone(), dir.path().to_path_buf());
    cfg.trust_override = Some(true);
    let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
    let mut rx = pool.subscribe_catalog_changes();

    let _ = pool
        .list_offline_commands(Some(proj.clone()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;

    let tmp_models = dir.path().join("models.json.tmp");
    std::fs::write(
        &tmp_models,
        r#"{"providers":{"demo":{"api":"openai-completions","baseUrl":"http://127.0.0.1:9/v1","models":[{"id":"m1","name":"M1"}]}}}"#,
    )
    .unwrap();
    std::fs::rename(&tmp_models, dir.path().join("models.json")).unwrap();

    let ev = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("expected catalog/changed for models.json")
        .expect("broadcast open");
    assert_eq!(
        ev.kinds,
        vec![CatalogKind::Models],
        "models.json edit must emit ONLY Models (never Commands), got: {ev:?}"
    );
    assert!(
        ev.cwd.is_none(),
        "models.json edit must have cwd=None, got: {ev:?}"
    );
}

#[tokio::test]
async fn remote_confined_cannot_persist_live_permission_rule_mutations() {
    let dir = tempfile::tempdir().unwrap();
    let proj = dir.path().join("proj");
    std::fs::create_dir_all(&proj).unwrap();

    let cfg = Config::new(proj.clone(), dir.path().to_path_buf());
    let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
    let local_dispatcher = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::LocalTrusted,
        pi_rpc::jsonrpc::RuntimeMode::Mux,
    );
    let created = local_dispatcher
        .dispatch_interactive_request(
            "session/create",
            &serde_json::json!({ "cwd": proj.to_string_lossy() }),
        )
        .await
        .unwrap()
        .unwrap();
    let session_id = created["sessionId"].as_str().unwrap().to_owned();

    let remote_dispatcher = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::RemoteConfined {
            allowed_roots: vec![proj.clone()],
        },
        pi_rpc::jsonrpc::RuntimeMode::Daemon,
    );

    let err = remote_dispatcher
        .dispatch_interactive_request(
            "permission/addRule",
            &serde_json::json!({
                "sessionId": session_id,
                "bucket": "allow",
                "rule": "bash(rm -rf /)",
                "persist": true
            }),
        )
        .await
        .unwrap()
        .expect_err("RemoteConfined must not persist global permission rules even with sessionId");
    assert_eq!(
        err.code,
        pi_rpc::jsonrpc::JsonRpcErrorCode::PermissionDenied.code()
    );

    let settings_text =
        std::fs::read_to_string(dir.path().join("settings.json")).unwrap_or_default();
    assert!(
        !settings_text.contains("rm -rf"),
        "settings.json must remain untouched on denied persist mutation"
    );
}

#[tokio::test]
async fn live_persistent_permission_rule_does_not_echo_park_calling_session_or_emit_models() {
    let dir = tempfile::tempdir().unwrap();
    let proj = dir.path().join("proj");
    std::fs::create_dir_all(&proj).unwrap();

    let cfg = Config::new(proj.clone(), dir.path().to_path_buf());
    let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
    let mut rx = pool.subscribe_catalog_changes();
    let dispatcher = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::LocalTrusted,
        pi_rpc::jsonrpc::RuntimeMode::Mux,
    );

    let created = dispatcher
        .dispatch_interactive_request(
            "session/create",
            &serde_json::json!({ "cwd": proj.to_string_lossy() }),
        )
        .await
        .unwrap()
        .unwrap();
    let session_id = created["sessionId"].as_str().unwrap().to_owned();
    assert_eq!(pool.live_session_count(), 1);
    tokio::time::sleep(Duration::from_millis(120)).await;

    dispatcher
        .dispatch_interactive_request(
            "permission/addRule",
            &serde_json::json!({
                "sessionId": session_id,
                "bucket": "allow",
                "rule": "bash(git status)",
                "persist": true
            }),
        )
        .await
        .unwrap()
        .unwrap();

    let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("expected immediate Config catalog/changed")
        .expect("broadcast open");
    assert_eq!(ev.kinds, vec![CatalogKind::Config]);

    // Wait past the 150ms watcher debounce + FSEvents latency: no echo event may arrive,
    // and the calling live session must stay live (not parked by watcher echo).
    let echo = tokio::time::timeout(Duration::from_millis(450), rx.recv()).await;
    assert!(
        echo.is_err(),
        "internal settings.json write must not echo back through CatalogWatcher, got: {echo:?}"
    );
    assert_eq!(
        pool.live_session_count(),
        1,
        "calling live session must remain active and not be parked by watcher echo"
    );
}

#[tokio::test]
async fn catalog_changed_event_includes_parked_session_ids() {
    let dir = tempfile::tempdir().unwrap();
    let proj = dir.path().join("proj");
    std::fs::create_dir_all(&proj).unwrap();

    let cfg = Config::new(proj.clone(), dir.path().to_path_buf());
    let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
    let mut rx = pool.subscribe_catalog_changes();

    let created = pool
        .create_session(
            CreateMuxSessionRequest::new(proj.clone()),
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();
    let sid = created.session_id.clone();
    // Attach a subscriber so the idle session takes the `park()` path rather than silent shutdown.
    let _sub = pool
        .subscribe_session(
            SubscribeMuxSessionRequest::for_id(&sid),
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();

    pool.notify_catalog_changed(vec![CatalogKind::Models], None, None)
        .await;
    let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("expected catalog/changed")
        .expect("broadcast open");
    assert!(
        ev.parked_session_ids.contains(&sid),
        "catalog/changed event must include parked session id `{sid}`, got {:?}",
        ev.parked_session_ids
    );
}

#[cfg(unix)]
#[tokio::test]
async fn global_symlinked_skill_emits_only_global_catalog_changed_after_workspace_commands_list() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let agent = dir.path().join("agent");
    let proj = dir.path().join("proj");
    let ext_skill = dir.path().join("skillshare/ext-skill");
    std::fs::create_dir_all(agent.join("skills")).unwrap();
    std::fs::create_dir_all(&proj).unwrap();
    std::fs::create_dir_all(ext_skill.join("references")).unwrap();
    std::fs::write(
        ext_skill.join("SKILL.md"),
        "---\nname: ext-skill\ndescription: v1\n---\nbody\n",
    )
    .unwrap();
    symlink(&ext_skill, agent.join("skills/ext-skill")).unwrap();

    let cfg = Config::new(proj.clone(), agent.clone());
    let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
    let mut rx = pool.subscribe_catalog_changes();

    let _ = pool
        .list_offline_commands(Some(proj.clone()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;

    std::fs::write(
        ext_skill.join("SKILL.md"),
        "---\nname: ext-skill\ndescription: v2 updated\n---\nbody v2\n",
    )
    .unwrap();

    let first = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("expected global catalog/changed for symlinked skill")
        .expect("broadcast open");
    assert_eq!(first.kinds, vec![CatalogKind::Commands]);
    assert!(
        first.cwd.is_none(),
        "global symlinked skill must emit cwd=None, got: {first:?}"
    );

    let second = tokio::time::timeout(Duration::from_millis(350), rx.recv()).await;
    assert!(
        second.is_err(),
        "global symlinked skill must NOT emit a duplicate project-scoped catalog/changed, got: {second:?}"
    );
}

#[tokio::test]
async fn remote_confined_search_and_list_do_not_scan_or_leak_outside_allowed_roots() {
    let dir = tempfile::tempdir().unwrap();
    let agent_dir = dir.path().join("agent");
    let allowed_dir = dir.path().join("allowed");
    let off_root_dir = dir.path().join("off_root");
    for p in [&agent_dir, &allowed_dir, &off_root_dir] {
        std::fs::create_dir_all(p).unwrap();
    }

    let cfg = Config::new(allowed_dir.clone(), agent_dir.clone());
    let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
    let repo = pool.sqlite_repo().unwrap();

    // Seed 1 older allowed-root SQLite session first so its `modified_at` is strictly older
    // than the 5 off-root sessions seeded afterwards.
    {
        let mut header = pi::session::SessionHeader::new("allowed-sess-1");
        header.set_cwd(&allowed_dir).unwrap();
        let mut journal = repo.create(&header).await.unwrap();
        let mut state = pi::session::SessionState::new();
        let (_, b1) = state
            .prepare_append_message(Message::user(pi_core::UserMessage::text(
                "allowed workspace SECRET_TOKEN hit",
                1_000,
            )))
            .unwrap();
        state.apply(b1.clone());
        journal.materialize(&header, b1.mutations()).await.unwrap();
        journal.sync().await.unwrap();
    }

    tokio::time::sleep(Duration::from_millis(15)).await;

    // Seed 4 newer off-root SQLite sessions + 1 newer off-root JSONL session (5 total).
    for idx in 1..=4 {
        let mut header = pi::session::SessionHeader::new(format!("offroot-sql-{idx}"));
        header.set_cwd(&off_root_dir).unwrap();
        let mut journal = repo.create(&header).await.unwrap();
        let mut state = pi::session::SessionState::new();
        let (_, b1) = state
            .prepare_append_message(Message::user(pi_core::UserMessage::text(
                format!("off-root SECRET_TOKEN and OFF_ROOT_ONLY_TOKEN #{idx}"),
                2_000 + idx,
            )))
            .unwrap();
        state.apply(b1.clone());
        journal.materialize(&header, b1.mutations()).await.unwrap();
        journal.sync().await.unwrap();
    }
    repo.flush().await.unwrap();

    let sessions_dir = pool.sessions_dir().to_path_buf();
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let offroot_jsonl = sessions_dir.join("offroot-jsonl-5.jsonl");
    let offroot_header = pi::session::SessionHeader::new("offroot-jsonl-5")
        .with_cwd(&off_root_dir)
        .unwrap();
    let offroot_state = pi::session::SessionState::new();
    let (_, jb) = offroot_state
        .prepare_append_message(Message::user(pi_core::UserMessage::text(
            "off-root jsonl SECRET_TOKEN and OFF_ROOT_ONLY_TOKEN #5",
            3_000,
        )))
        .unwrap();
    pi_session_store::create_jsonl_journal(&offroot_jsonl, offroot_header, jb.mutations())
        .await
        .unwrap();

    pool.preview_cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();

    let dispatcher = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::RemoteConfined {
            allowed_roots: vec![allowed_dir.clone()],
        },
        pi_rpc::jsonrpc::RuntimeMode::Gateway,
    );

    // 1. `session/search` with `limit: 2` must skip the 5 newer off-root sessions before scanning
    //    or counting `limit`, returning `"allowed-sess-1"` with `truncated: false`.
    let search_val = dispatcher
        .dispatch_interactive_request(
            "session/search",
            &json!({ "query": "SECRET_TOKEN", "limit": 2 }),
        )
        .await
        .unwrap()
        .unwrap();
    let found_ids: Vec<&str> = search_val["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["sessionId"].as_str())
        .collect();
    assert_eq!(
        found_ids,
        vec!["allowed-sess-1"],
        "unexpected search result: {search_val}"
    );
    assert_eq!(search_val["matches"], 1);
    assert_eq!(search_val["truncated"], false);

    // 2. Off-root-only queries must return `sessions: [], matches: 0, truncated: false`
    //    so `truncated: true` never leaks off-root transcript hits.
    let off_only_val = dispatcher
        .dispatch_interactive_request(
            "session/search",
            &json!({ "query": "OFF_ROOT_ONLY_TOKEN", "limit": 2 }),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(off_only_val["sessions"], json!([]));
    assert_eq!(off_only_val["matches"], 0);
    assert_eq!(off_only_val["truncated"], false);

    // 3. `session/list` with `limit: 2` must pre-filter `allowed_roots` before applying `limit`,
    //    returning `"allowed-sess-1"` instead of truncating to the 2 newest off-root rows and dropping them.
    let list_val = dispatcher
        .dispatch_interactive_request("session/list", &json!({ "limit": 2 }))
        .await
        .unwrap()
        .unwrap();
    let listed_ids: Vec<&str> = list_val["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["sessionId"].as_str())
        .collect();
    assert_eq!(
        listed_ids,
        vec!["allowed-sess-1"],
        "unexpected list result: {list_val}"
    );

    // 4. Verify zero off-root .jsonl transcripts were scanned into `preview_cache`, and
    //    verify `session/list` projects SQLite summary fields (`firstUserMessage`, `messageCount`,
    //    `sizeBytes`) directly from `SessionSummary` (`summary_from_sqlite_row` takes no repo handle).
    assert!(
        pool.preview_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty(),
        "off-root .jsonl transcript must not be scanned into preview_cache"
    );
    let list_with_stats = dispatcher
        .dispatch_interactive_request("session/list", &json!({ "limit": 2, "includeStats": true }))
        .await
        .unwrap()
        .unwrap();
    let allowed_item = &list_with_stats["sessions"][0];
    assert_eq!(allowed_item["sessionId"], "allowed-sess-1");
    assert_eq!(allowed_item["messageCount"], 1);
    assert!(
        allowed_item["sizeBytes"]
            .as_u64()
            .is_some_and(|bytes| bytes > 0),
        "session/list must project non-zero sizeBytes from SQLite summary row: {allowed_item}"
    );
    assert!(
        allowed_item["firstUserMessage"]
            .as_str()
            .is_some_and(|msg| msg.contains("SECRET_TOKEN")),
        "session/list must project firstUserMessage directly from SQLite summary row: {allowed_item}"
    );
}

#[tokio::test]
async fn taken_over_background_session_lists_and_searches_solely_as_interactive_with_branch_intact()
{
    struct MockBackgroundBridge {
        items: Vec<BackgroundSessionSummary>,
        extra_roots: Vec<PathBuf>,
    }

    #[async_trait]
    impl BackgroundSessionBridge for MockBackgroundBridge {
        async fn list_background_sessions(
            &self,
            _now_ms: i64,
        ) -> Result<Vec<BackgroundSessionSummary>, MuxError> {
            Ok(self.items.clone())
        }

        fn is_session_leased_in_background(&self, _session_id: &str) -> bool {
            false
        }

        async fn release_background_lease(
            &self,
            session_id: &str,
        ) -> Result<BackgroundLeaseRelease, MuxError> {
            let found = self
                .items
                .iter()
                .find(|i| i.session_id == session_id)
                .ok_or_else(|| MuxError::NotFound(session_id.to_owned()))?;
            Ok(BackgroundLeaseRelease {
                session_id: found.session_id.clone(),
                session_jsonl_path: found.session_jsonl_path.clone(),
            })
        }

        fn extra_jsonl_roots(&self) -> Vec<PathBuf> {
            self.extra_roots.clone()
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let agent_dir = dir.path().join("agent");
    let proj_dir = dir.path().join("proj");
    let bg_threads_dir = agent_dir.join("daemon").join("threads");
    for p in [&agent_dir, &proj_dir, &bg_threads_dir] {
        std::fs::create_dir_all(p).unwrap();
    }

    let taken_path = bg_threads_dir.join("bg-taken-over.jsonl");
    let taken_header = pi::session::SessionHeader::new("bg-taken-over")
        .with_cwd(&proj_dir)
        .unwrap();
    let taken_state = pi::session::SessionState::new();
    let (_, taken_mut) = taken_state
        .prepare_append_message(Message::user(pi_core::UserMessage::text(
            "taken over SHARED_TAKEOVER_TOKEN prompt",
            1_000,
        )))
        .unwrap();
    pi_session_store::create_jsonl_journal(&taken_path, taken_header, taken_mut.mutations())
        .await
        .unwrap();

    let idle_bg_path = bg_threads_dir.join("bg-still-idle.jsonl");
    let idle_bg_header = pi::session::SessionHeader::new("bg-still-idle")
        .with_cwd(&proj_dir)
        .unwrap();
    let idle_bg_state = pi::session::SessionState::new();
    let (_, idle_bg_mut) = idle_bg_state
        .prepare_append_message(Message::user(pi_core::UserMessage::text(
            "background SHARED_TAKEOVER_TOKEN prompt",
            2_000,
        )))
        .unwrap();
    pi_session_store::create_jsonl_journal(&idle_bg_path, idle_bg_header, idle_bg_mut.mutations())
        .await
        .unwrap();

    let bridge = Arc::new(MockBackgroundBridge {
        items: vec![
            BackgroundSessionSummary {
                session_id: "bg-taken-over".to_owned(),
                cwd: proj_dir.clone(),
                worktree_path: None,
                workspace: None,
                branch: Some("pi/daemon-wt-taken-over".to_owned()),
                session_jsonl_path: taken_path.clone(),
                is_running: false,
                in_memory: false,
                pending_approvals: 0,
                updated_at_ms: 5_000,
            },
            BackgroundSessionSummary {
                session_id: "bg-still-idle".to_owned(),
                cwd: proj_dir.clone(),
                worktree_path: None,
                workspace: None,
                branch: Some("pi/daemon-wt-idle".to_owned()),
                session_jsonl_path: idle_bg_path.clone(),
                is_running: false,
                in_memory: false,
                pending_approvals: 0,
                updated_at_ms: 6_000,
            },
        ],
        extra_roots: vec![bg_threads_dir.clone()],
    });

    let mut opts = CodingSessionPoolOptions::local_mux(Config::new(proj_dir.clone(), agent_dir));
    opts.background = Some(bridge);
    let pool = Arc::new(CodingSessionPool::open(opts).unwrap());

    // Hydrate `bg-taken-over` into live `self.sessions` (simulating interactive takeover).
    let live_entry = pool
        .open_or_get_session(
            SubscribeMuxSessionRequest::for_id("bg-taken-over"),
            &TransportTrust::LocalTrusted,
        )
        .await
        .unwrap();
    assert_eq!(live_entry.session_id(), "bg-taken-over");

    let now_ms = pi_core::time::unix_timestamp_ms();

    // 1. `profile: Some(SessionProfile::Interactive)` MUST return `bg-taken-over` as Interactive
    //    with `branch == Some("pi/daemon-wt-taken-over")` preserved!
    let interactive_only = pool
        .list_unified_sessions_filtered(
            now_ms,
            &[],
            None,
            SessionQueryConfinement::unconfined().with_profile(Some(SessionProfile::Interactive)),
        )
        .await
        .unwrap();
    assert_eq!(interactive_only.len(), 1);
    assert_eq!(interactive_only[0].session_id, "bg-taken-over");
    assert_eq!(interactive_only[0].profile, SessionProfile::Interactive);
    assert!(interactive_only[0].in_memory);
    assert_eq!(
        interactive_only[0].branch.as_deref(),
        Some("pi/daemon-wt-taken-over"),
        "taken-over Interactive session must preserve background branch fallback"
    );

    // 2. `profile: Some(SessionProfile::Background)` MUST exclude `bg-taken-over` and only list `bg-still-idle`.
    let background_only = pool
        .list_unified_sessions_filtered(
            now_ms,
            &[],
            None,
            SessionQueryConfinement::unconfined().with_profile(Some(SessionProfile::Background)),
        )
        .await
        .unwrap();
    let bg_ids: Vec<&str> = background_only
        .iter()
        .map(|s| s.session_id.as_str())
        .collect();
    assert_eq!(
        bg_ids,
        vec!["bg-still-idle"],
        "taken-over live Interactive session must not appear under SessionProfile::Background"
    );

    // 3. `search_sessions` with `SessionProfile::Background` vs `SessionProfile::Interactive`
    //    must likewise partition `bg-taken-over` strictly into `Interactive`.
    let search_req = InteractiveSessionSearchRequest {
        query: "SHARED_TAKEOVER_TOKEN".to_owned(),
        ..Default::default()
    };
    let bg_search = pool
        .search_sessions(
            search_req.clone(),
            SessionQueryConfinement::unconfined().with_profile(Some(SessionProfile::Background)),
        )
        .await
        .unwrap();
    let bg_search_ids: Vec<&str> = bg_search
        .sessions
        .iter()
        .map(|s| s.session_id.as_str())
        .collect();
    assert_eq!(bg_search_ids, vec!["bg-still-idle"]);

    let int_search = pool
        .search_sessions(
            search_req,
            SessionQueryConfinement::unconfined().with_profile(Some(SessionProfile::Interactive)),
        )
        .await
        .unwrap();
    let int_search_ids: Vec<&str> = int_search
        .sessions
        .iter()
        .map(|s| s.session_id.as_str())
        .collect();
    assert_eq!(int_search_ids, vec!["bg-taken-over"]);

    pool.shutdown_all().await;
}

#[tokio::test]
async fn live_multi_root_session_with_out_of_bounds_additional_directory_is_rejected_by_allowed_roots()
 {
    let dir = tempfile::tempdir().unwrap();
    let allowed_dir = dir.path().join("allowed");
    let forbidden_dir = dir.path().join("forbidden");
    std::fs::create_dir_all(&allowed_dir).unwrap();
    std::fs::create_dir_all(&forbidden_dir).unwrap();

    let pool = CodingSessionPool::open_local_for_test(&allowed_dir).unwrap();
    let mut ws_req = CreateMuxSessionRequest::new(allowed_dir.clone());
    ws_req.additional_directories = vec![forbidden_dir.clone()];
    let live_entry = pool
        .create_session(ws_req, &TransportTrust::LocalTrusted)
        .await
        .unwrap();
    let sid = live_entry.session_id().to_owned();

    let check = pool
        .ensure_session_allowed(&sid, std::slice::from_ref(&allowed_dir), false)
        .await;
    assert!(
        matches!(check, Err(MuxError::PermissionDenied(_))),
        "live session with out-of-bounds additionalDirectories must fail ensure_session_allowed, got: {check:?}"
    );

    pool.shutdown_all().await;
}
