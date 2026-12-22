use std::path::{Path, PathBuf};

use rusqlite::Connection;

use super::*;
use crate::DaemonError;

#[test]
fn rejects_future_schema_version_as_fatal_storage() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open v1 store");
    store
        .with_conn(|conn| {
            conn.execute_batch("PRAGMA user_version = 999;")
                .map_err(classify_sqlite_error)
        })
        .expect("bump user_version to unsupported future version");
    drop(store);

    let err = DaemonStore::open(&dir).expect_err("future schema version must fail");
    assert!(
        err.is_fatal_storage(),
        "future schema version must be FatalStorage, got: {err:?}"
    );
}

#[test]
fn classifies_busy_and_locked_sqlite_errors_as_transient() {
    let busy = rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
        Some("database is locked".to_owned()),
    );
    let corrupt = rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
        Some("database disk image is malformed".to_owned()),
    );

    assert!(classify_sqlite_error(busy).is_transient_storage());
    assert!(classify_sqlite_error(corrupt).is_fatal_storage());
}

#[test]
fn migrates_v1_state_db_to_v2_adding_outbox_attachments_json() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let db_path = dir.state_db_path();
    {
        let precreated = dir
            .ensure_private_file(&db_path)
            .expect("precreate private state.db");
        drop(precreated);

        let conn = Connection::open(&db_path).expect("open raw v1 sqlite connection");
        conn.execute_batch(
            "CREATE TABLE outbox_items (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                delivery_id TEXT NOT NULL UNIQUE,
                target_thread_key TEXT,
                target_json TEXT,
                level TEXT NOT NULL,
                title TEXT,
                body TEXT NOT NULL,
                reply_to_message_id TEXT,
                approval_id TEXT,
                actions_json TEXT NOT NULL,
                topic_key TEXT,
                workspace TEXT,
                status TEXT NOT NULL CHECK (
                    status IN (
                        'pending',
                        'held_for_quiet_hours',
                        'delivered',
                        'merged',
                        'local_retained',
                        'dead_letter'
                    )
                ),
                attempt_count INTEGER NOT NULL DEFAULT 0,
                next_attempt_at_ms INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                delivered_at_ms INTEGER,
                external_message_id TEXT,
                last_error TEXT,
                merged_into_delivery_id TEXT,
                claim_token TEXT,
                lease_until_ms INTEGER
            );
            INSERT INTO outbox_items (
                delivery_id, target_thread_key, target_json, level, title, body,
                reply_to_message_id, approval_id, actions_json, topic_key, workspace,
                status, attempt_count, next_attempt_at_ms, created_at_ms, updated_at_ms
            ) VALUES (
                'v1-row-1', NULL, NULL, '\"digest\"', 'Legacy v1', 'Existing body',
                NULL, NULL, '[]', NULL, 'ws-legacy',
                'local_retained', 0, 1000, 1000, 1000
            );
            PRAGMA user_version = 1;",
        )
        .expect("seed v1 schema and row");
    }

    let store = DaemonStore::open(&dir).expect("migrate v1 state.db to latest");
    assert_eq!(
        store.schema_version().expect("read schema version"),
        SCHEMA_VERSION,
        "migrated state.db must be at latest schema version"
    );
    let attachments_json: String = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT attachments_json FROM outbox_items WHERE delivery_id = 'v1-row-1'",
                [],
                |row| row.get(0),
            )
            .map_err(classify_sqlite_error)
        })
        .expect("query migrated attachments_json column");
    assert_eq!(attachments_json, "[]");

    // Verify idempotency when user_version is set back to 1 with attachments_json already present.
    store
        .with_conn(|conn| {
            conn.execute_batch("PRAGMA user_version = 1;")
                .map_err(classify_sqlite_error)
        })
        .expect("rewind user_version to 1 for idempotency check");
    drop(store);

    let reopened = DaemonStore::open(&dir).expect("idempotent v1->latest migration");
    assert_eq!(
        reopened.schema_version().expect("schema version"),
        SCHEMA_VERSION
    );

    let outbox = crate::DurableOutbox::new(reopened.clone(), crate::PairingService::new(reopened));
    let migrated = outbox
        .get_record("v1-row-1")
        .expect("decode migrated v1 row via DurableOutbox")
        .expect("migrated v1 row must exist");
    assert_eq!(migrated.body, "Existing body");
    assert!(migrated.attachments.is_empty());
}

#[test]
fn migrates_v2_state_db_to_v3_adding_dreaming_state() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let db_path = dir.state_db_path();
    {
        let precreated = dir
            .ensure_private_file(&db_path)
            .expect("precreate private state.db");
        drop(precreated);

        let conn = Connection::open(&db_path).expect("open raw v2 sqlite connection");
        conn.execute_batch(
            "CREATE TABLE daemon_meta (
                key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );
            PRAGMA user_version = 2;",
        )
        .expect("seed v2 schema");
    }

    let store = DaemonStore::open(&dir).expect("migrate v2 state.db to v3");
    assert_eq!(
        store.schema_version().expect("schema version"),
        SCHEMA_VERSION
    );

    let table_exists: bool = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'dreaming_state')",
                [],
                |row| row.get(0),
            )
            .map_err(classify_sqlite_error)
        })
        .expect("query dreaming_state existence");
    assert!(table_exists, "v2->v3 migration must create dreaming_state");

    // Verify idempotency when rewinding user_version back to 2.
    store
        .with_conn(|conn| {
            conn.execute_batch("PRAGMA user_version = 2;")
                .map_err(classify_sqlite_error)
        })
        .unwrap();
    drop(store);

    let reopened = DaemonStore::open(&dir).expect("idempotent v2->v3 migration");
    assert_eq!(
        reopened.schema_version().expect("schema version"),
        SCHEMA_VERSION
    );
}

#[test]
fn migrate_v3_to_v4_adds_control_panel_json_idempotently() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let db_path = dir.state_db_path();
    {
        let precreated = dir
            .ensure_private_file(&db_path)
            .expect("precreate private state.db");
        drop(precreated);

        let conn = Connection::open(&db_path).expect("open raw v3 sqlite connection");
        conn.execute_batch(
            "CREATE TABLE daemon_meta (
                key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );
            CREATE TABLE outbox_items (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                delivery_id TEXT NOT NULL UNIQUE,
                target_thread_key TEXT,
                target_json TEXT,
                level TEXT NOT NULL,
                title TEXT,
                body TEXT NOT NULL,
                reply_to_message_id TEXT,
                approval_id TEXT,
                actions_json TEXT NOT NULL,
                attachments_json TEXT NOT NULL DEFAULT '[]',
                topic_key TEXT,
                workspace TEXT,
                status TEXT NOT NULL CHECK (
                    status IN (
                        'pending',
                        'held_for_quiet_hours',
                        'delivered',
                        'merged',
                        'local_retained',
                        'dead_letter'
                    )
                ),
                attempt_count INTEGER NOT NULL DEFAULT 0,
                next_attempt_at_ms INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                delivered_at_ms INTEGER,
                external_message_id TEXT,
                last_error TEXT,
                merged_into_delivery_id TEXT,
                claim_token TEXT,
                lease_until_ms INTEGER
            );
            CREATE TABLE dreaming_state (
                singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                last_dream_at_ms INTEGER NOT NULL DEFAULT 0,
                cooldown_until_ms INTEGER NOT NULL DEFAULT 0,
                last_dream_session_id TEXT,
                last_reviewed_mtime_ms INTEGER NOT NULL DEFAULT 0,
                last_status TEXT NOT NULL DEFAULT 'never',
                last_summary TEXT
            );
            INSERT INTO outbox_items (
                delivery_id, target_thread_key, target_json, level, title, body,
                reply_to_message_id, approval_id, actions_json, attachments_json,
                topic_key, workspace, status, attempt_count, next_attempt_at_ms,
                created_at_ms, updated_at_ms
            ) VALUES (
                'v3-row-1', NULL, NULL, '\"digest\"', 'Legacy v3', 'Existing v3 body',
                NULL, NULL, '[]', '[]',
                NULL, 'ws-v3', 'local_retained', 0, 1000,
                1000, 1000
            );
            PRAGMA user_version = 3;",
        )
        .expect("seed v3 schema and row");
    }

    let store = DaemonStore::open(&dir).expect("migrate v3 state.db to v4");
    assert_eq!(
        store.schema_version().expect("read schema version"),
        SCHEMA_VERSION
    );

    let has_control_panel_col: bool = store
        .with_conn(|conn| {
            let mut stmt = conn
                .prepare("PRAGMA table_info(outbox_items);")
                .map_err(classify_sqlite_error)?;
            let mut rows = stmt.query([]).map_err(classify_sqlite_error)?;
            while let Some(row) = rows.next().map_err(classify_sqlite_error)? {
                let name: String = row.get(1).map_err(classify_sqlite_error)?;
                if name == "control_panel_json" {
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .expect("inspect outbox_items columns");
    assert!(
        has_control_panel_col,
        "v3->v4 migration must add outbox_items.control_panel_json"
    );

    let existing_panel_json: Option<String> = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT control_panel_json FROM outbox_items WHERE delivery_id = 'v3-row-1'",
                [],
                |row| row.get(0),
            )
            .map_err(classify_sqlite_error)
        })
        .expect("query migrated control_panel_json column");
    assert_eq!(existing_panel_json, None);

    // Verify idempotency when user_version is rewound to 3 while control_panel_json already exists.
    store
        .with_conn(|conn| {
            conn.execute_batch("PRAGMA user_version = 3;")
                .map_err(classify_sqlite_error)
        })
        .expect("rewind user_version to 3 for idempotency check");
    drop(store);

    let reopened = DaemonStore::open(&dir).expect("idempotent v3->v4 migration");
    assert_eq!(
        reopened.schema_version().expect("schema version"),
        SCHEMA_VERSION
    );

    let outbox = crate::DurableOutbox::new(reopened.clone(), crate::PairingService::new(reopened));
    let migrated = outbox
        .get_record("v3-row-1")
        .expect("decode migrated v3 row via DurableOutbox")
        .expect("migrated v3 row must exist");
    assert_eq!(migrated.body, "Existing v3 body");
    assert_eq!(migrated.control_panel, None);
}

#[test]
fn migrate_v4_to_v5_adds_signal_tables_and_columns_idempotently() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let db_path = dir.state_db_path();
    {
        let precreated = dir
            .ensure_private_file(&db_path)
            .expect("precreate private state.db");
        drop(precreated);

        let conn = Connection::open(&db_path).expect("open raw v4 sqlite connection");
        conn.execute_batch(
            "CREATE TABLE daemon_meta (
                key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );
            CREATE TABLE inbox_events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                claim_id TEXT UNIQUE,
                thread_key TEXT NOT NULL,
                thread_json TEXT NOT NULL,
                access_profile_json TEXT NOT NULL,
                coalesce_key TEXT,
                envelopes_json TEXT NOT NULL,
                status TEXT NOT NULL CHECK (status IN ('pending', 'claimed', 'completed')),
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                ready_at_ms INTEGER NOT NULL,
                claimed_at_ms INTEGER,
                completed_at_ms INTEGER,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                recovered_from_crash INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE outbox_items (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                delivery_id TEXT NOT NULL UNIQUE,
                target_thread_key TEXT,
                target_json TEXT,
                level TEXT NOT NULL,
                title TEXT,
                body TEXT NOT NULL,
                reply_to_message_id TEXT,
                approval_id TEXT,
                actions_json TEXT NOT NULL,
                attachments_json TEXT NOT NULL DEFAULT '[]',
                control_panel_json TEXT,
                topic_key TEXT,
                workspace TEXT,
                status TEXT NOT NULL CHECK (
                    status IN (
                        'pending',
                        'held_for_quiet_hours',
                        'delivered',
                        'merged',
                        'local_retained',
                        'dead_letter'
                    )
                ),
                attempt_count INTEGER NOT NULL DEFAULT 0,
                next_attempt_at_ms INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                delivered_at_ms INTEGER,
                external_message_id TEXT,
                last_error TEXT,
                merged_into_delivery_id TEXT,
                claim_token TEXT,
                lease_until_ms INTEGER
            );
            CREATE TABLE pending_approvals (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                approval_id TEXT NOT NULL UNIQUE,
                session_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                tool_call_id TEXT NOT NULL,
                tool_name TEXT NOT NULL,
                canonical_args_json TEXT NOT NULL,
                canonical_args_hash TEXT NOT NULL,
                summary TEXT NOT NULL,
                thread_json TEXT,
                workspace TEXT,
                status TEXT NOT NULL CHECK (
                    status IN ('pending', 'approved', 'rejected', 'revised', 'expired')
                ),
                created_at_ms INTEGER NOT NULL,
                expires_at_ms INTEGER NOT NULL,
                resolved_at_ms INTEGER,
                resolved_by TEXT,
                resolution_note TEXT
            );
            CREATE TABLE dreaming_state (
                singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                last_dream_at_ms INTEGER NOT NULL DEFAULT 0,
                cooldown_until_ms INTEGER NOT NULL DEFAULT 0,
                last_dream_session_id TEXT,
                last_reviewed_mtime_ms INTEGER NOT NULL DEFAULT 0,
                last_status TEXT NOT NULL DEFAULT 'never',
                last_summary TEXT
            );
            INSERT INTO inbox_events (
                event_id, thread_key, thread_json, access_profile_json, coalesce_key,
                envelopes_json, status, created_at_ms, updated_at_ms, ready_at_ms
            ) VALUES (
                'v4-evt-1', '[\"feishu\",\"oc_1\",null]',
                '{\"channelId\":\"feishu\",\"conversationId\":\"oc_1\"}',
                '{\"type\":\"owner\"}', NULL, '[]', 'pending', 1000, 1000, 1000
            );
            INSERT INTO outbox_items (
                delivery_id, target_thread_key, target_json, level, title, body,
                reply_to_message_id, approval_id, actions_json, attachments_json,
                control_panel_json, topic_key, workspace, status, attempt_count,
                next_attempt_at_ms, created_at_ms, updated_at_ms
            ) VALUES (
                'v4-out-1', NULL, NULL, '\"digest\"', 'Legacy v4', 'Existing v4 body',
                NULL, NULL, '[]', '[]', NULL, NULL, 'ws-v4', 'local_retained', 0,
                1000, 1000, 1000
            );
            INSERT INTO pending_approvals (
                approval_id, session_id, run_id, tool_call_id, tool_name,
                canonical_args_json, canonical_args_hash, summary, thread_json,
                workspace, status, created_at_ms, expires_at_ms
            ) VALUES (
                'v4-appr-1', 'sess-v4', 'run-v4', 'call-v4', 'bash',
                '{\"command\":\"ls\"}', 'hash-v4', 'Run ls', NULL,
                'ws-v4', 'pending', 1000, 999999
            );
            PRAGMA user_version = 4;",
        )
        .expect("seed v4 schema and rows");
    }

    let store = DaemonStore::open(&dir).expect("migrate v4 state.db to v5");
    assert_eq!(SCHEMA_VERSION, 6);
    assert_eq!(
        store
            .schema_version()
            .expect("read migrated schema version"),
        SCHEMA_VERSION
    );

    let assert_table_and_cols = |conn: &mut Connection| -> Result<(), DaemonError> {
        for table in ["signal_rule_state", "signal_card_handoffs"] {
            let exists: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
                    [table],
                    |row| row.get(0),
                )
                .map_err(classify_sqlite_error)?;
            assert!(exists, "v4->v5 migration must create table `{table}`");
        }
        for (table, column) in [
            ("inbox_events", "signal_policy_json"),
            ("pending_approvals", "signal_policy_json"),
            ("pending_approvals", "output_target_json"),
            ("outbox_items", "source_session_id"),
            ("outbox_items", "signal_handoff_json"),
        ] {
            let mut stmt = conn
                .prepare(&format!("PRAGMA table_info({table});"))
                .map_err(classify_sqlite_error)?;
            let mut rows = stmt.query([]).map_err(classify_sqlite_error)?;
            let mut found = false;
            while let Some(row) = rows.next().map_err(classify_sqlite_error)? {
                let name: String = row.get(1).map_err(classify_sqlite_error)?;
                if name == column {
                    found = true;
                    break;
                }
            }
            assert!(found, "v4->v5 migration must add `{table}.{column}`");
        }
        Ok(())
    };

    store
        .with_conn(assert_table_and_cols)
        .expect("verify v5 tables and columns");

    // Rewind user_version to 4 to verify v4->v5 migration is strictly idempotent.
    store
        .with_conn(|conn| {
            conn.execute_batch("PRAGMA user_version = 4;")
                .map_err(classify_sqlite_error)
        })
        .expect("rewind user_version to 4");
    drop(store);

    let reopened = DaemonStore::open(&dir).expect("idempotent v4->v5 migration");
    assert_eq!(
        reopened.schema_version().expect("schema version"),
        SCHEMA_VERSION
    );
    reopened
        .with_conn(assert_table_and_cols)
        .expect("verify idempotent v5 tables and columns");

    let outbox = crate::DurableOutbox::new(reopened.clone(), crate::PairingService::new(reopened));
    let migrated_out = outbox
        .get_record("v4-out-1")
        .expect("decode migrated v4 outbox row")
        .expect("v4 outbox row must exist");
    assert_eq!(migrated_out.body, "Existing v4 body");
    assert_eq!(migrated_out.source_session_id, None);
    assert_eq!(migrated_out.signal_handoff, None);
}

#[test]
fn private_dir_rejects_symlink_and_group_writable_permissions_and_reclaims_lock_after_drop() {
    assert!(matches!(
        PrivateDaemonDir::open(Path::new("/")),
        Err(DaemonError::InsecurePath(_))
    ));
    if let Some(home) = std::env::var_os("HOME") {
        assert!(matches!(
            PrivateDaemonDir::open(Path::new(&home)),
            Err(DaemonError::InsecurePath(_))
        ));
    }

    let sandbox = tempfile::tempdir().expect("create tempdir");

    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let real_target = sandbox.path().join("real-target");
        std::fs::create_dir_all(&real_target).expect("create real target");
        std::fs::set_permissions(&real_target, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700");

        let symlink_agent = sandbox.path().join("symlink-agent");
        symlink(&real_target, &symlink_agent).expect("symlink agent dir");
        assert!(
            matches!(
                PrivateDaemonDir::open(&symlink_agent),
                Err(DaemonError::InsecurePath(_))
            ),
            "symlink agent_dir must be rejected"
        );

        let agent_with_symlink_daemon = sandbox.path().join("agent-symlink-daemon");
        std::fs::create_dir_all(&agent_with_symlink_daemon).expect("create agent dir");
        std::fs::set_permissions(
            &agent_with_symlink_daemon,
            std::fs::Permissions::from_mode(0o700),
        )
        .expect("chmod 0700");
        symlink(&real_target, agent_with_symlink_daemon.join("daemon"))
            .expect("symlink daemon dir");
        assert!(
            matches!(
                PrivateDaemonDir::open(&agent_with_symlink_daemon),
                Err(DaemonError::InsecurePath(_))
            ),
            "symlink <agent_dir>/daemon must be rejected"
        );

        let world_writable_agent = sandbox.path().join("world-writable-agent");
        std::fs::create_dir_all(&world_writable_agent).expect("create 0777 agent dir");
        std::fs::set_permissions(
            &world_writable_agent,
            std::fs::Permissions::from_mode(0o777),
        )
        .expect("chmod 0777");
        assert!(
            matches!(
                PrivateDaemonDir::open(&world_writable_agent),
                Err(DaemonError::InsecurePath(_))
            ),
            "0777 parent agent_dir must be rejected"
        );

        let group_writable_daemon_agent = sandbox.path().join("group-writable-daemon");
        let precreated_daemon = group_writable_daemon_agent.join("daemon");
        std::fs::create_dir_all(&precreated_daemon).expect("create daemon dir");
        std::fs::set_permissions(
            &group_writable_daemon_agent,
            std::fs::Permissions::from_mode(0o700),
        )
        .expect("chmod agent 0700");
        std::fs::set_permissions(&precreated_daemon, std::fs::Permissions::from_mode(0o770))
            .expect("chmod daemon 0770");
        assert!(
            matches!(
                PrivateDaemonDir::open(&group_writable_daemon_agent),
                Err(DaemonError::InsecurePath(_))
            ),
            "group-writable 0770 <agent_dir>/daemon must be rejected"
        );

        let symlink_lock_agent = sandbox.path().join("symlink-lock-agent");
        let symlink_lock_daemon = symlink_lock_agent.join("daemon");
        std::fs::create_dir_all(&symlink_lock_daemon).expect("create daemon dir");
        std::fs::set_permissions(&symlink_lock_agent, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700");
        std::fs::set_permissions(&symlink_lock_daemon, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700");
        let dummy_file = sandbox.path().join("dummy-lock-target");
        std::fs::write(&dummy_file, b"").expect("create dummy target");
        symlink(&dummy_file, symlink_lock_daemon.join("daemon.lock")).expect("symlink daemon.lock");
        assert!(
            matches!(
                PrivateDaemonDir::open(&symlink_lock_agent),
                Err(DaemonError::InsecurePath(_))
            ),
            "symlink daemon.lock must be rejected"
        );
    }

    let valid_agent = sandbox.path().join("valid-agent");
    let first_dir = PrivateDaemonDir::open(&valid_agent).expect("open valid private daemon dir");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let dir_mode = std::fs::symlink_metadata(first_dir.path())
            .expect("stat daemon dir")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700, "daemon dir must enforce 0700");

        let lock_mode = std::fs::symlink_metadata(first_dir.lock_path())
            .expect("stat daemon.lock")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(lock_mode, 0o600, "daemon.lock must enforce 0600");
    }

    let second_attempt = PrivateDaemonDir::open(&valid_agent);
    assert!(
        matches!(second_attempt, Err(DaemonError::AlreadyRunning { .. })),
        "second live open must fail with AlreadyRunning, got: {second_attempt:?}"
    );

    let store = DaemonStore::open(&first_dir).expect("open SQLite WAL state.db");
    assert_eq!(
        store.schema_version().expect("read schema version"),
        SCHEMA_VERSION
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let db_mode = std::fs::symlink_metadata(first_dir.state_db_path())
            .expect("stat state.db")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(db_mode, 0o600, "state.db must enforce 0600");
    }
    drop(store);
    drop(first_dir);

    let reclaimed_dir =
        PrivateDaemonDir::open(&valid_agent).expect("reclaim daemon.lock after first drop");
    drop(reclaimed_dir);

    let corrupt_agent = sandbox.path().join("corrupt-agent");
    let corrupt_dir = PrivateDaemonDir::open(&corrupt_agent).expect("open corrupt agent dir");
    std::fs::write(
        corrupt_dir.state_db_path(),
        b"not-a-valid-sqlite-header-at-all",
    )
    .expect("write corrupt state.db bytes");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            corrupt_dir.state_db_path(),
            std::fs::Permissions::from_mode(0o600),
        )
        .expect("chmod 0600 corrupt state.db");
    }
    let corrupt_err =
        DaemonStore::open(&corrupt_dir).expect_err("corrupt state.db must fail to open");
    assert!(
        corrupt_err.is_fatal_storage(),
        "corrupt state.db must classify as FatalStorage, got: {corrupt_err:?}"
    );
}

#[test]
fn private_dir_rejects_trailing_slash_symlinks_parent_traversal_and_containment_escapes() {
    let sandbox = tempfile::tempdir().expect("create tempdir");

    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};

        // 1. Symlinked agent_dir with trailing `/` or `/.` must still be rejected as a symlink.
        let real_target = sandbox.path().join("real-target");
        std::fs::create_dir_all(&real_target).expect("create real target");
        std::fs::set_permissions(&real_target, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700");

        let symlink_agent = sandbox.path().join("symlink-agent");
        symlink(&real_target, &symlink_agent).expect("create symlink");

        let trailing_slash = PathBuf::from(format!("{}/", symlink_agent.display()));
        assert!(
            matches!(
                PrivateDaemonDir::open(&trailing_slash),
                Err(DaemonError::InsecurePath(_))
            ),
            "symlink with trailing slash must be rejected"
        );
        assert!(
            !real_target.join("daemon").exists(),
            "must not create daemon dir inside symlink target"
        );

        let trailing_dot = symlink_agent.join(".");
        assert!(
            matches!(
                PrivateDaemonDir::open(&trailing_dot),
                Err(DaemonError::InsecurePath(_))
            ),
            "symlink with trailing '/.' must be rejected"
        );

        // 2. `<temp_home>/nonexistent/..` (and trailing `/` or `/.` on `<temp_home>`) must be
        //    rejected before creating `nonexistent` or mutating `<temp_home>` permissions.
        let temp_home = sandbox.path().join("temp-home");
        std::fs::create_dir_all(&temp_home).expect("create temp_home");
        std::fs::set_permissions(&temp_home, std::fs::Permissions::from_mode(0o755))
            .expect("chmod temp_home 0755");

        for rejected_home_variant in [
            temp_home.join("nonexistent").join(".."),
            PathBuf::from(format!("{}/", temp_home.display())),
            temp_home.join("."),
        ] {
            assert!(
                matches!(
                    PrivateDaemonDir::open_with_home(&rejected_home_variant, Some(&temp_home)),
                    Err(DaemonError::InsecurePath(_))
                ),
                "home/traversal variant {} must be rejected before touching disk",
                rejected_home_variant.display()
            );
        }
        assert!(
            matches!(
                PrivateDaemonDir::open(&temp_home.join("nonexistent").join("..")),
                Err(DaemonError::InsecurePath(_))
            ),
            "public open must also reject '..' parent traversal before touching disk"
        );
        assert!(
            !temp_home.join("nonexistent").exists(),
            "must not create intermediate directory before rejecting '..'"
        );
        assert!(
            !temp_home.join("daemon").exists(),
            "must not create daemon directory in traversed parent"
        );
        let temp_home_mode = std::fs::symlink_metadata(&temp_home)
            .expect("stat temp_home")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            temp_home_mode, 0o755,
            "temp_home permissions must remain untouched"
        );
    }

    // 3. `ensure_private_file` and `enforce_companion_file_permissions` must reject `..`,
    //    `.`, empty relative path, trailing slash, and multi-segment relative paths.
    let valid_agent = sandbox.path().join("containment-agent");
    let dir = PrivateDaemonDir::open(&valid_agent).expect("open valid private dir");

    let escaped = dir.path().join("../escape");
    assert!(
        matches!(
            dir.ensure_private_file(&escaped),
            Err(DaemonError::InsecurePath(_))
        ),
        "ensure_private_file must reject '../escape'"
    );
    assert!(
        !valid_agent.join("escape").exists(),
        "escaped file must not be created outside daemon_dir"
    );
    assert!(
        matches!(
            dir.enforce_companion_file_permissions(&escaped, true),
            Err(DaemonError::InsecurePath(_))
        ),
        "enforce_companion_file_permissions must reject '../escape'"
    );
    assert!(matches!(
        dir.ensure_private_file(dir.path()),
        Err(DaemonError::InsecurePath(_))
    ));
    assert!(matches!(
        dir.ensure_private_file(&dir.path().join(".")),
        Err(DaemonError::InsecurePath(_))
    ));
    assert!(matches!(
        dir.ensure_private_file(&dir.path().join("nested/state.db")),
        Err(DaemonError::InsecurePath(_))
    ));
    assert!(matches!(
        dir.ensure_private_file(Path::new(&format!("{}/", dir.state_db_path().display()))),
        Err(DaemonError::InsecurePath(_))
    ));
}

#[test]
fn inspect_readonly_works_alongside_live_daemon_lock_and_rejects_corruption_or_symlinks() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let missing_dir = sandbox.path().join("missing-agent").join("daemon");
    let missing_report =
        DaemonStore::inspect_readonly(&missing_dir).expect("missing state.db must not fail");
    assert!(!missing_report.exists);
    assert!(
        !missing_dir.exists(),
        "inspect_readonly must not create dirs"
    );

    let dir = PrivateDaemonDir::open(&sandbox.path().join("live-agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open live store");
    let pairing = crate::PairingService::new(store.clone());
    pairing
        .bind_owner(
            "feishu",
            "ou_owner_1",
            &pi_plugin::channel::ThreadKey::new("feishu", "oc_chat_1"),
            true,
            1_000,
        )
        .expect("bind owner while live lock held");

    // Must succeed without touching `daemon.lock` even while `dir` & `store` are alive.
    let live_report =
        DaemonStore::inspect_readonly(dir.path()).expect("inspect_readonly while daemon running");
    assert!(live_report.exists);
    assert!(live_report.quick_check.eq_ignore_ascii_case("ok"));
    assert_eq!(live_report.schema_version, SCHEMA_VERSION);
    assert_eq!(live_report.paired_owners, 1);
    assert_eq!(live_report.paired_channels, vec!["feishu".to_owned()]);
    drop(store);
    drop(dir);

    // Corrupt state.db -> FatalStorage error.
    let corrupt_dir = sandbox.path().join("corrupt-agent").join("daemon");
    std::fs::create_dir_all(&corrupt_dir).unwrap();
    std::fs::write(corrupt_dir.join("state.db"), b"not a sqlite file").unwrap();
    let corrupt_err =
        DaemonStore::inspect_readonly(&corrupt_dir).expect_err("corrupt db must fail");
    assert!(
        corrupt_err.is_fatal_storage(),
        "expected FatalStorage, got {corrupt_err:?}"
    );

    // Symlink state.db -> InsecurePath error.
    #[cfg(unix)]
    {
        let sym_dir = sandbox.path().join("symlink-agent").join("daemon");
        std::fs::create_dir_all(&sym_dir).unwrap();
        std::os::unix::fs::symlink(corrupt_dir.join("state.db"), sym_dir.join("state.db")).unwrap();
        let sym_err =
            DaemonStore::inspect_readonly(&sym_dir).expect_err("symlink state.db must fail");
        assert!(
            matches!(sym_err, DaemonError::InsecurePath(_)),
            "expected InsecurePath, got {sym_err:?}"
        );
    }
}

#[test]
fn migrates_v5_state_db_to_v6_adding_remote_devices_idempotently() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open store");
    // Simulate a v5 database without remote_devices.
    store
        .with_conn(|conn| {
            conn.execute_batch("DROP TABLE remote_devices; PRAGMA user_version = 5;")
                .map_err(classify_sqlite_error)
        })
        .expect("rewind to v5");
    drop(store);

    let migrated = DaemonStore::open(&dir).expect("migrate v5 -> v6");
    let version: i32 = migrated
        .with_conn(|conn| {
            conn.query_row("PRAGMA user_version;", [], |row| row.get(0))
                .map_err(classify_sqlite_error)
        })
        .expect("read user_version");
    assert_eq!(version, SCHEMA_VERSION);

    let has_table: bool = migrated
        .with_conn(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'remote_devices');",
                [],
                |row| row.get(0),
            )
            .map_err(classify_sqlite_error)
        })
        .expect("check remote_devices table");
    assert!(has_table);
}
