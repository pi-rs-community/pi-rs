use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crate::{DaemonLogOptions, DaemonLogWriter, DaemonStore, PrivateDaemonDir};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use jiff::ToSpan;
use pi_channel_sdk::{ChannelLogLevel, ThreadKey};
use pi_plugin::AbortHandle;
use pi_plugin_budget::{BudgetStore, SpendEvent, SqliteBudgetStore};
use serde_json::json;
use tokio::net::TcpListener;

use super::super::ops::{follow_log_stream, read_last_n_lines, tests::SharedBufWriter};
use super::{CheckLevel, collect_doctor_report, render_doctor_report_text};

fn write_0600_file(path: &PathBuf, contents: &str) {
    fs::write(path, contents).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
}

#[tokio::test]
async fn doctor_offline_reports_all_7_checks_and_surfaces_service_error_and_budget_thresholds() {
    const APP_SECRET_SENTINEL: &str = "sec_doctor_offline_secret_998877";

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let work_dir = root.join("work");
    fs::create_dir_all(&work_dir).unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let home_dir = daemon_dir.path().join("home");
    fs::create_dir_all(&home_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&home_dir, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let log_writer = DaemonLogWriter::open(&daemon_dir, DaemonLogOptions::default()).unwrap();
    log_writer.write_entry(ChannelLogLevel::Info, "doctor.test", "ok");
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = crate::PairingService::new(store.clone());
    pairing
        .bind_owner(
            "feishu",
            "ou_owner_doc",
            &ThreadKey::new("feishu", "oc_doc"),
            true,
            1_000,
        )
        .unwrap();

    write_0600_file(
        &agent_dir.join("channels.json"),
        &serde_json::to_string_pretty(&json!({
            "feishu": {
                "enabled": true,
                "domain": "feishu",
                "appId": "cli_doctor_offline",
                "appSecret": APP_SECRET_SENTINEL
            }
        }))
        .unwrap(),
    );

    write_0600_file(
        &agent_dir.join("models.json"),
        &serde_json::to_string_pretty(&json!({
            "providers": {
                "offline-doc": {
                    "baseUrl": "http://127.0.0.1:9/v1",
                    "api": "openai-completions",
                    "apiKey": "fixture-key",
                    "models": [{ "id": "doc-model", "name": "Doc Model" }]
                }
            }
        }))
        .unwrap(),
    );
    fs::write(
        agent_dir.join("settings.json"),
        serde_json::to_string_pretty(&json!({
            "defaultProvider": "offline-doc",
            "defaultModel": "doc-model"
        }))
        .unwrap(),
    )
    .unwrap();

    let today = jiff::Timestamp::now()
        .to_zoned_datetime(jiff::tz::TimeZone::UTC)
        .date();
    let start = today.strftime("%Y-%m-%d").to_string();
    let end = today
        .checked_add(7.days())
        .unwrap()
        .strftime("%Y-%m-%d")
        .to_string();
    write_0600_file(
        &agent_dir.join("budget.json"),
        &serde_json::to_string_pretty(&json!({
            "enabled": true,
            "warnAt": 0.8,
            "timezone": "UTC",
            "global": {
                "start": start,
                "end": end,
                "autoRenew": true,
                "limitUsd": 100.0
            }
        }))
        .unwrap(),
    );
    let budget_store = SqliteBudgetStore::open(agent_dir.join("budget.db")).unwrap();
    budget_store
        .record_spend(&SpendEvent {
            timestamp_ms: pi_core::time::unix_timestamp_ms(),
            provider_id: "offline-doc".to_owned(),
            model_id: "doc-model".to_owned(),
            is_subscription: false,
            session_id: Some("s1".to_owned()),
            run_id: None,
            origin: "daemon".to_owned(),
            input_tokens: 1000,
            output_tokens: 500,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            cost_usd: 85.0,
            cost_from_provider: false,
        })
        .unwrap();

    write_0600_file(
        &daemon_dir.path().join("service-error.txt"),
        &format!("fatal daemon exit (code 78): simulated storage failure {APP_SECRET_SENTINEL}"),
    );

    let config = pi_coding::Config::new(work_dir, agent_dir.clone());
    let started = Instant::now();
    let report = collect_doctor_report(&config, false).await;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(1),
        "offline doctor must finish in <1s, took {elapsed:?}"
    );

    let ids: Vec<&str> = report.checks.iter().map(|c| c.id.as_ref()).collect();
    assert_eq!(
        ids,
        vec![
            "permissions",
            "channels_config",
            "state_db",
            "budget",
            "models",
            "os_service",
            "runtime_process",
        ]
    );

    let perms = report
        .checks
        .iter()
        .find(|c| c.id == "permissions")
        .unwrap();
    assert_eq!(perms.status, CheckLevel::Pass, "perms: {perms:?}");

    let state_db = report.checks.iter().find(|c| c.id == "state_db").unwrap();
    assert_eq!(state_db.status, CheckLevel::Pass, "state_db: {state_db:?}");
    assert!(state_db.summary.contains('1'));

    let budget_85 = report.checks.iter().find(|c| c.id == "budget").unwrap();
    assert_eq!(
        budget_85.status,
        CheckLevel::Warn,
        "budget 85%: {budget_85:?}"
    );
    assert!(
        budget_85.summary.contains("85%") || budget_85.details.iter().any(|d| d.contains("85%")),
        "budget 85% must report 85%: {budget_85:?}"
    );

    let os_service = report.checks.iter().find(|c| c.id == "os_service").unwrap();
    assert!(
        matches!(os_service.status, CheckLevel::Fail | CheckLevel::Warn),
        "os_service must surface service-error.txt as Fail/Warn: {os_service:?}"
    );
    let service_blob = format!("{} {}", os_service.summary, os_service.details.join(" "));
    assert!(
        service_blob.contains("simulated storage failure"),
        "os_service must surface service-error.txt content: {service_blob}"
    );

    let json_str = serde_json::to_string_pretty(&report).unwrap();
    let text_str = render_doctor_report_text(&report);
    assert!(
        !json_str.contains(APP_SECRET_SENTINEL),
        "JSON output leaked app_secret: {json_str}"
    );
    assert!(
        !text_str.contains(APP_SECRET_SENTINEL),
        "Text output leaked app_secret: {text_str}"
    );

    budget_store
        .record_spend(&SpendEvent {
            timestamp_ms: pi_core::time::unix_timestamp_ms(),
            provider_id: "offline-doc".to_owned(),
            model_id: "doc-model".to_owned(),
            is_subscription: false,
            session_id: Some("s2".to_owned()),
            run_id: None,
            origin: "daemon".to_owned(),
            input_tokens: 1000,
            output_tokens: 500,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            cost_usd: 20.0,
            cost_from_provider: false,
        })
        .unwrap();
    let report_105 = collect_doctor_report(&config, false).await;
    let budget_105 = report_105.checks.iter().find(|c| c.id == "budget").unwrap();
    assert_eq!(budget_105.status, CheckLevel::Warn);
    let budget_blob = format!("{} {}", budget_105.summary, budget_105.details.join(" "));
    assert!(
        budget_blob.to_ascii_lowercase().contains("circuit breaker")
            || budget_blob.contains("105%"),
        "105% budget must note circuit breaker: {budget_105:?}"
    );

    drop(store);
    drop(daemon_dir);
}

#[tokio::test]
async fn doctor_online_probes_mock_feishu_and_returns_bot_open_id_redacted() {
    const ONLINE_SECRET: &str = "sec_online_doctor_secret_1122";
    const ONLINE_TOKEN: &str = "t-doctor-secret-token-4455";

    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|| async move {
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "tenant_access_token": ONLINE_TOKEN,
                        "expire": 7200
                    })),
                )
            }),
        )
        .route(
            "/open-apis/bot/v3/info",
            get(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "bot": {
                            "open_id": "ou_bot_doctor",
                            "app_name": "Doctor Mock Bot"
                        }
                    })),
                )
            }),
        )
        .route(
            "/callback/ws/endpoint",
            post(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "data": {
                            "URL": "wss://mock.feishu.local/ws/v2?service_id=77",
                            "ClientConfig": {
                                "ReconnectCount": -1,
                                "ReconnectInterval": 120,
                                "ReconnectNonce": 30,
                                "PingInterval": 120
                            }
                        }
                    })),
                )
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let work_dir = root.join("work");
    fs::create_dir_all(&work_dir).unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let home_dir = daemon_dir.path().join("home");
    fs::create_dir_all(&home_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&home_dir, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let store = DaemonStore::open(&daemon_dir).unwrap();
    drop(store);
    drop(daemon_dir);

    write_0600_file(
        &agent_dir.join("channels.json"),
        &serde_json::to_string_pretty(&json!({
            "feishu": {
                "enabled": true,
                "domain": base_url,
                "appId": "cli_doctor_online",
                "appSecret": ONLINE_SECRET
            }
        }))
        .unwrap(),
    );
    write_0600_file(
        &agent_dir.join("models.json"),
        &serde_json::to_string_pretty(&json!({
            "providers": {
                "offline-doc": {
                    "baseUrl": "http://127.0.0.1:9/v1",
                    "api": "openai-completions",
                    "apiKey": "fixture-key",
                    "models": [{ "id": "doc-model", "name": "Doc Model" }]
                }
            }
        }))
        .unwrap(),
    );

    let config = pi_coding::Config::new(work_dir, agent_dir);
    let report = collect_doctor_report(&config, true).await;
    server_task.abort();

    let online_check = report
        .checks
        .iter()
        .find(|c| c.id == "feishu_online")
        .expect("feishu_online check must be present with --online");
    assert_eq!(online_check.status, CheckLevel::Pass, "{online_check:?}");
    let online_blob = format!(
        "{} {}",
        online_check.summary,
        online_check.details.join(" ")
    );
    assert!(
        online_blob.contains("ou_bot_doctor"),
        "feishu_online check must contain bot_open_id: {online_blob}"
    );

    let json_str = serde_json::to_string_pretty(&report).unwrap();
    let text_str = render_doctor_report_text(&report);
    assert!(!json_str.contains(ONLINE_SECRET));
    assert!(!json_str.contains(ONLINE_TOKEN));
    assert!(!text_str.contains(ONLINE_SECRET));
    assert!(!text_str.contains(ONLINE_TOKEN));
    assert_ne!(report.overall, CheckLevel::Fail, "{report:?}");
}

#[tokio::test]
async fn doctor_is_non_mutating_on_fresh_dir_and_flags_permissive_modes_without_leaks() {
    const PERM_SECRET: &str = "sec_perm_leak_test_654321";

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let fresh_agent = root.join("fresh-agent");
    let work_dir = root.join("work");
    fs::create_dir_all(&fresh_agent).unwrap();
    fs::create_dir_all(&work_dir).unwrap();

    let today = jiff::Timestamp::now()
        .to_zoned_datetime(jiff::tz::TimeZone::UTC)
        .date();
    write_0600_file(
        &fresh_agent.join("budget.json"),
        &serde_json::to_string_pretty(&json!({
            "enabled": true,
            "timezone": "UTC",
            "global": {
                "start": today.strftime("%Y-%m-%d").to_string(),
                "end": today.checked_add(7.days()).unwrap().strftime("%Y-%m-%d").to_string(),
                "limitUsd": 50.0
            }
        }))
        .unwrap(),
    );

    let fresh_cfg = pi_coding::Config::new(work_dir.clone(), fresh_agent.clone());
    let fresh_report = collect_doctor_report(&fresh_cfg, false).await;
    assert_ne!(fresh_report.overall, CheckLevel::Fail, "{fresh_report:?}");
    assert!(!fresh_agent.join("daemon").exists());
    assert!(!fresh_agent.join("budget.db").exists());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let bad_daemon = fresh_agent.join("daemon");
        fs::create_dir_all(&bad_daemon).unwrap();
        fs::set_permissions(&bad_daemon, fs::Permissions::from_mode(0o755)).unwrap();

        let bad_channels = fresh_agent.join("channels.json");
        fs::write(
            &bad_channels,
            serde_json::to_string_pretty(&json!({
                "feishu": {
                    "enabled": true,
                    "appId": "cli_perm",
                    "appSecret": PERM_SECRET
                }
            }))
            .unwrap(),
        )
        .unwrap();
        fs::set_permissions(&bad_channels, fs::Permissions::from_mode(0o644)).unwrap();

        let bad_report = collect_doctor_report(&fresh_cfg, false).await;
        assert_eq!(bad_report.overall, CheckLevel::Fail);
        assert_eq!(
            bad_report
                .checks
                .iter()
                .find(|c| c.id == "permissions")
                .unwrap()
                .status,
            CheckLevel::Fail
        );
        assert_eq!(
            bad_report
                .checks
                .iter()
                .find(|c| c.id == "channels_config")
                .unwrap()
                .status,
            CheckLevel::Fail
        );
        let json_str = serde_json::to_string(&bad_report).unwrap();
        assert!(!json_str.contains(PERM_SECRET));
    }
}

#[tokio::test]
async fn doctor_refuses_non_regular_models_json_directory_and_fifo_without_blocking() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let work_dir = root.join("work");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();

    let models_path = agent_dir.join("models.json");
    fs::create_dir(&models_path).unwrap();
    let cfg = pi_coding::Config::new(work_dir, agent_dir);
    let dir_report = collect_doctor_report(&cfg, false).await;
    let dir_models = dir_report.checks.iter().find(|c| c.id == "models").unwrap();
    assert_eq!(dir_models.status, CheckLevel::Fail, "{dir_models:?}");
    assert!(
        dir_models.summary.contains("not a regular file"),
        "{dir_models:?}"
    );
    fs::remove_dir(&models_path).unwrap();

    #[cfg(unix)]
    {
        let status = std::process::Command::new("mkfifo")
            .arg(&models_path)
            .status()
            .expect("create FIFO at models.json");
        assert!(status.success(), "mkfifo failed: {status}");

        let started = Instant::now();
        let fifo_report = collect_doctor_report(&cfg, false).await;
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "doctor check_models blocked on FIFO!"
        );
        let fifo_models = fifo_report
            .checks
            .iter()
            .find(|c| c.id == "models")
            .unwrap();
        assert_eq!(fifo_models.status, CheckLevel::Fail, "{fifo_models:?}");
        assert!(
            fifo_models.summary.contains("not a regular file"),
            "{fifo_models:?}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn logs_and_doctor_refuse_symlinks_and_detect_dangling_socket_symlink() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let work_dir = root.join("work");
    fs::create_dir_all(&work_dir).unwrap();
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let decoy = root.join("decoy.txt");
    write_0600_file(&decoy, "decoy contents\n");

    let log_path = daemon_dir.log_path();
    symlink(&decoy, &log_path).unwrap();
    let tail_err = read_last_n_lines(&log_path, 10).expect_err("symlink daemon.log must fail");
    assert!(tail_err.contains("symbolic link"), "{tail_err}");
    let mut buf = SharedBufWriter::default();
    let (_abort, cancel) = AbortHandle::new();
    let follow_err = follow_log_stream(&log_path, 10, &mut buf, cancel)
        .expect_err("follow symlink daemon.log must fail");
    assert!(follow_err.contains("symbolic link"), "{follow_err}");
    drop(daemon_dir);

    let cfg = pi_coding::Config::new(work_dir, agent_dir.clone());
    let log_report = collect_doctor_report(&cfg, false).await;
    let perms = log_report
        .checks
        .iter()
        .find(|c| c.id == "permissions")
        .unwrap();
    assert_eq!(perms.status, CheckLevel::Fail, "{perms:?}");
    assert!(
        perms.details.iter().any(|d| d.contains("symbolic link")),
        "{perms:?}"
    );
    fs::remove_file(&log_path).unwrap();

    let budget_json = agent_dir.join("budget.json");
    symlink(&decoy, &budget_json).unwrap();
    let bjson_report = collect_doctor_report(&cfg, false).await;
    let bjson_check = bjson_report
        .checks
        .iter()
        .find(|c| c.id == "budget")
        .unwrap();
    assert_eq!(bjson_check.status, CheckLevel::Fail, "{bjson_check:?}");
    assert!(
        bjson_check.summary.contains("symbolic link"),
        "{bjson_check:?}"
    );
    fs::remove_file(&budget_json).unwrap();

    let budget_db = agent_dir.join("budget.db");
    symlink(&decoy, &budget_db).unwrap();
    let bdb_report = collect_doctor_report(&cfg, false).await;
    let bdb_check = bdb_report.checks.iter().find(|c| c.id == "budget").unwrap();
    assert_eq!(bdb_check.status, CheckLevel::Fail, "{bdb_check:?}");
    assert!(bdb_check.summary.contains("symbolic link"), "{bdb_check:?}");
    fs::remove_file(&budget_db).unwrap();

    {
        let store = SqliteBudgetStore::open(&budget_db).unwrap();
        store
            .record_spend(&SpendEvent {
                timestamp_ms: pi_core::time::unix_timestamp_ms(),
                provider_id: "openai".to_owned(),
                model_id: "m".to_owned(),
                is_subscription: false,
                session_id: None,
                run_id: None,
                origin: "daemon".to_owned(),
                input_tokens: 1,
                output_tokens: 1,
                cache_read_tokens: 0,
                cache_write_tokens: 0,
                cost_usd: 1.0,
                cost_from_provider: false,
            })
            .unwrap();
    }
    let budget_wal = agent_dir.join("budget.db-wal");
    let _ = fs::remove_file(&budget_wal);
    symlink(&decoy, &budget_wal).unwrap();
    let wal_report = collect_doctor_report(&cfg, false).await;
    let wal_check = wal_report.checks.iter().find(|c| c.id == "budget").unwrap();
    assert_eq!(wal_check.status, CheckLevel::Fail, "{wal_check:?}");
    assert!(wal_check.summary.contains("symbolic link"), "{wal_check:?}");
    fs::remove_file(&budget_wal).unwrap();

    let models_path = agent_dir.join("models.json");
    symlink(&decoy, &models_path).unwrap();
    let models_report = collect_doctor_report(&cfg, false).await;
    let models_check = models_report
        .checks
        .iter()
        .find(|c| c.id == "models")
        .unwrap();
    assert_eq!(models_check.status, CheckLevel::Fail, "{models_check:?}");
    assert!(
        models_check.summary.contains("symbolic link"),
        "{models_check:?}"
    );
    fs::remove_file(&models_path).unwrap();

    let sock_path = agent_dir.join("daemon").join("daemon.sock");
    let missing_target = root.join("nonexistent-target.sock");
    symlink(&missing_target, &sock_path).unwrap();
    let sock_report = collect_doctor_report(&cfg, false).await;
    let runtime_check = sock_report
        .checks
        .iter()
        .find(|c| c.id == "runtime_process")
        .unwrap();
    assert_eq!(runtime_check.status, CheckLevel::Fail, "{runtime_check:?}");
    assert!(
        runtime_check.summary.contains("symbolic link"),
        "{runtime_check:?}"
    );
    let perm_sock = sock_report
        .checks
        .iter()
        .find(|c| c.id == "permissions")
        .unwrap();
    assert_eq!(perm_sock.status, CheckLevel::Fail, "{perm_sock:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn doctor_validates_signals_json_permissions_and_schema_preserving_7_check_ids() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let work_dir = root.join("work");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let _store = DaemonStore::open(&daemon_dir).unwrap();
    drop(daemon_dir);

    let channels_path = agent_dir.join("channels.json");
    fs::write(&channels_path, r#"{"feishu":{"enabled":false}}"#).unwrap();
    fs::set_permissions(&channels_path, fs::Permissions::from_mode(0o600)).unwrap();

    let signals_path = agent_dir.join("signals.json");
    fs::write(
        &signals_path,
        serde_json::json!({
            "schema": 1,
            "rules": [{
                "id": "r1",
                "enabled": true,
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "keywordsAny": ["P0"] },
                "dispatch": "forward"
            }]
        })
        .to_string(),
    )
    .unwrap();
    fs::set_permissions(&signals_path, fs::Permissions::from_mode(0o600)).unwrap();

    let cfg = pi_coding::Config::new(work_dir, agent_dir.clone());
    let valid_report = collect_doctor_report(&cfg, false).await;
    assert_eq!(valid_report.checks.len(), 7);
    let perm_ok = valid_report
        .checks
        .iter()
        .find(|c| c.id == "permissions")
        .unwrap();
    assert_eq!(perm_ok.status, CheckLevel::Pass, "{perm_ok:?}");
    let chan_ok = valid_report
        .checks
        .iter()
        .find(|c| c.id == "channels_config")
        .unwrap();
    assert_eq!(chan_ok.status, CheckLevel::Pass, "{chan_ok:?}");
    assert!(
        chan_ok
            .details
            .iter()
            .any(|d| d.contains("signals.json: valid (1 rule(s), 1 enabled)")),
        "{chan_ok:?}"
    );

    fs::set_permissions(&signals_path, fs::Permissions::from_mode(0o644)).unwrap();
    let bad_perm_report = collect_doctor_report(&cfg, false).await;
    assert_eq!(bad_perm_report.checks.len(), 7);
    assert_eq!(
        bad_perm_report
            .checks
            .iter()
            .find(|c| c.id == "permissions")
            .unwrap()
            .status,
        CheckLevel::Fail
    );
    assert_eq!(
        bad_perm_report
            .checks
            .iter()
            .find(|c| c.id == "channels_config")
            .unwrap()
            .status,
        CheckLevel::Fail
    );

    fs::set_permissions(&signals_path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(
        &signals_path,
        serde_json::json!({
            "schema": 1,
            "rules": [{
                "id": "bad",
                "enabled": true,
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "regex": "([unclosed" },
                "dispatch": "forward"
            }]
        })
        .to_string(),
    )
    .unwrap();
    let bad_regex_report = collect_doctor_report(&cfg, false).await;
    let chan_regex = bad_regex_report
        .checks
        .iter()
        .find(|c| c.id == "channels_config")
        .unwrap();
    assert_eq!(chan_regex.status, CheckLevel::Fail, "{chan_regex:?}");
    assert!(
        chan_regex.summary.contains("invalid signals.json"),
        "{chan_regex:?}"
    );

    fs::remove_file(&signals_path).unwrap();
    let decoy = root.join("decoy.json");
    fs::write(&decoy, "{}").unwrap();
    symlink(&decoy, &signals_path).unwrap();
    let sym_report = collect_doctor_report(&cfg, false).await;
    assert_eq!(
        sym_report
            .checks
            .iter()
            .find(|c| c.id == "permissions")
            .unwrap()
            .status,
        CheckLevel::Fail
    );
    assert_eq!(
        sym_report
            .checks
            .iter()
            .find(|c| c.id == "channels_config")
            .unwrap()
            .status,
        CheckLevel::Fail
    );
}
