use super::*;

#[test]
fn parse_thread_key_accepts_dm_and_threaded_conversations_and_rejects_malformed() {
    assert_eq!(
        parse_thread_key("feishu:oc_123").unwrap(),
        ThreadKey::new("feishu", "oc_123")
    );
    assert_eq!(
        parse_thread_key("feishu:oc_123:om_root_456").unwrap(),
        ThreadKey::thread("feishu", "oc_123", "om_root_456")
    );
    assert!(parse_thread_key("feishu").is_err());
    assert!(parse_thread_key(":oc_123").is_err());
    assert!(parse_thread_key("feishu:").is_err());
}

#[test]
fn load_channels_config_enforces_0600_delegates_to_channel_adapters_and_supports_hot_reload() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path();
    let channels_path = agent_dir.join("channels.json");
    let no_env = |_key: &str| -> Option<String> { None };

    // 1. No file + no env -> empty channels list.
    assert!(
        load_channels_config_with_env(agent_dir, no_env)
            .unwrap()
            .channels
            .is_empty()
    );

    // 2. Env fallback: FEISHU_APP_ID without FEISHU_APP_SECRET fails clearly.
    let missing_secret_err = match load_channels_config_with_env(agent_dir, |key| match key {
        "FEISHU_APP_ID" => Some("cli_env_1".to_owned()),
        _ => None,
    }) {
        Err(err) => err,
        Ok(_) => panic!("missing FEISHU_APP_SECRET must error"),
    };
    assert!(
        missing_secret_err.contains("FEISHU_APP_ID is set but FEISHU_APP_SECRET is missing"),
        "unexpected error: {missing_secret_err}"
    );

    // 3. Env fallback: valid FEISHU_APP_ID + FEISHU_APP_SECRET + FEISHU_DOMAIN + FEISHU_CARD_MODE.
    let env_loaded = load_channels_config_with_env(agent_dir, |key| match key {
        "FEISHU_APP_ID" => Some("cli_env_1".to_owned()),
        "FEISHU_APP_SECRET" => Some("sec_env_1".to_owned()),
        "FEISHU_DOMAIN" => Some("lark".to_owned()),
        "FEISHU_CARD_MODE" => Some("patch".to_owned()),
        _ => None,
    })
    .expect("valid env fallback");
    assert_eq!(env_loaded.channels.len(), 1);
    assert!(
        env_loaded.channels[0]
            .prepared
            .config_summary
            .contains("cli_env_1")
    );
    assert!(
        env_loaded.channels[0]
            .prepared
            .config_summary
            .contains("lark")
    );

    // 4. Valid 0600 channels.json with sibling channel section.
    fs::write(
        &channels_path,
        serde_json::to_string_pretty(&json!({
            "slack": { "enabled": false },
            "feishu": {
                "enabled": true,
                "domain": "feishu",
                "appId": "cli_file_1",
                "appSecret": "sec_file_secret_xyz"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&channels_path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let file_loaded =
        load_channels_config_with_env(agent_dir, no_env).expect("valid 0600 channels.json");
    assert_eq!(file_loaded.channels.len(), 1);
    assert!(
        file_loaded.channels[0]
            .prepared
            .config_summary
            .contains("cli_file_1")
    );

    // 5. Explicit `"enabled": false` disables channel even if FEISHU_APP_ID env is set.
    fs::write(
        &channels_path,
        serde_json::to_string_pretty(&json!({
            "feishu": {
                "enabled": false,
                "appId": "cli_disabled"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    assert!(
        load_channels_config_with_env(agent_dir, |key| match key {
            "FEISHU_APP_ID" => Some("cli_env_should_not_override".to_owned()),
            "FEISHU_APP_SECRET" => Some("sec_env".to_owned()),
            _ => None,
        })
        .expect("disabled feishu should succeed")
        .channels
        .is_empty()
    );

    // 6. channels.json without `"feishu"` key falls back cleanly to env vars.
    fs::write(&channels_path, r#"{"slack": {"enabled": false}}"#).unwrap();
    let fallback_loaded = load_channels_config_with_env(agent_dir, |key| match key {
        "FEISHU_APP_ID" => Some("cli_env_fallback".to_owned()),
        "FEISHU_APP_SECRET" => Some("sec_env_fallback".to_owned()),
        _ => None,
    })
    .expect("env fallback when feishu section absent");
    assert_eq!(fallback_loaded.channels.len(), 1);
    assert!(
        fallback_loaded.channels[0]
            .prepared
            .config_summary
            .contains("cli_env_fallback")
    );

    // 7. Unknown field inside `feishu` fails without leaking `appSecret`.
    let sentinel = "super_secret_never_leak_554433";
    fs::write(
        &channels_path,
        serde_json::to_string_pretty(&json!({
            "feishu": {
                "appId": "cli_bad",
                "appSecret": sentinel,
                "unknownKey": true
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let err = match load_channels_config_with_env(agent_dir, no_env) {
        Err(err) => err,
        Ok(_) => panic!("unknown feishu key must fail"),
    };
    assert!(!err.contains(sentinel), "error leaked appSecret: {err}");

    // 8. 0644 permissions rejected on Unix without leaking secret.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&channels_path, fs::Permissions::from_mode(0o644)).unwrap();
        let perm_err = match load_channels_config_with_env(agent_dir, no_env) {
            Err(err) => err,
            Ok(_) => panic!("0644 channels.json must be rejected"),
        };
        assert!(
            perm_err.contains("chmod 600"),
            "unexpected error: {perm_err}"
        );
        assert!(!perm_err.contains(sentinel));
    }

    // 9. Valid `daemon.permissionMode` in 0600 channels.json parses cleanly, and invalid fails.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&channels_path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    fs::write(
        &channels_path,
        serde_json::to_string_pretty(&json!({
            "daemon": { "permissionMode": "bypass" },
            "feishu": {
                "enabled": true,
                "appId": "cli_mode_1",
                "appSecret": "sec_mode_1"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let loaded = load_channels_config_with_env(agent_dir, no_env).expect("valid daemon section");
    assert_eq!(
        loaded.daemon_permission_mode,
        Some(OwnerPermissionMode::Bypass)
    );
    assert_eq!(loaded.channels.len(), 1);

    fs::write(
        &channels_path,
        serde_json::to_string_pretty(&json!({
            "daemon": { "permissionMode": "invalid-tier" }
        }))
        .unwrap(),
    )
    .unwrap();
    let bad_mode = match load_channels_config_with_env(agent_dir, no_env) {
        Err(err) => err,
        Ok(_) => panic!("invalid daemon.permissionMode must fail"),
    };
    assert!(bad_mode.contains("invalid `daemon` configuration"));

    // 10. `daemon.dreaming` section parses, defaults cleanly when omitted, validates bounds,
    //     and hot-reloads via `ChannelDiscoveryConfig::build_factories`.
    fs::write(
        &channels_path,
        serde_json::to_string_pretty(&json!({
            "daemon": {
                "permissionMode": "plan",
                "dreaming": {
                    "enabled": false,
                    "intervalMs": 120000,
                    "minIdleMs": 30000,
                    "staleCheckpointTtlMs": 86400000,
                    "maxTranscriptExcerptBytes": 8192
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let loaded_dream =
        load_channels_config_with_env(agent_dir, no_env).expect("valid daemon.dreaming");
    assert!(!loaded_dream.dreaming.enabled);
    assert_eq!(loaded_dream.dreaming.interval_ms, 120_000);
    assert_eq!(loaded_dream.dreaming.min_idle_ms, 30_000);
    assert_eq!(loaded_dream.dreaming.stale_checkpoint_ttl_ms, 86_400_000);
    assert_eq!(loaded_dream.dreaming.max_transcript_excerpt_bytes, 8_192);

    let shared_perm = Arc::new(RwLock::new(PermissionConfig::default()));
    let perm_reload_epoch = Arc::new(AtomicU64::new(0));
    let shared_dream = Arc::new(RwLock::new(DreamingConfig::default()));
    let shared_wiki = Arc::new(RwLock::new(
        WikiMemoryConfig::default_for_agent_dir(agent_dir).unwrap(),
    ));
    let discovery = ChannelDiscoveryConfig {
        cwd: agent_dir.to_path_buf(),
        agent_dir: agent_dir.to_path_buf(),
        project_trusted: false,
        explicit_native_plugins: Vec::new(),
        webhook_addr: None,
        webhook_secret: None,
        permission_mode_override: None,
        shared_permission_config: Arc::clone(&shared_perm),
        permission_config_reload_epoch: Arc::clone(&perm_reload_epoch),
        shared_dreaming_config: Arc::clone(&shared_dream),
        shared_wiki_config: Arc::clone(&shared_wiki),
        tracked_webhooks: Arc::new(Mutex::new(Vec::new())),
        tracked_channels: Arc::new(Mutex::new(Vec::new())),
        staged_reload: Arc::new(Mutex::new(None)),
        log_writer: None,
    };
    discovery
        .build_factories(&PrepareContext::default())
        .expect("initial build_factories");
    assert_eq!(perm_reload_epoch.load(Ordering::Acquire), 1);
    assert!(!shared_dream.read().unwrap().enabled);
    assert_eq!(shared_dream.read().unwrap().interval_ms, 120_000);

    fs::write(
        &channels_path,
        serde_json::to_string_pretty(&json!({
            "daemon": {
                "dreaming": {
                    "enabled": true,
                    "intervalMs": 3600000
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    discovery
        .build_factories(&PrepareContext::default())
        .expect("hot-reload build_factories");
    assert_eq!(perm_reload_epoch.load(Ordering::Acquire), 2);
    assert!(shared_dream.read().unwrap().enabled);
    assert_eq!(shared_dream.read().unwrap().interval_ms, 3_600_000);

    fs::write(
        &channels_path,
        r#"{"daemon":{"dreaming":{"intervalMs":-1}}}"#,
    )
    .unwrap();
    let bad_dream = discovery
        .build_factories(&PrepareContext::default())
        .err()
        .expect("negative intervalMs must fail atomically");
    assert!(bad_dream.contains("invalid `daemon` configuration"));
    assert_eq!(perm_reload_epoch.load(Ordering::Acquire), 2);
    assert_eq!(shared_dream.read().unwrap().interval_ms, 3_600_000);
}

#[test]
fn test_daemon_reload_rolls_back_atomically_on_invalid_memory_json() {
    let dir = tempfile::tempdir().unwrap();
    let agent_dir = dir.path();
    let memory_path = agent_dir.join("memory.json");
    fs::write(
        &memory_path,
        serde_json::to_string_pretty(&json!({
            "version": 1,
            "enabled": true,
            "provider": "wiki",
            "providers": {
                "wiki": {
                    "dreaming": {
                        "maxParallelAnalyzers": 4,
                        "intervalMs": 240000
                    }
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let shared_perm = Arc::new(RwLock::new(PermissionConfig::default()));
    let perm_reload_epoch = Arc::new(AtomicU64::new(0));
    let shared_dream = Arc::new(RwLock::new(DreamingConfig::default()));
    let shared_wiki = Arc::new(RwLock::new(
        WikiMemoryConfig::default_for_agent_dir(agent_dir).unwrap(),
    ));
    let discovery = ChannelDiscoveryConfig {
        cwd: agent_dir.to_path_buf(),
        agent_dir: agent_dir.to_path_buf(),
        project_trusted: false,
        explicit_native_plugins: Vec::new(),
        webhook_addr: None,
        webhook_secret: None,
        permission_mode_override: None,
        shared_permission_config: Arc::clone(&shared_perm),
        permission_config_reload_epoch: Arc::clone(&perm_reload_epoch),
        shared_dreaming_config: Arc::clone(&shared_dream),
        shared_wiki_config: Arc::clone(&shared_wiki),
        tracked_webhooks: Arc::new(Mutex::new(Vec::new())),
        tracked_channels: Arc::new(Mutex::new(Vec::new())),
        staged_reload: Arc::new(Mutex::new(None)),
        log_writer: None,
    };

    discovery
        .build_factories(&PrepareContext::default())
        .expect("valid memory.json should load");
    assert_eq!(
        shared_wiki.read().unwrap().dreaming.max_parallel_analyzers,
        4
    );
    assert_eq!(shared_dream.read().unwrap().interval_ms, 240_000);

    fs::write(
        &memory_path,
        r#"{"version":1,"enabled":true,"provider":"wiki","providers":{"wiki":{"dreaming":{"maxParallelAnalyzers":99}}}}"#,
    )
    .unwrap();
    let err = discovery
        .build_factories(&PrepareContext::default())
        .err()
        .expect("invalid memory.json must fail atomically");
    assert!(err.contains("maxParallelAnalyzers"));
    assert_eq!(
        shared_wiki.read().unwrap().dreaming.max_parallel_analyzers,
        4
    );
    assert_eq!(shared_dream.read().unwrap().interval_ms, 240_000);
}

#[test]
fn test_channels_json_legacy_dreaming_explicit_presence_preserves_subhour_ms() {
    let dir = tempfile::tempdir().unwrap();
    let channels_path = dir.path().join(CHANNELS_CONFIG_FILE_NAME);
    fs::write(
        &channels_path,
        r#"{"daemon":{"dreaming":{"intervalMs":120000,"minIdleMs":5000}}}"#,
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&channels_path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let loaded = load_channels_config(dir.path()).unwrap();
    let wiki_cfg = load_wiki_memory_config(dir.path(), loaded.dreaming_fallback.as_ref()).unwrap();
    assert_eq!(wiki_cfg.dreaming.interval_ms, 120_000);
    assert_eq!(wiki_cfg.dreaming.min_idle_ms, 5_000);
}

#[test]
fn validates_remote_gateway_start_options() {
    let half_tls = RemoteStartOptions {
        addr: Some("127.0.0.1:0".parse().unwrap()),
        tls_cert: Some(PathBuf::from("/tmp/cert.pem")),
        tls_key: None,
        ..Default::default()
    };
    assert!(half_tls.validate().is_err());

    let orphan_route = RemoteStartOptions {
        addr: None,
        routes: vec!["https://example.ts.net".to_owned()],
        ..Default::default()
    };
    assert!(orphan_route.validate().is_err());

    let conflicting_tls = RemoteStartOptions {
        addr: Some("127.0.0.1:0".parse().unwrap()),
        tls_cert: Some(PathBuf::from("/tmp/cert.pem")),
        tls_key: Some(PathBuf::from("/tmp/key.pem")),
        tls_auto: true,
        ..Default::default()
    };
    assert!(conflicting_tls.validate().is_err());
}

#[test]
fn collect_known_secrets_redacts_catalog_provider_env_vars_and_models_json_refs() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("models.json"),
        serde_json::json!({
            "providers": {
                "custom-env": {
                    "baseUrl": "https://api.example.com/v1",
                    "apiKey": "${CUSTOM_GATEWAY_TOKEN}",
                    "headers": {
                        "X-Extra-Auth": "Bearer $EXTRA_HEADER_SECRET"
                    }
                },
                "custom-name": {
                    "baseUrl": "https://api.example.com/v1",
                    "apiKey": "NAMED_PROVIDER_KEY"
                },
                "custom-inline": {
                    "baseUrl": "https://api.example.com/v1",
                    "apiKey": "sk-inline-secret-value"
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let env_map = std::collections::HashMap::from([
        ("ANTHROPIC_API_KEY", "sk-ant-secret-1"),
        ("GEMINI_API_KEY", "gem-secret-2"),
        ("OPENROUTER_API_KEY", "or-secret-3"),
        ("PI_API_KEY_OVERRIDE", "override-secret-4"),
        ("GITHUB_TOKEN", "ghp-secret-5"),
        ("CUSTOM_GATEWAY_TOKEN", "gw-secret-6"),
        ("EXTRA_HEADER_SECRET", "hdr-secret-7"),
        ("NAMED_PROVIDER_KEY", "named-secret-8"),
        ("TYPESAFE_API_KEY", "ts-secret-9"),
        ("CEREBRAS_API_KEY", "csk-secret-10"),
        ("NVIDIA_API_KEY", "nvapi-secret-11"),
        ("FIREWORKS_API_KEY", "fw-secret-12"),
        ("TOGETHER_API_KEY", "tog-secret-13"),
    ]);

    let secrets = collect_known_secrets_with_env(dir.path(), None, None, |key| {
        env_map.get(key).map(|v| (*v).to_owned())
    });

    for expected in [
        "sk-ant-secret-1",
        "gem-secret-2",
        "or-secret-3",
        "override-secret-4",
        "ghp-secret-5",
        "gw-secret-6",
        "hdr-secret-7",
        "named-secret-8",
        "ts-secret-9",
        "csk-secret-10",
        "nvapi-secret-11",
        "fw-secret-12",
        "tog-secret-13",
        "sk-inline-secret-value",
    ] {
        assert!(
            secrets.iter().any(|s| s == expected),
            "expected `{expected}` in collected secrets: {secrets:?}"
        );
    }
}
