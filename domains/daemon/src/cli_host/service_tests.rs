use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::{DaemonError, OwnerPermissionMode};

use super::super::service_platform::{
    detect_channel_env_secret_warnings_with_env, extract_launchd_program_arg0,
    extract_systemd_exec_start_bin,
};
use super::{
    ServiceInstallParams, ServiceSpec, clear_service_error, handle_service_managed_exit,
    parse_linger_status, read_service_error, render_launchd_plist, render_systemd_unit,
    service_error_path, write_private_service_file, write_service_error,
};

#[test]
fn service_spec_uses_canonical_name_for_default_and_8_hex_hash_for_custom_agent_dir() {
    let home = PathBuf::from("/Users/alice");
    let default_agent = home.join(".pi/agent");

    let default_spec = ServiceSpec::for_agent_dir_with_roots(
        &default_agent,
        Some(&default_agent),
        Some(&home),
        None,
    );
    assert!(default_spec.is_default_instance);
    assert_eq!(default_spec.label, "io.pi-rs.daemon");
    assert_eq!(default_spec.systemd_unit_name, "pi-daemon.service");
    assert_eq!(
        default_spec.plist_path,
        home.join("Library/LaunchAgents/io.pi-rs.daemon.plist")
    );
    assert_eq!(
        default_spec.systemd_unit_path,
        home.join(".config/systemd/user/pi-daemon.service")
    );

    let default_with_slash =
        ServiceSpec::for_agent_dir(&home.join(".pi/./agent/"), Some(&default_agent));
    assert_eq!(default_with_slash.label, "io.pi-rs.daemon");
    assert_eq!(default_with_slash.systemd_unit_name, "pi-daemon.service");

    let custom_a = Path::new("/Users/alice/work/agent-a");
    let custom_b = Path::new("/Users/alice/work/agent-b");
    let spec_a = ServiceSpec::for_agent_dir(custom_a, Some(&default_agent));
    let spec_b = ServiceSpec::for_agent_dir(custom_b, Some(&default_agent));

    assert!(!spec_a.is_default_instance);
    assert!(!spec_b.is_default_instance);
    assert!(spec_a.label.starts_with("io.pi-rs.daemon."));
    let suffix_a = spec_a.label.strip_prefix("io.pi-rs.daemon.").unwrap();
    assert_eq!(suffix_a.len(), 8);
    assert!(suffix_a.chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(
        spec_a.systemd_unit_name,
        format!("pi-daemon-{suffix_a}.service")
    );
    assert_ne!(spec_a.label, spec_b.label);
    assert_ne!(spec_a.systemd_unit_name, spec_b.systemd_unit_name);
    assert_ne!(spec_a.plist_path, spec_b.plist_path);
    assert_ne!(spec_a.systemd_unit_path, spec_b.systemd_unit_path);
}

#[test]
fn render_launchd_plist_escapes_xml_paths_with_spaces_and_never_embeds_secrets() {
    let exe = PathBuf::from("/Applications/My Pi & Friends <v2>/bin/pi");
    let agent_dir = PathBuf::from("/Users/A & B/my pi <agent>");
    let default_agent = PathBuf::from("/Users/A & B/.pi/agent");
    let spec = ServiceSpec::for_agent_dir(&agent_dir, Some(&default_agent));

    let mut env_vars = BTreeMap::new();
    env_vars.insert("PATH".to_owned(), "/usr/local/bin:/usr/bin".to_owned());
    env_vars.insert("HOME".to_owned(), "/Users/A & B".to_owned());
    env_vars.insert("LANG".to_owned(), "en_US.UTF-8".to_owned());
    env_vars.insert("FEISHU_APP_SECRET".to_owned(), "sec123".to_owned());
    env_vars.insert("PI_DAEMON_WEBHOOK_SECRET".to_owned(), "wh123".to_owned());
    env_vars.insert("OPENAI_API_KEY".to_owned(), "sk-abc".to_owned());

    let params = ServiceInstallParams {
        spec,
        executable_path: exe.clone(),
        executable_prefix_args: Vec::new(),
        agent_dir,
        permission_mode: Some(OwnerPermissionMode::Bypass),
        idle_ttl_ms: Some(120_000),
        env_vars,
    };

    let plist = render_launchd_plist(&params);
    assert!(plist.contains("--service-managed"), "plist: {plist}");
    assert!(
        plist.contains("<key>ThrottleInterval</key><integer>30</integer>"),
        "plist: {plist}"
    );
    assert!(
        plist.contains("<key>SuccessfulExit</key><false/>"),
        "plist: {plist}"
    );
    assert!(
        plist.contains("/Applications/My Pi &amp; Friends &lt;v2&gt;/bin/pi"),
        "executable XML escaping failed: {plist}"
    );
    assert!(
        plist.contains("/Users/A &amp; B/my pi &lt;agent&gt;"),
        "agent_dir XML escaping failed: {plist}"
    );
    assert!(plist.contains("<key>PATH</key>"));
    assert!(plist.contains("<key>HOME</key>"));
    assert!(plist.contains("<key>LANG</key>"));
    assert!(plist.contains("<key>PI_AGENT_DIR</key>"));
    assert!(plist.contains("--permission-mode"));
    assert!(plist.contains("<string>bypass</string>"));
    assert!(plist.contains("--idle-ttl-ms"));
    assert!(plist.contains("<string>120000</string>"));
    assert!(!plist.contains("daemon.log"));
    assert_eq!(extract_launchd_program_arg0(&plist), Some(exe));

    for forbidden in [
        "sec123",
        "wh123",
        "sk-abc",
        "FEISHU_APP_SECRET",
        "PI_DAEMON_WEBHOOK_SECRET",
        "OPENAI_API_KEY",
    ] {
        assert!(
            !plist.contains(forbidden),
            "plist must NEVER contain {forbidden}: {plist}"
        );
    }
}

#[test]
fn render_systemd_unit_quotes_paths_with_spaces_includes_restart_prevent_exit_status_and_omits_secrets()
 {
    let exe = PathBuf::from("/opt/my pi/bin/pi");
    let agent_dir = PathBuf::from("/home/A & B/my pi agent");
    let default_agent = PathBuf::from("/home/A & B/.pi/agent");
    let spec = ServiceSpec::for_agent_dir(&agent_dir, Some(&default_agent));

    let mut env_vars = BTreeMap::new();
    env_vars.insert("PATH".to_owned(), "/usr/local/bin:/usr/bin".to_owned());
    env_vars.insert("HOME".to_owned(), "/home/A & B".to_owned());
    env_vars.insert("LANG".to_owned(), "en_US.UTF-8".to_owned());
    env_vars.insert("FEISHU_APP_SECRET".to_owned(), "sec123".to_owned());
    env_vars.insert("PI_DAEMON_WEBHOOK_SECRET".to_owned(), "wh123".to_owned());
    env_vars.insert("OPENAI_API_KEY".to_owned(), "sk-abc".to_owned());

    let params = ServiceInstallParams {
        spec,
        executable_path: exe.clone(),
        executable_prefix_args: Vec::new(),
        agent_dir,
        permission_mode: Some(OwnerPermissionMode::Auto),
        idle_ttl_ms: Some(300_000),
        env_vars,
    };

    let unit = render_systemd_unit(&params);
    assert!(
        unit.contains("RestartPreventExitStatus=64 75 77 78"),
        "unit: {unit}"
    );
    assert!(unit.contains("Restart=on-failure"), "unit: {unit}");
    assert!(unit.contains("RestartSec=3"), "unit: {unit}");
    assert!(
        unit.contains(
            "ExecStart=\"/opt/my pi/bin/pi\" --agent-dir \"/home/A & B/my pi agent\" daemon run"
        ),
        "ExecStart quoting failed: {unit}"
    );
    assert!(unit.contains("--permission-mode auto"));
    assert!(unit.contains("--idle-ttl-ms 300000"));
    assert!(!unit.contains("--service-managed"));
    assert!(!unit.contains("daemon.log"));
    assert_eq!(extract_systemd_exec_start_bin(&unit), Some(exe));

    for forbidden in [
        "sec123",
        "wh123",
        "sk-abc",
        "FEISHU_APP_SECRET",
        "PI_DAEMON_WEBHOOK_SECRET",
        "OPENAI_API_KEY",
    ] {
        assert!(
            !unit.contains(forbidden),
            "systemd unit must NEVER contain {forbidden}: {unit}"
        );
    }
}

#[test]
fn write_private_service_file_refuses_symlinks_and_sets_0600() {
    let temp = tempfile::tempdir().unwrap();
    let target = temp.path().join("service.plist");
    write_private_service_file(&target, "<plist>ok</plist>\n")
        .expect("write regular private service file");
    assert_eq!(fs::read_to_string(&target).unwrap(), "<plist>ok</plist>\n");

    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let mode = fs::symlink_metadata(&target).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        fs::set_permissions(&target, fs::Permissions::from_mode(0o644)).unwrap();
        write_private_service_file(&target, "<plist>updated</plist>\n")
            .expect("overwrite regular file");
        let updated_mode = fs::symlink_metadata(&target).unwrap().permissions().mode() & 0o777;
        assert_eq!(updated_mode, 0o600);

        let real_victim = temp.path().join("victim.txt");
        fs::write(&real_victim, "untouched").unwrap();
        let live_link = temp.path().join("live-link.plist");
        symlink(&real_victim, &live_link).unwrap();
        let err = write_private_service_file(&live_link, "overwrite attempt")
            .expect_err("live symlink must be refused");
        assert!(
            err.contains("symlink") || err.contains("symbolic link"),
            "{err}"
        );
        assert_eq!(fs::read_to_string(&real_victim).unwrap(), "untouched");

        let dangling_link = temp.path().join("dangling.plist");
        symlink(temp.path().join("does-not-exist"), &dangling_link).unwrap();
        let dangling_err = write_private_service_file(&dangling_link, "overwrite attempt")
            .expect_err("dangling symlink must be refused");
        assert!(
            dangling_err.contains("symlink") || dangling_err.contains("symbolic link"),
            "{dangling_err}"
        );
    }
}

#[test]
fn service_managed_fatal_exit_writes_redacted_service_error_and_exits_zero_then_clears_on_recovery()
{
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = fs::canonicalize(temp.path()).unwrap().join("agent");
    fs::create_dir_all(&agent_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&agent_dir, fs::Permissions::from_mode(0o700)).unwrap();
    }

    let secrets = vec!["sec_top_secret_999".to_owned()];

    for err in [
        DaemonError::InvalidInput("bad channels.json with sec_top_secret_999".to_owned()),
        DaemonError::AlreadyRunning {
            lock_path: agent_dir.join("daemon/daemon.lock"),
        },
        DaemonError::InsecurePath("permissions 0644 on sec_top_secret_999".to_owned()),
        DaemonError::FatalStorage("corrupt sqlite db Bearer tok_xyz".to_owned()),
    ] {
        let code = handle_service_managed_exit(&agent_dir, &err, &secrets);
        assert_eq!(
            code, 0,
            "fatal error {err:?} must return 0 under --service-managed"
        );
        let err_path = service_error_path(&agent_dir);
        assert!(err_path.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::symlink_metadata(&err_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        let recorded = read_service_error(&agent_dir).expect("service-error.txt must be readable");
        assert!(!recorded.contains("sec_top_secret_999"));
        assert!(!recorded.contains("tok_xyz"));
        assert!(
            recorded.contains("<redacted>") || matches!(err, DaemonError::AlreadyRunning { .. })
        );
    }

    clear_service_error(&agent_dir).unwrap();
    assert!(read_service_error(&agent_dir).is_none());
    let transient_code = handle_service_managed_exit(
        &agent_dir,
        &DaemonError::TransientStorage("busy lock".to_owned()),
        &secrets,
    );
    assert_ne!(transient_code, 0);
    assert!(read_service_error(&agent_dir).is_none());

    let _ = handle_service_managed_exit(
        &agent_dir,
        &DaemonError::InvalidInput("broken config".to_owned()),
        &secrets,
    );
    assert!(service_error_path(&agent_dir).exists());
    clear_service_error(&agent_dir).unwrap();
    assert!(!service_error_path(&agent_dir).exists());
    assert!(read_service_error(&agent_dir).is_none());
}

#[test]
fn parse_linger_status_detects_no_and_emits_loginctl_hint() {
    let disabled = parse_linger_status("Linger=no\n", "alice").expect("parse Linger=no");
    assert!(!disabled.enabled);
    let hint = disabled.remediation.expect("must emit loginctl hint");
    assert!(
        hint.contains("loginctl enable-linger alice"),
        "unexpected hint: {hint}"
    );

    let enabled = parse_linger_status("Linger=yes\n", "alice").expect("parse Linger=yes");
    assert!(enabled.enabled);
    assert!(enabled.remediation.is_none());

    assert!(parse_linger_status("Other=1\n", "alice").is_none());
}

#[test]
fn extractors_roundtrip_special_characters_and_systemd_quotes() {
    let exe = PathBuf::from("/Applications/Pi & Co <v2> 'test' $100 %u/bin/pi");
    let agent_dir = PathBuf::from("/Users/A & B/agent <1>");
    let spec = ServiceSpec::for_agent_dir(&agent_dir, None);
    let params = ServiceInstallParams {
        spec,
        executable_path: exe.clone(),
        executable_prefix_args: Vec::new(),
        agent_dir,
        permission_mode: None,
        idle_ttl_ms: None,
        env_vars: BTreeMap::new(),
    };

    let plist = render_launchd_plist(&params);
    assert_eq!(extract_launchd_program_arg0(&plist), Some(exe.clone()));

    let unit = render_systemd_unit(&params);
    assert!(unit.contains("$$100"));
    assert!(unit.contains("%%u"));
    assert_eq!(extract_systemd_exec_start_bin(&unit), Some(exe));
}

#[test]
fn write_service_error_refuses_root_and_symlink_daemon_dir() {
    assert!(write_service_error(Path::new("/"), "boom", &[]).is_err());
    assert!(write_service_error(Path::new("../escape"), "boom", &[]).is_err());

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent = root.join("agent");
        let real_dir = root.join("real-target");
        fs::create_dir_all(&agent).unwrap();
        fs::create_dir_all(&real_dir).unwrap();
        symlink(&real_dir, agent.join("daemon")).unwrap();

        let err = write_service_error(&agent, "should not traverse", &[])
            .expect_err("symlinked daemon dir must be refused");
        assert!(err.contains("symlink"), "{err}");
        assert!(!real_dir.join("service-error.txt").exists());
    }
}

#[cfg(unix)]
#[test]
fn write_read_clear_service_error_refuses_trailing_slash_leaf_symlink() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let real_target = root.join("real-agent-target");
    fs::create_dir_all(&real_target).unwrap();

    let link_agent = root.join("link-agent");
    symlink(&real_target, &link_agent).unwrap();
    let trailing_slash_link = PathBuf::from(format!("{}/", link_agent.display()));
    let dot_link = link_agent.join(".");

    for candidate in [&trailing_slash_link, &dot_link] {
        let err = write_service_error(candidate, "should not traverse", &[])
            .expect_err("trailing-slash or `.` leaf symlink must be refused");
        assert!(err.contains("symlink"), "{err}");
        assert!(
            !real_target.join("daemon").exists(),
            "must not create daemon/ inside symlink target for {}",
            candidate.display()
        );

        let clear_err = clear_service_error(candidate)
            .expect_err("clear_service_error must refuse trailing-slash leaf symlink");
        assert!(clear_err.contains("symlink"), "{clear_err}");
        assert!(read_service_error(candidate).is_none());
    }

    write_service_error(&real_target, "real error", &[]).unwrap();
    assert!(read_service_error(&trailing_slash_link).is_none());
    let clear_err = clear_service_error(&trailing_slash_link)
        .expect_err("clear_service_error must not remove through trailing-slash symlink");
    assert!(clear_err.contains("symlink"), "{clear_err}");
    assert!(
        service_error_path(&real_target).exists(),
        "target service-error.txt must remain intact"
    );
}

#[cfg(unix)]
#[test]
fn write_read_clear_service_error_refuses_existing_dir_under_symlinked_ancestor() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let real_parent = root.join("real-parent");
    let existing_agent = real_parent.join("agent");
    fs::create_dir_all(&existing_agent).unwrap();

    let sym_parent = root.join("sym-parent");
    symlink(&real_parent, &sym_parent).unwrap();

    let existing_under_symlink = sym_parent.join("agent");
    assert!(existing_under_symlink.is_dir());

    let err = write_service_error(&existing_under_symlink, "should not traverse", &[])
        .expect_err("existing agent_dir under symlinked ancestor must be refused");
    assert!(err.contains("symlink"), "{err}");
    assert!(
        !existing_agent.join("daemon").exists(),
        "must not create daemon/ inside symlinked ancestor target"
    );

    let clear_err = clear_service_error(&existing_under_symlink)
        .expect_err("clear_service_error must refuse existing dir under symlinked ancestor");
    assert!(clear_err.contains("symlink"), "{clear_err}");

    write_service_error(&existing_agent, "real error", &[]).unwrap();
    assert!(read_service_error(&existing_under_symlink).is_none());
    assert!(service_error_path(&existing_agent).exists());
}

#[test]
fn detect_channel_env_secret_warnings_checks_channels_json_and_env() {
    let temp = tempfile::tempdir().unwrap();
    let agent = temp.path();
    let no_env = |_: &str| None;
    let with_feishu_env = |k: &str| (k == "FEISHU_APP_SECRET").then(|| "sec_shell_val".to_owned());

    assert!(detect_channel_env_secret_warnings_with_env(agent, no_env).is_empty());
    let env_warns = detect_channel_env_secret_warnings_with_env(agent, with_feishu_env);
    assert_eq!(env_warns.len(), 1);
    assert!(env_warns[0].contains("channels.json"));

    fs::write(
        agent.join("channels.json"),
        r#"{"feishu":{"enabled":true,"appId":"cli_1","appSecretEnv":"FEISHU_APP_SECRET"}}"#,
    )
    .unwrap();
    let app_secret_env_warns = detect_channel_env_secret_warnings_with_env(agent, no_env);
    assert_eq!(app_secret_env_warns.len(), 1);
    assert!(app_secret_env_warns[0].contains("appSecretEnv"));

    fs::write(
        agent.join("channels.json"),
        r#"{"feishu":{"enabled":true,"appId":"cli_1","appSecret":"inline_sec"}}"#,
    )
    .unwrap();
    assert!(detect_channel_env_secret_warnings_with_env(agent, with_feishu_env).is_empty());
}
