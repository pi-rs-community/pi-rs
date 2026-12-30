//! Integration tests for parent-bound `pi --mode jsonrpc-mux` stdio server,
//! Node `console.log` `stdout` isolation, and bounded `stdin` EOF cleanup.

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use pi_session_store::{LeaseHolderKind, SqliteSessionRepo};
use serde_json::{Value, json};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn pi_binary() -> PathBuf {
    if let Ok(path) = std::env::var("CARGO_BIN_EXE_pi") {
        let p = PathBuf::from(path);
        if p.is_file() {
            return p;
        }
    }
    let bin_name = if cfg!(windows) { "pi.exe" } else { "pi" };
    let target_debug = repo_root().join("target/debug").join(bin_name);
    static BUILD_PI_ONCE: std::sync::Once = std::sync::Once::new();
    BUILD_PI_ONCE.call_once(|| {
        if !target_debug.is_file() {
            let status = Command::new("cargo")
                .current_dir(repo_root())
                .args(["build", "-p", "pi-cli", "--bin", "pi"])
                .status()
                .expect("run cargo build -p pi-cli --bin pi");
            assert!(status.success(), "cargo build -p pi-cli --bin pi failed");
        }
    });
    if target_debug.is_file() {
        return target_debug;
    }
    panic!(
        "expected built `pi` binary at {} (run `cargo build -p pi-cli --bin pi` first)",
        target_debug.display()
    );
}

fn spawn_pi_jsonrpc_mux(root: &Path, extra_args: &[&str]) -> Child {
    let mut cmd = Command::new(pi_binary());
    cmd.args([
        "--mode",
        "jsonrpc-mux",
        "--cwd",
        &root.to_string_lossy(),
        "--agent-dir",
        &root.to_string_lossy(),
        "--offline",
        "--approve",
    ])
    .args(extra_args)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    cmd.spawn().expect("failed to spawn pi --mode jsonrpc-mux")
}

fn rpc_call(
    stdin: &mut impl Write,
    stdout: &mut BufReader<std::process::ChildStdout>,
    id: u64,
    method: &str,
    params: Value,
) -> Value {
    let frame = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    });
    writeln!(stdin, "{}", serde_json::to_string(&frame).unwrap()).unwrap();
    stdin.flush().unwrap();

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut line = String::new();
    loop {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for JSON-RPC response id={id} method={method}"
        );
        line.clear();
        let read = stdout.read_line(&mut line).unwrap();
        assert!(
            read > 0,
            "EOF on stdout while waiting for JSON-RPC response id={id} method={method}"
        );
        let parsed: Value = serde_json::from_str(line.trim()).unwrap_or_else(|err| {
            panic!("stdout contained non-JSON-RPC line ({err}): {line:?}");
        });
        assert_eq!(
            parsed["jsonrpc"], "2.0",
            "every stdout frame must be JSON-RPC 2.0: {parsed}"
        );
        if parsed.get("id").and_then(Value::as_u64) == Some(id) {
            return parsed;
        }
    }
}

fn wait_with_timeout(mut child: Child, timeout: Duration) -> std::process::Output {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(_status) = child.try_wait().unwrap() {
            return child.wait_with_output().unwrap();
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let output = child.wait_with_output().unwrap();
            panic!(
                "child did not exit within {} ms; stderr={}",
                timeout.as_millis(),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn assert_no_active_sqlite_leases(db_path: &Path, session_id: &str) {
    if !db_path.is_file() {
        return;
    }
    let repo = SqliteSessionRepo::open_with_lease_owner(
        db_path,
        None,
        LeaseHolderKind::Cli,
        "lease-verifier",
        60_000,
    )
    .unwrap();
    let active = repo.active_lease(session_id).unwrap();
    assert!(
        active.is_none(),
        "expected zero lingering SQLite lease for {session_id}, found {active:?}"
    );
}

#[test]
fn jsonrpc_mux_native_handles_initialize_crud_cold_history_and_eof_cleanup() {
    let temp = tempfile::tempdir().unwrap();
    let mut child = spawn_pi_jsonrpc_mux(temp.path(), &["--no-extensions"]);
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    let init = rpc_call(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
            "protocolVersion": 1,
            "clientInfo": { "name": "test", "version": "1.0" }
        }),
    );
    assert_eq!(init["result"]["runtimeMode"], "mux");
    assert_eq!(init["result"]["capabilities"]["coldHistory"], true);

    let created = rpc_call(
        &mut stdin,
        &mut stdout,
        2,
        "session/create",
        json!({ "cwd": temp.path() }),
    );
    let sid = created["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_owned();

    let sub = rpc_call(
        &mut stdin,
        &mut stdout,
        3,
        "session/subscribe",
        json!({ "sessionId": sid }),
    );
    assert_eq!(sub["result"]["sessionId"], sid);

    let hist = rpc_call(
        &mut stdin,
        &mut stdout,
        4,
        "session/getHistory",
        json!({ "sessionId": sid, "includeTree": true }),
    );
    assert_eq!(hist["result"]["sessionId"], sid);
    assert_eq!(hist["result"]["isLive"], true);

    drop(stdin);
    drop(stdout);
    let output = wait_with_timeout(child, Duration::from_millis(1500));
    assert!(
        output.status.success(),
        "expected clean exit 0 on stdin EOF, got {:?}; stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    assert_no_active_sqlite_leases(&temp.path().join("sessions.db"), &sid);
}

#[test]
fn jsonrpc_mux_isolates_js_extension_console_log_from_stdout_and_cleans_up_on_eof() {
    let pi_js = repo_root().join("packages/pi/dist/bin/pi.js");
    assert!(
        pi_js.is_file(),
        "expected built JS host entrypoint at {} (run `npm --prefix packages/pi run build`)",
        pi_js.display()
    );

    let temp = tempfile::tempdir().unwrap();
    let ext = temp.path().join("noisy.js");
    std::fs::write(
        &ext,
        r#"import fs from "node:fs";
           console.log("NOISY_LOAD_LINE\n{broken_json");
           fs.writeSync(1, "NOISY_RAW_FD1_LINE\n");
           export default function(pi) {
             pi.registerCommand("ping", { description: "p", handler: async () => { console.log("NOISY_CMD"); } });
           }"#,
    )
    .unwrap();

    // Spawn the native `pi --mode jsonrpc-mux` binary (without `--no-extensions`) to verify
    // both automatic Node JS host handoff and POSIX/Node stdout isolation.
    let mut child = spawn_pi_jsonrpc_mux(temp.path(), &[]);

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    let init = rpc_call(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
            "protocolVersion": 1,
            "clientInfo": { "name": "test", "version": "1.0" }
        }),
    );
    assert_eq!(init["result"]["runtimeMode"], "mux");
    assert_eq!(init["result"]["capabilities"]["jsPluginHost"], true);

    let created = rpc_call(
        &mut stdin,
        &mut stdout,
        2,
        "session/create",
        json!({
            "cwd": temp.path(),
            "extensions": [ext]
        }),
    );
    let sid = created["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_owned();
    let _sub = rpc_call(
        &mut stdin,
        &mut stdout,
        3,
        "session/subscribe",
        json!({ "sessionId": sid }),
    );

    drop(stdin);
    drop(stdout);
    let output = wait_with_timeout(child, Duration::from_millis(1500));
    assert!(
        output.status.success(),
        "expected clean exit 0 on stdin EOF, got {:?}; stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("NOISY_LOAD_LINE"),
        "expected JS console.log to be routed to stderr, got stderr={stderr:?}"
    );
    assert!(
        stderr.contains("NOISY_RAW_FD1_LINE"),
        "expected raw fd 1 write to be routed to stderr, got stderr={stderr:?}"
    );
    assert_no_active_sqlite_leases(&temp.path().join("sessions.db"), &sid);
}

#[test]
fn jsonrpc_mux_aborts_running_shell_and_clears_lease_on_stdin_eof() {
    let temp = tempfile::tempdir().unwrap();
    let mut child = spawn_pi_jsonrpc_mux(temp.path(), &["--no-extensions"]);
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    let init = rpc_call(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
            "protocolVersion": 1,
            "clientInfo": { "name": "test", "version": "1.0" }
        }),
    );
    assert_eq!(init["result"]["runtimeMode"], "mux");

    let created = rpc_call(
        &mut stdin,
        &mut stdout,
        2,
        "session/create",
        json!({ "cwd": temp.path() }),
    );
    let sid = created["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_owned();
    let _sub = rpc_call(
        &mut stdin,
        &mut stdout,
        3,
        "session/subscribe",
        json!({ "sessionId": sid }),
    );

    // Start a long-running shell command (`sleep 30`) and drop stdin mid-execution without waiting.
    let bash_req = json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "turn/bash",
        "params": {
            "sessionId": sid,
            "command": "sleep 30"
        }
    });
    writeln!(stdin, "{}", serde_json::to_string(&bash_req).unwrap()).unwrap();
    stdin.flush().unwrap();
    std::thread::sleep(Duration::from_millis(200));

    drop(stdin);
    drop(stdout);
    let output = wait_with_timeout(child, Duration::from_millis(1500));
    assert!(
        output.status.success(),
        "expected clean exit 0 after aborting active shell on stdin EOF, got {:?}; stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    assert_no_active_sqlite_leases(&temp.path().join("sessions.db"), &sid);
}

#[test]
fn jsonrpc_mux_js_host_streams_large_get_history_over_nonblocking_stdout_pipe() {
    let pi_js = repo_root().join("packages/pi/dist/bin/pi.js");
    assert!(
        pi_js.is_file(),
        "expected built JS host entrypoint at {}",
        pi_js.display()
    );

    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("sessions.db");
    let large_body = "x".repeat(256 * 1024);
    let sid = "019c0000-0000-7000-8000-00000000beef";
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            use pi_core::{Message, UserMessage};
            use pi_session::{SessionHeader, SessionRepository, SessionState};

            let repo = SqliteSessionRepo::open(&db_path, None).unwrap();
            let mut header = SessionHeader::new(sid);
            header.metadata = Some(
                serde_json::value::RawValue::from_string(
                    json!({ "cwd": temp.path().to_string_lossy() }).to_string(),
                )
                .unwrap()
                .into(),
            );
            let mut journal = repo.create(&header).await.unwrap();
            let state = SessionState::new();
            let (_, batch) = state
                .prepare_append_message(Message::user(UserMessage::text(
                    large_body.clone(),
                    1_798_500_000_000,
                )))
                .unwrap();
            journal
                .materialize(&header, batch.mutations())
                .await
                .unwrap();
        });

    // Spawn without `--no-extensions` so Node JS host runs (setting O_NONBLOCK on stdout fd 1).
    let mut child = spawn_pi_jsonrpc_mux(temp.path(), &[]);
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    let init = rpc_call(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
            "protocolVersion": 1,
            "clientInfo": { "name": "test", "version": "1.0" }
        }),
    );
    assert_eq!(init["result"]["runtimeMode"], "mux");
    assert_eq!(init["result"]["capabilities"]["jsPluginHost"], true);

    let frame = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "session/getHistory",
        "params": { "sessionId": sid, "includeTree": true }
    });
    writeln!(stdin, "{}", serde_json::to_string(&frame).unwrap()).unwrap();
    stdin.flush().unwrap();

    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut line = String::new();
        let res = stdout.read_line(&mut line).map(|n| (n, line));
        let _ = tx.send(res);
    });
    let (n, line) = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("timed out reading >256 KiB session/getHistory over Node non-blocking stdout pipe")
        .expect("read_line stdout");
    assert!(n > 256 * 1024, "expected >256 KiB response, got {n} bytes");
    let parsed: Value = serde_json::from_str(line.trim()).expect("valid JSON-RPC line");
    assert_eq!(parsed["id"], 2);
    assert_eq!(parsed["result"]["sessionId"], sid);
    let text = parsed["result"]["messages"][0]["content"][0]["text"]
        .as_str()
        .expect("large message text");
    assert_eq!(text.len(), 256 * 1024);

    drop(stdin);
    let output = wait_with_timeout(child, Duration::from_millis(1500));
    assert!(
        output.status.success(),
        "expected clean exit 0 on stdin EOF, got {:?}; stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}
