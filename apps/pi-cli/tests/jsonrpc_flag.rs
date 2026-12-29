//! Standalone `--jsonrpc` flag streaming handshake integration test for pure coding `pi`.

use std::fs;
use std::process::Command;
use std::time::Duration;

use serde_json::{Value, json};

#[tokio::test]
async fn standalone_jsonrpc_flag_streams_handshake_without_waiting_for_stdin_eof() {
    use std::io::{BufRead, Write};
    use std::process::Stdio;

    let temp = tempfile::tempdir().unwrap();
    let repo_dir = temp.path().join("repo");
    let agent_dir = temp.path().join("agent");
    fs::create_dir_all(&repo_dir).unwrap();
    fs::create_dir_all(&agent_dir).unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .arg("--cwd")
        .arg(&repo_dir)
        .arg("--agent-dir")
        .arg(&agent_dir)
        .args([
            "--offline",
            "--no-extensions",
            "--no-mcp",
            "--no-session",
            "--jsonrpc",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn pi --jsonrpc");

    let mut stdin = child.stdin.take().expect("stdin");
    let stdout = child.stdout.take().expect("stdout");
    stdin
        .write_all(
            b"{\"jsonrpc\":\"2.0\",\"id\":\"init-flag\",\"method\":\"initialize\",\"params\":{\"protocolVersion\":1}}\n",
        )
        .unwrap();
    stdin.flush().unwrap();

    // Keep `stdin` open while awaiting the response so `resolve_input` slurping stdin until EOF fails!
    let parsed_res = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || -> Value {
            let mut reader = std::io::BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                let n = reader.read_line(&mut line).expect("read stdout");
                assert!(n > 0, "pi --jsonrpc exited before responding");
                let v: Value = serde_json::from_str(line.trim()).expect("valid JSON-RPC frame");
                assert_eq!(v["jsonrpc"], "2.0");
                if v.get("id") == Some(&json!("init-flag")) {
                    return v;
                }
            }
        }),
    )
    .await;

    drop(stdin);
    let _ = child.kill();
    let _ = child.wait();

    let parsed = parsed_res
        .expect("`pi --jsonrpc` hung waiting for stdin EOF instead of streaming RPC")
        .unwrap();
    assert_eq!(parsed["id"], "init-flag");
    assert_eq!(parsed["result"]["protocolVersion"], 1);
}
