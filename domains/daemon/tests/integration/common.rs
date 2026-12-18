use std::collections::VecDeque;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::response::{IntoResponse, Response};
use pi_coding::{Config, Features};
use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot};

#[derive(Debug, Clone)]
pub enum ScriptedTurn {
    ToolCalls(Vec<(&'static str, &'static str, Value)>),
    Reply(&'static str),
    DelayedReply {
        delay: Duration,
        content: &'static str,
    },
    BarrierReply {
        entered: Arc<Notify>,
        release: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
        content: &'static str,
    },
}

struct MockOpenAiState {
    turns: VecDeque<ScriptedTurn>,
    captured_requests: Vec<Value>,
}

pub struct MockOpenAiServer {
    pub base_url: String,
    state: Arc<Mutex<MockOpenAiState>>,
    max_in_flight: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl MockOpenAiServer {
    pub async fn start(turns: Vec<ScriptedTurn>) -> Self {
        let state = Arc::new(Mutex::new(MockOpenAiState {
            turns: turns.into(),
            captured_requests: Vec::new(),
        }));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new().route(
            "/v1/chat/completions",
            axum::routing::post({
                let state = Arc::clone(&state);
                let max_in_flight = Arc::clone(&max_in_flight);
                let in_flight = Arc::clone(&in_flight);
                move |axum::Json(request): axum::Json<Value>| {
                    let state = Arc::clone(&state);
                    let max_in_flight = Arc::clone(&max_in_flight);
                    let in_flight = Arc::clone(&in_flight);
                    async move {
                        let cur = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        max_in_flight.fetch_max(cur, Ordering::SeqCst);
                        let turn = {
                            let mut guard = state.lock().unwrap();
                            guard.captured_requests.push(request);
                            guard
                                .turns
                                .pop_front()
                                .expect("unexpected extra LLM request in scripted daemon test")
                        };
                        let response = resolve_turn(turn).await;
                        in_flight.fetch_sub(1, Ordering::SeqCst);
                        response
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            base_url,
            state,
            max_in_flight,
            task,
        }
    }

    pub async fn start_routed<F>(handler: F) -> Self
    where
        F: Fn(&Value) -> (Duration, ScriptedTurn) + Send + Sync + 'static,
    {
        let state = Arc::new(Mutex::new(MockOpenAiState {
            turns: VecDeque::new(),
            captured_requests: Vec::new(),
        }));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let handler = Arc::new(handler);
        let app = axum::Router::new().route(
            "/v1/chat/completions",
            axum::routing::post({
                let state = Arc::clone(&state);
                let max_in_flight = Arc::clone(&max_in_flight);
                let in_flight = Arc::clone(&in_flight);
                let handler = Arc::clone(&handler);
                move |axum::Json(request): axum::Json<Value>| {
                    let state = Arc::clone(&state);
                    let max_in_flight = Arc::clone(&max_in_flight);
                    let in_flight = Arc::clone(&in_flight);
                    let handler = Arc::clone(&handler);
                    async move {
                        let cur = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        max_in_flight.fetch_max(cur, Ordering::SeqCst);
                        let (delay, turn) = {
                            let mut guard = state.lock().unwrap();
                            guard.captured_requests.push(request.clone());
                            handler(&request)
                        };
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                        let response = resolve_turn(turn).await;
                        in_flight.fetch_sub(1, Ordering::SeqCst);
                        response
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            base_url,
            state,
            max_in_flight,
            task,
        }
    }

    pub fn request_count(&self) -> usize {
        self.state.lock().unwrap().captured_requests.len()
    }

    pub fn captured_requests(&self) -> Vec<Value> {
        self.state.lock().unwrap().captured_requests.clone()
    }

    pub fn max_in_flight(&self) -> usize {
        self.max_in_flight.load(Ordering::SeqCst)
    }
}

impl Drop for MockOpenAiServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub fn sse_response(turn: ScriptedTurn) -> Response {
    match turn {
        ScriptedTurn::ToolCalls(calls) => {
            let owned = calls
                .into_iter()
                .map(|(id, name, args)| (id.to_owned(), name.to_owned(), args))
                .collect();
            sse_tool_calls_response("daemon-test", "test-model", owned, None)
        }
        ScriptedTurn::Reply(content) => {
            sse_text_response("daemon-test", "test-model", content, None)
        }
        ScriptedTurn::DelayedReply { .. } | ScriptedTurn::BarrierReply { .. } => {
            unreachable!("delayed and barrier turns must be awaited via resolve_turn")
        }
    }
}

async fn resolve_turn(turn: ScriptedTurn) -> Response {
    match turn {
        ScriptedTurn::DelayedReply { delay, content } => {
            tokio::time::sleep(delay).await;
            sse_text_response("daemon-test", "test-model", content, None)
        }
        ScriptedTurn::BarrierReply {
            entered,
            release,
            content,
        } => {
            entered.notify_waiters();
            let rx = release.lock().unwrap().take();
            if let Some(rx) = rx {
                let _ = rx.await;
            }
            sse_text_response("daemon-test", "test-model", content, None)
        }
        other => sse_response(other),
    }
}

pub fn sse_tool_calls_response(
    id: &str,
    model: &str,
    calls: Vec<(String, String, Value)>,
    usage: Option<(u64, u64)>,
) -> Response {
    let tool_calls: Vec<Value> = calls
        .into_iter()
        .enumerate()
        .map(|(index, (call_id, name, args))| {
            json!({
                "index": index,
                "id": call_id,
                "type": "function",
                "function": {
                    "name": name,
                    "arguments": args.to_string(),
                }
            })
        })
        .collect();
    sse_delta_response(
        id,
        model,
        json!({ "role": "assistant", "tool_calls": tool_calls }),
        "tool_calls",
        usage,
    )
}

pub fn sse_text_response(
    id: &str,
    model: &str,
    content: &str,
    usage: Option<(u64, u64)>,
) -> Response {
    sse_delta_response(
        id,
        model,
        json!({ "role": "assistant", "content": content }),
        "stop",
        usage,
    )
}

fn sse_delta_response(
    id: &str,
    model: &str,
    delta: Value,
    finish_reason: &str,
    usage: Option<(u64, u64)>,
) -> Response {
    let chunk = json!({
        "id": id,
        "object": "chat.completion.chunk",
        "model": model,
        "choices": [{ "index": 0, "delta": delta, "finish_reason": null }]
    });
    let mut end = json!({
        "id": id,
        "object": "chat.completion.chunk",
        "model": model,
        "choices": [{ "index": 0, "delta": {}, "finish_reason": finish_reason }]
    });
    if let Some((prompt_tokens, completion_tokens)) = usage {
        end["usage"] = json!({
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        });
    }
    (
        [("content-type", "text/event-stream")],
        format!("data: {chunk}\n\ndata: {end}\n\ndata: [DONE]\n\n"),
    )
        .into_response()
}

pub fn write_models_json_with(
    agent_dir: &Path,
    provider: &str,
    base_url: &str,
    api_key: &str,
    model_ids: &[&str],
    cost_per_million: Option<f64>,
) {
    fs::create_dir_all(agent_dir).unwrap();
    let models: Vec<Value> = model_ids
        .iter()
        .map(|id| {
            let mut model = json!({
                "id": id,
                "name": id,
                "contextWindow": 100000,
                "maxTokens": 1024,
            });
            if let Some(cost) = cost_per_million {
                model["cost"] = json!({
                    "input": cost,
                    "output": cost,
                    "cacheRead": 0.0,
                    "cacheWrite": 0.0,
                });
            }
            model
        })
        .collect();
    fs::write(
        agent_dir.join("models.json"),
        json!({
            "providers": {
                provider: {
                    "baseUrl": base_url,
                    "api": "openai-completions",
                    "apiKey": api_key,
                    "models": models,
                }
            }
        })
        .to_string(),
    )
    .unwrap();
}

pub fn write_models_json(agent_dir: &Path, base_url: &str) {
    write_models_json_with(
        agent_dir,
        "daemon-fixture",
        base_url,
        "fixture-key",
        &["test-model"],
        Some(1000.0),
    );
}

pub fn write_budget_json(agent_dir: &Path, cycle_limit_usd: f64, window_limit_usd: f64) {
    fs::create_dir_all(agent_dir).unwrap();
    fs::write(
        agent_dir.join("budget.json"),
        json!({
            "enabled": true,
            "warnAt": 0.8,
            "global": {
                "start": "2025-01-01",
                "end": "2025-01-31",
                "autoRenew": true,
                "limitUsd": cycle_limit_usd,
                "window": {
                    "length": "7d",
                    "limitUsd": window_limit_usd
                }
            }
        })
        .to_string(),
    )
    .unwrap();
}

pub fn base_coding_config(
    cwd: &Path,
    agent_dir: &Path,
    provider: &str,
    model: &str,
    features: Features,
) -> Config {
    let mut cfg = Config::new(cwd.to_path_buf(), agent_dir.to_path_buf());
    cfg.provider = provider.to_owned();
    cfg.model = Some(model.to_owned());
    cfg.offline = true;
    cfg.trust_override = Some(true);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = features;
    cfg
}

pub fn run_git(dir: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .current_dir(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Pi Test")
        .env("GIT_AUTHOR_EMAIL", "pi@example.com")
        .env("GIT_COMMITTER_NAME", "Pi Test")
        .env("GIT_COMMITTER_EMAIL", "pi@example.com")
        .output()
        .expect("spawn git");
    assert!(
        output.status.success(),
        "git {:?} in {} failed:\nstdout: {}\nstderr: {}",
        args,
        dir.display(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

pub fn init_git_repo_with_files(repo: &Path, files: &[(&str, &str)], commit_message: &str) {
    fs::create_dir_all(repo).unwrap();
    run_git(repo, &["init", "-b", "main"]);
    for (relative, contents) in files {
        let path = repo.join(relative);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, contents).unwrap();
    }
    run_git(repo, &["add", "."]);
    run_git(repo, &["commit", "-m", commit_message]);
}
