use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::{Router, http::StatusCode, routing::post};
use pi::Tool;
use pi::core::json::parse_raw_value;
use pi::prelude::*;
use pi::providers::openai_compatible;
use pi::session::{AutoRetrySettings, SessionOptions};
use schemars::JsonSchema;
use serde::Deserialize;

#[derive(Debug, Deserialize, JsonSchema)]
struct AddArgs {
    a: i32,
}

/// Adds one to `a`.
#[pi::tool]
async fn add_one(args: AddArgs) -> String {
    (args.a + 1).to_string()
}

/// Returns a constant pong without arguments.
#[pi::tool]
fn ping_zero_args() -> &'static str {
    "pong"
}

fn no_retry_session_options() -> SessionOptions {
    let mut options = SessionOptions::default();
    options.retry = AutoRetrySettings {
        enabled: false,
        max_retries: 0,
        base_delay_ms: 0,
    };
    options
}

#[tokio::test]
async fn agent_prompt_surfaces_provider_http_error_instead_of_empty_ok() {
    let app = Router::new().route(
        "/v1/chat/completions",
        post(|| async move {
            (
                StatusCode::TOO_MANY_REQUESTS,
                "{\"error\":{\"message\":\"quota exceeded for tenant\"}}",
            )
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let client = openai_compatible::Client::new(&base_url, "test-key").unwrap();
    let agent = client
        .agent("test-model")
        .session_options(no_retry_session_options())
        .build();

    let err = agent
        .prompt("hi")
        .await
        .expect_err("provider HTTP 429 must return Err, not empty Ok(PromptResponse)");
    match err {
        PiError::ProviderFailure(msg) => assert!(
            msg.contains("quota"),
            "expected provider error message containing 'quota', got: {msg}"
        ),
        other => panic!("expected PiError::ProviderFailure, got: {other:?}"),
    }

    agent.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn agent_prompt_surfaces_max_tool_iterations_instead_of_silently_succeeding() {
    let calls = Arc::new(AtomicUsize::new(0));
    let app = Router::new().route(
        "/v1/chat/completions",
        post({
            let calls = Arc::clone(&calls);
            move || {
                let calls = Arc::clone(&calls);
                async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    let sse = format!(
                        concat!(
                            "data: {{\"id\":\"cmpl-{n}\",\"object\":\"chat.completion.chunk\",\"choices\":[{{\"index\":0,\"delta\":{{\"role\":\"assistant\",\"tool_calls\":[{{\"index\":0,\"id\":\"call_{n}\",\"type\":\"function\",\"function\":{{\"name\":\"add_one\",\"arguments\":\"{{\\\"a\\\":1}}\"}}}}]}},\"finish_reason\":null}}]}}\n\n",
                            "data: {{\"id\":\"cmpl-{n}\",\"object\":\"chat.completion.chunk\",\"choices\":[{{\"index\":0,\"delta\":{{}},\"finish_reason\":\"tool_calls\"}}],\"usage\":{{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}}}}\n\n",
                            "data: [DONE]\n\n",
                        ),
                        n = n
                    );
                    ([("content-type", "text/event-stream")], sse)
                }
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let client = openai_compatible::Client::new(&base_url, "test-key").unwrap();
    let agent = client
        .agent("test-model")
        .max_tool_iterations(Some(1))
        .session_options(no_retry_session_options())
        .tool(add_one)
        .build();

    let err = agent
        .prompt("keep calling add_one")
        .await
        .expect_err("exceeding max_tool_iterations must return Err, not Ok");
    assert!(
        matches!(err, PiError::MaxToolIterations { iterations: 1 }),
        "expected PiError::MaxToolIterations {{ iterations: 1 }}, got: {err:?}"
    );

    agent.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn pi_tool_macro_rejects_invalid_json_in_validate_arguments_before_execute() {
    let invalid_field = parse_raw_value(br#"{"a":"not_an_int"}"#).unwrap();
    assert!(
        add_one.validate_arguments(&invalid_field).is_err(),
        "#[pi::tool] must reject invalid typed argument in validate_arguments"
    );

    let valid_field = parse_raw_value(br#"{"a":41}"#).unwrap();
    assert!(add_one.validate_arguments(&valid_field).is_ok());

    let non_object = parse_raw_value(br#"[]"#).unwrap();
    assert!(
        ping_zero_args.validate_arguments(&non_object).is_err(),
        "zero-arg #[pi::tool] must still reject non-object JSON arrays"
    );

    let closure_executed = Arc::new(AtomicUsize::new(0));
    let tool_fn = ToolFn::new("closure_add", "Adds one via ToolFn", {
        let closure_executed = Arc::clone(&closure_executed);
        move |_ctx: ToolContext, args: AddArgs| {
            let closure_executed = Arc::clone(&closure_executed);
            async move {
                closure_executed.fetch_add(1, Ordering::SeqCst);
                (args.a + 1).to_string()
            }
        }
    });
    assert!(
        tool_fn.validate_arguments(&invalid_field).is_err(),
        "ToolFn must reject invalid typed argument in validate_arguments"
    );
    assert!(tool_fn.validate_arguments(&valid_field).is_ok());
    assert_eq!(closure_executed.load(Ordering::SeqCst), 0);

    // Verify OnceLock<ToolSpec> caching shares the underlying schema Arc across calls.
    assert!(Arc::ptr_eq(
        &add_one.spec().parameters,
        &add_one.spec().parameters
    ));
    assert!(Arc::ptr_eq(
        &tool_fn.spec().parameters,
        &tool_fn.spec().parameters
    ));
}
