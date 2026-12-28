//! End-to-end verification of the Rig-style single-crate `pi` programmable SDK:
//! - `#[pi::tool]` macro & `ToolFn` stateful closures
//! - `Skill::inline(...)` injected into system prompts without `read`/`bash` filesystem tools
//! - `providers::openai_compatible::Client` & `providers::Catalog`
//! - Stateless `agent.prompt(...)` & custom-backed `agent.session().journal(...)`

use std::sync::{Arc, Mutex};

use axum::{Json as AxumJson, Router, extract::State, http::HeaderMap, routing::post};
use pi::prelude::*;
use pi::providers::{Catalog, openai_compatible};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Deserialize, JsonSchema)]
struct CheckOrderArgs {
    /// Order identifier such as ORD-42.
    order_id: String,
}

#[derive(Serialize)]
struct OrderLookupOutput {
    order_id: String,
    age_days: u32,
    status: &'static str,
    session_id: String,
}

/// Looks up order age and fulfillment status by identifier.
#[pi::tool]
async fn check_order(
    context: ToolContext,
    args: CheckOrderArgs,
) -> Result<Json<OrderLookupOutput>, String> {
    let session_id = context.session.id().map_err(|error| error.to_string())?;
    if args.order_id != "ORD-42" {
        return Err(format!("unknown order {}", args.order_id));
    }
    Ok(Json(OrderLookupOutput {
        order_id: args.order_id,
        age_days: 12,
        status: "delivered",
        session_id,
    }))
}

type CapturedRequests = Arc<Mutex<Vec<(Option<String>, Value)>>>;

#[tokio::test]
async fn rig_style_client_executes_typed_tool_and_inline_skill_without_disk_or_env() {
    let captured_requests: CapturedRequests = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/v1/chat/completions",
            post(
                |State(captured): State<CapturedRequests>,
                 headers: HeaderMap,
                 AxumJson(body): AxumJson<Value>| async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned);
                    let turn_index = {
                        let mut guard = captured.lock().unwrap();
                        let index = guard.len();
                        guard.push((auth, body));
                        index
                    };
                    let sse = if turn_index == 0 {
                        concat!(
                            "data: {\"id\":\"cmpl-1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"check_order\",\"arguments\":\"{\\\"order_id\\\":\\\"ORD-42\\\"}\"}}]},\"finish_reason\":null}]}\n\n",
                            "data: {\"id\":\"cmpl-1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":8,\"total_tokens\":28}}\n\n",
                            "data: [DONE]\n\n",
                        )
                    } else {
                        concat!(
                            "data: {\"id\":\"cmpl-2\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Order ORD-42 is 12 days old and eligible for a refund.\"},\"finish_reason\":null}]}\n\n",
                            "data: {\"id\":\"cmpl-2\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":35,\"completion_tokens\":12,\"total_tokens\":47}}\n\n",
                            "data: [DONE]\n\n",
                        )
                    };
                    ([("content-type", "text/event-stream")], sse)
                },
            ),
        )
        .with_state(Arc::clone(&captured_requests));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let client = openai_compatible::Client::new(&base_url, "tenant-secret-key").unwrap();
    let agent = client
        .agent("support-model")
        .preamble("You handle customer refund requests.")
        .skill(Skill::inline(
            "refund-policy",
            "Standard refund eligibility policy",
            "Approve refunds when age_days <= 30.",
        ))
        .tool(check_order)
        .build();

    let response = agent.prompt("Can order ORD-42 be refunded?").await.unwrap();
    assert_eq!(
        response.text(),
        "Order ORD-42 is 12 days old and eligible for a refund."
    );
    assert_eq!(response.usage().total_tokens, 75);
    assert!(agent.harness().sessions().sessions().is_empty());

    {
        let requests = captured_requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].0.as_deref(), Some("Bearer tenant-secret-key"));
        let system_text = requests[0].1["messages"][0]["content"].as_str().unwrap();
        assert!(system_text.contains("You handle customer refund requests."));
        assert!(system_text.contains("refund-policy"));
        assert!(system_text.contains("Approve refunds when age_days <= 30."));
    }

    agent.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn catalog_router_and_custom_session_journal_operate_purely_in_memory() {
    struct MemoryJournal {
        location: SessionLocation,
        materialized: bool,
        lines: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl SessionJournal for MemoryJournal {
        fn location(&self) -> &SessionLocation {
            &self.location
        }

        fn is_materialized(&self) -> bool {
            self.materialized
        }

        async fn materialize(
            &mut self,
            header: &SessionHeader,
            backlog: &[pi::session::SessionMutation],
        ) -> Result<bool, HistoryError> {
            if self.materialized {
                return Ok(false);
            }
            self.materialized = true;
            let mut guard = self.lines.lock().unwrap();
            guard.push(serde_json::to_string(header).unwrap());
            if !backlog.is_empty() {
                let encoded = pi::session::encode_mutations_jsonl(backlog)?;
                let text = std::str::from_utf8(&encoded).unwrap();
                guard.extend(text.lines().map(str::to_owned));
            }
            Ok(true)
        }

        async fn append(
            &mut self,
            batch: &[pi::session::SessionMutation],
            _durability: pi::CommitDurability,
        ) -> Result<(), HistoryError> {
            let encoded = pi::session::encode_mutations_jsonl(batch)?;
            let text = std::str::from_utf8(&encoded).unwrap();
            self.lines
                .lock()
                .unwrap()
                .extend(text.lines().map(str::to_owned));
            Ok(())
        }
    }

    let app = Router::new().route(
        "/v1/chat/completions",
        post(|| async move {
            let sse = concat!(
                "data: {\"id\":\"cmpl-1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Routed via catalog.\"},\"finish_reason\":null}]}\n\n",
                "data: {\"id\":\"cmpl-1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":3,\"total_tokens\":8}}\n\n",
                "data: [DONE]\n\n",
            );
            ([("content-type", "text/event-stream")], sse)
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let catalog = Catalog::builder()
        .api_key("tenant-gw", "gw-key")
        .provider_model_config(
            "tenant-gw",
            json!({
                "baseUrl": base_url,
                "api": "openai-completions",
                "models": [{
                    "id": "biz-fast",
                    "name": "Biz Fast",
                    "reasoning": false,
                    "input": ["text"],
                    "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0},
                    "contextWindow": 32000,
                    "maxTokens": 4096
                }]
            }),
        )
        .build()
        .await
        .unwrap();

    let agent = catalog
        .agent("tenant-gw/biz-fast")
        .unwrap()
        .preamble("Concise router test.")
        .build();

    let journal_lines = Arc::new(Mutex::new(Vec::<String>::new()));
    let session = agent
        .session()
        .session_id("ticket-1001")
        .journal(MemoryJournal {
            location: SessionLocation::Opaque {
                key: "memory://ticket-1001".to_string(),
            },
            materialized: false,
            lines: Arc::clone(&journal_lines),
        })
        .open()
        .await
        .unwrap();

    assert_eq!(session.id(), "ticket-1001");
    let reply = session.prompt("Hello").await.unwrap();
    assert_eq!(reply.output(), "Routed via catalog.");
    assert!(journal_lines.lock().unwrap().len() >= 3);

    agent.shutdown().await.unwrap();
    server.abort();
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
struct OrderSummary {
    order_id: String,
    eligible_for_refund: bool,
    item_count: u32,
}

#[tokio::test]
async fn sdk_agent_prompt_structured_validates_schema_and_streams_deltas() {
    use futures::StreamExt;

    let app = Router::new().route(
        "/v1/chat/completions",
        post(|AxumJson(body): AxumJson<Value>| async move {
            let prompt_blob = serde_json::to_string(&body["messages"]).unwrap();
            let sse = if prompt_blob.contains("bad-json") {
                concat!(
                    "data: {\"id\":\"cmpl-bad\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"{\\\"order_id\\\":\\\"ORD-9\\\"}\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"id\":\"cmpl-bad\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}}\n\n",
                    "data: [DONE]\n\n",
                )
            } else {
                concat!(
                    "data: {\"id\":\"cmpl-ok\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"{\\\"order_id\\\":\\\"ORD-9\\\",\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"id\":\"cmpl-ok\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"\\\"eligible_for_refund\\\":true,\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"id\":\"cmpl-ok\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"\\\"item_count\\\":3}\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"id\":\"cmpl-ok\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":18,\"completion_tokens\":14,\"total_tokens\":32}}\n\n",
                    "data: [DONE]\n\n",
                )
            };
            ([("content-type", "text/event-stream")], sse)
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let client = openai_compatible::Client::new(&base_url, "structured-key").unwrap();
    let agent = client
        .agent("support-model")
        .preamble("Return concise JSON order summaries.")
        .build();

    // 1. Typed structured output deserializes and validates against JsonSchema.
    let summary: OrderSummary = agent
        .prompt_structured::<OrderSummary>("summarize order #9")
        .await
        .unwrap();
    assert_eq!(
        summary,
        OrderSummary {
            order_id: "ORD-9".to_string(),
            eligible_for_refund: true,
            item_count: 3,
        }
    );
    assert!(agent.harness().sessions().sessions().is_empty());

    // 2. Schema mismatch fails closed cleanly without leaking ephemeral sessions.
    let invalid = agent
        .prompt_structured::<OrderSummary>("summarize order #9 bad-json")
        .await;
    assert!(
        invalid.is_err(),
        "incomplete JSON must fail schema validation"
    );
    assert!(agent.harness().sessions().sessions().is_empty());

    // 3. Streaming deltas arrive incrementally and clean up ephemeral sessions on completion & early drop.
    let mut stream = agent.prompt_stream("stream order #9").await.unwrap();
    let mut deltas = Vec::new();
    let mut final_text = None;
    while let Some(item) = stream.next().await {
        match item.unwrap() {
            pi::PromptStreamEvent::TextDelta(delta) => deltas.push(delta),
            pi::PromptStreamEvent::Done(response) => final_text = Some(response.text().to_owned()),
            _ => {}
        }
    }
    assert_eq!(deltas.len(), 3);
    assert_eq!(
        deltas.concat(),
        "{\"order_id\":\"ORD-9\",\"eligible_for_refund\":true,\"item_count\":3}"
    );
    assert_eq!(final_text.as_deref(), Some(deltas.concat().as_str()));
    assert!(agent.harness().sessions().sessions().is_empty());

    // Early drop of an active stream must not leak the ephemeral session.
    {
        let mut dropped_stream = agent.prompt_stream("stream order #9").await.unwrap();
        let first = dropped_stream.next().await;
        assert!(first.is_some());
    }
    tokio::task::yield_now().await;
    assert!(agent.harness().sessions().sessions().is_empty());

    // 4. prompt_with_signal honors caller-owned AbortSignal cleanly.
    let (abort, signal) = pi_core::AbortHandle::new();
    abort.abort();
    let aborted = agent.prompt_with_signal("aborted order #9", signal).await;
    assert!(matches!(aborted, Err(PiError::Aborted)));
    assert!(agent.harness().sessions().sessions().is_empty());

    agent.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sdk_prompt_stream_closed_ring_does_not_busy_spin() {
    use futures::StreamExt;

    let client = openai_compatible::Client::new("http://127.0.0.1:9/v1", "k").unwrap();
    let agent = client.agent("support-model").build();
    let sdk_sess = agent.session().open().await.unwrap();
    agent
        .harness()
        .sessions()
        .close_session(sdk_sess.raw())
        .await
        .unwrap();
    let mut closed_stream = sdk_sess.prompt_stream("after close");
    let closed_next =
        tokio::time::timeout(std::time::Duration::from_millis(200), closed_stream.next())
            .await
            .expect("prompt_stream must not busy-spin when session ring is already closed");
    assert!(
        matches!(closed_next, Some(Err(_))),
        "expected closed session error on prompt_stream, got {closed_next:?}"
    );
    agent.shutdown().await.unwrap();
}
