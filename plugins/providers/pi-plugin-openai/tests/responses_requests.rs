//! Request conformance against legacy/pi/packages/ai/test/openai-responses-*.test.ts.
//! Only the HTTP boundary is replaced; no real credentials or network are used.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use pi_core::{AbortHandle, AbortSignal, ModelSpec, ThinkingLevel};
use pi_plugin::{Provider, ProviderCallContext, ProviderRequest};
use pi_plugin_openai::{OpenAiCompatibleConfig, OpenAiResponsesCompatibleProvider};
use pi_provider::{HttpResponse, HttpTransport, TransportError};
use serde_json::value::RawValue;
use serde_json::{Value, json};

fn raw(value: Value) -> Arc<RawValue> {
    pi_core::json::parse_raw_value(&serde_json::to_vec(&value).unwrap()).unwrap()
}

fn value(raw: &RawValue) -> Value {
    serde_json::from_str(raw.get()).unwrap()
}

type CapturedRequest = (String, BTreeMap<String, String>, Value);

#[derive(Default)]
struct Capture(Mutex<Option<CapturedRequest>>);

#[async_trait]
impl HttpTransport for Capture {
    async fn post_json(
        &self,
        url: &str,
        headers: &BTreeMap<String, String>,
        body: &std::sync::Arc<serde_json::value::RawValue>,
        _: AbortSignal,
    ) -> Result<HttpResponse, TransportError> {
        *self.0.lock().unwrap() = Some((
            url.into(),
            headers.clone(),
            serde_json::from_slice(body.get().as_bytes()).unwrap(),
        ));
        Ok(HttpResponse {
            status: 200,
            content_type: Some("text/event-stream".into()),
            headers: Vec::new(),
            body: Box::pin(futures::stream::empty()),
        })
    }
}

fn request(provider: &str, base_url: &str) -> ProviderRequest {
    let mut model = ModelSpec::new(provider, "model", "Model", "openai-responses");
    model.base_url = Some(base_url.into());
    ProviderRequest {
        model: model.id.clone(),
        model_spec: Some(model),
        system_prompt: String::new(),
        messages: Vec::new(),
        tools: Vec::new(),
        thinking_level: ThinkingLevel::Off,
        thinking_budgets: None,
        max_output_tokens: Some(1_024),
        cache_retention: None,
        headers: BTreeMap::new(),
        sampling_params: BTreeMap::new(),
        session_id: Some("session-123".into()),
        service_tier: None,
        thinking_display: None,
        metadata_user_id: None,
        deferred: false,
    }
}

async fn capture(key: &str, request: ProviderRequest) -> (BTreeMap<String, String>, Value) {
    let model = request.model_spec.as_ref().unwrap();
    let transport = Arc::new(Capture::default());
    let provider = OpenAiResponsesCompatibleProvider::with_transport(
        OpenAiCompatibleConfig::new(model.base_url.as_ref().unwrap(), key)
            .provider_id(model.provider.clone()),
        transport.clone(),
    )
    .unwrap();
    let context = ProviderCallContext::without_plugins(provider.id(), request.model.clone());
    let (_, signal) = AbortHandle::new();
    let _stream = provider.stream(request, context, signal).await.unwrap();
    let (url, headers, body) = transport.0.lock().unwrap().take().unwrap();
    assert!(url.ends_with("/responses"));
    (headers, body)
}

/// Cache retention is an environment-backed product setting. Isolate each case
/// in a child test process rather than mutating the parallel test runner's env.
fn cache_mode(test: &str) -> Option<String> {
    const CHILD: &str = "PI_RESPONSES_REQUEST_TEST";
    if std::env::var(CHILD).as_deref() == Ok(test) {
        return Some(std::env::var("PI_CACHE_RETENTION").unwrap());
    }
    for mode in ["none", "short", "long"] {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(CHILD, test)
            .env("PI_CACHE_RETENTION", mode)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{mode}: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    None
}

#[tokio::test]
async fn request_cache_override_beats_environment_and_preserves_routing_identity() {
    let Some(_) =
        cache_mode("request_cache_override_beats_environment_and_preserves_routing_identity")
    else {
        return;
    };
    let mut req = request("custom", "https://gateway.example/v1");
    req.model_spec.as_mut().unwrap().compat = Some(raw(json!({
        "supportsExplicitPromptCacheMode": true, "sessionAffinityFormat": "openrouter"
    })));
    req.cache_retention = Some(pi_plugin::CacheRetention::None);
    let (headers, body) = capture("gateway-key", req.clone()).await;
    assert!(body.get("prompt_cache_key").is_none());
    assert!(body.get("prompt_cache_retention").is_none());
    assert_eq!(body["prompt_cache_options"], json!({"mode":"explicit"}));
    assert!(!headers.contains_key("x-session-id"));
    assert_eq!(headers["thread-id"], "session-123");
    req.cache_retention = Some(pi_plugin::CacheRetention::Short);
    let (headers, body) = capture("gateway-key", req).await;
    assert_eq!(body["prompt_cache_key"], "session-123");
    assert_eq!(headers["x-session-id"], "session-123");
}

#[tokio::test]
async fn request_cache_override_disables_completions_cache_and_affinity() {
    let Some(_) = cache_mode("request_cache_override_disables_completions_cache_and_affinity")
    else {
        return;
    };
    let mut req = request("custom", "https://gateway.example/v1");
    req.model_spec.as_mut().unwrap().compat = Some(raw(json!({
        "cacheControlFormat": "anthropic", "sendSessionAffinityHeaders": true,
        "sessionAffinityFormat": "openrouter"
    })));
    req.system_prompt = "summarize".into();
    req.messages = vec![pi_core::Message::user(pi_core::UserMessage::text(
        "history", 1,
    ))];
    let transport = Arc::new(Capture::default());
    let provider = pi_plugin_openai::OpenAiCompatibleProvider::with_transport(
        OpenAiCompatibleConfig::new("https://gateway.example/v1", "fixture"),
        transport.clone(),
    )
    .unwrap();
    for retention in [
        pi_plugin::CacheRetention::None,
        pi_plugin::CacheRetention::Long,
    ] {
        req.cache_retention = Some(retention);
        let context = ProviderCallContext::without_plugins(provider.id(), req.model.clone());
        let _stream = provider
            .stream(req.clone(), context, AbortHandle::new().1)
            .await
            .unwrap();
        let (_, headers, body) = transport.0.lock().unwrap().take().unwrap();
        if retention == pi_plugin::CacheRetention::None {
            assert!(!body.to_string().contains("cache_control"));
            assert!(body.get("prompt_cache_key").is_none());
            assert!(body.get("prompt_cache_retention").is_none());
            assert!(!headers.contains_key("x-session-id"));
        } else {
            assert_eq!(
                body["messages"][0]["content"][0]["cache_control"]["ttl"],
                "1h"
            );
            assert_eq!(headers["x-session-id"], "session-123");
        }
    }
}

struct PayloadHook;

#[pi_plugin::provider_plugin]
impl pi_plugin::ProviderPlugin for PayloadHook {
    fn id(&self) -> pi_core::PluginId {
        "payload-fixture".into()
    }

    async fn before_provider_request(
        &self,
        _: pi_plugin::ProviderPluginContext,
        event: pi_plugin::BeforeProviderRequestEvent,
    ) -> Result<Option<Arc<RawValue>>, pi_plugin::PluginError> {
        let mut payload = value(&event.payload);
        assert!(payload.get("max_output_tokens").is_none());
        payload["max_output_tokens"] = json!(77);
        Ok(Some(raw(payload)))
    }
}

#[tokio::test]
async fn chatgpt_policy_precedes_explicit_sampling_and_provider_hooks() {
    let mut request = request("openai", "https://api.openai.com/v1");
    // Pi applies free-form samplingParams last, even for ChatGPT tokens. Rust
    // has no separate named temperature option; this is the explicit override.
    request.sampling_params = BTreeMap::from([
        ("max_output_tokens".into(), raw(json!(55))),
        ("temperature".into(), raw(json!(0.5))),
        (
            "prompt_cache_options".into(),
            raw(json!({"ttl": "override"})),
        ),
    ]);
    let (_, body) = capture("chatgpt-access-token", request.clone()).await;
    assert_eq!(body["max_output_tokens"], 55);
    assert_eq!(body["temperature"], 0.5);
    assert_eq!(body["prompt_cache_options"], json!({"ttl": "override"}));

    request.sampling_params.clear();
    let transport = Arc::new(Capture::default());
    let provider = OpenAiResponsesCompatibleProvider::with_transport(
        OpenAiCompatibleConfig::new("https://api.openai.com/v1", "chatgpt-access-token")
            .provider_id("openai"),
        transport.clone(),
    )
    .unwrap();
    let context = ProviderCallContext::new(
        1,
        "openai".into(),
        request.model.clone(),
        Arc::new(pi_plugin::ProviderPluginDriver::new(vec![Arc::new(PayloadHook)]).unwrap()),
    );
    let (_, signal) = AbortHandle::new();
    let _stream = provider.stream(request, context, signal).await.unwrap();
    assert_eq!(
        transport.0.lock().unwrap().as_ref().unwrap().2["max_output_tokens"],
        77
    );
}

#[tokio::test]
async fn responses_affinity_uses_pi_header_names_and_respects_cache_disable_and_overrides() {
    let Some(mode) = cache_mode(
        "responses_affinity_uses_pi_header_names_and_respects_cache_disable_and_overrides",
    ) else {
        return;
    };
    for format in ["openai", "openai-nosession", "openrouter"] {
        let mut request = request("custom", "https://gateway.example/v1");
        request.model_spec.as_mut().unwrap().compat =
            Some(raw(json!({"sessionAffinityFormat": format})));
        let (headers, _) = capture("gateway-key", request.clone()).await;
        let header = |name: &str| headers.get(name).map(String::as_str);
        assert_eq!(
            header("session-id"),
            (mode != "none" && format == "openai").then_some("session-123")
        );
        assert_eq!(
            header("x-client-request-id"),
            (mode != "none" && format != "openrouter").then_some("session-123")
        );
        assert_eq!(
            header("x-session-id"),
            (mode != "none" && format == "openrouter").then_some("session-123")
        );
        assert!(!headers.contains_key("session_id"));

        request
            .headers
            .insert("Session-ID".into(), "explicit-session".into());
        request
            .headers
            .insert("X-Client-Request-ID".into(), "explicit-request".into());
        let (headers, _) = capture("gateway-key", request).await;
        assert_eq!(headers["Session-ID"], "explicit-session");
        assert_eq!(headers["X-Client-Request-ID"], "explicit-request");
        assert!(!headers.contains_key("session-id"));
    }
}

#[tokio::test]
async fn responses_thread_identity_is_automatic_stable_and_independent_of_prompt_caching() {
    let Some(_mode) = cache_mode(
        "responses_thread_identity_is_automatic_stable_and_independent_of_prompt_caching",
    ) else {
        return;
    };
    let mut request = request("custom", "https://gateway.example/v1");
    for (session, key) in [
        ("session-123", "first-key"),
        ("session-123", "rotated-key"),
        ("another-session", "rotated-key"),
    ] {
        request.session_id = Some(session.into());
        let (headers, body) = capture(key, request.clone()).await;
        assert_eq!(headers.get("thread-id").map(String::as_str), Some(session));
        assert_eq!(headers["Authorization"], format!("Bearer {key}"));
        assert!(body.get("thread_id").is_none());
    }
    for session in [None, Some(String::new())] {
        request.session_id = session;
        let (headers, _) = capture("gateway-key", request.clone()).await;
        assert!(!headers.contains_key("thread-id"));
    }
    request.session_id = Some("session-123".into());
    request
        .headers
        .insert("Thread-ID".into(), "explicit-thread".into());
    let (headers, _) = capture("gateway-key", request).await;
    assert_eq!(headers["Thread-ID"], "explicit-thread");
    assert!(!headers.contains_key("thread-id"));
}

#[tokio::test]
async fn responses_cache_policy_respects_modes_limits_and_chatgpt_grants() {
    let Some(mode) = cache_mode("responses_cache_policy_respects_modes_limits_and_chatgpt_grants")
    else {
        return;
    };
    for key_mode in ["auto", "enabled", "disabled"] {
        for explicit in [false, true] {
            for long_supported in [false, true] {
                for (key, sign_in) in [("sk-fixture", false), ("chatgpt-access-token", true)] {
                    let mut request = request("openai", "https://api.openai.com/v1");
                    request.session_id = Some("界🙂".repeat(40));
                    request.model_spec.as_mut().unwrap().compat = Some(raw(json!({
                        "promptCacheKeyMode": key_mode,
                        "supportsExplicitPromptCacheMode": explicit,
                        "supportsLongCacheRetention": long_supported
                    })));
                    let (_, body) = capture(key, request).await;
                    assert_eq!(
                        body.get("prompt_cache_key"),
                        (mode != "none" && key_mode != "disabled")
                            .then_some(&json!("界🙂".repeat(32)))
                    );
                    assert_eq!(
                        body.get("prompt_cache_retention"),
                        (!sign_in && mode == "long" && long_supported && !explicit)
                            .then_some(&json!("24h"))
                    );
                    let options = if sign_in || !explicit {
                        None
                    } else if mode == "none" {
                        Some(json!({"mode": "explicit"}))
                    } else if mode == "long" && long_supported {
                        Some(json!({"ttl": "30m"}))
                    } else {
                        None
                    };
                    assert_eq!(body.get("prompt_cache_options"), options.as_ref());
                }
            }
        }
    }
}

#[tokio::test]
async fn responses_compat_can_disable_the_generated_output_budget() {
    for (compat, expected) in [
        (json!({}), Some(16)),
        (json!({"supportsMaxOutputTokens": true}), Some(16)),
        (json!({"supportsMaxOutputTokens": false}), None),
    ] {
        let mut request = request("custom", "https://gateway.example/v1");
        request.max_output_tokens = Some(1);
        request.model_spec.as_mut().unwrap().compat = Some(raw(compat));
        let (_, body) = capture("gateway-key", request).await;
        assert_eq!(
            body.get("max_output_tokens").and_then(Value::as_u64),
            expected
        );
    }
}

#[tokio::test]
async fn chatgpt_sign_in_omits_generated_fields_without_changing_api_keys_or_gateways() {
    let Some(mode) =
        cache_mode("chatgpt_sign_in_omits_generated_fields_without_changing_api_keys_or_gateways")
    else {
        return;
    };
    for (provider, base, key, sign_in) in [
        (
            "openai",
            "https://api.openai.com/v1",
            "chatgpt-access-token",
            true,
        ),
        (
            "openai",
            "https://api.openai.com/v1",
            "sk-proj-fixture",
            false,
        ),
        (
            "openai",
            "https://gateway.example/v1",
            "gateway-token",
            false,
        ),
        ("custom", "https://api.openai.com/v1", "custom-token", false),
    ] {
        let (_, body) = capture(key, request(provider, base)).await;
        assert_eq!(
            body.get("max_output_tokens"),
            (!sign_in).then_some(&json!(1_024))
        );
        assert_eq!(
            body.get("prompt_cache_retention"),
            (!sign_in && mode == "long").then_some(&json!("24h"))
        );
        assert!(body.get("prompt_cache_options").is_none());
        assert_eq!(
            body.get("prompt_cache_key"),
            (mode != "none").then_some(&json!("session-123"))
        );
        assert_eq!(body["store"], false);
    }
}

#[derive(Default)]
struct BackgroundMockTransport {
    posts: Mutex<Vec<CapturedRequest>>,
    gets: Mutex<Vec<(String, BTreeMap<String, String>)>>,
    post_responses: Mutex<std::collections::VecDeque<(u16, &'static str, String)>>,
    get_responses: Mutex<std::collections::VecDeque<(u16, &'static str, String)>>,
}

#[async_trait]
impl HttpTransport for BackgroundMockTransport {
    async fn post_json(
        &self,
        url: &str,
        headers: &BTreeMap<String, String>,
        body: &std::sync::Arc<serde_json::value::RawValue>,
        _: AbortSignal,
    ) -> Result<HttpResponse, TransportError> {
        self.posts.lock().unwrap().push((
            url.into(),
            headers.clone(),
            serde_json::from_slice(body.get().as_bytes()).unwrap(),
        ));
        let (status, content_type, payload) = self
            .post_responses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| (200, "application/json", "{}".to_string()));
        Ok(HttpResponse {
            status,
            content_type: Some(content_type.to_string()),
            headers: Vec::new(),
            body: Box::pin(futures::stream::iter(vec![Ok(pi_provider::Bytes::from(
                payload,
            ))])),
        })
    }

    async fn get(
        &self,
        url: &str,
        headers: &BTreeMap<String, String>,
        _: AbortSignal,
    ) -> Result<HttpResponse, TransportError> {
        self.gets
            .lock()
            .unwrap()
            .push((url.into(), headers.clone()));
        let (status, content_type, payload) = self
            .get_responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("queued GET response");
        Ok(HttpResponse {
            status,
            content_type: Some(content_type.to_string()),
            headers: Vec::new(),
            body: Box::pin(futures::stream::iter(vec![Ok(pi_provider::Bytes::from(
                payload,
            ))])),
        })
    }
}

#[tokio::test]
async fn background_mode_injects_store_true_emits_deferred_handle_polls_get_until_completed_with_tool_calls_and_reasoning()
 {
    use futures::StreamExt;
    use pi_core::{StopReason, StreamEvent};

    let transport = Arc::new(BackgroundMockTransport::default());
    transport.post_responses.lock().unwrap().push_back((
        200,
        "application/json",
        json!({
            "id": "resp_bg_01",
            "object": "response",
            "status": "queued",
            "model": "model"
        })
        .to_string(),
    ));
    transport.post_responses.lock().unwrap().push_back((
        200,
        "text/event-stream",
        format!(
            "event: response.created\ndata: {}\n\n",
            json!({
                "type": "response.created",
                "response": {
                    "id": "resp_bg_sse_02",
                    "object": "response",
                    "status": "in_progress",
                    "model": "model"
                }
            })
        ),
    ));
    transport.get_responses.lock().unwrap().push_back((
        200,
        "application/json",
        json!({
            "id": "resp_bg_01",
            "object": "response",
            "status": "in_progress",
            "model": "model"
        })
        .to_string(),
    ));
    transport.get_responses.lock().unwrap().push_back((
        200,
        "application/json",
        json!({
            "id": "resp_bg_01",
            "object": "response",
            "status": "completed",
            "model": "model",
            "output": [
                {
                    "id": "rs_1",
                    "type": "reasoning",
                    "summary": [{"type": "summary_text", "text": "Plan step 1"}],
                    "encrypted_content": "enc_sig_xyz"
                },
                {
                    "id": "msg_1",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "Checking files"}]
                },
                {
                    "id": "fc_1",
                    "type": "function_call",
                    "call_id": "call_1",
                    "name": "read",
                    "arguments": "{\"path\":\"Cargo.toml\"}"
                }
            ],
            "usage": {
                "input_tokens": 150,
                "output_tokens": 45,
                "total_tokens": 195,
                "input_tokens_details": { "cached_tokens": 50 },
                "output_tokens_details": { "reasoning_tokens": 20 }
            }
        })
        .to_string(),
    ));

    let provider = OpenAiResponsesCompatibleProvider::with_transport(
        OpenAiCompatibleConfig::new("https://gateway.example/v1", "gateway-key")
            .provider_id("custom"),
        transport.clone(),
    )
    .unwrap();
    assert!(provider.supports_deferred());

    // 1. `request.deferred = true` forces `"background": true` and `"store": true` and accepts JSON creation response.
    let mut req = request("custom", "https://gateway.example/v1");
    req.deferred = true;
    let model_spec = req.model_spec.clone().unwrap();
    let ctx = ProviderCallContext::without_plugins(provider.id(), req.model.clone());
    let (_, signal) = AbortHandle::new();
    let events: Vec<StreamEvent> = provider
        .stream(req, ctx, signal.clone())
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;

    let post_body_1 = transport.posts.lock().unwrap()[0].2.clone();
    assert_eq!(post_body_1["background"], true);
    assert_eq!(post_body_1["store"], true);

    let handle = events
        .iter()
        .find_map(|ev| match ev {
            StreamEvent::Metadata { patch } => patch.deferred.as_deref().cloned(),
            _ => None,
        })
        .expect("expected DeferredHandle metadata patch");
    assert_eq!(handle.id, "resp_bg_01");
    assert_eq!(handle.api, "openai-responses");
    assert_eq!(handle.poll_after_ms, Some(2_000));
    assert!(handle.data.is_none());
    assert!(matches!(
        events.last(),
        Some(StreamEvent::Done {
            reason: StopReason::Deferred,
            ..
        })
    ));

    // 2. `sampling_params["background"] == true` ALSO forces `"store": true` and handles SSE queued/in_progress response.
    let mut sampling_req = request("custom", "https://gateway.example/v1");
    sampling_req
        .sampling_params
        .insert("background".into(), raw(json!(true)));
    let ctx2 = ProviderCallContext::without_plugins(provider.id(), sampling_req.model.clone());
    let sse_events: Vec<StreamEvent> = provider
        .stream(sampling_req, ctx2, signal.clone())
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    let post_body_2 = transport.posts.lock().unwrap()[1].2.clone();
    assert_eq!(post_body_2["background"], true);
    assert_eq!(post_body_2["store"], true);
    assert!(matches!(
        sse_events.last(),
        Some(StreamEvent::Done {
            reason: StopReason::Deferred,
            ..
        })
    ));

    // 3. First `fetch_deferred` returns `in_progress` -> `StopReason::Deferred`.
    let poll_ctx_1 = ProviderCallContext::without_plugins(provider.id(), model_spec.id.clone());
    let poll_1: Vec<StreamEvent> = provider
        .fetch_deferred(
            &model_spec,
            &handle,
            BTreeMap::new(),
            poll_ctx_1,
            signal.clone(),
        )
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    assert!(matches!(
        poll_1.last(),
        Some(StreamEvent::Done {
            reason: StopReason::Deferred,
            ..
        })
    ));

    // 4. Second `fetch_deferred` returns `completed` with reasoning + text + function_call + usage.
    let poll_ctx_2 = ProviderCallContext::without_plugins(provider.id(), model_spec.id.clone());
    let poll_2: Vec<StreamEvent> = provider
        .fetch_deferred(&model_spec, &handle, BTreeMap::new(), poll_ctx_2, signal)
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;

    let gets = transport.gets.lock().unwrap();
    assert_eq!(gets.len(), 2);
    assert_eq!(gets[0].0, "https://gateway.example/v1/responses/resp_bg_01");
    assert_eq!(
        gets[0]
            .1
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
            .map(|(_, v)| v.as_str()),
        Some("Bearer gateway-key")
    );

    let thinking_sig = poll_2
        .iter()
        .find_map(|ev| match ev {
            StreamEvent::ThinkingEnd {
                thinking_signature: Some(sig),
                ..
            } => Some(sig.clone()),
            _ => None,
        })
        .expect("expected signed thinking block");
    assert!(thinking_sig.contains("enc_sig_xyz"));
    assert!(poll_2.iter().any(|ev| matches!(
        ev,
        StreamEvent::ThinkingDelta { delta, .. } if delta == "Plan step 1"
    )));
    assert!(poll_2.iter().any(|ev| matches!(
        ev,
        StreamEvent::TextDelta { delta, .. } if delta == "Checking files"
    )));
    assert!(poll_2.iter().any(|ev| matches!(
        ev,
        StreamEvent::ToolCallStart { id, name, .. } if id.as_str() == "call_1|fc_1" && name == "read"
    )));
    assert!(poll_2.iter().any(|ev| matches!(
        ev,
        StreamEvent::ToolCallDelta { arguments_delta, .. } if arguments_delta == "{\"path\":\"Cargo.toml\"}"
    )));
    let Some(StreamEvent::Done { reason, usage }) = poll_2.last() else {
        panic!("expected Done event, got: {poll_2:?}");
    };
    assert_eq!(*reason, StopReason::ToolUse);
    assert_eq!(usage.input, 100);
    assert_eq!(usage.cache_read, 50);
    assert_eq!(usage.output, 45);
    assert_eq!(usage.reasoning, Some(20));
    assert_eq!(usage.total_tokens, 195);
}

#[tokio::test]
async fn cancel_deferred_posts_to_response_cancel_endpoint_with_url_encoded_handle_id() {
    let transport = Arc::new(BackgroundMockTransport::default());
    let provider = OpenAiResponsesCompatibleProvider::with_transport(
        OpenAiCompatibleConfig::new(
            "https://gateway.example/v1?api-version=2025-04-01",
            "gateway-key",
        )
        .provider_id("custom"),
        transport.clone(),
    )
    .unwrap();
    let mut model = ModelSpec::new("custom", "model", "Model", "openai-responses");
    model.base_url = Some("https://gateway.example/v1?api-version=2025-04-01".into());
    let handle = pi_core::DeferredHandle {
        provider: provider.id(),
        model_id: model.id.clone(),
        api: "openai-responses".into(),
        id: "resp/with space?x=1#frag".into(),
        expires_at: None,
        poll_after_ms: Some(2_000),
        data: None,
    };
    let ctx = ProviderCallContext::without_plugins(provider.id(), model.id.clone());
    let (_, signal) = AbortHandle::new();

    provider
        .cancel_deferred(&model, &handle, BTreeMap::new(), ctx, signal)
        .await
        .unwrap();

    let posts = transport.posts.lock().unwrap();
    assert_eq!(posts.len(), 1);
    assert_eq!(
        posts[0].0,
        "https://gateway.example/v1/responses/resp%2Fwith%20space%3Fx%3D1%23frag/cancel?api-version=2025-04-01"
    );
    assert_eq!(
        posts[0]
            .1
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
            .map(|(_, v)| v.as_str()),
        Some("Bearer gateway-key")
    );
}
