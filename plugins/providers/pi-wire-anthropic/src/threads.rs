//! Session-scoped Anthropic Message Threads (`message-threads-2026-08-12`) state and prefix hashing,
//! matching `legacy/pi/packages/ai/src/api/anthropic-messages.ts`.

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, OnceLock};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const MAX_THREAD_STATE_ENTRIES: usize = 10_000;

/// Typed [`pi_core::Environment`] extension storing `LiveRuntimeScopeId::as_u64()` so Anthropic
/// message-thread state survives generation reloads within a session while remaining isolated across runtime scopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnthropicRuntimeScope(pub u64);

pub(crate) fn scoped_thread_key(runtime_scope: Option<u64>, session_id: &str) -> String {
    match runtime_scope {
        Some(scope) => format!("scope:{scope}:{session_id}"),
        None => session_id.to_string(),
    }
}

const NEW_THREAD_ERRORS: [&str; 4] = [
    "thread_not_found",
    "thread_already_continued",
    "thread_continue_in_flight",
    "thread_fingerprint_mismatch",
];

#[derive(Debug, Clone)]
pub(crate) struct ThreadEntry {
    pub prefix_count: usize,
    pub prefix_hash: String,
    pub reply_id: String,
}

#[derive(Debug, Clone)]
enum SessionThreadState {
    Entry(ThreadEntry),
    Off,
}

#[derive(Default)]
struct ThreadStore {
    entries: HashMap<String, SessionThreadState>,
    order: VecDeque<String>,
}

impl ThreadStore {
    fn get(&self, session_id: &str) -> Option<&SessionThreadState> {
        self.entries.get(session_id)
    }

    fn remove(&mut self, session_id: &str) {
        self.entries.remove(session_id);
        self.order.retain(|id| id != session_id);
    }

    fn remove_scope(&mut self, runtime_scope: u64) {
        let prefix = format!("scope:{runtime_scope}:");
        self.entries.retain(|key, _| !key.starts_with(&prefix));
        self.order.retain(|key| !key.starts_with(&prefix));
    }

    fn set(&mut self, session_id: String, state: SessionThreadState) {
        self.order.retain(|id| id != &session_id);
        self.order.push_back(session_id.clone());
        self.entries.insert(session_id, state);
        while self.entries.len() > MAX_THREAD_STATE_ENTRIES {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            } else {
                break;
            }
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
    }
}

fn store() -> &'static Mutex<ThreadStore> {
    static STORE: OnceLock<Mutex<ThreadStore>> = OnceLock::new();
    STORE.get_or_init(|| Mutex::new(ThreadStore::default()))
}

/// Clears cached Anthropic message-thread state for one session or all sessions.
pub fn clear_message_thread_state(session_id: Option<&str>) {
    let mut guard = store()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match session_id {
        Some(id) => guard.remove(id),
        None => guard.clear(),
    }
}

/// Clears all cached Anthropic message-thread entries belonging to `runtime_scope`.
pub fn clear_scoped_message_thread_state(runtime_scope: u64) {
    let mut guard = store()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.remove_scope(runtime_scope);
}

pub(crate) fn mark_threads_off(session_id: &str) {
    let mut guard = store()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.set(session_id.to_string(), SessionThreadState::Off);
}

#[derive(Debug, Clone)]
pub(crate) struct PreparedThreadRequest {
    pub session_id: String,
    pub body: Value,
}

#[derive(Debug, Clone)]
pub(crate) struct ThreadContext {
    pub session_id: String,
    pub provider: String,
    pub base_url: String,
    pub betas: Vec<String>,
    pub full_params: Value,
}

impl ThreadContext {
    pub(crate) fn record_reply(&self, reply_id: &str, assistant_wire_message: Option<Value>) {
        let base_messages = self
            .full_params
            .get("messages")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let prefix_count = base_messages.len() + usize::from(assistant_wire_message.is_some());
        let prefix_hash = hash_thread_prefix_with_extra(
            &self.provider,
            &self.base_url,
            &self.betas,
            &self.full_params,
            base_messages,
            assistant_wire_message.as_ref(),
        );
        let mut guard = store()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.set(
            self.session_id.clone(),
            SessionThreadState::Entry(ThreadEntry {
                prefix_count,
                prefix_hash,
                reply_id: reply_id.to_string(),
            }),
        );
    }
}

pub(crate) fn create_thread_request(
    session_id: &str,
    full_params: &Value,
) -> PreparedThreadRequest {
    let mut body = full_params.clone();
    if let Value::Object(obj) = &mut body {
        obj.insert("thread".to_string(), json!({"type": "create"}));
    }
    PreparedThreadRequest {
        session_id: session_id.to_string(),
        body,
    }
}

fn build_continue_thread_body(
    full_params: &Value,
    delta_messages: &[Value],
    reply_id: &str,
) -> Value {
    let Some(obj) = full_params.as_object() else {
        return full_params.clone();
    };
    let mut next = serde_json::Map::with_capacity(obj.len().saturating_add(1));
    for (key, value) in obj {
        if matches!(key.as_str(), "system" | "tools" | "messages") {
            continue;
        }
        next.insert(key.clone(), value.clone());
    }
    next.insert(
        "messages".to_string(),
        Value::Array(delta_messages.to_vec()),
    );
    next.insert(
        "thread".to_string(),
        json!({"type": "continue", "previous_message_id": reply_id}),
    );
    Value::Object(next)
}

pub(crate) fn prepare_thread_request(
    session_id: &str,
    provider: &str,
    base_url: &str,
    betas: &[String],
    full_params: &Value,
) -> Option<PreparedThreadRequest> {
    let state_snapshot = {
        let guard = store()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get(session_id).cloned()
    };
    match state_snapshot {
        Some(SessionThreadState::Off) => None,
        Some(SessionThreadState::Entry(entry)) => {
            let messages = full_params.get("messages").and_then(Value::as_array)?;
            if messages.len() > entry.prefix_count
                && hash_thread_prefix(
                    provider,
                    base_url,
                    betas,
                    full_params,
                    &messages[..entry.prefix_count],
                ) == entry.prefix_hash
            {
                // Re-lock and consume atomically so each reply_id can only be continued once.
                let consumed = {
                    let mut guard = store()
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    match guard.get(session_id) {
                        Some(SessionThreadState::Entry(current))
                            if current.reply_id == entry.reply_id =>
                        {
                            guard.remove(session_id);
                            true
                        }
                        Some(SessionThreadState::Off) => return None,
                        _ => false,
                    }
                };
                if consumed {
                    let body = build_continue_thread_body(
                        full_params,
                        &messages[entry.prefix_count..],
                        &entry.reply_id,
                    );
                    return Some(PreparedThreadRequest {
                        session_id: session_id.to_string(),
                        body,
                    });
                }
            }
            Some(create_thread_request(session_id, full_params))
        }
        None => Some(create_thread_request(session_id, full_params)),
    }
}

pub(crate) enum ThreadErrorAction {
    StartNewThread { reason: String },
    DisableThreads { reason: String },
}

pub(crate) fn classify_thread_error(status: u16, error_message: &str) -> Option<ThreadErrorAction> {
    let parsed_body = error_message
        .split_once('\n')
        .and_then(|(_, body)| serde_json::from_str::<Value>(body).ok())
        .or_else(|| serde_json::from_str::<Value>(error_message).ok());
    let error_code = parsed_body
        .as_ref()
        .and_then(|body| body.pointer("/error/details/error_code"))
        .and_then(Value::as_str);

    if let Some(code) = error_code {
        if NEW_THREAD_ERRORS.contains(&code) {
            return Some(ThreadErrorAction::StartNewThread {
                reason: code.to_string(),
            });
        }
        if code == "thread_unsupported_request" {
            return Some(ThreadErrorAction::DisableThreads {
                reason: code.to_string(),
            });
        }
        return None;
    }

    if status == 400 && error_message.contains("thread") {
        return Some(ThreadErrorAction::DisableThreads {
            reason: status.to_string(),
        });
    }
    None
}

struct Sha256Writer<'a>(&'a mut Sha256);

impl std::io::Write for Sha256Writer<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.update(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct NormalizedTextBlock<'a>(&'a str);

impl serde::Serialize for NormalizedTextBlock<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{SerializeMap, SerializeSeq};
        struct Inner<'a>(&'a str);
        impl serde::Serialize for Inner<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("type", "text")?;
                map.serialize_entry("text", self.0)?;
                map.end()
            }
        }
        let mut seq = serializer.serialize_seq(Some(1))?;
        seq.serialize_element(&Inner(self.0))?;
        seq.end()
    }
}

struct NormalizedValue<'a>(&'a Value);

impl serde::Serialize for NormalizedValue<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{SerializeMap, SerializeSeq};
        match self.0 {
            Value::Object(map) => {
                let mut out = serializer.serialize_map(None)?;
                for (key, val) in map {
                    if key == "cache_control" {
                        continue;
                    }
                    if key == "content"
                        && let Some(text) = val.as_str()
                    {
                        out.serialize_entry(key, &NormalizedTextBlock(text))?;
                        continue;
                    }
                    out.serialize_entry(key, &NormalizedValue(val))?;
                }
                out.end()
            }
            Value::Array(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(&NormalizedValue(item))?;
                }
                seq.end()
            }
            other => other.serialize(serializer),
        }
    }
}

struct NormalizedMessages<'a> {
    base: &'a [Value],
    extra: Option<&'a Value>,
}

impl serde::Serialize for NormalizedMessages<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let len = self.base.len() + usize::from(self.extra.is_some());
        let mut seq = serializer.serialize_seq(Some(len))?;
        for message in self.base {
            seq.serialize_element(&NormalizedValue(message))?;
        }
        if let Some(extra) = self.extra {
            seq.serialize_element(&NormalizedValue(extra))?;
        }
        seq.end()
    }
}

pub(crate) fn hash_thread_prefix(
    provider: &str,
    base_url: &str,
    betas: &[String],
    params: &Value,
    messages: &[Value],
) -> String {
    hash_thread_prefix_with_extra(provider, base_url, betas, params, messages, None)
}

fn hash_thread_prefix_with_extra(
    provider: &str,
    base_url: &str,
    betas: &[String],
    params: &Value,
    messages: &[Value],
    extra: Option<&Value>,
) -> String {
    let settings = (
        provider,
        base_url,
        params.get("model"),
        params.get("system"),
        params.get("tools"),
        params.get("thinking"),
        params.get("output_config"),
        params.get("tool_choice"),
        betas,
        params.get("fallbacks"),
    );
    let mut hasher = Sha256::new();
    let _ = serde_json::to_writer(Sha256Writer(&mut hasher), &settings);
    hasher.update(b"|");
    let _ = serde_json::to_writer(
        Sha256Writer(&mut hasher),
        &NormalizedMessages {
            base: messages,
            extra,
        },
    );
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(32);
    for byte in &digest[..16] {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

#[cfg(test)]
mod tests {
    use super::*;

    fn legacy_normalize(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let mut next = serde_json::Map::new();
                for (key, val) in map {
                    if key == "cache_control" {
                        continue;
                    }
                    if key == "content"
                        && let Some(text) = val.as_str()
                    {
                        next.insert(key.clone(), json!([{"type": "text", "text": text}]));
                        continue;
                    }
                    next.insert(key.clone(), legacy_normalize(val));
                }
                Value::Object(next)
            }
            Value::Array(items) => Value::Array(items.iter().map(legacy_normalize).collect()),
            other => other.clone(),
        }
    }

    #[test]
    fn streaming_hash_matches_legacy_materialized_hash_and_appends_reply_without_cloning() {
        let params = json!({
            "model": "claude-sonnet-4-6",
            "system": [{"type": "text", "text": "You are Pi", "cache_control": {"type": "ephemeral"}}],
            "tools": [{"name": "read", "input_schema": {"type": "object"}}],
            "thinking": {"type": "enabled", "budget_tokens": 1024},
            "messages": [
                {"role": "user", "content": "hello", "cache_control": {"type": "ephemeral"}},
                {
                    "role": "assistant",
                    "content": [
                        {"type": "text", "text": "hi", "cache_control": {"type": "ephemeral"}},
                        {"type": "tool_use", "id": "t1", "name": "read", "input": {"path": "a.rs"}}
                    ]
                }
            ]
        });
        let extra = json!({
            "role": "user",
            "content": [{"type": "tool_result", "tool_use_id": "t1", "content": "ok"}]
        });
        let base = params["messages"].as_array().unwrap();
        let mut combined = base.clone();
        combined.push(extra.clone());

        let betas = vec!["message-threads-2026-08-12".to_string()];
        let legacy_settings = json!([
            "anthropic",
            "https://api.anthropic.com",
            params.get("model"),
            params.get("system"),
            params.get("tools"),
            params.get("thinking"),
            params.get("output_config"),
            params.get("tool_choice"),
            &betas,
            params.get("fallbacks"),
        ]);
        let legacy_msgs: Vec<Value> = combined.iter().map(legacy_normalize).collect();
        let mut expected_hasher = Sha256::new();
        expected_hasher.update(legacy_settings.to_string().as_bytes());
        expected_hasher.update(b"|");
        expected_hasher.update(Value::Array(legacy_msgs).to_string().as_bytes());
        let expected_digest = expected_hasher.finalize();
        let mut expected_hex = String::with_capacity(32);
        for byte in &expected_digest[..16] {
            use std::fmt::Write;
            let _ = write!(&mut expected_hex, "{byte:02x}");
        }

        let streamed = hash_thread_prefix_with_extra(
            "anthropic",
            "https://api.anthropic.com",
            &betas,
            &params,
            base,
            Some(&extra),
        );
        assert_eq!(streamed, expected_hex);
        assert_eq!(
            hash_thread_prefix(
                "anthropic",
                "https://api.anthropic.com",
                &betas,
                &params,
                &combined
            ),
            expected_hex
        );
    }

    #[test]
    fn runtime_scope_preserves_thread_across_reload_and_isolates_distinct_scopes() {
        let key_scope_1 = scoped_thread_key(Some(42), "sess-shared");
        let key_scope_2 = scoped_thread_key(Some(99), "sess-shared");
        let params = json!({
            "model": "claude-sonnet-4-6",
            "messages": [{"role": "user", "content": "hi"}]
        });
        let ctx = ThreadContext {
            session_id: key_scope_1.clone(),
            provider: "anthropic".into(),
            base_url: "https://api.anthropic.com".into(),
            betas: vec!["message-threads-2026-08-12".into()],
            full_params: params.clone(),
        };
        ctx.record_reply(
            "msg_reply_1",
            Some(json!({"role": "assistant", "content": [{"type": "text", "text": "hello"}]})),
        );

        let next_params = json!({
            "model": "claude-sonnet-4-6",
            "messages": [
                {"role": "user", "content": "hi"},
                {"role": "assistant", "content": [{"type": "text", "text": "hello"}]},
                {"role": "user", "content": "follow up"}
            ]
        });

        // Distinct scope 99 with the same session_id starts a fresh `create` thread instead of stealing scope 42's reply!
        let other = prepare_thread_request(
            &key_scope_2,
            "anthropic",
            "https://api.anthropic.com",
            &["message-threads-2026-08-12".into()],
            &next_params,
        )
        .unwrap();
        assert_eq!(other.body["thread"]["type"], "create");

        // Reloaded generation in scope 42 continues `msg_reply_1`!
        let continued = prepare_thread_request(
            &key_scope_1,
            "anthropic",
            "https://api.anthropic.com",
            &["message-threads-2026-08-12".into()],
            &next_params,
        )
        .unwrap();
        assert_eq!(continued.body["thread"]["type"], "continue");
        assert_eq!(
            continued.body["thread"]["previous_message_id"],
            "msg_reply_1"
        );

        clear_scoped_message_thread_state(42);
        clear_scoped_message_thread_state(99);
    }
}
