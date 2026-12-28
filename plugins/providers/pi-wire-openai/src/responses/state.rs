use pi_contract::ProviderError;
use pi_core::time::unix_timestamp_ms as now_ms;
use pi_core::{
    ContentMetadata, DeferredHandle, ModelId, ModelSpec, ProviderId, ResponseMetadataPatch,
    StopReason, StreamEvent, ToolCallId, Usage,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};

#[derive(Deserialize)]
struct FastResponsesDelta<'a> {
    #[serde(rename = "type")]
    kind: Option<&'a str>,
    output_index: Option<u64>,
    #[serde(borrow)]
    item_id: Option<std::borrow::Cow<'a, str>>,
    #[serde(borrow)]
    delta: Option<std::borrow::Cow<'a, str>>,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Text,
    Thinking,
    Tool,
}
struct Slot {
    kind: Kind,
    text: String,
    pending_summary_separators: usize,
    signature: Option<Value>,
    ended: bool,
    done: bool,
    grammar: Option<(String, pi_provider_core::GrammarInputBuffer)>,
}
pub(super) struct StreamState {
    slots: Vec<Slot>,
    outputs: HashMap<u64, usize>,
    ids: HashMap<String, usize>,
    requested_model: String,
    model_spec: Option<ModelSpec>,
    request_service_tier: Option<String>,
    is_codex: bool,
    terminal: bool,
    pending_error: Option<ProviderError>,
    grammar_properties: BTreeMap<String, String>,
    background_deferred: Option<(
        ProviderId,
        ModelId,
        String,
        Option<std::sync::Arc<serde_json::value::RawValue>>,
    )>,
}
impl StreamState {
    pub(super) fn new(model: &ModelId) -> Self {
        Self {
            slots: vec![],
            outputs: HashMap::new(),
            ids: HashMap::new(),
            requested_model: model.to_string(),
            model_spec: None,
            request_service_tier: None,
            is_codex: false,
            terminal: false,
            pending_error: None,
            grammar_properties: BTreeMap::new(),
            background_deferred: None,
        }
    }
    pub(super) fn with_background_deferred(
        mut self,
        provider: ProviderId,
        model: ModelId,
        api: impl Into<String>,
        data: Option<std::sync::Arc<serde_json::value::RawValue>>,
    ) -> Self {
        self.background_deferred = Some((provider, model, api.into(), data));
        self
    }
    pub(super) fn with_grammar(mut self, properties: BTreeMap<String, String>) -> Self {
        self.grammar_properties = properties;
        self
    }
    pub(super) fn with_service_tier_pricing(
        mut self,
        model_spec: Option<ModelSpec>,
        request_service_tier: Option<String>,
        is_codex: bool,
    ) -> Self {
        self.model_spec = model_spec;
        self.request_service_tier = request_service_tier;
        self.is_codex = is_codex;
        self
    }
    pub(super) fn take_pending_error(&mut self) -> Option<ProviderError> {
        self.pending_error.take()
    }
    fn slot(
        &mut self,
        value: &Value,
        kind: Kind,
        events: &mut Vec<StreamEvent>,
    ) -> Result<usize, ProviderError> {
        let item = value.get("item").unwrap_or(&Value::Null);
        let id = item["id"]
            .as_str()
            .or_else(|| value["item_id"].as_str())
            .unwrap_or_default();
        let output = value["output_index"].as_u64();
        let found = output
            .and_then(|i| self.outputs.get(&i).copied())
            .or_else(|| self.ids.get(id).copied())
            .or_else(|| {
                (output.is_none() && id.is_empty())
                    .then(|| self.slots.iter().rposition(|s| s.kind == kind && !s.done))
                    .flatten()
            });
        if let Some(index) = found {
            if self.slots[index].kind != kind {
                return Err(ProviderError::Protocol(
                    "Responses output index changed item type".into(),
                ));
            }
            if let Some(output) = output {
                self.outputs.insert(output, index);
            }
            if !id.is_empty() {
                self.ids.insert(id.into(), index);
            }
            return Ok(index);
        }
        if kind == Kind::Tool
            && (item["call_id"].as_str().is_none_or(str::is_empty)
                || item["name"].as_str().is_none_or(str::is_empty))
        {
            return Err(ProviderError::Protocol(
                "Responses tool item is missing call_id or name".into(),
            ));
        }
        let index = self.slots.len();
        if let Some(output) = output {
            self.outputs.insert(output, index);
        }
        if !id.is_empty() {
            self.ids.insert(id.into(), index);
        }
        self.slots.push(Slot {
            kind,
            text: String::new(),
            pending_summary_separators: 0,
            signature: None,
            ended: false,
            done: false,
            grammar: if item["type"] == "custom_tool_call" {
                let name = item["name"].as_str().unwrap_or_default();
                let property = self.grammar_properties.get(name).ok_or_else(|| {
                    ProviderError::Protocol(format!(
                        "Received custom tool call for unconfigured grammar tool {name}"
                    ))
                })?;
                Some((
                    property.clone(),
                    pi_provider_core::GrammarInputBuffer::default(),
                ))
            } else {
                None
            },
        });
        events.push(match kind {
            Kind::Text => StreamEvent::TextStart {
                content_index: index,
            },
            Kind::Thinking => StreamEvent::ThinkingStart {
                content_index: index,
            },
            Kind::Tool => {
                let call = item["call_id"].as_str().unwrap_or(id);
                let compound = if id.is_empty() {
                    call.into()
                } else {
                    format!("{call}|{id}")
                };
                StreamEvent::ToolCallStart {
                    content_index: index,
                    id: ToolCallId::new(compound),
                    name: item["name"].as_str().unwrap_or_default().into(),
                }
            }
        });
        Ok(index)
    }
    fn append(&mut self, index: usize, text: &str, events: &mut Vec<StreamEvent>) {
        if text.is_empty() || self.slots[index].ended {
            return;
        }
        let slot = &mut self.slots[index];
        slot.text.push_str(text);
        events.push(match slot.kind {
            Kind::Text => StreamEvent::TextDelta {
                content_index: index,
                delta: text.into(),
            },
            Kind::Thinking => StreamEvent::ThinkingDelta {
                content_index: index,
                delta: text.into(),
            },
            Kind::Tool => StreamEvent::ToolCallDelta {
                content_index: index,
                arguments_delta: text.into(),
            },
        });
    }
    fn final_text(
        &mut self,
        index: usize,
        text: &str,
        events: &mut Vec<StreamEvent>,
    ) -> Result<(), ProviderError> {
        if text.is_empty() {
            return Ok(());
        }
        let previous = &self.slots[index].text;
        if let Some(tail) = text.strip_prefix(previous) {
            let tail = tail.to_owned();
            self.append(index, &tail, events);
            Ok(())
        } else {
            Err(ProviderError::Protocol(
                "Responses final content contradicts streamed deltas".into(),
            ))
        }
    }
    fn grammar_input(
        &mut self,
        index: usize,
        input: Option<&str>,
        done: bool,
        events: &mut Vec<StreamEvent>,
    ) -> Result<(), ProviderError> {
        let (property, buffer) = self.slots[index].grammar.as_mut().ok_or_else(|| {
            ProviderError::Protocol("Responses custom input references a non-grammar tool".into())
        })?;
        let delta = if done {
            buffer.close(property, input)
        } else {
            buffer.append(property, input.unwrap_or_default())
        }
        .map_err(ProviderError::Protocol)?;
        if let Some(delta) = delta {
            self.append(index, &delta, events);
        }
        Ok(())
    }
    fn end(&mut self, index: usize, events: &mut Vec<StreamEvent>) {
        let slot = &mut self.slots[index];
        if slot.ended {
            return;
        }
        slot.ended = true;
        events.push(match slot.kind {
            Kind::Text => StreamEvent::TextEnd {
                content_index: index,
                text_signature: slot.signature.as_ref().map(Value::to_string),
            },
            Kind::Thinking => StreamEvent::ThinkingEnd {
                content_index: index,
                thinking_signature: slot.signature.as_ref().map(Value::to_string),
            },
            Kind::Tool => StreamEvent::ToolCallEnd {
                content_index: index,
                thought_signature: None,
            },
        });
    }
    fn try_consume_fast_delta(
        &mut self,
        data: &str,
        events: &mut Vec<StreamEvent>,
    ) -> Result<bool, ProviderError> {
        let Ok(parsed) = serde_json::from_str::<FastResponsesDelta<'_>>(data) else {
            return Ok(false);
        };
        let Some(kind) = parsed.kind else {
            return Ok(false);
        };
        let id = parsed.item_id.as_deref().unwrap_or_default();
        match kind {
            "response.output_text.delta"
            | "response.refusal.delta"
            | "response.reasoning_text.delta"
            | "response.reasoning_summary_text.delta" => {
                let slot_kind = if kind.contains("reasoning") {
                    Kind::Thinking
                } else {
                    Kind::Text
                };
                let found = parsed
                    .output_index
                    .and_then(|i| self.outputs.get(&i).copied())
                    .or_else(|| {
                        (!id.is_empty())
                            .then(|| self.ids.get(id).copied())
                            .flatten()
                    })
                    .or_else(|| {
                        (parsed.output_index.is_none() && id.is_empty())
                            .then(|| {
                                self.slots
                                    .iter()
                                    .rposition(|s| s.kind == slot_kind && !s.done)
                            })
                            .flatten()
                    });
                let Some(index) = found else {
                    return Ok(false);
                };
                if self.slots[index].kind != slot_kind {
                    return Err(ProviderError::Protocol(
                        "Responses output index changed item type".into(),
                    ));
                }
                if let Some(output) = parsed.output_index {
                    self.outputs.insert(output, index);
                }
                if !id.is_empty() && !self.ids.contains_key(id) {
                    self.ids.insert(id.to_owned(), index);
                }
                let delta = parsed.delta.as_deref().unwrap_or_default();
                if !delta.is_empty() && slot_kind == Kind::Thinking {
                    let separators =
                        std::mem::take(&mut self.slots[index].pending_summary_separators);
                    if separators > 0 {
                        self.append(index, &"\n\n".repeat(separators), events);
                    }
                }
                self.append(index, delta, events);
                Ok(true)
            }
            "response.function_call_arguments.delta" | "response.custom_tool_call_input.delta" => {
                let found = parsed
                    .output_index
                    .and_then(|i| self.outputs.get(&i).copied())
                    .or_else(|| {
                        (!id.is_empty())
                            .then(|| self.ids.get(id).copied())
                            .flatten()
                    });
                if let Some(index) = found {
                    if self.slots[index].kind != Kind::Tool {
                        return Err(ProviderError::Protocol(
                            "Responses tool delta references a non-tool item".into(),
                        ));
                    }
                    if kind == "response.custom_tool_call_input.delta" {
                        self.grammar_input(index, parsed.delta.as_deref(), false, events)?;
                    } else {
                        self.append(index, parsed.delta.as_deref().unwrap_or_default(), events);
                    }
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    pub(super) fn consume(&mut self, data: &str) -> Result<Vec<StreamEvent>, ProviderError> {
        let mut events = Vec::new();
        self.consume_into(data, &mut events)?;
        Ok(events)
    }

    pub(super) fn consume_into(
        &mut self,
        data: &str,
        events: &mut Vec<StreamEvent>,
    ) -> Result<(), ProviderError> {
        if data.contains(".delta\"") && self.try_consume_fast_delta(data, events)? {
            return Ok(());
        }
        let value: Value = serde_json::from_str(data).map_err(|e| {
            ProviderError::Protocol(format!("invalid OpenAI Responses SSE JSON: {e}"))
        })?;
        let kind = value["type"].as_str().unwrap_or_default();
        if let Some((provider, model_id, api, data)) = &self.background_deferred
            && matches!(
                kind,
                "response.created" | "response.queued" | "response.in_progress"
            )
        {
            let response = &value["response"];
            let status = response["status"].as_str();
            if matches!(status, Some("queued" | "in_progress"))
                && let Some(resp_id) = response["id"].as_str().filter(|id| !id.is_empty())
            {
                self.terminal = true;
                events.push(StreamEvent::metadata(ResponseMetadataPatch {
                    response_model: response["model"]
                        .as_str()
                        .filter(|m| *m != self.requested_model)
                        .map(str::to_owned),
                    response_id: Some(resp_id.to_owned()),
                    raw_stop_reason: status.map(str::to_owned),
                    deferred: Some(Box::new(DeferredHandle {
                        provider: provider.clone(),
                        model_id: model_id.clone(),
                        api: api.clone(),
                        id: resp_id.to_owned(),
                        expires_at: None,
                        poll_after_ms: Some(2_000),
                        data: data.clone(),
                    })),
                    ..Default::default()
                }));
                events.push(StreamEvent::done(StopReason::Deferred, Usage::default()));
                return Ok(());
            }
        }
        if matches!(
            kind,
            "response.created"
                | "response.completed"
                | "response.done"
                | "response.incomplete"
                | "response.failed"
        ) {
            let response = &value["response"];
            let status = response["status"].as_str();
            let reason = response["incomplete_details"]["reason"].as_str();
            let patch = ResponseMetadataPatch {
                response_model: response["model"]
                    .as_str()
                    .filter(|m| *m != self.requested_model)
                    .map(str::to_owned),
                response_id: response["id"].as_str().map(str::to_owned),
                raw_stop_reason: if kind == "response.created" {
                    None
                } else {
                    match (status, reason) {
                        (Some(s), Some(r)) => Some(format!("{s}.{r}")),
                        (Some(s), None) => Some(s.into()),
                        (None, Some(r)) => Some(r.into()),
                        _ => None,
                    }
                },
                end_turn: response["end_turn"].as_bool(),
                ..Default::default()
            };
            if patch != ResponseMetadataPatch::default() {
                events.push(StreamEvent::metadata(patch));
            }
        }
        match kind {
            "response.output_item.added" | "response.output_item.done" => {
                let item = &value["item"];
                let kind = match item["type"].as_str() {
                    Some("message") => Kind::Text,
                    Some("reasoning") => Kind::Thinking,
                    Some("function_call" | "custom_tool_call") => Kind::Tool,
                    _ => return Ok(()),
                };
                let index = self.slot(&value, kind, events)?;
                if kind == Kind::Tool {
                    if let Some(namespace) = item["namespace"].as_str() {
                        events.push(StreamEvent::ContentMetadata {
                            content_index: index,
                            metadata: ContentMetadata::ToolCall {
                                namespace: Some(namespace.into()),
                            },
                        });
                    }
                    if item["type"] == "custom_tool_call" {
                        self.grammar_input(
                            index,
                            item["input"].as_str(),
                            value["type"] == "response.output_item.done",
                            events,
                        )?;
                    } else if let Some(args) = item["arguments"].as_str() {
                        self.final_text(index, args, events)?;
                    }
                }
                if value["type"] == "response.output_item.done" {
                    self.slots[index].pending_summary_separators = 0;
                    match kind {
                        Kind::Thinking => {
                            let text = joined(item, "summary", "text", "\n\n");
                            let text = if text.is_empty() {
                                joined(item, "content", "text", "\n\n")
                            } else {
                                text
                            };
                            self.final_text(index, &text, events)?;
                            self.slots[index].signature = Some(item.clone());
                        }
                        Kind::Text => {
                            let text = item["content"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .filter_map(|c| {
                                    c["text"].as_str().or_else(|| c["refusal"].as_str())
                                })
                                .collect::<String>();
                            self.final_text(index, &text, events)?;
                            if let Some(id) = item["id"].as_str() {
                                let mut signature = json!({"v":1,"id":id});
                                if let Some(phase) = item["phase"]
                                    .as_str()
                                    .filter(|p| matches!(*p, "commentary" | "final_answer"))
                                {
                                    signature["phase"] = json!(phase);
                                }
                                self.slots[index].signature = Some(signature);
                            }
                        }
                        Kind::Tool => {}
                    }
                    self.slots[index].done = true;
                    // Keep reasoning open until the terminal response can backfill encrypted_content.
                    if kind != Kind::Thinking {
                        self.end(index, events);
                    }
                }
            }
            "response.output_text.delta"
            | "response.refusal.delta"
            | "response.reasoning_text.delta"
            | "response.reasoning_summary_text.delta" => {
                let slot_kind = if kind.contains("reasoning") {
                    Kind::Thinking
                } else {
                    Kind::Text
                };
                let index = self.slot(&value, slot_kind, events)?;
                let delta = value["delta"].as_str().unwrap_or_default();
                if !delta.is_empty() && slot_kind == Kind::Thinking {
                    let separators =
                        std::mem::take(&mut self.slots[index].pending_summary_separators);
                    self.append(index, &"\n\n".repeat(separators), events);
                }
                self.append(index, delta, events);
            }
            "response.reasoning_summary_part.done" => {
                let index = self.slot(&value, Kind::Thinking, events)?;
                // Final summaries join parts without a trailing separator. Unlike Pi's
                // mutable partial message, semantic deltas cannot retract that suffix.
                // Defer separators until more reasoning arrives; final_text can also
                // supply them from the completed item when later deltas are absent.
                self.slots[index].pending_summary_separators += 1;
            }
            "response.function_call_arguments.delta"
            | "response.function_call_arguments.done"
            | "response.custom_tool_call_input.delta"
            | "response.custom_tool_call_input.done" => {
                let index = value["output_index"]
                    .as_u64()
                    .and_then(|i| self.outputs.get(&i).copied())
                    .or_else(|| {
                        value["item_id"]
                            .as_str()
                            .and_then(|id| self.ids.get(id).copied())
                    });
                if let Some(index) = index {
                    if self.slots[index].kind != Kind::Tool {
                        return Err(ProviderError::Protocol(
                            "Responses tool delta references a non-tool item".into(),
                        ));
                    }
                    if kind.contains("custom_tool_call_input") {
                        self.grammar_input(
                            index,
                            value[if kind.ends_with(".done") {
                                "input"
                            } else {
                                "delta"
                            }]
                            .as_str(),
                            kind.ends_with(".done"),
                            events,
                        )?;
                    } else if kind.ends_with(".done") {
                        self.final_text(
                            index,
                            value["arguments"].as_str().unwrap_or_default(),
                            events,
                        )?;
                    } else {
                        self.append(index, value["delta"].as_str().unwrap_or_default(), events);
                    }
                }
            }
            "response.completed" | "response.done" | "response.incomplete" => {
                self.terminal = true;
                let response = &value["response"];
                for item in response["output"].as_array().into_iter().flatten() {
                    if item["type"] == "reasoning"
                        && item["encrypted_content"].is_string()
                        && let Some(index) =
                            item["id"].as_str().and_then(|id| self.ids.get(id).copied())
                        && let Some(signature) = &mut self.slots[index].signature
                        && !signature["encrypted_content"].is_string()
                    {
                        signature["encrypted_content"] = item["encrypted_content"].clone();
                    }
                }
                if let Some(diagnostic) = reasoning_removal_diagnostic(response) {
                    events.push(StreamEvent::metadata(ResponseMetadataPatch {
                        diagnostics: Some(vec![diagnostic]),
                        ..Default::default()
                    }));
                }
                let status = response["status"].as_str();
                let incomplete_reason = response["incomplete_details"]["reason"].as_str();
                let reason = if status == Some("failed") || status == Some("cancelled") {
                    let message = response
                        .pointer("/error/message")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .unwrap_or_else(|| {
                            format!("OpenAI Responses request {}", status.unwrap_or("failed"))
                        });
                    self.pending_error = Some(ProviderError::Failure(message));
                    return Ok(());
                } else if status == Some("incomplete") || kind == "response.incomplete" {
                    if incomplete_reason == Some("max_output_tokens") {
                        StopReason::Length
                    } else {
                        let message = incomplete_reason
                            .map(|r| format!("Response incomplete: {r}"))
                            .unwrap_or_else(|| {
                                "Response incomplete without a provider reason".to_string()
                            });
                        self.pending_error = Some(ProviderError::Failure(message));
                        return Ok(());
                    }
                } else if self.slots.iter().any(|s| s.kind == Kind::Tool) {
                    StopReason::ToolUse
                } else {
                    StopReason::Stop
                };
                if reason == StopReason::ToolUse
                    && self
                        .slots
                        .iter()
                        .any(|slot| slot.kind == Kind::Tool && !slot.done)
                {
                    self.pending_error = Some(ProviderError::Protocol(
                        "Responses stream completed with an unfinished tool call".into(),
                    ));
                    return Ok(());
                }
                for index in 0..self.slots.len() {
                    self.end(index, events);
                }
                let mut usage = super::response_usage(response);
                if let Some(model_spec) = &self.model_spec {
                    let response_tier = response["service_tier"].as_str();
                    let effective_tier = super::resolve_effective_service_tier(
                        response_tier,
                        self.request_service_tier.as_deref(),
                        self.is_codex,
                    );
                    super::apply_service_tier_pricing(
                        &mut usage,
                        model_spec,
                        effective_tier,
                        self.is_codex,
                    );
                }
                events.push(StreamEvent::done(reason, usage));
            }
            "response.failed" | "error" => {
                self.terminal = true;
                let message = value
                    .pointer("/response/error/message")
                    .or_else(|| value.get("message"))
                    .and_then(Value::as_str)
                    .unwrap_or("OpenAI Responses request failed");
                self.pending_error = Some(ProviderError::Failure(message.into()));
            }
            _ => {}
        }
        Ok(())
    }
    pub(super) fn finish(&mut self) -> Vec<StreamEvent> {
        if !self.terminal {
            self.pending_error = Some(ProviderError::Protocol(
                "OpenAI Responses stream ended before a terminal response event".into(),
            ));
        }
        Vec::new()
    }
}
fn joined(item: &Value, key: &str, field: &str, separator: &str) -> String {
    item[key]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v[field].as_str())
        .collect::<Vec<_>>()
        .join(separator)
}

fn reasoning_removal_diagnostic(
    response: &Value,
) -> Option<std::sync::Arc<serde_json::value::RawValue>> {
    let transformations = response.get("input_transformations")?.as_array()?;
    let removals: Vec<Value> = transformations
        .iter()
        .filter(|entry| {
            entry["type"] == "reasoning"
                && entry["action"] == "removed"
                && entry["reason"].as_str() != Some("turn_boundary")
        })
        .map(|entry| {
            json!({
                "type": entry["type"],
                "id": entry["id"],
                "action": entry["action"],
                "reason": entry["reason"],
            })
        })
        .collect();
    if removals.is_empty() {
        return None;
    }
    let diagnostic = json!({
        "type": "openai_input_transformations",
        "timestamp": now_ms(),
        "details": {
            "transformations": removals
        }
    });
    serde_json::to_vec(&diagnostic)
        .ok()
        .and_then(|bytes| pi_core::json::parse_raw_value(&bytes).ok())
}
