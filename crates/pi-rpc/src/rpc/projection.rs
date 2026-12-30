//! JSON wire projection helpers for session state, model catalogs, stats, inspect, and trees.

use pi_agent::QueueMode;
use pi_agent::permissions::InteractivePermissionController;
use pi_core::{ContentBlock, Message, ModelSpec, StopReason, ThinkingLevel};
use pi_session::{
    Session, SessionDocument, SessionEntry, SessionManagerError, SessionRecord, SessionReplacement,
    aggregate_document_usage, current_session_context_tokens,
};
use serde_json::{Map, Value, json};

use crate::json_wire::session_entry_json;

pub(super) fn state_json(
    session: &Session,
    permissions: Option<&InteractivePermissionController>,
) -> Result<Value, String> {
    let snapshot = session.snapshot();
    let location = session.location();
    let config = session.config();
    let model = session
        .catalog()
        .model(&snapshot.agent.provider_id, &snapshot.agent.model_id)
        .map(|model| model_json(&model))
        .transpose()?;
    let mut state = omit_null_fields(json!({
        "model": model,
        "thinkingLevel": snapshot.agent.thinking_level,
        "isStreaming": snapshot.agent.is_running || session.has_active_run(),
        "isCompacting": snapshot.compaction.is_some(),
        "isSuspending": snapshot.is_suspending,
        "isSuspended": snapshot.suspended.is_some(),
        "suspendReason": snapshot.suspended,
        "canContinueStopped": session.can_continue_stopped(),
        "steeringMode": queue_mode_name(config.steering_mode()),
        "followUpMode": queue_mode_name(config.follow_up_mode()),
        "sessionFile": location.file_path(),
        "sessionId": session.id(),
        "sessionName": snapshot.name,
        "autoCompactionEnabled": config.auto_compaction_enabled(),
        "autoRetryEnabled": config.auto_retry_enabled(),
        "messageCount": session.context_messages().map_err(|error| error.to_string())?.len(),
        "pendingMessageCount": snapshot.queue.steering.len() + snapshot.queue.follow_up.len(),
        "pendingRecovery": snapshot.pending_recovery,
    }));
    if let Value::Object(map) = &mut state {
        let mut capabilities = json!({
            "ephemeralMcp": true,
            "workspace": true,
            "runs": true,
            "suspend": true,
            "sessionInspect": true,
        });
        if let Some(workspace) = workspace_state_json(session) {
            map.insert("workspace".to_owned(), workspace);
        }
        if let Some(ctrl) = permissions {
            map.insert("permissionMode".to_owned(), json!(ctrl.mode().as_str()));
            map.insert("permissionRules".to_owned(), json!(ctrl.rules()));
            capabilities["permissions"] = json!(true);
        }
        map.insert("capabilities".to_owned(), capabilities);
    }
    Ok(state)
}

fn workspace_state_json(session: &Session) -> Option<Value> {
    let header = session.history().header();
    let raw = header.metadata.as_deref()?;
    let metadata: serde_json::Map<String, Value> = serde_json::from_str(raw.get()).ok()?;
    let workspace_obj = metadata.get("pi-rs.workspace").and_then(Value::as_object);
    let preset_name = metadata
        .get("pi-rs.workspace-preset")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty());
    let confine_to_roots = metadata
        .get("pi-rs.workspace-confine")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    if workspace_obj.is_none() && preset_name.is_none() {
        return None;
    }

    let mut projected = serde_json::Map::new();
    if let Some(name) = preset_name {
        projected.insert("presetName".to_owned(), Value::String(name.to_owned()));
    }
    if confine_to_roots {
        projected.insert("confineToRoots".to_owned(), Value::Bool(true));
    }
    if let Some(spec) = workspace_obj {
        if let Some(primary_root) = spec.get("primaryRoot").cloned() {
            projected.insert("primaryRoot".to_owned(), primary_root);
        }
        if let Some(execution_dir) = spec.get("executionDir").cloned() {
            projected.insert("executionDir".to_owned(), execution_dir);
        }
        if let Some(roots) = spec.get("roots").cloned() {
            projected.insert("roots".to_owned(), roots);
        }
    }
    Some(Value::Object(projected))
}

pub(super) fn available_thinking_levels(session: &Session) -> Vec<ThinkingLevel> {
    let state = session.snapshot().agent;
    let Some(model) = session.catalog().model(&state.provider_id, &state.model_id) else {
        return ThinkingLevel::ALL.to_vec();
    };
    model.supported_thinking_levels()
}

pub(super) fn model_json(model: &ModelSpec) -> Result<Value, String> {
    let mut value = serde_json::to_value(model).map_err(|error| error.to_string())?;
    let object = value
        .as_object_mut()
        .ok_or_else(|| "model projection is not an object".to_string())?;
    if object.get("baseUrl").is_none_or(Value::is_null) {
        object.insert(
            "baseUrl".to_string(),
            Value::String(model.base_url.clone().unwrap_or_default()),
        );
    }
    Ok(value)
}

pub(super) fn omit_null_fields(mut value: Value) -> Value {
    if let Value::Object(object) = &mut value {
        object.retain(|_, value| !value.is_null());
    }
    value
}

fn queue_mode_name(mode: QueueMode) -> &'static str {
    match mode {
        QueueMode::All => "all",
        QueueMode::OneAtATime => "one-at-a-time",
    }
}

pub(super) fn replacement_cancelled(replacement: SessionReplacement) -> bool {
    replacement == SessionReplacement::Cancelled
}

pub(super) fn success_response(id: Option<&str>, command: &str, data: Option<Value>) -> Value {
    let mut object = Map::new();
    if let Some(id) = id {
        object.insert("id".to_string(), Value::String(id.to_string()));
    }
    object.insert("type".to_string(), Value::String("response".to_string()));
    object.insert("command".to_string(), Value::String(command.to_string()));
    object.insert("success".to_string(), Value::Bool(true));
    if let Some(data) = data {
        object.insert("data".to_string(), data);
    }
    Value::Object(object)
}

pub(super) fn error_response(id: Option<&str>, command: &str, error: &str) -> Value {
    let mut object = Map::new();
    if let Some(id) = id {
        object.insert("id".to_string(), Value::String(id.to_string()));
    }
    object.insert("type".to_string(), Value::String("response".to_string()));
    object.insert("command".to_string(), Value::String(command.to_string()));
    object.insert("success".to_string(), Value::Bool(false));
    object.insert("error".to_string(), Value::String(error.to_string()));
    Value::Object(object)
}

pub(super) fn session_stats_json(session: &Session) -> Result<Value, String> {
    let location = session.location();
    let document = session
        .history()
        .shared_document()
        .map_err(|error| error.to_string())?;
    let mut user_messages = 0usize;
    let mut assistant_messages = 0usize;
    let mut tool_results = 0usize;
    let mut tool_calls = 0usize;
    let mut total_messages = 0usize;
    for record in &document.entries {
        if let SessionEntry::Message(message) = record.entry.as_ref() {
            total_messages += 1;
            match message.message.as_standard() {
                Some(Message::User(_)) => user_messages += 1,
                Some(Message::Assistant(message)) => {
                    assistant_messages += 1;
                    tool_calls += message.tool_calls().len();
                }
                Some(Message::ToolResult(_)) => {
                    tool_results += 1;
                }
                Some(Message::System(_) | Message::Custom(_)) | None => {}
            }
        }
    }
    let usage = aggregate_document_usage(&document);
    let mut value = json!({
        "sessionFile": location.file_path(),
        "sessionId": session.id(),
        "userMessages":user_messages,
        "assistantMessages":assistant_messages,
        "toolCalls":tool_calls,
        "toolResults":tool_results,
        "totalMessages":total_messages,
        "tokens":{
            "input":usage.input,
            "output":usage.output,
            "cacheRead":usage.cache_read,
            "cacheWrite":usage.cache_write,
            "total":usage.input.saturating_add(usage.output).saturating_add(usage.cache_read).saturating_add(usage.cache_write),
        },
        "cost":usage.cost.total,
    });
    let context_window = session.active_context_window().filter(|window| *window > 0);
    if let Some(context_window) = context_window {
        let branch = document
            .branch()
            .map_err(|error| error.to_string())?
            .into_iter()
            .cloned()
            .collect::<Vec<_>>();
        let messages = session
            .context_messages()
            .map_err(|error| error.to_string())?;
        let tokens = current_session_context_tokens(&branch, &messages)
            .map_err(|error| error.to_string())?
            .map(|usage| usage.tokens);
        value["contextUsage"] = json!({
            "tokens":tokens,
            "contextWindow":context_window,
            "percent":tokens.map(|tokens| tokens as f64 / context_window as f64 * 100.0),
        });
    }
    if let Some(budget) = session.estimated_context_budget() {
        let budget_value = serde_json::to_value(budget).map_err(|error| error.to_string())?;
        value["contextBudget"] = omit_null_fields(budget_value);
    }
    Ok(omit_null_fields(value))
}

fn estimate_bytes_tokens(bytes: usize) -> u64 {
    u64::try_from(bytes.div_ceil(4)).unwrap_or(u64::MAX)
}

fn tool_schema_estimated_tokens(spec: &pi_core::ToolSpec) -> u64 {
    let name_len = serde_json::to_string(&spec.name).map_or(spec.name.len() + 2, |s| s.len());
    let desc_len =
        serde_json::to_string(&spec.description).map_or(spec.description.len() + 2, |s| s.len());
    let schema_bytes = b"{\"name\":,\"description\":,\"parameters\":}".len()
        + name_len
        + desc_len
        + spec.parameters.get().len();
    estimate_bytes_tokens(schema_bytes)
}

pub(super) fn session_inspect_json(session: &Session) -> Result<Value, String> {
    let location = session.location();
    let snapshot = session.snapshot();
    let catalog = session.catalog();
    let inventory = session.runtime_inventory();
    let inspection = session.inspect_system_prompt();

    let active_set: std::collections::HashSet<&str> =
        inspection.active_tools.iter().map(String::as_str).collect();
    let hidden_set: std::collections::HashSet<&str> =
        inspection.hidden_tools.iter().map(String::as_str).collect();

    let sections = inspection
        .sections
        .iter()
        .map(|(name, content)| {
            json!({
                "name": name,
                "content": content,
                "charCount": content.chars().count(),
                "estimatedTokens": estimate_bytes_tokens(content.len()),
            })
        })
        .collect::<Vec<_>>();

    let contributions = inspection
        .contributions
        .iter()
        .filter(|contribution| !contribution.text.is_empty())
        .map(|contribution| {
            let included = inspection.text.contains(&contribution.text);
            json!({
                "category": contribution.category,
                "name": contribution.name,
                "estimatedTokens": estimate_bytes_tokens(contribution.text.len()),
                "included": included,
            })
        })
        .collect::<Vec<_>>();

    let mut tool_catalog = catalog
        .tool_infos()
        .into_iter()
        .map(|info| {
            let origin = match info.discovery.origin {
                pi_plugin::ToolOrigin::Local => "local",
                pi_plugin::ToolOrigin::Mcp => "mcp",
            };
            let exposure = match info.discovery.exposure {
                pi_plugin::ToolExposure::Direct => "direct",
                pi_plugin::ToolExposure::Deferred => "deferred",
            };
            let is_active = active_set.contains(info.spec.name.as_str());
            let is_hidden = hidden_set.contains(info.spec.name.as_str());
            omit_null_fields(json!({
                "name": info.spec.name,
                "description": info.spec.description,
                "origin": origin,
                "exposure": exposure,
                "namespace": info.discovery.namespace.as_ref().map(|ns| ns.name.as_str()),
                "isActive": is_active,
                "isHidden": is_hidden,
                "schemaEstimatedTokens": tool_schema_estimated_tokens(&info.spec),
            }))
        })
        .collect::<Vec<_>>();
    tool_catalog.sort_by(|left, right| {
        let l_name = left.get("name").and_then(Value::as_str).unwrap_or("");
        let r_name = right.get("name").and_then(Value::as_str).unwrap_or("");
        l_name.cmp(r_name)
    });

    let project_resource = |entry: &pi_session::StartupResourceEntry| {
        omit_null_fields(json!({
            "scope": entry.scope,
            "source": entry.source,
            "name": entry.name,
            "path": entry.path,
        }))
    };

    let inventory_diagnostics = inventory
        .diagnostics()
        .iter()
        .map(|diag| {
            omit_null_fields(json!({
                "category": diag.category,
                "message": diag.message,
                "winner": diag.winner,
                "loser": diag.loser,
            }))
        })
        .collect::<Vec<_>>();

    let plugin_diagnostics = catalog
        .plugin_diagnostics()
        .into_iter()
        .map(|diag| {
            omit_null_fields(json!({
                "pluginId": diag.plugin_id,
                "hook": diag.hook,
                "sourcePath": diag.source_path,
                "message": diag.message,
            }))
        })
        .collect::<Vec<_>>();

    let resource_diagnostics = catalog
        .resource_diagnostics()
        .into_iter()
        .map(|diag| {
            omit_null_fields(json!({
                "kind": diag.kind,
                "message": diag.message,
                "path": diag.path.as_ref().map(|path| path.display().to_string()),
                "source": diag.source,
            }))
        })
        .collect::<Vec<_>>();

    let warming_mode = session.cache_warming_mode();
    let warming_status = session.cache_warming_status();
    let warming_state = match warming_status.state {
        pi_session::CacheWarmingState::Inactive => "inactive",
        pi_session::CacheWarmingState::Scheduled => "scheduled",
        pi_session::CacheWarmingState::Refreshing => "refreshing",
    };

    let cwd = session
        .history()
        .header()
        .wire_field_as::<String>("cwd")
        .ok()
        .flatten();

    Ok(omit_null_fields(json!({
        "sessionId": session.id(),
        "sessionFile": location.file_path(),
        "sessionName": snapshot.name,
        "cwd": cwd,
        "prompt": {
            "text": inspection.text,
            "charCount": inspection.text.chars().count(),
            "byteCount": inspection.text.len(),
            "estimatedTokens": estimate_bytes_tokens(inspection.text.len()),
            "isOverridden": inspection.is_overridden,
            "sections": sections,
            "contributions": contributions,
        },
        "tools": {
            "active": inspection.active_tools,
            "hidden": inspection.hidden_tools,
            "catalog": tool_catalog,
        },
        "inventory": {
            "contextFiles": inventory.context_files().iter().map(project_resource).collect::<Vec<_>>(),
            "skills": inventory.skills().iter().map(project_resource).collect::<Vec<_>>(),
            "prompts": inventory.prompts().iter().map(project_resource).collect::<Vec<_>>(),
            "jsExtensions": inventory.js_extensions(),
            "nativePlugins": inventory.configured_native_plugins(),
            "diagnostics": inventory_diagnostics,
        },
        "runtime": {
            "pluginOrder": catalog.plugin_order(),
            "pluginDiagnostics": plugin_diagnostics,
            "resourceDiagnostics": resource_diagnostics,
            "cacheWarmingMode": warming_mode.as_str(),
            "cacheWarmingState": warming_state,
            "cacheWarmingReason": warming_status.reason,
        },
    })))
}

pub(super) fn tree_json(document: &SessionDocument) -> Result<Vec<Value>, String> {
    // Pre-index children by parent_id and latest legacy label record by targetId
    // in a single O(N) pass instead of scanning all entries per node (O(N^2)).
    let mut children_by_parent: std::collections::HashMap<Option<&str>, Vec<&SessionRecord>> =
        std::collections::HashMap::with_capacity(document.entries.len());
    let mut latest_label_record: std::collections::HashMap<String, &SessionRecord> =
        std::collections::HashMap::new();
    let has_labels = !document.labels.is_empty();

    for record in &document.entries {
        children_by_parent
            .entry(record.parent_id.as_deref())
            .or_default()
            .push(record);
        if has_labels
            && let SessionEntry::Custom(custom) = record.entry.as_ref()
            && custom.custom_type == "pi.coding-agent.legacy.label"
            && let Some(target_id) = custom
                .data
                .as_ref()
                .and_then(|data| crate::json_wire::raw_json_stack_safe(data).ok())
                .and_then(|data| {
                    data.get("targetId")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                })
        {
            latest_label_record.insert(target_id, record);
        }
    }

    for (parent, entries) in &mut children_by_parent {
        if parent.is_some() && entries.len() > 1 {
            entries.sort_by_key(|record| record.timestamp_ms);
        }
    }

    fn build_children(
        document: &SessionDocument,
        children_by_parent: &std::collections::HashMap<Option<&str>, Vec<&SessionRecord>>,
        latest_label_record: &std::collections::HashMap<String, &SessionRecord>,
        parent: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let Some(entries) = children_by_parent.get(&parent) else {
            return Ok(Vec::new());
        };
        entries
            .iter()
            .map(|record| {
                let mut node = json!({
                    "entry":session_entry_json(record, document)?,
                    "children":build_children(document, children_by_parent, latest_label_record, Some(&record.id))?,
                });
                if let Some(label) = document.labels.get(&record.id) {
                    node["label"] = json!(label);
                    if let Some(change) = latest_label_record.get(&record.id) {
                        node["labelTimestamp"] = session_entry_json(change, document)?["timestamp"].clone();
                    }
                }
                Ok(node)
            })
            .collect()
    }

    build_children(document, &children_by_parent, &latest_label_record, None)
}

pub(super) fn user_entry_text(record: &SessionRecord) -> Option<String> {
    let SessionEntry::Message(message) = record.entry.as_ref() else {
        return None;
    };
    let Some(Message::User(user)) = message.message.as_standard() else {
        return None;
    };
    Some(
        user.content
            .iter()
            .filter_map(|content| match content {
                ContentBlock::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(""),
    )
}

pub(super) fn fork_error(error: SessionManagerError) -> String {
    match error {
        SessionManagerError::Session(pi_session::SessionError::History(
            pi_session::HistoryError::InvalidForkTarget(_),
        )) => "Invalid entry ID for forking".to_string(),
        error => error.to_string(),
    }
}

pub(super) fn last_assistant_text(session: &Session) -> Option<String> {
    session
        .context_messages()
        .ok()?
        .iter()
        .rev()
        .filter_map(|message| match message.as_standard() {
            Some(Message::Assistant(message)) => Some(message),
            _ => None,
        })
        .find(|message| {
            message.stop_reason == StopReason::Stop || message.content.iter()
            .any(|block| matches!(block, ContentBlock::Text(text) if !text.text.trim().is_empty()))
        })
        .map(|message| {
            message
                .content
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::Text(text) => Some(text.text.as_str()),
                    _ => None,
                })
                .collect::<String>()
                .trim()
                .to_string()
        })
        .filter(|text| !text.is_empty())
}
