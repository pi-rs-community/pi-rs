//! Zero-lease cold history projection (`session/getHistory`) backed by `SqliteSessionRepo`
//! read-only WAL connections and legacy `.jsonl` fallback.

use std::path::{Path, PathBuf};

use pi::session::{SessionDocument, SessionEntry, SessionHeader, SessionRecord, SessionState};
use pi_core::{ContentBlock, Message};
use pi_session_store::SessionLeaseInfo;
use pi_workspace::SessionHeaderWorkspaceExt as _;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::MuxError;

/// Informational lease holder metadata returned when another active process owns a session lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaseContentionInfo {
    pub session_id: String,
    pub holder_kind: String,
    pub holder_id: String,
    pub pid: u32,
    pub expires_at_ms: i64,
}

impl From<SessionLeaseInfo> for LeaseContentionInfo {
    fn from(info: SessionLeaseInfo) -> Self {
        Self {
            session_id: info.session_id,
            holder_kind: info.holder_kind.as_str().to_owned(),
            holder_id: info.holder_id,
            pid: info.pid,
            expires_at_ms: info.expires_at_ms,
        }
    }
}

/// Model identifier pair projected from a session journal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColdSessionModel {
    pub provider: String,
    pub id: String,
}

/// Full read-only session history projection returned by `session/getHistory` without
/// booting an Agent runtime, MCP servers, JS plugins, or acquiring a SQLite write lease.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColdSessionHistory {
    pub session_id: String,
    pub cwd: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_preset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ColdSessionModel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_mode: Option<String>,
    pub messages: Vec<Value>,
    pub fork_messages: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tree: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leaf_id: Option<String>,
    pub stats: Value,
    pub is_live: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leased_elsewhere: Option<LeaseContentionInfo>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subagent_checkpoints: Vec<Value>,
}

/// Projects a [`ColdSessionHistory`] directly from a read-only `(SessionHeader, SessionState)`
/// pair (loaded from SQLite WAL reader or `.jsonl` file) with zero Agent instantiation.
#[allow(clippy::too_many_arguments)]
pub fn project_cold_history_from_state(
    header: &SessionHeader,
    state: &SessionState,
    default_cwd: &Path,
    session_file: Option<&Path>,
    default_permission_mode: Option<String>,
    include_tree: bool,
    is_live: bool,
    leased_elsewhere: Option<LeaseContentionInfo>,
) -> Result<ColdSessionHistory, MuxError> {
    let context = state
        .context(header)
        .map_err(|err| MuxError::Storage(format!("failed projecting session context: {err}")))?;
    let document = state.document(header);

    let cwd = header
        .extra
        .get("cwd")
        .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok())
        .map(PathBuf::from)
        .unwrap_or_else(|| default_cwd.to_path_buf());

    let parsed_meta = header
        .metadata
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
    let workspace_preset = parsed_meta
        .as_ref()
        .and_then(|v| v.get("pi-rs.workspace-preset"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    let workspace = header
        .workspace()
        .ok()
        .flatten()
        .and_then(|spec| serde_json::to_value(spec).ok());

    let name = document
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    let model = context.model.map(|m| ColdSessionModel {
        provider: m.provider.to_string(),
        id: m.model_id.to_string(),
    });
    let thinking_level = (!context.thinking_level.is_empty()).then_some(context.thinking_level);

    let messages = context
        .messages
        .into_iter()
        .map(|msg| serde_json::to_value(msg).unwrap_or(Value::Null))
        .collect::<Vec<_>>();

    let fork_messages = document
        .entries
        .iter()
        .filter_map(|record| {
            user_entry_text_for_fork(record)
                .filter(|text| !text.is_empty())
                .map(|text| json!({ "entryId": record.id, "text": text }))
        })
        .collect::<Vec<_>>();

    let leaf_id = state.leaf_id();
    let tree = if include_tree {
        Some(project_tree_json(&document))
    } else {
        None
    };

    let stats = build_cold_stats_json(&header.id, &document, session_file);
    let subagent_checkpoints = extract_subagent_checkpoints(&document);

    Ok(ColdSessionHistory {
        session_id: header.id.clone(),
        cwd,
        workspace_preset,
        workspace,
        name,
        model,
        thinking_level,
        permission_mode: default_permission_mode,
        messages,
        fork_messages,
        tree,
        leaf_id,
        stats,
        is_live,
        leased_elsewhere,
        subagent_checkpoints,
    })
}

pub(super) fn extract_subagent_checkpoints(document: &SessionDocument) -> Vec<Value> {
    document
        .entries
        .iter()
        .filter_map(|record| {
            let SessionEntry::Custom(custom) = record.entry.as_ref() else {
                return None;
            };
            if custom.custom_type != "pi.subagents.agent" {
                return None;
            }
            let data = custom
                .data
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok())
                .unwrap_or(Value::Null);
            let mut obj = serde_json::Map::new();
            obj.insert("id".to_owned(), json!(record.id));
            if let Some(ref parent_id) = record.parent_id {
                obj.insert("parentId".to_owned(), json!(parent_id));
            }
            obj.insert("timestamp".to_owned(), json!(record.timestamp_ms));
            obj.insert("type".to_owned(), json!("custom"));
            obj.insert("customType".to_owned(), json!(custom.custom_type));
            obj.insert("data".to_owned(), data);
            Some(Value::Object(obj))
        })
        .collect()
}

fn user_entry_text_for_fork(record: &SessionRecord) -> Option<String> {
    let SessionEntry::Message(entry) = record.entry.as_ref() else {
        return None;
    };
    let Some(Message::User(user)) = entry.message.as_standard() else {
        return None;
    };
    let text = user
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    Some(text)
}

pub(super) fn build_cold_stats_json(
    session_id: &str,
    document: &SessionDocument,
    session_file: Option<&Path>,
) -> Value {
    let mut user_messages = 0usize;
    let mut assistant_messages = 0usize;
    let mut tool_results = 0usize;
    let mut tool_calls = 0usize;
    let mut total_messages = 0usize;
    let mut input_tokens = 0u64;
    let mut output_tokens = 0u64;
    let mut cache_read = 0u64;
    let mut cache_write = 0u64;
    let mut cost_total = 0.0f64;

    for record in &document.entries {
        if let SessionEntry::Message(message) = record.entry.as_ref() {
            total_messages += 1;
            match message.message.as_standard() {
                Some(Message::User(_)) => user_messages += 1,
                Some(Message::Assistant(assistant)) => {
                    assistant_messages += 1;
                    tool_calls += assistant.tool_calls().len();
                    input_tokens = input_tokens.saturating_add(assistant.usage.input);
                    output_tokens = output_tokens.saturating_add(assistant.usage.output);
                    cache_read = cache_read.saturating_add(assistant.usage.cache_read);
                    cache_write = cache_write.saturating_add(assistant.usage.cache_write);
                    cost_total += assistant.usage.cost.total;
                }
                Some(Message::ToolResult(_)) => tool_results += 1,
                Some(Message::System(_) | Message::Custom(_)) | None => {}
            }
        }
    }

    let mut stats = json!({
        "sessionId": session_id,
        "userMessages": user_messages,
        "assistantMessages": assistant_messages,
        "toolCalls": tool_calls,
        "toolResults": tool_results,
        "totalMessages": total_messages,
        "tokens": {
            "input": input_tokens,
            "output": output_tokens,
            "cacheRead": cache_read,
            "cacheWrite": cache_write,
            "total": input_tokens
                .saturating_add(output_tokens)
                .saturating_add(cache_read)
                .saturating_add(cache_write),
        },
        "cost": cost_total,
    });
    if let Some(path) = session_file
        && let Some(obj) = stats.as_object_mut()
    {
        obj.insert("sessionFile".to_owned(), json!(path));
    }
    stats
}

fn project_tree_json(document: &SessionDocument) -> Value {
    let entries = document
        .entries
        .iter()
        .map(|record| {
            let mut obj = serde_json::Map::new();
            obj.insert("id".to_owned(), json!(record.id));
            if let Some(ref parent_id) = record.parent_id {
                obj.insert("parentId".to_owned(), json!(parent_id));
            }
            obj.insert("timestamp".to_owned(), json!(record.timestamp_ms));
            if let Some(label) = document.labels.get(&record.id) {
                obj.insert("label".to_owned(), json!(label));
            }
            let kind = match record.entry.as_ref() {
                SessionEntry::Message(_) => "message",
                SessionEntry::ThinkingLevelChange(_) => "thinking_level_change",
                SessionEntry::ModelChange(_) => "model_change",
                SessionEntry::ActiveToolsChange(_) => "active_tools_change",
                SessionEntry::Compaction(_) => "compaction",
                SessionEntry::BranchSummary(_) => "branch_summary",
                SessionEntry::ContextEdit(_) => "context_edit",
                SessionEntry::Custom(_) => "custom",
                SessionEntry::CustomMessage(_) => "custom_message",
            };
            obj.insert("type".to_owned(), json!(kind));
            Value::Object(obj)
        })
        .collect::<Vec<_>>();
    Value::Array(entries)
}
