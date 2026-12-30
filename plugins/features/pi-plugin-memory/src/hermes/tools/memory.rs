//! `memory` tool adapter over `CoreMemoryStore`.

use std::sync::Arc;

use async_trait::async_trait;
use pi_core::{ToolCallId, ToolExecutionMode, ToolResult, ToolSpec};
use pi_plugin::{Tool, ToolContext, ToolError, ToolUpdateSink};
use serde_json::{Value, json, value::RawValue};

use super::{optional_string, required, store_error, tool_json};
use crate::hermes::config::{MEMORY_TOOL_DESCRIPTION, char_len};
use crate::hermes::core_memory::{
    CoreMemoryStore, MemoryMutationOperation, MemoryResult, MutationAction, PendingMemoryRequest,
    should_stage,
};
use crate::hermes::model::MemoryTarget;
use crate::hermes::review::execution::{HermesRunKind, HermesRunState, HermesRuns};
use crate::hermes::{env, parse_json, raw_json};

pub(super) struct MemoryTool {
    core_memory: Arc<CoreMemoryStore>,
    runs: Arc<HermesRuns>,
}

impl MemoryTool {
    pub(super) fn new(core_memory: Arc<CoreMemoryStore>, runs: Arc<HermesRuns>) -> Self {
        Self { core_memory, runs }
    }

    fn execute_memory(
        &self,
        run: Option<&HermesRunState>,
        input: &Value,
    ) -> Result<ToolResult, ToolError> {
        let mut input = input.clone();
        if input.get("content").is_none()
            && let Some(content) = input.get("new_text").cloned()
        {
            input["content"] = content;
        }
        let target = MemoryTarget::parse(
            input
                .get("target")
                .and_then(Value::as_str)
                .unwrap_or("memory"),
        )
        .map_err(store_error)?;
        if !matches!(target, MemoryTarget::Memory | MemoryTarget::User) {
            return Ok(ToolResult::error("memory target must be memory or user"));
        }

        let request = if let Some(ops) = input
            .get("operations")
            .and_then(Value::as_array)
            .filter(|o| !o.is_empty())
        {
            let mut plan = Vec::with_capacity(ops.len());
            for op in ops {
                let action = match op.get("action").and_then(Value::as_str) {
                    Some("add") => MutationAction::Add,
                    Some("replace") => MutationAction::Replace,
                    Some("remove") => MutationAction::Remove,
                    _ => {
                        return self.finish_memory(
                            run,
                            target,
                            MemoryResult::consolidation_error(
                                "Unknown or missing memory action. No operations were applied (batch is all-or-nothing).",
                            ),
                        );
                    }
                };
                plan.push(MemoryMutationOperation {
                    action,
                    content: optional_string(op, "content")
                        .or_else(|| optional_string(op, "new_text")),
                    old_text: optional_string(op, "old_text"),
                });
            }
            PendingMemoryRequest::Batch { operations: plan }
        } else {
            match required(&input, "action")? {
                "add" => PendingMemoryRequest::Add {
                    content: required(&input, "content")?.to_string(),
                },
                "replace" => PendingMemoryRequest::Replace {
                    old_text: required(&input, "old_text")?.to_string(),
                    content: required(&input, "content")?.to_string(),
                },
                "remove" => PendingMemoryRequest::Remove {
                    old_text: required(&input, "old_text")?.to_string(),
                },
                _ => return Ok(ToolResult::error("Unknown memory action")),
            }
        };

        let run_kind = run.map(|s| s.kind).unwrap_or(HermesRunKind::Foreground);
        let result = if let Some(reason) =
            should_stage(run_kind, &request, self.core_memory.config())
        {
            let (mut validation, would_change) = self
                .core_memory
                .validate_request(target, &request)
                .map_err(store_error)?;
            if !validation.success || !would_change {
                if !validation.success {
                    add_wrong_target_hint(&self.core_memory, target, &request, &mut validation);
                }
                return self.finish_memory(run, target, validation);
            }
            let base_fp = self
                .core_memory
                .target_fingerprint(target)
                .map_err(store_error)?;
            let origin = match run_kind {
                HermesRunKind::Foreground => "foreground",
                HermesRunKind::Review => "background_review",
            };
            let entry = self
                .core_memory
                .approval()
                .stage(target, request, origin, reason, base_fp)
                .map_err(store_error)?;
            MemoryResult {
                success: true,
                done: Some(true),
                staged: Some(true),
                pending_id: Some(entry.id.clone()),
                target: Some(target),
                message: Some(format!(
                    "Memory change staged for approval ({reason}; id: {}). Run `/memory pending` or `/memory approve {}` to commit.",
                    entry.id, entry.id
                )),
                ..MemoryResult::default()
            }
        } else {
            let mut applied = self
                .core_memory
                .apply_pending_request(target, &request)
                .map_err(store_error)?;
            if !applied.success {
                add_wrong_target_hint(&self.core_memory, target, &request, &mut applied);
            }
            applied
        };
        self.finish_memory(run, target, result)
    }

    fn finish_memory(
        &self,
        run: Option<&HermesRunState>,
        target: MemoryTarget,
        result: MemoryResult,
    ) -> Result<ToolResult, ToolError> {
        let result = match run {
            Some(run) => run.consolidation.observe(result),
            None => result,
        };
        let retryable = result.consolidation_failure && result.done != Some(true);
        let is_error = !result.success;
        let mut details = serde_json::to_value(&result).unwrap_or_else(|_| json!({}));
        if is_error {
            if retryable {
                let current_entries = self.core_memory.entries(target).map_err(store_error)?;
                let current = char_len(&current_entries.join("\n§\n"));
                if details.get("current_entries").is_none() {
                    details["current_entries"] = json!(&current_entries);
                }
                if details.get("usage").is_none() {
                    let limit = if target == MemoryTarget::User {
                        self.core_memory.config().user_char_limit
                    } else {
                        self.core_memory.config().memory_char_limit
                    };
                    details["usage"] = json!(format!("{current}/{limit} chars"));
                }
                details["guidance"] = json!(
                    "Use replace/remove or an atomic operations batch to consolidate, then retry within this turn."
                );
            }
        } else {
            details["done"] = json!(true);
            if details.get("staged").and_then(Value::as_bool) == Some(true) {
                let id = details
                    .get("pending_id")
                    .and_then(Value::as_str)
                    .unwrap_or("pending");
                details["_change"] = json!(format!("Memory staged: {} ({id})", target.as_str()));
            } else if details.get("message").and_then(Value::as_str)
                != Some("Entry already exists (no duplicate added).")
            {
                details["_change"] = json!(format!("Memory updated: {}", target.as_str()));
            }
            if let Some(obj) = details.as_object_mut() {
                obj.remove("entries");
            }
        }
        Ok(tool_json(details.to_string(), details, is_error))
    }
}

#[async_trait]
impl Tool for MemoryTool {
    fn permission_profile(&self, _args: &RawValue) -> pi_plugin::ToolPermissionProfile {
        pi_plugin::ToolPermissionProfile::owner_preauthorized_state().with_rule_name("Memory")
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            output_schema: None,
            constrained_sampling: None,
            name: "memory".to_string(),
            label: "Memory".to_string(),
            description: MEMORY_TOOL_DESCRIPTION.to_string(),
            parameters: raw_json(&json!({
                "type": "object",
                "properties": {
                    "action": { "type": "string", "enum": ["add", "replace", "remove"] },
                    "target": { "type": "string", "enum": ["memory", "user"] },
                    "content": { "type": "string" },
                    "old_text": { "type": "string" },
                    "new_text": { "type": "string" },
                    "operations": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "action": { "type": "string", "enum": ["add", "replace", "remove"] },
                                "content": { "type": "string" },
                                "new_text": { "type": "string" },
                                "old_text": { "type": "string" }
                            },
                            "required": ["action"]
                        }
                    }
                }
            })),
            execution_mode: ToolExecutionMode::Sequential,
            prompt_snippet: Some("Save durable user facts and notes.".to_string()),
            prompt_guidelines: Vec::new(),
        }
    }

    async fn execute(
        &self,
        context: ToolContext,
        _tool_call_id: ToolCallId,
        input: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        context.signal().check().map_err(|_| ToolError::Aborted)?;
        let input: Value =
            parse_json(&input).map_err(|e| ToolError::InvalidArguments(e.to_string()))?;
        let run = self.runs.get(context.run_id());
        if context.run_id().is_some() && run.is_none() {
            return Err(ToolError::Execution(
                "Hermes invocation state is unavailable. Recreate a review after reloading its generation.".into(),
            ));
        }
        let _cwd =
            env::require_cwd(context.env()).map_err(|e| ToolError::Execution(e.to_string()))?;
        let tool = Self {
            core_memory: Arc::clone(&self.core_memory),
            runs: Arc::clone(&self.runs),
        };
        let res = tokio::task::spawn_blocking(move || tool.execute_memory(run.as_deref(), &input))
            .await
            .map_err(|e| ToolError::Execution(format!("memory task failed: {e}")))??;
        context.signal().check().map_err(|_| ToolError::Aborted)?;
        Ok(res)
    }
}

fn add_wrong_target_hint(
    store: &CoreMemoryStore,
    target: MemoryTarget,
    req: &PendingMemoryRequest,
    res: &mut MemoryResult,
) {
    let (PendingMemoryRequest::Replace { old_text, .. }
    | PendingMemoryRequest::Remove { old_text }) = req
    else {
        return;
    };
    if !res
        .error
        .as_deref()
        .is_some_and(|e| e.starts_with("No entry matched"))
    {
        return;
    }
    let alts: Vec<_> = store
        .matching_targets(old_text)
        .into_iter()
        .filter(|c| *c != target)
        .collect();
    if alts.is_empty() {
        return;
    }
    let targets = alts
        .iter()
        .map(|t| format!("\"{}\"", t.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
    res.error = Some(format!(
        "No match in target \"{}\"; matching entry found in {targets}. Retry with the displayed target.",
        target.as_str()
    ));
    res.matching_targets = alts;
}
