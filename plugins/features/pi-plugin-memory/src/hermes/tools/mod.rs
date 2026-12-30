//! Thin Pi `Tool` adapters for Hermes `memory` and optional external memory provider tools.

mod external;
mod memory;

use std::sync::Arc;

use pi_contract::{RegisterContext, ToolError};
use pi_core::ToolResult;
use serde_json::Value;

use crate::hermes::core_memory::CoreMemoryStore;
use crate::hermes::model::StoreError;
use crate::hermes::providers::MemoryCoordinator;
use crate::hermes::raw_json;
use crate::hermes::review::execution::HermesRuns;

pub(crate) fn register(
    context: &mut RegisterContext<'_>,
    core_memory: Arc<CoreMemoryStore>,
    coordinator: Arc<MemoryCoordinator>,
    runs: Arc<HermesRuns>,
) -> pi_contract::Result<()> {
    context.register_tool(Arc::new(memory::MemoryTool::new(core_memory, runs)))?;
    external::register(context, coordinator)?;
    context.register_tool_presenter(Arc::new(crate::hermes::presentation::HermesMemoryPresenter));
    Ok(())
}

pub(super) fn tool_json(text: impl Into<String>, details: Value, is_error: bool) -> ToolResult {
    ToolResult {
        structured_content: None,
        content: vec![pi_core::ContentBlock::Text(pi_core::TextContent::new(text))],
        details: Some(raw_json(&details)),
        usage: None,
        added_tool_names: None,
        is_error,
        terminate: false,
    }
}

pub(super) fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, ToolError> {
    input
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ToolError::InvalidArguments(format!("{key} must be a non-empty string")))
}

pub(super) fn optional_string(input: &Value, key: &str) -> Option<String> {
    input
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

pub(crate) fn percent_encode(value: &str) -> String {
    value
        .bytes()
        .fold(String::with_capacity(value.len()), |mut out, b| {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                out.push(b as char);
            } else {
                use std::fmt::Write;
                let _ = write!(out, "%{b:02X}");
            }
            out
        })
}

pub(super) fn store_error(error: StoreError) -> ToolError {
    ToolError::Execution(error.to_string())
}
