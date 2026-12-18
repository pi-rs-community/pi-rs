//! Zero-DOM Pi v4 JSONL header/usage extractors and fast `.git/HEAD` lookup.

use std::borrow::Cow;
use std::path::Path;
use std::sync::Arc;

use pi_core::Usage;
use serde::Deserialize;
use serde_json::value::RawValue;

use super::snapshot::{add_usage_inplace, cache_hit_rate};

#[derive(Deserialize)]
struct SessionHeaderEnvelope<'a> {
    #[serde(default)]
    metadata: Option<WorkspacePresetMeta<'a>>,
}

#[derive(Deserialize)]
struct WorkspacePresetMeta<'a> {
    #[serde(rename = "pi-rs.workspace-preset", default)]
    preset: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct EntryUsageEnvelope<'a> {
    #[serde(rename = "type", default)]
    kind: Option<Cow<'a, str>>,
    #[serde(default)]
    message: Option<MessageUsageEnvelope<'a>>,
    #[serde(default)]
    usage: Option<Usage>,
}

#[derive(Deserialize)]
struct MessageUsageEnvelope<'a> {
    #[serde(default)]
    role: Option<Cow<'a, str>>,
    #[serde(default)]
    usage: Option<Usage>,
}

/// Extracts `pi-rs.workspace-preset` from a serialized Pi v4 session header's `metadata` map
/// without allocating a full JSON DOM tree.
pub fn parse_workspace_preset_from_header(header: &RawValue) -> Option<String> {
    let parsed: SessionHeaderEnvelope<'_> = serde_json::from_str(header.get()).ok()?;
    parsed
        .metadata
        .and_then(|meta| meta.preset)
        .map(|name| name.trim().to_owned())
        .filter(|name| !name.is_empty())
}

/// Aggregates cumulative [`Usage`] and latest prompt cache-hit rate from Pi v4 session entries
/// using a targeted streaming deserializer that skips message content and image payloads.
pub fn aggregate_entries_usage(entries: &[Arc<RawValue>]) -> (Usage, Option<f64>) {
    let mut total = Usage::default();
    let mut latest_cache_hit_rate = None;

    for raw in entries {
        let Ok(entry) = serde_json::from_str::<EntryUsageEnvelope<'_>>(raw.get()) else {
            continue;
        };
        match entry.kind.as_deref() {
            Some("message") => {
                let Some(msg) = entry.message else {
                    continue;
                };
                let Some(usage) = msg.usage else {
                    continue;
                };
                match msg.role.as_deref() {
                    Some("assistant") => {
                        add_usage_inplace(&mut total, &usage);
                        if let Some(rate) = cache_hit_rate(&usage) {
                            latest_cache_hit_rate = Some(rate);
                        }
                    }
                    Some("toolResult") => {
                        add_usage_inplace(&mut total, &usage);
                    }
                    _ => {}
                }
            }
            Some("compaction" | "branch_summary") => {
                if let Some(usage) = entry.usage {
                    add_usage_inplace(&mut total, &usage);
                }
            }
            _ => {}
        }
    }

    (total, latest_cache_hit_rate)
}

/// Fast, non-blocking `.git/HEAD` branch lookup supporting normal repositories and git worktrees.
pub fn read_fast_git_branch(cwd: &Path) -> Option<String> {
    pi_tui_support::git::detect_git_branch(cwd)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_dom_usage_aggregator_skips_huge_content_and_non_assistant_entries() {
        let huge_text = "x".repeat(64 * 1024);
        let user = serde_json::value::to_raw_value(&serde_json::json!({
            "type": "message",
            "message": { "role": "user", "content": huge_text }
        }))
        .unwrap();
        let custom = serde_json::value::to_raw_value(&serde_json::json!({
            "type": "custom",
            "message": "not-an-object"
        }))
        .unwrap();
        let assistant = serde_json::value::to_raw_value(&serde_json::json!({
            "type": "message",
            "message": {
                "role": "assistant",
                "content": [{ "type": "image", "data": huge_text }],
                "usage": {
                    "input": 300,
                    "output": 100,
                    "cacheRead": 700,
                    "cacheWrite": 0,
                    "totalTokens": 1100,
                    "cost": { "input": 0.003, "output": 0.005, "cacheRead": 0.001, "cacheWrite": 0.0, "total": 0.009 }
                }
            }
        }))
        .unwrap();

        let (usage, rate) =
            aggregate_entries_usage(&[Arc::from(user), Arc::from(custom), Arc::from(assistant)]);
        assert_eq!(usage.input, 300);
        assert_eq!(usage.output, 100);
        assert_eq!(usage.cache_read, 700);
        assert!((usage.cost.total - 0.009).abs() < 1e-6);
        assert!((rate.unwrap() - 70.0).abs() < 0.01);
    }
}
