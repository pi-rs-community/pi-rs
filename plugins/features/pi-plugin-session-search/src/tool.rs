//! 4-shape `session_search` `Tool` adapter and `ToolPresenter`.

use std::sync::Arc;

use async_trait::async_trait;
use pi_core::{ContentBlock, TextContent, ToolCallId, ToolExecutionMode, ToolResult, ToolSpec};
use pi_plugin::{
    FrameStyle, Presentation, PresentationDensity, PresentationIconSet, SemanticColor, StatusIcon,
    StyleColor, Tool, ToolContext, ToolError, ToolPresentationContext, ToolPresenter,
    ToolUpdateSink, ViewBlock, ViewLine, ViewSpan, ViewStyle,
};
use serde_json::{Value, json, value::RawValue};

use crate::index::{
    SessionMessageView, SessionQuery, SessionQueryResult, SessionSearchIndex, parse_role_filter,
};

pub const SESSION_SEARCH_TOOL_NAME: &str = "session_search";

const SESSION_SEARCH_DESCRIPTION: &str = r#"Search, browse, read, and scroll across past user Pi coding sessions using four retrieval shapes:

1. Browse (no query, no session_id): List recent user sessions sorted newest-first with project, source, title, and message count.
2. Discovery (query): Full-text FTS5 search across message content, tool call names, and tool call arguments, deduplicated by session lineage. Returns session_id and message_id/seq anchors.
3. Read (session_id): Read messages from a specific session chronologically with offset/limit pagination and optional role_filter.
4. Scroll (session_id + around_message_id): View a contextual window of messages before and after a specific message_id or seq number, with prev_anchor/next_anchor cursors.

Examples:
- {} -> browse recent sessions
- {"query": "database migration", "role_filter": "user,assistant,tool"} -> discover matching sessions
- {"session_id": "abc123", "limit": 20, "offset": 0} -> read a session transcript
- {"session_id": "abc123", "around_message_id": "msg-42", "window": 5} -> inspect context around a hit"#;

pub struct SessionSearchTool {
    index: Arc<SessionSearchIndex>,
}

impl SessionSearchTool {
    pub fn new(index: Arc<SessionSearchIndex>) -> Self {
        Self { index }
    }
}

#[async_trait]
impl Tool for SessionSearchTool {
    fn permission_profile(&self, _args: &RawValue) -> pi_plugin::ToolPermissionProfile {
        pi_plugin::ToolPermissionProfile::read_only().with_rule_name("SessionSearch")
    }

    fn spec(&self) -> ToolSpec {
        let parameters = json!({
            "type": "object",
            "properties": {
                "query": { "type": "string", "description": "Full-text search query (Discovery mode). Matches message content, tool names, and tool arguments." },
                "session_id": { "type": "string", "description": "Session ID or unique prefix (Read mode; combine with around_message_id for Scroll mode)." },
                "around_message_id": { "type": "string", "description": "Message ID or seq number to center the Scroll window around (requires session_id)." },
                "window": { "type": "number", "description": "Messages before and after the anchor in Scroll mode (default: 5, min: 1, max: 20).", "minimum": 1, "maximum": 20 },
                "role_filter": { "type": "string", "description": "Comma-separated roles to include: user, assistant, tool, system (optional)." },
                "role": { "type": "string", "enum": ["user", "assistant", "tool", "system"], "description": "Single-role filter alias for role_filter (optional)." },
                "project": { "type": "string", "description": "Filter by project name (optional)." },
                "source": { "type": "string", "description": "Filter by session source, e.g. cli (optional)." },
                "since": { "type": "string", "description": "Filter sessions/messages at or after this ISO-8601 timestamp (optional)." },
                "offset": { "type": "number", "description": "Pagination offset for Browse or Read mode (default: 0).", "minimum": 0 },
                "limit": { "type": "number", "description": "Maximum results to return (default: 10 for Browse/Discovery, 20 for Read; max: 20 for Discovery, 50 for Browse/Read).", "minimum": 1, "maximum": 50 },
                "snippetChars": { "type": "number", "description": "Maximum characters per message snippet (default: 1200, max: 4000).", "minimum": 100, "maximum": 4000 }
            },
            "additionalProperties": false
        });
        ToolSpec {
            output_schema: None,
            constrained_sampling: None,
            name: SESSION_SEARCH_TOOL_NAME.to_string(),
            label: "Session Search".to_string(),
            description: SESSION_SEARCH_DESCRIPTION.to_string(),
            parameters: Arc::from(
                serde_json::value::to_raw_value(&parameters).expect("serialize schema"),
            ),
            execution_mode: ToolExecutionMode::Parallel,
            prompt_snippet: Some("Browse, search, read, and scroll past sessions".to_string()),
            prompt_guidelines: vec![
                "Use session_search with query to discover relevant past sessions, then scroll around a hit with session_id + around_message_id.".to_string(),
                "Call session_search with no arguments (or project/source filters) to browse recent sessions.".to_string(),
            ],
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
        let input: Value = serde_json::from_str(input.get())
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;

        let role_filter_raw = optional_string(&input, "role_filter")
            .or_else(|| optional_string(&input, "roleFilter"))
            .or_else(|| optional_string(&input, "role"));
        let role_filter = match role_filter_raw.as_deref() {
            Some(raw) => match parse_role_filter(raw) {
                Ok(roles) => roles,
                Err(message) => {
                    return Ok(tool_json(
                        message.clone(),
                        json!({"success": false, "message": message}),
                        false,
                    ));
                }
            },
            None => Vec::new(),
        };

        let session_id =
            optional_string(&input, "session_id").or_else(|| optional_string(&input, "sessionId"));
        let around_message_id = optional_string(&input, "around_message_id")
            .or_else(|| optional_string(&input, "aroundMessageId"));
        let query = optional_string(&input, "query");
        let is_read_mode = session_id.is_some() && around_message_id.is_none();
        let default_limit = if is_read_mode { 20 } else { 10 };
        let max_limit = if session_id.is_none() && query.is_some() {
            20
        } else {
            50
        };
        let snippet_chars = number(&input, "snippetChars", 1_200, 100, 4_000);
        let request = SessionQuery {
            query,
            session_id,
            around_message_id,
            window: number(&input, "window", 5, 1, 20),
            role_filter,
            project: optional_string(&input, "project"),
            source: optional_string(&input, "source"),
            since: optional_string(&input, "since"),
            offset: number(&input, "offset", 0, 0, 100_000),
            limit: number(&input, "limit", default_limit, 1, max_limit),
            snippet_chars,
        };

        let index = Arc::clone(&self.index);
        let outcome = tokio::task::spawn_blocking(move || index.query_or_empty(&request))
            .await
            .map_err(|err| ToolError::Execution(format!("session_search task failed: {err}")))?
            .map_err(|err| ToolError::Execution(err.to_string()))?;

        let Some(result) = outcome else {
            return Ok(tool_json(
                "No user sessions indexed yet.",
                json!({"success": false, "message": "No user sessions indexed yet."}),
                false,
            ));
        };

        Ok(render_query_result(result, snippet_chars))
    }
}

fn render_query_result(result: SessionQueryResult, snippet_chars: usize) -> ToolResult {
    match result {
        SessionQueryResult::NotFound { message } => tool_json(
            message.clone(),
            json!({"success": false, "message": message}),
            false,
        ),
        SessionQueryResult::Browse {
            total_sessions,
            offset,
            limit,
            sessions,
        } => {
            let text = if sessions.is_empty() {
                "No matching sessions found.".to_string()
            } else {
                let mut lines = vec![format!(
                    "Showing {} of {} sessions (offset {}, limit {}):",
                    sessions.len(),
                    total_sessions,
                    offset,
                    limit
                )];
                for s in &sessions {
                    let title = s
                        .title
                        .as_deref()
                        .filter(|v| !v.is_empty())
                        .unwrap_or("(untitled)");
                    let parent = s
                        .parent_session_id
                        .as_deref()
                        .map(|p| format!(" | parent: {p}"))
                        .unwrap_or_default();
                    lines.push(format!(
                        "- `{}` | {} | {} | {} | {} msgs{}\n  {}",
                        s.session_id,
                        display_date(&s.started_at),
                        s.project,
                        s.source,
                        s.message_count,
                        parent,
                        title
                    ));
                }
                lines.join("\n")
            };
            let (text, output_truncated) = cap_output(text, 50 * 1024);
            let rows: Vec<Value> = sessions
                .iter()
                .map(|s| {
                    json!({
                        "session_id": s.session_id,
                        "project": s.project,
                        "source": s.source,
                        "parent_session_id": s.parent_session_id,
                        "title": s.title,
                        "started_at": s.started_at,
                        "message_count": s.message_count,
                    })
                })
                .collect();
            tool_json(
                text.clone(),
                json!({
                    "success": true,
                    "mode": "browse",
                    "count": sessions.len(),
                    "total": total_sessions,
                    "offset": offset,
                    "limit": limit,
                    "sessions": rows,
                    "outputChars": text.chars().count(),
                    "outputTruncated": output_truncated,
                }),
                false,
            )
        }
        SessionQueryResult::Discovery {
            query,
            hits,
            deduplicated_sessions,
        } => {
            let text = if hits.is_empty() {
                "No results found. Try a different search term or broader query.".to_string()
            } else {
                let mut blocks = vec![format!(
                    "Found {} results for \"{query}\"{}:",
                    hits.len(),
                    if deduplicated_sessions > 0 {
                        format!(" ({deduplicated_sessions} additional lineage hits collapsed)")
                    } else {
                        String::new()
                    }
                )];
                for hit in &hits {
                    let (snippet, _) = truncate(&hit.snippet, snippet_chars);
                    blocks.push(format!(
                        "---\n{} | {} | {} | session: `{}` | msg: `{}` (#{})\n{}",
                        display_date(&hit.timestamp),
                        hit.project,
                        hit.role,
                        hit.session_id,
                        hit.message_id,
                        hit.seq,
                        snippet
                    ));
                }
                blocks.join("\n\n")
            };
            let (text, output_truncated) = cap_output(text, 50 * 1024);
            let rows: Vec<Value> = hits
                .iter()
                .map(|h| {
                    json!({
                        "session_id": h.session_id,
                        "project": h.project,
                        "source": h.source,
                        "message_id": h.message_id,
                        "seq": h.seq,
                        "role": h.role,
                        "timestamp": h.timestamp,
                        "snippet": truncate(&h.snippet, snippet_chars).0,
                        "match_count_in_lineage": h.match_count_in_lineage,
                    })
                })
                .collect();
            tool_json(
                text.clone(),
                json!({
                    "success": true,
                    "mode": "discovery",
                    "query": query,
                    "count": hits.len(),
                    "deduplicated_sessions": deduplicated_sessions,
                    "hits": rows,
                    "outputChars": text.chars().count(),
                    "outputTruncated": output_truncated,
                }),
                false,
            )
        }
        SessionQueryResult::Read {
            session_id,
            project,
            source,
            total_messages,
            offset,
            limit,
            messages,
        } => {
            let text = format_messages(
                &format!(
                    "Session `{session_id}` ({project}, {source}) — showing {} of {total_messages} messages (offset {offset}, limit {limit}):",
                    messages.len()
                ),
                &messages,
                snippet_chars,
                None,
            );
            let (text, output_truncated) = cap_output(text, 50 * 1024);
            tool_json(
                text.clone(),
                json!({
                    "success": true,
                    "mode": "read",
                    "session_id": session_id,
                    "project": project,
                    "source": source,
                    "total": total_messages,
                    "offset": offset,
                    "limit": limit,
                    "count": messages.len(),
                    "outputChars": text.chars().count(),
                    "outputTruncated": output_truncated,
                }),
                false,
            )
        }
        SessionQueryResult::Scroll {
            session_id,
            project,
            source,
            anchor_seq,
            total_messages,
            prev_anchor,
            next_anchor,
            messages,
        } => {
            let mut header = format!(
                "Session `{session_id}` ({project}, {source}) — window around #{anchor_seq} ({} of {total_messages} messages):",
                messages.len()
            );
            if let Some(prev) = prev_anchor {
                header.push_str(&format!(" prev_anchor=#{prev}"));
            }
            if let Some(next) = next_anchor {
                header.push_str(&format!(" next_anchor=#{next}"));
            }
            let text = format_messages(&header, &messages, snippet_chars, Some(anchor_seq));
            let (text, output_truncated) = cap_output(text, 50 * 1024);
            tool_json(
                text.clone(),
                json!({
                    "success": true,
                    "mode": "scroll",
                    "session_id": session_id,
                    "project": project,
                    "source": source,
                    "anchor_seq": anchor_seq,
                    "prev_anchor": prev_anchor,
                    "next_anchor": next_anchor,
                    "total": total_messages,
                    "count": messages.len(),
                    "outputChars": text.chars().count(),
                    "outputTruncated": output_truncated,
                }),
                false,
            )
        }
    }
}

fn format_messages(
    header: &str,
    messages: &[SessionMessageView],
    snippet_chars: usize,
    anchor_seq: Option<i64>,
) -> String {
    let mut blocks = vec![header.to_string()];
    for m in messages {
        let marker = if anchor_seq == Some(m.seq) {
            " [ANCHOR]"
        } else {
            ""
        };
        let (body, _) = truncate(&m.content, snippet_chars);
        blocks.push(format!(
            "---\n#{} (`{}`) | {} | {}{marker}\n{}",
            m.seq,
            m.message_id,
            m.role,
            display_date(&m.timestamp),
            body
        ));
    }
    blocks.join("\n\n")
}

/// First-party `ToolPresenter` for `session_search` cards.
#[derive(Debug, Clone, Copy, Default)]
pub struct SessionSearchPresenter;

impl ToolPresenter for SessionSearchPresenter {
    fn matches_tool(&self, tool_name: &str) -> bool {
        tool_name == SESSION_SEARCH_TOOL_NAME
    }

    fn present_tool(
        &self,
        ctx: &ToolPresentationContext<'_>,
        _next: &dyn Fn() -> Option<Presentation>,
    ) -> Option<Presentation> {
        if ctx.tool_name != SESSION_SEARCH_TOOL_NAME {
            return None;
        }
        let ascii = ctx.preferences.icon_set == PresentationIconSet::Ascii;
        let sep = if ascii { " | " } else { " · " };
        let session_id = ctx
            .args
            .get("session_id")
            .or_else(|| ctx.args.get("sessionId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let around_message_id = ctx
            .args
            .get("around_message_id")
            .or_else(|| ctx.args.get("aroundMessageId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let query_summary = if let (Some(session), Some(anchor)) = (session_id, around_message_id) {
            format!(
                "scroll {}@{}",
                truncate_chars(session, 16),
                truncate_chars(anchor, 16)
            )
        } else if let Some(session) = session_id {
            format!("read {}", truncate_chars(session, 24))
        } else if let Some(q) = ctx
            .args
            .get("query")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            format!("\"{q}\"")
        } else {
            "browse".to_string()
        };

        let mut header = ViewLine::new(vec![
            ViewSpan::styled("session search", ViewStyle::semantic(SemanticColor::Muted)),
            ViewSpan::styled(sep, ViewStyle::semantic(SemanticColor::Dim)),
            ViewSpan::styled(
                query_summary,
                ViewStyle::slot("memory.accent", SemanticColor::Accent).bold(),
            ),
        ]);
        if let Some(role) = ctx
            .args
            .get("role_filter")
            .or_else(|| ctx.args.get("roleFilter"))
            .or_else(|| ctx.args.get("role"))
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            header.push(ViewSpan::styled(
                format!("{sep}role:{role}"),
                ViewStyle::semantic(SemanticColor::Dim),
            ));
        }
        if let Some(source) = ctx
            .args
            .get("source")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            header.push(ViewSpan::styled(
                format!("{sep}source:{source}"),
                ViewStyle::semantic(SemanticColor::Dim),
            ));
        }
        if let Some(project) = ctx.args.get("project").and_then(Value::as_str) {
            header.push(ViewSpan::styled(
                format!("{sep}{project}"),
                ViewStyle::semantic(SemanticColor::Dim),
            ));
        }

        let max_lines = match ctx.preferences.density {
            PresentationDensity::Comfortable => 6,
            PresentationDensity::Compact => 3,
        };
        let mut body = Vec::new();
        if ctx.is_error {
            let err = extract_presenter_text(ctx)
                .or_else(|| ctx.error_message.map(|s| s.trim().to_string()))
                .unwrap_or_default();
            if !err.is_empty() {
                body.push(ViewBlock::Paragraph {
                    text: err,
                    style: ViewStyle::semantic(SemanticColor::Error),
                    max_lines: (!ctx.expanded).then_some(2),
                    tail: false,
                });
            }
        } else if let Some(text) = extract_presenter_text(ctx) {
            body.push(ViewBlock::Paragraph {
                text,
                style: ViewStyle::semantic(SemanticColor::ToolOutput),
                max_lines: (!ctx.expanded).then_some(max_lines),
                tail: false,
            });
        }

        let rail = if ctx.is_error {
            StyleColor::slot("memory.rail.error", SemanticColor::Error)
        } else if ctx.is_partial() {
            StyleColor::slot("memory.rail.active", SemanticColor::BorderAccent)
        } else {
            StyleColor::slot("memory.rail", SemanticColor::BorderMuted)
        };
        let icon = if ctx.is_partial() {
            StatusIcon::spinner(ViewStyle::semantic(SemanticColor::Accent))
        } else if ctx.is_error {
            StatusIcon::symbol(
                if ascii { "x" } else { "✗" },
                ViewStyle::semantic(SemanticColor::Error),
            )
        } else {
            StatusIcon::symbol(
                if ascii { "?" } else { "⌕" },
                ViewStyle::slot("memory.accent", SemanticColor::Accent),
            )
        };

        Some(Presentation {
            frame: FrameStyle::Rail { color: rail },
            icon: Some(icon),
            header,
            body,
            footer: None,
            collapsible: true,
        })
    }
}

fn extract_presenter_text(ctx: &ToolPresentationContext<'_>) -> Option<String> {
    if let Some(res) = ctx.render_result
        && let Some(blocks) = res.get("content").and_then(Value::as_array)
    {
        let texts: Vec<&str> = blocks
            .iter()
            .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|b| b.get("text").and_then(Value::as_str))
            .collect();
        if !texts.is_empty() {
            let joined = texts.join("\n").replace('\r', "");
            let trimmed = joined.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    ctx.fallback_output
        .map(|s| s.replace('\r', ""))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let keep = max_chars.saturating_sub(1);
    let mut out: String = text.chars().take(keep).collect();
    out.push('…');
    out
}

fn tool_json(text: impl Into<String>, details: Value, is_error: bool) -> ToolResult {
    ToolResult {
        structured_content: None,
        content: vec![ContentBlock::Text(TextContent::new(text))],
        details: serde_json::value::to_raw_value(&details)
            .ok()
            .map(Arc::from),
        usage: None,
        added_tool_names: None,
        is_error,
        terminate: false,
    }
}

fn optional_string(input: &Value, key: &str) -> Option<String> {
    input
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(ToString::to_string)
}

fn number(input: &Value, key: &str, default: usize, min: usize, max: usize) -> usize {
    input
        .get(key)
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite())
        .map(|v| v.floor().clamp(min as f64, max as f64) as usize)
        .unwrap_or(default)
}

fn truncate(text: &str, limit: usize) -> (String, bool) {
    let count = text.chars().count();
    if count <= limit {
        return (text.to_string(), false);
    }
    let prefix: String = text.chars().take(limit).collect();
    (
        format!("{prefix}\n... (truncated, {count} chars total)"),
        true,
    )
}

fn cap_output(text: String, limit: usize) -> (String, bool) {
    let count = text.chars().count();
    if count <= limit {
        return (text, false);
    }
    let suffix = format!("\n... (output truncated, {count} chars total)");
    let keep = limit.saturating_sub(suffix.chars().count());
    let prefix: String = text.chars().take(keep).collect();
    (format!("{prefix}{suffix}"), true)
}

fn display_date(value: &str) -> String {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let trimmed = value.trim();
    if trimmed.parse::<jiff::Timestamp>().is_ok()
        && let Some(date_prefix) = trimmed.get(..10)
        && let Ok(date) = date_prefix.parse::<jiff::civil::Date>()
        && let Some(&month_abbr) = MONTHS.get((date.month() - 1) as usize)
    {
        return format!("{month_abbr} {}, {:04}", date.day(), date.year());
    }
    value.to_string()
}
