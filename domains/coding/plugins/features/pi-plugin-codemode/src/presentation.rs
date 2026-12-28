//! Frontend-agnostic [`Presentation`] IR presenter for `codemode`.

use std::time::{SystemTime, UNIX_EPOCH};

use pi_contract::{
    ActivitySnapshot, ActivityStatus, FrameStyle, Presentation, PresentationDensity,
    PresentationIconSet, SemanticColor, StatusIcon, StyleColor, ToolPresentationContext,
    ToolPresenter, TreeNode, ViewBlock, ViewLine, ViewSpan, ViewStyle,
};
use serde_json::Value;

use crate::CODEMODE_TOOL_NAME;

/// First-party [`ToolPresenter`] for `codemode` JavaScript tool-composition calls.
pub struct CodemodePresenter;

impl ToolPresenter for CodemodePresenter {
    fn matches_tool(&self, tool_name: &str) -> bool {
        tool_name == CODEMODE_TOOL_NAME
    }

    fn subscribes_to_activities(&self, _tool_name: &str) -> bool {
        true
    }

    fn present_tool(
        &self,
        ctx: &ToolPresentationContext<'_>,
        _next: &dyn Fn() -> Option<Presentation>,
    ) -> Option<Presentation> {
        let ascii = ctx.preferences.icon_set == PresentationIconSet::Ascii;
        let sep = if ascii { " | " } else { " · " };
        let compact = ctx.preferences.density == PresentationDensity::Compact;

        let linked_codemode = ctx
            .activities
            .by_tool_call(ctx.tool_call_id)
            .filter(|activity| activity.kind == CODEMODE_TOOL_NAME);
        let activity_detail = linked_codemode.and_then(|activity| {
            activity
                .detail
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok())
        });

        let calls = activity_detail
            .as_ref()
            .and_then(|d| d.get("calls"))
            .and_then(Value::as_array)
            .or_else(|| {
                ctx.details()
                    .and_then(|d| d.get("calls"))
                    .and_then(Value::as_array)
            })
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let running_calls = calls
            .iter()
            .filter(|call| call.get("status").and_then(Value::as_str) == Some("running"))
            .count();

        let mut header_spans = vec![ViewSpan::styled(
            CODEMODE_TOOL_NAME,
            ViewStyle::slot("codemode.title", SemanticColor::ToolTitle).bold(),
        )];
        if !calls.is_empty() {
            let word = if calls.len() == 1 { "call" } else { "calls" };
            header_spans.push(ViewSpan::styled(
                format!("{sep}{} {word}", calls.len()),
                ViewStyle::slot("codemode.meta", SemanticColor::Muted),
            ));
            if running_calls > 0 {
                header_spans.push(ViewSpan::styled(
                    format!(" ({running_calls} running)"),
                    ViewStyle::semantic(SemanticColor::Accent),
                ));
            }
        } else if ctx.is_partial() {
            header_spans.push(ViewSpan::styled(
                format!("{sep}running"),
                ViewStyle::semantic(SemanticColor::Accent),
            ));
        }
        if let Some(ms) = ctx.duration_ms.filter(|ms| *ms >= 100.0) {
            header_spans.push(ViewSpan::styled(
                format!("{sep}{}", format_duration(ms)),
                ViewStyle::semantic(SemanticColor::Dim),
            ));
        }

        let mut body = Vec::new();
        if let Some(code) = ctx
            .args
            .get("code")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|code| !code.is_empty())
        {
            let lines: Vec<&str> = code.split('\n').collect();
            let code_limit = if ctx.expanded {
                lines.len()
            } else if compact {
                2
            } else {
                3
            };
            let shown = lines
                .iter()
                .take(code_limit)
                .copied()
                .collect::<Vec<_>>()
                .join("\n");
            body.push(ViewBlock::Line(ViewLine::default()));
            body.push(ViewBlock::Code {
                code: shown,
                language: Some("js".to_string()),
                start_line: None,
                max_lines: None,
            });
            if lines.len() > code_limit {
                body.push(ViewBlock::Line(ViewLine::new(vec![ViewSpan::styled(
                    format!(
                        "... ({} more source lines, {} to expand)",
                        lines.len() - code_limit,
                        ctx.expand_hint
                    ),
                    ViewStyle::semantic(SemanticColor::Dim),
                )])));
            }
        }

        if !calls.is_empty() {
            let call_limit = if ctx.expanded {
                calls.len()
            } else if compact {
                3
            } else {
                5
            };
            let start = calls.len().saturating_sub(call_limit);
            let mut nodes = Vec::new();
            if start > 0 {
                let ellipsis = if ascii { "..." } else { "…" };
                nodes.push(TreeNode::leaf(
                    None,
                    ViewLine::new(vec![ViewSpan::styled(
                        format!("{ellipsis} {start} earlier nested calls"),
                        ViewStyle::semantic(SemanticColor::Dim),
                    )]),
                ));
            }
            for call in &calls[start..] {
                nodes.push(nested_call_node(call, ascii, ctx.expanded));
            }
            body.push(ViewBlock::Line(ViewLine::default()));
            body.push(ViewBlock::Tree { nodes });
        }

        if let Some(activity) = linked_codemode {
            let task_id = activity_detail
                .as_ref()
                .and_then(|d| d.get("taskId"))
                .and_then(Value::as_str)
                .unwrap_or_else(|| activity.id.as_str());
            let output_path = activity_detail
                .as_ref()
                .and_then(|d| d.get("outputPath"))
                .and_then(Value::as_str)
                .or_else(|| {
                    ctx.details()
                        .and_then(|d| d.get("outputPath"))
                        .and_then(Value::as_str)
                });
            let preview_tail = activity_detail
                .as_ref()
                .and_then(|d| d.get("previewTail"))
                .and_then(Value::as_str)
                .map(|s| s.replace('\r', ""));
            let (status_label, status_color) = codemode_activity_status(activity.status);
            let mut status_spans = vec![
                ViewSpan::styled(
                    format!("↳ {task_id}{sep}"),
                    ViewStyle::semantic(SemanticColor::Muted),
                ),
                ViewSpan::styled(status_label, ViewStyle::semantic(status_color)),
            ];
            if let Some(elapsed_ms) = activity_elapsed_ms(activity) {
                status_spans.push(ViewSpan::styled(
                    format!(" {}", format_duration(elapsed_ms as f64)),
                    ViewStyle::semantic(SemanticColor::Muted),
                ));
            }
            if let Some(path) = output_path.filter(|p| !p.is_empty()) {
                status_spans.push(ViewSpan::styled(
                    format!("{sep}{path}"),
                    ViewStyle::semantic(SemanticColor::Dim),
                ));
            }
            body.push(ViewBlock::Line(ViewLine::default()));
            body.push(ViewBlock::Line(ViewLine::new(status_spans)));

            let display_output = preview_tail
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| extract_text(ctx).trim().to_string());
            if !display_output.is_empty() {
                let limit = if ctx.expanded {
                    None
                } else if compact {
                    Some(3)
                } else {
                    Some(5)
                };
                body.push(ViewBlock::Line(ViewLine::default()));
                body.push(ViewBlock::Paragraph {
                    text: display_output,
                    style: ViewStyle::semantic(SemanticColor::ToolOutput),
                    max_lines: limit,
                    tail: !ctx.expanded,
                });
            }
        } else {
            let output = extract_text(ctx);
            let trimmed = output.trim();
            if !trimmed.is_empty() {
                let output_lines: Vec<&str> = trimmed.split('\n').collect();
                let limit = if ctx.expanded {
                    output_lines.len()
                } else if compact {
                    3
                } else {
                    6
                };
                let shown = output_lines
                    .iter()
                    .take(limit)
                    .copied()
                    .collect::<Vec<_>>()
                    .join("\n");
                body.push(ViewBlock::Line(ViewLine::default()));
                body.push(ViewBlock::Paragraph {
                    text: shown,
                    style: ViewStyle::semantic(if ctx.is_error {
                        SemanticColor::Error
                    } else {
                        SemanticColor::ToolOutput
                    }),
                    max_lines: None,
                    tail: false,
                });
                if output_lines.len() > limit {
                    body.push(ViewBlock::Line(ViewLine::new(vec![
                        ViewSpan::styled(
                            format!("... ({} more lines, ", output_lines.len() - limit),
                            ViewStyle::semantic(SemanticColor::Muted),
                        ),
                        ViewSpan::styled(ctx.expand_hint, ViewStyle::semantic(SemanticColor::Dim)),
                        ViewSpan::styled(" to expand)", ViewStyle::semantic(SemanticColor::Muted)),
                    ])));
                }
            } else if ctx.is_error
                && let Some(err) = ctx.error_message.filter(|s| !s.trim().is_empty())
            {
                body.push(ViewBlock::Line(ViewLine::default()));
                body.push(ViewBlock::Paragraph {
                    text: err.trim().to_string(),
                    style: ViewStyle::semantic(SemanticColor::Error),
                    max_lines: None,
                    tail: false,
                });
            }

            if ctx.is_partial() {
                let mut hint_spans = Vec::new();
                if let Some(ms) = ctx.duration_ms {
                    hint_spans.push(ViewSpan::styled(
                        format!("Elapsed {}", format_duration(ms)),
                        ViewStyle::semantic(SemanticColor::Muted),
                    ));
                    hint_spans.push(ViewSpan::styled(
                        format!("{sep}Ctrl+B to background"),
                        ViewStyle::semantic(SemanticColor::Dim),
                    ));
                } else {
                    hint_spans.push(ViewSpan::styled(
                        "Ctrl+B to background",
                        ViewStyle::semantic(SemanticColor::Dim),
                    ));
                }
                body.push(ViewBlock::Line(ViewLine::default()));
                body.push(ViewBlock::Line(ViewLine::new(hint_spans)));
            }
        }

        if let Some(full_path) = ctx
            .details()
            .and_then(|d| d.get("fullOutputPath"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            body.push(ViewBlock::Line(ViewLine::default()));
            body.push(ViewBlock::Line(ViewLine::new(vec![ViewSpan::styled(
                format!("[Full output: {full_path}]"),
                ViewStyle::semantic(SemanticColor::Warning),
            )])));
        }

        push_result_images(&mut body, ctx.render_result);

        let bg = if let Some(activity) = linked_codemode {
            if activity.status.is_in_flight() {
                SemanticColor::ToolPendingBg
            } else if matches!(
                activity.status,
                ActivityStatus::Failed | ActivityStatus::TimedOut
            ) {
                SemanticColor::ToolErrorBg
            } else if activity.status == ActivityStatus::Completed {
                SemanticColor::ToolSuccessBg
            } else {
                SemanticColor::ToolPendingBg
            }
        } else if ctx.is_partial() {
            SemanticColor::ToolPendingBg
        } else if ctx.is_error {
            SemanticColor::ToolErrorBg
        } else {
            SemanticColor::ToolSuccessBg
        };
        Some(Presentation {
            frame: FrameStyle::Boxed {
                bg: Some(StyleColor::semantic(bg)),
            },
            icon: None,
            header: ViewLine::new(header_spans),
            body,
            footer: None,
            collapsible: true,
        })
    }
}

fn nested_call_node(call: &Value, ascii: bool, expanded: bool) -> TreeNode {
    let name = call
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("tool")
        .to_string();
    let status = call
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("completed");
    let has_error = call
        .get("error")
        .and_then(Value::as_str)
        .is_some_and(|e| !e.trim().is_empty());

    let (icon, name_style) = match status {
        "running" => (
            StatusIcon::spinner(ViewStyle::semantic(SemanticColor::Accent)),
            ViewStyle::semantic(SemanticColor::Text).bold(),
        ),
        "cancelled" => (
            StatusIcon::symbol(
                if ascii { "!" } else { "⊘" },
                ViewStyle::semantic(SemanticColor::Warning),
            ),
            ViewStyle::semantic(SemanticColor::Warning),
        ),
        "failed" | "error" => (
            StatusIcon::symbol(
                if ascii { "x" } else { "✗" },
                ViewStyle::semantic(SemanticColor::Error),
            ),
            ViewStyle::semantic(SemanticColor::Error),
        ),
        _ if has_error => (
            StatusIcon::symbol(
                if ascii { "x" } else { "✗" },
                ViewStyle::semantic(SemanticColor::Error),
            ),
            ViewStyle::semantic(SemanticColor::Error),
        ),
        _ => (
            StatusIcon::symbol(
                if ascii { "+" } else { "✓" },
                ViewStyle::semantic(SemanticColor::Success),
            ),
            ViewStyle::semantic(SemanticColor::Muted),
        ),
    };

    let mut label = ViewLine::new(vec![ViewSpan::styled(name, name_style)]);
    if let Some(ms) = call
        .get("durationMs")
        .and_then(Value::as_f64)
        .filter(|ms| *ms >= 50.0)
    {
        label.push(ViewSpan::styled(
            format!(" ({})", format_duration(ms)),
            ViewStyle::semantic(SemanticColor::Dim),
        ));
    }
    let mut node = TreeNode::leaf(Some(icon), label);
    if let Some(err) = call
        .get("error")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|e| !e.is_empty())
    {
        let preview = if expanded {
            err.to_string()
        } else {
            err.lines().next().unwrap_or(err).to_string()
        };
        node = node.with_body(vec![ViewBlock::Paragraph {
            text: preview,
            style: ViewStyle::semantic(SemanticColor::Error),
            max_lines: (!expanded).then_some(1),
            tail: false,
        }]);
    }
    node
}

fn extract_text(ctx: &ToolPresentationContext<'_>) -> String {
    if let Some(res) = ctx.render_result
        && let Some(blocks) = res.get("content").and_then(Value::as_array)
    {
        let texts: Vec<&str> = blocks
            .iter()
            .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|b| b.get("text").and_then(Value::as_str))
            .collect();
        if !texts.is_empty() {
            return texts.join("\n").replace('\r', "");
        }
    }
    ctx.fallback_output
        .map(|s| s.replace('\r', ""))
        .unwrap_or_default()
}

fn push_result_images(body: &mut Vec<ViewBlock>, render_result: Option<&Value>) {
    let Some(blocks) = render_result
        .and_then(|v| v.get("content"))
        .and_then(Value::as_array)
    else {
        return;
    };
    for block in blocks {
        if block.get("type").and_then(Value::as_str) != Some("image") {
            continue;
        }
        let mime_type = block
            .get("mimeType")
            .or_else(|| block.get("mime_type"))
            .and_then(Value::as_str)
            .unwrap_or("image/png")
            .to_string();
        if let Some(data) = block.get("data").and_then(Value::as_str)
            && !data.is_empty()
        {
            body.push(ViewBlock::Image {
                alt: mime_type.clone(),
                mime_type,
                data: data.to_string(),
            });
        }
    }
}

fn codemode_activity_status(status: ActivityStatus) -> (&'static str, SemanticColor) {
    match status {
        ActivityStatus::Queued => ("queued", SemanticColor::Muted),
        ActivityStatus::Starting => ("starting", SemanticColor::Accent),
        ActivityStatus::Running => ("running", SemanticColor::Accent),
        ActivityStatus::Suspending => ("suspending", SemanticColor::Warning),
        ActivityStatus::Suspended => ("paused", SemanticColor::Warning),
        ActivityStatus::Interrupting => ("stopping", SemanticColor::Warning),
        ActivityStatus::Completed => ("completed", SemanticColor::Success),
        ActivityStatus::Failed => ("failed", SemanticColor::Error),
        ActivityStatus::Interrupted => ("stopped", SemanticColor::Warning),
        ActivityStatus::TimedOut => ("timed out", SemanticColor::Error),
    }
}

fn activity_elapsed_ms(activity: &ActivitySnapshot) -> Option<u64> {
    let start = activity.started_at_ms?;
    let end = if activity.status.is_in_flight() {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| u64::try_from(d.as_millis()).ok())
            .or(activity.updated_at_ms)?
    } else {
        activity.updated_at_ms?
    };
    Some(end.saturating_sub(start))
}

fn format_duration(ms: f64) -> String {
    if ms < 1_000.0 {
        format!("{}ms", ms.round() as u64)
    } else {
        format!("{:.1}s", (ms / 1_000.0).max(0.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_contract::{ActivityId, ActivityLookup, EmptyActivityLookup, PresentationPreferences};
    use pi_core::ToolCallId;
    use serde_json::json;

    struct SingleActivity(ActivitySnapshot);

    impl ActivityLookup for SingleActivity {
        fn get(&self, id: &ActivityId) -> Option<&ActivitySnapshot> {
            (self.0.id == *id).then_some(&self.0)
        }

        fn by_tool_call(&self, id: &ToolCallId) -> Option<&ActivitySnapshot> {
            (self.0.linked_tool_call_id.as_ref() == Some(id)).then_some(&self.0)
        }

        fn all(&self) -> Vec<&ActivitySnapshot> {
            vec![&self.0]
        }
    }

    #[test]
    fn codemode_presenter_subscribes_and_renders_linked_activity_and_ctrl_b_hint() {
        let presenter = CodemodePresenter;
        assert!(presenter.subscribes_to_activities("codemode"));

        let args = json!({"code": "await tools.bash({command: 'sleep 10'});"});
        let tool_call_id = ToolCallId::new("cm-1");
        let empty = EmptyActivityLookup;
        let partial_ctx = ToolPresentationContext {
            tool_call_id: &tool_call_id,
            tool_name: "codemode",
            args: &args,
            render_result: None,
            preview: None,
            is_pending: false,
            is_running: true,
            is_error: false,
            error_message: None,
            fallback_output: None,
            fallback_detail: None,
            duration_ms: Some(1_200.0),
            expanded: false,
            expand_hint: "ctrl+o",
            width: 100,
            cwd: "/tmp",
            preferences: PresentationPreferences::default(),
            activities: &empty,
        };
        let partial = presenter.present_tool(&partial_ctx, &|| None).unwrap();
        let partial_lines: String = partial
            .body
            .iter()
            .filter_map(|b| match b {
                ViewBlock::Line(l) => {
                    Some(l.spans.iter().map(|s| s.text.as_str()).collect::<String>())
                }
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(partial_lines.contains("Ctrl+B to background"));

        let lookup = SingleActivity(ActivitySnapshot {
            id: ActivityId::new("bg-2"),
            parent_id: None,
            linked_tool_call_id: Some(tool_call_id.clone()),
            kind: "codemode".into(),
            status: ActivityStatus::Running,
            status_bar_label: Some("bg-2: codemode (bash · 0/1 calls)".into()),
            status_bar_compact_label: Some("bg-2".into()),
            started_at_ms: Some(1_000),
            updated_at_ms: Some(5_000),
            detail: Some(crate::raw(&json!({
                "taskId": "bg-2",
                "outputPath": "/tmp/pi-codemode-bg2.log",
                "previewTail": "step 1 ok",
                "calls": [{"name": "bash", "status": "running"}]
            }))),
        });
        let linked_ctx = ToolPresentationContext {
            is_running: false,
            activities: &lookup,
            ..partial_ctx
        };
        let linked = presenter.present_tool(&linked_ctx, &|| None).unwrap();
        assert_eq!(
            linked.frame,
            FrameStyle::Boxed {
                bg: Some(StyleColor::semantic(SemanticColor::ToolPendingBg)),
            }
        );
        let rendered_text: String = linked
            .body
            .iter()
            .filter_map(|b| match b {
                ViewBlock::Line(l) => {
                    Some(l.spans.iter().map(|s| s.text.as_str()).collect::<String>())
                }
                ViewBlock::Paragraph { text, .. } => Some(text.clone()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(rendered_text.contains("bg-2"));
        assert!(rendered_text.contains("running"));
        assert!(rendered_text.contains("step 1 ok"));
        assert!(rendered_text.contains("/tmp/pi-codemode-bg2.log"));
    }
}
