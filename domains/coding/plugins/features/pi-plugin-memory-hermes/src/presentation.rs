//! Frontend-agnostic [`Presentation`] IR presenter for the Hermes `memory` tool.

use pi_contract::{
    FrameStyle, Presentation, PresentationDensity, PresentationIconSet, SemanticColor, StatusIcon,
    StyleColor, ToolPresentationContext, ToolPresenter, TreeNode, ViewBlock, ViewLine, ViewSpan,
    ViewStyle,
};
use serde_json::Value;

pub struct HermesMemoryPresenter;

impl ToolPresenter for HermesMemoryPresenter {
    fn matches_tool(&self, tool_name: &str) -> bool {
        tool_name == "memory"
    }

    fn present_tool(
        &self,
        ctx: &ToolPresentationContext<'_>,
        _next: &dyn Fn() -> Option<Presentation>,
    ) -> Option<Presentation> {
        (ctx.tool_name == "memory").then(|| present_memory(ctx))
    }
}

fn present_memory(ctx: &ToolPresentationContext<'_>) -> Presentation {
    let ascii = ctx.preferences.icon_set == PresentationIconSet::Ascii;
    let sep = if ascii { " | " } else { " · " };
    let det = |k| ctx.details().and_then(|d| d.get(k));
    let target = ctx
        .args
        .get("target")
        .and_then(Value::as_str)
        .unwrap_or("memory");
    let action_label = match ctx.args.get("operations").and_then(Value::as_array) {
        Some(ops) if !ops.is_empty() => format!("batch ({} ops)", ops.len()),
        _ => ctx
            .args
            .get("action")
            .and_then(Value::as_str)
            .unwrap_or("update")
            .to_string(),
    };
    let mut header = ViewLine::new(vec![
        ViewSpan::styled("memory", ViewStyle::semantic(SemanticColor::Muted)),
        ViewSpan::styled(sep, ViewStyle::semantic(SemanticColor::Dim)),
        ViewSpan::styled(
            action_label,
            ViewStyle::slot("memory.accent", SemanticColor::Accent).bold(),
        ),
        ViewSpan::styled(
            format!("{sep}{target}"),
            ViewStyle::semantic(SemanticColor::Dim),
        ),
    ]);
    if det("staged").and_then(Value::as_bool) == Some(true) {
        header.push(ViewSpan::styled(
            format!("{sep}staged"),
            ViewStyle::semantic(SemanticColor::Warning).bold(),
        ));
    }
    if let Some(usage) = det("usage").and_then(Value::as_str) {
        header.push(ViewSpan::styled(
            format!("{sep}{usage}"),
            ViewStyle::semantic(SemanticColor::Dim),
        ));
    }
    let preview_lines = match ctx.preferences.density {
        PresentationDensity::Comfortable => 2,
        PresentationDensity::Compact => 1,
    };
    let mut body = Vec::new();
    if ctx.is_error {
        let msg = det("message")
            .or_else(|| det("error"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| {
                ctx.fallback_output
                    .or(ctx.error_message)
                    .map(|s| s.replace('\r', "").trim().to_string())
                    .unwrap_or_default()
            });
        if !msg.is_empty() {
            body.push(ViewBlock::Paragraph {
                text: msg,
                style: ViewStyle::semantic(SemanticColor::Error),
                max_lines: (!ctx.expanded).then_some(2),
                tail: false,
            });
        }
    } else if let Some(content) = ["content", "new_text", "old_text"]
        .into_iter()
        .find_map(|k| ctx.args.get(k).and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let color = if ctx.expanded {
            SemanticColor::Text
        } else {
            SemanticColor::Muted
        };
        body.push(ViewBlock::Paragraph {
            text: content.to_string(),
            style: ViewStyle::semantic(color),
            max_lines: (!ctx.expanded).then_some(preview_lines),
            tail: false,
        });
    } else if let Some(msg) = det("message")
        .or_else(|| det("_change"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        body.push(ViewBlock::Tree {
            nodes: vec![TreeNode::leaf(
                None,
                ViewLine::new(vec![ViewSpan::styled(
                    msg.to_string(),
                    ViewStyle::semantic(SemanticColor::Dim),
                )]),
            )],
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
            if ascii { "*" } else { "◈" },
            ViewStyle::slot("memory.accent", SemanticColor::Accent),
        )
    };
    Presentation {
        frame: FrameStyle::Rail { color: rail },
        icon: Some(icon),
        header,
        body,
        footer: None,
        collapsible: true,
    }
}
