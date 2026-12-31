use crate::support::presentation::{
    DEFAULT_MAX_BYTES, LS_COMPACT_PREVIEW_LINES, LS_PREVIEW_LINES, arg_str, format_size,
    preview_limit, push_preview_or_error, push_result_images, tool_frame_for_ctx, tool_path_spans,
    tool_title_span,
};
use crate::support::with_prompt;
use crate::support::{
    execution, json_value, optional_result_limit, raw_json, require_tool_cwd, resolve_to_cwd, spec,
    truncate_lines_by_bytes,
};
use async_trait::async_trait;
use pi_core::{PluginId, ToolCallId, ToolResult, ToolSpec};
use pi_plugin::{
    Plugin, Presentation, RegisterContext, SemanticColor, Tool, ToolContext, ToolError,
    ToolPresentationContext, ToolPresenter, ToolUpdateSink, ViewBlock, ViewLine, ViewSpan,
    ViewStyle,
};
use serde_json::{Map, Value, json, value::RawValue};
use std::sync::Arc;

const DEFAULT_LIMIT: usize = 500;
const MAX_OUTPUT_BYTES: usize = 50 * 1024;

pub struct LsPlugin;
pub struct LsTool;
pub struct LsPresenter;

impl ToolPresenter for LsPresenter {
    fn matches_tool(&self, tool_name: &str) -> bool {
        tool_name == "ls"
    }

    fn present_tool(
        &self,
        ctx: &ToolPresentationContext<'_>,
        _next: &dyn Fn() -> Option<Presentation>,
    ) -> Option<Presentation> {
        let raw_path = arg_str(ctx.args, "path").or(ctx.fallback_detail.map(Ok));
        let mut header_spans = vec![tool_title_span("ls"), ViewSpan::raw(" ")];
        header_spans.extend(tool_path_spans(raw_path, ctx.cwd, Some(".")));
        if let Some(limit) = ctx.args.get("limit").and_then(Value::as_u64) {
            header_spans.push(ViewSpan::styled(
                format!(" (limit {limit})"),
                ViewStyle::semantic(SemanticColor::ToolOutput),
            ));
        }

        let mut body = Vec::new();
        let limit = preview_limit(
            LS_PREVIEW_LINES,
            LS_COMPACT_PREVIEW_LINES,
            ctx.preferences.density,
        );
        push_preview_or_error(&mut body, ctx, limit);

        if let Some(details) = ctx.details() {
            let mut warnings = Vec::new();
            if let Some(limit) = details.get("entryLimitReached").and_then(Value::as_u64) {
                warnings.push(format!("{limit} entries limit"));
            }
            if let Some(trunc) = details.get("truncation")
                && trunc
                    .get("truncated")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
            {
                let max_b = trunc
                    .get("maxBytes")
                    .and_then(Value::as_u64)
                    .unwrap_or(DEFAULT_MAX_BYTES);
                warnings.push(format!("{} limit", format_size(max_b)));
            }
            if !warnings.is_empty() {
                body.push(ViewBlock::Line(ViewLine::new(vec![ViewSpan::styled(
                    format!("[Truncated: {}]", warnings.join(", ")),
                    ViewStyle::semantic(SemanticColor::Warning),
                )])));
            }
        }

        push_result_images(&mut body, ctx.render_result);
        Some(Presentation {
            frame: tool_frame_for_ctx(ctx),
            icon: None,
            header: ViewLine::new(header_spans),
            body,
            footer: None,
            collapsible: true,
        })
    }
}

#[pi_plugin::plugin]
impl Plugin for LsPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("ls-tool")
    }
    fn register(&self, c: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        c.register_tool(Arc::new(LsTool))?;
        c.register_tool_presenter(Arc::new(LsPresenter));
        Ok(())
    }
}
#[async_trait]
impl Tool for LsTool {
    fn replay_policy(&self) -> pi_core::ToolReplay {
        pi_core::ToolReplay::Safe
    }

    fn permission_profile(&self, args: &RawValue) -> pi_plugin::ToolPermissionProfile {
        let path =
            crate::support::extract_raw_str_arg(args, "path").unwrap_or_else(|| ".".to_owned());
        pi_plugin::ToolPermissionProfile::read_only()
            .with_target_paths([path])
            .with_rule_name("Ls")
    }

    fn spec(&self) -> ToolSpec {
        with_prompt(
            spec(
                "ls",
                "List directory contents. Returns entries sorted alphabetically, with '/' suffix for directories. Includes dotfiles. Output is truncated to 500 entries or 50KB (whichever is hit first).",
                json!({
                    "type":"object","properties":{"path":{"type":"string","description":"Directory to list (default: current directory)"},"limit":{"type":"number","description":"Maximum number of entries to return (default: 500)"}}
                }),
            ),
            "List directory contents",
            std::iter::empty::<&str>(),
        )
    }

    async fn execute(
        &self,
        context: ToolContext,
        _id: ToolCallId,
        input: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        let input = json_value(&input)?;
        context.signal().check().map_err(|_| ToolError::Aborted)?;
        let cwd = require_tool_cwd(&context)?;
        let path = resolve_to_cwd(
            &cwd,
            input.get("path").and_then(Value::as_str).unwrap_or("."),
        )?;
        let limit = optional_result_limit(&input, "limit", DEFAULT_LIMIT)?;
        let signal = context.signal().clone();
        let (results, entry_limit_reached) = tokio::task::spawn_blocking(move || {
            // Pi probes existence first and turns every failed probe (including an
            // inaccessible parent) into the same path-not-found result.
            let metadata = std::fs::metadata(&path)
                .map_err(|_| execution(format!("Path not found: {}", path.display())))?;
            signal.check().map_err(|_| ToolError::Aborted)?;
            if !metadata.is_dir() {
                return Err(execution(format!("Not a directory: {}", path.display())));
            }
            let reader = std::fs::read_dir(&path)
                .map_err(|error| execution(format!("Cannot read directory: {error}")))?;
            let mut entries = Vec::new();
            for entry in reader {
                let entry =
                    entry.map_err(|error| execution(format!("Cannot read directory: {error}")))?;
                signal.check().map_err(|_| ToolError::Aborted)?;
                let name = entry.file_name();
                let lower = name.to_string_lossy().to_lowercase();
                let file_type = entry.file_type().ok();
                entries.push((lower, name, entry.path(), file_type));
            }
            entries.sort_by(|(left, left_raw, _, _), (right, right_raw, _, _)| {
                left.cmp(right).then_with(|| left_raw.cmp(right_raw))
            });

            let mut results = Vec::with_capacity(entries.len().min(limit));
            let mut entry_limit_reached = false;
            for (_, name, entry_path, file_type) in entries {
                if results.len() >= limit {
                    entry_limit_reached = true;
                    break;
                }
                signal.check().map_err(|_| ToolError::Aborted)?;
                let is_dir = match file_type {
                    Some(ft) if !ft.is_symlink() => ft.is_dir(),
                    _ => match std::fs::metadata(&entry_path) {
                        Ok(meta) => meta.is_dir(),
                        Err(_) => continue,
                    },
                };
                let mut rendered = name.to_string_lossy().into_owned();
                if is_dir {
                    rendered.push('/');
                }
                results.push(rendered);
            }
            Ok::<_, ToolError>((results, entry_limit_reached))
        })
        .await
        .map_err(|error| execution(error.to_string()))??;

        if results.is_empty() {
            return Ok(ToolResult::text("(empty directory)"));
        }

        let (mut text, truncation) = truncate_lines_by_bytes(&results, MAX_OUTPUT_BYTES);
        let mut notices = Vec::new();
        let mut details = Map::new();
        if entry_limit_reached {
            notices.push(format!(
                "{limit} entries limit reached. Use limit={} for more",
                limit.saturating_mul(2)
            ));
            details.insert("entryLimitReached".into(), json!(limit));
        }
        if let Some(truncation) = truncation {
            notices.push("50.0KB limit reached".to_string());
            details.insert("truncation".into(), truncation);
        }
        if !notices.is_empty() {
            text.push_str(&format!("\n\n[{}]", notices.join(". ")));
        }
        let mut result = ToolResult::text(text);
        result.details = (!details.is_empty()).then(|| raw_json(Value::Object(details)));
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_core::AbortHandle;

    async fn run_ls(cwd: &std::path::Path, input: Value) -> Result<ToolResult, ToolError> {
        let (_, signal) = AbortHandle::new();
        let (updates, _) = ToolUpdateSink::channel();
        LsTool
            .execute(
                crate::support::standalone_tool_context(cwd, signal),
                ToolCallId::new("test"),
                raw_json(input),
                updates,
            )
            .await
    }

    fn result_text(result: &ToolResult) -> &str {
        match &result.content[0] {
            pi_core::ContentBlock::Text(value) => &value.text,
            _ => panic!("expected text result"),
        }
    }

    fn result_details(result: &ToolResult) -> Value {
        json_value(
            result
                .details
                .as_ref()
                .expect("tool result details are present"),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn sorts_and_marks_directories() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("b"), "").unwrap();
        std::fs::create_dir(dir.path().join("a")).unwrap();
        let (_, signal) = AbortHandle::new();
        let (updates, _) = ToolUpdateSink::channel();
        let result = LsTool
            .execute(
                crate::support::standalone_tool_context(dir.path(), signal),
                ToolCallId::new("1"),
                raw_json(json!({})),
                updates,
            )
            .await
            .unwrap();
        let text = match &result.content[0] {
            pi_core::ContentBlock::Text(v) => &v.text,
            _ => panic!(),
        };
        assert_eq!(text, "a/\nb");
        assert!(result.details.is_none());
    }

    #[tokio::test]
    async fn floors_numeric_entry_limits_like_pi() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("first"), "").unwrap();
        std::fs::write(directory.path().join("second"), "").unwrap();
        for limit in [-1.0, 0.0, 1.9] {
            let result = run_ls(directory.path(), json!({"limit":limit}))
                .await
                .unwrap();
            assert_eq!(result_details(&result)["entryLimitReached"], 1);
            assert!(result_text(&result).starts_with("first\n"));
            assert!(!result_text(&result).contains("second"));
        }
    }

    #[tokio::test]
    async fn sorts_case_insensitively_and_includes_dotfiles() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("z"), "").unwrap();
        std::fs::write(dir.path().join("B"), "").unwrap();
        std::fs::write(dir.path().join("a"), "").unwrap();
        std::fs::write(dir.path().join(".hidden"), "").unwrap();

        let result = run_ls(dir.path(), json!({})).await.unwrap();

        assert_eq!(result_text(&result), ".hidden\na\nB\nz");
    }

    #[tokio::test]
    async fn sorts_case_insensitively_with_deterministic_tie_breaks_without_icu() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "z",
            "B",
            "a",
            ".hidden",
            "file10",
            "file2",
            "Readme.md",
            "README.md",
        ] {
            std::fs::write(dir.path().join(name), "").unwrap();
        }
        let result = run_ls(dir.path(), json!({})).await.unwrap();
        let lines: Vec<&str> = result_text(&result).lines().collect();
        assert_eq!(lines[0], ".hidden");
        assert_eq!(lines[1], "a");
        assert_eq!(lines[2], "B");
        assert!(lines.contains(&"file10") && lines.contains(&"file2"));
        assert_eq!(lines.last().copied(), Some("z"));
    }

    #[tokio::test]
    async fn distinguishes_missing_paths_from_files() {
        let dir = tempfile::tempdir().unwrap();
        let missing = run_ls(dir.path(), json!({"path":"missing"}))
            .await
            .unwrap_err();
        assert!(missing.to_string().contains("Path not found:"));

        std::fs::write(dir.path().join("file.txt"), "").unwrap();
        let file = run_ls(dir.path(), json!({"path":"file.txt"}))
            .await
            .unwrap_err();
        assert!(file.to_string().contains("Not a directory:"));
    }

    #[tokio::test]
    async fn reports_entry_limit_with_an_actionable_notice() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["a", "b", "c"] {
            std::fs::write(dir.path().join(name), "").unwrap();
        }

        let result = run_ls(dir.path(), json!({"limit":2})).await.unwrap();

        assert!(result_text(&result).contains("2 entries limit reached. Use limit=4 for more"));
        assert_eq!(result_details(&result)["entryLimitReached"], 2);
    }

    #[tokio::test]
    async fn truncates_output_at_fifty_kibibytes() {
        let dir = tempfile::tempdir().unwrap();
        for index in 0..500 {
            let name = format!("{index:03}-{}", "x".repeat(110));
            std::fs::write(dir.path().join(name), "").unwrap();
        }

        let result = run_ls(dir.path(), json!({})).await.unwrap();
        let text = result_text(&result);

        assert!(text.len() < 52 * 1024);
        assert!(text.contains("50.0KB limit reached"));
        assert_eq!(result_details(&result)["truncation"]["truncated"], true);
    }

    #[tokio::test]
    async fn lists_hidden_files_and_hidden_directories_with_suffixes() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(".hidden-file"), "secret").unwrap();
        std::fs::create_dir(dir.path().join(".hidden-dir")).unwrap();

        let result = run_ls(dir.path(), json!({})).await.unwrap();
        let lines = result_text(&result).lines().collect::<Vec<_>>();

        assert!(lines.contains(&".hidden-file"));
        assert!(lines.contains(&".hidden-dir/"));
    }

    #[tokio::test]
    async fn exact_entry_limit_has_no_notice_or_details() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["a.txt", "b.txt", "c.txt"] {
            std::fs::write(dir.path().join(name), name).unwrap();
        }

        let result = run_ls(dir.path(), json!({"limit":3})).await.unwrap();

        assert_eq!(result_text(&result), "a.txt\nb.txt\nc.txt");
        assert!(result.details.is_none());
    }

    #[tokio::test]
    async fn uses_tool_context_cwd_for_default_listing_path() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("ctx-cwd-ls.txt"), "list me").unwrap();

        let result = run_ls(dir.path(), json!({})).await.unwrap();

        assert_eq!(result_text(&result), "ctx-cwd-ls.txt");
    }

    #[tokio::test]
    async fn pre_aborted_listing_does_no_filesystem_work() {
        let dir = tempfile::tempdir().unwrap();
        let (abort, signal) = AbortHandle::new();
        abort.abort();
        let (updates, _) = ToolUpdateSink::channel();

        let result = LsTool
            .execute(
                crate::support::standalone_tool_context(dir.path(), signal),
                ToolCallId::new("test"),
                raw_json(json!({"path":"missing"})),
                updates,
            )
            .await;

        assert!(matches!(result, Err(ToolError::Aborted)));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reports_root_access_and_directory_read_failures_like_pi() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let blocked_parent = dir.path().join("blocked-parent");
        let child = blocked_parent.join("child");
        std::fs::create_dir_all(&child).unwrap();
        std::fs::set_permissions(&blocked_parent, std::fs::Permissions::from_mode(0o000)).unwrap();
        let inaccessible = run_ls(dir.path(), json!({"path":child})).await;
        std::fs::set_permissions(&blocked_parent, std::fs::Permissions::from_mode(0o700)).unwrap();
        let inaccessible = inaccessible.unwrap_err();
        assert!(inaccessible.to_string().contains("Path not found:"));

        let unreadable = dir.path().join("unreadable");
        std::fs::create_dir(&unreadable).unwrap();
        std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();
        let read_failure = run_ls(dir.path(), json!({"path":unreadable})).await;
        std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o700)).unwrap();
        let read_failure = read_failure.unwrap_err();
        assert!(read_failure.to_string().contains("Cannot read directory:"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn skips_entries_that_disappear_or_cannot_be_statted() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        symlink(
            dir.path().join("missing-target"),
            dir.path().join("dangling"),
        )
        .unwrap();

        let result = run_ls(dir.path(), json!({})).await.unwrap();

        assert_eq!(result_text(&result), "(empty directory)");
        assert!(result.details.is_none());
    }
}
