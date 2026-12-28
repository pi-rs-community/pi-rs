use std::fs::{self, File};
use std::hint::black_box;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_bench::{
    BenchConfig, BenchResult, BenchmarkReport, CountingAlloc, fixture_hash, measure,
    measure_with_setup, parameter_map,
};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();
use pi_cli::bench_support::{
    TranscriptBenchHarness, discover_session_choices_count, latest_context_usage_tokens,
};
use pi_contract::PluginId;
use pi_core::{
    AssistantMessage, ContentBlock, Message, ModelId, ProviderId, StopReason, TextContent,
    ToolCallId, ToolResultMessage, Usage, UserMessage,
};
use pi_plugin_tidy::TidyPlugin;
use pi_session::{
    AgentMessage, MAIN_LANE, SessionEntry, SessionHeader, SessionMutation, SessionRecord,
};
use pi_tui_sdk::{TuiOverlayLauncher, TuiRegistryBuilder};
use tempfile::TempDir;

const TIMESTAMP_MS: i64 = 1_793_001_600_123;

fn main() -> BenchResult {
    let config = BenchConfig::from_env(3, 15)?;
    let mut report = BenchmarkReport::new("tui_perf");

    let session_fixture = SessionCatalogFixture::create(20, 200, 100, 512)?;
    report.push(measure(
        "tui_discover_sessions_20_project_200_other",
        config,
        fixture_hash("tui-discover-sessions:v1:20:200:100:512"),
        parameter_map(&[
            ("project_sessions", "20"),
            ("other_sessions", "200"),
            ("entries_per_project_session", "100"),
            ("payload_bytes", "512"),
        ]),
        || {
            let count = discover_session_choices_count(
                &session_fixture.current_session_path,
                &session_fixture.project_cwd,
            );
            if count != 20 {
                return Err(format!("expected 20 project sessions, discovered {count}"));
            }
            black_box(count);
            Ok(())
        },
    )?);

    for (label, pairs, light) in [
        ("tui_streaming_delta_dark_64_pairs", 64usize, false),
        ("tui_streaming_delta_dark_256_pairs", 256usize, false),
        ("tui_streaming_delta_light_256_pairs", 256usize, true),
    ] {
        let harness = std::cell::RefCell::new(TranscriptBenchHarness::new(pairs, light, 120, 40)?);
        let expected_len = pairs * 3 + 1;
        report.push(measure_with_setup(
            label,
            config,
            fixture_hash(format!("tui-streaming-delta:v1:{pairs}:{light}:120x40")),
            parameter_map(&[
                ("history_pairs", pairs.to_string()),
                ("transcript_items", expected_len.to_string()),
                (
                    "appearance",
                    if light { "light" } else { "dark" }.to_string(),
                ),
                ("viewport", "120x40".to_string()),
            ]),
            || harness.borrow_mut().reset_streaming_tail(),
            |_| harness.borrow_mut().step_streaming_delta(" token"),
            |_, item_count| {
                if *item_count != expected_len {
                    return Err(format!(
                        "expected {expected_len} transcript items, got {item_count}"
                    ));
                }
                Ok(())
            },
        )?);
    }

    let mut cached_harness = TranscriptBenchHarness::new(256, false, 120, 40)?;
    report.push(measure(
        "tui_draw_cached_frame_256_pairs",
        config,
        fixture_hash("tui-draw-cached-frame:v1:256:dark:120x40"),
        parameter_map(&[
            ("history_pairs", "256"),
            ("transcript_items", "769"),
            ("appearance", "dark"),
            ("viewport", "120x40"),
        ]),
        || {
            let cells = cached_harness.draw_cached_frame()?;
            if cells != 120 * 40 {
                return Err(format!("expected 4800 cells, drew {cells}"));
            }
            black_box(cells);
            Ok(())
        },
    )?);

    report.push(measure(
        "tui_plugin_chrome_tick_256_pairs",
        config,
        fixture_hash("tui-plugin-chrome-tick:v1:256:dark:120x40"),
        parameter_map(&[
            ("history_pairs", "256"),
            ("transcript_items", "769"),
            ("viewport", "120x40"),
        ]),
        || {
            let cells = cached_harness.step_plugin_chrome_tick()?;
            if cells != 120 * 40 {
                return Err(format!("expected 4800 cells, drew {cells}"));
            }
            black_box(cells);
            Ok(())
        },
    )?);

    let md_stream_harness =
        std::cell::RefCell::new(TranscriptBenchHarness::new(32, false, 120, 40)?);
    md_stream_harness
        .borrow_mut()
        .seed_long_streaming_markdown(20)?;
    report.push(measure_with_setup(
        "tui_incremental_streaming_markdown_20_blocks",
        config,
        fixture_hash("tui-incremental-streaming-markdown:v1:20:dark:120x40"),
        parameter_map(&[("settled_sections", "20"), ("viewport", "120x40")]),
        || md_stream_harness.borrow_mut().reset_streaming_tail(),
        |_| {
            md_stream_harness
                .borrow_mut()
                .step_streaming_delta(" token")
        },
        |_, item_count| {
            if *item_count != 97 {
                return Err(format!("expected 97 transcript items, got {item_count}"));
            }
            Ok(())
        },
    )?);

    let mut tidy_builder = TuiRegistryBuilder::new();
    let tidy_plugin = TidyPlugin::default();
    tidy_builder
        .register_plugin(
            PluginId::new("tidy"),
            &tidy_plugin,
            TuiOverlayLauncher::unavailable(),
        )
        .map_err(|err| format!("failed to register TidyPlugin for bench: {err}"))?;
    let tidy_registry = Arc::new(tidy_builder.freeze());

    for (label, fullscreen) in [
        ("tui_tidy_300_turns_open_code_200_lines_fullscreen", true),
        (
            "tui_tidy_300_turns_open_code_200_lines_no_fullscreen",
            false,
        ),
    ] {
        let tidy_harness = std::cell::RefCell::new(
            TranscriptBenchHarness::new(300, false, 120, 40)?
                .with_fullscreen(fullscreen)?
                .with_tui_registry(Arc::clone(&tidy_registry))?,
        );
        tidy_harness
            .borrow_mut()
            .seed_open_code_block_streaming(200)?;
        let expected_len = 300 * 3 + 1;
        report.push(measure_with_setup(
            label,
            config,
            fixture_hash(format!("tui-tidy-open-code:v1:300:200:{fullscreen}:120x40")),
            parameter_map(&[
                ("history_turns", "300"),
                ("open_code_lines", "200"),
                ("fullscreen", if fullscreen { "true" } else { "false" }),
                ("viewport", "120x40"),
            ]),
            || tidy_harness.borrow_mut().reset_streaming_tail(),
            |_| {
                tidy_harness
                    .borrow_mut()
                    .step_streaming_delta("let next_slot = acc.wrapping_add(1);\n")
            },
            |_, item_count| {
                if *item_count != expected_len {
                    return Err(format!(
                        "expected {expected_len} transcript items, got {item_count}"
                    ));
                }
                Ok(())
            },
        )?);
    }

    for count in [256usize, 1_024] {
        let messages = build_mixed_messages(count);
        report.push(measure(
            format!("tui_latest_context_usage_{count}_messages"),
            config,
            fixture_hash(format!("tui-context-usage:v1:{count}:4096")),
            parameter_map(&[
                ("messages", count.to_string()),
                ("tool_bytes", "4096".into()),
            ]),
            || {
                let tokens = latest_context_usage_tokens(&messages);
                if tokens == 0 {
                    return Err("expected non-zero context token estimate".to_string());
                }
                black_box(tokens);
                Ok(())
            },
        )?);
    }

    let mut large_tool_harness = TranscriptBenchHarness::new(16, false, 120, 40)?;
    large_tool_harness.seed_large_tool_payload(5 * 1024 * 1024)?;
    report.push(measure(
        "tui_5mb_tool_payload_frame",
        config,
        fixture_hash("tui-5mb-tool-payload:v1:16:5242880:120x40"),
        parameter_map(&[
            ("history_pairs", "16"),
            ("tool_payload_bytes", "5242880"),
            ("viewport", "120x40"),
        ]),
        || {
            let cells = large_tool_harness.draw_cached_frame()?;
            if cells != 120 * 40 {
                return Err(format!("expected 4800 cells, drew {cells}"));
            }
            black_box(cells);
            Ok(())
        },
    )?);

    report.finish()
}

fn build_mixed_messages(count: usize) -> Vec<Message> {
    let tool_body = "line_of_output_for_context_estimation\n".repeat(108);
    (0..count)
        .map(|index| match index % 3 {
            0 => Message::user(UserMessage::text(
                format!("Prompt turn {index}: inspect session layout and streaming delta cost."),
                index as i64,
            )),
            1 => Message::assistant(AssistantMessage {
                duration_ms: None,
                ttft_ms: None,
                thinking_level: None,
                content: vec![ContentBlock::Text(TextContent::new(
                    "Assistant response with tool invocation.",
                ))],
                api: "scripted".into(),
                provider: ProviderId::new("scripted"),
                model: ModelId::new("test"),
                provider_thinking_level: None,
                response_model: None,
                response_id: None,
                diagnostics: None,
                usage: Usage {
                    input: 1_200,
                    output: 320,
                    cache_read: 640,
                    cache_write: 0,
                    total_tokens: 2_160,
                    ..Usage::default()
                },
                stop_reason: StopReason::Stop,
                error_message: None,
                deferred: None,
                raw_stop_reason: None,
                end_turn: None,
                timestamp_ms: index as i64,
            }),
            _ => Message::ToolResult(Arc::new(ToolResultMessage {
                duration_ms: Some(12),
                tool_call_id: ToolCallId::new(format!("call-{index}")),
                tool_name: "read".to_string(),
                content: vec![ContentBlock::Text(TextContent::new(tool_body.clone()))],
                details: None,
                usage: None,
                added_tool_names: None,
                is_error: false,
                timestamp_ms: index as i64,
            })),
        })
        .collect()
}

struct SessionCatalogFixture {
    _directory: TempDir,
    project_cwd: PathBuf,
    current_session_path: PathBuf,
}

impl SessionCatalogFixture {
    fn create(
        project_sessions: usize,
        other_sessions: usize,
        entries_per_project_session: usize,
        payload_bytes: usize,
    ) -> BenchResult<Self> {
        let directory = tempfile::tempdir()?;
        let root = fs::canonicalize(directory.path())?;
        let project_cwd = root.join("active-project");
        let other_cwd = root.join("other-project");
        fs::create_dir_all(&project_cwd)?;
        fs::create_dir_all(&other_cwd)?;
        let project_cwd = fs::canonicalize(&project_cwd)?;
        let other_cwd = fs::canonicalize(&other_cwd)?;

        let sessions_root = root.join("sessions");
        let current_dir = sessions_root.join("--active-project--");
        let other_dir = sessions_root.join("--other-project--");
        fs::create_dir_all(&current_dir)?;
        fs::create_dir_all(&other_dir)?;

        let mut current_session_path = PathBuf::new();
        let encoded_project_body =
            encode_session_entries(entries_per_project_session, payload_bytes)?;
        for index in 0..project_sessions {
            let path = current_dir.join(format!("session-active-{index:04}.jsonl"));
            write_session_file(
                &path,
                &format!("active-{index:04}"),
                &project_cwd,
                &encoded_project_body,
            )?;
            if index == 0 {
                current_session_path = path;
            }
        }

        let encoded_other_body = encode_session_entries(2, 64)?;
        for index in 0..other_sessions {
            let path = other_dir.join(format!("session-other-{index:04}.jsonl"));
            write_session_file(
                &path,
                &format!("other-{index:04}"),
                &other_cwd,
                &encoded_other_body,
            )?;
        }

        Ok(Self {
            _directory: directory,
            project_cwd,
            current_session_path,
        })
    }
}

fn encode_session_entries(entries: usize, payload_bytes: usize) -> BenchResult<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut parent_id = None;
    let payload = "x".repeat(payload_bytes);
    for index in 0..entries {
        let id = format!("entry-{index:04}");
        let message = if index % 2 == 0 {
            Message::user(UserMessage::text(
                format!("user turn {index}: {payload}"),
                TIMESTAMP_MS + index as i64,
            ))
        } else {
            Message::assistant(AssistantMessage {
                duration_ms: None,
                ttft_ms: None,
                thinking_level: None,
                content: vec![ContentBlock::Text(TextContent::new(format!(
                    "assistant turn {index}: {payload}"
                )))],
                api: "scripted".into(),
                provider: ProviderId::new("scripted"),
                model: ModelId::new("test"),
                provider_thinking_level: None,
                response_model: None,
                response_id: None,
                diagnostics: None,
                usage: Usage::default(),
                stop_reason: StopReason::Stop,
                error_message: None,
                deferred: None,
                raw_stop_reason: None,
                end_turn: None,
                timestamp_ms: TIMESTAMP_MS + index as i64,
            })
        };
        let mutation = SessionMutation::Entry {
            lane: Some(MAIN_LANE.to_string()),
            record: Arc::new(SessionRecord {
                id: id.clone(),
                seq: index as u64 + 1,
                parent_id,
                timestamp_ms: TIMESTAMP_MS + index as i64,
                entry: Arc::new(SessionEntry::message(AgentMessage::from_message(message)?)),
                raw: None,
            }),
        };
        serde_json::to_writer(&mut bytes, &mutation)?;
        bytes.push(b'\n');
        parent_id = Some(id);
    }
    Ok(bytes)
}

fn write_session_file(path: &Path, id: &str, cwd: &Path, body: &[u8]) -> BenchResult {
    let mut file = File::create(path)?;
    use pi_coding::SessionHeaderWorkspaceExt;
    let mut header = SessionHeader::new(id).with_cwd(cwd)?;
    header.created_at = TIMESTAMP_MS;
    serde_json::to_writer(&mut file, &header)?;
    file.write_all(b"\n")?;
    file.write_all(body)?;
    Ok(())
}
