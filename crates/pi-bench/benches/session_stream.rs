use std::hint::black_box;
use std::sync::Arc;

use pi_agent::AgentOptions;
use pi_agent::PiRuntime;
use pi_bench::{
    BenchConfig, BenchResult, BenchmarkReport, CountingAlloc, fixture_hash, measure,
    measure_with_setup, parameter_map,
};
use pi_contract::{RegisterContext, Tool, ToolContext, ToolError, ToolUpdateSink};
use pi_core::{
    Message, ModelId, PluginId, ProviderId, ResponseMetadata, StopReason, StreamEvent, ToolCall,
    ToolCallId, ToolExecutionMode, ToolResult, ToolSpec, Usage, UserMessage,
};
use pi_session::{
    AgentMessage, AgentSessionEvent, CompactionSettings, CursorDeliveryMode, Session, SessionEntry,
    SessionHeader, SessionOptions, SessionStore, SessionStreamPayload, SessionStreamUpdate,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};
use tempfile::TempDir;

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

const PAYLOAD_BYTES: usize = 128;
const DELTA_BYTES: usize = 16;
const LARGE_TOOL_PAYLOAD_BYTES: usize = 5 * 1024 * 1024;

fn main() -> BenchResult<()> {
    let config = BenchConfig::from_env(3, 12)?;
    let executor = tokio::runtime::Runtime::new()?;
    let mut report = BenchmarkReport::new("session_stream");

    for history_messages in [64, 1_024, 4_096] {
        for delta_count in [16, 256] {
            // Every timed run starts from the same history. Construction, journal
            // seeding and resume happen outside the timed Agent -> Session path.
            let fixtures = (0..config.warmup_iterations + config.sample_iterations)
                .map(|_| executor.block_on(Fixture::new(history_messages, delta_count)))
                .collect::<BenchResult<Vec<_>>>()?;
            let mut runs = fixtures.iter();
            report.push(measure(
                format!("stream_{delta_count}_deltas_after_{history_messages}_messages"),
                config,
                fixture_hash(format!(
                    "session-stream:v1:{history_messages}:{delta_count}:{PAYLOAD_BYTES}:{DELTA_BYTES}"
                )),
                parameter_map(&[
                    ("history_messages", history_messages),
                    ("delta_count", delta_count),
                    ("payload_bytes", PAYLOAD_BYTES),
                    ("delta_bytes", DELTA_BYTES),
                ]),
                || {
                    let fixture = runs.next().expect("one fixture per measurement");
                    let pi_session::PromptOutcome::Agent(outcome) = executor
                        .block_on(fixture.session.prompt("continue"))
                        .map_err(|error| error.to_string())?
                    else {
                        return Err("expected a streaming agent run".to_string());
                    };
                    if outcome.final_context.messages.len() != history_messages + 2 {
                        return Err("streaming changed the expected conversation length".to_string());
                    }
                    black_box(fixture.session.snapshot());
                    Ok(())
                },
            )?);
        }
    }

    // Live RPC (lossless) + TUI (lossy) ring-buffer cursors attached across MessageUpdate deltas.
    report.push(measure_with_setup(
        "stream_256_deltas_with_rpc_and_tui_cursors",
        config,
        fixture_hash("session-stream:v2:cursors:64:256"),
        parameter_map(&[
            ("history_messages", "64"),
            ("delta_count", "256"),
            ("cursors", "rpc_lossless+tui_lossy"),
        ]),
        || executor.block_on(Fixture::new(64, 256)),
        |fixture| -> BenchResult<(usize, usize)> {
            executor.block_on(async {
                let rpc = fixture
                    .session
                    .subscribe(CursorDeliveryMode::LosslessBackpressured {
                        high_watermark: 1_024,
                    });
                let tui = fixture.session.subscribe(CursorDeliveryMode::LossyUiReset);
                let rpc_task = tokio::spawn(drain_cursor(rpc));
                let tui_task = tokio::spawn(drain_cursor(tui));
                let _ = fixture.session.prompt("continue").await?;
                let rpc_count = rpc_task.await?;
                let tui_count = tui_task.await?;
                Ok((rpc_count, tui_count))
            })
        },
        |_, (rpc_count, tui_count)| {
            if *rpc_count < 256 {
                return Err(format!("RPC cursor missed deltas: {rpc_count}").into());
            }
            if *tui_count == 0 {
                return Err("TUI cursor received 0 events".into());
            }
            Ok(())
        },
    )?);

    // 5 MiB tool payload streaming ToolExecutionUpdate + final result across live RPC & TUI cursors.
    report.push(measure_with_setup(
        "stream_tool_execution_5mb_payload_with_cursors",
        config,
        fixture_hash(format!("session-stream:v2:tool-5mb:{LARGE_TOOL_PAYLOAD_BYTES}")),
        parameter_map(&[
            ("tool_payload_bytes", LARGE_TOOL_PAYLOAD_BYTES.to_string()),
            ("cursors", "rpc_lossless+tui_lossy".to_string()),
        ]),
        || executor.block_on(Fixture::new_large_tool(LARGE_TOOL_PAYLOAD_BYTES)),
        |fixture| -> BenchResult<(usize, usize)> {
            executor.block_on(async {
                let rpc = fixture
                    .session
                    .subscribe(CursorDeliveryMode::LosslessBackpressured {
                        high_watermark: 1_024,
                    });
                let tui = fixture.session.subscribe(CursorDeliveryMode::LossyUiReset);
                let rpc_task = tokio::spawn(drain_cursor(rpc));
                let tui_task = tokio::spawn(drain_cursor(tui));
                let _ = fixture.session.prompt("run large tool").await?;
                let rpc_count = rpc_task.await?;
                let tui_count = tui_task.await?;
                Ok((rpc_count, tui_count))
            })
        },
        |_, (rpc_count, tui_count)| {
            if *rpc_count == 0 || *tui_count == 0 {
                return Err(format!(
                    "expected cursor updates for 5 MiB tool run, got rpc={rpc_count} tui={tui_count}"
                )
                .into());
            }
            Ok(())
        },
    )?);

    report.finish()
}

async fn drain_cursor(mut cursor: pi_session::SessionEventCursor) -> usize {
    let mut updates = 0usize;
    while let Some(item) = cursor.recv().await {
        if let SessionStreamUpdate::Event(ev) = item {
            match &ev.payload {
                SessionStreamPayload::Event(AgentSessionEvent::Agent(agent_ev))
                    if matches!(
                        agent_ev.as_ref(),
                        pi_core::AgentEvent::MessageUpdate { .. }
                            | pi_core::AgentEvent::ToolExecutionUpdate { .. }
                    ) =>
                {
                    updates += 1;
                }
                SessionStreamPayload::Event(AgentSessionEvent::AgentEnd { .. }) => break,
                _ => {}
            }
        }
    }
    updates
}

struct LargePayloadTool(Arc<str>);

#[async_trait::async_trait]
impl Tool for LargePayloadTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "large_payload".to_string(),
            label: "large_payload".to_string(),
            description: "emits a 5 MiB payload with streaming updates".to_string(),
            parameters: pi_core::json::parse_raw_value(br#"{"type":"object"}"#).unwrap(),
            output_schema: None,
            constrained_sampling: None,
            execution_mode: ToolExecutionMode::Parallel,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        }
    }

    async fn execute(
        &self,
        _context: ToolContext,
        _tool_call_id: ToolCallId,
        _input: Arc<serde_json::value::RawValue>,
        updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        let preview = &self.0[..self.0.len().min(4096)];
        for _ in 0..4 {
            let _ = updates.send(pi_core::ToolUpdate {
                content: vec![pi_core::ContentBlock::Text(pi_core::TextContent::new(
                    preview,
                ))],
                details: None,
            });
        }
        Ok(ToolResult::text(self.0.as_ref()))
    }
}

struct LargePayloadPlugin(Arc<str>);

#[pi_contract::plugin]
impl pi_contract::Plugin for LargePayloadPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("bench-large-payload")
    }

    fn register(&self, registry: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
        registry.register_tool(Arc::new(LargePayloadTool(Arc::clone(&self.0))))
    }
}

struct Fixture {
    _directory: TempDir,
    session: Session,
}

impl Fixture {
    async fn new(history_messages: usize, delta_count: usize) -> BenchResult<Self> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("session.jsonl");
        let opened =
            pi_session_store::create_jsonl_journal(&path, SessionHeader::new("bench-stream"), &[])
                .await?;
        let log = SessionStore::from_opened(opened, tokio::runtime::Handle::current())?;
        let payload = "x".repeat(PAYLOAD_BYTES);
        log.append_batch((0..history_messages).map(|index| {
            session_entry(Message::user(UserMessage::text(
                format!("history-{index}:{payload}"),
                index as i64,
            )))
        }))
        .await?;
        drop(log);
        let mut events = vec![
            StreamEvent::start(ResponseMetadata::new(
                ProviderId::new("scripted"),
                ModelId::new("test"),
                "scripted",
                1,
            )),
            StreamEvent::TextStart { content_index: 0 },
        ];
        events.extend((0..delta_count).map(|_| StreamEvent::TextDelta {
            content_index: 0,
            delta: "y".repeat(DELTA_BYTES),
        }));
        events.extend([
            StreamEvent::TextEnd {
                content_index: 0,
                text_signature: None,
            },
            StreamEvent::done(StopReason::Stop, Usage::default()),
        ]);
        let runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Events(
                events,
            )]))
            .agent_options(AgentOptions::default())
            .build()?;
        let session = Session::open_standalone(
            runtime,
            pi_session_store::open_jsonl_journal(&path).await?,
            SessionOptions::default().compaction(CompactionSettings {
                enabled: false,
                ..CompactionSettings::default()
            }),
        )
        .await?;
        Ok(Self {
            _directory: directory,
            session,
        })
    }

    async fn new_large_tool(payload_bytes: usize) -> BenchResult<Self> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("session-5mb.jsonl");
        let opened =
            pi_session_store::create_jsonl_journal(&path, SessionHeader::new("bench-5mb"), &[])
                .await?;
        let payload: Arc<str> = Arc::from("z".repeat(payload_bytes));
        let runtime = PiRuntime::builder()
            .plugin(LargePayloadPlugin(payload))
            .provider(ScriptedProviderPlugin::scripted([
                ScriptedTurn::ToolCalls(vec![ToolCall::new(
                    "call-5mb",
                    "large_payload",
                    pi_core::json::parse_raw_value(b"{}").unwrap(),
                )]),
                ScriptedTurn::Text("done".into()),
            ]))
            .agent_options(AgentOptions::default())
            .build()?;
        let session = Session::open_standalone(
            runtime,
            opened,
            SessionOptions::default().compaction(CompactionSettings {
                enabled: false,
                ..CompactionSettings::default()
            }),
        )
        .await?;
        session
            .config()
            .set_active_tools(vec!["large_payload".to_string()])
            .await?;
        Ok(Self {
            _directory: directory,
            session,
        })
    }
}

fn session_entry(message: Message) -> SessionEntry {
    SessionEntry::message(
        AgentMessage::from_message(message).expect("benchmark standard message must be valid"),
    )
}
