use std::fs::File;
use std::hint::black_box;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_agent::AgentOptions;
use pi_agent::PiRuntime;
use pi_bench::{
    BenchConfig, BenchResult, BenchmarkReport, CountingAlloc, fixture_hash, measure_with_setup,
    parameter_map,
};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();
use pi_contract::{
    AgentPluginContext, BoundaryResult, Plugin, PluginError, RegisterContext, Tool, ToolContext,
    ToolError, ToolUpdateSink, TurnEndEvent,
};
use pi_core::{
    Message, ModelId, PluginId, ProviderId, ToolCall, ToolCallId, ToolExecutionMode, ToolReplay,
    ToolResult, ToolSpec, UserMessage,
};
use pi_session::{
    ActiveToolsEntry, AgentMessage, BranchQuery, CompactionSettings, EntryQuery, ForkOptions,
    ForkPosition, ModelChangeEntry, QueueKind, Session, SessionEntry, SessionHeader,
    SessionMutation, SessionOptions, SessionRecord, SessionStore, ThinkingLevelEntry,
};
use pi_session_store::{ExactSessionIdResolution, JsonlSessionRepo, SyncPolicy};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};
use tempfile::TempDir;

const TIMESTAMP_MS: i64 = 1_793_001_600_123;
const PAYLOAD_BYTES: usize = 128;

fn main() -> BenchResult {
    let config = BenchConfig::from_env(3, 20)?;
    let executor = tokio::runtime::Runtime::new()?;
    let mut report = BenchmarkReport::new("session_io");
    let seed = Seed::new(4_096)?;

    for retained in [false, true] {
        for batch in [1, 4, 16] {
            report.push(measure_with_setup(
                format!("durable_append_{batch}_retained_{retained}"),
                config,
                identity(&format!("append:{batch}:{retained}"), 4_096),
                parameter_map(&[
                    ("history_messages", "4096".into()),
                    ("batch_entries", batch.to_string()),
                    ("writer_retained", retained.to_string()),
                    ("sync_data_per_sample", "1".into()),
                ]),
                || {
                    let fixture = seed.open(&executor)?;
                    if retained {
                        executor.block_on(fixture.log.set_name(Some("warm writer".into())))?;
                    }
                    Ok((fixture, (0..batch).map(message_entry).collect::<Vec<_>>()))
                },
                |(fixture, entries)| -> BenchResult<_> {
                    Ok(executor.block_on(fixture.log.append_batch(std::mem::take(entries)))?)
                },
                |(fixture, _), ids| {
                    assert_eq!(ids.len(), batch);
                    assert_eq!(fixture.log.stats().message_count, 4_096 + batch as u64);
                    assert_eq!(
                        pi_session_store::read_jsonl(&fixture.path)?
                            .stats
                            .message_count,
                        4_096 + batch as u64
                    );
                    Ok(())
                },
            )?);
        }
    }

    for history in [4_096, 16_384] {
        let seed = Seed::new(history)?;
        for kept in [10, history] {
            report.push(measure_with_setup(
                format!("fork_{kept}_from_{history}"),
                config,
                identity(&format!("fork:{kept}"), history),
                parameter_map(&[("history_messages", history), ("kept_messages", kept)]),
                || seed.open(&executor),
                |fixture| -> BenchResult<_> {
                    let prepared = fixture.log.prepare_fork(
                        SessionHeader::new("fork"),
                        &ForkOptions::Branch {
                            entry_id: Some(format!("message-{}", kept - 1)),
                            position: Some(ForkPosition::At),
                        },
                    )?;
                    let staged = executor.block_on(pi_session_store::stage_jsonl_fork(
                        fixture.directory.path().join("fork.jsonl"),
                        prepared,
                    ))?;
                    Ok(SessionStore::from_opened(
                        staged.commit(),
                        executor.handle().clone(),
                    )?)
                },
                |fixture, fork| {
                    assert_eq!(fork.stats().message_count, kept as u64);
                    let disk = pi_session_store::read_jsonl(fork.session_file().unwrap())?;
                    assert_eq!(fork.load()?.log, disk.log);
                    assert_eq!(fixture.log.stats().message_count, history as u64);
                    Ok(())
                },
            )?);
        }
        let fixture = seed.open(&executor)?;
        let query = BranchQuery {
            entries: EntryQuery {
                limit: Some(50),
                ..Default::default()
            },
            ..Default::default()
        };
        report.push(measure_with_setup(
            format!("branch_newest_50_of_{history}"),
            config,
            identity("branch:50", history),
            parameter_map(&[("history_messages", history), ("limit", 50)]),
            || Ok(()),
            |_| -> BenchResult<_> { Ok(black_box(fixture.log.find_entries_on_branch(&query)?)) },
            |_, records| {
                assert_eq!(records.len(), 50);
                assert_eq!(records[0].id, format!("message-{}", history - 1));
                assert_eq!(records[49].id, format!("message-{}", history - 50));
                Ok(())
            },
        )?);
    }

    for (mode, sync_policy) in [
        ("first_writer", SyncPolicy::Strict),
        ("next_turn", SyncPolicy::Strict),
        ("next_turn_boundary", SyncPolicy::Boundary),
        ("open_and_prompt", SyncPolicy::Strict),
    ] {
        report.push(measure_with_setup(
            format!("prompt_4096_hooks_4_{mode}"),
            config,
            identity(mode, 4_096),
            parameter_map(&[
                ("history_messages", "4096"),
                ("native_turn_end_hooks", "4"),
                ("mode", mode),
                (
                    "sync_policy",
                    match sync_policy {
                        SyncPolicy::Strict => "strict",
                        SyncPolicy::Boundary => "boundary",
                    },
                ),
                ("provider", "scripted; no network"),
            ]),
            || {
                let fixture = RuntimeFixture::new_with_policy(
                    &executor,
                    &seed,
                    mode != "open_and_prompt",
                    sync_policy,
                )?;
                if mode == "next_turn" || mode == "next_turn_boundary" {
                    executor.block_on(fixture.session()?.prompt("warmup turn"))?;
                }
                Ok(fixture)
            },
            |fixture| -> BenchResult<_> {
                fixture.open()?;
                Ok(executor.block_on(fixture.session()?.prompt("continue"))?)
            },
            |fixture, _| {
                let messages = if mode == "next_turn" || mode == "next_turn_boundary" {
                    4_100
                } else {
                    4_098
                };
                assert_eq!(fixture.session()?.snapshot().agent.messages.len(), messages);
                assert_eq!(
                    pi_session_store::read_jsonl(&fixture.storage.path)?
                        .stats
                        .message_count,
                    messages as u64
                );
                Ok(())
            },
        )?);
    }

    for (case_name, replay, sync_policy) in [
        (
            "parallel_readonly_tools_8_strict",
            ToolReplay::Safe,
            SyncPolicy::Strict,
        ),
        (
            "parallel_readonly_tools_8_boundary",
            ToolReplay::Safe,
            SyncPolicy::Boundary,
        ),
        (
            "parallel_side_effect_tools_8_strict",
            ToolReplay::Never,
            SyncPolicy::Strict,
        ),
    ] {
        report.push(measure_with_setup(
            case_name,
            config,
            identity(case_name, 4_096),
            parameter_map(&[
                ("history_messages", "4096"),
                ("parallel_tools", "8"),
                (
                    "tool_replay",
                    match replay {
                        ToolReplay::Safe => "safe",
                        ToolReplay::Never => "never",
                    },
                ),
                (
                    "sync_policy",
                    match sync_policy {
                        SyncPolicy::Strict => "strict",
                        SyncPolicy::Boundary => "boundary",
                    },
                ),
            ]),
            || ToolRuntimeFixture::new(&executor, &seed, 8, replay, sync_policy),
            |fixture| -> BenchResult<_> {
                Ok(executor.block_on(fixture.session.prompt("run 8 parallel tools"))?)
            },
            |fixture, _| {
                // 1 user + 1 assistant (8 tool calls) + 8 tool results + 1 final assistant = +11 messages.
                let expected = fixture.initial_messages + 11;
                assert_eq!(fixture.session.snapshot().agent.messages.len(), expected);
                assert_eq!(
                    pi_session_store::read_jsonl(&fixture.storage.path)?
                        .stats
                        .message_count,
                    expected as u64
                );
                Ok(())
            },
        )?);
    }

    for count in [4, 16] {
        report.push(measure_with_setup(
            format!("clear_queue_{count}"),
            config,
            identity(&format!("clear-queue:{count}"), 4_096),
            parameter_map(&[("history_messages", 4_096), ("queued_messages", count)]),
            || {
                let fixture = RuntimeFixture::new(&executor, &seed, true)?;
                for index in 0..count {
                    executor.block_on(
                        fixture
                            .session()?
                            .queue()
                            .enqueue_message(message(index), QueueKind::NextRun),
                    )?;
                }
                Ok(fixture)
            },
            |fixture| -> BenchResult<_> {
                Ok(executor.block_on(fixture.session()?.queue().clear())?)
            },
            |fixture, cleared| {
                assert_eq!(cleared.follow_up.len(), count);
                assert!(fixture.session()?.snapshot().queue.follow_up.is_empty());
                let opened = executor
                    .block_on(pi_session_store::open_jsonl_journal(&fixture.storage.path))?;
                let restored = executor.block_on(Session::open_standalone(
                    runtime(fixture.storage.directory.path())?,
                    opened,
                    options(),
                ))?;
                assert!(restored.snapshot().queue.follow_up.is_empty());
                executor.block_on(restored.close())?;
                Ok(())
            },
        )?);
    }

    for count in [10, 1_000] {
        let directory = tempfile::tempdir()?;
        let repo = JsonlSessionRepo::new(directory.path().join("sessions"));
        let target = repo.allocate_new(directory.path())?;
        let parent = target.path.parent().unwrap();
        std::fs::create_dir_all(parent)?;
        for index in 0..count {
            let header = SessionHeader::new(format!("known-{index}"));
            let mut file = File::create(parent.join(format!("renamed-{index}.jsonl")))?;
            serde_json::to_writer(&mut file, &header)?;
            file.write_all(b"\n")?;
        }
        report.push(measure_with_setup(
            format!("allocate_new_with_{count}_sessions"),
            config,
            identity(&format!("allocate:{count}"), 0),
            parameter_map(&[("session_files", count)]),
            || Ok(()),
            |_| -> BenchResult<_> { Ok(black_box(repo.allocate_new(directory.path())?)) },
            |_, target| {
                assert!(!target.path.exists());
                assert_eq!(target.path.parent(), Some(parent));
                Ok(())
            },
        )?);
        for id in [format!("known-{}", count - 1), "missing".into()] {
            report.push(measure_with_setup(
                format!("resolve_{id}_with_{count}_sessions"),
                config,
                identity(&format!("lookup:{count}:{id}"), 0),
                parameter_map(&[("session_files", count.to_string()), ("id", id.clone())]),
                || Ok(()),
                |_| -> BenchResult<_> {
                    Ok(black_box(repo.resolve_exact_id(directory.path(), &id)?))
                },
                |_, found| {
                    assert_eq!(
                        matches!(found, ExactSessionIdResolution::Existing(_)),
                        id != "missing"
                    );
                    Ok(())
                },
            )?);
        }
    }

    // 10,000-entry multi-compaction replay and branch projection benchmark.
    let compaction_seed = Seed::new_with_compactions(10_000, 4)?;
    report.push(measure_with_setup(
        "compact_and_replay_10000_entries",
        config,
        identity("multi-compaction:4", 10_000),
        parameter_map(&[("history_entries", "10000"), ("compactions", "4")]),
        || {
            let directory = tempfile::tempdir()?;
            let path = directory.path().join("compacted-10k.jsonl");
            let mut file = File::create(&path)?;
            let mut header = SessionHeader::new("session-io-10k");
            header.created_at = TIMESTAMP_MS;
            serde_json::to_writer(&mut file, &header)?;
            file.write_all(b"\n")?;
            file.write_all(&compaction_seed.0)?;
            file.sync_all()?;
            Ok((directory, path))
        },
        |(_dir, path)| -> BenchResult<usize> {
            let decoded = pi_session_store::read_jsonl(&*path)?;
            let opened = executor.block_on(pi_session_store::open_jsonl_journal(path.as_path()))?;
            let store = SessionStore::from_opened(opened, executor.handle().clone())?;
            let query = BranchQuery {
                entries: EntryQuery {
                    limit: Some(100),
                    ..Default::default()
                },
                ..Default::default()
            };
            let tail = store.find_entries_on_branch(&query)?;
            black_box(decoded.stats.message_count);
            Ok(tail.len())
        },
        |_, tail_len| {
            assert_eq!(*tail_len, 100);
            Ok(())
        },
    )?);

    report.finish()
}

fn identity(operation: &str, history: usize) -> String {
    fixture_hash(format!(
        "session-io:v1:{operation}:{history}:{PAYLOAD_BYTES}:{TIMESTAMP_MS}"
    ))
}

fn message(index: usize) -> Message {
    Message::user(UserMessage::text(
        format!("history-{index}:{}", "x".repeat(PAYLOAD_BYTES)),
        index as i64,
    ))
}

fn message_entry(index: usize) -> SessionEntry {
    SessionEntry::message(
        AgentMessage::from_message(message(index))
            .expect("benchmark standard message must be valid"),
    )
}

struct Seed(Vec<u8>);

impl Seed {
    fn new(history: usize) -> BenchResult<Self> {
        let mut bytes = Vec::new();
        let configuration = [
            SessionEntry::ModelChange(ModelChangeEntry {
                provider: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
            }),
            SessionEntry::ThinkingLevelChange(ThinkingLevelEntry {
                thinking_level: "off".into(),
            }),
            SessionEntry::ActiveToolsChange(ActiveToolsEntry {
                active_tool_names: Vec::new(),
            }),
        ];
        let entries = configuration
            .into_iter()
            .enumerate()
            .map(|(i, entry)| (format!("config-{i}"), entry))
            .chain((0..history).map(|i| (format!("message-{i}"), message_entry(i))));
        let mut parent_id = None;
        for (index, (id, entry)) in entries.enumerate() {
            let mutation = SessionMutation::Entry {
                lane: Some("main".into()),
                record: Arc::new(SessionRecord {
                    id: id.clone(),
                    seq: index as u64 + 1,
                    parent_id,
                    timestamp_ms: TIMESTAMP_MS,
                    entry: Arc::new(entry),
                    raw: None,
                }),
            };
            serde_json::to_writer(&mut bytes, &mutation)?;
            bytes.push(b'\n');
            parent_id = Some(id);
        }
        Ok(Self(bytes))
    }

    fn new_with_compactions(history: usize, compaction_count: usize) -> BenchResult<Self> {
        let mut bytes = Vec::new();
        let stride = (history / compaction_count.max(1)).max(1);
        let mut parent_id = None;
        let mut seq = 1u64;
        for i in 0..history {
            let id = format!("msg-{i}");
            let mutation = SessionMutation::Entry {
                lane: Some("main".into()),
                record: Arc::new(SessionRecord {
                    id: id.clone(),
                    seq,
                    parent_id: parent_id.clone(),
                    timestamp_ms: TIMESTAMP_MS + i as i64,
                    entry: Arc::new(message_entry(i)),
                    raw: None,
                }),
            };
            serde_json::to_writer(&mut bytes, &mutation)?;
            bytes.push(b'\n');
            parent_id = Some(id.clone());
            seq += 1;
            if i > 0 && i % stride == 0 {
                let comp_id = format!("comp-{i}");
                let comp = SessionMutation::Entry {
                    lane: Some("main".into()),
                    record: Arc::new(SessionRecord {
                        id: comp_id.clone(),
                        seq,
                        parent_id: parent_id.clone(),
                        timestamp_ms: TIMESTAMP_MS + i as i64,
                        entry: Arc::new(SessionEntry::Compaction(Box::new(
                            pi_session::CompactionEntry {
                                summary: format!("Compacted summary up to entry {i}"),
                                first_kept_entry_id: Some(id),
                                tokens_before: 120_000,
                                details: None,
                                from_hook: None,
                                system_message: None,
                                retained_tail: Vec::new(),
                                retained_entry_ids: Vec::new(),
                                usage: None,
                            },
                        ))),
                        raw: None,
                    }),
                };
                serde_json::to_writer(&mut bytes, &comp)?;
                bytes.push(b'\n');
                parent_id = Some(comp_id);
                seq += 1;
            }
        }
        Ok(Self(bytes))
    }

    fn open(&self, executor: &tokio::runtime::Runtime) -> BenchResult<StoreFixture> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("session.jsonl");
        let mut file = File::create(&path)?;
        let mut header = SessionHeader::new("session-io");
        header.created_at = TIMESTAMP_MS;
        serde_json::to_writer(&mut file, &header)?;
        file.write_all(b"\n")?;
        file.write_all(&self.0)?;
        file.sync_all()?;
        drop(file);
        let opened = executor.block_on(pi_session_store::open_jsonl_journal(&path))?;
        let log = SessionStore::from_opened(opened, executor.handle().clone())?;
        Ok(StoreFixture {
            log,
            path,
            directory,
        })
    }
}

struct StoreFixture {
    log: SessionStore,
    path: PathBuf,
    directory: TempDir,
}

struct RuntimeFixture<'a> {
    executor: &'a tokio::runtime::Runtime,
    session: Option<Session>,
    runtime: Option<PiRuntime>,
    storage: StoreFixture,
    sync_policy: SyncPolicy,
}

impl<'a> RuntimeFixture<'a> {
    fn new(executor: &'a tokio::runtime::Runtime, seed: &Seed, opened: bool) -> BenchResult<Self> {
        Self::new_with_policy(executor, seed, opened, SyncPolicy::Strict)
    }

    fn new_with_policy(
        executor: &'a tokio::runtime::Runtime,
        seed: &Seed,
        opened: bool,
        sync_policy: SyncPolicy,
    ) -> BenchResult<Self> {
        let storage = seed.open(executor)?;
        let runtime = Some(runtime(storage.directory.path())?);
        let mut fixture = Self {
            executor,
            storage,
            runtime,
            session: None,
            sync_policy,
        };
        if opened {
            fixture.open()?;
        }
        Ok(fixture)
    }

    fn open(&mut self) -> BenchResult {
        if let Some(runtime) = self.runtime.take() {
            let opened =
                self.executor
                    .block_on(pi_session_store::open_jsonl_journal_with_sync_policy(
                        &self.storage.path,
                        self.sync_policy,
                    ))?;
            self.session = Some(self.executor.block_on(Session::open_standalone(
                runtime,
                opened,
                options(),
            ))?);
        }
        Ok(())
    }

    fn session(&self) -> BenchResult<&Session> {
        self.session
            .as_ref()
            .ok_or_else(|| "session not opened".into())
    }
}

impl Drop for RuntimeFixture<'_> {
    fn drop(&mut self) {
        if let Some(session) = &self.session {
            let _ = self.executor.block_on(session.close());
        }
    }
}

fn options() -> SessionOptions {
    SessionOptions::default().compaction(CompactionSettings {
        enabled: false,
        ..Default::default()
    })
}

fn runtime(_cwd: &Path) -> BenchResult<PiRuntime> {
    let mut builder = PiRuntime::builder()
        .agent_options(AgentOptions::default())
        .provider(ScriptedProviderPlugin::scripted([
            ScriptedTurn::Text("warmup".into()),
            ScriptedTurn::Text("complete".into()),
        ]));
    for index in 0..4 {
        builder = builder.plugin(BoundaryHook(format!("hook-{index}")));
    }
    Ok(builder.build()?)
}

struct BoundaryHook(String);

#[pi_contract::plugin]
impl Plugin for BoundaryHook {
    fn id(&self) -> PluginId {
        PluginId::new(&self.0)
    }

    async fn turn_end(
        &self,
        _: AgentPluginContext,
        event: TurnEndEvent,
    ) -> Result<BoundaryResult, PluginError> {
        black_box(
            event
                .boundary
                .as_ref()
                .map(|boundary| boundary.context.context_entries.len()),
        );
        Ok(BoundaryResult::default())
    }
}

struct BenchParallelTool {
    replay: ToolReplay,
}

#[async_trait::async_trait]
impl Tool for BenchParallelTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "bench_tool".to_string(),
            label: "bench_tool".to_string(),
            description: "benchmark tool".to_string(),
            parameters: pi_core::json::parse_raw_value(br#"{"type":"object"}"#).unwrap(),
            output_schema: None,
            constrained_sampling: None,
            execution_mode: ToolExecutionMode::Parallel,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        }
    }

    fn replay_policy(&self) -> ToolReplay {
        self.replay
    }

    async fn execute(
        &self,
        _context: ToolContext,
        _tool_call_id: ToolCallId,
        _input: Arc<serde_json::value::RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        Ok(ToolResult::text("ok"))
    }
}

struct BenchToolsPlugin {
    replay: ToolReplay,
}

#[pi_contract::plugin]
impl Plugin for BenchToolsPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("bench-tools")
    }

    fn register(&self, registry: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
        registry.register_tool(Arc::new(BenchParallelTool {
            replay: self.replay,
        }))?;
        Ok(())
    }
}

struct ToolRuntimeFixture<'a> {
    executor: &'a tokio::runtime::Runtime,
    session: Session,
    storage: StoreFixture,
    initial_messages: usize,
}

impl<'a> ToolRuntimeFixture<'a> {
    fn new(
        executor: &'a tokio::runtime::Runtime,
        seed: &Seed,
        tool_count: usize,
        replay: ToolReplay,
        sync_policy: SyncPolicy,
    ) -> BenchResult<Self> {
        let storage = seed.open(executor)?;
        let calls = (0..tool_count)
            .map(|i| {
                ToolCall::new(
                    format!("call-{i}"),
                    "bench_tool",
                    pi_core::json::parse_raw_value(b"{}").unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let runtime = PiRuntime::builder()
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .plugin(BenchToolsPlugin { replay })
            .provider(ScriptedProviderPlugin::scripted([
                ScriptedTurn::Text("warmup".into()),
                ScriptedTurn::ToolCalls(calls),
                ScriptedTurn::Text("done".into()),
            ]))
            .build()?;
        let opened = executor.block_on(pi_session_store::open_jsonl_journal_with_sync_policy(
            &storage.path,
            sync_policy,
        ))?;
        let session = executor.block_on(Session::open_standalone(runtime, opened, options()))?;
        // Ensure the tool is selected and the append writer is retained before timing.
        executor.block_on(
            session
                .config()
                .set_active_tools(vec!["bench_tool".to_string()]),
        )?;
        executor.block_on(session.prompt("warmup"))?;
        let initial_messages = session.snapshot().agent.messages.len();
        Ok(Self {
            executor,
            session,
            storage,
            initial_messages,
        })
    }
}

impl Drop for ToolRuntimeFixture<'_> {
    fn drop(&mut self) {
        let _ = self.executor.block_on(self.session.close());
    }
}
