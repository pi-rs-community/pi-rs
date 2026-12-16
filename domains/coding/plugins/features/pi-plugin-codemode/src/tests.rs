use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use pi_core::AbortSignal;
use pi_plugin::{NestedToolExecutor, ToolDiscovery, ToolInfo};
use tokio::sync::Barrier;

use super::*;

fn raw_value(value: &serde_json::value::RawValue) -> Value {
    serde_json::from_str(value.get()).unwrap()
}

fn text_of(result: &ToolResult) -> String {
    result
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

async fn script(code: &str) -> ToolResult {
    let (_abort, signal) = AbortHandle::new();
    let context = ToolContext::standalone(signal);
    codemode_tool()
        .execute(
            context,
            ToolCallId::new("script"),
            super::raw(&json!({"code":code})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn runs_async_source_console_return_images_and_store_with_fresh_globals() {
    let result = script(r#"
        text(typeof process + ':' + typeof require + ':' + typeof fetch + ':' + typeof setTimeout + ':' + typeof WebAssembly);
        store('__proto__', {ok: true});
        const value = load('__proto__'); value.ok = false;
        text(load('__proto__'));
        console.warn('warning', 2);
        image('data:image/png;base64,iVBORw0KGgo=');
        globalThis.someState = 9;
        return await Promise.resolve({answer:42});
    "#).await;
    assert!(!result.is_error, "{}", text_of(&result));
    let text = text_of(&result);
    assert!(text.contains("undefined:undefined:undefined:undefined:undefined"));
    assert!(text.contains(r#"{"ok":true}"#));
    assert!(text.contains(r#"{"answer":42}"#));
    assert!(text.contains("<console_output>\nwarning 2\n</console_output>"));
    assert!(matches!(
        result
            .content
            .iter()
            .find(|block| matches!(block, ContentBlock::Image(_))),
        Some(ContentBlock::Image(_))
    ));
    let next = script("text(typeof someState); text(load('__proto__')); ").await;
    assert_eq!(text_of(&next).matches("undefined").count(), 2);
}

#[tokio::test]
async fn keeps_partial_output_on_errors_and_successful_exit_even_if_caught() {
    let failed = script("text('before'); throw new Error('expected failure');").await;
    assert!(failed.is_error);
    assert!(text_of(&failed).contains("before"));
    assert!(text_of(&failed).contains("expected failure"));
    let exit = script("text('finished'); try { exit(); } catch (_) { while (true) {} }").await;
    assert!(!exit.is_error, "{}", text_of(&exit));
    assert!(text_of(&exit).contains("finished"));
}

#[tokio::test]
async fn enforces_deadlines_on_cpu_and_promise_loops_and_detects_stalled_promises() {
    for body in ["while (true) {}", "while (true) await null;"] {
        let started = Instant::now();
        let result = script(&format!(
            "// @options: {{\"timeout_ms\":500}}\ntext('before'); {body}"
        ))
        .await;
        assert!(result.is_error);
        assert!(
            text_of(&result).contains("timed out"),
            "{}",
            text_of(&result)
        );
        assert!(text_of(&result).contains("before"));
        assert!(started.elapsed() < Duration::from_secs(2));
    }
    let stalled = script("await new Promise(() => {});").await;
    assert!(stalled.is_error);
    assert!(text_of(&stalled).contains("promise that can never settle"));
}

#[tokio::test]
async fn output_and_source_limits_are_enforced_without_losing_utf8_boundaries() {
    let result = script("// @options: {\"max_output_tokens\":2}\ntext('你好世界');").await;
    assert!(!result.is_error);
    assert!(text_of(&result).contains("你好世界"));
    assert!(
        raw_value(result.details.as_ref().unwrap())
            .get("fullOutputPath")
            .is_none()
    );
    let framed =
        script("// @options: {\"max_output_tokens\":1}\nfor (let n=0; n<9999; n++) text('');")
            .await;
    assert!(!framed.is_error);
    assert!(text_of(&framed).len() < 500);
    let path = raw_value(framed.details.as_ref().unwrap())["fullOutputPath"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        std::fs::read_to_string(&path)
            .unwrap()
            .contains("==> text 9999/9999 <==")
    );
    std::fs::remove_file(path).unwrap();
    let result = script("for (let n=0; n<100001; n++) text('');").await;
    assert!(result.is_error);
    assert!(text_of(&result).contains("100000 text(), image(), and console calls"));
    let details = raw_value(result.details.as_ref().unwrap());
    if let Some(path) = details["fullOutputPath"].as_str() {
        std::fs::remove_file(path).unwrap();
    }
    for source in [
        "// @options: {\"timeout_ms\":0}\ntext(1)",
        "text(1);\n// @options: {}",
        "// @options: {\"extra\":true}\ntext(1)",
    ] {
        assert!(Source::parse(source).is_err());
    }
}

#[test]
fn enforces_quickjs_heap_limit() {
    let (_abort, signal) = AbortHandle::new();
    let (requests, _received) = tokio::sync::mpsc::unbounded_channel();
    let (_replies, received) = mpsc::channel();
    let result = vm::execute(VmInput {
        source: Source::parse(
            "const data=[]; for (let i=0; i<100; i++) data.push(new ArrayBuffer(1024*1024));",
        )
        .unwrap(),
        catalog: Arc::new(Catalog::new(&[]).unwrap()),
        store: Default::default(),
        signal: signal.clone(),
        parent_signal: signal,
        output: Arc::new(Mutex::new(Output::default())),
        requests,
        replies: received,
        deadline: Some(Instant::now() + Duration::from_secs(2)),
        memory_limit: 8 * 1024 * 1024,
        models: false,
        deterministic: None,
        globals_override: None,
    });
    assert!(result.error.is_some(), "heap allocation must fail");
}

struct FakeExecutor {
    barrier: Option<Arc<Barrier>>,
    started: AtomicUsize,
    cancelled: Arc<AtomicBool>,
}

#[async_trait]
impl NestedToolExecutor for FakeExecutor {
    async fn execute(
        &self,
        name: &str,
        arguments: Arc<serde_json::value::RawValue>,
        signal: AbortSignal,
    ) -> Result<NestedToolResult, ToolError> {
        let id = self.started.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(barrier) = &self.barrier {
            barrier.wait().await;
        }
        if name == "wait" {
            struct Cancelled(Arc<AtomicBool>);
            impl Drop for Cancelled {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let _cancelled = Cancelled(self.cancelled.clone());
            signal.wait().await;
            return Err(ToolError::Aborted);
        }
        if name == "fail" {
            return Ok(NestedToolResult {
                call_id: ToolCallId::new(format!("script/{id}")),
                result: ToolResult::error("tool rejected"),
                structured_content: None,
            });
        }
        let arguments: Value = crate::deserialize_json(arguments.get().as_bytes()).unwrap();
        let mut result = ToolResult::text(arguments["value"].as_str().unwrap_or("text"));
        result.usage = Some(Usage {
            output: 2,
            total_tokens: 2,
            ..Usage::default()
        });
        let structured_content = (name == "structured").then(|| {
            super::raw(
                &json!({"content":[{"type":"text","text":"raw"}],"structuredContent":arguments}),
            )
        });
        Ok(NestedToolResult {
            call_id: ToolCallId::new(format!("script/{id}")),
            result,
            structured_content,
        })
    }
}

fn fake_context(signal: AbortSignal, executor: Arc<dyn NestedToolExecutor>) -> ToolContext {
    let tools: Vec<_> = ["read", "structured", "fail", "wait"]
        .into_iter()
        .map(|name| ToolInfo {
            spec: ToolSpec {
                name: name.into(),
                label: name.into(),
                description: format!("{name} test tool"),
                parameters: super::raw(&json!({"type":"object","properties":{"value":{"type":"string"}}})),
                output_schema: (name == "structured").then(|| super::raw(&json!({"type":"object","properties":{"content":{"type":"array"},"structuredContent":{"type":"object"}}}))),
                constrained_sampling: None,
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            },
            discovery: ToolDiscovery::default(),
            replay: if name == "read" {
                pi_core::ToolReplay::Safe
            } else {
                pi_core::ToolReplay::Never
            },
        })
        .collect();
    ToolContext::standalone(signal).with_nested_executor(tools, executor)
}

struct CancellationFinalizer {
    finalized: AtomicUsize,
}

#[async_trait]
impl NestedToolExecutor for CancellationFinalizer {
    async fn execute(
        &self,
        name: &str,
        _arguments: Arc<serde_json::value::RawValue>,
        signal: AbortSignal,
    ) -> Result<NestedToolResult, ToolError> {
        let mut result = if name == "wait" {
            signal.wait().await;
            // A real scheduler still awaits its tool_result hook after the
            // execution signal fires; dropping this future would skip it.
            tokio::task::yield_now().await;
            self.finalized.fetch_add(1, Ordering::SeqCst);
            ToolResult::error("Operation aborted")
        } else {
            ToolResult::text("ready")
        };
        result.usage = Some(Usage {
            output: 3,
            total_tokens: 3,
            ..Usage::default()
        });
        Ok(NestedToolResult {
            call_id: ToolCallId::new(format!("script/{name}")),
            result,
            structured_content: None,
        })
    }
}

#[tokio::test]
async fn script_exit_and_timeout_drain_cancelled_pipelines_and_their_usage() {
    for (code, expected_usage, expected_error) in [
        ("tools.wait({}); await tools.read({}); exit();", 6, false),
        (
            "// @options: {\"timeout_ms\":500}\nawait tools.wait({});",
            3,
            true,
        ),
    ] {
        let (_abort, signal) = AbortHandle::new();
        let executor = Arc::new(CancellationFinalizer {
            finalized: AtomicUsize::new(0),
        });
        let result = codemode_tool()
            .execute(
                fake_context(signal, executor.clone()),
                ToolCallId::new("script"),
                super::raw(&json!({"code":code})),
                ToolUpdateSink::channel().0,
            )
            .await
            .unwrap();
        assert_eq!(result.is_error, expected_error, "{}", text_of(&result));
        assert_eq!(executor.finalized.load(Ordering::SeqCst), 1);
        assert_eq!(result.usage.unwrap().output, expected_usage);
        assert_eq!(
            raw_value(result.details.as_ref().unwrap())["calls"][0]["status"],
            "cancelled"
        );
    }
}

#[tokio::test]
async fn bridges_parallel_json_calls_structured_results_errors_and_usage() {
    let (_abort, signal) = AbortHandle::new();
    let executor = Arc::new(FakeExecutor {
        barrier: Some(Arc::new(Barrier::new(2))),
        started: AtomicUsize::new(0),
        cancelled: Arc::new(AtomicBool::new(false)),
    });
    let result = codemode_tool()
        .execute(
            fake_context(signal, executor),
            ToolCallId::new("script"),
            super::raw(&json!({"code":r#"
      const values = await Promise.allSettled([tools.read({value:'hello'}), tools.structured({})]);
      text(values);
      text(await describeTool('read'));
      text(await searchTools('read'));
      text(ALL_TOOLS.length);
    "#})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
    assert!(!result.is_error, "{}", text_of(&result));
    assert!(text_of(&result).contains("hello"));
    assert!(text_of(&result).contains("structuredContent"));
    assert_eq!(
        raw_value(result.details.as_ref().unwrap())["calls"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(result.usage.unwrap().output, 4);

    let (_abort, signal) = AbortHandle::new();
    let executor = Arc::new(FakeExecutor {
        barrier: None,
        started: AtomicUsize::new(0),
        cancelled: Arc::new(AtomicBool::new(false)),
    });
    let result = codemode_tool()
        .execute(
            fake_context(signal, executor),
            ToolCallId::new("script"),
            super::raw(
                &json!({"code":"try { await tools.fail({}); } catch (e) { text(e.message); }"}),
            ),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
    assert!(!result.is_error);
    assert!(text_of(&result).contains("tool rejected"));
}

#[tokio::test]
async fn deep_json_round_trips_through_tool_arguments_results_and_store_writes() {
    let (_abort, signal) = AbortHandle::new();
    let executor = Arc::new(FakeExecutor {
        barrier: None,
        started: AtomicUsize::new(0),
        cancelled: Arc::new(AtomicBool::new(false)),
    });
    let result = codemode_tool()
        .execute(
            fake_context(signal, executor),
            ToolCallId::new("deep-roundtrip"),
            super::raw(&json!({"code":r#"
                let deep = "tool-leaf";
                for (let index = 0; index < 511; index++) deep = {next: deep};
                const echoed = await tools.structured({deep});
                let node = echoed.structuredContent.deep;
                let depth = 0;
                while (node && typeof node === "object") { depth++; node = node.next; }
                text({depth, leaf: node});

                let stored = "store-leaf";
                for (let index = 0; index < 512; index++) stored = {next: stored};
                store("deep", stored);
                node = load("deep");
                depth = 0;
                while (node && typeof node === "object") { depth++; node = node.next; }
                text({depth, leaf: node});
            "#})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
    assert!(!result.is_error, "{}", text_of(&result));
    let output = text_of(&result);
    assert!(output.contains(r#"{"depth":511,"leaf":"tool-leaf"}"#));
    assert!(output.contains(r#"{"depth":512,"leaf":"store-leaf"}"#));
}

#[tokio::test]
async fn aborting_script_drops_pending_nested_tools() {
    let (abort, signal) = AbortHandle::new();
    let cancelled = Arc::new(AtomicBool::new(false));
    let executor = Arc::new(FakeExecutor {
        barrier: None,
        started: AtomicUsize::new(0),
        cancelled: cancelled.clone(),
    });
    let context = fake_context(signal, executor.clone());
    let task = tokio::spawn(async move {
        codemode_tool()
            .execute(
                context,
                ToolCallId::new("script"),
                super::raw(&json!({"code":"text('waiting'); await tools.wait({});"})),
                ToolUpdateSink::channel().0,
            )
            .await
            .unwrap()
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while executor.started.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    abort.abort();
    let result = task.await.unwrap();
    assert!(result.is_error);
    assert!(cancelled.load(Ordering::SeqCst));
    assert!(text_of(&result).contains("waiting"));
    assert_eq!(
        raw_value(result.details.as_ref().unwrap())["calls"][0]["status"],
        "cancelled"
    );
}

#[tokio::test]
async fn successful_return_cancels_unawaited_calls_without_artificial_call_quotas() {
    let (_abort, signal) = AbortHandle::new();
    let cancelled = Arc::new(AtomicBool::new(false));
    let executor = Arc::new(FakeExecutor {
        barrier: None,
        started: AtomicUsize::new(0),
        cancelled: cancelled.clone(),
    });
    let result = codemode_tool()
        .execute(
            fake_context(signal, executor),
            ToolCallId::new("script"),
            super::raw(&json!({"code":"tools.wait({}); return 'complete';"})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
    assert!(!result.is_error, "{}", text_of(&result));
    assert!(cancelled.load(Ordering::SeqCst));
    assert_eq!(
        raw_value(result.details.as_ref().unwrap())["calls"][0]["status"],
        "cancelled"
    );

    let (_abort, signal) = AbortHandle::new();
    let executor = Arc::new(FakeExecutor {
        barrier: None,
        started: AtomicUsize::new(0),
        cancelled: Arc::new(AtomicBool::new(false)),
    });
    let result = codemode_tool().execute(fake_context(signal, executor.clone()), ToolCallId::new("script"), super::raw(&json!({"code":"const results = await Promise.allSettled(Array.from({length:130}, () => tools.read({}))); text(results.filter(x => x.status === 'rejected').length);"})), ToolUpdateSink::channel().0).await.unwrap();
    assert!(!result.is_error, "{}", text_of(&result));
    assert_eq!(executor.started.load(Ordering::SeqCst), 130);
    assert!(text_of(&result).ends_with('0'));
}

#[tokio::test]
async fn invalid_images_fail_without_entering_provider_content() {
    let result = script("image({type:'image',mimeType:'image/png',data:'===='});").await;
    assert!(result.is_error);
    assert!(
        !result
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Image(_)))
    );
}

#[test]
fn catalog_normalizes_names_and_exposes_namespace_instructions() {
    let (_abort, signal) = AbortHandle::new();
    let executor = Arc::new(FakeExecutor {
        barrier: None,
        started: AtomicUsize::new(0),
        cancelled: Arc::new(AtomicBool::new(false)),
    });
    let context = fake_context(signal, executor);
    let mut tools = context.nested_tools().to_vec();
    tools.truncate(3);
    tools[0].spec.name = "read-file".into();
    tools[1].spec.name = "read_file".into();
    tools[2].spec.name = "read.file".into();
    tools[0].discovery.namespace = Some(pi_plugin::ToolNamespace {
        name: "files".into(),
        aliases: Vec::new(),
        description: Some("file search".into()),
        instructions: Some("Use relative paths".into()),
    });
    let catalog = Catalog::new(&tools).unwrap();
    let declarations: Value = serde_json::from_str(&catalog.declarations).unwrap();
    assert_eq!(declarations[0]["jsName"], "read_file");
    assert_eq!(declarations[1]["jsName"], "read_file");
    assert_eq!(declarations[2]["jsName"], "read_file");
    let namespace: Value =
        serde_json::from_str(&catalog.query("describeNamespace", r#"["files"]"#).unwrap()).unwrap();
    assert_eq!(namespace["value"]["instructions"], "Use relative paths");
    assert_eq!(namespace["value"]["tools"][0], "read_file");
    let found: Value = serde_json::from_str(
        &catalog
            .query("searchTools", r#"["file",{"namespace":"files"}]"#)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(found["value"].as_array().unwrap().len(), 1);
    let description = declarations[0]["description"].as_str().unwrap();
    assert!(description.contains("codemode tool declaration:"));
    assert!(description.contains("read_file(args:"));
    assert!(description.contains("Promise<string>"));
}

#[tokio::test]
async fn emitted_images_are_saved_once_and_paths_reach_the_model() {
    let result = script(
        "image('data:image/png;base64,iVBORw0KGgo='); image('data:image/png;base64,iVBORw0KGgo=');",
    )
    .await;
    assert!(!result.is_error, "{}", text_of(&result));
    let labels = result
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(text) if text.text.starts_with("[Image saved to ") => {
                Some(text.text.as_str())
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(labels.len(), 2);
    assert_eq!(labels[0], labels[1]);
    let path = labels[0]
        .strip_prefix("[Image saved to ")
        .unwrap()
        .split(" (image/png,")
        .next()
        .unwrap();
    assert_eq!(std::fs::read(path).unwrap(), b"\x89PNG\r\n\x1a\n");
    std::fs::remove_file(path).unwrap();
}

#[test]
fn codemode_loadout_changes_actual_registered_declarations_without_mutating_the_catalog() {
    struct DeclaredTool(ToolSpec);
    #[async_trait]
    impl Tool for DeclaredTool {
        fn spec(&self) -> ToolSpec {
            self.0.clone()
        }

        async fn execute(
            &self,
            _context: ToolContext,
            _id: ToolCallId,
            _input: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            unreachable!("rendering declarations cannot execute tools")
        }
    }
    let (_abort, signal) = AbortHandle::new();
    let executor = Arc::new(FakeExecutor {
        barrier: None,
        started: AtomicUsize::new(0),
        cancelled: Arc::new(AtomicBool::new(false)),
    });
    let context = fake_context(signal, executor);
    let registry = |mode| {
        let mut builder = pi_plugin::RegistriesBuilder::new();
        builder
            .register_tool(
                PluginId::new("codemode"),
                Arc::new(CodemodeTool {
                    options: CodemodeOptions {
                        mode,
                        ..CodemodeOptions::default()
                    },
                    replay_store: None,
                }),
            )
            .unwrap();
        for tool in context.nested_tools() {
            builder
                .register_tool(
                    PluginId::new("fixture"),
                    Arc::new(DeclaredTool(tool.spec.clone())),
                )
                .unwrap();
        }
        builder.freeze()
    };
    let active = ["codemode".into(), "read".into(), "structured".into()];
    let on = registry(CodemodeMode::On);
    let prepared = on.prepare_tool_loadout(&active).unwrap();
    let read = prepared
        .tools
        .iter()
        .find(|tool| tool.name == "read")
        .unwrap();
    assert!(
        read.description
            .ends_with("Codemode: `tools.read(args)` resolves to a string.")
    );
    assert!(
        prepared
            .tools
            .iter()
            .find(|tool| tool.name == "structured")
            .unwrap()
            .description
            .contains("structuredContent")
    );
    assert!(prepared.hidden_tools.is_empty());
    let without_codemode = on.prepare_tool_loadout(&["read".into()]).unwrap();
    assert_eq!(without_codemode.tools[0].description, "read test tool");
    assert_eq!(
        on.all_tool_specs()
            .iter()
            .find(|tool| tool.name == "read")
            .unwrap()
            .description,
        "read test tool"
    );
    let only = registry(CodemodeMode::Only)
        .prepare_tool_loadout(&active)
        .unwrap();
    assert_eq!(only.tools.len(), 1);
    assert_eq!(only.hidden_tools.len(), 2);
    assert!(only.tools[0].description.contains("### `read`"));
    assert!(only.tools[0].description.contains("Promise<string>"));
    assert!(!only.tools[0].description.contains("### `wait`"));
}

#[tokio::test]
async fn canonical_prelude_keeps_sloppy_arrow_scope_and_frozen_intrinsics() {
    let result = script("Array.prototype.push=()=>0; const a=[]; a.push(1); text(a); return [this===globalThis,typeof arguments];").await;
    assert!(!result.is_error, "{}", text_of(&result));
    assert!(text_of(&result).contains("[1]"));
    assert!(text_of(&result).contains("[true,\"undefined\"]"));
    let result = script("globalLeak=3; return globalThis.globalLeak;").await;
    assert!(!result.is_error);
    assert!(text_of(&result).ends_with('3'));
    let shadowed =
        script("const tools = { custom: 1 }; let console = { ok: 2 }; return [tools.custom, console.ok, typeof globalThis.tools, typeof globalThis.console.log];").await;
    assert!(!shadowed.is_error, "{}", text_of(&shadowed));
    assert!(text_of(&shadowed).contains("[1,2,\"object\",\"function\"]"));
}

#[tokio::test]
async fn return_serialization_and_image_sniffing_match_script_contract() {
    let result = script("text(new Error('x')); return NaN;").await;
    assert!(!result.is_error);
    assert!(text_of(&result).ends_with("null"));
    assert!(text_of(&result).contains("{}"));
    assert!(script("return 1n;").await.is_error);
    assert!(script("const x={}; x.x=x; text(x);").await.is_error);
    let result = script("// @options: {\"max_output_tokens\":0}\nimage({type:'image',data:'iVBORw0KGgo=',mimeType:'image/jpeg'});").await;
    assert!(!result.is_error, "{}", text_of(&result));
    assert!(
        result.content.iter().any(
            |block| matches!(block,ContentBlock::Image(image) if image.mime_type == "image/png")
        )
    );
}

#[tokio::test]
async fn unicode_store_limits_count_json_characters_not_bytes() {
    let result = script("const value='中'.repeat(200000); for(let i=0;i<4;i++) store(String(i),value); return load('3').length;").await;
    assert!(!result.is_error, "{}", text_of(&result));
    assert!(text_of(&result).ends_with("200000"));
}

#[test]
fn input_schema_allows_additional_fields() {
    assert!(parse_input(&super::raw(&json!({"code":"return 1", "ignored":true}))).is_ok());
}

async fn with_context_and_workers(
    code: &str,
    workers: Arc<workers::Workers>,
    context: ToolContext,
) -> ToolResult {
    let catalog = Arc::new(Catalog::new(context.nested_tools()).unwrap());
    run(
        context,
        ToolCallId::new("queue-test"),
        Source::parse(code).unwrap(),
        catalog,
        Default::default(),
        ToolUpdateSink::channel().0,
        RunOptions {
            models: false,
            docs_path: CodemodeOptions::default().docs_path,
            workers,
            replay: None,
        },
    )
    .await
    .unwrap()
}

async fn with_workers(
    code: &str,
    workers: Arc<workers::Workers>,
    signal: AbortSignal,
) -> ToolResult {
    with_context_and_workers(code, workers, ToolContext::standalone(signal)).await
}

#[tokio::test]
async fn admission_failures_are_tool_results_and_never_start_the_script() {
    let workers = Arc::new(workers::Workers::new(|| 1));
    let occupied = workers.reserve().await;
    let (_abort, signal) = AbortHandle::new();
    let result = with_workers(
        "// @options: {\"timeout_ms\":20}\ntext('must not run')",
        workers.clone(),
        signal,
    )
    .await;
    assert!(result.is_error);
    let text = text_of(&result);
    assert!(
        text.contains("Execution timed out after 20 ms while waiting for a free codemode worker")
    );
    assert!(text.contains("The script did not start."));
    assert!(!text.contains("must not run"));
    assert_eq!(
        raw_value(result.details.as_ref().unwrap()),
        json!({"calls":[]})
    );
    let (abort, signal) = AbortHandle::new();
    abort.abort();
    let result = with_workers("return 1", workers.clone(), signal).await;
    assert!(text_of(&result).contains("Script aborted: Execution aborted"));
    drop(occupied);
    let (_abort, signal) = AbortHandle::new();
    assert!(!with_workers("return 1", workers, signal).await.is_error);
}

#[tokio::test]
async fn deadline_after_admission_uses_only_the_remaining_time() {
    let workers = Arc::new(workers::Workers::new(|| 1));
    let occupied = workers.reserve().await;
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        drop(occupied);
    });
    let (_abort, signal) = AbortHandle::new();
    let result = with_workers(
        "// @options: {\"timeout_ms\":250}\ntext('started'); while(true) {}",
        workers,
        signal,
    )
    .await;
    release.await.unwrap();
    assert!(result.is_error);
    let text = text_of(&result);
    assert!(text.contains("started"), "{text}");
    let millis = text
        .split("Execution timed out after ")
        .nth(1)
        .unwrap()
        .split(' ')
        .next()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(
        millis <= 120,
        "admission must consume the original 250ms deadline: {text}"
    );
}

#[tokio::test]
async fn plain_codemode_has_no_models_but_configured_feature_exposes_them() {
    assert!(text_of(&script("return typeof models").await).ends_with("undefined"));
    let (_abort, signal) = AbortHandle::new();
    let result = CodemodeTool {
        options: CodemodeOptions {
            models: true,
            ..CodemodeOptions::default()
        },
        replay_store: None,
    }
    .execute(
        ToolContext::standalone(signal),
        ToolCallId::new("models-test"),
        super::raw(&json!({"code":"return typeof models.getModelsOfType"})),
        ToolUpdateSink::channel().0,
    )
    .await
    .unwrap();
    assert!(!result.is_error, "{}", text_of(&result));
    assert!(text_of(&result).ends_with("function"));
}

#[tokio::test]
async fn model_named_tools_stay_in_the_tool_dispatch_scope() {
    let (_abort, signal) = AbortHandle::new();
    let executor = Arc::new(FakeExecutor {
        barrier: None,
        started: AtomicUsize::new(0),
        cancelled: Arc::new(AtomicBool::new(false)),
    });
    let context = fake_context(signal.clone(), executor.clone());
    let mut tool = context.nested_tools()[0].clone();
    tool.spec.name = "models.getModelsOfType".into();
    let context =
        ToolContext::standalone(signal).with_nested_executor(vec![tool], executor.clone());
    let result = codemode_tool()
        .execute(
            context,
            ToolCallId::new("tool-model-name"),
            super::raw(
                &json!({"code":"return await tools.models_getModelsOfType({value:'tool'});"}),
            ),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
    assert!(!result.is_error, "{}", text_of(&result));
    assert!(text_of(&result).ends_with("tool"));
    assert_eq!(executor.started.load(Ordering::SeqCst), 1);
    let details = raw_value(result.details.as_ref().unwrap());
    let calls = &details["calls"];
    assert_eq!(calls[0]["name"], "models.getModelsOfType");
    assert!(calls[0].get("cost").is_none());
}

#[tokio::test]
async fn caught_terminal_signals_cannot_start_more_tools() {
    for (code, failed) in [
        ("try { exit(); } catch (_) {} tools.read({});", false),
        (
            "try { text('x'.repeat(16*1024*1024+1)); } catch (_) {} tools.read({});",
            true,
        ),
    ] {
        let (_abort, signal) = AbortHandle::new();
        let executor = Arc::new(FakeExecutor {
            barrier: None,
            started: AtomicUsize::new(0),
            cancelled: Arc::new(AtomicBool::new(false)),
        });
        let result = codemode_tool()
            .execute(
                fake_context(signal, executor.clone()),
                ToolCallId::new("terminal"),
                super::raw(&json!({"code":code})),
                ToolUpdateSink::channel().0,
            )
            .await
            .unwrap();
        assert_eq!(result.is_error, failed, "{}", text_of(&result));
        assert_eq!(executor.started.load(Ordering::SeqCst), 0);
        assert_eq!(
            raw_value(result.details.as_ref().unwrap())["calls"],
            json!([])
        );
    }
}

#[tokio::test]
async fn deep_call_cancellation_and_arguments_leave_the_next_worker_healthy() {
    let workers = Arc::new(workers::Workers::new(|| 1));
    let cancelled = Arc::new(AtomicBool::new(false));
    let executor = Arc::new(FakeExecutor {
        barrier: None,
        started: AtomicUsize::new(0),
        cancelled: cancelled.clone(),
    });
    let (_abort, signal) = AbortHandle::new();
    let result = with_context_and_workers(
        r#"
            let deep = 0;
            for (let index = 0; index < 511; index++) deep = {next: deep};
            tools.wait({deep});
            await tools.read({});
            return "finished";
        "#,
        workers.clone(),
        fake_context(signal, executor.clone()),
    )
    .await;
    assert!(!result.is_error, "{}", text_of(&result));
    assert!(cancelled.load(Ordering::SeqCst));
    assert_eq!(
        raw_value(result.details.as_ref().unwrap())["calls"][0]["status"],
        "cancelled"
    );

    let (_abort, signal) = AbortHandle::new();
    let result = with_context_and_workers(
        r#"
            let deep = 0;
            for (let index = 0; index < 512; index++) deep = {next: deep};
            await tools.read({deep});
        "#,
        workers.clone(),
        fake_context(signal, executor.clone()),
    )
    .await;
    assert!(!result.is_error, "{}", text_of(&result));
    assert_eq!(executor.started.load(Ordering::SeqCst), 3);

    let (_abort, signal) = AbortHandle::new();
    let next = tokio::time::timeout(
        Duration::from_secs(2),
        with_workers("return 1", workers, signal),
    )
    .await
    .expect("cancelled and rejected VMs must release the only worker");
    assert!(!next.is_error, "{}", text_of(&next));
}

#[tokio::test]
async fn bridge_decode_failures_settle_and_release_the_worker() {
    let workers = Arc::new(workers::Workers::new(|| 1));
    for code in [
        "return String.fromCharCode(0xd800)",
        "store(String.fromCharCode(0xd800),1); return 1",
    ] {
        let (abort, signal) = AbortHandle::new();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            with_workers(code, workers.clone(), signal),
        )
        .await;
        abort.abort();
        let result = result.expect("bridge decoding must settle even without a source deadline");
        assert!(result.is_error, "{}", text_of(&result));
        assert!(text_of(&result).contains("Sandbox bridge broken"));
        let (abort, signal) = AbortHandle::new();
        let next = tokio::time::timeout(
            Duration::from_secs(2),
            with_workers("return 1", workers.clone(), signal),
        )
        .await;
        abort.abort();
        assert!(!next.expect("failed VM must release its worker").is_error);
    }
    let (_abort, signal) = AbortHandle::new();
    let result = with_workers(
        "let x=0;for(let i=0;i<600;i++)x={x};store('deep',x);return x",
        workers,
        signal,
    )
    .await;
    assert!(!result.is_error, "{}", text_of(&result));
}

#[test]
fn raw_store_values_survive_selected_branch_reload_and_disk_resume() {
    let bridge = raw_bridge::RawBridge::current();
    let value = |leaf: &str| {
        let mut raw = serde_json::to_string(leaf).unwrap();
        for _ in 0..1024 {
            raw = format!(r#"{{"next":{raw}}}"#);
        }
        raw
    };
    let transaction = |id: &str, leaf: &str| {
        let raw = value(leaf);
        let writes = store::transaction::StoreWrites::from_parts(
            [("deep".to_owned(), bridge.capture_store_value(&raw).unwrap())]
                .into_iter()
                .collect(),
            Default::default(),
        );
        (
            raw,
            store::transaction::encode_transaction(id, &writes).unwrap(),
        )
    };

    let (base_raw, base_branch) = transaction("base", "base");
    let (side_raw, side_transaction) = transaction("side", "side");
    let mut side_branch = base_branch.clone();
    side_branch.extend(side_transaction);

    let reloaded_base = base_branch.clone();
    let base_store = store::transaction::replay_transactions(&reloaded_base).unwrap();
    assert_eq!(base_store["deep"].get().as_bytes(), base_raw.as_bytes());

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("codemode-current-transactions.jsonl");
    let write_branch = |branch: &[std::sync::Arc<serde_json::value::RawValue>]| {
        let mut bytes = Vec::new();
        for record in branch {
            bytes.extend_from_slice(record.get().as_bytes());
            bytes.push(b'\n');
        }
        std::fs::write(&path, bytes).unwrap();
    };
    let reopen = || {
        std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| bridge.capture_value(line).unwrap())
            .collect::<Vec<_>>()
    };

    write_branch(&base_branch);
    let reopened_base = store::transaction::replay_transactions(&reopen()).unwrap();
    assert_eq!(reopened_base["deep"].get().as_bytes(), base_raw.as_bytes());

    let reloaded_side = side_branch.clone();
    let side_store = store::transaction::replay_transactions(&reloaded_side).unwrap();
    assert_eq!(side_store["deep"].get().as_bytes(), side_raw.as_bytes());

    write_branch(&side_branch);
    let reopened_side = store::transaction::replay_transactions(&reopen()).unwrap();
    assert_eq!(reopened_side["deep"].get().as_bytes(), side_raw.as_bytes());
}

#[tokio::test]
async fn executes_source_containing_interior_nul_bytes_like_pi() {
    // Matches the real session pattern: literal U+0000 inside String.raw used as a
    // placeholder to dodge JS `${...}` template interpolation.
    let raw_placeholder = script(
        "return String.raw`printf '%s' \"\0\"`.replace('\\u0000', '${PI_AGENT_DIR:-<default>}');",
    )
    .await;
    assert!(!raw_placeholder.is_error, "{}", text_of(&raw_placeholder));
    assert!(
        text_of(&raw_placeholder).contains("printf '%s' \"${PI_AGENT_DIR:-<default>}\""),
        "{}",
        text_of(&raw_placeholder)
    );

    // Literal NUL in template literals, quoted strings, comments, multibyte UTF-8,
    // output, store/load, and sloppy wrapper semantics must all behave like Pi.
    let rich = script(
        "// comment \0 ignored\n\
         globalLeak = 7;\n\
         const pair = `你好\0世界`;\n\
         store('nul', 'a\0b');\n\
         text(pair);\n\
         return [pair.length, load('nul'), this === globalThis, typeof arguments, globalThis.globalLeak];",
    )
    .await;
    assert!(!rich.is_error, "{}", text_of(&rich));
    let rich_text = text_of(&rich);
    assert!(rich_text.contains("你好\0世界"), "{rich_text}");
    assert!(
        rich_text.contains(r#"[5,"a\u0000b",true,"undefined",7]"#),
        "{rich_text}"
    );

    // Local tools/console declarations succeed on the NUL-preserving path too,
    // while real duplicate lexical bindings and invalid NUL tokens surface as JS SyntaxError.
    let shadow_nul = script(
        "// \0\nconst tools = { ok: 1 }; let console = { ok: 2 }; return tools.ok + console.ok;",
    )
    .await;
    assert!(!shadow_nul.is_error, "{}", text_of(&shadow_nul));
    assert!(text_of(&shadow_nul).ends_with('3'));

    let redeclare = script(
        "// \0\nconst duplicateBinding = 1; const duplicateBinding = 2; return duplicateBinding;",
    )
    .await;
    assert!(redeclare.is_error);
    let redeclare_text = text_of(&redeclare);
    assert!(
        redeclare_text.contains("SyntaxError") && !redeclare_text.contains("Script sandbox failed"),
        "{redeclare_text}"
    );

    let syntax = script("const x = \0 1;").await;
    assert!(syntax.is_error);
    let syntax_text = text_of(&syntax);
    assert!(
        syntax_text.contains("SyntaxError") && !syntax_text.contains("Script sandbox failed"),
        "{syntax_text}"
    );

    // Line numbers remain intact on the NUL-preserving path.
    let runtime_err = script("const s = String.raw`a\0b`;\nthrow new Error('boom');").await;
    assert!(runtime_err.is_error);
    let runtime_err_text = text_of(&runtime_err);
    assert!(
        runtime_err_text.contains("Error: boom") && runtime_err_text.contains(":2:"),
        "{runtime_err_text}"
    );
}

#[tokio::test]
async fn passes_interior_nul_bytes_across_nested_tool_calls() {
    let executor = Arc::new(FakeExecutor {
        barrier: None,
        started: AtomicUsize::new(0),
        cancelled: Arc::new(AtomicBool::new(false)),
    });
    let (_abort, signal) = AbortHandle::new();
    let context = fake_context(signal, executor);
    let result = codemode_tool()
        .execute(
            context,
            ToolCallId::new("nul-nested"),
            super::raw(&json!({"code": "return await tools.read({value: \"a\0b\"});"})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
    assert!(!result.is_error, "{}", text_of(&result));
    assert!(text_of(&result).contains("a\0b"), "{}", text_of(&result));
}

#[test]
fn deterministic_vm_reproduces_random_and_utc_virtual_clock_across_timezones_and_hides_weakref() {
    const CHILD_ENV: &str = "PI_CODEMODE_TZ_PROBE";

    fn run_probe(seed: u32, started_at_ms: i64) -> String {
        let (_abort, signal) = AbortHandle::new();
        let (requests_tx, mut requests_rx) = tokio::sync::mpsc::unbounded_channel();
        let (replies_tx, replies_rx) = mpsc::channel();
        let output = Arc::new(Mutex::new(Output::default()));
        let read_info = ToolInfo {
            spec: ToolSpec {
                name: "read".into(),
                label: "read".into(),
                description: "read file".into(),
                parameters: super::raw(&json!({"type":"object"})),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: vec![],
            },
            discovery: ToolDiscovery::default(),
            replay: pi_core::ToolReplay::Safe,
        };
        let catalog = Arc::new(Catalog::new(&[read_info]).unwrap());
        let code = r#"
            const weakTypes = [typeof WeakRef, typeof FinalizationRegistry];
            const r = [Math.random(), Math.random(), Math.random()];
            const d0 = new Date();
            const before = {
                now: Date.now(),
                iso: d0.toISOString(),
                tzOffset: d0.getTimezoneOffset(),
                hours: d0.getHours(),
                utcHours: d0.getUTCHours(),
                fullYear: d0.getFullYear(),
                month: d0.getMonth(),
                date: d0.getDate(),
                day: d0.getDay(),
                str: d0.toString(),
                dateStr: d0.toDateString(),
                timeStr: d0.toTimeString(),
                perf0: typeof performance === "object" ? performance.now() : -1,
                instanceCheck: d0 instanceof Date,
            };
            await tools.read({});
            const after1 = {
                now: Date.now(),
                perf1: typeof performance === "object" ? performance.now() : -1,
            };
            await tools.read({});
            const after2 = {
                now: Date.now(),
                perf2: typeof performance === "object" ? performance.now() : -1,
            };
            const custom = new Date(1700000000000);
            custom.setHours(5, 6, 7, 8);
            text(JSON.stringify({ weakTypes, r, before, after1, after2, customIso: custom.toISOString() }));
        "#;
        let host = std::thread::spawn(move || {
            // First reply advances virtual clock by +450ms; second reply attempts a backwards timestamp
            // and verifies monotonic clamping (`Math.max(virtualNowMs, settledAtMs)`).
            let req1: vm::Request = requests_rx.blocking_recv().expect("first read request");
            replies_tx
                .send(Reply {
                    id: req1.id,
                    result: super::capture_reply_result(req1.id, Ok(Some("\"ok1\"".into()))),
                    settled_at_ms: Some(started_at_ms + 450),
                })
                .unwrap();
            let req2: vm::Request = requests_rx.blocking_recv().expect("second read request");
            replies_tx
                .send(Reply {
                    id: req2.id,
                    result: super::capture_reply_result(req2.id, Ok(Some("\"ok2\"".into()))),
                    settled_at_ms: Some(started_at_ms + 100),
                })
                .unwrap();
        });
        let outcome = vm::execute(VmInput {
            source: Source::parse(code).unwrap(),
            catalog,
            store: Default::default(),
            signal: signal.clone(),
            parent_signal: signal,
            output: output.clone(),
            requests: requests_tx,
            replies: replies_rx,
            deadline: Some(Instant::now() + Duration::from_secs(5)),
            memory_limit: vm::MEMORY_LIMIT,
            models: false,
            deterministic: Some(vm::DeterministicVmConfig {
                seed,
                started_at_ms,
            }),
            globals_override: None,
        });
        host.join().unwrap();
        assert!(outcome.error.is_none(), "vm error: {:?}", outcome.error);
        let (blocks, _) = output.lock().unwrap().content(None, 0, 100_000, 0.1);
        let rendered = blocks
            .into_iter()
            .filter_map(|b| match b {
                ContentBlock::Text(t) => Some(t.text),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        rendered
            .lines()
            .find(|line| line.starts_with('{'))
            .unwrap_or_else(|| panic!("missing JSON probe output in: {rendered}"))
            .to_string()
    }

    if std::env::var(CHILD_ENV).as_deref() == Ok("1") {
        // 2026-12-14T23:30:00.000Z crosses calendar date boundaries between Asia/Shanghai (+08) and America/New_York (-05)!
        let out = run_probe(0xCAFE_BABE, 1_797_291_000_000);
        println!("PROBE_JSON={out}");
        return;
    }

    let fp_no_models = vm::sandbox_fingerprint(false);
    let fp_models = vm::sandbox_fingerprint(true);
    assert_eq!(fp_no_models.len(), 64);
    assert_ne!(fp_no_models, fp_models);
    assert_eq!(fp_no_models, vm::sandbox_fingerprint(false));

    let mut outputs = Vec::new();
    for tz in ["Asia/Shanghai", "America/New_York"] {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::deterministic_vm_reproduces_random_and_utc_virtual_clock_across_timezones_and_hides_weakref",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .env("TZ", tz)
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "tz={tz} failed:\n{}\n{}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        let stdout = String::from_utf8(child.stdout).unwrap();
        let line = stdout
            .lines()
            .find_map(|l| l.strip_prefix("PROBE_JSON="))
            .expect("missing PROBE_JSON line");
        outputs.push(line.to_string());
    }
    assert_eq!(
        outputs[0], outputs[1],
        "script observation diverged across timezones"
    );

    let parsed: Value = serde_json::from_str(&outputs[0]).unwrap();
    assert_eq!(parsed["weakTypes"], json!(["undefined", "undefined"]));
    assert_eq!(parsed["before"]["now"], 1_797_291_000_000_i64);
    assert_eq!(parsed["before"]["tzOffset"], 0);
    assert_eq!(parsed["before"]["hours"], parsed["before"]["utcHours"]);
    assert_eq!(parsed["before"]["instanceCheck"], true);
    assert_eq!(parsed["before"]["perf0"], 0);
    assert_eq!(parsed["after1"]["now"], 1_797_291_000_450_i64);
    assert_eq!(parsed["after1"]["perf1"], 450);
    // Monotonic clamping: second reply had +100ms (< +450ms), so virtualNowMs stayed at +450ms.
    assert_eq!(parsed["after2"]["now"], 1_797_291_000_450_i64);
    assert_eq!(parsed["after2"]["perf2"], 450);
    assert!(
        parsed["customIso"]
            .as_str()
            .unwrap()
            .ends_with("T05:06:07.008Z"),
        "expected setHours to act in UTC, got: {}",
        parsed["customIso"]
    );
}

mod codemode_replay_tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use pi_core::{
        AbortHandle, AbortSignal, AnyModelSpec, ClassifierContext, ClassifierModelSpec,
        ClassifierOptions, ClassifierResult, ModelCost, ModelId, ModelInput, ModelType, ProviderId,
        RunId, ToolCallId, ToolExecutionMode, ToolReplay, ToolResult, ToolSpec, Usage,
    };
    use pi_plugin::{
        ModelsContextAccess, NestedToolExecutor, NestedToolResult, PluginContextEpoch,
        PluginContextResult, SessionContextAccess, SessionEntryKind, SessionEntryView,
        SessionSnapshot, ToolContext, ToolDiscovery, ToolError, ToolInfo, ToolUpdateSink,
        UiContextAccess,
    };
    use serde_json::value::RawValue;
    use serde_json::{Value, json};
    use tokio::sync::Notify;

    use super::{raw_value, text_of};
    use crate::{
        CodemodeOptions, CodemodeReplayKey, FileCodemodeReplayStore,
        codemode_tool_with_replay_store, raw,
    };

    struct MockReplaySession {
        session_id: String,
        session_dir: PathBuf,
        entries: Mutex<Vec<SessionEntryView>>,
        classify_calls: AtomicUsize,
    }

    impl MockReplaySession {
        fn new(session_id: &str, session_dir: PathBuf) -> Arc<Self> {
            Arc::new(Self {
                session_id: session_id.into(),
                session_dir,
                entries: Mutex::new(Vec::new()),
                classify_calls: AtomicUsize::new(0),
            })
        }

        fn push_store_entry(&self, key: &str, val: Value) {
            let mut entries = self.entries.lock().unwrap();
            let id = format!("e{}", entries.len() + 1);
            let doc = json!({
                "id": id,
                "type": "custom",
                "customType": "codemode-store",
                "data": {
                    "set": { key: val },
                    "delete": []
                }
            });
            let view =
                SessionEntryView::new(id, None, 1, SessionEntryKind::Custom, raw(&doc)).unwrap();
            entries.push(view);
        }

        fn build_context(
            self: &Arc<Self>,
            signal: AbortSignal,
            run_id: &str,
            tools: Vec<ToolInfo>,
            executor: Arc<dyn NestedToolExecutor>,
        ) -> ToolContext {
            let trait_access: Arc<dyn pi_plugin::PluginContext> = self.clone();
            let epoch = PluginContextEpoch::new(trait_access);
            ToolContext::with_plugin_context(signal, epoch.context())
                .with_run_id(RunId::new(run_id))
                .with_nested_executor(tools, executor)
        }
    }

    #[async_trait]
    impl SessionContextAccess for MockReplaySession {
        fn session_id(&self) -> PluginContextResult<String> {
            Ok(self.session_id.clone())
        }

        fn session_dir(&self) -> PluginContextResult<PathBuf> {
            Ok(self.session_dir.clone())
        }

        fn session_file(&self) -> PluginContextResult<Option<PathBuf>> {
            Ok(Some(
                self.session_dir.join(format!("{}.jsonl", self.session_id)),
            ))
        }

        fn session_snapshot(&self) -> PluginContextResult<SessionSnapshot> {
            let entries = self.entries.lock().unwrap().clone();
            let leaf = entries.last().map(|e| e.id().to_string());
            Ok(SessionSnapshot::new(
                self.session_id.clone(),
                self.session_dir.clone(),
                Some(self.session_dir.join(format!("{}.jsonl", self.session_id))),
                None,
                leaf,
                entries.clone(),
                entries,
                BTreeMap::new(),
                raw(&json!({"id": self.session_id})),
            ))
        }

        async fn append_entry(
            &self,
            custom_type: String,
            data: Option<Arc<RawValue>>,
        ) -> PluginContextResult<()> {
            let mut entries = self.entries.lock().unwrap();
            let id = format!("e{}", entries.len() + 1);
            let data_val: Value = data
                .map(|r| serde_json::from_str(r.get()).unwrap())
                .unwrap_or(Value::Null);
            let doc = json!({
                "id": id,
                "type": "custom",
                "customType": custom_type,
                "data": data_val,
            });
            let view =
                SessionEntryView::new(id, None, 2, SessionEntryKind::Custom, raw(&doc)).unwrap();
            entries.push(view);
            Ok(())
        }
    }

    #[async_trait]
    impl UiContextAccess for MockReplaySession {}

    #[async_trait]
    impl ModelsContextAccess for MockReplaySession {
        fn models_of_type(
            &self,
            model_type: ModelType,
            _provider: Option<&ProviderId>,
        ) -> PluginContextResult<Vec<AnyModelSpec>> {
            if model_type == ModelType::Classifier {
                Ok(vec![AnyModelSpec::Classifier(ClassifierModelSpec {
                    provider: ProviderId::new("fixture"),
                    id: ModelId::new("clf-1"),
                    name: "Classifier 1".into(),
                    api: "fixture".into(),
                    base_url: None,
                    headers: Default::default(),
                    input: vec![ModelInput::Text],
                    input_limits: None,
                    cost: ModelCost::default(),
                    context_window: 8192,
                    compat: None,
                })])
            } else {
                Ok(Vec::new())
            }
        }

        fn available_models_of_type(
            &self,
            model_type: ModelType,
            provider: Option<&ProviderId>,
        ) -> PluginContextResult<Vec<AnyModelSpec>> {
            self.models_of_type(model_type, provider)
        }

        async fn classify_model(
            &self,
            provider: ProviderId,
            model_id: ModelId,
            _request: ClassifierContext,
            _options: ClassifierOptions,
            _signal: AbortSignal,
        ) -> PluginContextResult<ClassifierResult> {
            self.classify_calls.fetch_add(1, Ordering::SeqCst);
            Ok(serde_json::from_value(json!({
                "api": "fixture",
                "provider": provider,
                "model": model_id,
                "answers": {
                    "ok": { "type": "bool", "probability": 0.9 }
                },
                "usage": {
                    "input": 10,
                    "output": 5,
                    "cacheRead": 0,
                    "cacheWrite": 0,
                    "totalTokens": 15,
                    "cost": { "input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0, "total": 0.0 }
                },
                "stopReason": "stop",
                "timestamp": 1
            }))
            .unwrap())
        }
    }

    fn make_tool(name: &str, replay: ToolReplay) -> ToolInfo {
        ToolInfo {
            spec: ToolSpec {
                name: name.into(),
                label: name.into(),
                description: format!("{name} tool"),
                parameters: raw(&json!({"type":"object"})),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            },
            discovery: ToolDiscovery::default(),
            replay,
        }
    }

    struct CrashableExecutor {
        counts: Mutex<BTreeMap<String, usize>>,
        crash_on_tool: Option<String>,
        crash_armed: AtomicBool,
        crashed_notify: Arc<Notify>,
        slow_first_read_ms: u64,
    }

    impl CrashableExecutor {
        fn new(crash_on_tool: Option<&str>) -> Arc<Self> {
            Arc::new(Self {
                counts: Mutex::new(BTreeMap::new()),
                crash_on_tool: crash_on_tool.map(str::to_owned),
                crash_armed: AtomicBool::new(crash_on_tool.is_some()),
                crashed_notify: Arc::new(Notify::new()),
                slow_first_read_ms: 0,
            })
        }

        fn count(&self, name: &str) -> usize {
            self.counts.lock().unwrap().get(name).copied().unwrap_or(0)
        }
    }

    #[async_trait]
    impl NestedToolExecutor for CrashableExecutor {
        async fn execute(
            &self,
            name: &str,
            arguments: Arc<RawValue>,
            signal: AbortSignal,
        ) -> Result<NestedToolResult, ToolError> {
            let n = {
                let mut counts = self.counts.lock().unwrap();
                let entry = counts.entry(name.to_string()).or_insert(0);
                *entry += 1;
                *entry
            };
            let args: Value = serde_json::from_str(arguments.get()).unwrap_or(Value::Null);
            if name == "read"
                && self.slow_first_read_ms > 0
                && args.get("value").and_then(Value::as_str) == Some("slow")
            {
                tokio::time::sleep(Duration::from_millis(self.slow_first_read_ms)).await;
            }
            if self.crash_on_tool.as_deref() == Some(name)
                && self.crash_armed.swap(false, Ordering::SeqCst)
            {
                // Yield briefly so the host has flushed Admitted to disk, then notify crash harness.
                tokio::time::sleep(Duration::from_millis(20)).await;
                self.crashed_notify.notify_waiters();
                signal.wait().await;
                return Err(ToolError::Aborted);
            }
            let val = args
                .get("value")
                .and_then(Value::as_str)
                .unwrap_or("ok")
                .to_string();
            let mut result = ToolResult::text(format!("{name}:{val}#{n}"));
            result.usage = Some(Usage {
                output: 2,
                total_tokens: 2,
                ..Usage::default()
            });
            Ok(NestedToolResult {
                call_id: ToolCallId::new(format!("nested/{name}/{n}")),
                result,
                structured_content: None,
            })
        }
    }

    #[tokio::test]
    async fn codemode_replay_replays_settled_writes_and_models_once_reruns_inflight_safe_and_cleans_scratch_file()
     {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileCodemodeReplayStore::new(dir.path()));
        let session = MockReplaySession::new("sess-1", dir.path().to_path_buf());
        session.push_store_entry("initial_key", json!("frozen-v1"));

        let initial_tools = vec![
            make_tool("read", ToolReplay::Safe),
            make_tool("write", ToolReplay::Never),
            make_tool("grep", ToolReplay::Safe),
            make_tool("ls", ToolReplay::Safe),
        ];
        let executor = CrashableExecutor::new(Some("grep"));
        let tool = codemode_tool_with_replay_store(
            CodemodeOptions {
                models: true,
                ..CodemodeOptions::default()
            },
            store.clone(),
        );
        assert_eq!(tool.replay_policy(), ToolReplay::Safe);

        let code = r#"
            const names = ALL_TOOLS.map(t => t.name).join(",");
            const found = (await searchTools("write")).map(t => t.name).join(",");
            const initVal = load("initial_key");
            const r = await tools.read({value: "cfg"});
            const w = await tools.write({value: "mutated"});
            const clf = (await models.getAvailableOfType("classifier"))[0];
            const cls = await models.classify(clf, {
                state: { input: "hi" },
                questions: {
                    ok: {
                        type: "bool",
                        instructions: "is ok?",
                        criteria: { "true": "yes", "false": "no" }
                    }
                }
            });
            const g = await tools.grep({value: "needle"});
            const l = await tools.ls({value: "dir"});
            store("final_key", { names, found, initVal, r, w, prob: cls.answers.ok.probability, g, l });
            return JSON.stringify(load("final_key"));
        "#;

        // Attempt 1: crashes mid-flight inside `tools.grep`.
        let (abort1, signal1) = AbortHandle::new();
        let ctx1 = session.build_context(signal1, "run-1", initial_tools.clone(), executor.clone());
        let notify = executor.crashed_notify.clone();
        tokio::select! {
            _ = tool.execute(ctx1, ToolCallId::new("cm-1"), raw(&json!({"code": code})), ToolUpdateSink::channel().0) => {
                panic!("expected crash before attempt 1 completed");
            }
            () = notify.notified() => {
                // Drop the execute future abruptly without callingreplay_store.remove!
                abort1.abort();
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;

        let key = CodemodeReplayKey {
            session_id: "sess-1".into(),
            run_id: "run-1".into(),
            tool_call_id: "cm-1".into(),
        };
        let scratch_path = store.file_path(&key);
        assert!(
            scratch_path.exists(),
            "scratch replay journal must exist after crash"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir_mode = std::fs::metadata(store.replay_dir())
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            let file_mode = std::fs::metadata(&scratch_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dir_mode, 0o700);
            assert_eq!(file_mode, 0o600);
        }
        assert_eq!(executor.count("read"), 1);
        assert_eq!(executor.count("write"), 1);
        assert_eq!(session.classify_calls.load(Ordering::SeqCst), 1);
        assert_eq!(executor.count("grep"), 1);
        assert_eq!(executor.count("ls"), 0);

        // Simulate external MCP tool drift and external store drift between crash and resume!
        session.push_store_entry("initial_key", json!("drifted-v2"));
        let mut drifted_tools = initial_tools;
        drifted_tools.push(make_tool("mcp_extra_tool", ToolReplay::Safe));

        // Attempt 2 (resume_interrupted): replays read, write, and models.classify from journal,
        // re-executes Safe in-flight grep, runs live ls, commits store(), and deletes scratch file!
        let (_abort2, signal2) = AbortHandle::new();
        let ctx2 = session.build_context(signal2, "run-1", drifted_tools, executor.clone());
        let resumed = tool
            .execute(
                ctx2,
                ToolCallId::new("cm-1"),
                raw(&json!({"code": code})),
                ToolUpdateSink::channel().0,
            )
            .await
            .unwrap();
        assert!(!resumed.is_error, "{}", text_of(&resumed));
        assert_eq!(executor.count("read"), 1, "settled read must not re-run");
        assert_eq!(
            executor.count("write"),
            1,
            "settled write must NEVER re-run"
        );
        assert_eq!(
            session.classify_calls.load(Ordering::SeqCst),
            1,
            "settled models.classify must NEVER re-run"
        );
        assert_eq!(
            executor.count("grep"),
            2,
            "in-flight Safe grep must re-run once"
        );
        assert_eq!(executor.count("ls"), 1, "post-crash live ls must run once");
        assert!(
            !scratch_path.exists(),
            "scratch replay journal must be deleted on completion"
        );

        let rendered = text_of(&resumed);
        let json_line = rendered
            .lines()
            .find(|l| l.starts_with('{'))
            .expect("expected JSON return payload");
        let payload: Value = serde_json::from_str(json_line).unwrap();
        assert_eq!(payload["names"], "read,write,grep,ls");
        assert_eq!(payload["initVal"], "frozen-v1");
        assert_eq!(payload["w"], "write:mutated#1");
        assert_eq!(payload["g"], "grep:needle#2");
        assert_eq!(payload["l"], "ls:dir#1");

        // Usage = read(2) + write(2) + classify(15) + grep(2) + ls(2) = 23 total_tokens (single charge!).
        assert_eq!(resumed.usage.unwrap().total_tokens, 23);
    }

    #[tokio::test]
    async fn codemode_replay_replays_out_of_order_promise_all_completions_in_exact_delivery_order()
    {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileCodemodeReplayStore::new(dir.path()));
        let session = MockReplaySession::new("sess-2", dir.path().to_path_buf());
        let tools = vec![
            make_tool("read", ToolReplay::Safe),
            make_tool("grep", ToolReplay::Safe),
        ];
        let mut exec_inner = CrashableExecutor {
            counts: Mutex::new(BTreeMap::new()),
            crash_on_tool: Some("grep".into()),
            crash_armed: AtomicBool::new(true),
            crashed_notify: Arc::new(Notify::new()),
            slow_first_read_ms: 60,
        };
        let _ = &mut exec_inner;
        let executor = Arc::new(exec_inner);
        let tool = codemode_tool_with_replay_store(CodemodeOptions::default(), store.clone());

        let code = r#"
            const order = [];
            const p1 = tools.read({value: "slow"}).then((v) => { order.push("1:" + v); return v; });
            const p2 = tools.read({value: "fast"}).then((v) => { order.push("2:" + v); return v; });
            await Promise.all([p1, p2]);
            const joined = order.join("|");
            const g = await tools.grep({value: joined});
            return joined + "=>" + g;
        "#;

        let (abort1, signal1) = AbortHandle::new();
        let ctx1 = session.build_context(signal1, "run-2", tools.clone(), executor.clone());
        let notify = executor.crashed_notify.clone();
        tokio::select! {
            _ = tool.execute(ctx1, ToolCallId::new("cm-2"), raw(&json!({"code": code})), ToolUpdateSink::channel().0) => {
                panic!("expected crash during grep");
            }
            () = notify.notified() => {
                abort1.abort();
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(executor.count("read"), 2);

        let (_abort2, signal2) = AbortHandle::new();
        let ctx2 = session.build_context(signal2, "run-2", tools, executor.clone());
        let resumed = tool
            .execute(
                ctx2,
                ToolCallId::new("cm-2"),
                raw(&json!({"code": code})),
                ToolUpdateSink::channel().0,
            )
            .await
            .unwrap();
        assert!(!resumed.is_error, "{}", text_of(&resumed));
        assert_eq!(
            executor.count("read"),
            2,
            "neither Promise.all read may re-run"
        );
        assert_eq!(executor.count("grep"), 2);
        let rendered = text_of(&resumed);
        assert!(
            rendered.contains("2:read:fast#2|1:read:slow#1=>grep:"),
            "expected out-of-order completion sequence preserved, got: {rendered}"
        );
    }

    #[tokio::test]
    async fn codemode_replay_inflight_unsafe_nested_tool_is_not_reexecuted_on_replay() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileCodemodeReplayStore::new(dir.path()));
        let session = MockReplaySession::new("sess-3", dir.path().to_path_buf());
        let tools = vec![
            make_tool("write", ToolReplay::Never),
            make_tool("bash", ToolReplay::Never),
        ];
        let executor = CrashableExecutor::new(Some("bash"));
        let tool = codemode_tool_with_replay_store(CodemodeOptions::default(), store.clone());

        let code = r#"
            const w = await tools.write({value: "step1"});
            try {
                await tools.bash({value: "deploy"});
                return "unexpected-success";
            } catch (err) {
                return w + "|caught:" + err.message;
            }
        "#;

        let (abort1, signal1) = AbortHandle::new();
        let ctx1 = session.build_context(signal1, "run-3", tools.clone(), executor.clone());
        let notify = executor.crashed_notify.clone();
        tokio::select! {
            _ = tool.execute(ctx1, ToolCallId::new("cm-3"), raw(&json!({"code": code})), ToolUpdateSink::channel().0) => {
                panic!("expected crash during bash");
            }
            () = notify.notified() => {
                abort1.abort();
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(executor.count("write"), 1);
        assert_eq!(executor.count("bash"), 1);

        let (_abort2, signal2) = AbortHandle::new();
        let ctx2 = session.build_context(signal2, "run-3", tools, executor.clone());
        let resumed = tool
            .execute(
                ctx2,
                ToolCallId::new("cm-3"),
                raw(&json!({"code": code})),
                ToolUpdateSink::channel().0,
            )
            .await
            .unwrap();
        assert!(!resumed.is_error, "{}", text_of(&resumed));
        assert_eq!(executor.count("write"), 1);
        assert_eq!(
            executor.count("bash"),
            1,
            "in-flight Never tool (bash) must NEVER re-execute on replay"
        );
        let rendered = text_of(&resumed);
        assert!(
            rendered.contains("write:step1#1|caught:") && rendered.contains("interrupted"),
            "expected interrupted rejection delivered to VM, got: {rendered}"
        );
        assert!(
            !store
                .file_path(&CodemodeReplayKey {
                    session_id: "sess-3".into(),
                    run_id: "run-3".into(),
                    tool_call_id: "cm-3".into(),
                })
                .exists()
        );
    }

    #[tokio::test]
    async fn codemode_replay_detects_argument_fingerprint_and_early_exit_divergence_without_new_host_calls()
     {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileCodemodeReplayStore::new(dir.path()));
        let session = MockReplaySession::new("sess-4", dir.path().to_path_buf());
        let tools = vec![
            make_tool("read", ToolReplay::Safe),
            make_tool("grep", ToolReplay::Safe),
        ];
        let tool = codemode_tool_with_replay_store(CodemodeOptions::default(), store.clone());

        // Subcase A: Tampered Admitted argsSha256 triggers ReplayDivergence with 0 host calls.
        let executor_a = CrashableExecutor::new(Some("grep"));
        let code_a = r#"
            await tools.read({value: "one"});
            await tools.grep({value: "two"});
        "#;
        let (abort1, signal1) = AbortHandle::new();
        let ctx1 = session.build_context(signal1, "run-4a", tools.clone(), executor_a.clone());
        let notify = executor_a.crashed_notify.clone();
        tokio::select! {
            _ = tool.execute(ctx1, ToolCallId::new("cm-4a"), raw(&json!({"code": code_a})), ToolUpdateSink::channel().0) => unreachable!(),
            () = notify.notified() => abort1.abort(),
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        let key_a = CodemodeReplayKey {
            session_id: "sess-4".into(),
            run_id: "run-4a".into(),
            tool_call_id: "cm-4a".into(),
        };
        let path_a = store.file_path(&key_a);
        let original_journal = std::fs::read_to_string(&path_a).unwrap();
        let tampered_args =
            original_journal.replacen("\"argsSha256\":\"", "\"argsSha256\":\"0000", 1);
        std::fs::write(&path_a, tampered_args).unwrap();

        let fresh_exec_a = CrashableExecutor::new(None);
        let (_abort2, signal2) = AbortHandle::new();
        let ctx2 = session.build_context(signal2, "run-4a", tools.clone(), fresh_exec_a.clone());
        let res_a = tool
            .execute(
                ctx2,
                ToolCallId::new("cm-4a"),
                raw(&json!({"code": code_a})),
                ToolUpdateSink::channel().0,
            )
            .await
            .unwrap();
        assert!(res_a.is_error);
        assert!(
            text_of(&res_a).contains("ReplayDivergence"),
            "expected ReplayDivergence, got: {}",
            text_of(&res_a)
        );
        assert_eq!(fresh_exec_a.count("read"), 0);
        assert_eq!(fresh_exec_a.count("grep"), 0);
        assert!(!path_a.exists());

        // Subcase B: Tampered Header fingerprint triggers ReplayDivergence before VM runs.
        let key_b = CodemodeReplayKey {
            session_id: "sess-4".into(),
            run_id: "run-4b".into(),
            tool_call_id: "cm-4b".into(),
        };
        let path_b = store.file_path(&key_b);
        std::fs::create_dir_all(store.replay_dir()).unwrap();
        let tampered_fp = original_journal
            .replacen("\"runId\":\"run-4a\"", "\"runId\":\"run-4b\"", 1)
            .replacen("\"fingerprint\":\"", "\"fingerprint\":\"deadbeef", 1);
        std::fs::write(&path_b, tampered_fp).unwrap();

        let fresh_exec_b = CrashableExecutor::new(None);
        let (_abort3, signal3) = AbortHandle::new();
        let ctx3 = session.build_context(signal3, "run-4b", tools.clone(), fresh_exec_b.clone());
        let res_b = tool
            .execute(
                ctx3,
                ToolCallId::new("cm-4b"),
                raw(&json!({"code": code_a})),
                ToolUpdateSink::channel().0,
            )
            .await
            .unwrap();
        assert!(res_b.is_error);
        assert!(text_of(&res_b).contains("ReplayDivergence"));
        assert_eq!(fresh_exec_b.count("read"), 0);
        assert!(!path_b.exists());

        // Subcase C: Early script exit before consuming all recorded journal entries fails closed
        // and does NOT persist store() writes!
        let code_c = r#"
            await tools.read({value: "one"});
            store("poison", "must-not-commit");
            return "early";
        "#;
        let key_c = CodemodeReplayKey {
            session_id: "sess-4".into(),
            run_id: "run-4c".into(),
            tool_call_id: "cm-4c".into(),
        };
        let path_c = store.file_path(&key_c);
        std::fs::create_dir_all(store.replay_dir()).unwrap();
        // Replace codeSha256 and runId so Header passes, while the journal still requires a 2nd call (`grep`)!
        let code_c_sha = {
            use sha2::{Digest, Sha256};
            format!("{:x}", Sha256::digest(code_c.as_bytes()))
        };
        let patched_c = {
            let mut lines: Vec<Value> = original_journal
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            lines[0]["runId"] = json!("run-4c");
            lines[0]["codeSha256"] = json!(code_c_sha);
            lines
                .into_iter()
                .map(|v| serde_json::to_string(&v).unwrap())
                .collect::<Vec<_>>()
                .join("\n")
                + "\n"
        };
        std::fs::write(&path_c, patched_c).unwrap();

        let entries_before = session.entries.lock().unwrap().len();
        let fresh_exec_c = CrashableExecutor::new(None);
        let (_abort4, signal4) = AbortHandle::new();
        let ctx4 = session.build_context(signal4, "run-4c", tools, fresh_exec_c.clone());
        let res_c = tool
            .execute(
                ctx4,
                ToolCallId::new("cm-4c"),
                raw(&json!({"code": code_c})),
                ToolUpdateSink::channel().0,
            )
            .await
            .unwrap();
        assert!(res_c.is_error);
        assert!(
            text_of(&res_c).contains("ReplayDivergence"),
            "expected early-exit ReplayDivergence, got: {}",
            text_of(&res_c)
        );
        assert_eq!(
            session.entries.lock().unwrap().len(),
            entries_before,
            "diverged script must NOT commit store() writes"
        );
        assert!(!path_c.exists());
        let _ = raw_value(res_c.details.as_ref().unwrap());
    }
}
