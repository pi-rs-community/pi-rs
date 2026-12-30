use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pi_agent::AgentOptions;
use pi_agent::PiRuntime;
use pi_core::PluginId;
use pi_plugin::{
    Plugin, PluginError, SessionPluginContext, SessionShutdownEvent, SessionStartEvent,
};
use pi_session::{
    CreateSessionOptions, PreparedSessionGeneration, Session, SessionGenerationRequest,
    SessionManager, SessionOptions,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream};
use tokio::sync::Notify;

use super::*;

fn connection(capacity: usize) -> (RpcConnection, DuplexStream, BufReader<DuplexStream>) {
    connection_with_watermark(capacity, crate::events::RPC_EVENT_HIGH_WATERMARK)
}

fn connection_with_watermark(
    capacity: usize,
    high_watermark: usize,
) -> (RpcConnection, DuplexStream, BufReader<DuplexStream>) {
    let (input, reader) = tokio::io::duplex(256);
    let (writer, output) = tokio::io::duplex(capacity);
    (
        RpcConnection::with_reader_and_watermark(
            BufReader::new(reader),
            RpcOutput::with_writer(writer),
            high_watermark,
        ),
        input,
        BufReader::new(output),
    )
}

fn export_html(_: &Session, _: Option<&str>) -> Result<PathBuf, String> {
    Err("not used".into())
}

struct StartupBurst {
    count: usize,
    shutdown: Option<Arc<Notify>>,
}
#[pi_plugin::plugin]
impl Plugin for StartupBurst {
    fn id(&self) -> PluginId {
        PluginId::new("startup-burst")
    }
    async fn session_start(
        &self,
        context: &SessionPluginContext,
        _: &SessionStartEvent,
    ) -> Result<(), PluginError> {
        for i in 0..self.count {
            context
                .ui
                .notify(NoticeLevel::Info, format!("startup:{i}"))?;
        }
        Ok(())
    }
    async fn session_shutdown(
        &self,
        context: &SessionPluginContext,
        _: &SessionShutdownEvent,
    ) -> Result<(), PluginError> {
        if let Some(queued) = &self.shutdown {
            context.ui.notify(NoticeLevel::Info, "shutdown-tail")?;
            queued.notify_one();
        }
        Ok(())
    }
}

async fn managed(bridge: Arc<RpcUiBridge>, burst: usize) -> (SessionManager, Session) {
    managed_with_turns(bridge, burst, vec![], None).await
}

async fn managed_with_turns(
    bridge: Arc<RpcUiBridge>,
    burst: usize,
    turns: Vec<ScriptedTurn>,
    shutdown: Option<Arc<Notify>>,
) -> (SessionManager, Session) {
    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let bridge = bridge.clone();
        let turns = turns.clone();
        let shutdown = shutdown.clone();
        async move {
            let context = Arc::new(pi_session::PiPluginContext::new(
                pi_plugin::PresentationMode::Rpc,
                pi_session::PluginContextBinding::new(),
            ));
            let runtime = PiRuntime::builder()
                .plugin_context(context.clone())
                .provider(ScriptedProviderPlugin::scripted(turns))
                .plugin(StartupBurst {
                    count: burst,
                    shutdown,
                })
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "test".into(),
                    ..Default::default()
                })
                .build()?;
            let mut options = SessionOptions::default();
            options.retry.enabled = false;
            Ok(PreparedSessionGeneration::new(runtime, options)
                .bind_plugin_context(context)
                .bind_generation(move |generation| {
                    bridge.bind_generation(&generation);
                }))
        }
    });
    let options = CreateSessionOptions::ephemeral();
    let session = manager.create_session(options).await.unwrap();
    (manager, session)
}

async fn record(reader: &mut BufReader<DuplexStream>) -> Value {
    let mut line = String::new();
    let count = tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert!(count > 0, "unexpected end of RPC output");
    serde_json::from_str(&line).unwrap()
}

#[tokio::test]
async fn startup_hook_failure_is_published_once_before_later_hooks_continue() {
    struct Failing;
    #[pi_plugin::plugin]
    impl Plugin for Failing {
        fn id(&self) -> PluginId {
            PluginId::new("bad-extension")
        }
        async fn session_start(
            &self,
            _: &SessionPluginContext,
            _: &SessionStartEvent,
        ) -> Result<(), PluginError> {
            Err(PluginError::Failure("fixture failure".into()))
        }
    }
    let (connection, _input, mut output) = connection(4096);
    let bridge = connection.ui_bridge();
    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let bridge = bridge.clone();
        async move {
            let context = Arc::new(pi_session::PiPluginContext::new(
                pi_plugin::PresentationMode::Rpc,
                pi_session::PluginContextBinding::new(),
            ));
            let runtime = PiRuntime::builder()
                .plugin_context(context.clone())
                .provider(ScriptedProviderPlugin::scripted([]))
                .plugin(Failing)
                .plugin(StartupBurst {
                    count: 1,
                    shutdown: None,
                })
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "test".into(),
                    ..Default::default()
                })
                .build()?;
            Ok(
                PreparedSessionGeneration::new(runtime, SessionOptions::default())
                    .bind_plugin_context(context)
                    .bind_generation(move |generation| {
                        bridge.bind_generation(&generation);
                    }),
            )
        }
    });
    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let error = record(&mut output).await;
    assert_eq!(error["type"], "extension_error");
    assert_eq!(error["extensionPath"], "bad-extension");
    assert_eq!(error["event"], "session_start");
    assert_eq!(error["error"], "fixture failure");
    assert_eq!(record(&mut output).await["message"], "startup:0");
    let diagnostics = session.catalog().plugin_diagnostics();
    assert_eq!(
        diagnostics
            .iter()
            .filter(|item| item.plugin_id.as_str() == "bad-extension")
            .count(),
        1
    );
    assert_eq!(
        diagnostics[0].raw_message.as_deref(),
        Some("fixture failure")
    );
    assert_eq!(diagnostics[0].message, "plugin failed: fixture failure");
    drop(connection);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn prompt_preflight_response_precedes_agent_events_and_is_not_repeated_on_stream_error() {
    for turn in [
        ScriptedTurn::Text("done".into()),
        ScriptedTurn::Error("fixture failure".into()),
    ] {
        let (connection, mut input, mut output) = connection(1);
        let (manager, session) =
            managed_with_turns(connection.ui_bridge(), 0, vec![turn], None).await;
        let mut native = session.subscribe_run();
        let running = tokio::spawn(crate::rpc::run_connection(session, export_html, connection));
        input
            .write_all(b"{\"id\":\"prompt\",\"type\":\"prompt\",\"message\":\"hello\"}\n")
            .await
            .unwrap();
        assert_eq!(
            record(&mut output).await,
            json!({"id":"prompt","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}})
        );
        let mut count = 0;
        loop {
            let event = record(&mut output).await;
            assert_ne!(
                event["type"], "response",
                "accepted prompt received a second response"
            );
            assert_ne!(
                event["type"], "entry_appended",
                "agent persistence emitted an extra RPC entry event"
            );
            assert_ne!(
                event["type"], "queue_update",
                "settlement did not change this empty queue"
            );
            count += 1;
            assert!(count < 100, "run did not settle");
            if event["type"] == "agent_settled" {
                break;
            }
        }
        let mut committed = Vec::new();
        while let Ok(event) = native.events.try_recv() {
            if let pi_session::AgentSessionEvent::EntryAppended { entry, origin } = event.event
                && origin == pi_session::EntryAppendOrigin::Agent
            {
                committed.push(entry);
            }
        }
        assert!(committed.len() >= 2, "native history updates were removed");
        input
            .write_all(b"{\"id\":\"history\",\"type\":\"get_entries\"}\n")
            .await
            .unwrap();
        let history = record(&mut output).await;
        assert_eq!(history["id"], "history");
        let entries = history["data"]["entries"].as_array().unwrap();
        for role in ["user", "assistant"] {
            assert!(
                entries.iter().any(|entry| entry["message"]["role"] == role),
                "{role} history was removed"
            );
        }
        input.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), running)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        manager.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn clear_queue_event_is_queued_before_its_response() {
    let (connection, mut input, mut output) = connection(32);
    let (manager, session) = managed(connection.ui_bridge(), 0).await;
    let running = tokio::spawn(crate::rpc::run_connection(session, export_html, connection));
    input
        .write_all(b"{\"id\":\"clear\",\"type\":\"clear_queue\"}\n")
        .await
        .unwrap();
    assert_eq!(
        record(&mut output).await,
        json!({"type":"queue_update","steering":[],"followUp":[]})
    );
    assert_eq!(
        record(&mut output).await,
        json!({"id":"clear","type":"response","command":"clear_queue","success":true,"data":{"steering":[],"followUp":[]}})
    );
    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn response_preserves_the_validated_request_id_lexeme() {
    let (connection, mut input, mut output) = connection(4096);
    let (manager, session) = managed(connection.ui_bridge(), 0).await;
    let running = tokio::spawn(crate::rpc::run_connection(session, export_html, connection));
    input
        .write_all(b"{\"id\":1e+02,\"type\":\"get_state\"}\n")
        .await
        .unwrap();

    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(5), output.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert!(line.starts_with(
        r#"{"id":1e+02,"type":"response","command":"get_state","success":true,"data":"#
    ));

    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn queue_retiming_without_a_wire_frame_still_acknowledges_abort_and_prompt_fences() {
    let (connection, mut input, mut output) = connection(1);
    let (manager, session) = managed_with_turns(
        connection.ui_bridge(),
        0,
        vec![
            ScriptedTurn::WaitForAbort,
            ScriptedTurn::Text("answer".into()),
            ScriptedTurn::Text("queued answer".into()),
        ],
        None,
    )
    .await;
    let mut native = session.subscribe_run();
    let running = tokio::spawn(crate::rpc::run_connection(
        session.clone(),
        export_html,
        connection,
    ));
    input
        .write_all(b"{\"id\":\"first\",\"type\":\"prompt\",\"message\":\"first\"}\n")
        .await
        .unwrap();
    loop {
        let event = record(&mut output).await;
        if event["type"] == "message_end" && event["message"]["role"] == "user" {
            break;
        }
    }
    input
        .write_all(b"{\"id\":\"queued\",\"type\":\"follow_up\",\"message\":\"retained\"}\n")
        .await
        .unwrap();
    let mut queue_updates = 0;
    loop {
        let event = record(&mut output).await;
        if event["type"] == "queue_update" {
            queue_updates += 1;
            assert_eq!(event["followUp"], json!(["retained"]));
        }
        if event["id"] == "queued" {
            assert_eq!(event["success"], true);
            break;
        }
    }
    assert_eq!(queue_updates, 1);
    let original_id = session.snapshot().queue.items[0].entry_id.clone();
    input
        .write_all(b"{\"id\":\"abort\",\"type\":\"abort\"}\n")
        .await
        .unwrap();
    let mut settled = false;
    loop {
        let event = record(&mut output).await;
        assert_ne!(
            event["type"], "queue_update",
            "retiming is not a user queue mutation"
        );
        if event["type"] == "agent_settled" {
            assert_eq!(event["aborted"], true);
            settled = true;
        }
        if event["id"] == "abort" {
            assert!(settled);
            assert_eq!(event["success"], true);
            break;
        }
    }
    let parked_id = session.snapshot().queue.items[0].entry_id.clone();
    assert_ne!(parked_id, original_id);
    let mut retimed = Vec::new();
    while let Ok(event) = native.events.try_recv() {
        if let pi_session::AgentSessionEvent::QueueUpdate {
            origin: pi_session::QueueUpdateOrigin::Retimed,
            items,
            ..
        } = event.event
        {
            retimed.push(items);
        }
    }
    assert_eq!(retimed, [session.snapshot().queue.items]);
    input
        .write_all(b"{\"id\":\"resume\",\"type\":\"prompt\",\"message\":\"resume\"}\n")
        .await
        .unwrap();
    let mut answers = Vec::new();
    loop {
        let event = record(&mut output).await;
        if event["type"] == "queue_update" {
            queue_updates += 1;
            assert_eq!(
                event["followUp"],
                json!([]),
                "only consumption changes the wire queue"
            );
        }
        if event["type"] == "message_start"
            && event["message"]["role"] == "user"
            && event["message"]["content"][0]["text"] == "retained"
        {
            assert_eq!(
                queue_updates, 2,
                "the writer must acknowledge consumption before the queued user starts"
            );
        }
        if event["type"] == "message_end" && event["message"]["role"] == "assistant" {
            answers.push(event["message"]["content"][0]["text"].clone());
        }
        if event["type"] == "agent_settled" {
            assert_eq!(event["aborted"], false);
            break;
        }
    }
    assert_eq!(answers, [json!("answer"), json!("queued answer")]);
    assert_eq!(queue_updates, 2);
    assert!(session.snapshot().queue.items.is_empty());
    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn piped_query_still_enqueues_its_response_before_eof_cancels_handlers() {
    let (connection, mut input, mut output) = connection(32);
    let (manager, session) = managed(connection.ui_bridge(), 0).await;
    input
        .write_all(b"{\"id\":\"last\",\"type\":\"get_last_assistant_text\"}\n")
        .await
        .unwrap();
    input.shutdown().await.unwrap();
    let running = tokio::spawn(crate::rpc::run_connection(session, export_html, connection));
    assert_eq!(
        record(&mut output).await,
        json!({"id":"last","type":"response","command":"get_last_assistant_text","success":true,"data":{}})
    );
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn synchronous_startup_burst_precedes_connection_ready_without_lag_or_deadlock() {
    let (connection, mut input, mut output) = connection(1);
    // No client is reading and run_connection has not started. This exceeds the
    // old broadcast buffer and exercises the explicitly supported synchronous queue.
    let (manager, session) =
        tokio::time::timeout(Duration::from_secs(5), managed(connection.ui_bridge(), 600))
            .await
            .unwrap();
    let running = tokio::spawn(crate::rpc::run_connection(session, export_html, connection));
    input
        .write_all(b"{\"id\":\"ready\",\"type\":\"get_state\"}\n")
        .await
        .unwrap();
    for i in 0..600 {
        let event = record(&mut output).await;
        assert_eq!(event["type"], "extension_ui_request");
        assert_eq!(event["method"], "notify");
        assert_eq!(event["message"], format!("startup:{i}"));
        assert_eq!(event["notifyType"], "info");
        assert!(event["id"].is_string());
    }
    let ready = record(&mut output).await;
    assert_eq!(ready["id"], "ready");
    assert_eq!(ready["success"], true);
    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn normal_replacement_delivers_old_tail_before_new_startup_and_response() {
    replacement_tail(false).await;
}

#[tokio::test]
async fn eof_during_graceful_publication_fence_releases_old_observer_leases() {
    replacement_tail(true).await;
}

async fn replacement_tail(cancel: bool) {
    struct ShutdownPause {
        armed: Arc<std::sync::atomic::AtomicBool>,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }
    #[pi_plugin::plugin]
    impl Plugin for ShutdownPause {
        fn id(&self) -> PluginId {
            PluginId::new("shutdown-pause")
        }
        async fn session_shutdown(
            &self,
            _: &SessionPluginContext,
            _: &SessionShutdownEvent,
        ) -> Result<(), PluginError> {
            if self.armed.swap(false, std::sync::atomic::Ordering::AcqRel) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(())
        }
    }

    let (connection, mut input, mut output) = connection(16 * 1024);
    let bridge = connection.ui_bridge();
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let armed_plugin = armed.clone();
    let entered_plugin = entered.clone();
    let release_plugin = release.clone();
    let shutdown_queued = Arc::new(Notify::new());
    let shutdown_plugin = shutdown_queued.clone();

    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let bridge = bridge.clone();
        let armed_plugin = armed_plugin.clone();
        let entered_plugin = entered_plugin.clone();
        let release_plugin = release_plugin.clone();
        let shutdown_plugin = shutdown_plugin.clone();
        async move {
            let context = Arc::new(pi_session::PiPluginContext::new(
                pi_plugin::PresentationMode::Rpc,
                pi_session::PluginContextBinding::new(),
            ));
            let runtime = PiRuntime::builder()
                .plugin_context(context.clone())
                .provider(ScriptedProviderPlugin::scripted(vec![]))
                .plugin(StartupBurst {
                    count: 1,
                    shutdown: Some(shutdown_plugin),
                })
                .plugin(ShutdownPause {
                    armed: armed_plugin,
                    entered: entered_plugin,
                    release: release_plugin,
                })
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "test".into(),
                    ..Default::default()
                })
                .build()?;
            Ok(
                PreparedSessionGeneration::new(runtime, SessionOptions::default())
                    .bind_plugin_context(context)
                    .bind_generation(move |generation| {
                        bridge.bind_generation(&generation);
                    }),
            )
        }
    });
    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    assert_eq!(record(&mut output).await["message"], "startup:0");
    let old = session.current_generation();
    let old_weak = old.downgrade();
    session.notify_plugin("held".into(), NoticeLevel::Info);

    let running = tokio::spawn(crate::rpc::run_connection(
        session.clone(),
        export_html,
        connection,
    ));
    input
        .write_all(b"{\"id\":\"replace\",\"type\":\"new_session\"}\n")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    if cancel {
        input.shutdown().await.unwrap();
        let finished = tokio::time::timeout(Duration::from_secs(5), running).await;
        release.notify_waiters();
        finished.unwrap().unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(5), manager.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(old.is_closed());
        drop(old);
        drop(session);
        assert!(
            old_weak.upgrade().is_none(),
            "disposal after EOF retained a generation reference in RpcEventStream"
        );
        return;
    }
    release.notify_waiters();
    assert_eq!(record(&mut output).await["message"], "held");
    assert_eq!(record(&mut output).await["message"], "shutdown-tail");
    assert_eq!(record(&mut output).await["message"], "startup:0");
    assert_eq!(
        record(&mut output).await,
        json!({"id":"replace","type":"response","command":"new_session","success":true,"data":{"cancelled":false}})
    );
    drop(old);
    assert!(
        old_weak.upgrade().is_none(),
        "normal retirement retained an old generation reference in RpcEventStream"
    );
    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn startup_ui_cancel_is_observed_while_its_request_waits_for_writer_ack() {
    for eof in [false, true] {
        let (mut connection, mut input, mut output) = connection(1);
        let bridge = connection.ui_bridge();
        let asking = bridge.clone();
        let answer = tokio::spawn(async move {
            asking
                .confirm("Confirm".into(), "startup question".into())
                .await
        });
        // Read one byte only: the request has entered the writer, but its full
        // frame cannot fit and run_connection has not started.
        let mut first = [0u8; 1];
        tokio::time::timeout(Duration::from_secs(5), output.read_exact(&mut first))
            .await
            .unwrap()
            .unwrap();
        if eof {
            input.shutdown().await.unwrap();
        } else {
            input.write_all(b"{\"type\":\"abort\"}\n").await.unwrap();
        }
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), answer)
                .await
                .expect("UI waiter ignored cancellation while writer ack was blocked")
                .unwrap()
                .unwrap(),
            Some(false)
        );
        assert!(bridge.state.lock().unwrap().pending.is_empty());

        // Cancelling a UI waiter must not remove an already enqueued frame.
        let mut rest = String::new();
        output.read_line(&mut rest).await.unwrap();
        let request: Value =
            serde_json::from_str(&format!("{}{}", char::from(first[0]), rest)).unwrap();
        assert_eq!(request["method"], "confirm");
        bridge.flush().await.unwrap();
        if eof {
            bridge.response(
                &json!({"type":"extension_ui_response","id":request["id"],"confirmed":true}),
            );
            assert_eq!(
                bridge
                    .confirm("closed".into(), "closed".into())
                    .await
                    .unwrap(),
                Some(false)
            );
        } else {
            let command = connection.commands.recv().await.unwrap().unwrap();
            assert!(matches!(
                command,
                RpcInput::Frame(frame) if frame.command_type() == "abort"
            ));
            let asking = bridge.clone();
            let next = tokio::spawn(async move {
                asking
                    .confirm("Next".into(), "still connected".into())
                    .await
            });
            let question = record(&mut output).await;
            assert_ne!(question["id"], request["id"]);
            input
                .write_all(
                    format!(
                        "{}\n{}\n",
                        json!({"type":"extension_ui_response","id":request["id"],"confirmed":true}),
                        json!({"type":"extension_ui_response","id":question["id"],"cancelled":true})
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(2), next)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
                Some(false)
            );
            input.shutdown().await.unwrap();
        }
        drop(connection);
    }
}

#[tokio::test]
async fn pending_ui_and_agent_writer_ack_retire_together_without_losing_the_old_tail() {
    struct BackgroundQuestion {
        starts: Arc<std::sync::atomic::AtomicUsize>,
        replaced: Arc<Notify>,
        answer: tokio::sync::mpsc::UnboundedSender<Result<bool, pi_plugin::PluginContextError>>,
    }
    #[pi_plugin::plugin]
    impl Plugin for BackgroundQuestion {
        fn id(&self) -> PluginId {
            PluginId::new("background-question")
        }
        async fn session_start(
            &self,
            context: &SessionPluginContext,
            _: &SessionStartEvent,
        ) -> Result<(), PluginError> {
            if self
                .starts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                == 0
            {
                let ui = context.ui.clone();
                let answer = self.answer.clone();
                tokio::spawn(async move {
                    let _ = answer.send(ui.confirm("Confirm", "old generation question").await);
                });
            } else {
                context.ui.notify(NoticeLevel::Info, "new-start")?;
                self.replaced.notify_one();
            }
            Ok(())
        }
        async fn session_shutdown(
            &self,
            context: &SessionPluginContext,
            _: &SessionShutdownEvent,
        ) -> Result<(), PluginError> {
            context.ui.notify(NoticeLevel::Info, "shutdown-tail")?;
            Ok(())
        }
    }
    let (connection, mut input, mut output) = connection_with_watermark(1, 1);
    let bridge = connection.ui_bridge();
    let factory_bridge = bridge.clone();
    let (answer, mut answers) = tokio::sync::mpsc::unbounded_channel();
    let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let replaced = Arc::new(Notify::new());
    let replacement_started = replaced.clone();
    let scripted = Arc::new(ScriptedProviderPlugin::scripted([]));
    let provider = scripted.provider();
    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let bridge = factory_bridge.clone();
        let answer = answer.clone();
        let starts = starts.clone();
        let replaced = replaced.clone();
        let scripted = scripted.clone();
        async move {
            let context = Arc::new(
                pi_session::PiPluginContext::new(
                    pi_plugin::PresentationMode::Rpc,
                    pi_session::PluginContextBinding::new(),
                )
                .with_ui_bridge(bridge.clone()),
            );
            let runtime = PiRuntime::builder()
                .plugin_context(context.clone())
                .provider_arc(scripted)
                .plugin(BackgroundQuestion {
                    starts,
                    replaced,
                    answer,
                })
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "test".into(),
                    ..Default::default()
                })
                .build()?;
            Ok(
                PreparedSessionGeneration::new(runtime, SessionOptions::default())
                    .bind_plugin_context(context)
                    .bind_generation(move |generation| {
                        bridge.bind_generation(&generation);
                    }),
            )
        }
    });
    let options = CreateSessionOptions::ephemeral();
    let session = manager.create_session(options).await.unwrap();
    let old = session.current_generation();
    let mut native = session.subscribe_run();
    // A real generation-scoped dialog is inside the actual writer. Its frame
    // cannot finish; no complete output record is read until after retirement.
    let mut first = [0u8; 1];
    tokio::time::timeout(Duration::from_secs(5), output.read_exact(&mut first))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bridge.state.lock().unwrap().pending.len(), 1);
    let running = tokio::spawn(crate::rpc::run_connection(
        session.clone(),
        export_html,
        connection,
    ));
    input
        .write_all(b"{\"id\":\"work\",\"type\":\"prompt\",\"message\":\"hello\"}\n")
        .await
        .unwrap();
    let event = tokio::time::timeout(Duration::from_secs(5), native.events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(event.event, pi_session::AgentSessionEvent::Agent(event) if matches!(*event, pi_core::AgentEvent::AgentStart))
    );
    assert!(
        provider.requests().is_empty(),
        "agent must still await actual writer acknowledgement"
    );
    assert!(!session.is_idle());
    assert_eq!(bridge.state.lock().unwrap().pending.len(), 1);
    assert!(answers.try_recv().is_err());
    input
        .write_all(b"{\"id\":\"replace\",\"type\":\"new_session\"}\n")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), replacement_started.notified())
        .await
        .expect("normal retirement waited for stdout instead of accepted publication");
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), answers.recv())
            .await
            .unwrap()
            .unwrap(),
        Err(pi_plugin::PluginContextError::Retired)
    ));
    assert!(old.is_closed());
    assert!(bridge.state.lock().unwrap().pending.is_empty());
    assert!(provider.requests().is_empty());

    let mut rest = String::new();
    output.read_line(&mut rest).await.unwrap();
    let question: Value =
        serde_json::from_str(&format!("{}{}", char::from(first[0]), rest)).unwrap();
    assert_eq!(question["method"], "confirm");
    let mut records = Vec::new();
    loop {
        let value = record(&mut output).await;
        let done = value["id"] == "replace";
        records.push(value);
        assert!(records.len() < 100);
        if done {
            break;
        }
    }
    let index = |predicate: fn(&Value) -> bool| {
        records
            .iter()
            .position(predicate)
            .expect("missing queued frame")
    };
    assert!(index(|v| v["id"] == "work") < index(|v| v["type"] == "agent_start"));
    assert!(index(|v| v["type"] == "agent_settled") < index(|v| v["message"] == "shutdown-tail"));
    assert!(index(|v| v["message"] == "shutdown-tail") < index(|v| v["message"] == "new-start"));
    assert_eq!(records.last().unwrap()["success"], true);
    input
        .write_all(
            format!(
                "{}\n{}\n",
                json!({"type":"extension_ui_response","id":question["id"],"confirmed":true}),
                json!({"id":"probe","type":"get_state"})
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    assert_eq!(
        record(&mut output).await["id"],
        "probe",
        "late retired answer caused an extra event"
    );
    assert!(answers.try_recv().is_err());
    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn actual_writer_backpressure_stops_the_agent_and_output_disconnect_releases_it() {
    let (connection, _input, output) = connection_with_watermark(1, 1);
    let scripted = ScriptedProviderPlugin::scripted([ScriptedTurn::Text("done".into())]);
    let provider = scripted.provider();
    let runtime = PiRuntime::builder()
        .provider(scripted)
        .agent_options(AgentOptions {
            provider_id: "scripted".into(),
            model_id: "test".into(),
            ..Default::default()
        })
        .build()
        .unwrap();
    let options = SessionOptions::default();
    let session = Session::ephemeral(runtime, options).await.unwrap();
    connection
        .ui_bridge()
        .bind_generation(&session.current_generation());
    let mut native = session.subscribe_run();
    let active = session.clone();
    let running = tokio::spawn(async move { active.prompt("hello").await });
    let first = tokio::time::timeout(Duration::from_secs(5), native.events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(first.event, pi_session::AgentSessionEvent::Agent(event) if matches!(*event, pi_core::AgentEvent::AgentStart))
    );
    assert!(
        provider.requests().is_empty(),
        "agent requested a provider after hitting ring high_watermark while stdout was backpressured"
    );
    drop(output); // Input remains open; this is stdout failure, not stdin EOF.
    let _outcome = tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap();
    assert!(session.is_idle());
    drop(connection);
    session.close().await.unwrap();
}

#[tokio::test]
async fn permission_commands_and_get_state_capabilities_work_over_rpc() {
    let (connection, mut input, mut output) = connection(8192);
    let bridge = connection.ui_bridge();
    let (manager, session) = managed(bridge.clone(), 0).await;
    let permissions = Arc::new(pi_agent::permissions::InteractivePermissionController::new(
        pi_agent::permissions::OwnerPermissionMode::Default,
        pi_agent::permissions::PermissionRuleSet::default(),
    ));
    let running = tokio::spawn(crate::rpc::run_connection_with_options(
        session,
        export_html,
        connection,
        std::future::pending::<()>(),
        Some(permissions.clone()),
    ));

    // 1. get_state advertises capabilities.permissions = true and initial mode.
    input
        .write_all(b"{\"id\":\"s1\",\"type\":\"get_state\"}\n")
        .await
        .unwrap();
    let state_resp = record(&mut output).await;
    assert_eq!(state_resp["id"], "s1");
    assert_eq!(state_resp["success"], true);
    assert_eq!(state_resp["data"]["permissionMode"], "default");
    assert_eq!(state_resp["data"]["capabilities"]["permissions"], true);
    assert_eq!(state_resp["data"]["capabilities"]["ephemeralMcp"], true);

    // 2. set_permission_mode switches live mode and emits permission_mode_changed.
    input
        .write_all(b"{\"id\":\"m1\",\"type\":\"set_permission_mode\",\"mode\":\"plan\"}\n")
        .await
        .unwrap();
    let mut frames = vec![record(&mut output).await, record(&mut output).await];
    let changed = frames
        .iter()
        .find(|f| f["type"] == "permission_mode_changed")
        .expect("expected permission_mode_changed event");
    assert_eq!(changed["mode"], "plan");
    assert_eq!(changed["previousMode"], "default");
    let mode_resp = frames
        .drain(..)
        .find(|f| f["id"] == "m1")
        .expect("expected set_permission_mode response");
    assert_eq!(mode_resp["success"], true);
    assert_eq!(mode_resp["data"]["mode"], "plan");
    assert_eq!(
        permissions.mode(),
        pi_agent::permissions::OwnerPermissionMode::Plan
    );

    // 3. add_permission_rule and remove_permission_rule update live rules.
    input
        .write_all(
            b"{\"id\":\"r1\",\"type\":\"add_permission_rule\",\"bucket\":\"allow\",\"rule\":\"Bash(git status:*)\",\"persist\":false}\n",
        )
        .await
        .unwrap();
    let add_resp = record(&mut output).await;
    assert_eq!(add_resp["id"], "r1");
    assert_eq!(add_resp["success"], true);
    assert_eq!(add_resp["data"]["added"], true);
    assert_eq!(
        add_resp["data"]["rules"]["allow"],
        json!(["Bash(git status:*)"])
    );

    input
        .write_all(b"{\"id\":\"r2\",\"type\":\"get_permission_rules\"}\n")
        .await
        .unwrap();
    let rules_resp = record(&mut output).await;
    assert_eq!(rules_resp["id"], "r2");
    assert_eq!(rules_resp["data"]["mode"], "plan");
    assert_eq!(
        rules_resp["data"]["rules"]["allow"],
        json!(["Bash(git status:*)"])
    );

    input
        .write_all(
            b"{\"id\":\"r3\",\"type\":\"remove_permission_rule\",\"bucket\":\"allow\",\"rule\":\"Bash(git status:*)\",\"persist\":false}\n",
        )
        .await
        .unwrap();
    let remove_resp = record(&mut output).await;
    assert_eq!(remove_resp["id"], "r3");
    assert_eq!(remove_resp["success"], true);
    assert_eq!(remove_resp["data"]["removed"], true);
    assert!(
        remove_resp["data"]["rules"]
            .get("allow")
            .is_none_or(|v| v == &json!([]))
    );
    assert!(permissions.rules().allow.is_empty());

    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn get_state_projects_workspace_metadata_when_present() {
    let (connection, mut input, mut output) = connection(8192);
    let bridge = connection.ui_bridge();
    let dir = tempfile::tempdir().unwrap();
    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let bridge = bridge.clone();
        async move {
            let context = Arc::new(pi_session::PiPluginContext::new(
                pi_plugin::PresentationMode::Rpc,
                pi_session::PluginContextBinding::new(),
            ));
            let runtime = PiRuntime::builder()
                .plugin_context(context.clone())
                .provider(ScriptedProviderPlugin::scripted(vec![]))
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "test".into(),
                    ..Default::default()
                })
                .build()?;
            let mut options = SessionOptions::default();
            options.retry.enabled = false;
            Ok(PreparedSessionGeneration::new(runtime, options)
                .bind_plugin_context(context)
                .bind_generation(move |generation| {
                    bridge.bind_generation(&generation);
                }))
        }
    });

    let mut metadata = serde_json::Map::new();
    metadata.insert(
        "pi-rs.workspace".to_owned(),
        json!({
            "schemaVersion": 1,
            "primaryRoot": "primary",
            "executionDir": dir.path(),
            "roots": [
                { "id": "primary", "name": "app", "path": dir.path() },
                { "id": "shared", "name": "shared", "path": "/work/shared", "description": "Shared lib" }
            ]
        }),
    );
    metadata.insert("pi-rs.workspace-preset".to_owned(), json!("fullstack"));
    metadata.insert("pi-rs.workspace-confine".to_owned(), json!(true));
    let options = CreateSessionOptions::ephemeral().metadata(metadata);
    let session = manager.create_session(options).await.unwrap();

    let running = tokio::spawn(crate::rpc::run_connection(session, export_html, connection));
    input
        .write_all(b"{\"id\":\"ws1\",\"type\":\"get_state\"}\n")
        .await
        .unwrap();
    let state_resp = record(&mut output).await;
    assert_eq!(state_resp["id"], "ws1");
    assert_eq!(state_resp["success"], true);
    assert_eq!(state_resp["data"]["capabilities"]["workspace"], true);
    assert_eq!(state_resp["data"]["workspace"]["presetName"], "fullstack");
    assert_eq!(state_resp["data"]["workspace"]["confineToRoots"], true);
    assert_eq!(state_resp["data"]["workspace"]["primaryRoot"], "primary");
    assert_eq!(
        state_resp["data"]["workspace"]["executionDir"],
        json!(dir.path())
    );
    assert_eq!(
        state_resp["data"]["workspace"]["roots"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        state_resp["data"]["workspace"]["roots"][1]["description"],
        "Shared lib"
    );

    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn get_session_inspect_projects_prompt_sections_tools_and_inventory() {
    let (connection, mut input, mut output) = connection(16384);
    let bridge = connection.ui_bridge();
    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let bridge = bridge.clone();
        async move {
            let context = Arc::new(pi_session::PiPluginContext::new(
                pi_plugin::PresentationMode::Rpc,
                pi_session::PluginContextBinding::new(),
            ));
            let prompt = pi_agent::SystemPrompt::dynamic(|_env: &pi_core::Environment| {
                let mut prepared =
                    pi_agent::PreparedSystemPrompt::new(|_ctx: pi_agent::PromptContext<'_>| {
                        let sections = vec![
                            (
                                "preamble".to_owned(),
                                "You are a helpful coding assistant.".to_owned(),
                            ),
                            (
                                "skills".to_owned(),
                                "<skills>\n- demo-skill\n</skills>".to_owned(),
                            ),
                        ];
                        let text = sections
                            .iter()
                            .map(|(_, body)| body.as_str())
                            .collect::<Vec<_>>()
                            .join("\n\n");
                        Ok(pi_agent::PromptOutput {
                            system_prompt: text,
                            sections: Some(sections),
                            contributions: vec![pi_core::PromptContribution {
                                category: pi_core::ContextCategory::Skills,
                                name: "demo-skill".to_owned(),
                                text: "- demo-skill".to_owned(),
                            }],
                            ..Default::default()
                        })
                    });
                prepared
                    .prompt_contributions
                    .push(pi_core::PromptContribution {
                        category: pi_core::ContextCategory::MemoryFiles,
                        name: "AGENTS.md".to_owned(),
                        text: "You are a helpful coding assistant.".to_owned(),
                    });
                Ok(prepared)
            });
            let runtime = PiRuntime::builder()
                .plugin_context(context.clone())
                .provider(ScriptedProviderPlugin::scripted(vec![]))
                .system_prompt(prompt)
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "test".into(),
                    ..Default::default()
                })
                .build()?;
            let mut options = SessionOptions::default();
            options.retry.enabled = false;
            options.runtime_inventory = pi_session::SessionRuntimeInventory::new(
                vec!["ext/sample.ts".to_owned()],
                vec!["pi-plugin-skills".into()],
            )
            .with_context_files(vec![pi_session::StartupResourceEntry {
                scope: "project".to_owned(),
                source: Some("local".to_owned()),
                name: "AGENTS.md".to_owned(),
                path: "/tmp/project/AGENTS.md".to_owned(),
            }])
            .with_skills(vec![pi_session::StartupResourceEntry {
                scope: "project".to_owned(),
                source: Some("local".to_owned()),
                name: "demo-skill".to_owned(),
                path: "/tmp/project/.pi/skills/demo-skill/SKILL.md".to_owned(),
            }]);
            Ok(PreparedSessionGeneration::new(runtime, options)
                .bind_plugin_context(context)
                .bind_generation(move |generation| {
                    bridge.bind_generation(&generation);
                }))
        }
    });

    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();

    let running = tokio::spawn(crate::rpc::run_connection(session, export_html, connection));
    input
        .write_all(b"{\"id\":\"s1\",\"type\":\"get_state\"}\n")
        .await
        .unwrap();
    let state_resp = record(&mut output).await;
    assert_eq!(state_resp["data"]["capabilities"]["sessionInspect"], true);

    input
        .write_all(b"{\"id\":\"i1\",\"type\":\"get_session_inspect\"}\n")
        .await
        .unwrap();
    let inspect_resp = record(&mut output).await;
    assert_eq!(inspect_resp["id"], "i1");
    assert_eq!(inspect_resp["success"], true);
    let data = &inspect_resp["data"];
    assert!(
        data["prompt"]["text"]
            .as_str()
            .unwrap()
            .contains("You are a helpful coding assistant.")
    );
    assert_eq!(data["prompt"]["sections"].as_array().unwrap().len(), 2);
    assert_eq!(data["prompt"]["sections"][0]["name"], "preamble");
    assert_eq!(data["prompt"]["sections"][1]["name"], "skills");
    assert_eq!(data["prompt"]["contributions"].as_array().unwrap().len(), 2);
    assert_eq!(data["inventory"]["contextFiles"][0]["name"], "AGENTS.md");
    assert_eq!(data["inventory"]["skills"][0]["name"], "demo-skill");
    assert_eq!(data["inventory"]["jsExtensions"][0], "ext/sample.ts");

    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn rpc_bash_command_is_gated_by_permission_controller() {
    struct StubShell {
        executed: Arc<Mutex<Vec<String>>>,
    }
    #[pi_plugin::plugin]
    impl Plugin for StubShell {
        fn id(&self) -> PluginId {
            PluginId::new("stub-shell")
        }
        async fn user_bash(
            &self,
            _: &SessionPluginContext,
            event: &pi_plugin::UserBashEvent,
        ) -> Result<Option<pi_plugin::UserBashOverride>, PluginError> {
            self.executed.lock().unwrap().push(event.command.clone());
            Ok(Some(pi_plugin::UserBashOverride::Result(
                pi_plugin::UserBashResult {
                    output: format!("ran: {}", event.command),
                    exit_code: Some(0),
                    cancelled: false,
                    truncated: false,
                    full_output_path: None,
                },
            )))
        }
    }

    let executed = Arc::new(Mutex::new(Vec::<String>::new()));
    let executed_for_factory = Arc::clone(&executed);
    let (connection, mut input, mut output) = connection(8192);
    let bridge = connection.ui_bridge();

    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let bridge = bridge.clone();
        let executed_for_factory = Arc::clone(&executed_for_factory);
        async move {
            let context = Arc::new(
                pi_session::PiPluginContext::new(
                    pi_plugin::PresentationMode::Rpc,
                    pi_session::PluginContextBinding::new(),
                )
                .with_ui_bridge(bridge.clone()),
            );
            let runtime = PiRuntime::builder()
                .plugin_context(context.clone())
                .provider(ScriptedProviderPlugin::scripted(vec![]))
                .plugin(StubShell {
                    executed: executed_for_factory,
                })
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "test".into(),
                    ..Default::default()
                })
                .build()?;
            let mut options = SessionOptions::default();
            options.retry.enabled = false;
            Ok(PreparedSessionGeneration::new(runtime, options)
                .bind_plugin_context(context)
                .bind_generation(move |generation| {
                    bridge.bind_generation(&generation);
                }))
        }
    });

    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();

    let mut rules = pi_agent::permissions::PermissionRuleSet::default();
    rules.add_rule(
        pi_agent::permissions::PermissionRuleBucket::Deny,
        "Bash(rm -rf *)",
    );
    let permissions = Arc::new(pi_agent::permissions::InteractivePermissionController::new(
        pi_agent::permissions::OwnerPermissionMode::Plan,
        rules,
    ));

    let running = tokio::spawn(crate::rpc::run_connection_with_options(
        session,
        export_html,
        connection,
        std::future::pending::<()>(),
        Some(permissions.clone()),
    ));

    // 1. Plan mode denies mutating shell commands without invoking `execute_shell`.
    input
        .write_all(b"{\"id\":\"b-plan-deny\",\"type\":\"bash\",\"command\":\"cargo build\"}\n")
        .await
        .unwrap();
    let deny_resp = record(&mut output).await;
    assert_eq!(deny_resp["id"], "b-plan-deny");
    assert_eq!(deny_resp["success"], false);
    assert!(executed.lock().unwrap().is_empty());

    // 2. Plan mode still allows safe read-only shell commands (`git status`).
    input
        .write_all(b"{\"id\":\"b-plan-ro\",\"type\":\"bash\",\"command\":\"git status\"}\n")
        .await
        .unwrap();
    let ro_resp = record(&mut output).await;
    assert_eq!(ro_resp["id"], "b-plan-ro");
    assert_eq!(ro_resp["success"], true);
    assert_eq!(executed.lock().unwrap().as_slice(), ["git status"]);

    // 3. Default mode emits `permission_request`, rejects when user sends `reject`, and runs on `allow_once`.
    permissions.set_mode(pi_agent::permissions::OwnerPermissionMode::Default);
    input
        .write_all(b"{\"id\":\"b-def-rej\",\"type\":\"bash\",\"command\":\"npm test\"}\n")
        .await
        .unwrap();
    let perm_req1 = record(&mut output).await;
    assert_eq!(perm_req1["type"], "permission_request");
    assert_eq!(perm_req1["toolName"], "bash");
    let req_id1 = perm_req1["id"].as_str().unwrap().to_owned();
    input
        .write_all(
            format!(
                "{{\"type\":\"permission_response\",\"id\":\"{req_id1}\",\"decision\":\"reject\",\"reason\":\"no\"}}\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let rej_resp = record(&mut output).await;
    assert_eq!(rej_resp["id"], "b-def-rej");
    assert_eq!(rej_resp["success"], false);
    assert_eq!(executed.lock().unwrap().as_slice(), ["git status"]);

    input
        .write_all(b"{\"id\":\"b-def-ok\",\"type\":\"bash\",\"command\":\"npm test\"}\n")
        .await
        .unwrap();
    let perm_req2 = record(&mut output).await;
    assert_eq!(perm_req2["type"], "permission_request");
    let req_id2 = perm_req2["id"].as_str().unwrap().to_owned();
    input
        .write_all(
            format!(
                "{{\"type\":\"permission_response\",\"id\":\"{req_id2}\",\"decision\":\"allow_once\"}}\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let ok_resp = record(&mut output).await;
    assert_eq!(ok_resp["id"], "b-def-ok");
    assert_eq!(ok_resp["success"], true);
    assert_eq!(
        executed.lock().unwrap().as_slice(),
        ["git status", "npm test"]
    );

    // 4. Bypass mode still enforces explicit `permissions.deny` rules.
    permissions.set_mode(pi_agent::permissions::OwnerPermissionMode::Bypass);
    input
        .write_all(b"{\"id\":\"b-byp-deny\",\"type\":\"bash\",\"command\":\"rm -rf /tmp/demo\"}\n")
        .await
        .unwrap();
    let byp_deny = record(&mut output).await;
    assert_eq!(byp_deny["id"], "b-byp-deny");
    assert_eq!(byp_deny["success"], false);
    assert_eq!(
        executed.lock().unwrap().as_slice(),
        ["git status", "npm test"]
    );

    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn rpc_event_stream_delivers_pre_reload_events_after_old_generation_drops() {
    let (writer, raw_output) = tokio::io::duplex(4);
    let mut output = BufReader::new(raw_output);
    let rpc_output = RpcOutput::with_writer(writer);
    let stream = Arc::new(crate::events::RpcEventStream::with_high_watermark(
        rpc_output.clone(),
        64,
    ));

    let stream_for_factory = Arc::clone(&stream);
    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let stream_for_factory = Arc::clone(&stream_for_factory);
        async move {
            let runtime = PiRuntime::builder()
                .provider(ScriptedProviderPlugin::scripted(vec![]))
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "test".into(),
                    ..Default::default()
                })
                .build()?;
            Ok(
                PreparedSessionGeneration::new(runtime, SessionOptions::default()).bind_generation(
                    move |generation| {
                        stream_for_factory.bind(&generation);
                    },
                ),
            )
        }
    });

    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let old_weak = session.current_generation().downgrade();

    // Fill the tiny 4-byte duplex pipe so the background pump task blocks inside `output.flush().await`.
    rpc_output
        .enqueue(json!({"type":"filler","pad":"0123456789abcdef"}))
        .unwrap();
    tokio::task::yield_now().await;

    // Emit a non-PluginNotice event (`thinking_level_changed`) on generation 0, then reload so
    // generation 0 is retired and its strong Arc drops completely BEFORE the pump drains it.
    session
        .config()
        .set_thinking_level(pi_core::ThinkingLevel::High)
        .await
        .unwrap();
    session.reload().await.unwrap();
    assert!(
        old_weak.upgrade().is_none(),
        "retired generation 0 must be dropped immediately after reload"
    );

    // Drain the duplex output and verify `thinking_level_changed` was NOT silently dropped.
    let first = record(&mut output).await;
    assert_eq!(first["type"], "filler");
    let second = tokio::time::timeout(Duration::from_millis(500), record(&mut output))
        .await
        .expect("thinking_level_changed frame should not be lost after old generation drops");
    assert_eq!(second["type"], "thinking_level_changed");
    assert_eq!(second["level"], "high");

    stream.close();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn prompt_sticky_overrides_apply_permission_model_thinking_and_persist() {
    struct AltProviderPlugin(Arc<pi_test_support::ScriptedProvider>);
    #[pi_provider_core::provider_plugin]
    impl pi_provider_core::ProviderPlugin for AltProviderPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("alt-scripted-provider")
        }
        fn register(
            &self,
            context: &mut pi_provider_core::ProviderRegisterContext<'_>,
        ) -> pi_plugin::Result<()> {
            let mut spec = pi_core::ModelSpec::new("alt", "pro", "Alt Pro", "scripted");
            spec.reasoning = true;
            context.register_provider(self.0.clone())?;
            context.register_model(spec)
        }
    }

    let (connection, mut input, mut output) = connection(16384);
    let bridge = connection.ui_bridge();
    let alt_provider = Arc::new(pi_test_support::ScriptedProvider::new(
        pi_core::ProviderId::new("alt"),
        pi_core::ModelId::new("pro"),
        vec![
            ScriptedTurn::Text("first reply".into()),
            ScriptedTurn::Text("second reply".into()),
        ],
    ));
    let alt_for_factory = Arc::clone(&alt_provider);
    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let alt_for_factory = Arc::clone(&alt_for_factory);
        let bridge = bridge.clone();
        async move {
            let runtime = PiRuntime::builder()
                .provider(ScriptedProviderPlugin::scripted(vec![]))
                .provider(AltProviderPlugin(alt_for_factory))
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "test".into(),
                    ..Default::default()
                })
                .build()?;
            Ok(
                PreparedSessionGeneration::new(runtime, SessionOptions::default()).bind_generation(
                    move |generation| {
                        bridge.bind_generation(&generation);
                    },
                ),
            )
        }
    });
    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let permissions = Arc::new(pi_agent::permissions::InteractivePermissionController::new(
        pi_agent::permissions::OwnerPermissionMode::Default,
        pi_agent::permissions::PermissionRuleSet::default(),
    ));
    let running = tokio::spawn(crate::rpc::run_connection_with_options(
        session.clone(),
        export_html,
        connection,
        std::future::pending::<()>(),
        Some(permissions.clone()),
    ));

    // Send prompt with sticky overrides: permissionMode + model + thinkingLevel.
    input
        .write_all(
            b"{\"id\":\"p1\",\"type\":\"prompt\",\"message\":\"hello\",\"model\":\"alt/pro\",\"thinkingLevel\":\"high\",\"permissionMode\":\"accept-edits\"}\n",
        )
        .await
        .unwrap();
    loop {
        let frame = record(&mut output).await;
        if frame["type"] == "response" {
            assert_eq!(frame["success"], true, "p1 failed unexpectedly: {frame}");
        }
        if frame["type"] == "agent_end" {
            break;
        }
    }

    assert_eq!(
        permissions.mode(),
        pi_agent::permissions::OwnerPermissionMode::AcceptEdits
    );
    let snap = session.snapshot();
    assert_eq!(snap.agent.provider_id.as_str(), "alt");
    assert_eq!(snap.agent.model_id.as_str(), "pro");
    assert_eq!(snap.agent.thinking_level, pi_core::ThinkingLevel::High);

    // Second prompt omits overrides: sticky settings must persist.
    input
        .write_all(b"{\"id\":\"p2\",\"type\":\"prompt\",\"message\":\"again\"}\n")
        .await
        .unwrap();
    loop {
        let frame = record(&mut output).await;
        if frame["type"] == "response" {
            assert_eq!(frame["success"], true, "p1 failed unexpectedly: {frame}");
        }
        if frame["type"] == "agent_end" {
            break;
        }
    }
    assert_eq!(alt_provider.requests().len(), 2);
    assert_eq!(
        permissions.mode(),
        pi_agent::permissions::OwnerPermissionMode::AcceptEdits
    );

    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn prompt_invalid_model_override_fails_without_mutating_permission_mode_or_starting_turn() {
    let (connection, mut input, mut output) = connection(8192);
    let bridge = connection.ui_bridge();
    let (manager, session) = managed_with_turns(
        bridge,
        0,
        vec![ScriptedTurn::Text("must not run".into())],
        None,
    )
    .await;
    let permissions = Arc::new(pi_agent::permissions::InteractivePermissionController::new(
        pi_agent::permissions::OwnerPermissionMode::Default,
        pi_agent::permissions::PermissionRuleSet::default(),
    ));
    let running = tokio::spawn(crate::rpc::run_connection_with_options(
        session.clone(),
        export_html,
        connection,
        std::future::pending::<()>(),
        Some(permissions.clone()),
    ));

    input
        .write_all(
            b"{\"id\":\"p-bad\",\"type\":\"prompt\",\"message\":\"should reject\",\"permissionMode\":\"accept-edits\",\"model\":\"nonexistent/foo\"}\n",
        )
        .await
        .unwrap();
    let resp = record(&mut output).await;
    assert_eq!(resp["id"], "p-bad");
    assert_eq!(resp["success"], false);
    assert_eq!(
        permissions.mode(),
        pi_agent::permissions::OwnerPermissionMode::Default,
        "invalid model override must fail before mutating permissionMode"
    );
    assert!(
        session.context_messages().unwrap().is_empty(),
        "invalid override must fail before starting a turn"
    );

    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn prompt_runtime_model_failure_rolls_back_permission_mode_and_emits_no_change_event() {
    let (connection, mut input, mut output) = connection(8192);
    let bridge = connection.ui_bridge();
    let (manager, session) = managed_with_turns(
        bridge,
        0,
        vec![ScriptedTurn::Text("must not run".into())],
        None,
    )
    .await;

    let permissions = Arc::new(pi_agent::permissions::InteractivePermissionController::new(
        pi_agent::permissions::OwnerPermissionMode::Default,
        pi_agent::permissions::PermissionRuleSet::default(),
    ));
    let running = tokio::spawn(crate::rpc::run_connection_with_options(
        session.clone(),
        export_html,
        connection,
        std::future::pending::<()>(),
        Some(permissions.clone()),
    ));

    // Close the session so `set_thinking_level` fails at runtime after upfront validation passes.
    session.close().await.unwrap();

    input
        .write_all(
            b"{\"id\":\"p-rt-fail\",\"type\":\"prompt\",\"message\":\"should rollback\",\"permissionMode\":\"bypass\",\"thinkingLevel\":\"high\"}\n",
        )
        .await
        .unwrap();

    let mut emitted_perm_change = false;
    loop {
        let frame = record(&mut output).await;
        if frame["type"] == "permission_mode_changed" {
            emitted_perm_change = true;
        }
        if frame["type"] == "response" && frame["id"] == "p-rt-fail" {
            assert_eq!(frame["success"], false);
            break;
        }
    }

    assert_eq!(
        permissions.mode(),
        pi_agent::permissions::OwnerPermissionMode::Default,
        "runtime override failure must roll back permissionMode to Default"
    );
    assert!(
        !emitted_perm_change,
        "failed prompt override must not emit permission_mode_changed"
    );

    input.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn v1_compat_read_input_rejects_oversized_newline_free_frame() {
    let oversized = vec![b'a'; crate::queue::DEFAULT_RPC_QUEUE_MAX_BYTES + 1024];
    let (writer, output_rx) = tokio::io::duplex(4096);
    drop(output_rx);
    let mut connection = RpcConnection::with_reader_and_watermark(
        std::io::Cursor::new(oversized),
        RpcOutput::with_writer(writer),
        crate::events::RPC_EVENT_HIGH_WATERMARK,
    );
    let next = tokio::time::timeout(Duration::from_secs(3), connection.commands.recv())
        .await
        .expect("read_input should settle")
        .expect("read_input should emit an error before closing");
    let err = match next {
        Err(err) => err,
        Ok(_) => panic!("expected V1 read_input to reject oversized newline-free frame with Err"),
    };
    assert!(
        err.contains("RPC frame exceeds maximum size"),
        "unexpected error: {err}"
    );
}
