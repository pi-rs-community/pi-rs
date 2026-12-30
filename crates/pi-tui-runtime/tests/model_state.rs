use std::sync::Arc;

use pi_core::{
    AgentEvent, AssistantMessage, AssistantStream, AssistantStreamId, AssistantStreamView,
    ContentBlock, Message, ModelId, ProviderId, StopReason, StreamEvent, TextContent, Usage,
    UserMessage,
};
use pi_tui_runtime::bottom_pane::BottomPaneView;
use pi_tui_runtime::state::{App, InputHistory, ModalStack, TranscriptScroll};
use pi_tui_runtime::transcript::TranscriptItem;

struct EmptyStreamView;

impl AssistantStreamView for EmptyStreamView {
    fn snapshot(&self) -> Option<AssistantMessage> {
        None
    }
}

#[test]
fn input_history_preserves_draft_and_deduplicates_consecutive_trimmed_entries() {
    let mut history = InputHistory::from_transcript(&[
        TranscriptItem::User("  first prompt  ".into()),
        TranscriptItem::User("first prompt".into()),
        TranscriptItem::User("   ".into()),
        TranscriptItem::User("second prompt".into()),
    ]);
    assert_eq!(history.entries, vec!["first prompt", "second prompt"]);
    assert!(!history.is_browsing());

    assert_eq!(
        history.older("in-progress draft"),
        Some("second prompt".into())
    );
    assert!(history.is_browsing());
    assert_eq!(history.older("second prompt"), Some("first prompt".into()));
    assert_eq!(history.older("first prompt"), Some("first prompt".into()));

    assert_eq!(history.newer(), Some("second prompt".into()));
    assert_eq!(history.newer(), Some("in-progress draft".into()));
    assert!(!history.is_browsing());
    assert_eq!(history.newer(), None);
}

#[test]
fn modal_stack_isolates_per_frame_selection_and_propagates_persistent_selector_prefs() {
    let mut stack = ModalStack::default();
    assert_eq!(stack.active_view(), None);

    stack.push(BottomPaneView::Settings);
    assert_eq!(stack.active_view(), Some(BottomPaneView::Settings));
    stack.selector_mut().query = "settings-filter".into();
    stack.selection_mut().reconcile_len(5);
    stack.selection_mut().select(3);

    stack.push(BottomPaneView::Theme);
    assert_eq!(stack.active_view(), Some(BottomPaneView::Theme));
    assert!(
        stack.selector().query.is_empty(),
        "nested modal push must reset transient filter query"
    );
    assert_eq!(
        stack.selection().borrow().selected(),
        None,
        "nested modal push must start with fresh selection cursor"
    );
    stack.selection_mut().reconcile_len(3);
    stack.selection_mut().select(1);

    assert_eq!(stack.pop(), Some(BottomPaneView::Theme));
    assert_eq!(stack.active_view(), Some(BottomPaneView::Settings));
    assert_eq!(stack.selector().query, "settings-filter");
    assert_eq!(stack.selection().borrow().selected(), Some(3));

    assert_eq!(stack.pop(), Some(BottomPaneView::Settings));
    assert_eq!(stack.active_view(), None);
    assert_eq!(stack.pop(), None);
}

#[test]
fn transcript_scroll_resolves_pending_offsets_and_anchors_top_when_scrolled_away() {
    let mut scroll = TranscriptScroll::new();
    assert!(scroll.is_following_end());
    assert_eq!(scroll.last_max_scroll(), None);

    // Scroll up before first layout measurement stores PendingFromBottom.
    assert!(scroll.scroll_up(5));
    assert!(!scroll.is_following_end());
    assert_eq!(scroll.sync_layout(20), 15);
    assert!(!scroll.is_following_end());

    // Subsequent layout growth keeps viewport pinned at top row 15 instead of jumping to bottom.
    assert_eq!(scroll.sync_layout(30), 15);

    // Scrolling back down to max_scroll re-enables FollowingEnd.
    assert!(scroll.scroll_down(15));
    assert!(scroll.is_following_end());
    assert_eq!(scroll.sync_layout(42), 42);
}

#[test]
fn app_agent_event_reducer_streams_assistant_deltas_and_finalizes_turn() {
    let mut app = App::for_test();
    assert!(!app.session.is_running);

    app.apply_agent_event(AgentEvent::AgentStart);
    assert!(app.session.is_running);
    assert!(app.transcript.awaiting_assistant);

    app.apply_agent_event(AgentEvent::MessageStart {
        message: Message::user(UserMessage::text(
            "explain covering index",
            1_700_000_000_000,
        )),
    });
    let assistant_seed = AssistantMessage {
        duration_ms: None,
        ttft_ms: None,
        thinking_level: None,
        provider_thinking_level: None,
        content: Vec::new(),
        api: "openai-responses".into(),
        provider: ProviderId::new("openai"),
        model: ModelId::new("gpt-4o-mini"),
        response_model: None,
        response_id: None,
        diagnostics: None,
        usage: Usage::default(),
        stop_reason: StopReason::Stop,
        error_message: None,
        deferred: None,
        raw_stop_reason: None,
        end_turn: None,
        timestamp_ms: 1_700_000_000_100,
    };
    app.apply_agent_event(AgentEvent::MessageStart {
        message: Message::assistant(assistant_seed.clone()),
    });
    assert!(!app.transcript.awaiting_assistant);
    assert_eq!(app.transcript.streaming_assistant, Some(1));

    let stream = AssistantStream::new(
        AssistantStreamId::new("stream-1"),
        Arc::new(EmptyStreamView),
    );
    app.apply_agent_event(AgentEvent::MessageUpdate {
        stream,
        update: Arc::new(StreamEvent::TextDelta {
            content_index: 0,
            delta: "Using idx_sessions_top_updated".into(),
        }),
    });
    match &app.transcript.items[1] {
        TranscriptItem::Assistant {
            text, streaming, ..
        } => {
            assert_eq!(text, "Using idx_sessions_top_updated");
            assert!(*streaming);
        }
        other => panic!("expected streaming assistant item, got {other:?}"),
    }

    let mut finalized = assistant_seed;
    finalized.content = vec![ContentBlock::Text(TextContent::new(
        "Using idx_sessions_top_updated.",
    ))];
    app.apply_agent_event(AgentEvent::MessageEnd {
        message: Message::assistant(finalized.clone()),
    });
    app.apply_agent_event(AgentEvent::AgentEnd {
        messages: vec![Message::assistant(finalized)],
    });
    assert!(!app.session.is_running);
    assert_eq!(app.transcript.streaming_assistant, None);
    match &app.transcript.items[1] {
        TranscriptItem::Assistant {
            text, streaming, ..
        } => {
            assert_eq!(text, "Using idx_sessions_top_updated.");
            assert!(!*streaming);
        }
        other => panic!("expected finalized assistant item, got {other:?}"),
    }
}

#[test]
fn app_reducers_stay_pure_in_memory_without_reading_git_or_writing_settings() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dot_git = dir.path().join(".git");
    std::fs::create_dir_all(&dot_git).expect("create .git");
    std::fs::write(dot_git.join("HEAD"), "ref: refs/heads/disk-branch\n").expect("write HEAD");
    let blocker = dir.path().join("settings-blocker");
    std::fs::write(&blocker, "not a directory").expect("write blocker");

    let mut app = App::for_test();
    app.session.cwd = dir.path().to_string_lossy().into_owned();
    app.session.git_branch = Some("in-memory-branch".into());
    app.host.agent_dir = Some(blocker);

    let call_id = pi_core::ToolCallId::new("call-pure-1");
    let raw_args = pi_core::json::parse_raw_value(br#"{"cmd":"status"}"#).expect("raw json");
    app.apply_agent_event(AgentEvent::ToolExecutionStart {
        tool_call_id: call_id.clone(),
        tool_name: "bash".into(),
        args: raw_args,
    });
    app.apply_agent_event(AgentEvent::ToolExecutionEnd {
        tool_call_id: call_id,
        tool_name: "bash".into(),
        result: Arc::new(pi_core::ToolResult::text("ok")),
        is_error: false,
        duration_ms: Some(4),
    });

    app.apply_session_event(pi_session::AgentSessionEvent::BashExecutionStart {
        id: "bash-pure-1".into(),
        command: "git checkout disk-branch".into(),
        exclude_from_context: false,
    });
    app.apply_session_event(pi_session::AgentSessionEvent::BashExecutionEnd {
        id: "bash-pure-1".into(),
        result: None,
        error_message: None,
    });
    app.apply_session_event(pi_session::AgentSessionEvent::ThinkingLevelChanged {
        level: pi_core::ThinkingLevel::Medium,
    });

    assert_eq!(
        app.session.git_branch.as_deref(),
        Some("in-memory-branch"),
        "pure App reducers must not probe .git/HEAD on disk during event reduction"
    );
    assert!(
        app.session.git_branch_dirty,
        "reducer should mark git_branch_dirty for the outer host loop"
    );
    assert!(
        !app.status.starts_with("Failed to save settings:")
            && !app.status.starts_with("Failed to save setting:"),
        "pure App reducers must never touch SettingsManager on disk"
    );

    assert!(app.refresh_git_branch_if_dirty());
    assert_eq!(app.session.git_branch.as_deref(), Some("disk-branch"));
    assert!(!app.session.git_branch_dirty);
}

#[test]
fn agent_settled_flushes_debounced_git_branch_dirty_within_two_second_window() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dot_git = dir.path().join(".git");
    std::fs::create_dir_all(&dot_git).expect("create .git");
    let head_path = dot_git.join("HEAD");
    std::fs::write(&head_path, "ref: refs/heads/main\n").expect("write initial HEAD");

    let mut app = App::for_test();
    app.session.cwd = dir.path().to_string_lossy().into_owned();

    // First tool execution refreshes immediately and starts the 2s mid-turn debounce window.
    let call_1 = pi_core::ToolCallId::new("call-branch-1");
    let raw_args = pi_core::json::parse_raw_value(br#"{"cmd":"git status"}"#).expect("raw json");
    app.apply_agent_event(AgentEvent::ToolExecutionStart {
        tool_call_id: call_1.clone(),
        tool_name: "bash".into(),
        args: raw_args.clone(),
    });
    app.apply_agent_event(AgentEvent::ToolExecutionEnd {
        tool_call_id: call_1,
        tool_name: "bash".into(),
        result: Arc::new(pi_core::ToolResult::text("on main")),
        is_error: false,
        duration_ms: Some(2),
    });
    assert!(app.refresh_git_branch_if_dirty());
    assert_eq!(app.session.git_branch.as_deref(), Some("main"));

    // Second tool switches branch well within the 2s window, then the turn settles immediately.
    std::fs::write(&head_path, "ref: refs/heads/feat/sub-2s-switch\n").expect("switch HEAD");
    let call_2 = pi_core::ToolCallId::new("call-branch-2");
    app.apply_agent_event(AgentEvent::ToolExecutionStart {
        tool_call_id: call_2.clone(),
        tool_name: "bash".into(),
        args: raw_args,
    });
    app.apply_agent_event(AgentEvent::ToolExecutionEnd {
        tool_call_id: call_2,
        tool_name: "bash".into(),
        result: Arc::new(pi_core::ToolResult::text("switched branch")),
        is_error: false,
        duration_ms: Some(2),
    });
    // Mid-turn refresh stays debounced (<2s):
    assert!(!app.refresh_git_branch_if_dirty());
    assert!(app.session.git_branch_dirty);

    // Once the turn settles (`AgentSettled`), the outer loop's `refresh_git_branch_if_dirty` MUST flush!
    app.apply_session_event(pi_session::AgentSessionEvent::AgentSettled { aborted: false });
    assert!(
        app.refresh_git_branch_if_dirty(),
        "AgentSettled must allow immediate flush of pending git_branch_dirty"
    );
    assert_eq!(
        app.session.git_branch.as_deref(),
        Some("feat/sub-2s-switch")
    );
    assert!(!app.session.git_branch_dirty);
}
