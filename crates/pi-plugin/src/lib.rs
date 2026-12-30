#![forbid(unsafe_code)]

extern crate self as pi_plugin;

#[doc(hidden)]
pub use async_trait::async_trait as __plugin_async_trait;
pub use pi_core::json::{JsonError, JsonErrorKind, JsonKind};
pub use pi_core::{
    AbortError, AbortHandle, AbortSignal, AgentContext, AgentEvent, AnyModelSpec, AssistantMessage,
    AssistantStream, AssistantStreamId, AssistantStreamView, ClassifierAnswer,
    ClassifierBoolCriteria, ClassifierContext, ClassifierModelSpec, ClassifierOptions,
    ClassifierQuestion, ClassifierResult, ConstrainedSampling, ContentBlock, ContentMetadata,
    ContextBudget, ContextCategory, ContextCategoryUsage, ContextRequestUsage, ContextUsageItem,
    CustomMessage, CustomMessageContent, CustomMessageInput, DeferredHandle, DetachHandle,
    DetachSignal, Environment, EnvironmentBuilder, GrammarFormat, ImageContent, ImageModelSpec,
    ImagesContext, ImagesOptions, ImagesResult, Message, ModelCallStopReason, ModelCost,
    ModelCostTier, ModelId, ModelInput, ModelSelection, ModelSpec, ModelType, PluginId,
    PromptContribution, ProviderId, ResponseMetadata, ResponseMetadataPatch, RunId, StopReason,
    StreamEvent, SuspendHandle, SuspendKind, SuspendReason, SuspendSignal, SystemMessage,
    TextContent, TextPhase, ThinkingBudgets, ThinkingContent, ThinkingLevel, ToolCall, ToolCallId,
    ToolExecutionMode, ToolReplay, ToolResult, ToolResultMessage, ToolSchemaStrict, ToolSpec,
    ToolUpdate, Usage, UsageCost, UserMessage, session,
};

mod activity;
mod command;
mod error;
mod plugin;
mod prepare;
mod presentation;
mod prompt;
mod raw_codec;
mod registry;
mod tool;
pub mod ui;
mod unwind;

pub use activity::{
    ActivityId, ActivityLookup, ActivitySnapshot, ActivityStatus, EmptyActivityLookup,
    ISOLATED_PROGRESS_CHANNEL_CAPACITY, IsolatedSessionProgressEvent,
    IsolatedSessionProgressSnapshot, IsolatedSessionProgressSubscription,
    IsolatedToolProgressStatus, IsolatedToolProgressStep,
};
pub use command::{
    Command, CommandCatalogEntry, CommandCompletions, CommandContext, CommandError,
    CommandMetadata, CommandOutcome, CommandSource, CommandSourceInfo, CommandSourceOrigin,
    CommandSourceScope, CommandSpec,
};
pub use error::{CoreError, ProviderError, Result};
pub use pi_macros::plugin;
pub use plugin::{
    AgentActivityOutcome, AgentBeforeSettleEvent, AgentEndEvent, AgentHook, AgentHookInterests,
    AgentPluginContext, AgentSettledEvent, AgentStartEvent, BashOutputSink, BeforeAgentStartEvent,
    BeforeAgentStartPatch, BoundaryCompaction, BoundaryContextPreview, BoundaryResult,
    BoundaryState, CommandContextParts, CommandModelsContext, CommandSessionContext,
    CompactOptions, ContextEvent, ContextHookBatch, ContextParts, ContextPatch, ContextUsage,
    CustomEntryInput, CustomEntryReceipt, DEFAULT_SCOPE_RELOAD_TIMEOUT, DirectCompletionRequest,
    EphemeralCompactionOptions, EphemeralSessionOutcome, EphemeralSessionRequest,
    EphemeralSessionStatus, ForkOptions, ForkPosition, InputContext, InputEvent, InputPatch,
    InputSource, InputStreamingBehavior, IsolatedContextMode, IsolatedFollowUp,
    IsolatedFollowUpReceipt, IsolatedForkPoint, IsolatedMessageDelivery, IsolatedMessageReceipt,
    IsolatedSessionHandle, IsolatedSessionId, IsolatedSessionOptions, IsolatedSessionOutcome,
    IsolatedSessionRequest, IsolatedSessionStop, IsolatedSessionTurnHandle, IsolatedSessionTurnId,
    MessageDelivery, MessageEndEvent, MessageEndPatch, MessageStartEvent, MessageUpdateEvent,
    ModelSelectEvent, ModelSelectSource, ModelsContext, ModelsContextAccess, NavigateTreeOptions,
    NewSessionOptions, NoticeLevel, Plugin, PluginContext, PluginContextEpoch, PluginContextError,
    PluginContextHandle, PluginContextReplacement, PluginContextResult, PluginContextScope,
    PluginDiagnostic, PluginDiagnosticObserver, PluginDiagnosticSink, PluginDiagnosticSubscription,
    PluginDriver, PluginError, PluginHook, PreparedSessionSwitch, PresentationMode, ProviderHook,
    RegisterContext, ReplacedSessionContext, ScopeContext, ScopeContextAccess, ScopedModel,
    SendMessageOptions, SendUserMessageOptions, SessionBeforeCompactEvent,
    SessionBeforeCompactResult, SessionBeforeForkEvent, SessionBeforeForkResult,
    SessionBeforeSwitchEvent, SessionBeforeSwitchResult, SessionBeforeTreeEvent,
    SessionBeforeTreeResult, SessionBoundaryDraft, SessionBoundaryDraftView, SessionBoundaryEvent,
    SessionCompactEvent, SessionCompactFailedEvent, SessionContext, SessionContextAccess,
    SessionDispatchContext, SessionEntryKind, SessionEntryView, SessionExecutionOrigin,
    SessionForkPosition, SessionHook, SessionHookInterests, SessionIdentity,
    SessionInfoChangedEvent, SessionPluginContext, SessionReplacement, SessionShutdownEvent,
    SessionShutdownReason, SessionSnapshot, SessionStartEvent, SessionStartReason,
    SessionSwitchReason, SessionTreeEvent, SessionTreeSummary, SessionTreeWireNode,
    SessionUsageAdjustment, ThinkingLevelSelectEvent, ToolCallBlock, ToolCallEvent, ToolCallPatch,
    ToolCallSuspend, ToolExecutionEndEvent, ToolExecutionStartEvent, ToolExecutionUpdateEvent,
    ToolResultEvent, ToolResultPatch, TreePreparation, TurnEndEvent, TurnStartEvent, UiAppAction,
    UiCommand, UiCompletion, UiContext, UiContextAccess, UiDialogRequest, UiDialogResponse,
    UiFocusTarget, UiHostOperation, UiHostRequest, UiInteraction, UiMouseButton, UiMouseEvent,
    UiMouseEventKind, UiMouseResult, UiMultiSelectAction, UiMultiSelectOption,
    UiMultiSelectRequest, UiMultiSelectResponse, UiNode, UiNodeKind, UiNotification,
    UiOverlayAnchor, UiOverlayMargin, UiOverlayOptions, UiOverlayPosition, UiProductCommand,
    UiRegion, UiRegionBounds, UiRegionPlacement, UiRegionSnapshot, UiShortcut, UiSurfaceArea,
    UiSurfaceCommand, UiSurfaceEvent, UiSurfaceFrame, UiSurfaceSnapshot, UiTone, UiTranscriptItem,
    UiTranscriptRender, UiWidgetPlacement, UnavailablePluginContext, UserBashEvent,
    UserBashOperations, UserBashOverride, UserBashRequest, UserBashResult,
};
pub use prepare::{PrepareContext, PrepareError, PrepareResult};
pub use presentation::{
    FrameStyle, MessagePresentationContext, MessagePresenter, Presentation, PresentationDensity,
    PresentationIconSet, PresentationPreferences, PresentationRegistry, SemanticColor, StatusIcon,
    StyleColor, StyleModifiers, ToolPresentationContext, ToolPresenter, TreeNode, ViewBlock,
    ViewLine, ViewSpan, ViewStyle,
};
pub use prompt::{PromptTransformFn, RenderedSystemPrompt, RunSystemPrompt, SystemPromptResolver};
pub use registry::{FrozenRegistries, RegisteredExtension, RegistriesBuilder};
#[doc(hidden)]
pub use tool::LazyToolCatalog;
pub use tool::{
    DetachedNestedGuard, MAX_TOOL_UPDATE_CHANNEL_CAPACITY, NestedToolExecutor, NestedToolResult,
    PreparedToolLoadout, TerminalPermissionGate, Tool, ToolCapabilities, ToolContext,
    ToolDiscovery, ToolEffect, ToolError, ToolExposure, ToolInfo, ToolLoadout, ToolLoadoutChanges,
    ToolNamespace, ToolOrigin, ToolPermissionEffect, ToolPermissionProfile, ToolSecurityProfile,
    ToolUpdateReceiver, ToolUpdateSink,
};
pub use ui::{UiComponent, UiComponentUpdate, UiComponentWaker};
#[doc(hidden)]
pub use unwind::{catch_async_unwind, catch_sync_unwind, hook_panic_error};

/// Author-facing contracts and callbacks for static and native plugins.
pub mod prelude {
    pub use crate::*;
    pub use async_trait::async_trait;
    pub use pi_core::session::*;
    pub use serde_json::{Value, json};
}
