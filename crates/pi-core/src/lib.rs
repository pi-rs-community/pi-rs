#![forbid(unsafe_code)]
mod abort;
mod agent_context;
mod assistant_stream;
mod context_usage;
mod detach;
mod environment;
mod events;
mod ids;
pub mod json;
mod message;
mod model;
mod model_operations;
mod serde_support;
pub mod session;
mod stream;
mod suspend;
mod tool;
mod usage;
pub use abort::{AbortError, AbortHandle, AbortSignal};
pub use agent_context::AgentContext;
pub use assistant_stream::{AssistantStream, AssistantStreamId, AssistantStreamView};
pub use context_usage::{
    ContextBudget, ContextCategory, ContextCategoryUsage, ContextRequestUsage, ContextUsageItem,
    PromptContribution,
};
pub use detach::{DetachHandle, DetachSignal};
pub use environment::{Environment, EnvironmentBuilder};
pub use events::AgentEvent;
pub use ids::{ModelId, PluginId, ProviderId, RunId, ToolCallId};
pub use message::{
    AssistantMessage, ContentBlock, CustomMessage, CustomMessageContent, CustomMessageInput,
    DeferredHandle, ImageContent, Message, SystemMessage, TextContent, TextPhase, ThinkingContent,
    ToolCall, ToolResultMessage, UserMessage,
};
pub use model::{
    ModelCost, ModelCostTier, ModelImageInputLimits, ModelImageResizeOptions, ModelInput,
    ModelInputLimits, ModelPromptCache, ModelSamplingParamsByThinkingLevel, ModelSelection,
    ModelSpec, ResponseMetadata, StopReason, ThinkingBudgets, ThinkingLevel,
};
pub use model_operations::{
    AnyModelSpec, ClassifierAnswer, ClassifierAnswers, ClassifierBoolCriteria, ClassifierContext,
    ClassifierModelSpec, ClassifierOptions, ClassifierQuestion, ClassifierResult, ImageModelSpec,
    ImagesContext, ImagesOptions, ImagesResult, ModelCallStopReason, ModelType,
};
pub use stream::{ContentMetadata, ResponseMetadataPatch, StreamEvent};
pub use suspend::{SuspendHandle, SuspendKind, SuspendReason, SuspendSignal};
pub use tool::{
    ConstrainedSampling, GrammarFormat, ToolDeclaration, ToolExecutionMode, ToolReference,
    ToolReplay, ToolResult, ToolSchemaStrict, ToolSpec, ToolUpdate,
};
pub use usage::{Usage, UsageCost};

#[cfg(test)]
mod layout_tests {
    use std::mem::size_of;

    use crate::{AgentEvent, ContentBlock, Message, ModelSpec, StreamEvent, session::SessionEntry};

    #[test]
    fn hot_core_types_stay_compact() {
        assert!(
            size_of::<StreamEvent>() <= 64,
            "StreamEvent grew to {} bytes",
            size_of::<StreamEvent>()
        );
        assert!(
            size_of::<SessionEntry>() <= 48,
            "SessionEntry grew to {} bytes",
            size_of::<SessionEntry>()
        );
        assert!(
            size_of::<Message>() <= 24,
            "Message grew to {} bytes",
            size_of::<Message>()
        );
        assert!(
            size_of::<ContentBlock>() <= 64,
            "ContentBlock grew to {} bytes",
            size_of::<ContentBlock>()
        );
        assert!(
            size_of::<AgentEvent>() <= 80,
            "AgentEvent grew to {} bytes",
            size_of::<AgentEvent>()
        );
        assert!(
            size_of::<ModelSpec>() <= 328,
            "ModelSpec grew to {} bytes",
            size_of::<ModelSpec>()
        );
    }
}
