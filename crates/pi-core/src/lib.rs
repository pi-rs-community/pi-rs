#![forbid(unsafe_code)]
mod abort;
mod agent_context;
mod assistant_stream;
pub mod browser;
mod context_usage;
mod detach;
mod environment;
mod events;
pub mod frontmatter;
pub mod fs_lock;
pub mod glob_overrides;
mod ids;
pub mod json;
mod message;
mod model;
mod model_operations;
pub mod path;
mod serde_support;
pub mod session;
mod stream;
mod suspend;
pub mod temp_artifacts;
pub mod time;
mod tool;
mod usage;
pub mod xml;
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
pub use ids::{IntoIdStr, ModelId, PluginId, ProviderId, RunId, ToolCallId};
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
pub use temp_artifacts::TempArtifactScope;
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

    #[test]
    fn core_id_clone_shares_arc_storage_and_none_signals_share_singleton() {
        use std::borrow::Borrow;
        use std::sync::Arc;

        let tool_id = crate::ToolCallId::from("call_123");
        let cloned = tool_id.clone();
        assert!(std::ptr::eq(
            tool_id.as_str().as_ptr(),
            cloned.as_str().as_ptr()
        ));
        let borrowed: &str = tool_id.borrow();
        assert_eq!(borrowed, "call_123");
        assert_eq!(tool_id.as_ref(), "call_123");

        let plugin_id = crate::PluginId::from(String::from("skills"));
        assert!(std::ptr::eq(
            plugin_id.as_str().as_ptr(),
            plugin_id.clone().as_str().as_ptr()
        ));

        assert!(crate::SuspendSignal::none().ptr_eq(&crate::SuspendSignal::none()));
        assert!(crate::DetachSignal::none().ptr_eq(&crate::DetachSignal::none()));
        assert!(Arc::ptr_eq(
            crate::json::empty_raw_object(),
            crate::json::empty_raw_object()
        ));
        assert_eq!(crate::json::empty_raw_object().get(), "{}");
    }

    #[test]
    fn absorbed_xml_glob_overrides_and_frontmatter_work_without_serde_yaml() {
        use serde::Deserialize;
        use std::path::Path;

        assert_eq!(
            crate::xml::escape_xml("plain<&>\"'text"),
            "plain&lt;&amp;&gt;&quot;&apos;text"
        );
        assert!(crate::time::unix_timestamp_ms() > 0);
        assert_eq!(crate::path::slash_path(r"a\b\c"), "a/b/c");

        let matcher = crate::glob_overrides::GlobOverrideMatcher::compile(&[
            "!skills/*".to_string(),
            "+skills/calendar".to_string(),
        ])
        .expect("compile glob override matcher");
        let base = Path::new("/project/.pi");
        assert!(matcher.is_enabled_by_overrides(
            Path::new("/project/.pi/skills/calendar/SKILL.md"),
            base,
            true,
        ));
        assert!(!matcher.is_enabled_by_overrides(
            Path::new("/project/.pi/skills/deploy/SKILL.md"),
            base,
            true,
        ));

        #[derive(Debug, Deserialize, PartialEq, Eq)]
        struct DemoHeader {
            name: Option<String>,
            description: Option<String>,
            #[serde(default)]
            tags: Vec<String>,
        }

        let doc = crate::frontmatter::parse_frontmatter::<DemoHeader>(
            "\u{feff}---\r\nname: \"demo\"\r\ndescription: |\r\n  line one\r\n  line two\r\ntags: [alpha, beta]\r\n---\r\n\r\nBody\r\n",
        )
        .expect("parse frontmatter without serde_yaml");
        assert_eq!(doc.status, crate::frontmatter::FrontmatterStatus::Present);
        assert_eq!(
            doc.frontmatter,
            Some(DemoHeader {
                name: Some("demo".to_string()),
                description: Some("line one\nline two\n".to_string()),
                tags: vec!["alpha".to_string(), "beta".to_string()],
            })
        );
        assert_eq!(doc.body, "Body");
    }
}
