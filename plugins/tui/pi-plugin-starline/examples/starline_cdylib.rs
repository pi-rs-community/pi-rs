//! Native `cdylib` build target for `pi-plugin-starline`.
//!
//! Build with:
//! `cargo check -p pi-plugin-starline --features native --example starline-cdylib`

use pi_contract::prelude::*;
use pi_contract::{
    AgentSettledEvent, AgentStartEvent, MessageEndEvent, MessageEndPatch, ModelSelectEvent,
    SessionBeforeCompactEvent, SessionBeforeCompactResult, SessionCompactEvent,
    SessionCompactFailedEvent, SessionInfoChangedEvent, SessionPluginContext, SessionShutdownEvent,
    SessionStartEvent, SessionTreeEvent, ThinkingLevelSelectEvent, ToolExecutionEndEvent,
};
use pi_plugin_starline::StarlinePlugin;
use pi_tui_sdk::{TuiPlugin, TuiRegisterContext};

struct NativeStarlinePlugin(StarlinePlugin);

#[pi_plugin_manager::native_plugin(factory, ratatui, id = "starline")]
impl Plugin for NativeStarlinePlugin {
    type Options = serde_json::Value;

    fn prepare(context: &PrepareContext, options: Self::Options) -> PrepareResult<Option<Self>> {
        <StarlinePlugin as Plugin>::prepare(context, options).map(|opt| opt.map(Self))
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> Result<()> {
        self.0.register(context)
    }

    async fn session_start(
        &self,
        context: &SessionPluginContext,
        event: &SessionStartEvent,
    ) -> std::result::Result<(), PluginError> {
        self.0.session_start(context, event).await
    }

    async fn session_info_changed(
        &self,
        context: &SessionPluginContext,
        event: &SessionInfoChangedEvent,
    ) -> std::result::Result<(), PluginError> {
        self.0.session_info_changed(context, event).await
    }

    async fn model_select(
        &self,
        context: &SessionPluginContext,
        event: &ModelSelectEvent,
    ) -> std::result::Result<(), PluginError> {
        self.0.model_select(context, event).await
    }

    async fn thinking_level_select(
        &self,
        context: &SessionPluginContext,
        event: &ThinkingLevelSelectEvent,
    ) -> std::result::Result<(), PluginError> {
        self.0.thinking_level_select(context, event).await
    }

    async fn session_before_compact(
        &self,
        context: &SessionPluginContext,
        event: &SessionBeforeCompactEvent,
    ) -> std::result::Result<Option<SessionBeforeCompactResult>, PluginError> {
        self.0.session_before_compact(context, event).await
    }

    async fn session_compact(
        &self,
        context: &SessionPluginContext,
        event: &SessionCompactEvent,
    ) -> std::result::Result<(), PluginError> {
        self.0.session_compact(context, event).await
    }

    async fn session_compact_failed(
        &self,
        context: &SessionPluginContext,
        event: &SessionCompactFailedEvent,
    ) -> std::result::Result<(), PluginError> {
        self.0.session_compact_failed(context, event).await
    }

    async fn session_tree(
        &self,
        context: &SessionPluginContext,
        event: &SessionTreeEvent,
    ) -> std::result::Result<(), PluginError> {
        self.0.session_tree(context, event).await
    }

    async fn session_shutdown(
        &self,
        context: &SessionPluginContext,
        event: &SessionShutdownEvent,
    ) -> std::result::Result<(), PluginError> {
        self.0.session_shutdown(context, event).await
    }

    async fn agent_start(
        &self,
        context: AgentPluginContext,
        event: AgentStartEvent,
    ) -> std::result::Result<(), PluginError> {
        self.0.agent_start(context, event).await
    }

    async fn message_end(
        &self,
        context: AgentPluginContext,
        event: MessageEndEvent,
    ) -> std::result::Result<MessageEndPatch, PluginError> {
        self.0.message_end(context, event).await
    }

    async fn tool_execution_end(
        &self,
        context: AgentPluginContext,
        event: ToolExecutionEndEvent,
    ) -> std::result::Result<(), PluginError> {
        self.0.tool_execution_end(context, event).await
    }

    async fn agent_settled(
        &self,
        context: AgentPluginContext,
        event: AgentSettledEvent,
    ) -> std::result::Result<(), PluginError> {
        self.0.agent_settled(context, event).await
    }
}

impl TuiPlugin for NativeStarlinePlugin {
    fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> Result<()> {
        self.0.register_tui(ctx)
    }
}

#[allow(dead_code)]
fn main() {}
