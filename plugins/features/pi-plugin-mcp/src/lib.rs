#![forbid(unsafe_code)]

//! First-party MCP feature plugin and session/generation orchestration.
//!
//! Built on top of [`pi_mcp`], [`McpLibrary`] manages scoped local `mcp.json` configuration
//! and prepares a plugin with discovered tools plus `/mcp`, using the caller's trust decision.
//! The `session` subsystem binds MCP supervision, credential snapshots, tool-selection
//! readers, and dynamic JS extension overlays to `pi-session` generations.

mod library;
mod plugin;
pub mod session;

pub use library::{
    McpDocument, McpExtensionServerDefinition, McpInspection, McpLibrary, McpScope,
    McpServerDefinition, McpServerReadiness, McpServerReport, McpServerRow, McpServerState,
    PreparedMcpGeneration,
};
pub use session::{
    DynamicMcpCandidate, DynamicMcpPreparation, DynamicMcpRegistry, McpCredentialSnapshot,
    McpProviderCredentialSourceFactory, McpServerOverlayMutation, McpSessionCache,
    McpToolSelectionBinding, PreparedMcpSessionGeneration, ProgrammaticMcpInput,
    build_mcp_client_auth, filtered_restored_mcp_selection, prepare_programmatic_mcp,
    programmatic_mcp_client_auth, supervise_mcp_library,
};
