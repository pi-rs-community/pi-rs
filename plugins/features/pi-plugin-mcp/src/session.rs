//! Pure programmable MCP session supervision, credential baselines, and dynamic server overlays.

mod auth;
mod cache;
mod dynamic;
mod prepare;

pub use auth::{
    McpCredentialSnapshot, McpProviderCredentialSourceFactory, build_mcp_client_auth,
    programmatic_mcp_client_auth,
};
pub use cache::{McpSessionCache, McpToolSelectionBinding};
pub use dynamic::{
    DynamicMcpCandidate, DynamicMcpPreparation, DynamicMcpRegistry, McpServerOverlayMutation,
};
pub use prepare::{
    PreparedMcpSessionGeneration, ProgrammaticMcpInput, filtered_restored_mcp_selection,
    prepare_programmatic_mcp, supervise_mcp_library,
};
