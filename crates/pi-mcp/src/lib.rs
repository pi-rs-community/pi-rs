#![forbid(unsafe_code)]

//! Domain-neutral MCP protocol, transport, OAuth, configuration, supervision, and tool projection.
//!
//! [`McpToolSet`] connects caller-supplied configurations without reading local files
//! or registering management commands. Higher-level product management (`/mcp` commands,
//! `McpLibrary`, and session/generation orchestration) lives in `pi-plugin-mcp`.

pub mod auth;
pub mod config;
pub mod projection;
mod runtime;
pub mod supervisor;

pub(crate) use auth::{credential_watch, login};
pub(crate) use config::policy;
pub(crate) use projection::{client, naming, resources, result};
pub(crate) use runtime::{
    client_handler, diagnostics, discovery, http_client, peer, protocol, service, subscription,
    transport, wire,
};

pub use auth::{
    FileMcpCredentialRepository, InMemoryMcpCredentialRepository, McpClientAuth,
    McpCredentialRepository, McpCredentialTransaction, McpOAuthCredentialStore, McpOAuthError,
    McpOAuthRedirect, McpOAuthSignIn, McpOAuthTokens, McpProviderTokenResolver,
};
pub use client::{
    McpAuthorizationRequired, McpConnectionOptions, McpError, McpOAuthClientRegistration,
    McpOAuthConfig, McpOfferedTool, McpProviderAuth, McpServerConfig, McpToolDescriptor,
    McpToolSet, McpTransport, validate_configs,
};
pub use config::policy::{McpExposure, McpServerPolicy};
pub use credential_watch::McpCredentialWatch;
pub use login::{ManualOAuthHost, McpOAuthHost, McpOAuthLoginRequest, McpOAuthPrompt};
pub use supervisor::{
    ConnectionInput, ConnectionInventory, ConnectionReadiness, McpGenerationReadiness,
    McpSupervisor, WeakMcpGenerationReadiness, WeakMcpSupervisor,
};

pub(crate) fn install_default_tls_provider() {
    // Workspace deliberately uses rustls's `ring` provider to avoid native `aws-lc-sys`/cmake builds.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}
