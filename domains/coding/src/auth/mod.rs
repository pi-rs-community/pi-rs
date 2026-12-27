//! Coding-product disk credential store (`auth.json`), JavaScript OAuth extensions,
//! interactive OAuth/login flows, native MCP OAuth host, and settings-aware auth readiness wrapper.

mod check;
mod file_store;
mod js_oauth;
mod login;
mod mcp_oauth;

pub use check::check_auth;
pub(crate) use file_store::FileCredentialRepository;
pub use file_store::{modify_credentials, read_credentials, read_stored_credential};
pub(crate) use js_oauth::{CodingProviderAuthAccess, JsOAuthCredentialSource};
pub use login::{
    AuthPrompter, AuthProviderInfo, is_oauth_authenticated, login_provider_catalog,
    logout_provider_catalog, oauth_supported, oauth_supported_in, open_browser, provider_catalog,
    radius_oauth_gateway, run_amazon_bedrock_auth_with, run_cloudflare_auth_with,
    run_google_vertex_auth_with, run_login_with_prompter, run_logout, run_provider_oauth_with,
    validate_environment_value, validate_provider_id,
};
pub use mcp_oauth::NativeMcpOAuthHost;
