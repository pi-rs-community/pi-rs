//! Command-line argument schema, runtime configuration bootstrap, and project-trust resolution.

mod args;
mod bootstrap;
mod trust;

#[cfg(any(test, feature = "test-support"))]
pub use args::normalize_pi_arg;
pub use args::{
    AuthCommand, Cli, CliCommand, MemoryCommand, OutputMode, PluginCommand, PluginPublishCommand,
    split_extension_flags,
};
pub use bootstrap::{
    AppConfig, ensure_javascript_host_available, prepare_session_launch,
    replace_scrubbed_api_key_override, resolve_app_config, resolve_js_host_exec_plan,
    scrub_api_key_override_env, set_scrubbed_api_key_override,
};
pub(crate) use bootstrap::{
    JS_HOST_EXEC_GUARD_ENV, resolve_mux_js_host_exec_plan, try_exec_js_host,
    try_forward_daemon_argv,
};
#[cfg(any(test, feature = "test-support"))]
pub use bootstrap::{
    JsHostExecPlan, PreparedSessionLaunch, javascript_host_required, resolve_ephemeral_mcp_servers,
};
#[cfg(any(test, feature = "test-support"))]
pub use trust::ResolvedProjectTrust;
pub(crate) use trust::resolve_project_trust;
pub use trust::{evaluate_noninteractive_project_trust, resolve_project_trust_with_js_host};
