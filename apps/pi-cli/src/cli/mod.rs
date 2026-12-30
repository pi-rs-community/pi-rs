//! Command-line argument schema, runtime configuration bootstrap, and project-trust resolution.

mod args;
mod bootstrap;
mod trust;

pub use args::{
    AuthCommand, Cli, CliCommand, MemoryCommand, OutputMode, PluginCommand, PluginPublishCommand,
    normalize_pi_arg, split_extension_flags,
};
pub use bootstrap::{
    AppConfig, JsHostExecPlan, PreparedSessionLaunch, ensure_javascript_host_available,
    javascript_host_required, prepare_session_launch, replace_scrubbed_api_key_override,
    resolve_app_config, resolve_ephemeral_mcp_servers, resolve_js_host_exec_plan,
    scrub_api_key_override_env, set_scrubbed_api_key_override,
};
pub(crate) use bootstrap::{
    JS_HOST_EXEC_GUARD_ENV, resolve_mux_js_host_exec_plan, try_exec_js_host,
    try_forward_daemon_argv,
};
pub(crate) use trust::resolve_project_trust;
pub use trust::{
    ResolvedProjectTrust, evaluate_noninteractive_project_trust, resolve_project_trust_with_js_host,
};
