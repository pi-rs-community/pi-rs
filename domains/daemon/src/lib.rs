#![forbid(unsafe_code)]
#![warn(unreachable_pub)]

//! Always-On Daemon domain (`pi-daemon`), composing the domain-neutral
//! [`pi_daemon_kernel`] primitives with the [`pi_coding`] host runner,
//! lazy Git worktrees, and unattended tool confinement.

pub mod host;

pub use host::{
    ActiveDaemonSessionInfo, CodingDaemonSessionRunner, CodingTimerSource,
    DEFAULT_DAEMON_SESSION_IDLE_TTL, DaemonClaimOutcome, DaemonSessionRunner, DreamRunRequest,
    ManagedWorktree, ManagedWorktreeService, WORKSPACE_ENTER_TOOL_NAME, WikiDreamActionResult,
    WikiDreamStatusSnapshot, WorkspaceEnterMode, WorkspaceEnterTool, apply_staging_run_in_store,
    auto_classifier_config_from_settings, build_wiki_status_snapshot, discard_staging_run_in_store,
    permission_config_from_settings, rollback_wiki_in_store, run_offline_wiki_dream,
    run_offline_wiki_dream_with_active_sessions,
};
pub use pi_daemon_kernel::*;
