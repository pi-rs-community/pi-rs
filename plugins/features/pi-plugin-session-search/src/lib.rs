#![forbid(unsafe_code)]
#![warn(unreachable_pub)]

//! Orthogonal 4-shape FTS5 `session_search` plugin backed directly by `pi-session-sqlite`.
//!
//! Design properties:
//! - Indexes **only** top-level `SessionExecutionOrigin::User` sessions (`isolated_parent_key IS NULL`)
//!   incrementally using per-session sequence watermarks `(session_id, last_seq)` read from
//!   `sessions.db` in read-only WAL mode (zero duplicate `.jsonl` scanning, zero lock contention).
//! - Zero blocking work in `before_agent_start`; incremental sync runs on demand in
//!   `spawn_blocking` when `session_search` executes.
//! - Orthogonally available across Wiki, Hermes, and memory-disabled modes.

mod index;
mod tool;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_contract::{Plugin, RegisterContext};
use pi_core::PluginId;

pub use index::{
    SearchError, SessionBrowseRow, SessionDiscoveryHit, SessionMessageView, SessionQuery,
    SessionQueryResult, SessionSearchIndex, SessionSearchStats, parse_role_filter,
};
pub use tool::{SESSION_SEARCH_TOOL_NAME, SessionSearchPresenter, SessionSearchTool};

pub const SESSION_SEARCH_PLUGIN_ID: &str = "session-search";

/// Standalone session-search plugin registering the 4-shape `session_search` tool.
#[derive(Clone)]
pub struct SessionSearchPlugin {
    index: Arc<SessionSearchIndex>,
}

impl SessionSearchPlugin {
    pub const PLUGIN_ID: &'static str = SESSION_SEARCH_PLUGIN_ID;

    /// Constructs a plugin reading `<agent_dir>/sessions.db` (read-only WAL) and maintaining
    /// its incremental FTS5 sidecar at `<agent_dir>/cache/session-search-fts.db`.
    pub fn from_agent_dir(agent_dir: impl AsRef<Path>) -> Self {
        let agent_dir = agent_dir.as_ref();
        Self::new(
            agent_dir.join("sessions.db"),
            agent_dir.join("cache").join("session-search-fts.db"),
        )
    }

    pub fn new(sessions_db_path: PathBuf, fts_db_path: PathBuf) -> Self {
        Self {
            index: Arc::new(SessionSearchIndex::new(sessions_db_path, fts_db_path)),
        }
    }

    pub fn index(&self) -> &Arc<SessionSearchIndex> {
        &self.index
    }
}

#[pi_contract::plugin]
impl Plugin for SessionSearchPlugin {
    fn id(&self) -> PluginId {
        PluginId::new(SESSION_SEARCH_PLUGIN_ID)
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
        context.register_tool(Arc::new(SessionSearchTool::new(Arc::clone(&self.index))))?;
        context.register_tool_presenter(Arc::new(SessionSearchPresenter));
        Ok(())
    }
}
