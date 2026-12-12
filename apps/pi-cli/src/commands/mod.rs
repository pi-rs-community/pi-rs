//! Sessionless management subcommands (`auth`, `curator`, `daemon`, `doctor`, `mcp`, `package`, `plugin`).

pub(crate) mod auth;
pub(crate) mod curator;
pub(crate) mod daemon;
pub(crate) mod daemon_ops;
pub(crate) mod daemon_service;
pub(crate) mod daemon_signals;
pub(crate) mod doctor;
pub(crate) mod mcp;
pub(crate) mod mcp_oauth;
pub(crate) mod memory;
pub(crate) mod package;
pub(crate) mod plugin;
