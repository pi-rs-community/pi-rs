//! Sessionless management subcommands (`auth`, `curator`, `daemon`, `doctor`, `mcp`, `package`, `plugin`).

pub(crate) mod auth;
pub(crate) mod curator;
#[cfg(feature = "daemon")]
pub(crate) mod daemon;
#[cfg(feature = "daemon")]
pub(crate) mod daemon_ops;
#[cfg(feature = "daemon")]
pub(crate) mod daemon_service;
#[cfg(feature = "daemon")]
pub(crate) mod daemon_signals;
#[cfg(feature = "daemon")]
pub(crate) mod qr;
pub(crate) mod doctor;
pub(crate) mod mcp;
pub(crate) mod mcp_oauth;
pub(crate) mod memory;
pub(crate) mod package;
pub(crate) mod plugin;
