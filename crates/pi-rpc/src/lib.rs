//! External interoperability adapters for the Pi session runtime.
//!
//! This crate owns Pi's stdin/stdout RPC protocol and its shared JSON event
//! projection. ACP is a sibling adapter in `pi-acp`; both depend on the same
//! protocol-neutral session runtime rather than depending on each other.

#![warn(unreachable_pub)]

pub mod codegen;
mod connection;
mod events;
pub mod json_wire;
pub mod jsonrpc;
mod output;
#[cfg(unix)]
pub use output::NonblockingSafeFdWriter;
pub mod queue;
mod raw_frame;
pub mod rpc;
pub mod schema;
pub mod ui;
pub mod v1_compat;
