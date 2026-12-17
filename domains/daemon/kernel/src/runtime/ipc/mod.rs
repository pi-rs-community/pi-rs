//! NDJSON control and live-event streaming IPC over `daemon.sock`.

pub mod client;
pub mod protocol;
#[cfg(unix)]
pub(super) mod server;
#[cfg(all(test, unix))]
mod tests;

pub use client::*;
pub use protocol::*;

#[cfg(not(unix))]
pub(super) fn unsupported_unix_ipc_error() -> crate::DaemonError {
    crate::DaemonError::Io(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "pi daemon Unix domain socket IPC is not supported on this platform yet",
    ))
}
