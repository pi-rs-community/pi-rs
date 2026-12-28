//! Pi's bounded HTTP framing and SSE decoding backend.
//!
//! HTTP status precedes RPC decoding. This backend never refreshes, replays, negotiates,
//! or schedules.
mod backend;
mod raw;
mod sse;

pub(crate) use backend::{
    ByteDeleteRequest, BytePostRequest, ByteStreamRequest, HttpBackendError, HttpMetadata,
    HttpStream as RawHttpStream, shared_tls_config,
};
pub(crate) use raw::{RawHttpClient, RawHttpError, RawPostResponse};
#[cfg(test)]
pub(crate) use sse::bounded_chunks as bounded_sse_chunks;
pub(crate) use sse::{SseError, SseFrame};

#[cfg(test)]
mod tests;
