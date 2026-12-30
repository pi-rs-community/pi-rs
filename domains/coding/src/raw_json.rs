//! Shared recursion-limit-disabled RawValue JSON helpers.

use std::sync::Arc;

use serde::{Serialize, de::DeserializeOwned};
use serde_json::value::RawValue;

pub(crate) fn parse_raw_json<T: DeserializeOwned>(raw: &RawValue) -> Result<T, String> {
    pi_core::json::deserialize_unbounded_str(raw.get()).map_err(|error| error.to_string())
}

pub(crate) fn encode_raw_json<T: Serialize>(value: &T) -> Result<Arc<RawValue>, String> {
    serde_json::value::to_raw_value(value)
        .map(Arc::from)
        .map_err(|error| error.to_string())
}
