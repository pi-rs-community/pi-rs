//! Raw JSON parsing and static JSON singletons.

mod error;
mod raw;

pub use error::{JsonError, JsonErrorKind, JsonSyntaxCode};
pub(crate) use raw::deserialize_map_unbounded_str;
pub use raw::{
    JsonKind, MAX_JSON_DEPTH, deserialize_unbounded_slice, deserialize_unbounded_str,
    empty_raw_object, parse_raw_value, raw_value_kind,
};
