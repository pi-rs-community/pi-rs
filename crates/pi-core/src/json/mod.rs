//! Raw JSON parsing and static JSON singletons.

mod error;
mod raw;

pub use error::{JsonError, JsonErrorKind, JsonSyntaxCode};
pub use raw::{
    JsonKind, StackSafeValue, deserialize_map_unbounded_str, deserialize_seq_unbounded_str,
    deserialize_unbounded_slice, deserialize_unbounded_str, drop_json_value, empty_raw_object,
    parse_raw_value, raw_value_kind, serialize_json_value_to_vec,
};
