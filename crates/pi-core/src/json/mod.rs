//! Raw JSON parsing and static JSON singletons.

mod error;
mod raw;

pub use error::{JsonError, JsonErrorKind, JsonSyntaxCode};
pub use raw::{JsonKind, empty_raw_object, parse_raw_value, raw_value_kind};
