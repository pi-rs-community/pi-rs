#![deny(unsafe_op_in_unsafe_fn)]

//! Stable C-ABI v1 native plugin SDK surface, wire protocol, and guest FFI bridge.

pub mod cabi_guest;
pub mod wire;

pub use pi_plugin_abi::{
    C_RESULT_ABORTED, C_RESULT_ERROR, C_RESULT_INVALID_OPTIONS, C_RESULT_NONE, C_RESULT_OK,
    C_RESULT_PANIC, CAbortSignal, COwnedBuffer, CResult, CSlice, CStreamSink, FfiContext,
    FfiFuture, FfiPoll, FfiWaker, FfiWakerVTable, HostVTableV1, PI_C_ABI_VERSION_V1,
    PI_PLUGIN_VTABLE_SYMBOL, PluginKindV1, PluginVTableFnV1, PluginVTableV1,
};

use pi_contract::PrepareError;
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
pub use serde_json::Value as PluginOptionsValue;

/// Stable C-ABI v1 plugin contract version (`1`).
pub const NATIVE_PLUGIN_ABI_VERSION: u32 = PI_C_ABI_VERSION_V1;

/// Plugin kind discriminant shared across `PluginVTableV1` and host loader APIs.
pub type NativePluginKind = PluginKindV1;

pub fn decode_plugin_options<T: DeserializeOwned>(
    options: &PluginOptionsValue,
) -> Result<T, PrepareError> {
    serde_json::from_value(options.clone())
        .map_err(|error| PrepareError::InvalidOptions(error.to_string()))
}

pub fn ensure_empty_plugin_options(options: &PluginOptionsValue) -> Result<(), PrepareError> {
    if options.is_null() || options.as_object().is_some_and(serde_json::Map::is_empty) {
        Ok(())
    } else {
        Err(PrepareError::InvalidOptions(
            "this plugin does not accept options".to_string(),
        ))
    }
}

pub fn plugin_options_schema<T: JsonSchema>() -> String {
    serde_json::to_string(&schemars::schema_for!(T))
        .expect("a generated plugin options schema must serialize")
}

pub fn empty_plugin_options_schema() -> String {
    r#"{"type":"object","additionalProperties":false}"#.to_string()
}
