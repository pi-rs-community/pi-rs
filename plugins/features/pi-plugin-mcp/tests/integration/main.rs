mod auth;
mod config_values;
#[cfg(unix)]
mod diagnostics;
mod entry_points;
mod management_auth;
mod resources;

pub(crate) fn raw_json(value: serde_json::Value) -> std::sync::Arc<serde_json::value::RawValue> {
    std::sync::Arc::from(
        serde_json::value::to_raw_value(&value).expect("test values serialize as JSON"),
    )
}
