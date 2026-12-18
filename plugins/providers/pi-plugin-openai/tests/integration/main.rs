mod responses_history;
mod responses_reasoning;
mod responses_requests;

pub(crate) fn raw(value: serde_json::Value) -> std::sync::Arc<serde_json::value::RawValue> {
    pi_core::json::parse_raw_value(&serde_json::to_vec(&value).unwrap()).unwrap()
}

pub(crate) fn value(raw: &serde_json::value::RawValue) -> serde_json::Value {
    serde_json::from_str(raw.get()).unwrap()
}
