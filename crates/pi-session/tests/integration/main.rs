mod activity;
mod activity_cancellation;
mod async_journal;
mod boundaries;
mod compaction_oracle;
mod compaction_provenance;
mod compaction_recovery;
mod configuration;
mod deferred_tools;
mod environment;
mod event_ring_buffer;
mod generation_freshness;
mod generation_freshness_concurrency;
mod in_run_compaction;
mod isolated_lifecycle;
mod observation;
mod plugin_context;
mod product_hooks;
mod session_api;
mod shared_journal_ownership;
mod shared_snapshots;
mod shutdown_state;
mod system_history;
mod tool_declarations;
mod transcript;
mod unified_plugins;

pub(crate) fn raw_json(value: serde_json::Value) -> std::sync::Arc<serde_json::value::RawValue> {
    pi_test_support::raw_json_value(&value)
}
