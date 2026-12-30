//! Pure in-memory Pi v4 JSONL codec (zero filesystem I/O).

use std::io::Write;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::state::SessionState;
use crate::{
    AgentMessage, HistoryError, LaneRecord, LaneRecordEntry, ProvisionedEntry,
    SESSION_SCHEMA_VERSION, SessionDocument, SessionEntry, SessionFact, SessionHeader,
    SessionMutation, SessionRecord, SessionTranscript, SharedSessionEntry,
};

const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const PARALLEL_REPLAY_MIN_BYTES: usize = 256 * 1024;
const PARALLEL_REPLAY_MIN_MUTATIONS: usize = 512;
const PARALLEL_REPLAY_MAX_WORKERS: usize = 12;
const PARALLEL_REPLAY_TILE_SIZE: usize = 128;

/// Repair needed on a JSONL byte stream after decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonlTailRepair {
    None,
    AppendNewline,
    TruncateTo(usize),
}

/// Replayed in-memory session state produced by [`decode_jsonl_bytes`].
pub struct DecodedSessionState {
    pub(crate) state: SessionState,
}

impl DecodedSessionState {
    pub fn into_state(self) -> SessionState {
        self.state
    }

    pub fn as_state(&self) -> &SessionState {
        &self.state
    }
}

impl std::fmt::Debug for DecodedSessionState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DecodedSessionState")
            .field("sequence", &self.state.sequence())
            .finish()
    }
}

/// Complete decoded result of a Pi v4 JSONL byte stream.
#[derive(Debug)]
pub struct DecodedJsonl {
    pub header: SessionHeader,
    pub state: DecodedSessionState,
    pub tail_repair: JsonlTailRepair,
}

impl DecodedJsonl {
    /// Materializes a [`SessionDocument`] snapshot from the decoded stream.
    pub fn into_document(self) -> SessionDocument {
        self.state.state.document(&self.header)
    }

    /// Consumes the decoded stream and returns its replayed [`SessionState`].
    pub fn into_state(self) -> SessionState {
        self.state.state
    }

    /// Consumes the decoded stream into its header, replayed state, and tail-repair action.
    pub fn into_parts(self) -> (SessionHeader, SessionState, JsonlTailRepair) {
        (self.header, self.state.state, self.tail_repair)
    }

    /// Converts the decoded stream into a [`crate::LoadedSessionJournal`] without
    /// re-encoding or re-parsing JSONL lines.
    pub fn into_loaded(self, modified_at_ms: Option<f64>) -> crate::LoadedSessionJournal {
        let mutations = self.state.state.mutations();
        crate::LoadedSessionJournal {
            header: self.header,
            mutations,
            modified_at_ms,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum MutationKind {
    Entry,
    Record,
    Lane,
    Fact,
}

#[derive(Deserialize)]
struct MutationHead {
    kind: MutationKind,
}

#[derive(Deserialize)]
struct EntryHead {
    #[serde(rename = "type")]
    entry_type: crate::SessionEntryType,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EntryMutationFields {
    seq: u64,
    #[serde(
        default,
        deserialize_with = "crate::types::strict_optional::deserialize"
    )]
    lane: Option<String>,
    id: String,
    #[serde(
        rename = "parentId",
        deserialize_with = "crate::types::required_nullable::deserialize"
    )]
    parent_id: Option<String>,
    #[serde(rename = "timestamp", with = "crate::types::iso_timestamp_ms")]
    timestamp_ms: i64,
}

#[derive(Deserialize)]
struct RecordHead {
    #[serde(rename = "type")]
    record_type: crate::LaneRecordType,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RecordMutationFields {
    id: String,
    seq: u64,
    lane: String,
    #[serde(rename = "timestamp", with = "crate::types::iso_timestamp_ms")]
    timestamp_ms: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProvisionedEntryHead {
    id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum UsageCause {
    Assistant,
    Compaction,
    BranchSummary,
    DeferredFetch,
    Tool,
    Hook,
    Adjustment,
}

#[derive(Deserialize)]
struct UsageHead {
    cause: UsageCause,
    usage: crate::SessionUsage,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AttemptUsageFields {
    run_id: String,
    entry_id: String,
    attempt: u32,
    stop_reason: crate::SessionStopReason,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolUsageFields {
    run_id: String,
    entry_id: String,
    tool_call_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HookUsageFields {
    run_id: String,
    entry_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AdjustmentUsageFields {
    #[serde(default)]
    run_id: Option<String>,
    #[serde(default)]
    entry_id: Option<String>,
    #[serde(default)]
    details: Option<Arc<RawValue>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OperationStartedFields {
    source_leaf_id: Option<String>,
    intent: Arc<RawValue>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunIntentFields {
    original_prompt: Vec<AgentMessage>,
    initial_messages: Vec<Arc<RawValue>>,
    #[serde(default)]
    system_prompt_override: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_raw_object")]
    resume_data: Option<Arc<RawValue>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CompactionIntentFields {
    #[serde(default)]
    custom_instructions: Option<String>,
    result_entry_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NavigationIntentFields {
    target_id: Option<String>,
    summarize: bool,
    #[serde(default)]
    custom_instructions: Option<String>,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    summary_entry_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AbortRequestedFields {
    run_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OperationFinishedFields {
    run_id: String,
    outcome: crate::OperationOutcome,
    #[serde(default)]
    error: Option<crate::OperationError>,
    #[serde(default)]
    suspend_reason: Option<pi_core::SuspendReason>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StepAttemptFields {
    run_id: String,
    step: crate::StepKind,
    attempt: u32,
    result_entry_id: String,
    #[serde(default)]
    compaction_reason: Option<crate::CompactionReason>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolStartedFields {
    run_id: String,
    assistant_entry_id: String,
    tool_index: usize,
    tool_call_id: String,
    tool_name: String,
    #[serde(deserialize_with = "deserialize_raw_object")]
    effective_args: Arc<RawValue>,
    result_entry_id: String,
    replay: crate::ToolReplay,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct QueueEnqueuedFields {
    queue: crate::QueueKind,
    #[serde(default)]
    run_id: Option<String>,
    target: Arc<RawValue>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct QueueCancelledFields {
    #[serde(default)]
    run_id: Option<String>,
    entry_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WriteDeferredFields {
    run_id: String,
    target: Arc<RawValue>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RecoveryAttemptFields {
    run_id: pi_core::RunId,
    #[serde(default)]
    anchor_seq: Option<u64>,
    attempt: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CacheWarmFields {
    #[serde(default)]
    provider: Option<pi_core::ProviderId>,
    model: pi_core::ModelId,
    saved_usd: f64,
    usage: pi_core::Usage,
}

fn deserialize_raw<T>(raw: &RawValue) -> Result<T, serde_json::Error>
where
    T: serde::de::DeserializeOwned,
{
    deserialize_shallow(raw.get().as_bytes())
}

fn deserialize_optional_raw_object<'de, D>(
    deserializer: D,
) -> Result<Option<Arc<RawValue>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<Arc<RawValue>>::deserialize(deserializer)?
        .map(validate_raw_object)
        .transpose()
}

fn deserialize_raw_object<'de, D>(deserializer: D) -> Result<Arc<RawValue>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    validate_raw_object(Arc::<RawValue>::deserialize(deserializer)?)
}

fn validate_raw_object<E>(value: Arc<RawValue>) -> Result<Arc<RawValue>, E>
where
    E: serde::de::Error,
{
    if pi_core::json::raw_value_kind(&value) != pi_core::json::JsonKind::Object {
        return Err(E::custom("expected a JSON object"));
    }
    Ok(value)
}

fn decode_session_entry(raw: &RawValue) -> Result<SessionEntry, serde_json::Error> {
    let head: EntryHead = deserialize_raw(raw)?;
    match head.entry_type {
        crate::SessionEntryType::Message => deserialize_raw(raw).map(SessionEntry::Message),
        crate::SessionEntryType::CustomMessage => {
            deserialize_raw(raw).map(SessionEntry::CustomMessage)
        }
        crate::SessionEntryType::ModelChange => deserialize_raw(raw).map(SessionEntry::ModelChange),
        crate::SessionEntryType::ThinkingLevelChange => {
            deserialize_raw(raw).map(SessionEntry::ThinkingLevelChange)
        }
        crate::SessionEntryType::ActiveToolsChange => {
            deserialize_raw(raw).map(SessionEntry::ActiveToolsChange)
        }
        crate::SessionEntryType::Compaction => deserialize_raw(raw).map(SessionEntry::Compaction),
        crate::SessionEntryType::BranchSummary => {
            deserialize_raw(raw).map(SessionEntry::BranchSummary)
        }
        crate::SessionEntryType::Custom => deserialize_raw(raw).map(SessionEntry::Custom),
        crate::SessionEntryType::ContextEdit => deserialize_raw(raw).map(SessionEntry::ContextEdit),
    }
}

fn decode_provisioned_entry(raw: &RawValue) -> Result<ProvisionedEntry, serde_json::Error> {
    let head: ProvisionedEntryHead = deserialize_raw(raw)?;
    Ok(ProvisionedEntry {
        id: head.id,
        entry: Arc::new(decode_session_entry(raw)?),
    })
}

fn decode_operation_intent(raw: &RawValue) -> Result<crate::OperationIntent, serde_json::Error> {
    #[derive(Deserialize)]
    struct Head {
        kind: crate::OperationKind,
    }

    match deserialize_raw::<Head>(raw)?.kind {
        crate::OperationKind::Run => {
            let fields: RunIntentFields = deserialize_raw(raw)?;
            let initial_messages = fields
                .initial_messages
                .iter()
                .map(|message| decode_provisioned_entry(message))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(crate::OperationIntent::Run {
                original_prompt: fields.original_prompt,
                initial_messages,
                system_prompt_override: fields.system_prompt_override,
                resume_data: fields.resume_data,
            })
        }
        crate::OperationKind::Compaction => {
            let fields: CompactionIntentFields = deserialize_raw(raw)?;
            Ok(crate::OperationIntent::Compaction {
                custom_instructions: fields.custom_instructions,
                result_entry_id: fields.result_entry_id,
            })
        }
        crate::OperationKind::Navigation => {
            let fields: NavigationIntentFields = deserialize_raw(raw)?;
            Ok(crate::OperationIntent::Navigation {
                target_id: fields.target_id,
                summarize: fields.summarize,
                custom_instructions: fields.custom_instructions,
                label: fields.label,
                summary_entry_id: fields.summary_entry_id,
            })
        }
    }
}

fn decode_usage_record(raw: &RawValue) -> Result<crate::UsageRecord, serde_json::Error> {
    let head: UsageHead = deserialize_raw(raw)?;
    let attribution = match head.cause {
        UsageCause::Assistant => {
            let fields: AttemptUsageFields = deserialize_raw(raw)?;
            crate::UsageAttribution::Assistant {
                run_id: fields.run_id,
                entry_id: fields.entry_id,
                attempt: fields.attempt,
                stop_reason: fields.stop_reason,
            }
        }
        UsageCause::Compaction => {
            let fields: AttemptUsageFields = deserialize_raw(raw)?;
            crate::UsageAttribution::Compaction {
                run_id: fields.run_id,
                entry_id: fields.entry_id,
                attempt: fields.attempt,
                stop_reason: fields.stop_reason,
            }
        }
        UsageCause::BranchSummary => {
            let fields: AttemptUsageFields = deserialize_raw(raw)?;
            crate::UsageAttribution::BranchSummary {
                run_id: fields.run_id,
                entry_id: fields.entry_id,
                attempt: fields.attempt,
                stop_reason: fields.stop_reason,
            }
        }
        UsageCause::DeferredFetch => {
            let fields: AttemptUsageFields = deserialize_raw(raw)?;
            crate::UsageAttribution::DeferredFetch {
                run_id: fields.run_id,
                entry_id: fields.entry_id,
                attempt: fields.attempt,
                stop_reason: fields.stop_reason,
            }
        }
        UsageCause::Tool => {
            let fields: ToolUsageFields = deserialize_raw(raw)?;
            crate::UsageAttribution::Tool {
                run_id: fields.run_id,
                entry_id: fields.entry_id,
                tool_call_id: fields.tool_call_id,
            }
        }
        UsageCause::Hook => {
            let fields: HookUsageFields = deserialize_raw(raw)?;
            crate::UsageAttribution::Hook {
                run_id: fields.run_id,
                entry_id: fields.entry_id,
            }
        }
        UsageCause::Adjustment => {
            let fields: AdjustmentUsageFields = deserialize_raw(raw)?;
            crate::UsageAttribution::Adjustment {
                run_id: fields.run_id,
                entry_id: fields.entry_id,
                details: fields.details,
            }
        }
    };
    Ok(crate::UsageRecord {
        usage: head.usage,
        attribution,
    })
}

fn decode_lane_record_entry(raw: &RawValue) -> Result<LaneRecordEntry, serde_json::Error> {
    let head: RecordHead = deserialize_raw(raw)?;
    match head.record_type {
        crate::LaneRecordType::OperationStarted => {
            let fields: OperationStartedFields = deserialize_raw(raw)?;
            Ok(LaneRecordEntry::OperationStarted {
                source_leaf_id: fields.source_leaf_id,
                intent: decode_operation_intent(&fields.intent)?,
            })
        }
        crate::LaneRecordType::AbortRequested => {
            let fields: AbortRequestedFields = deserialize_raw(raw)?;
            Ok(LaneRecordEntry::AbortRequested {
                run_id: fields.run_id,
            })
        }
        crate::LaneRecordType::OperationFinished => {
            let fields: OperationFinishedFields = deserialize_raw(raw)?;
            Ok(LaneRecordEntry::OperationFinished {
                run_id: fields.run_id,
                outcome: fields.outcome,
                error: fields.error,
                suspend_reason: fields.suspend_reason,
            })
        }
        crate::LaneRecordType::StepAttempt => {
            let fields: StepAttemptFields = deserialize_raw(raw)?;
            Ok(LaneRecordEntry::StepAttempt {
                run_id: fields.run_id,
                step: fields.step,
                attempt: fields.attempt,
                result_entry_id: fields.result_entry_id,
                compaction_reason: fields.compaction_reason,
            })
        }
        crate::LaneRecordType::ToolStarted => {
            let fields: ToolStartedFields = deserialize_raw(raw)?;
            Ok(LaneRecordEntry::ToolStarted {
                run_id: fields.run_id,
                assistant_entry_id: fields.assistant_entry_id,
                tool_index: fields.tool_index,
                tool_call_id: fields.tool_call_id,
                tool_name: fields.tool_name,
                effective_args: fields.effective_args,
                result_entry_id: fields.result_entry_id,
                replay: fields.replay,
            })
        }
        crate::LaneRecordType::QueueEnqueued => {
            let fields: QueueEnqueuedFields = deserialize_raw(raw)?;
            Ok(LaneRecordEntry::QueueEnqueued {
                queue: fields.queue,
                run_id: fields.run_id,
                target: decode_provisioned_entry(&fields.target)?,
            })
        }
        crate::LaneRecordType::QueueCancelled => {
            let fields: QueueCancelledFields = deserialize_raw(raw)?;
            Ok(LaneRecordEntry::QueueCancelled {
                run_id: fields.run_id,
                entry_id: fields.entry_id,
            })
        }
        crate::LaneRecordType::WriteDeferred => {
            let fields: WriteDeferredFields = deserialize_raw(raw)?;
            Ok(LaneRecordEntry::WriteDeferred {
                run_id: fields.run_id,
                target: decode_provisioned_entry(&fields.target)?,
            })
        }
        crate::LaneRecordType::RecoveryAttempt => {
            let fields: RecoveryAttemptFields = deserialize_raw(raw)?;
            Ok(LaneRecordEntry::RecoveryAttempt {
                run_id: fields.run_id,
                anchor_seq: fields.anchor_seq,
                attempt: fields.attempt,
            })
        }
        crate::LaneRecordType::CacheWarm => {
            let fields: CacheWarmFields = deserialize_raw(raw)?;
            Ok(LaneRecordEntry::CacheWarm {
                provider: fields.provider,
                model: fields.model,
                saved_usd: fields.saved_usd,
                usage: fields.usage,
            })
        }
        crate::LaneRecordType::Usage => decode_usage_record(raw).map(LaneRecordEntry::Usage),
    }
}

pub fn decode_session_record(raw: Arc<RawValue>) -> Result<SessionRecord, serde_json::Error> {
    let fields: EntryMutationFields = deserialize_raw(&raw)?;
    decode_session_record_with_fields(fields, raw)
}

fn decode_session_record_with_fields(
    fields: EntryMutationFields,
    raw: Arc<RawValue>,
) -> Result<SessionRecord, serde_json::Error> {
    let entry = decode_session_entry(&raw)?;
    let retained_raw = if pi_core::session::raw_has_unknown_entry_keys(&raw, &entry)
        .map_err(serde::de::Error::custom)?
    {
        Some(raw)
    } else {
        None
    };
    Ok(SessionRecord {
        id: fields.id,
        seq: fields.seq,
        parent_id: fields.parent_id,
        timestamp_ms: fields.timestamp_ms,
        entry: Arc::new(entry),
        raw: retained_raw,
    })
}

enum MutationDecodeError {
    Json(serde_json::Error),
}

impl MutationDecodeError {
    fn is_torn_json(&self) -> bool {
        matches!(self, Self::Json(error) if error.is_syntax() || error.is_eof())
    }

    fn message(self) -> String {
        match self {
            Self::Json(error) => error.to_string(),
        }
    }
}

pub fn decode_mutation_raw(raw: Arc<RawValue>) -> Result<SessionMutation, serde_json::Error> {
    let head: MutationHead = deserialize_raw(&raw)?;
    match head.kind {
        MutationKind::Entry => {
            let fields: EntryMutationFields = deserialize_raw(&raw)?;
            let lane = fields.lane.clone();
            Ok(SessionMutation::Entry {
                lane,
                record: Arc::new(decode_session_record_with_fields(fields, raw)?),
            })
        }
        MutationKind::Record => {
            let fields: RecordMutationFields = deserialize_raw(&raw)?;
            let record = decode_lane_record_entry(&raw)?;
            Ok(SessionMutation::Record {
                record: Arc::new(LaneRecord {
                    id: fields.id,
                    seq: fields.seq,
                    lane: fields.lane,
                    timestamp_ms: fields.timestamp_ms,
                    record: Arc::new(record),
                }),
            })
        }
        MutationKind::Lane => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct LaneFields {
                seq: u64,
                lane: String,
                #[serde(deserialize_with = "crate::types::required_nullable::deserialize")]
                leaf_id: Option<String>,
            }
            let fields: LaneFields = deserialize_raw(&raw)?;
            Ok(SessionMutation::Lane {
                seq: fields.seq,
                lane: fields.lane,
                leaf_id: fields.leaf_id,
            })
        }
        MutationKind::Fact => {
            #[derive(Deserialize)]
            struct FactFields {
                seq: u64,
                #[serde(flatten)]
                fact: crate::SessionFact,
            }
            let fields: FactFields = deserialize_raw(&raw)?;
            Ok(SessionMutation::Fact {
                seq: fields.seq,
                fact: fields.fact,
            })
        }
    }
}

struct KeyStr<'de>(std::borrow::Cow<'de, str>);

impl<'de> Deserialize<'de> for KeyStr<'de> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl<'de> serde::de::Visitor<'de> for KeyVisitor {
            type Value = KeyStr<'de>;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object key")
            }
            fn visit_borrowed_str<E: serde::de::Error>(
                self,
                value: &'de str,
            ) -> Result<Self::Value, E> {
                Ok(KeyStr(std::borrow::Cow::Borrowed(value)))
            }
            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(KeyStr(std::borrow::Cow::Owned(value.to_owned())))
            }
            fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
                Ok(KeyStr(std::borrow::Cow::Owned(value)))
            }
        }
        deserializer.deserialize_str(KeyVisitor)
    }
}

struct TimestampDe(i64);

impl<'de> Deserialize<'de> for TimestampDe {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        crate::types::iso_timestamp_ms::deserialize(deserializer).map(Self)
    }
}

struct FastOperationIntent(crate::OperationIntent);

impl<'de> Deserialize<'de> for FastOperationIntent {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct IntentVisitor;
        impl<'de> serde::de::Visitor<'de> for IntentVisitor {
            type Value = FastOperationIntent;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a Pi v4 operation intent object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut kind: Option<crate::OperationKind> = None;
                let mut original_prompt: Option<Vec<AgentMessage>> = None;
                let mut initial_messages: Option<Vec<Arc<RawValue>>> = None;
                let mut system_prompt_override: Option<Option<String>> = None;
                let mut resume_data: Option<Option<Arc<RawValue>>> = None;
                let mut custom_instructions: Option<Option<String>> = None;
                let mut result_entry_id: Option<String> = None;
                let mut target_id: Option<Option<String>> = None;
                let mut summarize: Option<bool> = None;
                let mut label: Option<Option<String>> = None;
                let mut summary_entry_id: Option<Option<String>> = None;

                while let Some(key) = map.next_key::<KeyStr<'de>>()? {
                    match key.0.as_ref() {
                        "kind" => {
                            if kind.is_some() {
                                return Err(serde::de::Error::duplicate_field("kind"));
                            }
                            kind = Some(map.next_value()?);
                        }
                        "originalPrompt" => {
                            if original_prompt.is_some() {
                                return Err(serde::de::Error::duplicate_field("originalPrompt"));
                            }
                            original_prompt = Some(map.next_value()?);
                        }
                        "initialMessages" => {
                            if initial_messages.is_some() {
                                return Err(serde::de::Error::duplicate_field("initialMessages"));
                            }
                            initial_messages = Some(map.next_value()?);
                        }
                        "systemPromptOverride" => {
                            if system_prompt_override.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "systemPromptOverride",
                                ));
                            }
                            system_prompt_override = Some(map.next_value()?);
                        }
                        "resumeData" => {
                            if resume_data.is_some() {
                                return Err(serde::de::Error::duplicate_field("resumeData"));
                            }
                            let raw: Option<Arc<RawValue>> = map.next_value()?;
                            resume_data = Some(raw.map(validate_raw_object).transpose()?);
                        }
                        "customInstructions" => {
                            if custom_instructions.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "customInstructions",
                                ));
                            }
                            custom_instructions = Some(map.next_value()?);
                        }
                        "resultEntryId" => {
                            if result_entry_id.is_some() {
                                return Err(serde::de::Error::duplicate_field("resultEntryId"));
                            }
                            result_entry_id = Some(map.next_value()?);
                        }
                        "targetId" => {
                            if target_id.is_some() {
                                return Err(serde::de::Error::duplicate_field("targetId"));
                            }
                            target_id = Some(map.next_value()?);
                        }
                        "summarize" => {
                            if summarize.is_some() {
                                return Err(serde::de::Error::duplicate_field("summarize"));
                            }
                            summarize = Some(map.next_value()?);
                        }
                        "label" => {
                            if label.is_some() {
                                return Err(serde::de::Error::duplicate_field("label"));
                            }
                            label = Some(map.next_value()?);
                        }
                        "summaryEntryId" => {
                            if summary_entry_id.is_some() {
                                return Err(serde::de::Error::duplicate_field("summaryEntryId"));
                            }
                            summary_entry_id = Some(map.next_value()?);
                        }
                        _ => {
                            return Err(serde::de::Error::custom("unknown operation intent field"));
                        }
                    }
                }

                match kind.ok_or_else(|| serde::de::Error::missing_field("kind"))? {
                    crate::OperationKind::Run => {
                        let original_prompt = original_prompt
                            .ok_or_else(|| serde::de::Error::missing_field("originalPrompt"))?;
                        let raw_initial = initial_messages
                            .ok_or_else(|| serde::de::Error::missing_field("initialMessages"))?;
                        let initial_messages = raw_initial
                            .iter()
                            .map(|raw| decode_provisioned_entry(raw))
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(serde::de::Error::custom)?;
                        Ok(FastOperationIntent(crate::OperationIntent::Run {
                            original_prompt,
                            initial_messages,
                            system_prompt_override: system_prompt_override.flatten(),
                            resume_data: resume_data.flatten(),
                        }))
                    }
                    crate::OperationKind::Compaction => {
                        let result_entry_id = result_entry_id
                            .ok_or_else(|| serde::de::Error::missing_field("resultEntryId"))?;
                        Ok(FastOperationIntent(crate::OperationIntent::Compaction {
                            custom_instructions: custom_instructions.flatten(),
                            result_entry_id,
                        }))
                    }
                    crate::OperationKind::Navigation => {
                        let summarize = summarize
                            .ok_or_else(|| serde::de::Error::missing_field("summarize"))?;
                        Ok(FastOperationIntent(crate::OperationIntent::Navigation {
                            target_id: target_id.flatten(),
                            summarize,
                            custom_instructions: custom_instructions.flatten(),
                            label: label.flatten(),
                            summary_entry_id: summary_entry_id.flatten(),
                        }))
                    }
                }
            }
        }
        deserializer.deserialize_map(IntentVisitor)
    }
}

fn try_decode_fast_record(line: &[u8]) -> Option<SessionMutation> {
    struct FastRecordVisitor;

    impl<'de> serde::de::Visitor<'de> for FastRecordVisitor {
        type Value = Option<SessionMutation>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a Pi v4 lane record mutation object")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut is_record = false;
            let mut record_type: Option<crate::LaneRecordType> = None;
            let mut id: Option<String> = None;
            let mut seq: Option<u64> = None;
            let mut lane: Option<String> = None;
            let mut timestamp_ms: Option<i64> = None;

            let mut source_leaf_id: Option<Option<String>> = None;
            let mut intent: Option<crate::OperationIntent> = None;
            let mut run_id: Option<Option<String>> = None;
            let mut outcome: Option<crate::OperationOutcome> = None;
            let mut error: Option<Option<crate::OperationError>> = None;
            let mut suspend_reason: Option<Option<pi_core::SuspendReason>> = None;
            let mut step: Option<crate::StepKind> = None;
            let mut attempt: Option<u32> = None;
            let mut result_entry_id: Option<String> = None;
            let mut compaction_reason: Option<Option<crate::CompactionReason>> = None;
            let mut assistant_entry_id: Option<String> = None;
            let mut tool_index: Option<usize> = None;
            let mut tool_call_id: Option<String> = None;
            let mut tool_name: Option<String> = None;
            let mut effective_args: Option<Arc<RawValue>> = None;
            let mut replay: Option<crate::ToolReplay> = None;
            let mut entry_id: Option<String> = None;

            while let Some(key) = map.next_key::<KeyStr<'de>>()? {
                match key.0.as_ref() {
                    "kind" => {
                        let kind = map.next_value::<KeyStr<'de>>()?;
                        if is_record || kind.0.as_ref() != "record" {
                            return Ok(None);
                        }
                        is_record = true;
                    }
                    "type" => {
                        if record_type.is_some() {
                            return Ok(None);
                        }
                        let ty: crate::LaneRecordType = map.next_value()?;
                        if matches!(
                            ty,
                            crate::LaneRecordType::QueueEnqueued
                                | crate::LaneRecordType::WriteDeferred
                                | crate::LaneRecordType::RecoveryAttempt
                                | crate::LaneRecordType::CacheWarm
                                | crate::LaneRecordType::Usage
                        ) {
                            return Ok(None);
                        }
                        record_type = Some(ty);
                    }
                    "id" => {
                        if id.is_some() {
                            return Ok(None);
                        }
                        id = Some(map.next_value()?);
                    }
                    "seq" => {
                        if seq.is_some() {
                            return Ok(None);
                        }
                        seq = Some(map.next_value()?);
                    }
                    "lane" => {
                        if lane.is_some() {
                            return Ok(None);
                        }
                        lane = Some(map.next_value()?);
                    }
                    "timestamp" => {
                        if timestamp_ms.is_some() {
                            return Ok(None);
                        }
                        timestamp_ms = Some(map.next_value::<TimestampDe>()?.0);
                    }
                    "sourceLeafId" => {
                        if source_leaf_id.is_some() {
                            return Ok(None);
                        }
                        source_leaf_id = Some(map.next_value()?);
                    }
                    "intent" => {
                        if intent.is_some() {
                            return Ok(None);
                        }
                        intent = Some(map.next_value::<FastOperationIntent>()?.0);
                    }
                    "runId" => {
                        if run_id.is_some() {
                            return Ok(None);
                        }
                        run_id = Some(map.next_value()?);
                    }
                    "outcome" => {
                        if outcome.is_some() {
                            return Ok(None);
                        }
                        outcome = Some(map.next_value()?);
                    }
                    "error" => {
                        if error.is_some() {
                            return Ok(None);
                        }
                        error = Some(map.next_value()?);
                    }
                    "suspendReason" => {
                        if suspend_reason.is_some() {
                            return Ok(None);
                        }
                        suspend_reason = Some(map.next_value()?);
                    }
                    "step" => {
                        if step.is_some() {
                            return Ok(None);
                        }
                        step = Some(map.next_value()?);
                    }
                    "attempt" => {
                        if attempt.is_some() {
                            return Ok(None);
                        }
                        attempt = Some(map.next_value()?);
                    }
                    "resultEntryId" => {
                        if result_entry_id.is_some() {
                            return Ok(None);
                        }
                        result_entry_id = Some(map.next_value()?);
                    }
                    "compactionReason" => {
                        if compaction_reason.is_some() {
                            return Ok(None);
                        }
                        compaction_reason = Some(map.next_value()?);
                    }
                    "assistantEntryId" => {
                        if assistant_entry_id.is_some() {
                            return Ok(None);
                        }
                        assistant_entry_id = Some(map.next_value()?);
                    }
                    "toolIndex" => {
                        if tool_index.is_some() {
                            return Ok(None);
                        }
                        tool_index = Some(map.next_value()?);
                    }
                    "toolCallId" => {
                        if tool_call_id.is_some() {
                            return Ok(None);
                        }
                        tool_call_id = Some(map.next_value()?);
                    }
                    "toolName" => {
                        if tool_name.is_some() {
                            return Ok(None);
                        }
                        tool_name = Some(map.next_value()?);
                    }
                    "effectiveArgs" => {
                        if effective_args.is_some() {
                            return Ok(None);
                        }
                        effective_args = Some(validate_raw_object(map.next_value()?)?);
                    }
                    "replay" => {
                        if replay.is_some() {
                            return Ok(None);
                        }
                        replay = Some(map.next_value()?);
                    }
                    "entryId" => {
                        if entry_id.is_some() {
                            return Ok(None);
                        }
                        entry_id = Some(map.next_value()?);
                    }
                    _ => return Ok(None),
                }
            }

            if !is_record {
                return Ok(None);
            }
            let (Some(id), Some(seq), Some(lane), Some(timestamp_ms), Some(record_type)) =
                (id, seq, lane, timestamp_ms, record_type)
            else {
                return Ok(None);
            };
            let record = match record_type {
                crate::LaneRecordType::OperationStarted => {
                    let Some(intent) = intent else {
                        return Ok(None);
                    };
                    LaneRecordEntry::OperationStarted {
                        source_leaf_id: source_leaf_id.flatten(),
                        intent,
                    }
                }
                crate::LaneRecordType::OperationFinished => {
                    let (Some(Some(run_id)), Some(outcome)) = (run_id, outcome) else {
                        return Ok(None);
                    };
                    LaneRecordEntry::OperationFinished {
                        run_id,
                        outcome,
                        error: error.flatten(),
                        suspend_reason: suspend_reason.flatten(),
                    }
                }
                crate::LaneRecordType::StepAttempt => {
                    let (Some(Some(run_id)), Some(step), Some(attempt), Some(result_entry_id)) =
                        (run_id, step, attempt, result_entry_id)
                    else {
                        return Ok(None);
                    };
                    LaneRecordEntry::StepAttempt {
                        run_id,
                        step,
                        attempt,
                        result_entry_id,
                        compaction_reason: compaction_reason.flatten(),
                    }
                }
                crate::LaneRecordType::ToolStarted => {
                    let (
                        Some(Some(run_id)),
                        Some(assistant_entry_id),
                        Some(tool_index),
                        Some(tool_call_id),
                        Some(tool_name),
                        Some(effective_args),
                        Some(result_entry_id),
                        Some(replay),
                    ) = (
                        run_id,
                        assistant_entry_id,
                        tool_index,
                        tool_call_id,
                        tool_name,
                        effective_args,
                        result_entry_id,
                        replay,
                    )
                    else {
                        return Ok(None);
                    };
                    LaneRecordEntry::ToolStarted {
                        run_id,
                        assistant_entry_id,
                        tool_index,
                        tool_call_id,
                        tool_name,
                        effective_args,
                        result_entry_id,
                        replay,
                    }
                }
                crate::LaneRecordType::AbortRequested => {
                    let Some(Some(run_id)) = run_id else {
                        return Ok(None);
                    };
                    LaneRecordEntry::AbortRequested { run_id }
                }
                crate::LaneRecordType::QueueCancelled => {
                    let Some(entry_id) = entry_id else {
                        return Ok(None);
                    };
                    LaneRecordEntry::QueueCancelled {
                        run_id: run_id.flatten(),
                        entry_id,
                    }
                }
                crate::LaneRecordType::QueueEnqueued
                | crate::LaneRecordType::WriteDeferred
                | crate::LaneRecordType::RecoveryAttempt
                | crate::LaneRecordType::CacheWarm
                | crate::LaneRecordType::Usage => return Ok(None),
            };
            Ok(Some(SessionMutation::Record {
                record: Arc::new(LaneRecord {
                    id,
                    seq,
                    lane,
                    timestamp_ms,
                    record: Arc::new(record),
                }),
            }))
        }
    }

    let mut deserializer = serde_json::Deserializer::from_slice(line);
    let parsed =
        match serde::de::Deserializer::deserialize_map(&mut deserializer, FastRecordVisitor) {
            Ok(Some(parsed)) => {
                deserializer.end().ok()?;
                parsed
            }
            Ok(None) => return None,
            Err(error) if is_recursion_limit_error(&error) => {
                struct FastRecord(Option<SessionMutation>);
                impl<'de> Deserialize<'de> for FastRecord {
                    fn deserialize<D: serde::Deserializer<'de>>(
                        deserializer: D,
                    ) -> Result<Self, D::Error> {
                        deserializer.deserialize_map(FastRecordVisitor).map(Self)
                    }
                }
                pi_core::json::deserialize_unbounded_slice::<FastRecord>(line)
                    .ok()?
                    .0?
            }
            Err(_) => return None,
        };
    Some(parsed)
}

fn try_decode_fast_message_entry(line: &[u8]) -> Option<SessionMutation> {
    struct FastMessageEntryVisitor;

    impl<'de> serde::de::Visitor<'de> for FastMessageEntryVisitor {
        type Value = Option<SessionMutation>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a Pi v4 message entry mutation object")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut is_entry = false;
            let mut is_message = false;
            let mut lane: Option<String> = None;
            let mut id: Option<String> = None;
            let mut seq: Option<u64> = None;
            let mut saw_parent_id = false;
            let mut parent_id: Option<String> = None;
            let mut timestamp_ms: Option<i64> = None;
            let mut message: Option<AgentMessage> = None;
            let mut terminate = false;
            let mut saw_terminate = false;

            while let Some(key) = map.next_key::<KeyStr<'de>>()? {
                match key.0.as_ref() {
                    "kind" => {
                        let kind = map.next_value::<KeyStr<'de>>()?;
                        if is_entry || kind.0.as_ref() != "entry" {
                            return Ok(None);
                        }
                        is_entry = true;
                    }
                    "type" => {
                        let entry_type = map.next_value::<KeyStr<'de>>()?;
                        if is_message || entry_type.0.as_ref() != "message" {
                            return Ok(None);
                        }
                        is_message = true;
                    }
                    "lane" => {
                        if lane.is_some() {
                            return Ok(None);
                        }
                        lane = Some(map.next_value::<String>()?);
                    }
                    "id" => {
                        if id.is_some() {
                            return Ok(None);
                        }
                        id = Some(map.next_value::<String>()?);
                    }
                    "seq" => {
                        if seq.is_some() {
                            return Ok(None);
                        }
                        seq = Some(map.next_value::<u64>()?);
                    }
                    "parentId" => {
                        if saw_parent_id {
                            return Ok(None);
                        }
                        saw_parent_id = true;
                        parent_id = map.next_value::<Option<String>>()?;
                    }
                    "timestamp" => {
                        if timestamp_ms.is_some() {
                            return Ok(None);
                        }
                        timestamp_ms = Some(map.next_value::<TimestampDe>()?.0);
                    }
                    "message" => {
                        if message.is_some() {
                            return Ok(None);
                        }
                        let raw_message = map.next_value::<&'de RawValue>()?;
                        message = Some(
                            AgentMessage::from_borrowed_raw_value(raw_message)
                                .map_err(serde::de::Error::custom)?,
                        );
                    }
                    "terminate" => {
                        if saw_terminate {
                            return Ok(None);
                        }
                        let flag = map.next_value::<bool>()?;
                        if !flag {
                            // Fall back to preserve explicit `"terminate": false` via `raw`.
                            return Ok(None);
                        }
                        saw_terminate = true;
                        terminate = true;
                    }
                    _ => return Ok(None),
                }
            }

            if !is_entry || !is_message || !saw_parent_id {
                return Ok(None);
            }
            let (Some(id), Some(seq), Some(timestamp_ms), Some(message)) =
                (id, seq, timestamp_ms, message)
            else {
                return Ok(None);
            };
            Ok(Some(SessionMutation::Entry {
                lane,
                record: Arc::new(SessionRecord {
                    id,
                    seq,
                    parent_id,
                    timestamp_ms,
                    entry: Arc::new(SessionEntry::Message(crate::MessageEntry {
                        message,
                        terminate,
                    })),
                    raw: None,
                }),
            }))
        }
    }

    let mut deserializer = serde_json::Deserializer::from_slice(line);
    let parsed = match serde::de::Deserializer::deserialize_map(
        &mut deserializer,
        FastMessageEntryVisitor,
    ) {
        Ok(Some(parsed)) => {
            deserializer.end().ok()?;
            parsed
        }
        Ok(None) => return None,
        Err(error) if is_recursion_limit_error(&error) => {
            struct FastMessageEntry(Option<SessionMutation>);
            impl<'de> Deserialize<'de> for FastMessageEntry {
                fn deserialize<D: serde::Deserializer<'de>>(
                    deserializer: D,
                ) -> Result<Self, D::Error> {
                    deserializer
                        .deserialize_map(FastMessageEntryVisitor)
                        .map(Self)
                }
            }
            pi_core::json::deserialize_unbounded_slice::<FastMessageEntry>(line)
                .ok()?
                .0?
        }
        Err(_) => return None,
    };
    Some(parsed)
}

fn is_recursion_limit_error(error: &serde_json::Error) -> bool {
    error.to_string().contains("recursion limit")
}

fn decode_mutation(line: &[u8]) -> Result<SessionMutation, MutationDecodeError> {
    if line.starts_with(br#"{"kind":"record","#) {
        if let Some(mutation) = try_decode_fast_record(line) {
            return Ok(mutation);
        }
    } else if !line.starts_with(br#"{"kind":"lane","#)
        && !line.starts_with(br#"{"kind":"fact","#)
        && let Some(mutation) = try_decode_fast_message_entry(line)
    {
        return Ok(mutation);
    }
    let raw: Arc<RawValue> = deserialize_shallow(line).map_err(MutationDecodeError::Json)?;
    decode_mutation_raw(raw).map_err(MutationDecodeError::Json)
}

fn deserialize_shallow<'de, T>(line: &'de [u8]) -> Result<T, serde_json::Error>
where
    T: Deserialize<'de>,
{
    let mut deserializer = serde_json::Deserializer::from_slice(line);
    match T::deserialize(&mut deserializer) {
        Ok(value) => {
            deserializer.end()?;
            Ok(value)
        }
        Err(error) if is_recursion_limit_error(&error) => {
            pi_core::json::deserialize_unbounded_slice(line)
        }
        Err(error) => Err(error),
    }
}

#[derive(Clone, Copy)]
enum ReadMode {
    Complete,
    Transcript,
}

impl ReadMode {
    fn decode(self, line: &[u8]) -> Result<SessionMutation, MutationDecodeError> {
        if matches!(self, Self::Transcript)
            && let Ok(custom) = crate::transcript::decode_custom_mutation(line)
        {
            return Ok(custom);
        }
        decode_mutation(line)
    }
}

fn decode_mutations_parallel(
    lines: &[&[u8]],
    mode: ReadMode,
) -> Vec<Vec<Result<SessionMutation, MutationDecodeError>>> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let workers = std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .min(PARALLEL_REPLAY_MAX_WORKERS)
        .min(lines.len().div_ceil(PARALLEL_REPLAY_TILE_SIZE));
    if workers <= 1 {
        return vec![lines.iter().map(|line| mode.decode(line)).collect()];
    }

    let tile_count = lines.len().div_ceil(PARALLEL_REPLAY_TILE_SIZE);
    let next_tile = AtomicUsize::new(0);
    let run_worker = || {
        let mut local = Vec::new();
        loop {
            let tile_idx = next_tile.fetch_add(1, Ordering::Relaxed);
            if tile_idx >= tile_count {
                break;
            }
            let start = tile_idx * PARALLEL_REPLAY_TILE_SIZE;
            let end = (start + PARALLEL_REPLAY_TILE_SIZE).min(lines.len());
            let decoded = lines[start..end]
                .iter()
                .map(|line| mode.decode(line))
                .collect::<Vec<_>>();
            local.push((tile_idx, decoded));
        }
        local
    };

    let mut ordered: Vec<Vec<_>> = (0..tile_count).map(|_| Vec::new()).collect();
    std::thread::scope(|scope| {
        let handles = (1..workers)
            .map(|_| scope.spawn(run_worker))
            .collect::<Vec<_>>();
        for (tile_idx, decoded) in run_worker() {
            ordered[tile_idx] = decoded;
        }
        for handle in handles {
            match handle.join() {
                Ok(local) => {
                    for (tile_idx, decoded) in local {
                        ordered[tile_idx] = decoded;
                    }
                }
                Err(payload) => std::panic::resume_unwind(payload),
            }
        }
    });
    ordered
}

fn replay_capacities(lines: &[&[u8]]) -> (usize, usize) {
    let mut entries = 0usize;
    let mut records = 0usize;
    let mut unclassified = 0usize;
    for line in lines {
        if line.starts_with(br#"{"kind":"entry","#) {
            entries += 1;
        } else if line.starts_with(br#"{"kind":"record","#) {
            records += 1;
        } else if !line.starts_with(br#"{"kind":"lane","#)
            && !line.starts_with(br#"{"kind":"fact","#)
        {
            unclassified += 1;
        }
    }
    (
        entries + unclassified.div_ceil(2),
        records + unclassified / 2,
    )
}

/// Decodes a complete Pi v4 JSONL byte stream in memory (with parallel replay
/// on large logs and torn-tail detection).
pub fn decode_jsonl_bytes(bytes: Arc<[u8]>) -> Result<DecodedJsonl, HistoryError> {
    decode_jsonl_slice(&bytes)
}

/// Decodes a complete Pi v4 JSONL byte slice in memory without copying into an `Arc`.
pub fn decode_jsonl_slice(bytes: &[u8]) -> Result<DecodedJsonl, HistoryError> {
    let (header, state, tail_repair) = load_bytes(bytes, ReadMode::Complete)?;
    Ok(DecodedJsonl {
        header,
        state: DecodedSessionState { state },
        tail_repair,
    })
}

/// Decodes a Pi v4 JSONL byte stream directly into a display-oriented
/// [`SessionTranscript`], skipping opaque custom payloads.
pub fn decode_jsonl_transcript_bytes(bytes: Arc<[u8]>) -> Result<SessionTranscript, HistoryError> {
    decode_jsonl_transcript_slice(&bytes)
}

/// Decodes a Pi v4 JSONL byte slice directly into a display-oriented [`SessionTranscript`].
pub fn decode_jsonl_transcript_slice(bytes: &[u8]) -> Result<SessionTranscript, HistoryError> {
    let (header, state, _repair) = load_bytes(bytes, ReadMode::Transcript)?;
    state.into_transcript(header)
}

fn load_bytes(
    bytes: &[u8],
    mode: ReadMode,
) -> Result<(SessionHeader, SessionState, JsonlTailRepair), HistoryError> {
    if bytes.is_empty() {
        return Err(HistoryError::MissingHeader);
    }
    let mut lines = bytes.split(|byte| *byte == b'\n').collect::<Vec<_>>();
    let terminated = bytes.ends_with(b"\n");
    if terminated {
        lines.pop();
    }
    let Some(header_line) = lines.first() else {
        return Err(HistoryError::MissingHeader);
    };
    let header = decode_header_line(header_line, 1)?;

    let mutation_count = lines.len().saturating_sub(1);
    let (entry_capacity, record_capacity) = replay_capacities(&lines[1..]);
    let mut state =
        SessionState::with_replay_capacities(mutation_count, entry_capacity, record_capacity);
    let mut offset = header_line.len() + usize::from(lines.len() > 1 || terminated);
    let mut decoded = (lines.len().saturating_sub(1) >= PARALLEL_REPLAY_MIN_MUTATIONS
        && bytes.len() >= PARALLEL_REPLAY_MIN_BYTES)
        .then(|| {
            decode_mutations_parallel(&lines[1..], mode)
                .into_iter()
                .flatten()
        });
    for (index, line) in lines.iter().enumerate().skip(1) {
        let line_number = index + 1;
        let is_last = index == lines.len() - 1;
        let result = decoded.as_mut().map_or_else(
            || mode.decode(line),
            |decoded| {
                decoded
                    .next()
                    .expect("parallel replay decoder preserves line count")
            },
        );
        let mutation = match result {
            Ok(mutation) => mutation,
            Err(error) if is_last && error.is_torn_json() => {
                return Ok((header, state, JsonlTailRepair::TruncateTo(offset)));
            }
            Err(error) => {
                return Err(HistoryError::InvalidJson {
                    line: line_number,
                    message: error.message(),
                });
            }
        };
        validate_ambiguous_optional_fields(line, &mutation, line_number)?;
        validate_mutation_shape(&mutation, line_number)?;
        state
            .apply_mutation(mutation)
            .map_err(|error| HistoryError::InvalidJson {
                line: line_number,
                message: error.to_string(),
            })?;
        offset = offset.saturating_add(line.len() + usize::from(!is_last || terminated));
    }
    let repair = if terminated {
        JsonlTailRepair::None
    } else {
        JsonlTailRepair::AppendNewline
    };
    Ok((header, state, repair))
}

fn validate_ambiguous_optional_fields(
    line_bytes: &[u8],
    mutation: &SessionMutation,
    line: usize,
) -> Result<(), HistoryError> {
    // `SessionMutation::Entry` lines already strictly reject `"lane": null` in every
    // decode path (`try_decode_fast_message_entry`, `EntryMutationFields`, and
    // `transcript::decode_custom_mutation`), so only fact lines need re-validation.
    let field = match mutation {
        SessionMutation::Fact {
            fact: SessionFact::Name { name: None },
            ..
        } => Some("name"),
        SessionMutation::Fact {
            fact: SessionFact::Label { label: None, .. },
            ..
        } => Some("label"),
        _ => None,
    };
    let Some(field) = field else {
        return Ok(());
    };
    #[derive(Deserialize)]
    struct NameField {
        #[serde(
            default,
            deserialize_with = "crate::types::strict_optional::deserialize"
        )]
        name: Option<String>,
    }
    #[derive(Deserialize)]
    struct LabelField {
        #[serde(
            default,
            deserialize_with = "crate::types::strict_optional::deserialize"
        )]
        label: Option<String>,
    }

    let result = match field {
        "name" => deserialize_shallow::<NameField>(line_bytes).map(|field| field.name),
        "label" => deserialize_shallow::<LabelField>(line_bytes).map(|field| field.label),
        _ => unreachable!("optional field match is exhaustive"),
    };
    let _ = result.map_err(|error| HistoryError::InvalidJson {
        line,
        message: error.to_string(),
    })?;
    Ok(())
}

pub fn validate_header(header: &SessionHeader) -> Result<(), HistoryError> {
    header.initial_active_tools()?;
    if header.version != SESSION_SCHEMA_VERSION {
        return Err(HistoryError::UnsupportedSchema(header.version));
    }
    if header.created_at < 0
        || u64::try_from(header.created_at).is_ok_and(|value| value > MAX_SAFE_INTEGER)
    {
        return Err(HistoryError::InvalidPayload(
            "header createdAt must be a non-negative safe integer".to_string(),
        ));
    }
    Ok(())
}

pub fn decode_header_line(line_bytes: &[u8], line: usize) -> Result<SessionHeader, HistoryError> {
    let raw: Arc<RawValue> =
        deserialize_shallow(line_bytes).map_err(|error| HistoryError::InvalidJson {
            line,
            message: error.to_string(),
        })?;
    if pi_core::json::raw_value_kind(&raw) != pi_core::json::JsonKind::Object {
        return Err(HistoryError::MissingHeader);
    }
    let header: SessionHeader =
        deserialize_raw(&raw).map_err(|error| HistoryError::InvalidJson {
            line,
            message: error.to_string(),
        })?;
    validate_header(&header)?;
    Ok(header)
}

pub(crate) fn validate_mutation_shape(
    mutation: &SessionMutation,
    line: usize,
) -> Result<(), HistoryError> {
    if mutation.seq() == 0 || mutation.seq() > MAX_SAFE_INTEGER {
        return Err(HistoryError::InvalidJson {
            line,
            message: "session mutation has invalid seq".to_string(),
        });
    }
    let timestamp = match mutation {
        SessionMutation::Entry { record, .. } => Some(record.timestamp_ms),
        SessionMutation::Record { record } => Some(record.timestamp_ms),
        SessionMutation::Lane { .. } | SessionMutation::Fact { .. } => None,
    };
    if timestamp.is_some_and(|timestamp| {
        timestamp < 0 || u64::try_from(timestamp).is_ok_and(|value| value > MAX_SAFE_INTEGER)
    }) {
        return Err(HistoryError::InvalidJson {
            line,
            message: "session mutation has invalid timestamp".to_string(),
        });
    }
    Ok(())
}

/// Encodes a [`SessionHeader`] as a single `\n`-terminated Pi v4 JSONL line.
pub fn encode_header_line(header: &SessionHeader) -> Result<Vec<u8>, HistoryError> {
    encode_json_line(header, 1)
}

/// Encodes a [`SessionMutation`] as a single `\n`-terminated Pi v4 JSONL line.
pub fn encode_mutation_line(
    mutation: &SessionMutation,
    line: usize,
) -> Result<Vec<u8>, HistoryError> {
    encode_json_line(mutation, line)
}

/// Streams a batch of [`SessionMutation`]s as `\n`-terminated Pi v4 JSONL lines
/// directly into `writer` without per-mutation heap allocations.
pub fn write_mutations_jsonl(
    writer: &mut impl Write,
    mutations: &[SessionMutation],
) -> Result<(), HistoryError> {
    for (index, mutation) in mutations.iter().enumerate() {
        write_json_line(writer, mutation, index + 2)?;
    }
    Ok(())
}

/// Encodes a batch of [`SessionMutation`]s as `\n`-terminated Pi v4 JSONL bytes.
pub fn encode_mutations_jsonl(mutations: &[SessionMutation]) -> Result<Vec<u8>, HistoryError> {
    let mut encoded = Vec::with_capacity(mutations.len().saturating_mul(256));
    write_mutations_jsonl(&mut encoded, mutations)?;
    Ok(encoded)
}

/// Encodes a complete [`SessionDocument`] (header + mutations) as Pi v4 JSONL UTF-8 text.
pub fn encode_session_jsonl(
    header: &SessionHeader,
    mutations: &[SessionMutation],
) -> Result<String, HistoryError> {
    let mut bytes =
        Vec::with_capacity(256usize.saturating_add(mutations.len().saturating_mul(256)));
    write_json_line(&mut bytes, header, 1)?;
    write_mutations_jsonl(&mut bytes, mutations)?;
    String::from_utf8(bytes)
        .map_err(|error| HistoryError::Storage(format!("encoded JSONL was not UTF-8: {error}")))
}

fn encode_json_line<T: Serialize>(value: &T, line: usize) -> Result<Vec<u8>, HistoryError> {
    let mut encoded = serde_json::to_vec(value).map_err(|error| HistoryError::InvalidJson {
        line,
        message: error.to_string(),
    })?;
    encoded.push(b'\n');
    Ok(encoded)
}

pub fn write_json_line<T: Serialize>(
    writer: &mut impl Write,
    value: &T,
    line: usize,
) -> Result<(), HistoryError> {
    serde_json::to_writer(&mut *writer, value).map_err(|error| HistoryError::InvalidJson {
        line,
        message: error.to_string(),
    })?;
    writer.write_all(b"\n")?;
    Ok(())
}

pub fn normalize_entry_for_commit(
    entry: &SharedSessionEntry,
    timestamp_ms: i64,
) -> Result<SharedSessionEntry, HistoryError> {
    let SessionEntry::Compaction(compaction) = entry.as_ref() else {
        return Ok(Arc::clone(entry));
    };
    let Some(system) = &compaction.system_message else {
        return Ok(Arc::clone(entry));
    };
    if system.timestamp_ms() == Some(timestamp_ms) {
        return Ok(Arc::clone(entry));
    }

    let mut normalized = entry.as_ref().clone();
    let SessionEntry::Compaction(compaction) = &mut normalized else {
        unreachable!("bounded copy preserves the session entry variant");
    };
    let system = compaction
        .system_message
        .as_ref()
        .expect("checked compaction system message");
    compaction.system_message = Some(
        system
            .with_timestamp(timestamp_ms)
            .map_err(HistoryError::from)?,
    );
    Ok(Arc::new(normalized))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pi_core::{Message, UserMessage};

    use super::*;
    use crate::{HeaderKind, SessionState};

    fn header() -> SessionHeader {
        let mut header = SessionHeader {
            kind: HeaderKind::Header,
            version: 4,
            id: "session".to_string(),
            created_at: 1,
            parent_session_id: None,
            metadata: None,
            extra: std::collections::BTreeMap::new(),
        };
        header
            .set_wire_field_value("cwd", Some(&"/project"))
            .unwrap();
        header
    }

    #[test]
    fn codec_rejects_optional_nulls_and_missing_required_nullables() {
        let invalid_header = serde_json::json!({
            "kind": "header",
            "version": 4,
            "id": "invalid-header",
            "createdAt": 1,
            "cwd": "/project",
            "parentSessionId": null
        });
        assert!(matches!(
            decode_jsonl_bytes(Arc::from(format!("{invalid_header}\n").into_bytes())),
            Err(HistoryError::InvalidJson { .. })
        ));

        let valid_header = serde_json::to_string(&header()).unwrap();
        let invalid_fact = serde_json::json!({
            "kind": "fact",
            "seq": 1,
            "fact": "name",
            "name": null
        });
        assert!(matches!(
            decode_jsonl_bytes(Arc::from(
                format!("{valid_header}\n{invalid_fact}\n").into_bytes()
            )),
            Err(HistoryError::InvalidJson { .. })
        ));

        for mutation in [
            serde_json::json!({
                "kind": "entry",
                "seq": 1,
                "id": "entry",
                "timestamp": 1,
                "type": "message",
                "message": {"role": "user", "content": "hello", "timestamp": 1}
            }),
            serde_json::json!({
                "kind": "lane",
                "seq": 1,
                "lane": "review"
            }),
        ] {
            assert!(matches!(
                decode_jsonl_bytes(Arc::from(
                    format!("{valid_header}\n{mutation}\n").into_bytes()
                )),
                Err(HistoryError::InvalidJson { .. })
            ));
        }
    }

    #[test]
    fn parallel_replay_codec_preserves_order_and_detects_torn_tail() {
        let hdr = header();
        let mut state = SessionState::new();
        let payload = "x".repeat(512);
        let (_ids, batch) = state
            .prepare_append_batch((0..2_048).map(|index| {
                SessionEntry::message(
                    AgentMessage::from_message(Message::user(UserMessage::text(
                        format!("{index}:{payload}"),
                        index,
                    )))
                    .unwrap(),
                )
            }))
            .unwrap();
        state.apply(batch);

        let mut bytes = state.encode_jsonl(&hdr).unwrap().into_bytes();
        let valid_len = bytes.len();
        bytes.extend_from_slice(br#"{"kind":"entry"#);

        let decoded = decode_jsonl_bytes(Arc::from(bytes)).unwrap();
        assert_eq!(decoded.tail_repair, JsonlTailRepair::TruncateTo(valid_len));
        let replayed = decoded.into_state();
        let entries = replayed.branch_entries().unwrap();
        assert_eq!(entries.len(), 2_048);
    }

    #[test]
    fn write_mutations_jsonl_matches_line_by_line_encoding_byte_for_byte() {
        let mut state = SessionState::new();
        let (_ids, batch) = state
            .prepare_append_batch([
                SessionEntry::message(
                    AgentMessage::from_message(Message::user(UserMessage::text("first", 1)))
                        .unwrap(),
                ),
                SessionEntry::message(
                    AgentMessage::from_message(Message::user(UserMessage::text("second", 2)))
                        .unwrap(),
                ),
            ])
            .unwrap();
        state.apply(batch);
        let mutations = state.mutations();

        let mut expected = Vec::new();
        for (index, mutation) in mutations.iter().enumerate() {
            expected.extend_from_slice(&encode_mutation_line(mutation, index + 2).unwrap());
        }

        let mut streamed = Vec::new();
        write_mutations_jsonl(&mut streamed, &mutations).unwrap();
        assert_eq!(streamed, expected);
        assert_eq!(encode_mutations_jsonl(&mutations).unwrap(), expected);
    }

    #[test]
    fn fast_message_entry_decode_preserves_wire_compatibility_and_unknown_extensions() {
        let hdr = header();
        let hdr_line = String::from_utf8(encode_header_line(&hdr).unwrap()).unwrap();

        // Standard message entry hits the single-pass fast path (`raw == None`) and roundtrips identically.
        let standard = serde_json::json!({
            "kind": "entry",
            "lane": "main",
            "id": "m-1",
            "seq": 1,
            "parentId": null,
            "timestamp": "1970-01-01T00:00:01.234Z",
            "type": "message",
            "message": {"role": "user", "content": "hello", "timestamp": 1234}
        });
        let standard_line = serde_json::to_string(&standard).unwrap();
        let decoded = decode_jsonl_bytes(Arc::from(
            format!("{hdr_line}{standard_line}\n").into_bytes(),
        ))
        .unwrap();
        let state = decoded.into_state();
        let record = state.get_entry("m-1").unwrap();
        assert!(record.raw.is_none());
        let re_encoded = state.encode_jsonl(&hdr).unwrap();
        let re_encoded_val: serde_json::Value =
            serde_json::from_str(re_encoded.lines().nth(1).unwrap()).unwrap();
        assert_eq!(re_encoded_val, standard);

        // Unknown top-level entry field falls back to slow path, retains `raw`, and survives re-encoding.
        let extended = serde_json::json!({
            "kind": "entry",
            "lane": "main",
            "id": "m-ext",
            "seq": 1,
            "parentId": null,
            "timestamp": "1970-01-01T00:00:01.234Z",
            "type": "message",
            "message": {"role": "user", "content": "hello", "timestamp": 1234},
            "futureEntryExtension": {"keep": [1, 2, 3]}
        });
        let ext_line = serde_json::to_string(&extended).unwrap();
        let decoded_ext =
            decode_jsonl_bytes(Arc::from(format!("{hdr_line}{ext_line}\n").into_bytes())).unwrap();
        let ext_state = decoded_ext.into_state();
        assert!(ext_state.get_entry("m-ext").unwrap().raw.is_some());
        let ext_roundtrip: serde_json::Value = serde_json::from_str(
            ext_state
                .encode_jsonl(&hdr)
                .unwrap()
                .lines()
                .nth(1)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(ext_roundtrip, extended);

        // Explicit `"lane": null` must still be rejected just like strict_optional.
        let null_lane = serde_json::json!({
            "kind": "entry",
            "lane": null,
            "id": "m-bad",
            "seq": 1,
            "parentId": null,
            "timestamp": 1234,
            "type": "message",
            "message": {"role": "user", "content": "hello", "timestamp": 1234}
        });
        assert!(matches!(
            decode_jsonl_bytes(Arc::from(
                format!("{hdr_line}{}\n", serde_json::to_string(&null_lane).unwrap()).into_bytes()
            )),
            Err(HistoryError::InvalidJson { .. })
        ));
    }

    #[test]
    fn fast_lane_record_decode_matches_slow_path_and_roundtrips() {
        let hdr = header();
        let hdr_line = String::from_utf8(encode_header_line(&hdr).unwrap()).unwrap();
        let records = [
            serde_json::json!({
                "kind": "record",
                "id": "run-1",
                "seq": 1,
                "lane": "main",
                "timestamp": "1970-01-01T00:00:01.000Z",
                "type": "operation_started",
                "sourceLeafId": null,
                "intent": {
                    "kind": "run",
                    "originalPrompt": [],
                    "initialMessages": []
                }
            }),
            serde_json::json!({
                "kind": "record",
                "id": "step-1",
                "seq": 2,
                "lane": "main",
                "timestamp": "1970-01-01T00:00:01.100Z",
                "type": "step_attempt",
                "runId": "run-1",
                "step": "assistant",
                "attempt": 1,
                "resultEntryId": "entry-1"
            }),
            serde_json::json!({
                "kind": "record",
                "id": "tool-1",
                "seq": 3,
                "lane": "main",
                "timestamp": "1970-01-01T00:00:01.200Z",
                "type": "tool_started",
                "runId": "run-1",
                "assistantEntryId": "entry-1",
                "toolIndex": 0,
                "toolCallId": "call-1",
                "toolName": "read",
                "effectiveArgs": {"path": "README.md"},
                "resultEntryId": "entry-2",
                "replay": "safe"
            }),
            serde_json::json!({
                "kind": "record",
                "id": "fin-1",
                "seq": 4,
                "lane": "main",
                "timestamp": "1970-01-01T00:00:01.300Z",
                "type": "operation_finished",
                "runId": "run-1",
                "outcome": "completed"
            }),
        ];
        let mut payload = hdr_line.clone();
        for rec in &records {
            let line = serde_json::to_string(rec).unwrap();
            let fast = try_decode_fast_record(line.as_bytes()).expect("fast record decode");
            let raw: Arc<RawValue> = deserialize_shallow(line.as_bytes()).unwrap();
            let slow = decode_mutation_raw(raw).unwrap();
            assert_eq!(
                serde_json::to_value(&fast).unwrap(),
                serde_json::to_value(&slow).unwrap()
            );
            payload.push_str(&line);
            payload.push('\n');
        }
        let state = decode_jsonl_bytes(Arc::from(payload.into_bytes()))
            .unwrap()
            .into_state();
        assert_eq!(state.sequence(), 4);

        // Extra unknown field falls back cleanly without breaking slow path.
        let extra = serde_json::json!({
            "kind": "record",
            "id": "abort-1",
            "seq": 1,
            "lane": "main",
            "timestamp": "1970-01-01T00:00:01.400Z",
            "type": "abort_requested",
            "runId": "run-1",
            "extraField": true
        });
        let extra_line = serde_json::to_string(&extra).unwrap();
        assert!(try_decode_fast_record(extra_line.as_bytes()).is_none());
        let state = decode_jsonl_bytes(Arc::from(format!("{hdr_line}{extra_line}\n").into_bytes()))
            .unwrap()
            .into_state();
        assert_eq!(state.sequence(), 1);
    }

    #[test]
    fn jsonl_codec_enforces_max_json_depth_on_2mib_stack() {
        std::thread::Builder::new()
            .name("codec-depth-cap".into())
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let hdr_line = String::from_utf8(encode_header_line(&header()).unwrap()).unwrap();

                let valid_nested = format!("{}0{}", "[".repeat(512), "]".repeat(512));
                let valid_line = format!(
                    "{{\"kind\":\"entry\",\"id\":\"e1\",\"seq\":1,\"parentId\":null,\"timestamp\":\"1970-01-01T00:00:01Z\",\"type\":\"custom\",\"customType\":\"deep\",\"data\":{valid_nested}}}\n"
                );
                assert!(
                    decode_jsonl_bytes(Arc::from(format!("{hdr_line}{valid_line}").into_bytes()))
                        .is_ok()
                );

                let valid_fast_msg = format!(
                    "{{\"kind\":\"entry\",\"id\":\"e2\",\"seq\":1,\"parentId\":null,\"timestamp\":\"1970-01-01T00:00:01Z\",\"type\":\"message\",\"message\":{{\"role\":\"user\",\"content\":[{{\"type\":\"text\",\"text\":\"hi\"}}],\"timestamp\":1,\"extra\":{valid_nested}}}}}\n"
                );
                assert!(try_decode_fast_message_entry(valid_fast_msg.trim_end().as_bytes()).is_some());
                assert!(
                    decode_jsonl_bytes(Arc::from(
                        format!("{hdr_line}{valid_fast_msg}").into_bytes()
                    ))
                    .is_ok()
                );

                let excessive_nested = format!("{}0{}", "[".repeat(2_500), "]".repeat(2_500));
                let excessive_entry = format!(
                    "{{\"kind\":\"entry\",\"id\":\"e3\",\"seq\":1,\"parentId\":null,\"timestamp\":\"1970-01-01T00:00:01Z\",\"type\":\"message\",\"message\":{{\"role\":\"user\",\"content\":[{{\"type\":\"text\",\"text\":\"hi\"}}],\"timestamp\":1,\"extra\":{excessive_nested}}}}}\n"
                );
                assert!(
                    try_decode_fast_message_entry(excessive_entry.trim_end().as_bytes()).is_none()
                );
                assert!(
                    decode_jsonl_bytes(Arc::from(
                        format!("{hdr_line}{excessive_entry}").into_bytes()
                    ))
                    .is_err()
                );

                let excessive_record = format!(
                    "{{\"kind\":\"record\",\"id\":\"tool-1\",\"seq\":1,\"lane\":\"main\",\"timestamp\":\"1970-01-01T00:00:01Z\",\"type\":\"tool_started\",\"runId\":\"run-1\",\"assistantEntryId\":\"a1\",\"toolIndex\":0,\"toolCallId\":\"c1\",\"toolName\":\"read\",\"effectiveArgs\":{excessive_nested},\"resultEntryId\":\"r1\",\"replay\":\"safe\"}}\n"
                );
                assert!(try_decode_fast_record(excessive_record.trim_end().as_bytes()).is_none());
                assert!(
                    decode_jsonl_bytes(Arc::from(
                        format!("{hdr_line}{excessive_record}").into_bytes()
                    ))
                    .is_err()
                );
            })
            .unwrap()
            .join()
            .unwrap();
    }
}
