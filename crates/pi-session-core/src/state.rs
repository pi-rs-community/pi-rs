//! Pure in-memory Pi v4 session state, atomic validation, queries, and snapshot builders.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use pi_core::Message;
use serde_json::{Value, value::RawValue};

use crate::codec::{
    encode_session_jsonl, normalize_entry_for_commit, validate_header, validate_mutation_shape,
};
use crate::validation::{
    needs_ancestry_validation, validate_entry_ancestry, validate_mutation_payload,
    validate_new_lane_record, validate_provisioned_entry, validate_record_query,
};
use crate::{
    AgentMessage, BranchQuery, CustomEntry, EntryArena, EntryId, EntryOrder, EntryQuery,
    ForkOptions, ForkPosition, HistoryError, LanePointer, LaneRecord, LaneRecordEntry,
    LoadedSessionJournal, LogItem, MAIN_LANE, NewLaneRecord, ProvisionedEntry, RecordQuery,
    SESSION_SCHEMA_VERSION, SessionContext, SessionContextBuildOptions, SessionDocument,
    SessionEntry, SessionEntryType, SessionFact, SessionHeader, SessionLocation, SessionMutation,
    SessionRecord, SessionStats, SessionSummary, SessionUsage, SharedLaneRecord,
    SharedSessionEntry, SharedSessionRecord, UsageAttribution, build_session_context,
    next_unique_id, now_ms,
};

/// Fallible conversion accepted by journal message append APIs.
pub trait IntoJournalMessage {
    fn into_journal_message(self) -> Result<AgentMessage, HistoryError>;
}

impl IntoJournalMessage for AgentMessage {
    fn into_journal_message(self) -> Result<AgentMessage, HistoryError> {
        Ok(self)
    }
}

impl IntoJournalMessage for Message {
    fn into_journal_message(self) -> Result<AgentMessage, HistoryError> {
        AgentMessage::from_message(self).map_err(HistoryError::from)
    }
}

fn is_conversation_entry(entry: &SessionEntry) -> bool {
    matches!(
        entry,
        SessionEntry::Message(message) if matches!(message.message.role(), "user" | "assistant")
    )
}

fn is_conversation_mutation(mutation: &SessionMutation) -> bool {
    matches!(
        mutation,
        SessionMutation::Entry { record, .. } if is_conversation_entry(record.entry.as_ref())
    )
}

/// A validated fork snapshot produced by [`SessionState::prepare_fork`].
///
/// Bundles the target [`SessionHeader`], materialized [`SessionMutation`] log,
/// and already-replayed [`SessionState`] so persistence backends can stream the
/// snapshot without cloning it and [`crate::OpenedJournal`] / `SessionStore` can adopt
/// the validated state without replaying it a second time.
#[derive(Debug)]
pub struct PreparedFork {
    header: SessionHeader,
    mutations: Vec<SessionMutation>,
    state: SessionState,
}

impl PreparedFork {
    pub fn header(&self) -> &SessionHeader {
        &self.header
    }

    pub fn mutations(&self) -> &[SessionMutation] {
        &self.mutations
    }

    pub fn state(&self) -> &SessionState {
        &self.state
    }

    pub fn into_parts(self) -> (SessionHeader, Vec<SessionMutation>, SessionState) {
        (self.header, self.mutations, self.state)
    }

    pub(crate) fn into_header_and_state(self) -> (SessionHeader, SessionState) {
        (self.header, self.state)
    }
}

/// A validated batch of [`SessionMutation`]s bound to a specific [`SessionState`]
/// base sequence.
///
/// Created exclusively by [`SessionState::validate`] (and its `prepare_*`
/// builders) and consumed by [`SessionState::apply`]. Separating validation from
/// application lets callers perform async durable journal I/O without holding a
/// state write lock.
#[derive(Debug, Clone)]
pub struct ValidatedBatch {
    base_sequence: u64,
    mutations: Vec<SessionMutation>,
}

impl ValidatedBatch {
    /// The [`SessionState::sequence`] against which this batch was validated.
    pub fn base_sequence(&self) -> u64 {
        self.base_sequence
    }

    /// Borrowed slice of validated mutations ready to be written to a journal.
    pub fn mutations(&self) -> &[SessionMutation] {
        &self.mutations
    }

    /// Consumes the batch and returns its validated mutations.
    pub fn into_mutations(self) -> Vec<SessionMutation> {
        self.mutations
    }

    pub fn is_empty(&self) -> bool {
        self.mutations.is_empty()
    }

    pub fn len(&self) -> usize {
        self.mutations.len()
    }

    /// Returns `true` if any mutation in this batch appends a user or assistant
    /// message entry (the Pi materialization boundary).
    pub fn contains_conversation(&self) -> bool {
        self.mutations.iter().any(is_conversation_mutation)
    }
}

/// Pure, synchronous, zero-I/O in-memory state of a single Pi v4 session.
#[derive(Debug)]
pub struct SessionState {
    sequence: u64,
    has_conversation: bool,
    record_ids: HashSet<String>,
    arena: EntryArena,
    entries: Vec<SharedSessionRecord>,
    entries_by_id: HashMap<String, usize>,
    records: Vec<SharedLaneRecord>,
    records_by_operation: HashMap<String, Vec<usize>>,
    open_operation_indices: HashMap<String, Vec<usize>>,
    lanes: Vec<LanePointer>,
    /// Cached latest `ActiveToolsChange` entry index on `MAIN_LANE`.
    /// `None` means stale (e.g., after moving `MAIN_LANE` via tree navigation).
    /// `Some(None)` means no `ActiveToolsChange` exists on `MAIN_LANE`.
    main_lane_active_tools: Option<Option<usize>>,
    log: Vec<StoredLogItem>,
    stats: SessionStats,
    name: Option<String>,
    labels: HashMap<String, String>,
    // May lag behind `log`; only shared_document refreshes this read view.
    document_cache: Option<Arc<SessionDocument>>,
}

#[derive(Debug, Clone)]
enum StoredLogItem {
    Entry {
        seq: u64,
        entry_index: usize,
        lane: Option<String>,
    },
    Record {
        seq: u64,
        record_index: usize,
    },
    Lane {
        seq: u64,
        lane: String,
        leaf_id: Option<String>,
    },
    Fact {
        seq: u64,
        fact: SessionFact,
    },
}

impl StoredLogItem {
    fn seq(&self) -> u64 {
        match self {
            Self::Entry { seq, .. }
            | Self::Record { seq, .. }
            | Self::Lane { seq, .. }
            | Self::Fact { seq, .. } => *seq,
        }
    }

    fn materialize(&self, state: &SessionState) -> LogItem {
        match self {
            Self::Entry {
                seq, entry_index, ..
            } => LogItem::Entry {
                seq: *seq,
                entry: state.entries[*entry_index].clone(),
            },
            Self::Record { seq, record_index } => LogItem::Record {
                seq: *seq,
                record: state.records[*record_index].clone(),
            },
            Self::Lane { seq, lane, leaf_id } => LogItem::Lane {
                seq: *seq,
                lane: lane.clone(),
                leaf_id: leaf_id.clone(),
            },
            Self::Fact { seq, fact } => LogItem::Fact {
                seq: *seq,
                fact: fact.clone(),
            },
        }
    }
}

impl Default for SessionState {
    fn default() -> Self {
        Self {
            sequence: 0,
            has_conversation: false,
            record_ids: HashSet::new(),
            arena: EntryArena::default(),
            entries: Vec::new(),
            entries_by_id: HashMap::new(),
            records: Vec::new(),
            records_by_operation: HashMap::new(),
            open_operation_indices: HashMap::new(),
            lanes: vec![LanePointer {
                lane: MAIN_LANE.to_string(),
                leaf_id: None,
            }],
            main_lane_active_tools: Some(None),
            log: Vec::new(),
            stats: SessionStats::default(),
            name: None,
            labels: HashMap::new(),
            document_cache: None,
        }
    }
}

impl SessionState {
    /// Creates an empty session state initialized with the default `"main"` lane.
    pub fn new() -> Self {
        Self::default()
    }

    /// Replays and validates a [`LoadedSessionJournal`] into a fresh [`SessionState`].
    pub fn from_loaded(loaded: &LoadedSessionJournal) -> Result<Self, HistoryError> {
        validate_header(&loaded.header)?;
        let mut state = Self::with_replay_capacities(
            loaded.mutations.len(),
            loaded.mutations.len(),
            loaded.mutations.len() / 2,
        );
        for (index, mutation) in loaded.mutations.iter().enumerate() {
            let line = index + 2;
            validate_mutation_shape(mutation, line)?;
            validate_mutation_payload(mutation)?;
            state
                .apply_mutation(mutation.clone())
                .map_err(|error| HistoryError::InvalidJson {
                    line,
                    message: error.to_string(),
                })?;
        }
        Ok(state)
    }

    pub(crate) fn with_replay_capacities(
        mutations: usize,
        entry_capacity: usize,
        record_capacity: usize,
    ) -> Self {
        Self {
            record_ids: HashSet::with_capacity(record_capacity),
            arena: EntryArena::with_capacity(entry_capacity),
            entries: Vec::with_capacity(entry_capacity),
            entries_by_id: HashMap::with_capacity(entry_capacity),
            records: Vec::with_capacity(record_capacity),
            log: Vec::with_capacity(mutations),
            ..Self::default()
        }
    }

    /// Validates a mutation batch against this state's current sequence and
    /// invariants without mutating state.
    pub fn validate(
        &self,
        mutations: Vec<SessionMutation>,
    ) -> Result<ValidatedBatch, HistoryError> {
        for mutation in &mutations {
            validate_mutation_payload(mutation)?;
        }
        self.validate_mutations(&mutations)?;
        Ok(ValidatedBatch {
            base_sequence: self.sequence,
            mutations,
        })
    }

    /// Applies a previously validated batch to this state.
    ///
    /// # Panics
    ///
    /// Panics if `self.sequence() != batch.base_sequence()`, indicating the caller
    /// applied a stale batch after another mutation already advanced the state.
    pub fn apply(&mut self, batch: ValidatedBatch) {
        assert_eq!(
            self.sequence, batch.base_sequence,
            "SessionState::apply called with stale ValidatedBatch: state sequence is {}, batch base_sequence is {}",
            self.sequence, batch.base_sequence
        );
        for mutation in batch.mutations {
            self.apply_validated_mutation(mutation);
        }
    }

    /// Returns `true` if any committed entry in this session is a user or
    /// assistant message (matching Pi's conversation materialization predicate).
    pub fn has_conversation(&self) -> bool {
        self.has_conversation
    }

    /// Returns `true` when no mutations have been applied to this state.
    pub fn is_empty(&self) -> bool {
        self.log.is_empty()
    }

    /// Returns the highest applied mutation sequence number (`0` when empty).
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Returns the next consecutive mutation sequence number (`sequence() + 1`).
    pub fn next_sequence(&self) -> u64 {
        self.sequence.saturating_add(1)
    }

    pub(crate) fn require_lane(&self, lane: &str) -> Result<Option<String>, HistoryError> {
        self.require_lane_ref(lane)
            .map(|leaf| leaf.map(str::to_owned))
    }

    fn require_lane_ref(&self, lane: &str) -> Result<Option<&str>, HistoryError> {
        if let Some(first) = self.lanes.first()
            && first.lane == lane
        {
            return Ok(first.leaf_id.as_deref());
        }
        self.lanes
            .iter()
            .find(|pointer| pointer.lane == lane)
            .map(|pointer| pointer.leaf_id.as_deref())
            .ok_or_else(|| HistoryError::InvalidLane(format!("lane not found: {lane}")))
    }

    pub(crate) fn validate_new_lane(&self, lane: &str) -> Result<(), HistoryError> {
        if self.lanes.iter().any(|pointer| pointer.lane == lane) {
            return Err(HistoryError::AlreadyExists(format!("lane {lane}")));
        }
        Ok(())
    }

    pub(crate) fn validate_target(&self, target: Option<&str>) -> Result<(), HistoryError> {
        if let Some(id) = target
            && !self.entries_by_id.contains_key(id)
        {
            return Err(HistoryError::NotFound(id.to_string()));
        }
        Ok(())
    }

    pub(crate) fn validate_unused_id(&self, id: &str) -> Result<(), HistoryError> {
        if self.entries_by_id.contains_key(id)
            || (!self.record_ids.is_empty() && self.record_ids.contains(id))
        {
            return Err(HistoryError::AlreadyExists(id.to_string()));
        }
        Ok(())
    }

    fn validate_live_mutation(&self, mutation: &SessionMutation) -> Result<(), HistoryError> {
        let seq = mutation.seq();
        self.validate_next_sequence(seq)?;

        match mutation {
            SessionMutation::Entry { lane, record } => {
                self.validate_entry_mutation(lane.as_deref(), record)
            }
            SessionMutation::Record { record } => {
                self.validate_record_mutation(record)?;
                if matches!(
                    record.record.as_ref(),
                    LaneRecordEntry::OperationStarted { .. }
                ) && let Some(open) = self.open_operation_indices.get(&record.lane)
                    && let Some(&latest_index) = open.last()
                {
                    return Err(HistoryError::Storage(format!(
                        "lane {} already has an open operation {}",
                        record.lane, self.records[latest_index].id
                    )));
                }
                Ok(())
            }
            SessionMutation::Lane { leaf_id, .. } => self.validate_target(leaf_id.as_deref()),
            SessionMutation::Fact { fact, .. } => self.validate_fact_mutation(fact),
        }
    }

    fn validate_next_sequence(&self, seq: u64) -> Result<(), HistoryError> {
        if seq != self.next_sequence() {
            return Err(HistoryError::InvalidEntry(format!(
                "non-consecutive seq {seq}; expected {}",
                self.next_sequence()
            )));
        }
        Ok(())
    }

    fn validate_entry_mutation(
        &self,
        lane: Option<&str>,
        record: &SessionRecord,
    ) -> Result<(), HistoryError> {
        self.validate_unused_id(&record.id)?;
        if let Some(lane) = lane {
            let leaf = self.require_lane_ref(lane)?;
            if record.parent_id.as_deref() != leaf {
                return Err(HistoryError::InvalidEntry(format!(
                    "entry {} does not chain to lane {lane}",
                    record.id
                )));
            }
        }
        if let Some(parent_id) = &record.parent_id
            && !self
                .entries
                .last()
                .is_some_and(|entry| entry.id == *parent_id)
            && !self.entries_by_id.contains_key(parent_id)
        {
            return Err(HistoryError::InvalidEntry(format!(
                "entry {} references missing parent {parent_id}",
                record.id
            )));
        }
        if needs_ancestry_validation(record.entry.as_ref()) {
            let branch = self.branch_entries_at(record.parent_id.as_deref())?;
            validate_entry_ancestry(record, &branch)?;
        }
        Ok(())
    }

    fn validate_record_mutation(&self, record: &LaneRecord) -> Result<(), HistoryError> {
        self.require_lane(&record.lane)?;
        self.validate_unused_id(&record.id)
    }

    fn validate_fact_mutation(&self, fact: &SessionFact) -> Result<(), HistoryError> {
        if let SessionFact::Label { target_id, .. } = fact {
            self.validate_target(Some(target_id))?;
        }
        Ok(())
    }

    /// Validates a mutation batch without cloning the materialized session
    /// state. Only transaction-local IDs, lane tips, and open operations are staged.
    pub(crate) fn validate_mutations(
        &self,
        mutations: &[SessionMutation],
    ) -> Result<(), HistoryError> {
        if mutations.is_empty() {
            return Ok(());
        }
        if let [mutation] = mutations {
            return self.validate_live_mutation(mutation);
        }

        let mut next_sequence = self.next_sequence();
        let mut transaction_ids = HashSet::with_capacity(mutations.len());
        let mut transaction_entry_ids = HashSet::with_capacity(mutations.len());
        let mut lane_tips = self
            .lanes
            .iter()
            .map(|pointer| (pointer.lane.clone(), pointer.leaf_id.clone()))
            .collect::<HashMap<_, _>>();
        let mut open_operations: HashMap<String, Vec<String>> = HashMap::new();

        for mutation in mutations {
            let seq = mutation.seq();
            if seq != next_sequence {
                return Err(HistoryError::InvalidEntry(format!(
                    "non-consecutive seq {seq}; expected {next_sequence}"
                )));
            }

            let target_exists = |id: &str| {
                self.entries_by_id.contains_key(id) || transaction_entry_ids.contains(id)
            };
            let validate_unused_id = |id: &str| {
                if self.entries_by_id.contains_key(id)
                    || self.record_ids.contains(id)
                    || transaction_ids.contains(id)
                {
                    Err(HistoryError::AlreadyExists(id.to_string()))
                } else {
                    Ok(())
                }
            };

            match mutation {
                SessionMutation::Entry { lane, record } => {
                    validate_unused_id(&record.id)?;
                    if let Some(lane) = lane {
                        let leaf = lane_tips.get(lane).ok_or_else(|| {
                            HistoryError::InvalidLane(format!("lane not found: {lane}"))
                        })?;
                        if &record.parent_id != leaf {
                            return Err(HistoryError::InvalidEntry(format!(
                                "entry {} does not chain to lane {lane}",
                                record.id
                            )));
                        }
                    }
                    if let Some(parent_id) = &record.parent_id
                        && !target_exists(parent_id)
                    {
                        return Err(HistoryError::InvalidEntry(format!(
                            "entry {} references missing parent {parent_id}",
                            record.id
                        )));
                    }
                    transaction_ids.insert(record.id.as_str());
                    transaction_entry_ids.insert(record.id.as_str());
                    if let Some(lane) = lane {
                        lane_tips.insert(lane.clone(), Some(record.id.clone()));
                    }
                }
                SessionMutation::Record { record } => {
                    if !lane_tips.contains_key(&record.lane) {
                        return Err(HistoryError::InvalidLane(format!(
                            "lane not found: {}",
                            record.lane
                        )));
                    }
                    validate_unused_id(&record.id)?;
                    if matches!(
                        record.record.as_ref(),
                        LaneRecordEntry::OperationStarted { .. }
                            | LaneRecordEntry::OperationFinished { .. }
                    ) {
                        let open = match open_operations.entry(record.lane.clone()) {
                            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                            std::collections::hash_map::Entry::Vacant(entry) => entry.insert(
                                self.open_operation_indices
                                    .get(&record.lane)
                                    .into_iter()
                                    .flatten()
                                    .rev()
                                    .map(|index| self.records[*index].id.clone())
                                    .collect(),
                            ),
                        };
                        match record.record.as_ref() {
                            LaneRecordEntry::OperationStarted { .. } => {
                                if let Some(id) = open.first() {
                                    return Err(HistoryError::Storage(format!(
                                        "lane {} already has an open operation {}",
                                        record.lane, id
                                    )));
                                }
                                open.push(record.id.clone());
                            }
                            LaneRecordEntry::OperationFinished { run_id, .. } => {
                                open.retain(|id| id != run_id);
                            }
                            _ => unreachable!(),
                        }
                    }
                    transaction_ids.insert(record.id.as_str());
                }
                SessionMutation::Lane { lane, leaf_id, .. } => {
                    if let Some(leaf_id) = leaf_id
                        && !target_exists(leaf_id)
                    {
                        return Err(HistoryError::NotFound(leaf_id.clone()));
                    }
                    lane_tips.insert(lane.clone(), leaf_id.clone());
                }
                SessionMutation::Fact { fact, .. } => {
                    if let SessionFact::Label { target_id, .. } = fact
                        && !target_exists(target_id)
                    {
                        return Err(HistoryError::NotFound(target_id.clone()));
                    }
                }
            }
            next_sequence = next_sequence.saturating_add(1);
        }

        for mutation in mutations {
            if let SessionMutation::Entry { record, .. } = mutation
                && needs_ancestry_validation(record.entry.as_ref())
            {
                let mut path = Vec::new();
                let mut current = record.parent_id.as_deref();
                while let Some(id) = current {
                    let candidate = mutations
                        .iter()
                        .filter_map(|item| match item {
                            SessionMutation::Entry {
                                record: candidate, ..
                            } if candidate.seq < record.seq => Some(candidate),
                            _ => None,
                        })
                        .find(|candidate| candidate.id == id)
                        .or_else(|| {
                            self.entries_by_id
                                .get(id)
                                .map(|index| &self.entries[*index])
                        })
                        .ok_or_else(|| HistoryError::NotFound(id.into()))?;
                    path.push(candidate.clone());
                    current = candidate.parent_id.as_deref();
                    if path.len() > self.entries.len() + mutations.len() {
                        return Err(HistoryError::InvalidEntry(
                            "cyclic session entry ancestry".into(),
                        ));
                    }
                }
                path.reverse();
                validate_entry_ancestry(record, &path)?;
            }
        }
        Ok(())
    }

    /// Applies a mutation that has already passed validation. This path is
    /// infallible so durable append can precede the in-memory state update.
    pub(crate) fn apply_validated_mutation(&mut self, mutation: SessionMutation) {
        let seq = mutation.seq();
        match mutation {
            SessionMutation::Entry { lane, record } => self.apply_entry(seq, lane, record),
            SessionMutation::Record { record } => self.apply_record(seq, record),
            SessionMutation::Lane { lane, leaf_id, .. } => self.apply_lane(seq, lane, leaf_id),
            SessionMutation::Fact { fact, .. } => self.apply_fact(seq, fact),
        }
    }

    pub(crate) fn apply_mutation(&mut self, mutation: SessionMutation) -> Result<(), HistoryError> {
        let seq = mutation.seq();
        self.validate_next_sequence(seq)?;
        match mutation {
            SessionMutation::Entry { lane, record } => {
                self.validate_and_apply_entry(seq, lane, record)?;
            }
            SessionMutation::Record { record } => {
                self.validate_record_mutation(&record)?;
                self.apply_record(seq, record);
            }
            SessionMutation::Lane { lane, leaf_id, .. } => {
                self.validate_target(leaf_id.as_deref())?;
                self.apply_lane(seq, lane, leaf_id);
            }
            SessionMutation::Fact { fact, .. } => {
                self.validate_fact_mutation(&fact)?;
                self.apply_fact(seq, fact);
            }
        }
        Ok(())
    }

    fn validate_and_apply_entry(
        &mut self,
        seq: u64,
        lane: Option<String>,
        record: SharedSessionRecord,
    ) -> Result<(), HistoryError> {
        if !self.record_ids.is_empty() && self.record_ids.contains(&record.id) {
            return Err(HistoryError::AlreadyExists(record.id.clone()));
        }
        if let Some(lane) = lane.as_deref() {
            let leaf = self.require_lane_ref(lane)?;
            if record.parent_id.as_deref() != leaf {
                return Err(HistoryError::InvalidEntry(format!(
                    "entry {} does not chain to lane {lane}",
                    record.id
                )));
            }
        }
        if let Some(parent_id) = &record.parent_id
            && !self
                .entries
                .last()
                .is_some_and(|entry| entry.id == *parent_id)
            && !self.entries_by_id.contains_key(parent_id)
        {
            return Err(HistoryError::InvalidEntry(format!(
                "entry {} references missing parent {parent_id}",
                record.id
            )));
        }
        if needs_ancestry_validation(record.entry.as_ref()) {
            if self.entries_by_id.contains_key(&record.id) {
                return Err(HistoryError::AlreadyExists(record.id.clone()));
            }
            let branch = self.branch_entries_at(record.parent_id.as_deref())?;
            validate_entry_ancestry(&record, &branch)?;
        }
        let entry_index = self.entries.len();
        match self.entries_by_id.entry(record.id.clone()) {
            std::collections::hash_map::Entry::Occupied(_) => {
                return Err(HistoryError::AlreadyExists(record.id.clone()));
            }
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(entry_index);
            }
        }
        self.sequence = seq;
        if is_conversation_entry(record.entry.as_ref()) {
            self.has_conversation = true;
        }
        if matches!(record.entry.as_ref(), SessionEntry::Message(_)) {
            self.stats.message_count = self.stats.message_count.saturating_add(1);
        }
        if let Some(usage) = crate::usage::session_entry_usage(record.entry.as_ref()) {
            self.add_usage(&SessionUsage::from(usage));
        }
        if let Some(lane) = &lane {
            if lane == MAIN_LANE
                && matches!(record.entry.as_ref(), SessionEntry::ActiveToolsChange(_))
            {
                self.main_lane_active_tools = Some(Some(entry_index));
            }
            let pointer = if let Some(first) = self.lanes.first_mut()
                && first.lane == *lane
            {
                first
            } else {
                self.lanes
                    .iter_mut()
                    .find(|pointer| pointer.lane == *lane)
                    .expect("validated mutation lane must remain present")
            };
            match &mut pointer.leaf_id {
                Some(existing) => existing.clone_from(&record.id),
                None => pointer.leaf_id = Some(record.id.clone()),
            }
        }
        self.arena.insert(Arc::clone(&record));
        self.entries.push(record);
        self.log.push(StoredLogItem::Entry {
            seq,
            entry_index,
            lane,
        });
        Ok(())
    }

    fn apply_entry(&mut self, seq: u64, lane: Option<String>, record: SharedSessionRecord) {
        self.sequence = seq;
        if is_conversation_entry(record.entry.as_ref()) {
            self.has_conversation = true;
        }
        if matches!(record.entry.as_ref(), SessionEntry::Message(_)) {
            self.stats.message_count = self.stats.message_count.saturating_add(1);
        }
        if let Some(usage) = crate::usage::session_entry_usage(record.entry.as_ref()) {
            self.add_usage(&SessionUsage::from(usage));
        }
        let entry_index = self.entries.len();
        let entry_id = record.id.clone();
        if let Some(lane) = &lane {
            if lane == MAIN_LANE
                && matches!(record.entry.as_ref(), SessionEntry::ActiveToolsChange(_))
            {
                self.main_lane_active_tools = Some(Some(entry_index));
            }
            let pointer = if let Some(first) = self.lanes.first_mut()
                && first.lane == *lane
            {
                first
            } else {
                self.lanes
                    .iter_mut()
                    .find(|pointer| pointer.lane == *lane)
                    .expect("validated mutation lane must remain present")
            };
            match &mut pointer.leaf_id {
                Some(existing) => existing.clone_from(&entry_id),
                None => pointer.leaf_id = Some(entry_id.clone()),
            }
        }
        self.arena.insert(Arc::clone(&record));
        self.entries.push(record);
        self.entries_by_id.insert(entry_id, entry_index);
        self.log.push(StoredLogItem::Entry {
            seq,
            entry_index,
            lane,
        });
    }

    fn apply_record(&mut self, seq: u64, record: SharedLaneRecord) {
        self.sequence = seq;
        self.record_ids.insert(record.id.clone());
        // Normal work is billed by its durable entry. Attributed records may
        // mirror that usage; only detached adjustments add another charge.
        match record.record.as_ref() {
            LaneRecordEntry::Usage(usage)
                if matches!(usage.attribution, UsageAttribution::Adjustment { .. }) =>
            {
                self.add_usage(&usage.usage);
            }
            LaneRecordEntry::CacheWarm { usage, .. } => {
                self.add_usage(&SessionUsage::from(usage));
            }
            _ => {}
        }
        let record_index = self.records.len();
        let operation_key = if matches!(
            record.record.as_ref(),
            LaneRecordEntry::OperationStarted { .. }
        ) {
            Some(record.id.clone())
        } else {
            record.record.run_id().map(str::to_owned)
        };
        let started_lane = matches!(
            record.record.as_ref(),
            LaneRecordEntry::OperationStarted { .. }
        )
        .then(|| record.lane.clone());
        let finished_operation = match record.record.as_ref() {
            LaneRecordEntry::OperationFinished { run_id, .. } => {
                Some((record.lane.clone(), run_id.clone()))
            }
            _ => None,
        };
        self.records.push(record);
        if let Some(run_id) = operation_key {
            self.records_by_operation
                .entry(run_id)
                .or_default()
                .push(record_index);
        }
        if let Some(lane) = started_lane {
            self.open_operation_indices
                .entry(lane)
                .or_default()
                .push(record_index);
        }
        if let Some((lane, run_id)) = finished_operation
            && let Some(open) = self.open_operation_indices.get_mut(&lane)
        {
            open.retain(|index| self.records[*index].id != run_id);
        }
        self.log.push(StoredLogItem::Record { seq, record_index });
    }

    fn add_usage(&mut self, usage: &SessionUsage) {
        self.stats.cached_tokens = self.stats.cached_tokens.saturating_add(usage.cache_read);
        self.stats.uncached_tokens = self
            .stats
            .uncached_tokens
            .saturating_add(usage.input)
            .saturating_add(usage.cache_write);
        self.stats.total_tokens = self.stats.total_tokens.saturating_add(usage.total_tokens);
        self.stats.cost_total += usage.cost.total;
    }

    fn apply_lane(&mut self, seq: u64, lane: String, leaf_id: Option<String>) {
        self.sequence = seq;
        if lane == MAIN_LANE {
            self.main_lane_active_tools = if leaf_id.is_none() { Some(None) } else { None };
        }
        if let Some(pointer) = self.lanes.iter_mut().find(|pointer| pointer.lane == lane) {
            pointer.leaf_id.clone_from(&leaf_id);
        } else {
            self.lanes.push(LanePointer {
                lane: lane.clone(),
                leaf_id: leaf_id.clone(),
            });
        }
        self.log.push(StoredLogItem::Lane { seq, lane, leaf_id });
    }

    fn apply_fact(&mut self, seq: u64, fact: SessionFact) {
        self.sequence = seq;
        match &fact {
            SessionFact::Name { name } => self.name.clone_from(name),
            SessionFact::Label { target_id, label } => {
                if let Some(label) = label {
                    self.labels.insert(target_id.clone(), label.clone());
                } else {
                    self.labels.remove(target_id);
                }
            }
        }
        self.log.push(StoredLogItem::Fact { seq, fact });
    }

    // -------------------------------------------------------------------------
    // Pure mutation-preparation helpers
    // -------------------------------------------------------------------------

    pub fn prepare_create_lane(
        &self,
        lane: impl Into<String>,
        parent_id: Option<&str>,
    ) -> Result<ValidatedBatch, HistoryError> {
        let lane = lane.into();
        self.validate_new_lane(&lane)?;
        self.validate_target(parent_id)?;
        self.validate(vec![SessionMutation::Lane {
            seq: self.next_sequence(),
            lane,
            leaf_id: parent_id.map(str::to_string),
        }])
    }

    pub fn prepare_move_lane(
        &self,
        lane: &str,
        to: Option<&str>,
    ) -> Result<ValidatedBatch, HistoryError> {
        self.require_lane(lane)?;
        self.validate_target(to)?;
        self.validate(vec![SessionMutation::Lane {
            seq: self.next_sequence(),
            lane: lane.to_string(),
            leaf_id: to.map(str::to_string),
        }])
    }

    pub fn prepare_branch(&self, leaf_id: Option<&str>) -> Result<ValidatedBatch, HistoryError> {
        self.prepare_move_lane(MAIN_LANE, leaf_id)
    }

    pub fn prepare_append_provisioned_entry(
        &self,
        provisioned: ProvisionedEntry,
        lane: &str,
    ) -> Result<(SharedSessionRecord, ValidatedBatch), HistoryError> {
        validate_provisioned_entry(&provisioned)?;
        let parent_id = self.require_lane(lane)?;
        self.validate_unused_id(&provisioned.id)?;
        let timestamp_ms = now_ms();
        let record = Arc::new(SessionRecord {
            id: provisioned.id,
            seq: self.next_sequence(),
            parent_id,
            timestamp_ms,
            entry: normalize_entry_for_commit(&provisioned.entry, timestamp_ms)?,
            raw: None,
        });
        if needs_ancestry_validation(record.entry.as_ref()) {
            let branch = self.branch_entries_at(record.parent_id.as_deref())?;
            validate_entry_ancestry(&record, &branch)?;
        }
        let batch = ValidatedBatch {
            base_sequence: self.sequence,
            mutations: vec![SessionMutation::Entry {
                lane: Some(lane.to_string()),
                record: Arc::clone(&record),
            }],
        };
        Ok((record, batch))
    }

    pub fn prepare_append_entry(
        &self,
        entry: SessionEntry,
        lane: &str,
    ) -> Result<(String, ValidatedBatch), HistoryError> {
        let (record, batch) = self.prepare_append_session_record(entry, lane)?;
        Ok((record.id.clone(), batch))
    }

    pub fn prepare_append(
        &self,
        entry: SessionEntry,
    ) -> Result<(String, ValidatedBatch), HistoryError> {
        self.prepare_append_entry(entry, MAIN_LANE)
    }

    pub fn prepare_append_session_record(
        &self,
        entry: SessionEntry,
        lane: &str,
    ) -> Result<(SharedSessionRecord, ValidatedBatch), HistoryError> {
        self.prepare_append_shared_session_record(Arc::new(entry), lane)
    }

    pub fn prepare_append_shared_session_record(
        &self,
        entry: SharedSessionEntry,
        lane: &str,
    ) -> Result<(SharedSessionRecord, ValidatedBatch), HistoryError> {
        self.prepare_append_provisioned_entry(
            ProvisionedEntry {
                id: next_unique_id("entry"),
                entry,
            },
            lane,
        )
    }

    pub fn prepare_append_message(
        &self,
        message: impl IntoJournalMessage,
    ) -> Result<(String, ValidatedBatch), HistoryError> {
        self.prepare_append(SessionEntry::message(message.into_journal_message()?))
    }

    pub fn prepare_append_custom_entry(
        &self,
        custom_type: impl Into<String>,
        data: Option<Arc<RawValue>>,
    ) -> Result<(String, ValidatedBatch), HistoryError> {
        self.prepare_append(SessionEntry::Custom(CustomEntry {
            custom_type: custom_type.into(),
            data,
        }))
    }

    pub fn prepare_append_batch(
        &self,
        entries: impl IntoIterator<Item = SessionEntry>,
    ) -> Result<(Vec<String>, ValidatedBatch), HistoryError> {
        let (records, batch) = self.prepare_append_batch_records(entries)?;
        let ids = records
            .into_iter()
            .map(|record| record.id.clone())
            .collect();
        Ok((ids, batch))
    }

    pub fn prepare_append_batch_records(
        &self,
        entries: impl IntoIterator<Item = SessionEntry>,
    ) -> Result<(Vec<SharedSessionRecord>, ValidatedBatch), HistoryError> {
        self.prepare_append_shared_batch_records(entries.into_iter().map(Arc::new))
    }

    pub fn prepare_append_shared_batch_records(
        &self,
        entries: impl IntoIterator<Item = SharedSessionEntry>,
    ) -> Result<(Vec<SharedSessionRecord>, ValidatedBatch), HistoryError> {
        self.prepare_batch_records_internal(
            entries.into_iter().map(|entry| (entry, None)),
            false,
            now_ms,
        )
    }

    pub fn prepare_append_provisioned_batch_records(
        &self,
        entries: impl IntoIterator<Item = ProvisionedEntry>,
    ) -> Result<(Vec<SharedSessionRecord>, ValidatedBatch), HistoryError> {
        let mut mutations = Vec::new();
        let mut records = Vec::new();
        let mut seen_ids = HashSet::new();
        let mut parent_id = self.require_lane(MAIN_LANE)?;
        let mut next_sequence = self.next_sequence();
        for provisioned in entries {
            validate_provisioned_entry(&provisioned)?;
            self.validate_unused_id(&provisioned.id)?;
            if !seen_ids.insert(provisioned.id.clone()) {
                return Err(HistoryError::AlreadyExists(provisioned.id));
            }
            let timestamp_ms = now_ms();
            let entry = normalize_entry_for_commit(&provisioned.entry, timestamp_ms)?;
            let id = provisioned.id;
            let record = Arc::new(SessionRecord {
                id: id.clone(),
                seq: next_sequence,
                parent_id,
                timestamp_ms,
                entry,
                raw: None,
            });
            mutations.push(SessionMutation::Entry {
                lane: Some(MAIN_LANE.to_string()),
                record: Arc::clone(&record),
            });
            parent_id = Some(id);
            next_sequence = next_sequence.saturating_add(1);
            records.push(record);
        }
        let batch = self.validate(mutations)?;
        Ok((records, batch))
    }

    pub fn prepare_append_normalized_batch_records(
        &self,
        entries: impl IntoIterator<Item = (SharedSessionEntry, i64)>,
    ) -> Result<(Vec<SharedSessionRecord>, ValidatedBatch), HistoryError> {
        self.prepare_batch_records_internal(
            entries
                .into_iter()
                .map(|(entry, timestamp_ms)| (entry, Some(timestamp_ms))),
            true,
            now_ms,
        )
    }

    fn prepare_batch_records_internal(
        &self,
        entries: impl IntoIterator<Item = (SharedSessionEntry, Option<i64>)>,
        already_normalized: bool,
        mut timestamp_ms: impl FnMut() -> i64,
    ) -> Result<(Vec<SharedSessionRecord>, ValidatedBatch), HistoryError> {
        let mut mutations = Vec::new();
        let mut records = Vec::new();
        let mut parent_id = self.require_lane(MAIN_LANE)?;
        let mut next_sequence = self.next_sequence();
        for (entry, prepared_timestamp_ms) in entries {
            let timestamp_ms = prepared_timestamp_ms.unwrap_or_else(&mut timestamp_ms);
            let id = next_unique_id("entry");
            validate_provisioned_entry(&ProvisionedEntry {
                id: id.clone(),
                entry: Arc::clone(&entry),
            })?;
            let entry = if already_normalized {
                entry
            } else {
                normalize_entry_for_commit(&entry, timestamp_ms)?
            };
            let record = Arc::new(SessionRecord {
                id: id.clone(),
                seq: next_sequence,
                parent_id,
                timestamp_ms,
                entry,
                raw: None,
            });
            mutations.push(SessionMutation::Entry {
                lane: Some(MAIN_LANE.to_string()),
                record: Arc::clone(&record),
            });
            parent_id = Some(id);
            next_sequence = next_sequence.saturating_add(1);
            records.push(record);
        }
        let batch = self.validate(mutations)?;
        Ok((records, batch))
    }

    pub fn prepare_append_lane_record(
        &self,
        new_record: NewLaneRecord,
    ) -> Result<(SharedLaneRecord, ValidatedBatch), HistoryError> {
        let (mut records, batch) = self.prepare_append_lane_records_batch([new_record])?;
        Ok((records.pop().expect("one requested lane record"), batch))
    }

    pub fn prepare_append_lane_records_batch(
        &self,
        new_records: impl IntoIterator<Item = NewLaneRecord>,
    ) -> Result<(Vec<SharedLaneRecord>, ValidatedBatch), HistoryError> {
        let mut records = Vec::new();
        let mut mutations = Vec::new();
        let mut next_sequence = self.next_sequence();
        for new_record in new_records {
            validate_new_lane_record(&new_record)?;
            let record = Arc::new(LaneRecord {
                id: new_record.id,
                seq: next_sequence,
                lane: new_record.lane,
                timestamp_ms: now_ms(),
                record: new_record.record,
            });
            next_sequence = next_sequence.saturating_add(1);
            mutations.push(SessionMutation::Record {
                record: Arc::clone(&record),
            });
            records.push(record);
        }
        let batch = self.validate(mutations)?;
        Ok((records, batch))
    }

    pub fn prepare_record_recovery_attempt(
        &self,
        lane: &str,
        run_id: &str,
        anchor_seq: u64,
        attempt: u32,
    ) -> Result<(SharedLaneRecord, ValidatedBatch), HistoryError> {
        self.prepare_append_lane_record(NewLaneRecord {
            id: next_unique_id("recovery-attempt"),
            lane: lane.to_string(),
            record: Arc::new(LaneRecordEntry::RecoveryAttempt {
                run_id: pi_core::RunId::from(run_id),
                anchor_seq: Some(anchor_seq),
                attempt,
            }),
        })
    }

    pub fn prepare_set_name(&self, name: Option<String>) -> Result<ValidatedBatch, HistoryError> {
        self.validate(vec![SessionMutation::Fact {
            seq: self.next_sequence(),
            fact: SessionFact::Name { name },
        }])
    }

    /// Prepares a session-name fact together with a tree entry for external consumers.
    pub fn prepare_set_name_with_entry(
        &self,
        name: Option<String>,
    ) -> Result<(SharedSessionRecord, ValidatedBatch), HistoryError> {
        self.prepare_metadata_fact(SessionFact::Name { name }, "session_info")
    }

    pub fn prepare_set_label(
        &self,
        target_id: &str,
        label: Option<String>,
    ) -> Result<ValidatedBatch, HistoryError> {
        self.validate_target(Some(target_id))?;
        self.validate(vec![SessionMutation::Fact {
            seq: self.next_sequence(),
            fact: SessionFact::Label {
                target_id: target_id.to_string(),
                label,
            },
        }])
    }

    /// Prepares an entry-label fact together with a tree entry for external consumers.
    pub fn prepare_set_label_with_entry(
        &self,
        target_id: &str,
        label: Option<String>,
    ) -> Result<(SharedSessionRecord, ValidatedBatch), HistoryError> {
        self.prepare_metadata_fact(
            SessionFact::Label {
                target_id: target_id.to_string(),
                label: label.filter(|label| !label.is_empty()),
            },
            "label",
        )
    }

    fn prepare_metadata_fact(
        &self,
        fact: SessionFact,
        kind: &str,
    ) -> Result<(SharedSessionRecord, ValidatedBatch), HistoryError> {
        let mut data = serde_json::Map::new();
        data.insert("type".into(), Value::String(kind.to_string()));
        match &fact {
            SessionFact::Name { name } => {
                if let Some(name) = name {
                    data.insert("name".into(), Value::String(name.clone()));
                }
            }
            SessionFact::Label { target_id, label } => {
                self.validate_target(Some(target_id))?;
                data.insert("targetId".into(), Value::String(target_id.clone()));
                if let Some(label) = label {
                    data.insert("label".into(), Value::String(label.clone()));
                }
            }
        }
        let record = Arc::new(SessionRecord {
            id: next_unique_id("entry"),
            seq: self.next_sequence(),
            parent_id: self.require_lane(MAIN_LANE)?,
            timestamp_ms: now_ms(),
            entry: Arc::new(SessionEntry::Custom(CustomEntry {
                custom_type: format!("pi.coding-agent.legacy.{kind}"),
                data: Some(
                    crate::raw_json::document(&Value::Object(data))
                        .map_err(HistoryError::InvalidPayload)?,
                ),
            })),
            raw: None,
        });
        let batch = self.validate(vec![
            SessionMutation::Entry {
                lane: Some(MAIN_LANE.to_string()),
                record: Arc::clone(&record),
            },
            SessionMutation::Fact {
                seq: record.seq.saturating_add(1),
                fact,
            },
        ])?;
        Ok((record, batch))
    }

    // -------------------------------------------------------------------------
    // Pure queries, projections, snapshots, and documents
    // -------------------------------------------------------------------------

    #[inline]
    pub fn arena(&self) -> &EntryArena {
        &self.arena
    }

    #[inline]
    pub fn entry_id_of(&self, wire_id: &str) -> Option<EntryId> {
        self.arena.lookup(wire_id)
    }

    pub fn tip_entry_id(&self, lane: &str) -> Result<Option<EntryId>, HistoryError> {
        let Some(leaf_wire) = self.require_lane_ref(lane)? else {
            return Ok(None);
        };
        self.arena
            .lookup(leaf_wire)
            .map(Some)
            .ok_or_else(|| HistoryError::NotFound(leaf_wire.to_string()))
    }

    pub fn active_context_at(
        &self,
        header: &SessionHeader,
        tip: EntryId,
    ) -> Result<SessionContext, HistoryError> {
        header.with_initial_tools(self.arena.active_context_at(Some(tip))?)
    }

    pub fn leaf_id(&self) -> Option<String> {
        self.leaf_id_for_lane(MAIN_LANE).ok().flatten()
    }

    pub fn leaf_id_for_lane(&self, lane: &str) -> Result<Option<String>, HistoryError> {
        self.require_lane(lane)
    }

    pub fn get_entry(&self, id: &str) -> Option<SharedSessionRecord> {
        self.entry_by_id(id).cloned()
    }

    pub fn lanes(&self) -> Vec<LanePointer> {
        self.lanes.clone()
    }

    pub fn find_entries(
        &self,
        query: &EntryQuery,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        validate_limit(query.limit)?;
        validate_cursor(query.after_seq)?;
        let source: Box<dyn Iterator<Item = &SharedSessionRecord> + '_> = match query.order {
            EntryOrder::OldestFirst => Box::new(self.entries.iter()),
            EntryOrder::NewestFirst => Box::new(self.entries.iter().rev()),
        };
        let mut results = Vec::new();
        for entry in source {
            if !matches_entry_query(entry, query) {
                continue;
            }
            results.push(entry.clone());
            if results.len() == query.limit.unwrap_or(usize::MAX) {
                break;
            }
        }
        Ok(results)
    }

    pub fn find_entries_on_branch(
        &self,
        query: &BranchQuery,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        self.find_entries_on_lane_branch(MAIN_LANE, query)
    }

    pub fn find_entries_on_lane_branch(
        &self,
        lane: &str,
        query: &BranchQuery,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        validate_limit(query.entries.limit)?;
        validate_cursor(query.entries.after_seq)?;
        let start = match &query.start {
            Some(start) => Some(start.clone()),
            None => self.require_lane(lane)?,
        };
        let Some(start) = start else {
            return Ok(Vec::new());
        };
        let mut results = Vec::new();
        match query.entries.order {
            EntryOrder::NewestFirst => {
                for entry in self.ancestors(&start)? {
                    let entry = entry?;
                    let reached_bound = query.stop_at_id.as_deref() == Some(entry.id.as_str())
                        || query.stop_at_type == Some(entry.entry.entry_type());
                    if matches_entry_query(entry, &query.entries) {
                        results.push(entry.clone());
                    }
                    if reached_bound || results.len() == query.entries.limit.unwrap_or(usize::MAX) {
                        break;
                    }
                }
            }
            EntryOrder::OldestFirst => {
                let mut path = self.walk_to_root(&start)?;
                path.reverse();
                for entry in path {
                    let reached_bound = query.stop_at_id.as_deref() == Some(entry.id.as_str())
                        || query.stop_at_type == Some(entry.entry.entry_type());
                    if matches_entry_query(entry, &query.entries) {
                        results.push(entry.clone());
                    }
                    if reached_bound || results.len() == query.entries.limit.unwrap_or(usize::MAX) {
                        break;
                    }
                }
            }
        }
        Ok(results)
    }

    pub fn branch_entries(&self) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        self.branch_entries_for_lane(MAIN_LANE)
    }

    pub fn branch_entries_for_lane(
        &self,
        lane: &str,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        self.branch_entries_at(self.require_lane(lane)?.as_deref())
    }

    pub fn branch_entries_at(
        &self,
        leaf_id: Option<&str>,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        let mut path = match leaf_id {
            Some(id) => self.walk_to_root(id)?,
            None => Vec::new(),
        };
        path.reverse();
        Ok(path.into_iter().cloned().collect())
    }

    pub fn context(&self, header: &SessionHeader) -> Result<SessionContext, HistoryError> {
        self.context_with_options(header, &SessionContextBuildOptions::default())
    }

    pub fn context_with_options(
        &self,
        header: &SessionHeader,
        options: &SessionContextBuildOptions,
    ) -> Result<SessionContext, HistoryError> {
        if options.entry_transforms.is_empty() && options.entry_projectors.is_empty() {
            return header.with_initial_tools(self.default_context_for_lane(MAIN_LANE)?);
        }
        let entries = self.branch_entries()?;
        header.with_initial_tools(build_session_context(&entries, options)?)
    }

    pub fn context_at_with_options(
        &self,
        header: &SessionHeader,
        leaf_id: Option<&str>,
        options: &SessionContextBuildOptions,
    ) -> Result<SessionContext, HistoryError> {
        if options.entry_transforms.is_empty() && options.entry_projectors.is_empty() {
            return header.with_initial_tools(self.default_context_at(leaf_id)?);
        }
        let entries = self.branch_entries_at(leaf_id)?;
        header.with_initial_tools(build_session_context(&entries, options)?)
    }

    pub fn selected_active_tools(
        &self,
        header: &SessionHeader,
    ) -> Result<Option<Vec<String>>, HistoryError> {
        if let Some(cached) = self.main_lane_active_tools {
            if let Some(index) = cached
                && let SessionEntry::ActiveToolsChange(change) = self.entries[index].entry.as_ref()
            {
                return Ok(Some(change.active_tool_names.clone()));
            }
            return header.initial_active_tools();
        }
        let latest = self.find_entries_on_branch(&BranchQuery {
            entries: EntryQuery {
                entry_type: Some(SessionEntryType::ActiveToolsChange),
                limit: Some(1),
                ..Default::default()
            },
            ..Default::default()
        })?;
        if let Some(record) = latest.into_iter().next()
            && let SessionEntry::ActiveToolsChange(change) = record.entry.as_ref()
        {
            return Ok(Some(change.active_tool_names.clone()));
        }
        header.initial_active_tools()
    }

    pub fn consecutive_recovery_attempts(
        &self,
        lane: &str,
        run_id: &str,
        anchor_seq: u64,
    ) -> Result<u32, HistoryError> {
        let records = self.find_records(&RecordQuery {
            lane: Some(lane.to_string()),
            run_id: Some(run_id.to_string()),
            order: EntryOrder::OldestFirst,
            ..Default::default()
        })?;
        let mut count = 0_u32;
        let mut max_attempt = 0_u32;
        for record in records {
            match record.record.as_ref() {
                LaneRecordEntry::RecoveryAttempt {
                    anchor_seq: rec_anchor,
                    attempt,
                    ..
                } => {
                    if rec_anchor.is_none_or(|seq| seq == anchor_seq) {
                        count = count.saturating_add(1);
                        max_attempt = max_attempt.max(*attempt);
                    }
                }
                LaneRecordEntry::Usage(usage) => {
                    let UsageAttribution::Adjustment {
                        details: Some(details),
                        ..
                    } = &usage.attribution
                    else {
                        continue;
                    };
                    let Ok(parsed) = serde_json::from_str::<Value>(details.get()) else {
                        continue;
                    };
                    let Some(marker) = parsed.get("piRs.recoveryAttempt") else {
                        continue;
                    };
                    if marker.get("anchorSeq").and_then(Value::as_u64) == Some(anchor_seq) {
                        count = count.saturating_add(1);
                        if let Some(attempt) = marker
                            .get("attempt")
                            .and_then(Value::as_u64)
                            .and_then(|v| u32::try_from(v).ok())
                        {
                            max_attempt = max_attempt.max(attempt);
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(max_attempt.max(count))
    }

    pub(crate) fn default_context_for_lane(
        &self,
        lane: &str,
    ) -> Result<SessionContext, HistoryError> {
        self.default_context_at(self.require_lane_ref(lane)?)
    }

    pub(crate) fn default_context_at(
        &self,
        leaf_id: Option<&str>,
    ) -> Result<SessionContext, HistoryError> {
        match leaf_id {
            None => self.arena.active_context_at(None),
            Some(id) => {
                let tip = self
                    .arena
                    .lookup(id)
                    .ok_or_else(|| HistoryError::NotFound(id.to_string()))?;
                self.arena.active_context_at(Some(tip))
            }
        }
    }

    pub fn find_records(&self, query: &RecordQuery) -> Result<Vec<SharedLaneRecord>, HistoryError> {
        validate_record_query(query)?;
        validate_limit(query.limit)?;
        validate_cursor(query.after_seq)?;
        let limit = query.limit.unwrap_or(usize::MAX);
        let mut results = Vec::new();
        if let Some(run_id) = query.run_id.as_deref() {
            let Some(indices) = self.records_by_operation.get(run_id) else {
                return Ok(results);
            };
            let iter: Box<dyn Iterator<Item = &usize> + '_> = match query.order {
                EntryOrder::OldestFirst => Box::new(indices.iter()),
                EntryOrder::NewestFirst => Box::new(indices.iter().rev()),
            };
            for &index in iter {
                let record = &self.records[index];
                if !matches_record_query(record, query) {
                    continue;
                }
                results.push(record.clone());
                if results.len() == limit {
                    break;
                }
            }
            return Ok(results);
        }
        let source: Box<dyn Iterator<Item = &SharedLaneRecord> + '_> = match query.order {
            EntryOrder::OldestFirst => Box::new(self.records.iter()),
            EntryOrder::NewestFirst => Box::new(self.records.iter().rev()),
        };
        for record in source {
            if !matches_record_query(record, query) {
                continue;
            }
            results.push(record.clone());
            if results.len() == limit {
                break;
            }
        }
        Ok(results)
    }

    pub fn find_open_operations(
        &self,
        lane: &str,
        limit: Option<usize>,
    ) -> Result<Vec<SharedLaneRecord>, HistoryError> {
        validate_limit(limit)?;
        Ok(self
            .open_operation_indices
            .get(lane)
            .into_iter()
            .flatten()
            .rev()
            .take(limit.unwrap_or(usize::MAX))
            .map(|index| self.records[*index].clone())
            .collect())
    }

    pub fn get_log(
        &self,
        after_seq: Option<u64>,
        limit: Option<usize>,
    ) -> Result<Vec<LogItem>, HistoryError> {
        validate_limit(limit)?;
        validate_cursor(after_seq)?;
        Ok(self
            .log
            .iter()
            .filter(|item| after_seq.is_none_or(|after| item.seq() > after))
            .take(limit.unwrap_or(usize::MAX))
            .map(|item| item.materialize(self))
            .collect())
    }

    pub fn name(&self) -> Option<String> {
        self.name.clone()
    }

    pub fn label(&self, id: &str) -> Option<String> {
        self.labels.get(id).cloned()
    }

    pub fn stats(&self) -> SessionStats {
        self.stats.clone()
    }

    pub fn mutations(&self) -> Vec<SessionMutation> {
        self.log
            .iter()
            .map(|item| match item {
                StoredLogItem::Entry {
                    entry_index, lane, ..
                } => SessionMutation::Entry {
                    lane: lane.clone(),
                    record: Arc::clone(&self.entries[*entry_index]),
                },
                StoredLogItem::Record { record_index, .. } => SessionMutation::Record {
                    record: Arc::clone(&self.records[*record_index]),
                },
                StoredLogItem::Lane { seq, lane, leaf_id } => SessionMutation::Lane {
                    seq: *seq,
                    lane: lane.clone(),
                    leaf_id: leaf_id.clone(),
                },
                StoredLogItem::Fact { seq, fact } => SessionMutation::Fact {
                    seq: *seq,
                    fact: fact.clone(),
                },
            })
            .collect()
    }

    pub fn document(&self, header: &SessionHeader) -> SessionDocument {
        SessionDocument {
            header: header.clone(),
            entries: self.entries.clone(),
            records: self.records.clone(),
            lanes: self.lanes.clone(),
            log: self.log.iter().map(|item| item.materialize(self)).collect(),
            name: self.name.clone(),
            labels: self.labels.clone(),
            stats: self.stats.clone(),
        }
    }

    pub fn encode_jsonl(&self, header: &SessionHeader) -> Result<String, HistoryError> {
        let mutations = self.mutations();
        encode_session_jsonl(header, &mutations)
    }

    pub fn summary(
        &self,
        header: &SessionHeader,
        location: &SessionLocation,
        modified_at: f64,
    ) -> SessionSummary {
        SessionSummary {
            id: header.id.clone(),
            created_at: header.created_at,
            modified_at,
            source_format: SESSION_SCHEMA_VERSION,
            storage_key: location.storage_key().map(str::to_owned),
            session_file: location.file_path().map(Path::to_path_buf),
            parent_session_id: header.parent_session_id.clone(),
            metadata: header.metadata.clone(),
            wire_fields: header.extra.clone(),
        }
    }

    pub(crate) fn into_transcript(
        self,
        header: SessionHeader,
    ) -> Result<crate::SessionTranscript, HistoryError> {
        let context = header.with_initial_tools(self.default_context_for_lane(MAIN_LANE)?)?;
        let branch = self.branch_entries_for_lane(MAIN_LANE)?;
        let usage = crate::usage::aggregate_usage(&self.entries, &self.records);
        Ok(crate::SessionTranscript {
            header,
            name: self.name,
            branch,
            context,
            usage,
        })
    }

    /// Returns the cached immutable document if already up to date with `self.log`.
    /// Callers holding a read lock can hit this fast path without taking a write lock.
    pub fn cached_shared_document(&self, header: &SessionHeader) -> Option<Arc<SessionDocument>> {
        self.document_cache
            .as_ref()
            .filter(|document| document.log.len() == self.log.len() && &document.header == header)
            .map(Arc::clone)
    }

    /// Returns the immutable document for the current mutation revision.
    /// Refreshes an unretained view from the new journal suffix. Retained
    /// views stay immutable and require a fresh materialization instead.
    pub fn shared_document(&mut self, header: &SessionHeader) -> Arc<SessionDocument> {
        if let Some(document) = self.cached_shared_document(header) {
            return document;
        }
        let document = if let Some(mut cached) = self.document_cache.take()
            && let Some(document) = Arc::get_mut(&mut cached)
            && &document.header == header
        {
            self.refresh_document(document);
            cached
        } else {
            Arc::new(self.document(header))
        };
        self.document_cache = Some(Arc::clone(&document));
        document
    }

    fn refresh_document(&self, document: &mut SessionDocument) {
        document
            .entries
            .extend_from_slice(&self.entries[document.entries.len()..]);
        document
            .records
            .extend_from_slice(&self.records[document.records.len()..]);
        for item in &self.log[document.log.len()..] {
            if let StoredLogItem::Fact {
                fact: SessionFact::Label { target_id, .. },
                ..
            } = item
            {
                if let Some(label) = self.labels.get(target_id) {
                    document.labels.insert(target_id.clone(), label.clone());
                } else {
                    document.labels.remove(target_id);
                }
            }
            document.log.push(item.materialize(self));
        }
        document.lanes.clone_from(&self.lanes);
        document.name.clone_from(&self.name);
        document.stats.clone_from(&self.stats);
    }

    #[cfg(test)]
    pub(crate) fn has_cached_document(&self) -> bool {
        self.document_cache.is_some()
    }

    pub fn create_fork_mutations(
        &self,
        options: &ForkOptions,
    ) -> Result<Vec<SessionMutation>, HistoryError> {
        let (entries, lanes) = match options {
            ForkOptions::Tree => (self.entries.clone(), self.lanes.clone()),
            ForkOptions::Branch { entry_id, position } => {
                let selected = match entry_id {
                    Some(id) => Some(id.clone()),
                    None => self.require_lane(MAIN_LANE)?,
                };
                let target = match selected {
                    None => None,
                    Some(id) => {
                        let entry = self.entry_by_id(&id).ok_or_else(|| {
                            HistoryError::InvalidForkTarget(format!("entry not found: {id}"))
                        })?;
                        let effective_position = position.unwrap_or(if entry_id.is_some() {
                            ForkPosition::Before
                        } else {
                            ForkPosition::At
                        });
                        match effective_position {
                            ForkPosition::At => Some(entry.id.clone()),
                            ForkPosition::Before => {
                                if !matches!(entry.entry.as_ref(), SessionEntry::Message(message)
                                    if matches!(message.message.as_standard(), Some(pi_core::Message::User(_))))
                                {
                                    return Err(HistoryError::InvalidForkTarget(
                                        "Invalid entry ID for forking".to_string(),
                                    ));
                                }
                                entry.parent_id.clone()
                            }
                        }
                    }
                };
                let entries = match &target {
                    Some(id) => {
                        let mut path = self.walk_to_root(id)?;
                        path.reverse();
                        path.into_iter().cloned().collect()
                    }
                    None => Vec::new(),
                };
                (
                    entries,
                    vec![LanePointer {
                        lane: MAIN_LANE.to_string(),
                        leaf_id: target,
                    }],
                )
            }
        };

        Ok(self.create_snapshot_mutations(entries, lanes))
    }

    /// Prepares a validated fork snapshot, propagating initial active tool
    /// selection from `source_header`, compacting shared message replay buffers,
    /// and replaying the snapshot into a fresh [`SessionState`].
    pub fn prepare_fork(
        &self,
        source_header: &SessionHeader,
        mut target_header: SessionHeader,
        options: &ForkOptions,
    ) -> Result<PreparedFork, HistoryError> {
        if let Some(tools) = source_header.initial_active_tools()? {
            target_header.set_initial_active_tools(tools)?;
        }
        validate_header(&target_header)?;
        let mutations = self.create_fork_mutations(options)?;
        let mut validation_state = SessionState::with_replay_capacities(
            mutations.len(),
            mutations.len(),
            mutations.len() / 2,
        );
        for mutation in &mutations {
            validation_state.apply_mutation(mutation.clone())?;
        }
        Ok(PreparedFork {
            header: target_header,
            mutations,
            state: validation_state,
        })
    }

    /// Projects the complete active main-lane branch as standalone mutations.
    ///
    /// Unlike an interactive fork target, the active leaf may be any session
    /// entry (for example custom metadata, model change, or compaction).
    pub fn create_main_branch_snapshot_mutations(
        &self,
    ) -> Result<Vec<SessionMutation>, HistoryError> {
        let target = self.require_lane(MAIN_LANE)?;
        let entries = match &target {
            Some(id) => {
                let mut path = self.walk_to_root(id)?;
                path.reverse();
                path.into_iter().cloned().collect()
            }
            None => Vec::new(),
        };
        Ok(self.create_snapshot_mutations(
            entries,
            vec![LanePointer {
                lane: MAIN_LANE.to_string(),
                leaf_id: target,
            }],
        ))
    }

    fn create_snapshot_mutations(
        &self,
        entries: Vec<SharedSessionRecord>,
        lanes: Vec<LanePointer>,
    ) -> Vec<SessionMutation> {
        let mut mutations = Vec::new();
        let mut seq = 1u64;
        let labels = entries
            .iter()
            .filter_map(|entry| {
                self.labels
                    .get(&entry.id)
                    .map(|label| (entry.id.clone(), label.clone()))
            })
            .collect::<Vec<_>>();
        for entry in entries {
            let record = Arc::new(SessionRecord {
                id: entry.id.clone(),
                seq,
                parent_id: entry.parent_id.clone(),
                timestamp_ms: entry.timestamp_ms,
                entry: Arc::clone(&entry.entry),
                raw: entry.raw.clone(),
            });
            mutations.push(SessionMutation::Entry { lane: None, record });
            seq = seq.saturating_add(1);
        }
        for pointer in lanes {
            mutations.push(SessionMutation::Lane {
                seq,
                lane: pointer.lane,
                leaf_id: pointer.leaf_id,
            });
            seq = seq.saturating_add(1);
        }
        if self.name.is_some() {
            mutations.push(SessionMutation::Fact {
                seq,
                fact: SessionFact::Name {
                    name: self.name.clone(),
                },
            });
            seq = seq.saturating_add(1);
        }
        for (target_id, label) in labels {
            mutations.push(SessionMutation::Fact {
                seq,
                fact: SessionFact::Label {
                    target_id,
                    label: Some(label),
                },
            });
            seq = seq.saturating_add(1);
        }
        mutations
    }

    fn entry_by_id(&self, id: &str) -> Option<&SharedSessionRecord> {
        self.entries_by_id
            .get(id)
            .and_then(|index| self.entries.get(*index))
    }

    fn walk_to_root<'a>(
        &'a self,
        start: &str,
    ) -> Result<Vec<&'a SharedSessionRecord>, HistoryError> {
        let mut idx = *self
            .entries_by_id
            .get(start)
            .ok_or_else(|| HistoryError::NotFound(start.to_string()))?;
        let mut path = Vec::with_capacity(idx + 1);
        loop {
            let entry = &self.entries[idx];
            path.push(entry);
            let Some(parent_id) = entry.parent_id.as_deref() else {
                return Ok(path);
            };
            if idx > 0 && self.entries[idx - 1].id == parent_id {
                idx -= 1;
                continue;
            }
            let mut visited = HashSet::with_capacity(path.len() + 16);
            for seen in &path {
                visited.insert(seen.id.as_str());
            }
            let mut next = Some(parent_id);
            while let Some(id) = next {
                if !visited.insert(id) {
                    return Err(HistoryError::InvalidEntry(format!(
                        "session branch contains a cycle at {id}"
                    )));
                }
                let entry = self
                    .entry_by_id(id)
                    .ok_or_else(|| HistoryError::InvalidEntry(format!("entry not found: {id}")))?;
                path.push(entry);
                next = entry.parent_id.as_deref();
            }
            return Ok(path);
        }
    }

    fn ancestors(&self, start: &str) -> Result<Ancestors<'_>, HistoryError> {
        let first = self
            .entry_by_id(start)
            .ok_or_else(|| HistoryError::NotFound(start.to_string()))?;
        Ok(Ancestors {
            state: self,
            next: Some(&first.id),
            visited: HashSet::new(),
        })
    }
}

struct Ancestors<'a> {
    state: &'a SessionState,
    next: Option<&'a str>,
    visited: HashSet<&'a str>,
}

impl<'a> Iterator for Ancestors<'a> {
    type Item = Result<&'a SharedSessionRecord, HistoryError>;

    fn next(&mut self) -> Option<Self::Item> {
        let id = self.next.take()?;
        if !self.visited.insert(id) {
            return Some(Err(HistoryError::InvalidEntry(format!(
                "session branch contains a cycle at {id}"
            ))));
        }
        match self.state.entry_by_id(id) {
            Some(entry) => {
                self.next = entry.parent_id.as_deref();
                Some(Ok(entry))
            }
            None => Some(Err(HistoryError::InvalidEntry(format!(
                "entry not found: {id}"
            )))),
        }
    }
}

fn validate_limit(limit: Option<usize>) -> Result<(), HistoryError> {
    if limit == Some(0) {
        return Err(HistoryError::InvalidQuery(
            "limit must be a positive integer".to_string(),
        ));
    }
    Ok(())
}

fn validate_cursor(after_seq: Option<u64>) -> Result<(), HistoryError> {
    // Rust's unsigned cursor type already excludes the invalid values checked
    // by Pi's JavaScript facade (negative and fractional numbers).
    let _ = after_seq;
    Ok(())
}

fn matches_entry_query(entry: &SessionRecord, query: &EntryQuery) -> bool {
    let type_matches = query
        .entry_type
        .is_none_or(|entry_type| entry.entry.entry_type() == entry_type);
    let custom_matches = query.custom_type.as_ref().is_none_or(|custom_type| {
        matches!(entry.entry.as_ref(), SessionEntry::Custom(custom) if custom.custom_type == *custom_type)
    });
    let cursor_matches = query.after_seq.is_none_or(|after| match query.order {
        EntryOrder::OldestFirst => entry.seq > after,
        EntryOrder::NewestFirst => entry.seq < after,
    });
    type_matches && custom_matches && cursor_matches
}

fn matches_record_query(record: &LaneRecord, query: &RecordQuery) -> bool {
    let operation_matches = query.operation_kind.is_none_or(|kind| {
        matches!(
            record.record.as_ref(),
            LaneRecordEntry::OperationStarted { intent, .. } if intent.kind() == kind
        )
    });
    let run_matches = query.run_id.as_ref().is_none_or(|run_id| {
        if matches!(
            record.record.as_ref(),
            LaneRecordEntry::OperationStarted { .. }
        ) {
            record.id == *run_id
        } else {
            record.record.run_id() == Some(run_id.as_str())
        }
    });
    query.lane.as_ref().is_none_or(|lane| record.lane == *lane)
        && query
            .record_type
            .is_none_or(|record_type| record.record.record_type() == record_type)
        && run_matches
        && operation_matches
        && query.after_seq.is_none_or(|after| record.seq > after)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::{Barrier, Mutex};

    use pi_core::{
        AssistantMessage, ContentBlock, Message, ModelId, ProviderId, StopReason, TextContent,
        ToolCallId, ToolResultMessage, Usage, UserMessage,
    };
    use serde_json::json;

    use super::*;
    use crate::{HeaderKind, InMemorySessionRepository, SessionRepository};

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

    fn message_entry(message: Message) -> SessionEntry {
        SessionEntry::message(AgentMessage::from_message(message).unwrap())
    }

    fn payload_pointer(record: &SessionRecord) -> usize {
        let SessionEntry::Custom(custom) = record.entry.as_ref() else {
            panic!("expected custom entry");
        };
        custom.data.as_ref().expect("payload JSON").get().as_ptr() as usize
    }

    #[test]
    fn session_state_retains_one_entry_payload_copy() {
        let mut state = SessionState::default();
        state
            .apply_mutation(SessionMutation::Entry {
                lane: Some(MAIN_LANE.to_string()),
                record: Arc::new(SessionRecord {
                    id: "entry".to_string(),
                    seq: 1,
                    parent_id: None,
                    timestamp_ms: 1,
                    entry: Arc::new(SessionEntry::Custom(CustomEntry {
                        custom_type: "benchmark".to_string(),
                        data: Some(crate::test_raw_json(
                            json!({ "payload": "x".repeat(4_096) }),
                        )),
                    })),
                    raw: None,
                }),
            })
            .unwrap();

        let entry_index = *state.entries_by_id.get("entry").unwrap();
        let log_entry_index = match &state.log[0] {
            StoredLogItem::Entry { entry_index, .. } => *entry_index,
            _ => panic!("expected entry log item"),
        };
        let pointers = [
            payload_pointer(&state.entries[0]),
            payload_pointer(&state.entries[entry_index]),
            payload_pointer(&state.entries[log_entry_index]),
        ]
        .into_iter()
        .collect::<HashSet<_>>();

        assert_eq!(
            pointers.len(),
            1,
            "the canonical entry payload should be retained only once"
        );
    }

    #[test]
    fn shared_document_refresh_reuses_previous_entry_payloads() {
        let mut state = SessionState::default();
        let header = SessionHeader::new("snapshot");
        state
            .apply_mutation(SessionMutation::Entry {
                lane: Some(MAIN_LANE.to_string()),
                record: Arc::new(SessionRecord {
                    id: "first".to_string(),
                    seq: 1,
                    parent_id: None,
                    timestamp_ms: 1,
                    entry: Arc::new(SessionEntry::Custom(CustomEntry {
                        custom_type: "payload".to_string(),
                        data: Some(crate::test_raw_json(
                            json!({ "payload": "x".repeat(4_096) }),
                        )),
                    })),
                    raw: None,
                }),
            })
            .unwrap();
        let (entry_payload, log_payload) = {
            let document = state.shared_document(&header);
            let LogItem::Entry { entry, .. } = &document.log[0] else {
                panic!("expected entry log item");
            };
            (
                payload_pointer(&document.entries[0]),
                payload_pointer(entry),
            )
        };

        state
            .apply_mutation(SessionMutation::Entry {
                lane: Some(MAIN_LANE.to_string()),
                record: Arc::new(SessionRecord {
                    id: "second".to_string(),
                    seq: 2,
                    parent_id: Some("first".to_string()),
                    timestamp_ms: 2,
                    entry: Arc::new(SessionEntry::Custom(CustomEntry {
                        custom_type: "payload".to_string(),
                        data: None,
                    })),
                    raw: None,
                }),
            })
            .unwrap();

        assert!(
            state.has_cached_document(),
            "an unretained snapshot should survive append for incremental refresh"
        );
        assert_eq!(
            state.document_cache.as_ref().unwrap().entries.len(),
            1,
            "append must leave snapshot refresh to the next reader"
        );
        let document = state.shared_document(&header);
        assert_eq!(document.entries.len(), 2);
        assert_eq!(document.log.len(), 2);
        assert_eq!(payload_pointer(&document.entries[0]), entry_payload);
        let LogItem::Entry { entry, .. } = &document.log[0] else {
            panic!("expected entry log item");
        };
        assert_eq!(payload_pointer(entry), log_payload);
        assert_eq!(document.leaf_id(MAIN_LANE).unwrap(), Some("second"));
    }

    #[test]
    fn atomic_validation_tracks_transaction_local_entries_and_lane_tips() {
        let mut state = SessionState::default();
        let mutations = vec![
            SessionMutation::Entry {
                lane: Some(MAIN_LANE.to_string()),
                record: Arc::new(SessionRecord {
                    id: "root".to_string(),
                    seq: 1,
                    parent_id: None,
                    timestamp_ms: 1,
                    entry: Arc::new(SessionEntry::Custom(CustomEntry {
                        custom_type: "root".to_string(),
                        data: None,
                    })),
                    raw: None,
                }),
            },
            SessionMutation::Lane {
                seq: 2,
                lane: "worker".to_string(),
                leaf_id: Some("root".to_string()),
            },
            SessionMutation::Entry {
                lane: Some("worker".to_string()),
                record: Arc::new(SessionRecord {
                    id: "child".to_string(),
                    seq: 3,
                    parent_id: Some("root".to_string()),
                    timestamp_ms: 2,
                    entry: Arc::new(SessionEntry::Custom(CustomEntry {
                        custom_type: "child".to_string(),
                        data: None,
                    })),
                    raw: None,
                }),
            },
            SessionMutation::Fact {
                seq: 4,
                fact: SessionFact::Label {
                    target_id: "child".to_string(),
                    label: Some("checkpoint".to_string()),
                },
            },
        ];

        let batch = state.validate(mutations).unwrap();
        state.apply(batch);

        assert_eq!(state.sequence(), 4);
        assert_eq!(
            state.leaf_id_for_lane("worker").unwrap().as_deref(),
            Some("child")
        );
        assert_eq!(state.label("child").as_deref(), Some("checkpoint"));

        let invalid = vec![SessionMutation::Entry {
            lane: Some(MAIN_LANE.to_string()),
            record: Arc::new(SessionRecord {
                id: "root".to_string(),
                seq: 5,
                parent_id: Some("root".to_string()),
                timestamp_ms: 3,
                entry: Arc::new(SessionEntry::Custom(CustomEntry {
                    custom_type: "duplicate".to_string(),
                    data: None,
                })),
                raw: None,
            }),
        }];
        assert!(matches!(
            state.validate(invalid),
            Err(HistoryError::AlreadyExists(_))
        ));
        assert_eq!(state.sequence(), 4, "validation must not mutate live state");
    }

    #[test]
    fn validate_then_apply_advances_sequence() {
        let mut state = SessionState::new();
        assert!(state.is_empty());
        assert!(!state.has_conversation());
        assert_eq!(state.sequence(), 0);

        let batch = state
            .validate(vec![SessionMutation::Entry {
                lane: Some(MAIN_LANE.to_string()),
                record: Arc::new(SessionRecord {
                    id: "msg-1".to_string(),
                    seq: 1,
                    parent_id: None,
                    timestamp_ms: 10,
                    entry: Arc::new(SessionEntry::message(
                        AgentMessage::from_message(Message::user(UserMessage::text("hello", 10)))
                            .unwrap(),
                    )),
                    raw: None,
                }),
            }])
            .unwrap();

        assert_eq!(batch.base_sequence(), 0);
        assert_eq!(batch.mutations().len(), 1);
        assert!(batch.contains_conversation());
        assert_eq!(state.sequence(), 0, "validate must not mutate state");

        state.apply(batch);
        assert!(!state.is_empty());
        assert!(state.has_conversation());
        assert_eq!(state.sequence(), 1);
        assert_eq!(state.leaf_id().as_deref(), Some("msg-1"));
    }

    #[test]
    #[should_panic(expected = "stale")]
    fn apply_with_stale_base_panics() {
        let mut state = SessionState::new();
        let make_custom = |id: &str, seq: u64, parent: Option<&str>| SessionMutation::Entry {
            lane: Some(MAIN_LANE.to_string()),
            record: Arc::new(SessionRecord {
                id: id.to_string(),
                seq,
                parent_id: parent.map(str::to_string),
                timestamp_ms: seq as i64,
                entry: Arc::new(SessionEntry::Custom(CustomEntry {
                    custom_type: "note".to_string(),
                    data: None,
                })),
                raw: None,
            }),
        };

        let first = state.validate(vec![make_custom("e1", 1, None)]).unwrap();
        let stale = state.validate(vec![make_custom("e2", 1, None)]).unwrap();
        state.apply(first);
        state.apply(stale);
    }

    #[test]
    fn has_conversation_and_validated_batch_match_pi_predicate() {
        let mut state = SessionState::new();

        // Setup entries (model change, custom, tool result, facts) are NOT conversation.
        let (_id, custom_batch) = state.prepare_append_custom_entry("setup", None).unwrap();
        assert!(!custom_batch.contains_conversation());
        state.apply(custom_batch);
        assert!(!state.has_conversation());

        let name_batch = state
            .prepare_set_name(Some("untitled".to_string()))
            .unwrap();
        assert!(!name_batch.contains_conversation());
        state.apply(name_batch);
        assert!(!state.has_conversation());

        let (_id, tool_result_batch) = state
            .prepare_append_message(Message::tool_result(ToolResultMessage {
                duration_ms: None,
                tool_call_id: ToolCallId::new("call-1"),
                tool_name: "bash".to_string(),
                content: vec![ContentBlock::Text(TextContent::new("ok"))],
                details: None,
                usage: None,
                added_tool_names: None,
                is_error: false,
                timestamp_ms: 1,
            }))
            .unwrap();
        assert!(!tool_result_batch.contains_conversation());
        state.apply(tool_result_batch);
        assert!(!state.has_conversation());

        // User message counts as conversation.
        let (_id, user_batch) = state
            .prepare_append_message(Message::user(UserMessage::text("hi", 2)))
            .unwrap();
        assert!(user_batch.contains_conversation());
        state.apply(user_batch);
        assert!(state.has_conversation());

        // Assistant message also counts as conversation on a fresh state.
        let mut assistant_state = SessionState::new();
        let assistant = Message::assistant(AssistantMessage {
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            content: Vec::new(),
            api: "test".to_string(),
            provider: ProviderId::new("provider"),
            model: ModelId::new("model"),
            provider_thinking_level: None,
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: Usage::default(),
            stop_reason: StopReason::Stop,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 3,
        });
        let (_id, assistant_batch) = assistant_state.prepare_append_message(assistant).unwrap();
        assert!(assistant_batch.contains_conversation());
        assistant_state.apply(assistant_batch);
        assert!(assistant_state.has_conversation());
    }

    #[test]
    fn from_loaded_replays_and_validates_loaded_journal() {
        let hdr = header();
        let mut state = SessionState::new();
        let (first, b1) = state
            .prepare_append_message(Message::user(UserMessage::text("hello", 1)))
            .unwrap();
        state.apply(b1);
        let b2 = state
            .prepare_set_label(&first, Some("start".to_string()))
            .unwrap();
        state.apply(b2);

        let loaded = LoadedSessionJournal {
            header: hdr.clone(),
            mutations: state.mutations(),
            modified_at_ms: Some(100.0),
        };
        let replayed = SessionState::from_loaded(&loaded).unwrap();
        assert_eq!(replayed.sequence(), 2);
        assert!(replayed.has_conversation());
        assert_eq!(replayed.label(&first).as_deref(), Some("start"));
        let replayed_doc = replayed.document(&hdr);
        let original_doc = state.document(&hdr);
        assert_eq!(replayed_doc.header, original_doc.header);
        assert_eq!(replayed_doc.entries, original_doc.entries);
        assert_eq!(replayed_doc.lanes, original_doc.lanes);
        assert_eq!(replayed_doc.labels, original_doc.labels);
        assert_eq!(replayed_doc.stats, original_doc.stats);

        // Invalid header schema version is rejected.
        let mut bad_header = hdr;
        bad_header.version = 99;
        let bad_loaded = LoadedSessionJournal {
            header: bad_header,
            mutations: Vec::new(),
            modified_at_ms: None,
        };
        assert!(matches!(
            SessionState::from_loaded(&bad_loaded),
            Err(HistoryError::UnsupportedSchema(99))
        ));
    }

    #[test]
    fn record_batches_validate_ids_and_open_operations_before_persisting() {
        use crate::{OperationIntent, OperationOutcome};

        crate::block_on(async {
            let repo = InMemorySessionRepository::new();
            let hdr = header();
            let mut journal = repo.create(&hdr).await.unwrap();
            journal.materialize(&hdr, &[]).await.unwrap();
            let mut state = SessionState::new();

            let started = |id: &str| NewLaneRecord {
                id: id.into(),
                lane: MAIN_LANE.into(),
                record: Arc::new(LaneRecordEntry::OperationStarted {
                    source_leaf_id: None,
                    intent: OperationIntent::Run {
                        original_prompt: Vec::new(),
                        initial_messages: Vec::new(),
                        system_prompt_override: None,
                        resume_data: None,
                    },
                }),
            };
            assert!(matches!(
                state.prepare_append_lane_records_batch([started("same"), started("same")]),
                Err(HistoryError::AlreadyExists(_))
            ));
            assert!(matches!(
                state.prepare_append_lane_records_batch([started("first"), started("second")]),
                Err(HistoryError::Storage(_))
            ));
            assert!(state.document(&hdr).records.is_empty());

            let (records, batch) = state
                .prepare_append_lane_records_batch([
                    started("first"),
                    NewLaneRecord {
                        id: "finished".into(),
                        lane: MAIN_LANE.into(),
                        record: Arc::new(LaneRecordEntry::OperationFinished {
                            run_id: "first".into(),
                            outcome: OperationOutcome::Completed,
                            error: None,
                            suspend_reason: None,
                        }),
                    },
                    started("second"),
                ])
                .unwrap();
            journal
                .append(batch.mutations(), crate::CommitDurability::Durable)
                .await
                .unwrap();
            state.apply(batch);

            assert_eq!(
                records.iter().map(|record| record.seq).collect::<Vec<_>>(),
                [1, 2, 3]
            );
            assert_eq!(
                state.find_open_operations(MAIN_LANE, None).unwrap(),
                vec![records[2].clone()]
            );
            assert_eq!(
                repo.read_document("session").await.unwrap().records,
                records
            );
        });
    }

    #[test]
    fn concurrent_ordinary_batches_timestamp_in_parent_sequence_order() {
        let state = Arc::new(Mutex::new(SessionState::new()));
        let clock = Arc::new(AtomicI64::new(0));
        let entered_hook = Arc::new(Barrier::new(2));
        let release_hook = Arc::new(Barrier::new(2));
        let delayed = std::thread::spawn({
            let state = Arc::clone(&state);
            let clock = Arc::clone(&clock);
            let entered_hook = Arc::clone(&entered_hook);
            let release_hook = Arc::clone(&release_hook);
            move || {
                entered_hook.wait();
                release_hook.wait();
                let mut guard = state.lock().unwrap();
                let (mut records, batch) = guard
                    .prepare_batch_records_internal(
                        [(
                            Arc::new(message_entry(Message::user(UserMessage::text(
                                "delayed child",
                                1,
                            )))),
                            None,
                        )],
                        false,
                        || clock.fetch_add(1, Ordering::SeqCst) + 1,
                    )
                    .unwrap();
                guard.apply(batch);
                records.pop().unwrap()
            }
        });

        entered_hook.wait();
        let parent = {
            let mut guard = state.lock().unwrap();
            let (mut records, batch) = guard
                .prepare_batch_records_internal(
                    [(
                        Arc::new(message_entry(Message::user(UserMessage::text("parent", 2)))),
                        None,
                    )],
                    false,
                    || clock.fetch_add(1, Ordering::SeqCst) + 1,
                )
                .unwrap();
            guard.apply(batch);
            records.pop().unwrap()
        };
        release_hook.wait();
        let child = delayed.join().unwrap();

        assert!(parent.seq < child.seq);
        assert_eq!(child.parent_id.as_deref(), Some(parent.id.as_str()));
        assert!(parent.timestamp_ms <= child.timestamp_ms);
    }

    #[test]
    fn bounded_branch_queries_preserve_direction_filters_and_stop_conditions() {
        let mut state = SessionState::new();
        let (ids, batch) = state
            .prepare_append_batch((0..4096).map(|i| {
                message_entry(Message::user(UserMessage::text(format!("message-{i}"), i)))
            }))
            .unwrap();
        state.apply(batch);
        let lane_batch = state.prepare_create_lane("worker", Some(&ids[63])).unwrap();
        state.apply(lane_batch);

        let query = BranchQuery {
            entries: EntryQuery {
                limit: Some(3),
                ..Default::default()
            },
            ..Default::default()
        };
        let get_ids = |records: Vec<SharedSessionRecord>| {
            records
                .into_iter()
                .map(|record| record.id.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            get_ids(state.find_entries_on_branch(&query).unwrap()),
            ids[4093..].iter().rev().cloned().collect::<Vec<_>>()
        );
        assert_eq!(
            get_ids(state.find_entries_on_lane_branch("worker", &query).unwrap()),
            ids[61..64].iter().rev().cloned().collect::<Vec<_>>()
        );
        let oldest = BranchQuery {
            entries: EntryQuery {
                order: EntryOrder::OldestFirst,
                ..query.entries.clone()
            },
            ..query.clone()
        };
        assert_eq!(
            get_ids(state.find_entries_on_branch(&oldest).unwrap()),
            ids[..3]
        );
        let stop = BranchQuery {
            stop_at_id: Some(ids[4094].clone()),
            ..query.clone()
        };
        assert_eq!(
            get_ids(state.find_entries_on_branch(&stop).unwrap()),
            [ids[4095].clone(), ids[4094].clone()]
        );
        let after = BranchQuery {
            entries: EntryQuery {
                after_seq: Some(4094),
                ..query.entries.clone()
            },
            ..query
        };
        assert_eq!(
            get_ids(state.find_entries_on_branch(&after).unwrap()),
            ids[4090..4093].iter().rev().cloned().collect::<Vec<_>>()
        );
        let after_oldest = BranchQuery {
            entries: EntryQuery {
                order: EntryOrder::OldestFirst,
                ..after.entries.clone()
            },
            ..after
        };
        assert_eq!(
            get_ids(state.find_entries_on_branch(&after_oldest).unwrap()),
            ids[4094..]
        );
        let (_boundary_id, boundary_batch) =
            state.prepare_append_custom_entry("boundary", None).unwrap();
        state.apply(boundary_batch);
        let (last, last_batch) = state
            .prepare_append_message(Message::user(UserMessage::text("after custom", 4097)))
            .unwrap();
        state.apply(last_batch);
        let filtered = BranchQuery {
            entries: EntryQuery {
                entry_type: Some(SessionEntryType::Message),
                limit: Some(50),
                ..Default::default()
            },
            stop_at_type: Some(SessionEntryType::Custom),
            ..Default::default()
        };
        assert_eq!(
            get_ids(state.find_entries_on_branch(&filtered).unwrap()),
            [last]
        );
    }

    #[test]
    fn shared_document_is_stable_until_the_next_mutation() {
        let hdr = header();
        let mut state = SessionState::new();
        let (_id, batch) = state
            .prepare_append_message(Message::user(UserMessage::text("first", 1)))
            .unwrap();
        state.apply(batch);

        let first = state.shared_document(&hdr);
        let same_revision = state.shared_document(&hdr);
        assert!(Arc::ptr_eq(&first, &same_revision));
        assert_eq!(first.messages().len(), 1);

        let (_id, batch2) = state
            .prepare_append_message(Message::user(UserMessage::text("second", 2)))
            .unwrap();
        state.apply(batch2);
        let next_revision = state.shared_document(&hdr);
        assert!(!Arc::ptr_eq(&first, &next_revision));
        assert_eq!(first.messages().len(), 1);
        assert_eq!(next_revision.messages().len(), 2);
        assert!(Arc::ptr_eq(&next_revision, &state.shared_document(&hdr)));
    }

    #[test]
    fn shared_document_refresh_does_not_modify_weakly_retained_snapshots() {
        let hdr = header();
        let mut state = SessionState::new();
        let previous = Arc::downgrade(&state.shared_document(&hdr));

        let (_id, batch) = state
            .prepare_append_message(Message::user(UserMessage::text("next", 1)))
            .unwrap();
        state.apply(batch);
        let current = state.shared_document(&hdr);

        assert_eq!(current.messages().len(), 1);
        assert!(previous.upgrade().is_none());
    }

    #[test]
    fn indexed_branch_and_context_match_document_without_materializing_it() {
        let hdr = header();
        let mut state = SessionState::new();
        let (first, b1) = state
            .prepare_append_message(Message::user(UserMessage::text("first", 1)))
            .unwrap();
        state.apply(b1);
        let (second, b2) = state
            .prepare_append_message(Message::user(UserMessage::text("second", 2)))
            .unwrap();
        state.apply(b2);
        let b3 = state.prepare_branch(Some(&first)).unwrap();
        state.apply(b3);
        let (sibling, b4) = state
            .prepare_append_message(Message::user(UserMessage::text("sibling", 3)))
            .unwrap();
        state.apply(b4);

        assert!(!state.has_cached_document());
        let indexed_branch = state.branch_entries().unwrap();
        let indexed_context = state.context(&hdr).unwrap();
        let indexed_second_context = state
            .context_at_with_options(&hdr, Some(&second), &SessionContextBuildOptions::default())
            .unwrap();
        assert!(!state.has_cached_document());

        let document = state.document(&hdr);
        let document_branch = document
            .branch()
            .unwrap()
            .into_iter()
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(
            indexed_branch
                .iter()
                .map(|entry| entry.id.as_str())
                .collect::<Vec<_>>(),
            [first.as_str(), sibling.as_str()]
        );
        assert_eq!(indexed_branch, document_branch);
        assert_eq!(indexed_context, document.context().unwrap());
        assert_eq!(
            indexed_second_context,
            document
                .context_at_with_options(Some(&second), &SessionContextBuildOptions::default())
                .unwrap()
        );
        assert!(!state.has_cached_document());
    }

    #[test]
    fn context_projection_after_compaction_reads_only_checkpoint_suffix() {
        let hdr = header();
        let mut state = SessionState::new();
        let b_model = state
            .prepare_append(SessionEntry::ModelChange(crate::ModelChangeEntry {
                provider: ProviderId::new("anthropic"),
                model_id: ModelId::new("claude-sonnet-4"),
            }))
            .unwrap()
            .1;
        state.apply(b_model);
        let b_think = state
            .prepare_append(SessionEntry::ThinkingLevelChange(
                crate::ThinkingLevelEntry {
                    thinking_level: "high".to_string(),
                },
            ))
            .unwrap()
            .1;
        state.apply(b_think);
        let b_tools = state
            .prepare_append(SessionEntry::ActiveToolsChange(crate::ActiveToolsEntry {
                active_tool_names: vec!["read".to_string(), "edit".to_string()],
            }))
            .unwrap()
            .1;
        state.apply(b_tools);

        let mut ids = Vec::with_capacity(2_000);
        for index in 0..2_000_i64 {
            let (id, batch) = state
                .prepare_append_message(Message::user(UserMessage::text(
                    format!("turn-{index}"),
                    index + 1,
                )))
                .unwrap();
            state.apply(batch);
            ids.push(id);
        }

        let first_kept_id = ids[1_990].clone();
        let (_comp_id, comp_batch) = state
            .prepare_append(SessionEntry::compaction(crate::CompactionEntry {
                first_kept_entry_id: Some(first_kept_id.clone()),
                from_hook: None,
                system_message: None,
                summary: "compacted 1990 turns".to_string(),
                retained_tail: Vec::new(),
                retained_entry_ids: ids[1_990..2_000].iter().cloned().map(Some).collect(),
                tokens_before: 120_000,
                details: None,
                usage: None,
            }))
            .unwrap();
        state.apply(comp_batch);

        for index in 0..5_i64 {
            let (_id, batch) = state
                .prepare_append_message(Message::user(UserMessage::text(
                    format!("post-{index}"),
                    3_000 + index,
                )))
                .unwrap();
            state.apply(batch);
        }

        let tip = state.tip_entry_id(MAIN_LANE).unwrap().expect("main tip");
        let projected = state.active_context_at(&hdr, tip).unwrap();
        assert!(
            state.arena().entries_visited_in_last_projection() <= 20,
            "expected <= 20 arena reads after compaction, visited {}",
            state.arena().entries_visited_in_last_projection()
        );
        assert_eq!(projected.thinking_level, "high");
        assert_eq!(
            projected.model,
            Some(crate::SessionModel {
                provider: ProviderId::new("anthropic"),
                model_id: ModelId::new("claude-sonnet-4"),
            })
        );
        assert_eq!(
            projected.active_tool_names,
            Some(vec!["read".to_string(), "edit".to_string()])
        );
        // 1 compaction summary + 10 retained via EntryId arena + 5 post-compaction = 16 messages
        assert_eq!(projected.messages.len(), 16);
    }
}
