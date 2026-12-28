//! Dense `EntryId(u32)` arena indexing and `O(entries_since_compaction)` compaction checkpoints.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use pi_core::{Message, ModelSelection, StopReason, ThinkingLevel};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{
    AgentMessage, HistoryError, SessionContext, SessionContextBuildOptions, SessionEntry,
    SessionModel, SessionRecord, SharedSessionRecord, build_session_context,
    session_entry_to_context_messages,
};

/// Dense 32-bit arena index assigned monotonically as entries enter [`SessionState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EntryId(pub u32);

impl EntryId {
    #[inline]
    pub const fn index(self) -> usize {
        self.0 as usize
    }
}

/// Folded configuration and retained entry references captured at a compaction boundary.
#[derive(Debug, Clone, PartialEq)]
pub struct CompactionCheckpoint {
    pub compaction_entry: EntryId,
    pub first_kept: Option<EntryId>,
    pub retained_ids: Box<[EntryId]>,
    pub model: Option<ModelSelection>,
    pub thinking: Option<ThinkingLevel>,
    pub thinking_level: Box<str>,
    pub active_tools: Option<Arc<[String]>>,
    pub has_prior_context_edit: bool,
}

#[derive(Debug, Clone)]
pub struct ArenaNode {
    pub id: EntryId,
    pub parent: Option<EntryId>,
    pub record: SharedSessionRecord,
    session_model: Option<SessionModel>,
    thinking_level: Arc<str>,
    active_tools: Option<Arc<[String]>>,
    has_branch_context_edit: bool,
    checkpoint_index: Option<u32>,
}

fn default_thinking_arc() -> Arc<str> {
    static OFF: std::sync::OnceLock<Arc<str>> = std::sync::OnceLock::new();
    Arc::clone(OFF.get_or_init(|| Arc::from("off")))
}

fn parse_thinking_level(raw: &str) -> Option<ThinkingLevel> {
    match raw {
        "off" => Some(ThinkingLevel::Off),
        "minimal" => Some(ThinkingLevel::Minimal),
        "low" => Some(ThinkingLevel::Low),
        "medium" => Some(ThinkingLevel::Medium),
        "high" => Some(ThinkingLevel::High),
        "xhigh" => Some(ThinkingLevel::XHigh),
        _ => None,
    }
}

#[derive(Debug)]
pub struct EntryArena {
    nodes: Vec<ArenaNode>,
    by_wire_id: HashMap<String, EntryId>,
    checkpoints: Vec<CompactionCheckpoint>,
    last_projection_visits: AtomicUsize,
}

impl Default for EntryArena {
    fn default() -> Self {
        Self::with_capacity(0)
    }
}

impl EntryArena {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            nodes: Vec::with_capacity(capacity),
            by_wire_id: HashMap::with_capacity(capacity),
            checkpoints: Vec::new(),
            last_projection_visits: AtomicUsize::new(0),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    #[inline]
    pub fn lookup(&self, wire_id: &str) -> Option<EntryId> {
        self.by_wire_id.get(wire_id).copied()
    }

    #[inline]
    pub(crate) fn contains_wire_id(&self, wire_id: &str) -> bool {
        self.by_wire_id.contains_key(wire_id)
    }

    #[inline]
    pub(crate) fn try_insert(
        &mut self,
        record: SharedSessionRecord,
    ) -> Result<EntryId, HistoryError> {
        let next_idx = u32::try_from(self.nodes.len()).expect("session entry arena exceeded u32");
        let id = EntryId(next_idx);
        match self.by_wire_id.entry(record.id.clone()) {
            std::collections::hash_map::Entry::Occupied(_) => {
                return Err(HistoryError::AlreadyExists(record.id.clone()));
            }
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(id);
            }
        }
        self.push_node(id, record);
        Ok(id)
    }

    #[inline]
    pub fn node(&self, id: EntryId) -> Option<&ArenaNode> {
        self.nodes.get(id.index())
    }

    #[inline]
    pub fn checkpoints(&self) -> &[CompactionCheckpoint] {
        &self.checkpoints
    }

    #[inline]
    pub fn entries_visited_in_last_projection(&self) -> usize {
        self.last_projection_visits.load(Ordering::Relaxed)
    }

    pub(crate) fn insert(&mut self, record: SharedSessionRecord) -> EntryId {
        let next_idx = u32::try_from(self.nodes.len()).expect("session entry arena exceeded u32");
        let id = EntryId(next_idx);
        self.by_wire_id.insert(record.id.clone(), id);
        self.push_node(id, record);
        id
    }

    fn push_node(&mut self, id: EntryId, record: SharedSessionRecord) {
        let parent = record.parent_id.as_deref().and_then(|parent_wire| {
            if let Some(last) = self.nodes.last()
                && last.record.id == parent_wire
            {
                return Some(last.id);
            }
            self.lookup(parent_wire)
        });

        let (mut session_model, mut thinking_level, mut active_tools, mut has_branch_context_edit) =
            match parent.and_then(|pid| self.nodes.get(pid.index())) {
                Some(pnode) => (
                    pnode.session_model.clone(),
                    Arc::clone(&pnode.thinking_level),
                    pnode.active_tools.clone(),
                    pnode.has_branch_context_edit,
                ),
                None => (None, default_thinking_arc(), None, false),
            };

        let mut checkpoint_index = None;
        match record.entry.as_ref() {
            SessionEntry::ThinkingLevelChange(change) => {
                thinking_level = Arc::from(change.thinking_level.as_str());
            }
            SessionEntry::ModelChange(change) => {
                session_model = Some(SessionModel {
                    provider: change.provider.clone(),
                    model_id: change.model_id.clone(),
                });
            }
            SessionEntry::Message(message) => {
                if let Some(Message::Assistant(assistant)) = message.message.as_standard()
                    && assistant.provider.as_str() != "unknown"
                    && assistant.model.as_str() != "unknown"
                {
                    session_model = Some(SessionModel {
                        provider: assistant.provider.clone(),
                        model_id: assistant.model.clone(),
                    });
                }
            }
            SessionEntry::ActiveToolsChange(change) => {
                active_tools = Some(Arc::from(change.active_tool_names.as_slice()));
            }
            SessionEntry::ContextEdit(_) => {
                has_branch_context_edit = true;
            }
            SessionEntry::Compaction(compaction) => {
                let first_kept = compaction
                    .first_kept_entry_id
                    .as_deref()
                    .and_then(|wire| self.lookup(wire));
                let retained_ids: Box<[EntryId]> = if !compaction.retained_entry_ids.is_empty() {
                    compaction
                        .retained_entry_ids
                        .iter()
                        .flatten()
                        .filter_map(|wire| self.lookup(wire))
                        .collect::<Vec<_>>()
                        .into_boxed_slice()
                } else if compaction.retained_tail.is_empty()
                    && let Some(fk) = first_kept
                {
                    let mut kept = Vec::new();
                    let mut cursor = parent;
                    while let Some(cid) = cursor {
                        kept.push(cid);
                        if cid == fk {
                            break;
                        }
                        cursor = self.nodes.get(cid.index()).and_then(|n| n.parent);
                    }
                    kept.reverse();
                    kept.into_boxed_slice()
                } else {
                    Box::new([])
                };
                let cp_idx =
                    u32::try_from(self.checkpoints.len()).expect("compaction checkpoints > u32");
                self.checkpoints.push(CompactionCheckpoint {
                    compaction_entry: id,
                    first_kept,
                    retained_ids,
                    model: session_model.as_ref().map(|sm| ModelSelection {
                        provider: sm.provider.clone(),
                        model_id: sm.model_id.clone(),
                    }),
                    thinking: parse_thinking_level(&thinking_level),
                    thinking_level: thinking_level.as_ref().into(),
                    active_tools: active_tools.clone(),
                    has_prior_context_edit: has_branch_context_edit,
                });
                checkpoint_index = Some(cp_idx);
            }
            SessionEntry::BranchSummary(_)
            | SessionEntry::CustomMessage(_)
            | SessionEntry::Custom(_) => {}
        }

        self.nodes.push(ArenaNode {
            id,
            parent,
            record,
            session_model,
            thinking_level,
            active_tools,
            has_branch_context_edit,
            checkpoint_index,
        });
    }

    #[inline]
    fn visit_node(&self, id: EntryId) -> Result<&ArenaNode, HistoryError> {
        self.last_projection_visits.fetch_add(1, Ordering::Relaxed);
        self.nodes
            .get(id.index())
            .ok_or_else(|| HistoryError::NotFound(format!("arena entry {}", id.0)))
    }

    /// Projects active LLM context at `tip` in `O(entries_since_compaction)` when no
    /// branch `ContextEdit` entries are present, reading folded configuration directly
    /// from the tip node without scanning pre-compaction history.
    pub fn active_context_at(&self, tip: Option<EntryId>) -> Result<SessionContext, HistoryError> {
        self.last_projection_visits.store(0, Ordering::Relaxed);
        let Some(tip) = tip else {
            return Ok(SessionContext {
                messages: Vec::new(),
                thinking_level: "off".to_string(),
                model: None,
                active_tool_names: None,
            });
        };

        let tip_node = self.visit_node(tip)?;
        if tip_node.has_branch_context_edit {
            let mut path = Vec::new();
            path.push(Arc::clone(&tip_node.record));
            let mut cur = tip_node.parent;
            while let Some(pid) = cur {
                let node = self.visit_node(pid)?;
                path.push(Arc::clone(&node.record));
                cur = node.parent;
            }
            path.reverse();
            return build_session_context(&path, &SessionContextBuildOptions::default());
        }

        let mut suffix_nodes = Vec::new();
        suffix_nodes.push(tip_node);
        let mut hit_checkpoint: Option<&CompactionCheckpoint> = tip_node
            .checkpoint_index
            .and_then(|idx| self.checkpoints.get(idx as usize));

        if hit_checkpoint.is_none() {
            let mut cur = tip_node.parent;
            while let Some(pid) = cur {
                let node = self.visit_node(pid)?;
                suffix_nodes.push(node);
                if let Some(cp_idx) = node.checkpoint_index {
                    hit_checkpoint = self.checkpoints.get(cp_idx as usize);
                    break;
                }
                cur = node.parent;
            }
        }
        suffix_nodes.reverse();

        let default_opts = SessionContextBuildOptions::default();
        let mut messages = Vec::with_capacity(suffix_nodes.len() + 8);
        for (idx, node) in suffix_nodes.iter().enumerate() {
            match node.record.entry.as_ref() {
                SessionEntry::Compaction(compaction) => {
                    if let Some(system) = &compaction.system_message {
                        messages.push(system.as_message().clone());
                    }
                    messages.push(
                        AgentMessage::custom(
                            crate::raw_json::document(&json!({
                                "role": "compactionSummary",
                                "summary": compaction.summary,
                                "tokensBefore": compaction.tokens_before,
                                "timestamp": node.record.timestamp_ms,
                            }))
                            .map_err(HistoryError::InvalidPayload)?,
                        )
                        .map_err(HistoryError::from)?,
                    );
                    if idx == 0
                        && let Some(cp) = hit_checkpoint
                        && !cp.retained_ids.is_empty()
                        && (compaction.retained_tail.is_empty()
                            || cp.retained_ids.len() == compaction.retained_tail.len())
                    {
                        for &ret_id in cp.retained_ids.iter() {
                            let ret_node = self.visit_node(ret_id)?;
                            project_standalone_record(
                                &ret_node.record,
                                &default_opts,
                                &mut messages,
                            )?;
                        }
                    } else if !compaction.retained_tail.is_empty() {
                        messages.extend(compaction.retained_tail.iter().cloned());
                    }
                }
                _ => {
                    project_standalone_record(&node.record, &default_opts, &mut messages)?;
                }
            }
        }

        Ok(SessionContext {
            messages,
            thinking_level: tip_node.thinking_level.as_ref().to_owned(),
            model: tip_node.session_model.clone(),
            active_tool_names: tip_node.active_tools.as_ref().map(|tools| tools.to_vec()),
        })
    }
}

fn project_standalone_record(
    record: &SessionRecord,
    options: &SessionContextBuildOptions,
    out: &mut Vec<AgentMessage>,
) -> Result<(), HistoryError> {
    match record.entry.as_ref() {
        SessionEntry::Message(message) => {
            if !matches!(
                message.message.as_standard(),
                Some(Message::Assistant(assistant)) if assistant.stop_reason == StopReason::Deferred
            ) {
                out.push(message.message.clone());
            }
        }
        SessionEntry::ModelChange(_)
        | SessionEntry::ThinkingLevelChange(_)
        | SessionEntry::ActiveToolsChange(_)
        | SessionEntry::ContextEdit(_) => {}
        _ => {
            out.extend(session_entry_to_context_messages(record, 0, &[], options)?);
        }
    }
    Ok(())
}
