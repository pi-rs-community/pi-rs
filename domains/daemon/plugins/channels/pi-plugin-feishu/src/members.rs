use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use pi_contract::AbortSignal;
use reqwest::Method;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::Mutex as AsyncMutex;
use url::Url;

use crate::auth::{FeishuApiError, FeishuAuthClient};
use crate::inbound::{FeishuMention, non_empty_trimmed};

/// Default TTL for cached per-chat member display names and missing-scope negative entries.
pub(crate) const DEFAULT_MEMBER_CACHE_TTL: Duration = Duration::from_secs(10 * 60);

/// Maximum number of chats tracked simultaneously in the in-memory display-name cache.
pub(crate) const MAX_CACHED_CHATS: usize = 64;

/// Maximum pages fetched per `GET /open-apis/im/v1/chats/:chat_id/members` refresh (200 members).
const MAX_MEMBER_PAGES: usize = 2;

/// Bounded lookup timeout on the WebSocket inbound path to protect Feishu's 3-second ACK budget.
pub(crate) const INBOUND_MEMBER_LOOKUP_TIMEOUT: Duration = Duration::from_millis(400);

struct CachedMemberName {
    name: String,
    updated_at: Instant,
}

#[derive(Default)]
struct ChatMembersEntry {
    names: HashMap<String, CachedMemberName>,
    fetched_at: Option<Instant>,
    permission_denied_until: Option<Instant>,
}

struct CacheState {
    entries: HashMap<String, ChatMembersEntry>,
    fetch_locks: HashMap<String, Arc<AsyncMutex<()>>>,
    order: VecDeque<String>,
    ttl: Duration,
    max_chats: usize,
}

impl CacheState {
    fn new(ttl: Duration, max_chats: usize) -> Self {
        Self {
            entries: HashMap::new(),
            fetch_locks: HashMap::new(),
            order: VecDeque::new(),
            ttl,
            max_chats: max_chats.max(1),
        }
    }

    fn ensure_slot(&mut self, chat_id: &str) {
        if !self.entries.contains_key(chat_id) {
            while self.order.len() >= self.max_chats {
                if let Some(evicted) = self.order.pop_front() {
                    self.entries.remove(&evicted);
                    self.fetch_locks.remove(&evicted);
                } else {
                    break;
                }
            }
            self.order.push_back(chat_id.to_owned());
            self.entries
                .insert(chat_id.to_owned(), ChatMembersEntry::default());
        }
    }

    fn entry_mut(&mut self, chat_id: &str) -> &mut ChatMembersEntry {
        self.ensure_slot(chat_id);
        self.entries
            .get_mut(chat_id)
            .expect("entry just inserted or already present")
    }

    fn fetch_lock_for(&mut self, chat_id: &str) -> Arc<AsyncMutex<()>> {
        self.ensure_slot(chat_id);
        Arc::clone(
            self.fetch_locks
                .entry(chat_id.to_owned())
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }
}

/// Bounded, TTL-cached in-memory `chat_id -> (open_id -> display_name)` resolver shared between
/// Feishu inbound signal observation and `channel_thread_context`.
#[derive(Clone)]
pub(crate) struct ChatMemberNameCache {
    state: Arc<StdMutex<CacheState>>,
}

impl Default for ChatMemberNameCache {
    fn default() -> Self {
        Self::new()
    }
}

impl ChatMemberNameCache {
    pub(crate) fn new() -> Self {
        Self::with_ttl(DEFAULT_MEMBER_CACHE_TTL, MAX_CACHED_CHATS)
    }

    pub(crate) fn with_ttl(ttl: Duration, max_chats: usize) -> Self {
        Self {
            state: Arc::new(StdMutex::new(CacheState::new(ttl, max_chats))),
        }
    }

    /// Passively harvests `(open_id -> name)` entries from incoming or historical Feishu mentions.
    pub(crate) fn record_mentions(&self, chat_id: &str, mentions: &[FeishuMention]) {
        let Some(chat_id) = non_empty_trimmed(Some(chat_id)) else {
            return;
        };
        if mentions.is_empty() {
            return;
        }
        let now = Instant::now();
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = guard.entry_mut(chat_id);
        for mention in mentions {
            let Some(name) = non_empty_trimmed(mention.name.as_deref()) else {
                continue;
            };
            let Some(open_id) = mention
                .id
                .as_ref()
                .and_then(|ids| non_empty_trimmed(ids.open_id.as_deref()))
            else {
                continue;
            };
            entry.names.insert(
                open_id.to_owned(),
                CachedMemberName {
                    name: name.to_owned(),
                    updated_at: now,
                },
            );
        }
    }

    /// Returns a cached display name (including stale entries as graceful fallback) without
    /// issuing any network requests.
    pub(crate) fn lookup_cached(&self, chat_id: &str, open_id: &str) -> Option<String> {
        let (Some(chat_id), Some(open_id)) = (
            non_empty_trimmed(Some(chat_id)),
            non_empty_trimmed(Some(open_id)),
        ) else {
            return None;
        };
        let guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .entries
            .get(chat_id)
            .and_then(|entry| entry.names.get(open_id))
            .map(|cached| cached.name.clone())
    }

    /// Returns a cached display name only if it is within the configured TTL.
    pub(crate) fn lookup_fresh_cached(
        &self,
        chat_id: &str,
        open_id: &str,
        now: Instant,
    ) -> Option<String> {
        let (Some(chat_id), Some(open_id)) = (
            non_empty_trimmed(Some(chat_id)),
            non_empty_trimmed(Some(open_id)),
        ) else {
            return None;
        };
        let guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let ttl = guard.ttl;
        guard
            .entries
            .get(chat_id)
            .and_then(|entry| entry.names.get(open_id))
            .filter(|cached| now.saturating_duration_since(cached.updated_at) < ttl)
            .map(|cached| cached.name.clone())
    }

    fn needs_refresh(&self, chat_id: &str, now: Instant) -> bool {
        let guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let ttl = guard.ttl;
        let Some(entry) = guard.entries.get(chat_id) else {
            return true;
        };
        if entry
            .permission_denied_until
            .is_some_and(|until| now < until)
        {
            return false;
        }
        match entry.fetched_at {
            Some(fetched_at) => now.saturating_duration_since(fetched_at) >= ttl,
            None => true,
        }
    }

    /// Refreshes member display names for `chat_id` if the cache entry is cold/stale and not
    /// negative-cached for missing scopes. Commits each page incrementally so partial results
    /// survive caller timeouts, and degrades silently on any API/scope/network error.
    pub(crate) async fn warm_chat_members(
        &self,
        auth: &FeishuAuthClient,
        chat_id: &str,
        signal: Option<&AbortSignal>,
    ) {
        let Some(chat_id) = non_empty_trimmed(Some(chat_id)) else {
            return;
        };
        if !is_safe_path_segment(chat_id) {
            return;
        }
        let now = Instant::now();
        if !self.needs_refresh(chat_id, now) {
            return;
        }

        let chat_lock = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.fetch_lock_for(chat_id)
        };
        let _fetch_guard = chat_lock.lock().await;
        let now = Instant::now();
        if !self.needs_refresh(chat_id, now) {
            return;
        }

        let mut page_token: Option<String> = None;
        for _ in 0..MAX_MEMBER_PAGES {
            match fetch_chat_members_page(auth, chat_id, page_token.as_deref(), signal).await {
                Ok((page_names, next_token)) => {
                    let page_now = Instant::now();
                    let mut guard = self
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let entry = guard.entry_mut(chat_id);
                    for (id, name) in page_names {
                        entry.names.insert(
                            id,
                            CachedMemberName {
                                name,
                                updated_at: page_now,
                            },
                        );
                    }
                    entry.permission_denied_until = None;
                    if next_token.is_none() {
                        entry.fetched_at = Some(page_now);
                        return;
                    }
                    page_token = next_token;
                }
                Err(err) if is_missing_scope_error(&err) => {
                    let mut guard = self
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let ttl = guard.ttl;
                    let entry = guard.entry_mut(chat_id);
                    entry.permission_denied_until = Some(Instant::now() + ttl);
                    return;
                }
                Err(_) => {
                    // Transient network error, 404, or abort: degrade gracefully without failing caller.
                    return;
                }
            }
        }

        // Reached `MAX_MEMBER_PAGES` cleanly: mark the chat fresh for TTL.
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = guard.entry_mut(chat_id);
        entry.fetched_at = Some(Instant::now());
        entry.permission_denied_until = None;
    }

    /// Resolves `open_id`'s display name in `chat_id`, optionally bounding any cache-miss or
    /// TTL-expired refresh by `timeout` (used on the WebSocket inbound path to protect the
    /// 3-second ACK ceiling). Falls back to stale cached names if refresh times out or fails.
    pub(crate) async fn resolve_name(
        &self,
        auth: &FeishuAuthClient,
        chat_id: &str,
        open_id: &str,
        timeout: Option<Duration>,
        signal: Option<&AbortSignal>,
    ) -> Option<String> {
        let (Some(chat_id), Some(open_id)) = (
            non_empty_trimmed(Some(chat_id)),
            non_empty_trimmed(Some(open_id)),
        ) else {
            return None;
        };
        let now = Instant::now();
        if let Some(name) = self.lookup_fresh_cached(chat_id, open_id, now) {
            return Some(name);
        }
        if !self.needs_refresh(chat_id, now) {
            return self.lookup_cached(chat_id, open_id);
        }

        match timeout {
            Some(limit) => {
                let _ = tokio::time::timeout(limit, self.warm_chat_members(auth, chat_id, signal))
                    .await;
            }
            None => {
                self.warm_chat_members(auth, chat_id, signal).await;
            }
        }

        self.lookup_cached(chat_id, open_id)
    }
}

fn is_safe_path_segment(raw: &str) -> bool {
    !raw.is_empty() && raw != "." && raw != ".." && !raw.contains(['/', '\\', '?', '#', '\0'])
}

fn is_missing_scope_error(err: &FeishuApiError) -> bool {
    err.http_status() == Some(403)
        || err
            .api_code()
            .is_some_and(|code| matches!(code, 99_991_671 | 99_991_672 | 99_991_679))
}

#[derive(Debug, Deserialize)]
struct ChatMemberItem {
    #[serde(default)]
    member_id: Option<String>,
    #[serde(default)]
    name: Option<String>,
}

async fn fetch_chat_members_page(
    auth: &FeishuAuthClient,
    chat_id: &str,
    page_token: Option<&str>,
    signal: Option<&AbortSignal>,
) -> Result<(Vec<(String, String)>, Option<String>), FeishuApiError> {
    let mut url =
        Url::parse(&auth.api_url(&format!("/open-apis/im/v1/chats/{chat_id}/members")))
            .map_err(|err| FeishuApiError::Config(format!("invalid Feishu members URL: {err}")))?;
    {
        let mut pairs = url.query_pairs_mut();
        pairs.append_pair("member_id_type", "open_id");
        pairs.append_pair("page_size", "100");
        if let Some(token) = page_token {
            pairs.append_pair("page_token", token);
        }
    }

    let payload = auth.request_json(Method::GET, url, None, signal).await?;
    let Some(data) = payload.get("data") else {
        return Ok((Vec::new(), None));
    };
    let mut results = Vec::new();
    if let Some(items) = data.get("items").and_then(Value::as_array) {
        for raw_item in items {
            let Ok(item) = serde_json::from_value::<ChatMemberItem>(raw_item.clone()) else {
                continue;
            };
            if let (Some(id), Some(name)) = (
                non_empty_trimmed(item.member_id.as_deref()),
                non_empty_trimmed(item.name.as_deref()),
            ) {
                results.push((id.to_owned(), name.to_owned()));
            }
        }
    }
    let has_more = data
        .get("has_more")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let next_token = if has_more {
        data.get("page_token")
            .and_then(Value::as_str)
            .and_then(|s| non_empty_trimmed(Some(s)))
            .map(str::to_owned)
    } else {
        None
    };

    Ok((results, next_token))
}

#[cfg(test)]
#[path = "../tests/unit/members_tests.rs"]
mod tests;
