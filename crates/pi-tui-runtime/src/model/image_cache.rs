//! Asynchronous background LRU cache for inline terminal images.
//!
//! Ensures the TUI render thread never calls `std::fs::read` synchronously and keeps total
//! cached base64/decoded payload bytes strictly within [`MAX_INLINE_IMAGE_CACHE_BYTES`] (32 MiB).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use tokio::sync::Notify;

/// Maximum total cached inline image payload bytes (32 MiB).
pub const MAX_INLINE_IMAGE_CACHE_BYTES: usize = 32 * 1024 * 1024;
const MAX_SINGLE_IMAGE_FILE_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
enum ImageCacheState {
    Loading,
    Ready {
        mime: String,
        base64: String,
        bytes: usize,
    },
    Failed,
}

#[derive(Debug, Clone)]
struct CacheEntry {
    state: ImageCacheState,
    last_used: u64,
}

#[derive(Debug)]
struct ImageCacheInner {
    max_bytes: usize,
    total_bytes: usize,
    clock: u64,
    entries: HashMap<String, CacheEntry>,
    repaint: Option<Arc<Notify>>,
}

impl ImageCacheInner {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            total_bytes: 0,
            clock: 0,
            entries: HashMap::new(),
            repaint: None,
        }
    }

    fn next_tick(&mut self) -> u64 {
        self.clock = self.clock.wrapping_add(1);
        self.clock
    }

    fn remove_entry(&mut self, key: &str) {
        if let Some(old) = self.entries.remove(key)
            && let ImageCacheState::Ready { bytes, .. } = old.state
        {
            self.total_bytes = self.total_bytes.saturating_sub(bytes);
        }
    }

    fn insert_ready(&mut self, key: String, mime: String, base64: String) {
        let bytes = mime.len().saturating_add(base64.len());
        self.remove_entry(&key);
        if bytes > self.max_bytes {
            let tick = self.next_tick();
            self.entries.insert(
                key,
                CacheEntry {
                    state: ImageCacheState::Failed,
                    last_used: tick,
                },
            );
            return;
        }
        while self.total_bytes.saturating_add(bytes) > self.max_bytes {
            let lru_key = self
                .entries
                .iter()
                .filter_map(|(k, entry)| match entry.state {
                    ImageCacheState::Ready { .. } => Some((entry.last_used, k)),
                    _ => None,
                })
                .min_by_key(|(used, _)| *used)
                .map(|(_, k)| k.clone());
            let Some(evict_key) = lru_key else {
                break;
            };
            self.remove_entry(&evict_key);
        }
        let tick = self.next_tick();
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        self.entries.insert(
            key,
            CacheEntry {
                state: ImageCacheState::Ready {
                    mime,
                    base64,
                    bytes,
                },
                last_used: tick,
            },
        );
    }

    fn insert_failed(&mut self, key: String) {
        self.remove_entry(&key);
        let tick = self.next_tick();
        self.entries.insert(
            key,
            CacheEntry {
                state: ImageCacheState::Failed,
                last_used: tick,
            },
        );
    }
}

/// Non-blocking, byte-budgeted LRU cache for inline terminal images.
#[derive(Debug, Clone)]
pub struct InlineImageCache {
    inner: Arc<Mutex<ImageCacheInner>>,
}

impl Default for InlineImageCache {
    fn default() -> Self {
        Self::with_max_bytes(MAX_INLINE_IMAGE_CACHE_BYTES)
    }
}

impl InlineImageCache {
    pub fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ImageCacheInner::new(max_bytes))),
        }
    }

    pub fn set_repaint_notify(&self, notify: Arc<Notify>) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.repaint = Some(notify);
    }

    #[cfg(test)]
    pub fn total_bytes(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .total_bytes
    }

    /// Resolves `url` without performing synchronous filesystem I/O on the UI thread.
    ///
    /// - Inline `data:image/...;base64,...` URIs decode in-memory and enter the LRU cache.
    /// - Local image files return `None` on initial miss while scheduling a background load that
    ///   populates the cache and wakes the event loop via the registered [`Notify`].
    pub fn resolve(&self, url: &str, cwd: &str) -> Option<(String, String)> {
        let trimmed = url.trim();
        if trimmed.is_empty() {
            return None;
        }
        let cache_key = if trimmed.starts_with("data:") || PathBuf::from(trimmed).is_absolute() {
            trimmed.to_string()
        } else {
            format!("{cwd}\0{trimmed}")
        };

        {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let tick = guard.next_tick();
            if let Some(entry) = guard.entries.get_mut(&cache_key) {
                entry.last_used = tick;
                return match &entry.state {
                    ImageCacheState::Ready { mime, base64, .. } => {
                        Some((mime.clone(), base64.clone()))
                    }
                    ImageCacheState::Loading | ImageCacheState::Failed => None,
                };
            }

            if let Some(rest) = trimmed.strip_prefix("data:") {
                let Some((meta, b64)) = rest.split_once(',') else {
                    guard.insert_failed(cache_key);
                    return None;
                };
                let Some(mime) = meta.strip_suffix(";base64") else {
                    guard.insert_failed(cache_key);
                    return None;
                };
                if !mime.starts_with("image/") || b64.is_empty() {
                    guard.insert_failed(cache_key);
                    return None;
                }
                let result = (mime.to_string(), b64.to_string());
                guard.insert_ready(cache_key, result.0.clone(), result.1.clone());
                return Some(result);
            }

            let lower = trimmed.to_ascii_lowercase();
            if lower.starts_with("http://") || lower.starts_with("https://") {
                guard.insert_failed(cache_key);
                return None;
            }

            let Some((path, mime)) = resolve_local_image_target(trimmed, cwd) else {
                guard.insert_failed(cache_key);
                return None;
            };

            guard.entries.insert(
                cache_key.clone(),
                CacheEntry {
                    state: ImageCacheState::Loading,
                    last_used: tick,
                },
            );
            drop(guard);

            let inner = Arc::clone(&self.inner);
            let load_task = move || {
                let loaded = read_and_encode_image(&path).map(|b64| (mime.to_string(), b64));
                let notify = {
                    let mut guard = inner
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    match loaded {
                        Some((mime, b64)) => guard.insert_ready(cache_key, mime, b64),
                        None => guard.insert_failed(cache_key),
                    }
                    guard.repaint.clone()
                };
                if let Some(notify) = notify {
                    notify.notify_one();
                }
            };

            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn_blocking(load_task);
            } else {
                std::thread::spawn(load_task);
            }
        }

        None
    }
}

fn resolve_local_image_target(trimmed: &str, cwd: &str) -> Option<(PathBuf, &'static str)> {
    let expanded = if trimmed.starts_with("~/") || trimmed.starts_with("~\\") {
        let tilde_expanded = pi_core::path::expand_tilde(Path::new(trimmed));
        if tilde_expanded == Path::new(trimmed) {
            PathBuf::from(cwd).join(tilde_expanded)
        } else {
            tilde_expanded
        }
    } else {
        let path = PathBuf::from(trimmed);
        if path.is_absolute() {
            path
        } else {
            PathBuf::from(cwd).join(path)
        }
    };
    let mime = match expanded
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()?
    {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "bmp" => "image/bmp",
        _ => return None,
    };
    Some((expanded, mime))
}

fn read_and_encode_image(path: &PathBuf) -> Option<String> {
    let meta = std::fs::metadata(path).ok()?;
    if !meta.is_file() || meta.len() > MAX_SINGLE_IMAGE_FILE_BYTES {
        return None;
    }
    let bytes = std::fs::read(path).ok()?;
    Some(STANDARD.encode(&bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn inline_image_cache_loads_async_without_blocking_and_notifies_repaint() {
        let dir = tempfile::tempdir().unwrap();
        let img_path = dir.path().join("sample.png");
        let payload = b"\x89PNG\r\n\x1a\nfakepngbytes";
        std::fs::write(&img_path, payload).unwrap();

        let cache = InlineImageCache::default();
        let notify = Arc::new(Notify::new());
        cache.set_repaint_notify(Arc::clone(&notify));
        let notified = notify.notified();

        // First call returns immediately (None) without performing UI-thread fs::read.
        let cwd = dir.path().to_string_lossy().into_owned();
        assert_eq!(cache.resolve("sample.png", &cwd), None);

        tokio::time::timeout(std::time::Duration::from_secs(2), notified)
            .await
            .expect("background loader must notify repaint");

        let (mime, b64) = cache
            .resolve("sample.png", &cwd)
            .expect("cached image available after async load");
        assert_eq!(mime, "image/png");
        assert_eq!(STANDARD.decode(b64).unwrap(), payload);
    }

    #[test]
    fn inline_image_cache_enforces_lru_byte_budget() {
        assert_eq!(MAX_INLINE_IMAGE_CACHE_BYTES, 32 * 1024 * 1024);

        // Budget fits two ~60-byte entries, forcing eviction on the third.
        let cache = InlineImageCache::with_max_bytes(140);
        let a = format!("data:image/png;base64,{}", "A".repeat(48));
        let b = format!("data:image/png;base64,{}", "B".repeat(48));
        let c = format!("data:image/png;base64,{}", "C".repeat(48));

        assert!(cache.resolve(&a, "").is_some());
        assert!(cache.resolve(&b, "").is_some());
        assert!(cache.total_bytes() <= 140);

        // Touch `a` so `b` becomes least recently used.
        assert!(cache.resolve(&a, "").is_some());
        assert!(cache.resolve(&c, "").is_some());
        assert!(cache.total_bytes() <= 140);

        let guard = cache.inner.lock().unwrap();
        assert!(guard.entries.contains_key(&a), "MRU entry `a` kept");
        assert!(guard.entries.contains_key(&c), "newest entry `c` kept");
        assert!(!guard.entries.contains_key(&b), "LRU entry `b` evicted");
    }
}
