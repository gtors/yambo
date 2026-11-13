//! In-memory TTL cache for datasource operation results.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::Value;

#[derive(Debug)]
struct Entry {
    expires_at: Instant,
    value: Value,
}

/// Soft cap on live entries. `put` prunes expired entries when the cap is
/// reached and, if that is not enough, drops the entries closest to expiry —
/// a cache keyed by per-user inputs must not grow without bound.
const MAX_ENTRIES: usize = 10_000;
/// Size the cache is trimmed back to when it overflows.
const PRUNE_TARGET: usize = 7_500;

/// Thread-safe TTL cache. Expired entries are dropped on read.
#[derive(Debug, Default)]
pub struct TtlCache {
    map: Mutex<HashMap<String, Entry>>,
}

/// Drop expired entries; when the map is still at `MAX_ENTRIES`, evict the
/// entries closest to expiry until `PRUNE_TARGET` is left.
fn prune(map: &mut HashMap<String, Entry>) {
    let now = Instant::now();
    map.retain(|_, e| e.expires_at > now);
    if map.len() < MAX_ENTRIES {
        return;
    }
    let mut by_expiry: Vec<(String, Instant)> =
        map.iter().map(|(k, e)| (k.clone(), e.expires_at)).collect();
    by_expiry.sort_by_key(|(_, at)| *at);
    let excess = map.len() - PRUNE_TARGET;
    for (key, _) in by_expiry.into_iter().take(excess) {
        map.remove(&key);
    }
}

impl TtlCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &str) -> Option<Value> {
        let mut map = self.map.lock().expect("cache lock poisoned");
        match map.get(key) {
            Some(e) if e.expires_at > Instant::now() => Some(e.value.clone()),
            Some(_) => {
                map.remove(key);
                None
            }
            None => None,
        }
    }

    pub fn put(&self, key: String, value: Value, ttl: Duration) {
        let entry = Entry { expires_at: Instant::now() + ttl, value };
        let mut map = self.map.lock().expect("cache lock poisoned");
        if map.len() >= MAX_ENTRIES {
            prune(&mut map);
        }
        map.insert(key, entry);
    }

    /// Live entry count (diagnostics and tests).
    pub fn len(&self) -> usize {
        self.map.lock().expect("cache lock poisoned").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Build a stable cache key from the parts the engine knows.
pub fn cache_key(datasource: &str, operation: &str, input_json: &str) -> String {
    format!("{datasource}\u{1f}{operation}\u{1f}{input_json}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn get_put_roundtrip() {
        let cache = TtlCache::new();
        cache.put("k".into(), serde_json::json!({"a": 1}), Duration::from_secs(10));
        assert_eq!(cache.get("k"), Some(serde_json::json!({"a": 1})));
        assert_eq!(cache.get("missing"), None);
    }

    #[test]
    fn entries_expire() {
        let cache = TtlCache::new();
        cache.put("k".into(), serde_json::json!(1), Duration::from_millis(20));
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(cache.get("k"), None);
    }

    #[test]
    fn the_cache_stays_bounded() {
        let cache = TtlCache::new();
        let ttl = Duration::from_secs(600);
        for i in 0..MAX_ENTRIES {
            cache.put(format!("k{i}"), serde_json::json!(i), ttl);
        }
        assert_eq!(cache.len(), MAX_ENTRIES);
        // One more entry prunes back to the target plus the new entry.
        cache.put("extra".into(), serde_json::json!(0), ttl);
        assert_eq!(cache.len(), PRUNE_TARGET + 1);
        // The entries closest to expiry went first; the new one is live.
        assert_eq!(cache.get("k0"), None);
        assert!(cache.get("extra").is_some());
        assert!(cache.get(&format!("k{}", MAX_ENTRIES - 1)).is_some());
    }

    #[test]
    fn expired_entries_are_dropped_before_live_ones() {
        let cache = TtlCache::new();
        for i in 0..MAX_ENTRIES {
            let ttl = if i < 100 {
                Duration::from_millis(1)
            } else {
                Duration::from_secs(600)
            };
            cache.put(format!("k{i}"), serde_json::json!(i), ttl);
        }
        std::thread::sleep(Duration::from_millis(20));
        cache.put("extra".into(), serde_json::json!(0), Duration::from_secs(600));
        // Only the expired entries were dropped — no live eviction needed.
        assert_eq!(cache.len(), MAX_ENTRIES - 100 + 1);
    }

    #[test]
    fn key_is_composite() {
        let k = cache_key("ds", "query", "{\"a\":1}");
        assert!(k.contains("ds"));
        assert!(k.contains("query"));
        assert!(k.contains("{\"a\":1}"));
    }
}
