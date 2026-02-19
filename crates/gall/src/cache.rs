use parking_lot::Mutex;

/// Default LRU cache size for durable-local profile.
pub const DEFAULT_LRU_CACHE_SIZE: usize = 10_000;

/// Statistics about the Tree's in-memory cache.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct CacheStats {
    pub cached_item_count: usize,
    pub active_item_count: usize,
    pub expired_item_count: usize,
}

/// Statistics about the LRU cache strategy.
#[derive(Debug, Clone, serde::Serialize)]
pub struct LruCacheStats {
    pub tracked_items: usize,
    pub max_size: usize,
    pub utilization_pct: f64,
}

/// Pluggable cache eviction strategy.
///
/// Called by `Tree` on every stash/crack/toss so the strategy can track
/// access patterns and recommend eviction candidates when the cache grows
/// beyond its configured capacity.
pub trait CacheStrategy: Send + Sync {
    fn on_stash(&self, id: &str);
    fn on_crack(&self, id: &str);
    fn on_toss(&self, id: &str);
    fn eviction_candidates(&self, count: usize) -> Vec<String>;
    fn name(&self) -> &str;

    /// Optional LRU-specific statistics.
    fn lru_cache_stats(&self) -> Option<LruCacheStats> {
        None
    }
}

/// Grow the cache without bound; never evict.
pub struct NoEviction;

impl CacheStrategy for NoEviction {
    fn on_stash(&self, _id: &str) {}
    fn on_crack(&self, _id: &str) {}
    fn on_toss(&self, _id: &str) {}
    fn eviction_candidates(&self, _count: usize) -> Vec<String> {
        Vec::new()
    }
    fn name(&self) -> &str {
        "no_eviction"
    }
}

/// Least-recently-used eviction strategy backed by the `lru` crate.
///
/// All operations (`touch`, `on_toss`, `eviction_candidates`) are O(1)
/// amortized thanks to the underlying linked-hash-map.
pub struct LruStrategy {
    max_size: usize,
    inner: Mutex<lru::LruCache<String, ()>>,
}

impl LruStrategy {
    pub fn new(max_size: usize) -> Self {
        assert!(max_size > 0, "LRU max_size must be > 0");
        // The lru crate's capacity governs auto-eviction inside the LruCache
        // itself, but we manage eviction externally via eviction_candidates().
        // Use unbounded so it doesn't silently drop entries.
        Self {
            max_size,
            inner: Mutex::new(lru::LruCache::unbounded()),
        }
    }

    pub fn max_size(&self) -> usize {
        self.max_size
    }

    fn touch(&self, id: &str) {
        let mut cache = self.inner.lock();
        if cache.get(id).is_none() {
            cache.put(id.to_string(), ());
        }
    }
}

impl CacheStrategy for LruStrategy {
    fn on_stash(&self, id: &str) {
        self.touch(id);
    }

    fn on_crack(&self, id: &str) {
        self.touch(id);
    }

    fn on_toss(&self, id: &str) {
        self.inner.lock().pop(id);
    }

    fn eviction_candidates(&self, _count: usize) -> Vec<String> {
        let cache = self.inner.lock();
        if cache.len() <= self.max_size {
            return Vec::new();
        }
        // Evict enough to drop 20 % below max_size.
        let buffer = (self.max_size as f64 * 0.2).ceil() as usize;
        let evict_count = (cache.len() - self.max_size) + buffer;
        // LRU iteration goes from most-recently-used to least-recently-used,
        // so we collect from the back (LRU end) via rev().
        cache
            .iter()
            .rev()
            .take(evict_count)
            .map(|(k, _)| k.clone())
            .collect()
    }

    fn name(&self) -> &str {
        "lru"
    }

    fn lru_cache_stats(&self) -> Option<LruCacheStats> {
        let cache = self.inner.lock();
        let tracked = cache.len();
        let utilization_pct = if self.max_size > 0 {
            (tracked as f64 / self.max_size as f64) * 100.0
        } else {
            0.0
        };
        Some(LruCacheStats {
            tracked_items: tracked,
            max_size: self.max_size,
            utilization_pct,
        })
    }
}
