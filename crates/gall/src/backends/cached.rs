use crate::error::Result;
use crate::trunk::{Trunk, TrunkCapabilities};
use dashmap::DashMap;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Configuration for [`CachedTrunk`].
#[derive(Debug, Clone, Default)]
pub struct CachedTrunkConfig {
    /// Maximum number of entries in the cache. `None` = unbounded.
    pub max_capacity: Option<usize>,
    /// Per-entry TTL. Entries older than this are lazily evicted on access.
    pub ttl: Option<Duration>,
    /// Whether to warm the cache from the backing trunk on construction.
    pub warm_on_init: bool,
}

struct CacheEntry {
    bytes: Vec<u8>,
    inserted_at: Instant,
}

/// Write-through caching wrapper around any [`Trunk`].
///
/// Reads are served from an in-memory `DashMap` whenever possible.
/// Writes go to both the cache and the backing trunk.
pub struct CachedTrunk {
    backing: Box<dyn Trunk>,
    cache: DashMap<String, CacheEntry>,
    config: CachedTrunkConfig,
    access_order: parking_lot::Mutex<VecDeque<String>>,
}

impl CachedTrunk {
    pub fn new(backing: impl Trunk + 'static) -> Self {
        Self {
            backing: Box::new(backing),
            cache: DashMap::new(),
            config: CachedTrunkConfig::default(),
            access_order: parking_lot::Mutex::new(VecDeque::new()),
        }
    }

    /// Create a cached trunk with explicit configuration.
    pub fn with_config(backing: impl Trunk + 'static, config: CachedTrunkConfig) -> Result<Self> {
        let warm = config.warm_on_init;
        let trunk = Self {
            backing: Box::new(backing),
            cache: DashMap::new(),
            config,
            access_order: parking_lot::Mutex::new(VecDeque::new()),
        };
        if warm {
            trunk.warm()?;
        }
        Ok(trunk)
    }

    /// Pre-load all entries from the backing trunk into the cache.
    pub fn warm(&self) -> Result<usize> {
        let entries = self.backing.crack_all_bytes()?;
        let count = entries.len();
        for (id, bytes) in entries {
            self.insert_entry(&id, bytes);
        }
        Ok(count)
    }

    pub fn cache_size(&self) -> usize {
        self.cache.len()
    }

    pub fn invalidate(&self, id: &str) {
        self.cache.remove(id);
    }

    pub fn invalidate_all(&self) {
        self.cache.clear();
        self.access_order.lock().clear();
    }

    fn insert_entry(&self, id: &str, bytes: Vec<u8>) {
        self.cache.insert(
            id.to_string(),
            CacheEntry {
                bytes,
                inserted_at: Instant::now(),
            },
        );
        // Track access order for LRU
        let mut order = self.access_order.lock();
        order.retain(|x| x != id);
        order.push_back(id.to_string());

        // Enforce max capacity
        if let Some(max) = self.config.max_capacity {
            while order.len() > max {
                if let Some(evicted) = order.pop_front() {
                    self.cache.remove(&evicted);
                }
            }
        }
    }

    fn is_expired(&self, entry: &CacheEntry) -> bool {
        if let Some(ttl) = self.config.ttl {
            entry.inserted_at.elapsed() > ttl
        } else {
            false
        }
    }
}

impl Trunk for CachedTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        self.backing.stash_bytes(id, bytes)?;
        self.insert_entry(id, bytes.to_vec());
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        if let Some(entry) = self.cache.get(id) {
            if !self.is_expired(entry.value()) {
                return Ok(Some(entry.value().bytes.clone()));
            }
            drop(entry);
            // Expired — remove and fetch from backing
            self.cache.remove(id);
        }
        let result = self.backing.crack_bytes(id)?;
        if let Some(ref bytes) = result {
            self.insert_entry(id, bytes.clone());
        }
        Ok(result)
    }

    fn toss(&self, id: &str) -> Result<()> {
        self.backing.toss(id)?;
        self.cache.remove(id);
        let mut order = self.access_order.lock();
        order.retain(|x| x != id);
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        self.backing.list_ids()
    }

    fn crack_history_bytes(&self, id: &str) -> Result<Vec<Vec<u8>>> {
        self.backing.crack_history_bytes(id)
    }

    fn capabilities(&self) -> TrunkCapabilities {
        let mut caps = self.backing.capabilities();
        caps.trunk_type = "cached";
        caps
    }
}
