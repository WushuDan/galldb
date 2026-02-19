use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};

/// Identity of a leaf for deduplication purposes.
///
/// Uses `leaf_type` as a `u8` discriminant because `LeafType` does not
/// derive `Hash`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LeafId {
    pub origin_tree_id: String,
    pub doc_id: String,
    pub version: u32,
    pub leaf_type: u8,
}

struct LeafDedupInner {
    set: HashMap<LeafId, ()>,
    order: VecDeque<LeafId>,
}

/// FIFO-evicting dedup cache for sync leaves.
///
/// Tracks which leaves have already been processed to prevent duplicate
/// application in mesh topologies.
pub struct LeafDedupCache {
    max_entries: usize,
    inner: Mutex<LeafDedupInner>,
}

impl std::fmt::Debug for LeafDedupCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeafDedupCache")
            .field("max_entries", &self.max_entries)
            .field("len", &self.inner.lock().set.len())
            .finish()
    }
}

impl LeafDedupCache {
    /// Create a new dedup cache with the given maximum capacity.
    pub fn new(max_entries: usize) -> Self {
        Self {
            max_entries,
            inner: Mutex::new(LeafDedupInner {
                set: HashMap::new(),
                order: VecDeque::new(),
            }),
        }
    }

    /// Check whether this leaf has been seen before. If not, insert it.
    ///
    /// Returns `true` if the leaf is a **duplicate** (already seen).
    /// Returns `false` if the leaf is new (first time seen).
    pub fn check_and_insert(&self, id: LeafId) -> bool {
        let mut inner = self.inner.lock();

        if inner.set.contains_key(&id) {
            return true; // duplicate
        }

        // Evict oldest if at capacity.
        if inner.set.len() >= self.max_entries {
            if let Some(oldest) = inner.order.pop_front() {
                inner.set.remove(&oldest);
            }
        }

        inner.order.push_back(id.clone());
        inner.set.insert(id, ());
        false // new entry
    }

    /// Number of entries currently in the cache.
    pub fn len(&self) -> usize {
        self.inner.lock().set.len()
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.inner.lock().set.is_empty()
    }

    /// Clear all entries.
    pub fn clear(&self) {
        let mut inner = self.inner.lock();
        inner.set.clear();
        inner.order.clear();
    }
}
