use super::{Index, IndexStats, IndexType};
use crate::error::Result;
use parking_lot::RwLock;
use std::collections::BTreeSet;

/// Implicit index that simply tracks all document IDs.
///
/// Useful for ordered iteration over all IDs without hitting the trunk.
pub struct IdentityIndex {
    idx_name: String,
    ids: RwLock<BTreeSet<String>>,
}

impl IdentityIndex {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            idx_name: name.into(),
            ids: RwLock::new(BTreeSet::new()),
        }
    }

    /// All tracked IDs in sorted order.
    pub fn all_ids(&self) -> Vec<String> {
        self.ids.read().iter().cloned().collect()
    }

    pub fn contains(&self, id: &str) -> bool {
        self.ids.read().contains(id)
    }

    pub fn count(&self) -> usize {
        self.ids.read().len()
    }
}

impl<T: Send + Sync + 'static> Index<T> for IdentityIndex {
    fn name(&self) -> &str {
        &self.idx_name
    }

    fn add(&self, id: &str, _doc: &T) -> Result<()> {
        self.ids.write().insert(id.to_string());
        Ok(())
    }

    fn remove(&self, id: &str) {
        self.ids.write().remove(id);
    }

    fn clear(&self) {
        self.ids.write().clear();
    }

    fn stats(&self) -> IndexStats {
        let ids = self.ids.read();
        let count = ids.len();
        let per_entry = std::mem::size_of::<String>() + 32;
        IndexStats {
            name: self.idx_name.clone(),
            entry_count: count,
            unique_values: count,
            selectivity: if count > 0 { 1.0 } else { 0.0 },
            index_type: Some(IndexType::Identity),
            memory_usage_bytes: Some(count * per_entry),
            last_updated: None,
        }
    }

    fn index_type(&self) -> IndexType {
        IndexType::Identity
    }
}
