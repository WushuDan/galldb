use super::{Index, IndexStats, IndexType};
use crate::error::{Error, Result};
use parking_lot::RwLock;
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::RangeBounds;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

/// An index over a computed/derived value from `T`.
///
/// Structurally identical to [`ScalarIndex`](super::scalar::ScalarIndex)
/// but reports [`IndexType::Computed`] to distinguish derived indexes
/// from direct-field indexes.
pub struct ComputedIndex<T, P: Ord + Clone + Send + Sync> {
    idx_name: String,
    extractor: Arc<dyn Fn(&T) -> P + Send + Sync>,
    forward: RwLock<BTreeMap<P, BTreeSet<String>>>,
    reverse: RwLock<HashMap<String, P>>,
    unique: bool,
    last_updated_ms: AtomicI64,
}

impl<T, P: Ord + Clone + Send + Sync + 'static> ComputedIndex<T, P> {
    pub fn new(
        name: impl Into<String>,
        extractor: impl Fn(&T) -> P + Send + Sync + 'static,
    ) -> Self {
        Self {
            idx_name: name.into(),
            extractor: Arc::new(extractor),
            forward: RwLock::new(BTreeMap::new()),
            reverse: RwLock::new(HashMap::new()),
            unique: false,
            last_updated_ms: AtomicI64::new(0),
        }
    }

    pub fn unique(mut self) -> Self {
        self.unique = true;
        self
    }

    pub fn is_unique(&self) -> bool {
        self.unique
    }

    /// Return all document IDs whose computed value equals `value`.
    pub fn lookup(&self, value: &P) -> Vec<String> {
        let fwd = self.forward.read();
        fwd.get(value)
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Return all document IDs whose computed value falls within `range`.
    pub fn range(&self, range: impl RangeBounds<P>) -> Vec<String> {
        let fwd = self.forward.read();
        fwd.range(range)
            .flat_map(|(_, ids)| ids.iter().cloned())
            .collect()
    }

    /// All distinct computed values, in sorted order.
    pub fn values(&self) -> Vec<P> {
        let fwd = self.forward.read();
        fwd.keys().cloned().collect()
    }
}

impl<T: Send + Sync + 'static, P: Ord + Clone + Send + Sync + 'static> Index<T>
    for ComputedIndex<T, P>
{
    fn name(&self) -> &str {
        &self.idx_name
    }

    fn add(&self, id: &str, doc: &T) -> Result<()> {
        let value = (self.extractor)(doc);

        // Remove any previous mapping for this id.
        self.remove(id);

        // Uniqueness check.
        if self.unique {
            let fwd = self.forward.read();
            if let Some(existing) = fwd.get(&value) {
                if !existing.is_empty() {
                    return Err(Error::index(format!(
                        "unique computed index '{}' violation: value already exists for id '{}'",
                        self.idx_name,
                        existing.iter().next().unwrap(),
                    )));
                }
            }
        }

        let mut fwd = self.forward.write();
        fwd.entry(value.clone()).or_default().insert(id.to_string());

        let mut rev = self.reverse.write();
        rev.insert(id.to_string(), value);

        self.last_updated_ms
            .store(chrono::Utc::now().timestamp_millis(), Ordering::Relaxed);
        Ok(())
    }

    fn remove(&self, id: &str) {
        let mut rev = self.reverse.write();
        if let Some(old) = rev.remove(id) {
            let mut fwd = self.forward.write();
            if let Some(set) = fwd.get_mut(&old) {
                set.remove(id);
                if set.is_empty() {
                    fwd.remove(&old);
                }
            }
        }
    }

    fn clear(&self) {
        self.forward.write().clear();
        self.reverse.write().clear();
    }

    fn stats(&self) -> IndexStats {
        let fwd = self.forward.read();
        let rev = self.reverse.read();
        let entry_count = rev.len();
        let unique_values = fwd.len();
        let per_entry = std::mem::size_of::<P>() + std::mem::size_of::<String>() + 64;
        let last_ms = self.last_updated_ms.load(Ordering::Relaxed);
        IndexStats {
            name: self.idx_name.clone(),
            entry_count,
            unique_values,
            selectivity: if entry_count > 0 {
                unique_values as f64 / entry_count as f64
            } else {
                0.0
            },
            index_type: Some(IndexType::Computed),
            memory_usage_bytes: Some(entry_count * per_entry),
            last_updated: if last_ms > 0 {
                chrono::DateTime::from_timestamp_millis(last_ms)
            } else {
                None
            },
        }
    }

    fn lookup_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        let v = value.downcast_ref::<P>()?;
        Some(self.lookup(v))
    }

    fn range_ids(&self, from: &dyn Any, to: &dyn Any) -> Option<Vec<String>> {
        let f = from.downcast_ref::<P>()?;
        let t = to.downcast_ref::<P>()?;
        Some(self.range(f.clone()..=t.clone()))
    }

    fn supports_lookup(&self) -> bool {
        true
    }

    fn supports_range(&self) -> bool {
        true
    }

    fn index_type(&self) -> IndexType {
        IndexType::Computed
    }
}
