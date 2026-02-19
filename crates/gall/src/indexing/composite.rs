use super::{Index, IndexStats, IndexType};
use crate::error::{Error, Result};
use parking_lot::RwLock;
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicI64, Ordering};

type Extractors<T> = Vec<Box<dyn Fn(&T) -> String + Send + Sync>>;

/// A multi-component key for composite indexes.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CompositeKey(pub Vec<String>);

/// An index over multiple fields extracted from `T`, combined into a
/// [`CompositeKey`].
///
/// Supports exact lookup, prefix lookup (matching the first N components),
/// and range queries on the last component with a fixed prefix.
pub struct CompositeIndex<T> {
    idx_name: String,
    extractors: Extractors<T>,
    forward: RwLock<BTreeMap<CompositeKey, BTreeSet<String>>>,
    reverse: RwLock<HashMap<String, CompositeKey>>,
    unique: bool,
    last_updated_ms: AtomicI64,
}

impl<T> CompositeIndex<T> {
    /// Create a new composite index with the given extractors.
    ///
    /// Each extractor pulls one component from `T`. The order of extractors
    /// determines the component order in the composite key.
    pub fn new(name: impl Into<String>, extractors: Extractors<T>) -> Self {
        Self {
            idx_name: name.into(),
            extractors,
            forward: RwLock::new(BTreeMap::new()),
            reverse: RwLock::new(HashMap::new()),
            unique: false,
            last_updated_ms: AtomicI64::new(0),
        }
    }

    /// Mark this composite index as unique.
    pub fn unique(mut self) -> Self {
        self.unique = true;
        self
    }

    /// Exact match lookup on a full composite key.
    pub fn lookup(&self, key: &CompositeKey) -> Vec<String> {
        let fwd = self.forward.read();
        fwd.get(key)
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Match all entries where the first N components match the given prefix.
    pub fn prefix_lookup(&self, prefix: &[String]) -> Vec<String> {
        let fwd = self.forward.read();
        let mut results = Vec::new();
        for (key, ids) in fwd.iter() {
            if key.0.len() >= prefix.len() && key.0[..prefix.len()] == *prefix {
                results.extend(ids.iter().cloned());
            }
        }
        results
    }

    /// Filter entries matching a prefix where the last component is in the
    /// range `[from, to]` (inclusive).
    pub fn range_last(&self, prefix: &[String], from: &str, to: &str) -> Vec<String> {
        let fwd = self.forward.read();
        let mut results = Vec::new();
        for (key, ids) in fwd.iter() {
            if key.0.len() > prefix.len() && key.0[..prefix.len()] == *prefix {
                let last = &key.0[prefix.len()];
                if last.as_str() >= from && last.as_str() <= to {
                    results.extend(ids.iter().cloned());
                }
            }
        }
        results
    }

    fn extract_key(&self, doc: &T) -> CompositeKey {
        CompositeKey(self.extractors.iter().map(|e| e(doc)).collect())
    }
}

impl<T: Send + Sync + 'static> Index<T> for CompositeIndex<T> {
    fn name(&self) -> &str {
        &self.idx_name
    }

    fn add(&self, id: &str, doc: &T) -> Result<()> {
        let key = self.extract_key(doc);

        // Remove any previous mapping for this id.
        self.remove(id);

        // Uniqueness check.
        if self.unique {
            let fwd = self.forward.read();
            if let Some(existing) = fwd.get(&key) {
                if !existing.is_empty() {
                    return Err(Error::index(format!(
                        "unique composite index '{}' violation: key already exists for id '{}'",
                        self.idx_name,
                        existing.iter().next().unwrap(),
                    )));
                }
            }
        }

        let mut fwd = self.forward.write();
        fwd.entry(key.clone()).or_default().insert(id.to_string());

        let mut rev = self.reverse.write();
        rev.insert(id.to_string(), key);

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
        let per_entry = std::mem::size_of::<CompositeKey>() + std::mem::size_of::<String>() + 64;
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
            index_type: Some(IndexType::Composite),
            memory_usage_bytes: Some(entry_count * per_entry),
            last_updated: if last_ms > 0 {
                chrono::DateTime::from_timestamp_millis(last_ms)
            } else {
                None
            },
        }
    }

    fn lookup_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        let key = value.downcast_ref::<CompositeKey>()?;
        Some(self.lookup(key))
    }

    fn range_ids(&self, from: &dyn Any, to: &dyn Any) -> Option<Vec<String>> {
        let f = from.downcast_ref::<CompositeKey>()?;
        let t = to.downcast_ref::<CompositeKey>()?;
        let fwd = self.forward.read();
        let mut results = Vec::new();
        for (key, ids) in fwd.range(f.clone()..=t.clone()) {
            let _ = key;
            results.extend(ids.iter().cloned());
        }
        Some(results)
    }

    fn supports_lookup(&self) -> bool {
        true
    }

    fn supports_range(&self) -> bool {
        true
    }

    fn index_type(&self) -> IndexType {
        IndexType::Composite
    }
}
