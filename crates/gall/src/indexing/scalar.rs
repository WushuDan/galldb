use super::{Index, IndexStats, IndexType};
use crate::error::{Error, Result};
use parking_lot::RwLock;
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::RangeBounds;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

/// An index over a single sortable property extracted from `T`.
///
/// Backed by a `BTreeMap` so range queries are efficient.
///
/// ```ignore
/// let idx = ScalarIndex::new("age", |u: &User| u.age);
/// // after tree.add_index(idx):
/// let ids = idx.lookup(&25);
/// let range_ids = idx.range(18..=30);
/// ```
pub struct ScalarIndex<T, P: Ord + Clone + Send + Sync> {
    idx_name: String,
    extractor: Arc<dyn Fn(&T) -> P + Send + Sync>,
    forward: RwLock<BTreeMap<P, BTreeSet<String>>>,
    reverse: RwLock<HashMap<String, P>>,
    unique: bool,
    last_updated_ms: AtomicI64,
}

impl<T, P: Ord + Clone + Send + Sync + 'static> ScalarIndex<T, P> {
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

    /// Return all document IDs whose extracted value equals `value`.
    pub fn lookup(&self, value: &P) -> Vec<String> {
        let fwd = self.forward.read();
        fwd.get(value)
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Return all document IDs whose extracted value falls within `range`.
    pub fn range(&self, range: impl RangeBounds<P>) -> Vec<String> {
        let fwd = self.forward.read();
        fwd.range(range)
            .flat_map(|(_, ids)| ids.iter().cloned())
            .collect()
    }

    /// All distinct indexed values, in sorted order.
    pub fn values(&self) -> Vec<P> {
        let fwd = self.forward.read();
        fwd.keys().cloned().collect()
    }

    /// Returns the minimum indexed value and its associated document IDs.
    pub fn min(&self) -> Option<(P, Vec<String>)> {
        let fwd = self.forward.read();
        fwd.iter()
            .next()
            .map(|(k, ids)| (k.clone(), ids.iter().cloned().collect()))
    }

    /// Returns the maximum indexed value and its associated document IDs.
    pub fn max(&self) -> Option<(P, Vec<String>)> {
        let fwd = self.forward.read();
        fwd.iter()
            .next_back()
            .map(|(k, ids)| (k.clone(), ids.iter().cloned().collect()))
    }
}

/// A wrapper around [`ScalarIndex`] that lowercases string keys transparently.
///
/// Suitable for case-insensitive lookups on `String` properties.
pub struct CaseInsensitiveScalarIndex<T> {
    inner: ScalarIndex<T, String>,
}

impl<T: Send + Sync + 'static> CaseInsensitiveScalarIndex<T> {
    pub fn new(
        name: impl Into<String>,
        extractor: impl Fn(&T) -> String + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner: ScalarIndex::new(name, move |doc: &T| extractor(doc).to_lowercase()),
        }
    }

    pub fn unique(mut self) -> Self {
        self.inner = self.inner.unique();
        self
    }

    pub fn lookup(&self, value: &str) -> Vec<String> {
        self.inner.lookup(&value.to_lowercase())
    }

    pub fn min(&self) -> Option<(String, Vec<String>)> {
        self.inner.min()
    }

    pub fn max(&self) -> Option<(String, Vec<String>)> {
        self.inner.max()
    }
}

impl<T: Send + Sync + 'static> Index<T> for CaseInsensitiveScalarIndex<T> {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn add(&self, id: &str, doc: &T) -> Result<()> {
        self.inner.add(id, doc)
    }

    fn remove(&self, id: &str) {
        self.inner.remove(id);
    }

    fn clear(&self) {
        self.inner.clear();
    }

    fn stats(&self) -> IndexStats {
        self.inner.stats()
    }

    fn lookup_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        let v = value.downcast_ref::<String>()?;
        Some(self.lookup(v))
    }

    fn range_ids(&self, from: &dyn Any, to: &dyn Any) -> Option<Vec<String>> {
        let f = from.downcast_ref::<String>()?.to_lowercase();
        let t = to.downcast_ref::<String>()?.to_lowercase();
        Some(self.inner.range(f..=t))
    }

    fn supports_lookup(&self) -> bool {
        true
    }

    fn supports_range(&self) -> bool {
        true
    }

    fn index_type(&self) -> IndexType {
        IndexType::Scalar
    }

    fn gt_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        let v = value.downcast_ref::<String>()?.to_lowercase();
        self.inner.gt_ids(&v as &dyn Any)
    }

    fn lt_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        let v = value.downcast_ref::<String>()?.to_lowercase();
        self.inner.lt_ids(&v as &dyn Any)
    }

    fn gte_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        let v = value.downcast_ref::<String>()?.to_lowercase();
        self.inner.gte_ids(&v as &dyn Any)
    }

    fn lte_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        let v = value.downcast_ref::<String>()?.to_lowercase();
        self.inner.lte_ids(&v as &dyn Any)
    }
}

impl<T: Send + Sync + 'static, P: Ord + Clone + Send + Sync + 'static> Index<T>
    for ScalarIndex<T, P>
{
    fn name(&self) -> &str {
        &self.idx_name
    }

    fn add(&self, id: &str, doc: &T) -> Result<()> {
        let value = (self.extractor)(doc);

        // Remove any previous mapping for this id.
        self.remove(id);

        // Uniqueness check: if this index is unique, verify no other
        // document already maps to this value.
        if self.unique {
            let fwd = self.forward.read();
            if let Some(existing) = fwd.get(&value) {
                if !existing.is_empty() {
                    return Err(Error::index(format!(
                        "unique index '{}' violation: value already exists for id '{}'",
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
        // Approximate memory: each entry has a String key in reverse map + BTreeSet entry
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
            index_type: Some(IndexType::Scalar),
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
        IndexType::Scalar
    }

    fn gt_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        let v = value.downcast_ref::<P>()?;
        let fwd = self.forward.read();
        Some(
            fwd.range((
                std::ops::Bound::Excluded(v.clone()),
                std::ops::Bound::Unbounded,
            ))
            .flat_map(|(_, ids)| ids.iter().cloned())
            .collect(),
        )
    }

    fn lt_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        let v = value.downcast_ref::<P>()?;
        let fwd = self.forward.read();
        Some(
            fwd.range((
                std::ops::Bound::Unbounded,
                std::ops::Bound::Excluded(v.clone()),
            ))
            .flat_map(|(_, ids)| ids.iter().cloned())
            .collect(),
        )
    }

    fn gte_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        let v = value.downcast_ref::<P>()?;
        let fwd = self.forward.read();
        Some(
            fwd.range((
                std::ops::Bound::Included(v.clone()),
                std::ops::Bound::Unbounded,
            ))
            .flat_map(|(_, ids)| ids.iter().cloned())
            .collect(),
        )
    }

    fn lte_ids(&self, value: &dyn Any) -> Option<Vec<String>> {
        let v = value.downcast_ref::<P>()?;
        let fwd = self.forward.read();
        Some(
            fwd.range((
                std::ops::Bound::Unbounded,
                std::ops::Bound::Included(v.clone()),
            ))
            .flat_map(|(_, ids)| ids.iter().cloned())
            .collect(),
        )
    }
}
