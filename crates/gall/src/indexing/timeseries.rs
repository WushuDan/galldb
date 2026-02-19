use super::{Index, IndexStats, IndexType};
use crate::error::Result;
use parking_lot::RwLock;
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

/// A time-series index that buckets documents by timestamp.
///
/// Documents are assigned to buckets based on `timestamp / bucket_secs`.
/// Supports efficient time-range queries and bucket-level statistics.
pub struct TimeSeriesIndex<T> {
    idx_name: String,
    extractor: Arc<dyn Fn(&T) -> i64 + Send + Sync>,
    bucket_secs: i64,
    /// bucket_key -> set of doc IDs
    buckets: RwLock<BTreeMap<i64, BTreeSet<String>>>,
    /// doc ID -> bucket_key
    reverse: RwLock<HashMap<String, i64>>,
    last_updated_ms: AtomicI64,
}

impl<T> TimeSeriesIndex<T> {
    /// Create a new time-series index.
    ///
    /// `bucket_secs` determines the granularity of each bucket (e.g. 3600
    /// for hourly buckets).
    pub fn new(
        name: impl Into<String>,
        bucket_secs: i64,
        extractor: impl Fn(&T) -> i64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            idx_name: name.into(),
            extractor: Arc::new(extractor),
            bucket_secs,
            buckets: RwLock::new(BTreeMap::new()),
            reverse: RwLock::new(HashMap::new()),
            last_updated_ms: AtomicI64::new(0),
        }
    }

    /// Return all doc IDs in buckets overlapping `[from, to]`.
    ///
    /// Bucket key = `timestamp / bucket_secs`. The range is inclusive on
    /// both bucket boundaries.
    pub fn time_range(&self, from: i64, to: i64) -> Vec<String> {
        let from_bucket = from / self.bucket_secs;
        let to_bucket = to / self.bucket_secs;
        let bkts = self.buckets.read();
        let mut results = Vec::new();
        for (_bucket_key, ids) in bkts.range(from_bucket..=to_bucket) {
            results.extend(ids.iter().cloned());
        }
        results
    }

    /// Return `(bucket_key, count)` pairs sorted by bucket_key.
    pub fn bucket_stats(&self) -> Vec<(i64, usize)> {
        let bkts = self.buckets.read();
        bkts.iter().map(|(k, v)| (*k, v.len())).collect()
    }

    /// Return doc IDs from the N most recent buckets.
    pub fn latest(&self, n: usize) -> Vec<String> {
        let bkts = self.buckets.read();
        let mut results = Vec::new();
        for (_bucket_key, ids) in bkts.iter().rev().take(n) {
            results.extend(ids.iter().cloned());
        }
        results
    }
}

impl<T: Send + Sync + 'static> Index<T> for TimeSeriesIndex<T> {
    fn name(&self) -> &str {
        &self.idx_name
    }

    fn add(&self, id: &str, doc: &T) -> Result<()> {
        let timestamp = (self.extractor)(doc);
        let bucket_key = timestamp / self.bucket_secs;

        // Remove any previous mapping for this id.
        self.remove(id);

        let mut bkts = self.buckets.write();
        bkts.entry(bucket_key).or_default().insert(id.to_string());

        let mut rev = self.reverse.write();
        rev.insert(id.to_string(), bucket_key);

        self.last_updated_ms
            .store(chrono::Utc::now().timestamp_millis(), Ordering::Relaxed);
        Ok(())
    }

    fn remove(&self, id: &str) {
        let mut rev = self.reverse.write();
        if let Some(old_bucket) = rev.remove(id) {
            let mut bkts = self.buckets.write();
            if let Some(set) = bkts.get_mut(&old_bucket) {
                set.remove(id);
                if set.is_empty() {
                    bkts.remove(&old_bucket);
                }
            }
        }
    }

    fn clear(&self) {
        self.buckets.write().clear();
        self.reverse.write().clear();
    }

    fn stats(&self) -> IndexStats {
        let bkts = self.buckets.read();
        let rev = self.reverse.read();
        let entry_count = rev.len();
        let unique_values = bkts.len();
        // Approximate: each entry has i64 bucket key + String id + overhead
        let per_entry = std::mem::size_of::<i64>() + std::mem::size_of::<String>() + 64;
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
            index_type: Some(IndexType::TimeSeries),
            memory_usage_bytes: Some(entry_count * per_entry),
            last_updated: if last_ms > 0 {
                chrono::DateTime::from_timestamp_millis(last_ms)
            } else {
                None
            },
        }
    }

    fn supports_range(&self) -> bool {
        true
    }

    fn range_ids(&self, from: &dyn Any, to: &dyn Any) -> Option<Vec<String>> {
        let f = from.downcast_ref::<i64>()?;
        let t = to.downcast_ref::<i64>()?;
        Some(self.time_range(*f, *t))
    }

    fn index_type(&self) -> IndexType {
        IndexType::TimeSeries
    }
}
