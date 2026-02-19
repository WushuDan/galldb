use crate::error::Result;
use crate::metrics::BranchStats;
use crate::sync::branch::{Branch, BranchCapabilities};
use crate::sync::leaf::Leaf;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

/// A snapshot of the metrics tracked by a [`MetricsBranch`].
#[derive(Debug, Clone, Default)]
pub struct MetricsBranchSnapshot {
    pub push_count: u64,
    pub delete_count: u64,
    pub total_hops: u64,
}

/// A branch that tracks metrics about sync operations without propagating.
pub struct MetricsBranch {
    push_count: AtomicU64,
    delete_count: AtomicU64,
    total_hops: AtomicU64,
    hop_histogram: RwLock<HashMap<u32, u64>>,
}

impl MetricsBranch {
    /// Create a new metrics branch with all counters at zero.
    pub fn new() -> Self {
        Self {
            push_count: AtomicU64::new(0),
            delete_count: AtomicU64::new(0),
            total_hops: AtomicU64::new(0),
            hop_histogram: RwLock::new(HashMap::new()),
        }
    }

    /// Take a snapshot of current metrics.
    pub fn snapshot(&self) -> MetricsBranchSnapshot {
        MetricsBranchSnapshot {
            push_count: self.push_count.load(Ordering::Relaxed),
            delete_count: self.delete_count.load(Ordering::Relaxed),
            total_hops: self.total_hops.load(Ordering::Relaxed),
        }
    }

    /// Return the hop distribution as a sorted vec of (hop_count, frequency).
    pub fn hop_distribution(&self) -> Vec<(u32, u64)> {
        let map = self.hop_histogram.read();
        let mut entries: Vec<(u32, u64)> = map.iter().map(|(&k, &v)| (k, v)).collect();
        entries.sort_by_key(|&(k, _)| k);
        entries
    }
}

impl Default for MetricsBranch {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Send + Sync + 'static> Branch<T> for MetricsBranch {
    fn try_push(&self, leaf: &Leaf<T>) -> Result<()> {
        self.push_count.fetch_add(1, Ordering::Relaxed);
        self.total_hops
            .fetch_add(leaf.hop_count as u64, Ordering::Relaxed);
        {
            let mut hist = self.hop_histogram.write();
            *hist.entry(leaf.hop_count).or_insert(0) += 1;
        }
        Ok(())
    }

    fn try_delete(&self, _id: &str) -> Result<()> {
        self.delete_count.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn shake(&self) -> Result<Vec<Leaf<T>>> {
        Ok(Vec::new())
    }

    fn stats(&self) -> BranchStats {
        BranchStats {
            pushed: self.push_count.load(Ordering::Relaxed),
            ..Default::default()
        }
    }

    fn capabilities(&self) -> BranchCapabilities {
        BranchCapabilities {
            supports_delta_sync: false,
            supports_batch_flush: false,
            is_durable: false,
            branch_type: "Metrics",
        }
    }
}
