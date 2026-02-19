use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use serde_json::Value;

/// Tracks per-stage timing for a single tree operation.
#[derive(Debug, Clone, Default)]
pub struct OperationTiming {
    pub serialize_us: u64,
    pub deserialize_us: u64,
    pub bytes_pipeline_us: u64,
    pub trunk_us: u64,
    pub index_update_us: u64,
    pub total_us: u64,
}

/// Aggregated statistics for a `Grove` (across all trees).
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct GroveStats {
    pub tree_count: usize,
    pub total_stashed: u64,
    pub total_tossed: u64,
    pub total_cache_hits: u64,
    pub total_cache_misses: u64,
}

/// Statistics for a `Branch` (sync endpoint).
#[derive(Debug, Clone, Default)]
pub struct BranchStats {
    pub pushed: u64,
    pub pulled: u64,
    pub batch_pushes: u64,
    pub batch_deletes: u64,
    pub conflicts: u64,
    pub errors: u64,
}

/// Atomic version of `BranchStats` for lock-free updates.
#[derive(Debug, Default)]
pub struct BranchStatsAtomic {
    pushed: AtomicU64,
    pulled: AtomicU64,
    batch_pushes: AtomicU64,
    batch_deletes: AtomicU64,
    conflicts: AtomicU64,
    errors: AtomicU64,
}

impl BranchStatsAtomic {
    pub fn inc_pushed(&self) {
        self.pushed.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_pulled(&self) {
        self.pulled.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_pushed_by(&self, n: u64) {
        self.pushed.fetch_add(n, Ordering::Relaxed);
    }
    pub fn inc_batch_push(&self) {
        self.batch_pushes.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_batch_delete(&self) {
        self.batch_deletes.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_conflict(&self) {
        self.conflicts.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_error(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> BranchStats {
        BranchStats {
            pushed: self.pushed.load(Ordering::Relaxed),
            pulled: self.pulled.load(Ordering::Relaxed),
            batch_pushes: self.batch_pushes.load(Ordering::Relaxed),
            batch_deletes: self.batch_deletes.load(Ordering::Relaxed),
            conflicts: self.conflicts.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
        }
    }
}

/// A simple RAII timer that records elapsed microseconds into `dest`.
pub struct StageTimer {
    start: Instant,
}

impl StageTimer {
    pub fn start() -> Self {
        Self {
            start: Instant::now(),
        }
    }

    pub fn elapsed_us(&self) -> u64 {
        self.start.elapsed().as_micros() as u64
    }
}

// ── Latency histogram ──────────────────────────────────────────

/// Fixed-bucket histogram for latency tracking.
///
/// Buckets represent upper bounds in microseconds. Observations are
/// placed into the first bucket whose bound is ≥ the value.
#[derive(Debug)]
pub struct LatencyHistogram {
    /// Bucket upper bounds in microseconds.
    bounds: Vec<u64>,
    /// Counts per bucket (one more than bounds for the +Inf bucket).
    buckets: Vec<AtomicU64>,
    count: AtomicU64,
    sum: AtomicU64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHistogram {
    /// Create a histogram with default bucket boundaries.
    pub fn new() -> Self {
        let bounds = vec![
            10, 50, 100, 500, 1_000, 5_000, 10_000, 50_000, 100_000, 500_000, 1_000_000,
        ];
        let bucket_count = bounds.len() + 1; // +Inf bucket
        let mut buckets = Vec::with_capacity(bucket_count);
        for _ in 0..bucket_count {
            buckets.push(AtomicU64::new(0));
        }
        Self {
            bounds,
            buckets,
            count: AtomicU64::new(0),
            sum: AtomicU64::new(0),
        }
    }

    /// Record a latency observation in microseconds.
    pub fn observe(&self, value_us: u64) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum.fetch_add(value_us, Ordering::Relaxed);
        let idx = self
            .bounds
            .iter()
            .position(|&b| value_us <= b)
            .unwrap_or(self.bounds.len());
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
    }

    /// Compute an approximate percentile (0.0–1.0) using linear interpolation.
    pub fn percentile(&self, p: f64) -> u64 {
        let total = self.count.load(Ordering::Relaxed);
        if total == 0 {
            return 0;
        }

        let target = (p * total as f64).ceil() as u64;
        let mut cumulative = 0u64;

        for (i, bucket) in self.buckets.iter().enumerate() {
            cumulative += bucket.load(Ordering::Relaxed);
            if cumulative >= target {
                // Return the upper bound of this bucket
                if i < self.bounds.len() {
                    return self.bounds[i];
                }
                // +Inf bucket — return the sum / count as approximation
                return self.sum.load(Ordering::Relaxed) / total;
            }
        }

        self.sum.load(Ordering::Relaxed) / total
    }

    /// Total number of observations.
    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    /// Sum of all observations in microseconds.
    pub fn sum(&self) -> u64 {
        self.sum.load(Ordering::Relaxed)
    }

    /// Snapshot of all bucket counts (same length as bounds + 1).
    pub fn bucket_counts(&self) -> Vec<u64> {
        self.buckets
            .iter()
            .map(|b| b.load(Ordering::Relaxed))
            .collect()
    }

    /// The bucket boundaries in microseconds.
    pub fn bounds(&self) -> &[u64] {
        &self.bounds
    }
}

// ── MetricsCollector ────────────────────────────────────────────

/// Per-tree metrics tracked by `MetricsCollector`.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct TreeMetricsExport {
    pub tree_id: String,
    pub stash_count: u64,
    pub crack_count: u64,
    pub toss_count: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub dedup_hits: u64,
    pub total_latency_us: u64,
    pub stash_p50_us: u64,
    pub stash_p95_us: u64,
    pub stash_p99_us: u64,
    pub crack_p50_us: u64,
    pub crack_p95_us: u64,
    pub crack_p99_us: u64,
    pub toss_p50_us: u64,
    pub toss_p95_us: u64,
    pub toss_p99_us: u64,
}

/// Snapshot of all collected metrics.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct MetricsSnapshot {
    pub trees: Vec<TreeMetricsExport>,
    pub total_stash: u64,
    pub total_crack: u64,
    pub total_toss: u64,
}

/// Internal atomic counters for a single tree.
#[derive(Debug)]
struct TreeMetricsInner {
    tree_id: String,
    stash_count: AtomicU64,
    crack_count: AtomicU64,
    toss_count: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    dedup_hits: AtomicU64,
    total_latency_us: AtomicU64,
    stash_latency: LatencyHistogram,
    crack_latency: LatencyHistogram,
    toss_latency: LatencyHistogram,
}

impl TreeMetricsInner {
    fn new(tree_id: &str) -> Self {
        Self {
            tree_id: tree_id.to_string(),
            stash_count: AtomicU64::new(0),
            crack_count: AtomicU64::new(0),
            toss_count: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
            dedup_hits: AtomicU64::new(0),
            total_latency_us: AtomicU64::new(0),
            stash_latency: LatencyHistogram::new(),
            crack_latency: LatencyHistogram::new(),
            toss_latency: LatencyHistogram::new(),
        }
    }

    fn export(&self) -> TreeMetricsExport {
        TreeMetricsExport {
            tree_id: self.tree_id.clone(),
            stash_count: self.stash_count.load(Ordering::Relaxed),
            crack_count: self.crack_count.load(Ordering::Relaxed),
            toss_count: self.toss_count.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            dedup_hits: self.dedup_hits.load(Ordering::Relaxed),
            total_latency_us: self.total_latency_us.load(Ordering::Relaxed),
            stash_p50_us: self.stash_latency.percentile(0.5),
            stash_p95_us: self.stash_latency.percentile(0.95),
            stash_p99_us: self.stash_latency.percentile(0.99),
            crack_p50_us: self.crack_latency.percentile(0.5),
            crack_p95_us: self.crack_latency.percentile(0.95),
            crack_p99_us: self.crack_latency.percentile(0.99),
            toss_p50_us: self.toss_latency.percentile(0.5),
            toss_p95_us: self.toss_latency.percentile(0.95),
            toss_p99_us: self.toss_latency.percentile(0.99),
        }
    }
}

/// Centralized metrics collector that trees report into.
///
/// Thread-safe via `parking_lot::RwLock` + `AtomicU64`.
/// Wrap in `Arc` to share across trees.
pub struct MetricsCollector {
    trees: parking_lot::RwLock<HashMap<String, TreeMetricsInner>>,
}

impl std::fmt::Debug for MetricsCollector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetricsCollector")
            .field("tree_count", &self.trees.read().len())
            .finish()
    }
}

impl MetricsCollector {
    /// Create a new empty collector.
    pub fn new() -> Self {
        Self {
            trees: parking_lot::RwLock::new(HashMap::new()),
        }
    }

    /// Register a tree so its metrics are tracked. No-op if already registered.
    pub fn register_tree(&self, tree_id: &str) {
        let mut map = self.trees.write();
        if !map.contains_key(tree_id) {
            map.insert(tree_id.to_string(), TreeMetricsInner::new(tree_id));
        }
    }

    /// Record a stash operation for the given tree.
    pub fn record_stash(&self, tree_id: &str, latency_us: u64) {
        let map = self.trees.read();
        if let Some(inner) = map.get(tree_id) {
            inner.stash_count.fetch_add(1, Ordering::Relaxed);
            inner
                .total_latency_us
                .fetch_add(latency_us, Ordering::Relaxed);
            inner.stash_latency.observe(latency_us);
        }
    }

    /// Record a crack operation for the given tree.
    pub fn record_crack(&self, tree_id: &str, latency_us: u64) {
        let map = self.trees.read();
        if let Some(inner) = map.get(tree_id) {
            inner.crack_count.fetch_add(1, Ordering::Relaxed);
            inner
                .total_latency_us
                .fetch_add(latency_us, Ordering::Relaxed);
            inner.crack_latency.observe(latency_us);
        }
    }

    /// Record a toss operation for the given tree.
    pub fn record_toss(&self, tree_id: &str, latency_us: u64) {
        let map = self.trees.read();
        if let Some(inner) = map.get(tree_id) {
            inner.toss_count.fetch_add(1, Ordering::Relaxed);
            inner
                .total_latency_us
                .fetch_add(latency_us, Ordering::Relaxed);
            inner.toss_latency.observe(latency_us);
        }
    }

    /// Record a cache hit for the given tree.
    pub fn record_cache_hit(&self, tree_id: &str) {
        let map = self.trees.read();
        if let Some(inner) = map.get(tree_id) {
            inner.cache_hits.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Record a leaf dedup hit for the given tree.
    pub fn record_dedup_hit(&self, tree_id: &str) {
        let map = self.trees.read();
        if let Some(inner) = map.get(tree_id) {
            inner.dedup_hits.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Record a cache miss for the given tree.
    pub fn record_cache_miss(&self, tree_id: &str) {
        let map = self.trees.read();
        if let Some(inner) = map.get(tree_id) {
            inner.cache_misses.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Take a snapshot of all collected metrics.
    pub fn snapshot(&self) -> MetricsSnapshot {
        let map = self.trees.read();
        let mut snap = MetricsSnapshot::default();
        let mut tree_exports: Vec<TreeMetricsExport> = Vec::with_capacity(map.len());
        for inner in map.values() {
            let export = inner.export();
            snap.total_stash += export.stash_count;
            snap.total_crack += export.crack_count;
            snap.total_toss += export.toss_count;
            tree_exports.push(export);
        }
        tree_exports.sort_by(|a, b| a.tree_id.cmp(&b.tree_id));
        snap.trees = tree_exports;
        snap
    }

    /// Export metrics in Prometheus text exposition format.
    pub fn to_prometheus(&self) -> String {
        let snap = self.snapshot();
        let mut out = String::new();

        out.push_str("# HELP gall_stash_total Total stash operations\n");
        out.push_str("# TYPE gall_stash_total counter\n");
        for t in &snap.trees {
            out.push_str(&format!(
                "gall_stash_total{{tree=\"{}\"}} {}\n",
                t.tree_id, t.stash_count
            ));
        }

        out.push_str("# HELP gall_crack_total Total crack operations\n");
        out.push_str("# TYPE gall_crack_total counter\n");
        for t in &snap.trees {
            out.push_str(&format!(
                "gall_crack_total{{tree=\"{}\"}} {}\n",
                t.tree_id, t.crack_count
            ));
        }

        out.push_str("# HELP gall_toss_total Total toss operations\n");
        out.push_str("# TYPE gall_toss_total counter\n");
        for t in &snap.trees {
            out.push_str(&format!(
                "gall_toss_total{{tree=\"{}\"}} {}\n",
                t.tree_id, t.toss_count
            ));
        }

        out.push_str("# HELP gall_cache_hits_total Total cache hits\n");
        out.push_str("# TYPE gall_cache_hits_total counter\n");
        for t in &snap.trees {
            out.push_str(&format!(
                "gall_cache_hits_total{{tree=\"{}\"}} {}\n",
                t.tree_id, t.cache_hits
            ));
        }

        out.push_str("# HELP gall_cache_misses_total Total cache misses\n");
        out.push_str("# TYPE gall_cache_misses_total counter\n");
        for t in &snap.trees {
            out.push_str(&format!(
                "gall_cache_misses_total{{tree=\"{}\"}} {}\n",
                t.tree_id, t.cache_misses
            ));
        }

        out.push_str("# HELP gall_dedup_hits_total Total leaf dedup hits\n");
        out.push_str("# TYPE gall_dedup_hits_total counter\n");
        for t in &snap.trees {
            out.push_str(&format!(
                "gall_dedup_hits_total{{tree=\"{}\"}} {}\n",
                t.tree_id, t.dedup_hits
            ));
        }

        out.push_str("# HELP gall_latency_us_total Total operation latency in microseconds\n");
        out.push_str("# TYPE gall_latency_us_total counter\n");
        for t in &snap.trees {
            out.push_str(&format!(
                "gall_latency_us_total{{tree=\"{}\"}} {}\n",
                t.tree_id, t.total_latency_us
            ));
        }

        out.push_str("# HELP gall_stash_latency_us Stash latency percentiles in microseconds\n");
        out.push_str("# TYPE gall_stash_latency_us summary\n");
        for t in &snap.trees {
            out.push_str(&format!(
                "gall_stash_latency_us{{tree=\"{}\",quantile=\"0.5\"}} {}\n",
                t.tree_id, t.stash_p50_us
            ));
            out.push_str(&format!(
                "gall_stash_latency_us{{tree=\"{}\",quantile=\"0.95\"}} {}\n",
                t.tree_id, t.stash_p95_us
            ));
            out.push_str(&format!(
                "gall_stash_latency_us{{tree=\"{}\",quantile=\"0.99\"}} {}\n",
                t.tree_id, t.stash_p99_us
            ));
        }

        out.push_str("# HELP gall_crack_latency_us Crack latency percentiles in microseconds\n");
        out.push_str("# TYPE gall_crack_latency_us summary\n");
        for t in &snap.trees {
            out.push_str(&format!(
                "gall_crack_latency_us{{tree=\"{}\",quantile=\"0.5\"}} {}\n",
                t.tree_id, t.crack_p50_us
            ));
            out.push_str(&format!(
                "gall_crack_latency_us{{tree=\"{}\",quantile=\"0.95\"}} {}\n",
                t.tree_id, t.crack_p95_us
            ));
            out.push_str(&format!(
                "gall_crack_latency_us{{tree=\"{}\",quantile=\"0.99\"}} {}\n",
                t.tree_id, t.crack_p99_us
            ));
        }

        out.push_str("# HELP gall_toss_latency_us Toss latency percentiles in microseconds\n");
        out.push_str("# TYPE gall_toss_latency_us summary\n");
        for t in &snap.trees {
            out.push_str(&format!(
                "gall_toss_latency_us{{tree=\"{}\",quantile=\"0.5\"}} {}\n",
                t.tree_id, t.toss_p50_us
            ));
            out.push_str(&format!(
                "gall_toss_latency_us{{tree=\"{}\",quantile=\"0.95\"}} {}\n",
                t.tree_id, t.toss_p95_us
            ));
            out.push_str(&format!(
                "gall_toss_latency_us{{tree=\"{}\",quantile=\"0.99\"}} {}\n",
                t.tree_id, t.toss_p99_us
            ));
        }

        out
    }

    /// Export metrics as a JSON `Value`.
    pub fn to_json(&self) -> Value {
        serde_json::to_value(self.snapshot()).unwrap_or(Value::Null)
    }

    /// Record pipeline metrics for the given tree. Adds the total pipeline
    /// elapsed time to the tree's total latency.
    pub fn record_pipeline_metrics(
        &self,
        tree_id: &str,
        metrics: &crate::middleware::PipelineMetrics,
    ) {
        let map = self.trees.read();
        if let Some(inner) = map.get(tree_id) {
            inner
                .total_latency_us
                .fetch_add(metrics.total_elapsed_us, Ordering::Relaxed);
        }
    }
}

impl Default for MetricsCollector {
    fn default() -> Self {
        Self::new()
    }
}
