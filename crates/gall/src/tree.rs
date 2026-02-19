use crate::cache::{CacheStrategy, NoEviction};
use crate::conflict::{ConflictJudge, ConflictOutcome, TimestampJudge};
use crate::error::{Error, Result};
use crate::events::{ChangeType, TreeChange};
use crate::indexing::Index;
use crate::metrics::MetricsCollector;
use crate::middleware::{BytesRoot, RootCtx, RootPipeline, TypedMiddleware};
use crate::model::{DocId, Nut, Nutment};
use crate::query::builder::QueryBuilder;
use crate::query::scan::{IndexScanQuery, ScanQuery};
use crate::query::{QueryCost, QueryPlan, QueryStrategy};
use crate::serializer::SerializerKind;
use crate::sync::branch::Branch;
use crate::sync::leaf::{Leaf, LeafType};
use crate::sync::squabble_journal::SquabbleJournal;
use crate::sync::tangle::SyncResult;
use crate::sync::tangle_handle::{
    new_tangle_registry, TangleConfig, TangleEntry, TangleId, TangleInfo, TangleRegistry,
};
use crate::transaction::TreeTransaction;
use crate::trunk::{require_collection_name, ChangeSet, Trunk};
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use parking_lot::RwLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tracing::{debug, info, warn};

#[derive(Debug, Clone)]
pub struct TreeConfig {
    pub tree_id: String,
    pub collection: String,
    pub ttl_enforcement_enabled: bool,
    pub ttl_auto_cleanup_enabled: bool,
    pub cleanup_interval: Duration,
}

impl Default for TreeConfig {
    fn default() -> Self {
        Self {
            tree_id: "tree".to_string(),
            collection: "collection".to_string(),
            ttl_enforcement_enabled: true,
            ttl_auto_cleanup_enabled: true,
            cleanup_interval: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Default)]
struct TreeStatsAtomic {
    stashed: AtomicU64,
    tossed: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
}

impl TreeStatsAtomic {
    fn inc_stash(&self) {
        self.stashed.fetch_add(1, Ordering::Relaxed);
    }
    fn inc_toss(&self) {
        self.tossed.fetch_add(1, Ordering::Relaxed);
    }
    fn inc_hit(&self) {
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
    }
    fn inc_miss(&self) {
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> TreeStats {
        TreeStats {
            stashed: self.stashed.load(Ordering::Relaxed),
            tossed: self.tossed.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct TreeStats {
    pub stashed: u64,
    pub tossed: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
}

/// Broadcast subscription: every subscriber gets every event.
pub struct Subscription {
    rx: crossbeam_channel::Receiver<TreeChange>,
}

impl Subscription {
    pub fn recv(&self) -> Result<TreeChange> {
        self.rx
            .recv()
            .map_err(|e| Error::storage(format!("event recv failed: {e}")))
    }
    pub fn try_recv(&self) -> Option<TreeChange> {
        self.rx.try_recv().ok()
    }
}

/// Handle returned by [`Tree::start_ttl_cleanup()`].
/// Signals the background thread to stop when dropped.
pub struct TtlCleanupHandle {
    shutdown: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl TtlCleanupHandle {
    /// Signal the cleanup thread to stop.
    pub fn stop(&self) {
        self.shutdown.store(true, Ordering::Relaxed);
    }
}

impl Drop for TtlCleanupHandle {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

/// Controls how the Tree cache is populated on writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CacheWriteStrategy {
    /// Write to both cache and trunk (default).
    #[default]
    WriteThrough,
    /// Write only to trunk; cache is populated on read.
    WriteAround,
    /// Write to trunk, then remove the cached entry.
    Invalidate,
}

/// Controls how Tree handles propagation failures when pushing to
/// attached branches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PropagationErrorPolicy {
    /// Best effort: local write succeeds even when branch propagation fails.
    BestEffort,
    /// Fail fast: return an error on the first propagation failure.
    FailFast,
}

type BranchAttachment<T> = (u64, Arc<dyn Branch<T>>);
type BranchRegistry<T> = Arc<RwLock<Vec<BranchAttachment<T>>>>;

pub struct Tree<T> {
    cfg: TreeConfig,
    trunk: Arc<dyn Trunk>,
    serializer: SerializerKind,
    pipeline: RootPipeline<T>,

    cache: Arc<DashMap<DocId, Arc<Nut<T>>>>,
    cache_strategy: Arc<dyn CacheStrategy>,
    subscribers: Arc<RwLock<Vec<crossbeam_channel::Sender<TreeChange>>>>,

    conflict_judge: Box<dyn ConflictJudge<T>>,
    indexes: Arc<RwLock<Vec<Box<dyn Index<T>>>>>,
    branches: BranchRegistry<T>,
    next_branch_id: AtomicU64,
    propagation_error_policy: PropagationErrorPolicy,
    cache_write_strategy: CacheWriteStrategy,

    ttl_enabled: Arc<AtomicBool>,
    stats: Arc<TreeStatsAtomic>,
    ttl_cleanup_handle: RwLock<Option<TtlCleanupHandle>>,
    metrics_collector: Option<Arc<MetricsCollector>>,
    last_export: RwLock<Option<DateTime<Utc>>>,
    squabble_journal: Option<Arc<SquabbleJournal>>,
    tangles: TangleRegistry<T>,
    leaf_dedup: Option<Arc<crate::sync::leaf_dedup::LeafDedupCache>>,
}

impl<T> Tree<T>
where
    T: serde::Serialize + serde::de::DeserializeOwned + Clone + Send + Sync + 'static,
{
    pub fn new(cfg: TreeConfig, trunk: impl Trunk + 'static) -> Result<Self> {
        require_collection_name(&cfg.collection)?;
        let ttl = cfg.ttl_enforcement_enabled;
        Ok(Self {
            cfg,
            trunk: Arc::new(trunk),
            serializer: SerializerKind::default(),
            pipeline: RootPipeline::default(),
            cache: Arc::new(DashMap::new()),
            cache_strategy: Arc::new(NoEviction),
            subscribers: Arc::new(RwLock::new(Vec::new())),
            conflict_judge: Box::new(TimestampJudge),
            indexes: Arc::new(RwLock::new(Vec::new())),
            branches: Arc::new(RwLock::new(Vec::new())),
            next_branch_id: AtomicU64::new(1),
            propagation_error_policy: PropagationErrorPolicy::BestEffort,
            cache_write_strategy: CacheWriteStrategy::WriteThrough,
            ttl_enabled: Arc::new(AtomicBool::new(ttl)),
            stats: Arc::new(TreeStatsAtomic::default()),
            ttl_cleanup_handle: RwLock::new(None),
            metrics_collector: None,
            last_export: RwLock::new(None),
            squabble_journal: None,
            tangles: new_tangle_registry(),
            leaf_dedup: None,
        })
    }

    /// Full-options constructor used by [`TreeBuilder`](crate::builder::TreeBuilder).
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_options(
        cfg: TreeConfig,
        trunk: Box<dyn Trunk>,
        serializer: SerializerKind,
        typed_middleware: Vec<Box<dyn TypedMiddleware<T>>>,
        bytes_roots: Vec<Box<dyn BytesRoot>>,
        indexes: Vec<Box<dyn Index<T>>>,
        cache_strategy: Box<dyn CacheStrategy>,
        conflict_judge: Box<dyn ConflictJudge<T>>,
        metrics_collector: Option<Arc<MetricsCollector>>,
    ) -> Result<Self> {
        require_collection_name(&cfg.collection)?;
        let ttl = cfg.ttl_enforcement_enabled;
        let mut pipeline = RootPipeline::default();
        for mw in typed_middleware {
            pipeline.add_typed_boxed(mw);
        }
        for root in bytes_roots {
            pipeline.add_root_boxed(root);
        }
        Ok(Self {
            cfg,
            trunk: Arc::from(trunk),
            serializer,
            pipeline,
            cache: Arc::new(DashMap::new()),
            cache_strategy: Arc::from(cache_strategy),
            subscribers: Arc::new(RwLock::new(Vec::new())),
            conflict_judge,
            indexes: Arc::new(RwLock::new(indexes)),
            branches: Arc::new(RwLock::new(Vec::new())),
            next_branch_id: AtomicU64::new(1),
            propagation_error_policy: PropagationErrorPolicy::BestEffort,
            cache_write_strategy: CacheWriteStrategy::WriteThrough,
            ttl_enabled: Arc::new(AtomicBool::new(ttl)),
            stats: Arc::new(TreeStatsAtomic::default()),
            ttl_cleanup_handle: RwLock::new(None),
            metrics_collector,
            last_export: RwLock::new(None),
            squabble_journal: None,
            tangles: new_tangle_registry(),
            leaf_dedup: None,
        })
    }

    /// Read-only access to the middleware pipeline.
    pub fn pipeline(&self) -> &RootPipeline<T> {
        &self.pipeline
    }

    pub fn pipeline_mut(&mut self) -> &mut RootPipeline<T> {
        &mut self.pipeline
    }

    // ── Branch propagation ───────────────────────────────────────

    /// Attach a sync branch and return its attachment ID.
    pub fn attach_branch(&self, branch: impl Branch<T> + 'static) -> u64 {
        self.attach_branch_arc(Arc::new(branch))
    }

    /// Attach a pre-built sync branch and return its attachment ID.
    pub fn attach_branch_arc(&self, branch: Arc<dyn Branch<T>>) -> u64 {
        let id = self.next_branch_id.fetch_add(1, Ordering::Relaxed);
        self.branches.write().push((id, branch));
        id
    }

    /// Detach a previously attached branch by ID.
    pub fn detach_branch(&self, attachment_id: u64) -> bool {
        let mut branches = self.branches.write();
        let before = branches.len();
        branches.retain(|(id, _)| *id != attachment_id);
        branches.len() < before
    }

    /// Remove all attached branches.
    pub fn clear_branches(&self) {
        self.branches.write().clear();
    }

    /// Number of currently attached branches.
    pub fn branch_count(&self) -> usize {
        self.branches.read().len()
    }

    /// Configure propagation error handling for attached branches.
    pub fn set_propagation_error_policy(&mut self, policy: PropagationErrorPolicy) {
        self.propagation_error_policy = policy;
    }

    pub fn propagation_error_policy(&self) -> PropagationErrorPolicy {
        self.propagation_error_policy
    }

    /// Configure the cache write strategy.
    pub fn set_cache_write_strategy(&mut self, strategy: CacheWriteStrategy) {
        self.cache_write_strategy = strategy;
    }

    pub fn cache_write_strategy(&self) -> CacheWriteStrategy {
        self.cache_write_strategy
    }

    // ── Subscriptions ────────────────────────────────────────────

    pub fn subscribe(&self) -> Subscription {
        let (tx, rx) = crossbeam_channel::unbounded();
        self.subscribers.write().push(tx);
        Subscription { rx }
    }

    /// Subscribe only to stash events.
    pub fn subscribe_stash(&self) -> crate::events::FilteredSubscription {
        crate::events::FilteredSubscription::new(self.subscribe(), |ev| {
            ev.change_type == ChangeType::Stash
        })
    }

    /// Subscribe only to toss events.
    pub fn subscribe_toss(&self) -> crate::events::FilteredSubscription {
        crate::events::FilteredSubscription::new(self.subscribe(), |ev| {
            ev.change_type == ChangeType::Toss
        })
    }

    /// Subscribe with a custom filter predicate.
    pub fn subscribe_where(
        &self,
        predicate: impl Fn(&crate::events::TreeChange) -> bool + Send + Sync + 'static,
    ) -> crate::events::FilteredSubscription {
        crate::events::FilteredSubscription::new(self.subscribe(), predicate)
    }

    fn publish(&self, ev: TreeChange) {
        Self::publish_to(&self.subscribers, ev);
    }

    // ── Core operations ──────────────────────────────────────────

    pub fn stash(&self, item: &T) -> Result<()>
    where
        T: Nutment,
    {
        self.stash_with_id(item.id(), item)
    }

    pub fn stash_with_id(&self, id: &str, item: &T) -> Result<()> {
        debug!(id, collection = %self.cfg.collection, "stash");
        let nut = self.stash_core(id, item, None)?;
        if self.branches.read().is_empty() {
            return Ok(());
        }
        let leaf = Leaf::stash(id.to_string(), item.clone(), self.cfg.tree_id.clone())
            .with_version(nut.version);
        self.propagate_leaf(&leaf)
    }

    /// Convenience method to stash with a TTL duration.
    pub fn stash_with_ttl(&self, id: &str, item: &T, ttl: Duration) -> Result<()> {
        let now = Utc::now();
        let expires_at = now
            + chrono::Duration::from_std(ttl)
                .unwrap_or(chrono::Duration::seconds(ttl.as_secs() as i64));
        let nut = self.stash_core(id, item, Some(expires_at))?;
        if self.branches.read().is_empty() {
            return Ok(());
        }
        let leaf = Leaf::stash(id.to_string(), item.clone(), self.cfg.tree_id.clone())
            .with_version(nut.version);
        self.propagate_leaf(&leaf)
    }

    /// Stash a full `Nut` from a remote source, using the conflict
    /// judge when a local version already exists.
    pub fn stash_nut(&self, remote: &Nut<T>) -> Result<()> {
        if let Some(local) = self.cache.get(&remote.id) {
            match self.conflict_judge.resolve(&local, remote) {
                ConflictOutcome::KeepLocal => return Ok(()),
                ConflictOutcome::KeepRemote => {}
                ConflictOutcome::Merged(merged) => {
                    return self.stash_with_id(&remote.id, &merged);
                }
            }
        }
        self.stash_with_id(&remote.id, &remote.payload)
    }

    /// Set a leaf dedup cache for preventing duplicate leaf processing.
    pub fn set_leaf_dedup(&mut self, cache: Arc<crate::sync::leaf_dedup::LeafDedupCache>) {
        self.leaf_dedup = Some(cache);
    }

    /// Apply a propagated leaf and continue propagation to attached
    /// branches. Loop and duplicate guards are enforced via the leaf's
    /// visited set and hop count metadata.
    pub fn apply_leaf(&self, leaf: &Leaf<T>) -> Result<()> {
        if leaf.should_skip(self.tree_id()) {
            return Ok(());
        }

        if let Some(ref dedup) = self.leaf_dedup {
            if dedup.check_and_insert(leaf.dedup_id()) {
                debug!(id = %leaf.id, "leaf dedup hit — skipping");
                if let Some(ref mc) = self.metrics_collector {
                    mc.record_dedup_hit(&self.cfg.tree_id);
                }
                return Ok(());
            }
        }

        match leaf.leaf_type {
            LeafType::Stash => {
                let payload = leaf.payload.as_ref().ok_or_else(|| {
                    Error::sync(format!("stash leaf '{}' missing payload", leaf.id))
                })?;
                self.stash_core_with_provenance(
                    &leaf.id,
                    payload,
                    None,
                    Some(leaf.origin_tree_id.clone()),
                    Some(leaf.hop_count),
                )?;
            }
            LeafType::Toss => {
                self.toss_core(&leaf.id)?;
            }
        }

        let forwarded = leaf.hop(self.cfg.tree_id.clone());
        self.propagate_leaf(&forwarded)
    }

    pub fn crack(&self, id: &str) -> Result<Option<T>> {
        debug!(id, collection = %self.cfg.collection, "crack");
        if let Some(n) = self.cache.get(id) {
            debug!(id, "cache hit");
            self.stats.inc_hit();
            self.cache_strategy.on_crack(id);
            if let Some(ref mc) = self.metrics_collector {
                mc.record_cache_hit(&self.cfg.tree_id);
                mc.record_crack(&self.cfg.tree_id, 0);
            }
            return Ok(Some(n.payload.clone()));
        }
        debug!(id, "cache miss");
        self.stats.inc_miss();
        if let Some(ref mc) = self.metrics_collector {
            mc.record_cache_miss(&self.cfg.tree_id);
        }

        let Some(mut bytes) = self.trunk.crack_bytes(id)? else {
            if let Some(ref mc) = self.metrics_collector {
                mc.record_crack(&self.cfg.tree_id, 0);
            }
            return Ok(None);
        };

        let mut ctx = RootCtx {
            document_id: Some(id.to_string()),
            ..Default::default()
        };
        bytes = self.pipeline.process_crack(bytes, &mut ctx)?;
        let nut: Nut<T> = self.serializer.deserialize(&bytes)?;

        for mw in self.pipeline.typed() {
            mw.after_crack(id, &nut.payload)?;
        }

        let doc_id: DocId = id.into();
        let arc_nut = Arc::new(nut);
        self.cache.insert(doc_id, arc_nut);
        self.cache_strategy.on_crack(id);
        if let Some(ref mc) = self.metrics_collector {
            mc.record_crack(&self.cfg.tree_id, 0);
        }
        Ok(self.cache.get(id).map(|n| n.payload.clone()))
    }

    /// Retrieve the full `Nut` envelope (including version, timestamp).
    pub fn crack_nut(&self, id: &str) -> Result<Option<Nut<T>>> {
        // Ensure the value is in cache.
        self.crack(id)?;
        Ok(self.cache.get(id).map(|n| n.as_ref().clone()))
    }

    /// Retrieve the cached `Nut` wrapped in an `Arc` for zero-copy access
    /// to the full envelope. Returns `None` if the document does not exist.
    pub fn crack_arc(&self, id: &str) -> Result<Option<Arc<Nut<T>>>> {
        self.crack(id)?;
        Ok(self.cache.get(id).map(|n| Arc::clone(n.value())))
    }

    pub fn toss(&self, id: &str) -> Result<()> {
        debug!(id, collection = %self.cfg.collection, "toss");
        self.toss_core(id)?;
        if self.branches.read().is_empty() {
            return Ok(());
        }
        let leaf = Leaf::toss(id.to_string(), self.cfg.tree_id.clone()).with_version(0);
        self.propagate_leaf(&leaf)
    }

    /// Delete a document locally without propagating to attached branches.
    pub fn toss_local(&self, id: &str) -> Result<()> {
        self.toss_core(id)
    }

    fn stash_core(
        &self,
        id: &str,
        item: &T,
        expires_at: Option<DateTime<Utc>>,
    ) -> Result<Arc<Nut<T>>> {
        self.stash_core_with_provenance(id, item, expires_at, None, None)
    }

    fn stash_core_with_provenance(
        &self,
        id: &str,
        item: &T,
        expires_at: Option<DateTime<Utc>>,
        origin_node_id: Option<String>,
        hop_count: Option<u32>,
    ) -> Result<Arc<Nut<T>>> {
        for mw in self.pipeline.typed() {
            mw.before_stash(id, item)?;
        }

        // Validate indexes *before* persistence so unique violations
        // abort early without writing to the trunk.
        {
            let indexes = self.indexes.read();
            for idx in indexes.iter() {
                idx.add(id, item)?;
            }
        }

        let doc_id: DocId = id.into();
        let version = self
            .cache
            .get(doc_id.as_ref())
            .map(|n| n.version + 1)
            .unwrap_or(1);
        let nut = Nut {
            id: doc_id.clone(),
            payload: item.clone(),
            timestamp: Utc::now(),
            expires_at,
            version,
            origin_node_id,
            hop_count,
        };

        let mut bytes = self.serializer.serialize(&nut)?;
        let mut ctx = RootCtx {
            document_id: Some(id.to_string()),
            ..Default::default()
        };
        bytes = self.pipeline.process_stash(bytes, &mut ctx)?;

        self.trunk.stash_bytes(id, &bytes)?;
        let arc_nut = Arc::new(nut);
        match self.cache_write_strategy {
            CacheWriteStrategy::WriteThrough => {
                self.cache.insert(doc_id.clone(), Arc::clone(&arc_nut));
            }
            CacheWriteStrategy::Invalidate => {
                self.cache.remove(doc_id.as_ref());
            }
            CacheWriteStrategy::WriteAround => {}
        }
        let nut = arc_nut;
        self.stats.inc_stash();

        if let Some(ref mc) = self.metrics_collector {
            mc.record_stash(&self.cfg.tree_id, 0);
        }

        self.cache_strategy.on_stash(id);
        self.run_eviction();

        self.publish(TreeChange {
            change_type: ChangeType::Stash,
            id: doc_id,
            timestamp: Utc::now(),
            version: nut.version,
        });

        Ok(nut)
    }

    fn toss_core(&self, id: &str) -> Result<()> {
        self.trunk.toss(id)?;
        self.cache.remove(id);
        self.stats.inc_toss();
        self.cache_strategy.on_toss(id);

        if let Some(ref mc) = self.metrics_collector {
            mc.record_toss(&self.cfg.tree_id, 0);
        }

        // Update indexes.
        {
            let indexes = self.indexes.read();
            for idx in indexes.iter() {
                idx.remove(id);
            }
        }

        let doc_id: DocId = id.into();
        self.publish(TreeChange {
            change_type: ChangeType::Toss,
            id: doc_id,
            timestamp: Utc::now(),
            version: 0,
        });
        Ok(())
    }

    fn propagate_leaf(&self, leaf: &Leaf<T>) -> Result<()> {
        let branches: Vec<Arc<dyn Branch<T>>> = self
            .branches
            .read()
            .iter()
            .map(|(_, branch)| Arc::clone(branch))
            .collect();

        for branch in branches {
            match branch.try_push(leaf) {
                Ok(()) => {}
                Err(err) if self.propagation_error_policy == PropagationErrorPolicy::BestEffort => {
                    warn!(id = %leaf.id, error = %err, "branch propagation failed (best-effort)");
                }
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    // ── Query ────────────────────────────────────────────────────

    /// Load all documents and return a closure-based scan query.
    pub fn scan(&self) -> Result<ScanQuery<T>> {
        let items = self.crack_all()?;
        Ok(ScanQuery::new(items))
    }

    /// Load all documents as full Nut envelopes and return a scan query over them.
    pub fn scan_nuts(&self) -> Result<ScanQuery<Nut<T>>> {
        let nuts = self.crack_all_nuts()?;
        let items: Vec<(String, Nut<T>)> =
            nuts.into_iter().map(|n| (n.id.to_string(), n)).collect();
        Ok(ScanQuery::new(items))
    }

    /// Load a specific set of documents by ID (e.g. from an index
    /// lookup) into an index-scan query.
    pub fn query_ids(&self, ids: &[String]) -> Result<IndexScanQuery<T>> {
        let mut items = Vec::new();
        for id in ids {
            if let Some(doc) = self.crack(id)? {
                items.push((id.clone(), doc));
            }
        }
        Ok(IndexScanQuery::new(items))
    }

    /// Explain how a full-scan query would execute.
    pub fn explain_scan(&self) -> Result<QueryPlan> {
        let count = self.trunk.list_ids()?.len();
        Ok(QueryPlan {
            strategy: QueryStrategy::FullScan,
            estimated_docs: Some(count),
            index_name: None,
            cost: if count > 1000 {
                QueryCost::High
            } else if count > 100 {
                QueryCost::Medium
            } else {
                QueryCost::Low
            },
            filters_applied: 0,
            estimated_cost: count as f64,
            estimated_rows_examined: count,
            estimated_rows_returned: count,
            explanation: format!("Full table scan over {} documents", count),
            candidates: Vec::new(),
        })
    }

    /// Find the first document matching the predicate.
    pub fn find_one(&self, predicate: impl Fn(&T) -> bool + 'static) -> Result<Option<T>> {
        self.query().filter(predicate).first()
    }

    /// Find all documents matching the predicate.
    pub fn find_all(&self, predicate: impl Fn(&T) -> bool + 'static) -> Result<Vec<T>> {
        self.query().filter(predicate).execute()
    }

    /// Check whether a document with the given ID exists.
    ///
    /// Checks the cache first, then the trunk directly. Intentionally
    /// bypasses middleware for performance (existence check, not payload read).
    pub fn exists(&self, id: &str) -> Result<bool> {
        if self.cache.contains_key(id) {
            return Ok(true);
        }
        Ok(self.trunk.crack_bytes(id)?.is_some())
    }

    /// Start building a fluent query.
    pub fn query(&self) -> QueryBuilder<'_, T> {
        QueryBuilder::new(self)
    }

    /// Look up document IDs from a named index by exact value.
    pub fn index_lookup(&self, index_name: &str, value: &dyn std::any::Any) -> Option<Vec<String>> {
        let indexes = self.indexes.read();
        for idx in indexes.iter() {
            if idx.name() == index_name {
                return idx.lookup_ids(value);
            }
        }
        None
    }

    /// Look up document IDs from a named index by range.
    pub fn index_range(
        &self,
        index_name: &str,
        from: &dyn std::any::Any,
        to: &dyn std::any::Any,
    ) -> Option<Vec<String>> {
        let indexes = self.indexes.read();
        for idx in indexes.iter() {
            if idx.name() == index_name {
                return idx.range_ids(from, to);
            }
        }
        None
    }

    /// Look up document IDs where the indexed value is greater than `value`.
    pub fn index_gt(&self, index_name: &str, value: &dyn std::any::Any) -> Option<Vec<String>> {
        let indexes = self.indexes.read();
        for idx in indexes.iter() {
            if idx.name() == index_name {
                return idx.gt_ids(value);
            }
        }
        None
    }

    /// Look up document IDs where the indexed value is less than `value`.
    pub fn index_lt(&self, index_name: &str, value: &dyn std::any::Any) -> Option<Vec<String>> {
        let indexes = self.indexes.read();
        for idx in indexes.iter() {
            if idx.name() == index_name {
                return idx.lt_ids(value);
            }
        }
        None
    }

    /// Look up document IDs where the indexed value is greater than or equal to `value`.
    pub fn index_gte(&self, index_name: &str, value: &dyn std::any::Any) -> Option<Vec<String>> {
        let indexes = self.indexes.read();
        for idx in indexes.iter() {
            if idx.name() == index_name {
                return idx.gte_ids(value);
            }
        }
        None
    }

    /// Look up document IDs where the indexed value is less than or equal to `value`.
    pub fn index_lte(&self, index_name: &str, value: &dyn std::any::Any) -> Option<Vec<String>> {
        let indexes = self.indexes.read();
        for idx in indexes.iter() {
            if idx.name() == index_name {
                return idx.lte_ids(value);
            }
        }
        None
    }

    /// Look up document IDs from a named index that contain the given value.
    pub fn index_contains(
        &self,
        index_name: &str,
        value: &dyn std::any::Any,
    ) -> Option<Vec<String>> {
        let indexes = self.indexes.read();
        for idx in indexes.iter() {
            if idx.name() == index_name {
                return idx.contains_ids(value);
            }
        }
        None
    }

    /// Collect stats from all registered indexes (used by the query planner).
    pub fn collect_index_stats(&self) -> Vec<(String, crate::indexing::IndexStats)> {
        let indexes = self.indexes.read();
        indexes
            .iter()
            .map(|idx| (idx.name().to_string(), idx.stats()))
            .collect()
    }

    /// Load specific documents by their IDs.
    pub fn crack_ids(&self, ids: &[String]) -> Result<Vec<(String, T)>> {
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(doc) = self.crack(id)? {
                out.push((id.clone(), doc));
            }
        }
        Ok(out)
    }

    /// Load every document from the trunk.
    pub fn crack_all(&self) -> Result<Vec<(String, T)>> {
        let ids = self.list_ids()?;
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(doc) = self.crack(&id)? {
                out.push((id, doc));
            }
        }
        Ok(out)
    }

    /// Load every document as full `Nut<T>` envelopes.
    pub fn crack_all_nuts(&self) -> Result<Vec<Nut<T>>> {
        let ids = self.list_ids()?;
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(nut) = self.crack_nut(&id)? {
                out.push(nut);
            }
        }
        Ok(out)
    }

    /// Count of documents in the trunk (without loading payloads).
    pub fn nut_count(&self) -> Result<usize> {
        Ok(self.trunk.list_ids()?.len())
    }

    // ── Indexes ──────────────────────────────────────────────────

    pub fn add_index(&self, index: impl Index<T> + 'static) {
        self.indexes.write().push(Box::new(index));
    }

    /// Remove an index by name. Returns true if an index was removed.
    pub fn remove_index(&self, name: &str) -> bool {
        let mut indexes = self.indexes.write();
        let before = indexes.len();
        indexes.retain(|idx| idx.name() != name);
        indexes.len() < before
    }

    /// List the names of all registered indexes.
    pub fn list_index_names(&self) -> Vec<String> {
        self.indexes
            .read()
            .iter()
            .map(|idx| idx.name().to_string())
            .collect()
    }

    /// Rebuild all indexes by clearing and re-adding all documents.
    pub fn rebuild_indexes(&self) -> Result<()> {
        let indexes = self.indexes.read();
        for idx in indexes.iter() {
            idx.clear();
        }
        drop(indexes);
        let all = self.crack_all()?;
        let indexes = self.indexes.read();
        for (id, doc) in &all {
            for idx in indexes.iter() {
                idx.add(id, doc)?;
            }
        }
        Ok(())
    }

    /// Clear a specific index by name. Returns true if found and cleared.
    pub fn clear_index(&self, name: &str) -> bool {
        let indexes = self.indexes.read();
        for idx in indexes.iter() {
            if idx.name() == name {
                idx.clear();
                return true;
            }
        }
        false
    }

    // ── Conflict judge ───────────────────────────────────────────

    pub fn set_conflict_judge(&mut self, judge: impl ConflictJudge<T> + 'static) {
        self.conflict_judge = Box::new(judge);
    }

    /// Delegate to the tree's conflict judge to resolve a conflict
    /// between a local and remote nut.
    pub fn resolve_conflict(&self, local: &Nut<T>, remote: &Nut<T>) -> ConflictOutcome<T> {
        self.conflict_judge.resolve(local, remote)
    }

    // ── Transactions ─────────────────────────────────────────────

    pub fn transaction(&self) -> TreeTransaction<T> {
        TreeTransaction::new()
    }

    // ── TTL / cleanup ────────────────────────────────────────────

    pub fn cleanup_expired_nuts(&self) -> Result<usize> {
        if !self.ttl_enabled.load(Ordering::Relaxed) {
            return Ok(0);
        }
        let now = Utc::now();
        let mut expired = Vec::new();
        for e in self.cache.iter() {
            if let Some(exp) = e.value().expires_at {
                if exp <= now {
                    expired.push(e.key().clone());
                }
            }
        }
        for id in &expired {
            self.toss(id)?;
        }
        let count = expired.len();
        if count > 0 {
            info!(count, "cleaned up expired nuts");
        }
        Ok(count)
    }

    pub fn set_ttl_enabled(&self, enabled: bool) {
        self.ttl_enabled.store(enabled, Ordering::Relaxed);
    }

    /// Start a background thread that periodically runs TTL cleanup.
    ///
    /// Returns an owned handle; dropping the handle stops the thread.
    pub fn start_ttl_cleanup(&self, interval: Duration) -> TtlCleanupHandle {
        self.spawn_ttl_cleanup_worker(interval)
    }

    /// Ensure exactly one internally-managed TTL cleanup thread is
    /// running for this tree.
    pub fn ensure_ttl_cleanup_running(&self, interval: Duration) {
        let mut guard = self.ttl_cleanup_handle.write();
        if guard.is_none() {
            *guard = Some(self.spawn_ttl_cleanup_worker(interval));
        }
    }

    /// Stop the internally-managed TTL cleanup thread, if running.
    pub fn stop_ttl_cleanup(&self) {
        if let Some(handle) = self.ttl_cleanup_handle.write().take() {
            handle.stop();
            drop(handle);
        }
    }

    /// Count of documents in the cache that have a TTL expiry set.
    pub fn expiring_nuts_count(&self) -> usize {
        self.cache
            .iter()
            .filter(|e| e.value().expires_at.is_some())
            .count()
    }

    /// Returns (id, expires_at) for all cached documents with a TTL.
    pub fn expiring_nuts(&self) -> Vec<(String, DateTime<Utc>)> {
        self.cache
            .iter()
            .filter_map(|e| e.value().expires_at.map(|exp| (e.key().to_string(), exp)))
            .collect()
    }

    /// Returns (id, expires_at) for cached documents that will expire
    /// within the given time window from now.
    pub fn expiring_within(&self, window: Duration) -> Vec<(String, DateTime<Utc>)> {
        let now = Utc::now();
        let deadline = now
            + chrono::Duration::from_std(window)
                .unwrap_or(chrono::Duration::seconds(window.as_secs() as i64));
        self.cache
            .iter()
            .filter_map(|e| {
                e.value().expires_at.and_then(|exp| {
                    if exp > now && exp <= deadline {
                        Some((e.key().to_string(), exp))
                    } else {
                        None
                    }
                })
            })
            .collect()
    }

    /// Count of cached documents that will expire within the given time window.
    pub fn expiring_count_within(&self, window: Duration) -> usize {
        let now = Utc::now();
        let deadline = now
            + chrono::Duration::from_std(window)
                .unwrap_or(chrono::Duration::seconds(window.as_secs() as i64));
        self.cache
            .iter()
            .filter(|e| {
                e.value()
                    .expires_at
                    .map(|exp| exp > now && exp <= deadline)
                    .unwrap_or(false)
            })
            .count()
    }

    /// Evict all entries from the in-memory cache.
    /// Does NOT delete from the trunk — data remains durable.
    pub fn evict_cache(&self) {
        self.cache.clear();
    }

    /// Number of entries currently in the in-memory cache.
    pub fn cache_count(&self) -> usize {
        self.cache.len()
    }

    /// Collect statistics about the in-memory cache.
    pub fn cache_stats(&self) -> crate::cache::CacheStats {
        let now = Utc::now();
        let mut expired = 0usize;
        for entry in self.cache.iter() {
            if let Some(exp) = entry.value().expires_at {
                if exp <= now {
                    expired += 1;
                }
            }
        }
        let total = self.cache.len();
        crate::cache::CacheStats {
            cached_item_count: total,
            active_item_count: total.saturating_sub(expired),
            expired_item_count: expired,
        }
    }

    fn spawn_ttl_cleanup_worker(&self, interval: Duration) -> TtlCleanupHandle {
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_clone = Arc::clone(&shutdown);
        let ttl_enabled = Arc::clone(&self.ttl_enabled);
        let cache = Arc::clone(&self.cache);
        let trunk = Arc::clone(&self.trunk);
        let cache_strategy = Arc::clone(&self.cache_strategy);
        let indexes = Arc::clone(&self.indexes);
        let subscribers = Arc::clone(&self.subscribers);
        let branches = Arc::clone(&self.branches);
        let stats = Arc::clone(&self.stats);
        let metrics_collector = self.metrics_collector.clone();
        let tree_id = self.cfg.tree_id.clone();
        let policy = self.propagation_error_policy;

        let thread = thread::spawn(move || {
            while !shutdown_clone.load(Ordering::Relaxed) {
                // Sleep in short intervals so shutdown is responsive.
                let step_ms = 250u64;
                let interval_ms = interval.as_millis().max(1) as u64;
                let steps = interval_ms.div_ceil(step_ms);
                for step in 0..steps {
                    if shutdown_clone.load(Ordering::Relaxed) {
                        return;
                    }
                    let elapsed = step.saturating_mul(step_ms);
                    let remaining = interval_ms.saturating_sub(elapsed);
                    thread::sleep(Duration::from_millis(remaining.min(step_ms)));
                }
                if !ttl_enabled.load(Ordering::Relaxed) {
                    continue;
                }

                let now = Utc::now();
                let expired: Vec<DocId> = cache
                    .iter()
                    .filter_map(|entry| {
                        entry
                            .value()
                            .expires_at
                            .filter(|exp| *exp <= now)
                            .map(|_| entry.key().clone())
                    })
                    .collect();

                for id in expired {
                    if trunk.toss(&id).is_err() {
                        continue;
                    }
                    cache.remove(id.as_ref());
                    stats.inc_toss();
                    cache_strategy.on_toss(&id);

                    if let Some(ref mc) = metrics_collector {
                        mc.record_toss(&tree_id, 0);
                    }

                    {
                        let idx_guard = indexes.read();
                        for idx in idx_guard.iter() {
                            idx.remove(&id);
                        }
                    }

                    Self::publish_to(
                        &subscribers,
                        TreeChange {
                            change_type: ChangeType::Toss,
                            id: id.clone(),
                            timestamp: Utc::now(),
                            version: 0,
                        },
                    );

                    if branches.read().is_empty() {
                        continue;
                    }
                    let leaf = Leaf::toss(id.to_string(), tree_id.clone()).with_version(0);
                    Self::propagate_leaf_to(&branches, &leaf, policy);
                }
            }
        });

        TtlCleanupHandle {
            shutdown,
            thread: Some(thread),
        }
    }

    /// Publish an event to a subscriber list (shared between Tree methods and
    /// the background TTL worker).
    fn publish_to(
        subscribers: &Arc<RwLock<Vec<crossbeam_channel::Sender<TreeChange>>>>,
        ev: TreeChange,
    ) {
        let mut dead = Vec::new();
        {
            let subs = subscribers.read();
            for (i, tx) in subs.iter().enumerate() {
                if tx.send(ev.clone()).is_err() {
                    dead.push(i);
                }
            }
        }
        if !dead.is_empty() {
            let mut subs = subscribers.write();
            dead.sort_unstable();
            for i in dead.into_iter().rev() {
                subs.swap_remove(i);
            }
        }
    }

    /// Push a leaf to all branches in a registry (shared between Tree methods
    /// and the background TTL worker).
    fn propagate_leaf_to(
        branches: &BranchRegistry<T>,
        leaf: &Leaf<T>,
        policy: PropagationErrorPolicy,
    ) {
        let snapshot: Vec<Arc<dyn Branch<T>>> = branches
            .read()
            .iter()
            .map(|(_, branch)| Arc::clone(branch))
            .collect();
        for branch in snapshot {
            match branch.try_push(leaf) {
                Ok(()) => {}
                Err(err) if policy == PropagationErrorPolicy::BestEffort => {
                    warn!(id = %leaf.id, error = %err, "branch propagation failed (best-effort)");
                }
                Err(_) => break,
            }
        }
    }

    // ── Cache eviction ───────────────────────────────────────────

    fn run_eviction(&self) {
        let candidates = self.cache_strategy.eviction_candidates(0);
        for id in candidates {
            self.cache.remove(id.as_str());
        }
    }

    // ── Accessors ────────────────────────────────────────────────

    /// Retrieve all historical versions of a document (oldest first).
    ///
    /// Applies the reverse bytes pipeline (decompression/decryption) to
    /// each version but does **not** run typed middleware `after_crack`
    /// hooks — those are for current reads, not history traversal.
    pub fn crack_history(&self, id: &str) -> Result<Vec<Nut<T>>> {
        let raw_versions = self.trunk.crack_history_bytes(id)?;
        let mut nuts = Vec::with_capacity(raw_versions.len());
        for raw in raw_versions {
            let mut ctx = RootCtx {
                document_id: Some(id.to_string()),
                ..Default::default()
            };
            let bytes = self.pipeline.process_crack(raw, &mut ctx)?;
            let nut: Nut<T> = self.serializer.deserialize(&bytes)?;
            nuts.push(nut);
        }
        Ok(nuts)
    }

    pub fn list_ids(&self) -> Result<Vec<String>> {
        self.trunk.list_ids()
    }

    pub fn stats(&self) -> TreeStats {
        self.stats.snapshot()
    }

    pub fn cache_strategy_name(&self) -> String {
        self.cache_strategy.name().to_string()
    }

    pub fn tree_id(&self) -> &str {
        &self.cfg.tree_id
    }
    pub fn collection(&self) -> &str {
        &self.cfg.collection
    }

    pub fn capabilities(&self) -> crate::trunk::TrunkCapabilities {
        self.trunk.capabilities()
    }

    /// Export all data from this tree as a portable ChangeSet.
    pub fn export(&self) -> Result<ChangeSet> {
        let mut changeset = self.trunk.export_changes()?;
        changeset.collection = self.cfg.collection.clone();
        Ok(changeset)
    }

    /// Export data changed since the given timestamp.
    pub fn export_since(&self, since: DateTime<Utc>) -> Result<ChangeSet> {
        let mut changeset = self.trunk.export_changes_since(since)?;
        changeset.collection = self.cfg.collection.clone();
        Ok(changeset)
    }

    /// Import a ChangeSet into this tree, overwriting existing data.
    /// Returns the number of records imported.
    pub fn import(&self, changeset: &ChangeSet) -> Result<usize> {
        self.trunk.import_changes(changeset)
    }

    /// Returns the timestamp of the last completed export, if any.
    pub fn last_export(&self) -> Option<DateTime<Utc>> {
        *self.last_export.read()
    }

    /// Records the current time as the last export watermark.
    pub fn mark_export_completed(&self) {
        *self.last_export.write() = Some(Utc::now());
    }

    // ── Squabble journal ────────────────────────────────────────

    pub fn set_squabble_journal(&mut self, journal: Arc<SquabbleJournal>) {
        self.squabble_journal = Some(journal);
    }

    pub fn squabble_journal(&self) -> Option<&Arc<SquabbleJournal>> {
        self.squabble_journal.as_ref()
    }

    /// Undo the most recent conflict resolution for the given document ID
    /// by restoring the version that lost the conflict.
    pub fn undo_squabble(&self, id: &str) -> Result<()> {
        use crate::sync::squabble::SquabbleResolution;
        use crate::sync::squabble_journal::SquabbleRecord;

        let journal = self
            .squabble_journal
            .as_ref()
            .ok_or_else(|| Error::unsupported("no squabble journal attached"))?;

        let record: SquabbleRecord = journal
            .latest_for_id(id)
            .ok_or_else(|| Error::invalid(format!("no squabble record for id '{id}'")))?;

        let restore_bytes = match record.squabble.resolution {
            SquabbleResolution::KeptLocal
            | SquabbleResolution::Merged
            | SquabbleResolution::Overwritten => &record.remote_bytes,
            SquabbleResolution::KeptRemote => &record.local_bytes,
        };

        let nut: Nut<T> = serde_json::from_slice(restore_bytes).map_err(|e| {
            Error::serialization(format!("failed to deserialize squabble record: {e}"))
        })?;

        self.stash_with_id(id, &nut.payload)
    }

    /// Return all squabble records for the given document ID.
    pub fn squabble_history(
        &self,
        id: &str,
    ) -> Result<Vec<crate::sync::squabble_journal::SquabbleRecord>> {
        let journal = self
            .squabble_journal
            .as_ref()
            .ok_or_else(|| Error::unsupported("no squabble journal attached"))?;
        Ok(journal.for_id(id))
    }

    // ── Tangle lifecycle ────────────────────────────────────────

    /// Entangle this tree with a remote tree using default configuration.
    pub fn entangle(&self, remote: Arc<Tree<T>>) -> Result<TangleId>
    where
        T: crate::model::Nutment,
    {
        self.entangle_with(remote, TangleConfig::default())
    }

    /// Entangle this tree with a remote tree using the given configuration.
    pub fn entangle_with(&self, remote: Arc<Tree<T>>, config: TangleConfig) -> Result<TangleId>
    where
        T: crate::model::Nutment,
    {
        use crate::sync::in_process::InProcessBranch;
        use crate::sync::tangle::Tangle;

        let target_tree_id = remote.tree_id().to_string();

        // Prevent duplicate entanglement to same target.
        {
            let tangles = self.tangles.read();
            if tangles.iter().any(|e| e.target_tree_id == target_tree_id) {
                return Err(Error::invalid(format!(
                    "already entangled with tree '{target_tree_id}'"
                )));
            }
        }

        let branch = InProcessBranch::new(Arc::clone(&remote));
        let mut tangle = Tangle::new(branch)
            .with_mode(config.mode)
            .with_conflict_strategy(config.conflict_strategy);

        if let Some(batch) = config.batch_config {
            tangle = tangle.with_batch_config(batch);
        }
        if let Some(journal) = config.journal {
            tangle = tangle.with_journal(journal);
        }

        let id = TangleId::next();
        let entry = TangleEntry {
            id,
            target_tree_id,
            tangle,
            target: remote,
        };

        self.tangles.write().push(entry);
        Ok(id)
    }

    /// Remove a tangle by its ID. Returns true if a tangle was removed.
    pub fn detangle(&self, tangle_id: TangleId) -> bool {
        let mut tangles = self.tangles.write();
        let before = tangles.len();
        tangles.retain(|e| e.id != tangle_id);
        tangles.len() < before
    }

    /// Remove the tangle targeting the given tree ID. Returns true if found.
    pub fn detangle_tree(&self, target_tree_id: &str) -> bool {
        let mut tangles = self.tangles.write();
        let before = tangles.len();
        tangles.retain(|e| e.target_tree_id != target_tree_id);
        tangles.len() < before
    }

    /// Remove all attached tangles.
    pub fn detangle_all(&self) {
        self.tangles.write().clear();
    }

    /// Sync with all attached tangles. Returns results for each tangle.
    ///
    /// Requires `Arc<Self>` because `Tangle::sync()` takes `&Tree<T>`.
    pub fn shake(self: &Arc<Self>) -> Result<Vec<SyncResult>> {
        let tangles = self.tangles.read();
        let mut results = Vec::with_capacity(tangles.len());
        for entry in tangles.iter() {
            results.push(entry.tangle.sync(self)?);
        }
        Ok(results)
    }

    /// Return metadata about all attached tangles.
    pub fn get_tangles(&self) -> Vec<TangleInfo> {
        self.tangles
            .read()
            .iter()
            .map(|e| TangleInfo {
                tangle_id: e.id,
                target_tree_id: e.target_tree_id.clone(),
                mode: e.tangle.mode(),
                conflict_strategy: e.tangle.conflict_strategy(),
            })
            .collect()
    }

    /// Number of attached tangles.
    pub fn tangle_count(&self) -> usize {
        self.tangles.read().len()
    }
}

impl<T> Drop for Tree<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.ttl_cleanup_handle.write().take() {
            handle.stop();
            drop(handle);
        }
    }
}
