use crate::conflict::ConflictOutcome;
use crate::error::Result;
use crate::model::Nut;
use crate::sync::branch::Branch;
use crate::sync::leaf::{Leaf, LeafType};
use crate::sync::squabble::{Squabble, SquabbleResolution};
use crate::sync::squabble_journal::{SquabbleJournal, SquabbleRecord};
use crate::sync::SyncMode;
use crate::tree::Tree;
use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tracing::{debug, info, warn};

/// Configuration for batched push operations during sync.
#[derive(Debug, Clone)]
pub struct BatchConfig {
    /// Maximum number of leaves to accumulate before flushing.
    pub max_size: usize,
    /// Maximum time to wait before flushing a partial batch.
    pub flush_timeout: Duration,
}

impl Default for BatchConfig {
    fn default() -> Self {
        Self {
            max_size: 100,
            flush_timeout: Duration::from_secs(5),
        }
    }
}

/// Controls how conflicts are handled during the pull phase of sync.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ConflictStrategy {
    /// Current naive behavior — remote overwrites local, no squabble tracking.
    #[default]
    Overwrite,
    /// Skip remote when a local version exists; record a Squabble as KeptLocal.
    PreferLocal,
    /// Accept remote over local; record a Squabble as KeptRemote.
    PreferRemote,
    /// Delegate to the Tree's ConflictJudge; record a Squabble with the outcome.
    UseJudge,
}

/// Bidirectional sync wrapper that entangles two trees via a branch.
///
/// When `sync()` is called it:
/// 1. Pulls remote changes via `branch.shake()` and applies them locally.
/// 2. Pushes local changes to the remote via `branch.try_push()`.
pub struct Tangle<T> {
    branch: Box<dyn Branch<T>>,
    mode: SyncMode,
    conflict_strategy: ConflictStrategy,
    last_sync: Mutex<Option<DateTime<Utc>>>,
    batch_config: Option<BatchConfig>,
    journal: Option<Arc<SquabbleJournal>>,
}

impl<T> Tangle<T>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    pub fn new(branch: impl Branch<T> + 'static) -> Self {
        Self {
            branch: Box::new(branch),
            mode: SyncMode::Bidirectional,
            conflict_strategy: ConflictStrategy::default(),
            last_sync: Mutex::new(None),
            batch_config: None,
            journal: None,
        }
    }

    pub fn with_mode(mut self, mode: SyncMode) -> Self {
        self.mode = mode;
        self
    }

    pub fn with_conflict_strategy(mut self, strategy: ConflictStrategy) -> Self {
        self.conflict_strategy = strategy;
        self
    }

    pub fn mode(&self) -> SyncMode {
        self.mode
    }

    pub fn conflict_strategy(&self) -> ConflictStrategy {
        self.conflict_strategy
    }

    /// Configure batched push operations. When set, leaves are accumulated
    /// up to `max_size` before being pushed in a single batch call.
    pub fn with_batch_config(mut self, config: BatchConfig) -> Self {
        self.batch_config = Some(config);
        self
    }

    /// Returns the current batch configuration, if set.
    pub fn batch_config(&self) -> Option<&BatchConfig> {
        self.batch_config.as_ref()
    }

    /// Attach a squabble journal to record conflict details for undo support.
    pub fn with_journal(mut self, journal: Arc<SquabbleJournal>) -> Self {
        self.journal = Some(journal);
        self
    }

    /// Returns the attached squabble journal, if any.
    pub fn journal(&self) -> Option<&Arc<SquabbleJournal>> {
        self.journal.as_ref()
    }

    /// Returns the timestamp of the last completed sync, if any.
    pub fn last_sync(&self) -> Option<DateTime<Utc>> {
        *self.last_sync.lock()
    }

    /// Synchronise: pull remote -> apply locally, then push local ->
    /// remote. Uses delta sync when a watermark exists from a previous
    /// sync.
    pub fn sync(&self, local: &Tree<T>) -> Result<SyncResult> {
        debug!(mode = ?self.mode, strategy = ?self.conflict_strategy, "tangle sync start");
        let mut pulled = 0usize;
        let mut pushed = 0usize;
        let mut squabbles = Vec::new();
        let watermark = *self.last_sync.lock();
        let delta = watermark.is_some();

        // Pull
        if self.mode == SyncMode::Bidirectional || self.mode == SyncMode::PullOnly {
            let leaves = match watermark {
                Some(since) => self.branch.shake_since(since)?,
                None => self.branch.shake()?,
            };
            for leaf in &leaves {
                if leaf.should_skip(local.tree_id()) {
                    continue;
                }
                match leaf.leaf_type {
                    LeafType::Stash => {
                        if let Some(ref payload) = leaf.payload {
                            match self.conflict_strategy {
                                ConflictStrategy::Overwrite => {
                                    local.stash_with_id(&leaf.id, payload)?;
                                }
                                ConflictStrategy::PreferLocal => {
                                    if let Some(local_nut) = local.crack_nut(&leaf.id)? {
                                        let remote_nut = build_remote_nut(leaf, payload);
                                        let squabble = build_squabble(
                                            leaf,
                                            &local_nut,
                                            SquabbleResolution::KeptLocal,
                                        );
                                        debug!(id = %squabble.id, resolution = ?squabble.resolution, "conflict resolved");
                                        record_squabble(
                                            self.journal.as_ref(),
                                            &squabble,
                                            &local_nut,
                                            &remote_nut,
                                        );
                                        squabbles.push(squabble);
                                        // Skip — keep local.
                                    } else {
                                        local.stash_with_id(&leaf.id, payload)?;
                                    }
                                }
                                ConflictStrategy::PreferRemote => {
                                    if let Some(local_nut) = local.crack_nut(&leaf.id)? {
                                        let remote_nut = build_remote_nut(leaf, payload);
                                        let squabble = build_squabble(
                                            leaf,
                                            &local_nut,
                                            SquabbleResolution::KeptRemote,
                                        );
                                        debug!(id = %squabble.id, resolution = ?squabble.resolution, "conflict resolved");
                                        record_squabble(
                                            self.journal.as_ref(),
                                            &squabble,
                                            &local_nut,
                                            &remote_nut,
                                        );
                                        squabbles.push(squabble);
                                    }
                                    local.stash_with_id(&leaf.id, payload)?;
                                }
                                ConflictStrategy::UseJudge => {
                                    if let Some(local_nut) = local.crack_nut(&leaf.id)? {
                                        let remote_nut = build_remote_nut(leaf, payload);
                                        let outcome =
                                            local.resolve_conflict(&local_nut, &remote_nut);
                                        let resolution = match &outcome {
                                            ConflictOutcome::KeepLocal => {
                                                SquabbleResolution::KeptLocal
                                            }
                                            ConflictOutcome::KeepRemote => {
                                                SquabbleResolution::KeptRemote
                                            }
                                            ConflictOutcome::Merged(_) => {
                                                SquabbleResolution::Merged
                                            }
                                        };
                                        let squabble = build_squabble(leaf, &local_nut, resolution);
                                        debug!(id = %squabble.id, resolution = ?squabble.resolution, "conflict resolved");
                                        record_squabble(
                                            self.journal.as_ref(),
                                            &squabble,
                                            &local_nut,
                                            &remote_nut,
                                        );
                                        squabbles.push(squabble);
                                        match outcome {
                                            ConflictOutcome::KeepLocal => {}
                                            ConflictOutcome::KeepRemote => {
                                                local.stash_with_id(&leaf.id, payload)?;
                                            }
                                            ConflictOutcome::Merged(merged) => {
                                                local.stash_with_id(&leaf.id, &merged)?;
                                            }
                                        }
                                    } else {
                                        local.stash_with_id(&leaf.id, payload)?;
                                    }
                                }
                            }
                            pulled += 1;
                        }
                    }
                    LeafType::Toss => {
                        local.toss(&leaf.id)?;
                        pulled += 1;
                    }
                }
            }
        }

        // Push
        if self.mode == SyncMode::Bidirectional || self.mode == SyncMode::PushOnly {
            let ids = local.list_ids()?;
            let mut leaves = Vec::with_capacity(ids.len());
            for id in ids {
                if let Some(doc) = local.crack(&id)? {
                    leaves.push(Leaf::stash(id, doc, local.tree_id().to_string()));
                }
            }
            pushed = leaves.len();

            if !leaves.is_empty() {
                match &self.batch_config {
                    Some(cfg) => {
                        // Batched push: chunk leaves by max_size
                        for chunk in leaves.chunks(cfg.max_size) {
                            if chunk.len() > 1 && self.branch.capabilities().supports_batch_flush {
                                self.branch.try_push_batch(chunk)?;
                            } else {
                                for leaf in chunk {
                                    self.branch.try_push(leaf)?;
                                }
                            }
                        }
                    }
                    None => {
                        if self.branch.capabilities().supports_batch_flush && leaves.len() > 1 {
                            self.branch.try_push_batch(&leaves)?;
                        } else {
                            for leaf in &leaves {
                                self.branch.try_push(leaf)?;
                            }
                        }
                    }
                }
            }
            self.branch.flush()?;
        }

        // Update watermark.
        *self.last_sync.lock() = Some(Utc::now());

        info!(
            pulled,
            pushed,
            delta,
            squabbles = squabbles.len(),
            "tangle sync complete"
        );

        Ok(SyncResult {
            pulled,
            pushed,
            delta,
            squabbles,
        })
    }
}

#[derive(Debug, Clone)]
pub struct SyncResult {
    pub pulled: usize,
    pub pushed: usize,
    pub delta: bool,
    pub squabbles: Vec<Squabble>,
}

/// Configuration for automatic background sync.
#[derive(Debug, Clone)]
pub struct AutoSyncConfig {
    /// Interval between sync attempts.
    pub interval: Duration,
    /// Maximum consecutive errors before pausing. `None` disables the cap.
    pub max_consecutive_errors: Option<usize>,
    /// Duration to pause after hitting the error cap.
    pub error_pause: Duration,
}

impl Default for AutoSyncConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(30),
            max_consecutive_errors: Some(5),
            error_pause: Duration::from_secs(60),
        }
    }
}

/// Handle for a background auto-sync thread.
/// Signals the thread to stop when dropped.
pub struct AutoSyncHandle {
    shutdown: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl AutoSyncHandle {
    /// Signal the auto-sync thread to stop.
    pub fn stop(&self) {
        self.shutdown.store(true, Ordering::Relaxed);
    }

    /// Check whether the background thread is still running.
    pub fn is_running(&self) -> bool {
        !self.shutdown.load(Ordering::Relaxed)
    }
}

impl Drop for AutoSyncHandle {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

/// Build a `Nut<T>` from a sync leaf's fields for conflict resolution.
fn build_remote_nut<T: Clone>(leaf: &Leaf<T>, payload: &T) -> Nut<T> {
    Nut {
        id: leaf.id.as_str().into(),
        payload: payload.clone(),
        timestamp: leaf.timestamp,
        expires_at: None,
        version: leaf.version,
        origin_node_id: Some(leaf.origin_tree_id.clone()),
        hop_count: Some(leaf.hop_count),
    }
}

/// Build a `Squabble` record from a leaf and the local nut it conflicted with.
fn build_squabble<T>(
    leaf: &Leaf<T>,
    local_nut: &Nut<T>,
    resolution: SquabbleResolution,
) -> Squabble {
    Squabble {
        id: leaf.id.as_str().into(),
        local_version: local_nut.version,
        remote_version: leaf.version,
        local_timestamp: local_nut.timestamp,
        remote_timestamp: leaf.timestamp,
        resolution,
        resolved_at: Utc::now(),
    }
}

/// Record a squabble in the journal if one is attached.
fn record_squabble<T: Serialize>(
    journal: Option<&Arc<SquabbleJournal>>,
    squabble: &Squabble,
    local_nut: &Nut<T>,
    remote_nut: &Nut<T>,
) {
    if let Some(journal) = journal {
        journal.record(SquabbleRecord {
            squabble: squabble.clone(),
            local_bytes: serde_json::to_vec(local_nut).unwrap_or_default(),
            remote_bytes: serde_json::to_vec(remote_nut).unwrap_or_default(),
        });
    }
}

/// Start a background thread that periodically calls `tangle.sync(&tree)`.
///
/// The thread sleeps in 250ms steps so it can respond to shutdown promptly.
/// Consecutive errors are tracked; if `max_consecutive_errors` is hit the
/// thread pauses for `error_pause` before resuming.
pub fn start_auto_sync<T>(
    tangle: Arc<Tangle<T>>,
    tree: Arc<Tree<T>>,
    config: AutoSyncConfig,
) -> AutoSyncHandle
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_clone = shutdown.clone();

    let thread = thread::spawn(move || {
        let mut consecutive_errors = 0usize;
        info!(
            interval_ms = config.interval.as_millis(),
            "auto-sync started"
        );

        loop {
            // Sleep in 250ms steps for responsive shutdown.
            let steps = (config.interval.as_millis() / 250).max(1) as u64;
            for _ in 0..steps {
                if shutdown_clone.load(Ordering::Relaxed) {
                    info!("auto-sync shutting down");
                    return;
                }
                thread::sleep(Duration::from_millis(250));
            }

            if shutdown_clone.load(Ordering::Relaxed) {
                info!("auto-sync shutting down");
                return;
            }

            match tangle.sync(&tree) {
                Ok(result) => {
                    consecutive_errors = 0;
                    debug!(
                        pulled = result.pulled,
                        pushed = result.pushed,
                        "auto-sync cycle complete"
                    );
                }
                Err(e) => {
                    consecutive_errors += 1;
                    warn!(
                        error = %e,
                        consecutive_errors,
                        "auto-sync error"
                    );

                    if let Some(max) = config.max_consecutive_errors {
                        if consecutive_errors >= max {
                            warn!(
                                pause_ms = config.error_pause.as_millis(),
                                "auto-sync pausing after too many errors"
                            );
                            let pause_steps = (config.error_pause.as_millis() / 250).max(1) as u64;
                            for _ in 0..pause_steps {
                                if shutdown_clone.load(Ordering::Relaxed) {
                                    return;
                                }
                                thread::sleep(Duration::from_millis(250));
                            }
                            consecutive_errors = 0;
                        }
                    }
                }
            }
        }
    });

    AutoSyncHandle {
        shutdown,
        thread: Some(thread),
    }
}
