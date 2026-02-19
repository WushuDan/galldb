use crate::sync::squabble_journal::SquabbleJournal;
use crate::sync::tangle::{BatchConfig, ConflictStrategy, Tangle};
use crate::sync::SyncMode;
use parking_lot::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static NEXT_TANGLE_ID: AtomicU64 = AtomicU64::new(1);

/// Opaque handle identifying a tangle attached to a tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TangleId(u64);

impl TangleId {
    pub(crate) fn next() -> Self {
        Self(NEXT_TANGLE_ID.fetch_add(1, Ordering::Relaxed))
    }
}

impl std::fmt::Display for TangleId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TangleId({})", self.0)
    }
}

/// Configuration for creating a tangle via [`Tree::entangle_with`].
#[derive(Clone)]
pub struct TangleConfig {
    pub mode: SyncMode,
    pub conflict_strategy: ConflictStrategy,
    pub batch_config: Option<BatchConfig>,
    pub journal: Option<Arc<SquabbleJournal>>,
}

impl std::fmt::Debug for TangleConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TangleConfig")
            .field("mode", &self.mode)
            .field("conflict_strategy", &self.conflict_strategy)
            .field("batch_config", &self.batch_config)
            .field("journal", &self.journal.as_ref().map(|_| "..."))
            .finish()
    }
}

impl Default for TangleConfig {
    fn default() -> Self {
        Self {
            mode: SyncMode::Bidirectional,
            conflict_strategy: ConflictStrategy::Overwrite,
            batch_config: None,
            journal: None,
        }
    }
}

/// Read-only metadata about an attached tangle.
#[derive(Debug, Clone)]
pub struct TangleInfo {
    pub tangle_id: TangleId,
    pub target_tree_id: String,
    pub mode: SyncMode,
    pub conflict_strategy: ConflictStrategy,
}

/// Internal storage for an attached tangle.
pub(crate) struct TangleEntry<T> {
    pub id: TangleId,
    pub target_tree_id: String,
    pub tangle: Tangle<T>,
    #[allow(dead_code)]
    pub target: Arc<crate::tree::Tree<T>>,
}

/// Thread-safe registry of tangles attached to a tree.
pub(crate) type TangleRegistry<T> = Arc<RwLock<Vec<TangleEntry<T>>>>;

pub(crate) fn new_tangle_registry<T>() -> TangleRegistry<T> {
    Arc::new(RwLock::new(Vec::new()))
}
