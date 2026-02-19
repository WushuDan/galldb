use crate::backends::btree::BTreeTrunk;
use crate::backends::docstore::DocStoreTrunk;
use crate::backends::file::{default_data_dir, FileTrunk};
use crate::backends::memory::MemoryTrunk;
use crate::cache::{CacheStrategy, LruStrategy, NoEviction, DEFAULT_LRU_CACHE_SIZE};
use crate::compression::{CompressionProvider, CompressionRoot};
use crate::conflict::{ConflictJudge, TimestampJudge};
use crate::encryption::{EncryptionProvider, EncryptionRoot};
use crate::error::Result;
use crate::indexing::Index;
use crate::metrics::MetricsCollector;
use crate::middleware::{BytesRoot, TypedMiddleware};
use crate::serializer::SerializerKind;
use crate::sync::squabble_journal::SquabbleJournal;
use crate::tree::CacheWriteStrategy;
use crate::tree::{Tree, TreeConfig};
use crate::trunk::Trunk;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// Compatibility toggle: when truthy, force legacy defaults.
pub const LEGACY_DEFAULTS_ENV: &str = "GALL_LEGACY_DEFAULTS";
/// Explicit profile selector (`legacy` or `durable-local`).
pub const DEFAULT_PROFILE_ENV: &str = "GALL_DEFAULT_PROFILE";

/// Default runtime profile applied when explicit trunk/cache choices are not set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefaultProfile {
    /// Legacy behavior: in-memory trunk + no eviction cache.
    Legacy,
    /// Durable local behavior: file trunk + default LRU cache.
    DurableLocal,
}

impl DefaultProfile {
    pub fn from_env() -> Self {
        if env_truthy(LEGACY_DEFAULTS_ENV) {
            return Self::Legacy;
        }
        match std::env::var(DEFAULT_PROFILE_ENV) {
            Ok(v) if v.eq_ignore_ascii_case("legacy") => Self::Legacy,
            Ok(v) if v.eq_ignore_ascii_case("durable-local") => Self::DurableLocal,
            _ => Self::DurableLocal,
        }
    }
}

impl Default for DefaultProfile {
    fn default() -> Self {
        Self::from_env()
    }
}

fn env_truthy(name: &str) -> bool {
    matches!(
        std::env::var(name).ok().as_deref(),
        Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("YES") | Some("on")
    )
}

/// Fluent builder for constructing a [`Tree`].
///
/// ```ignore
/// let tree = TreeBuilder::<User>::new("users")
///     .with_trunk(FileTrunk::new("data", "users")?)
///     .with_lru_cache(1000)
///     .with_compression(GzipProvider::default_level())
///     .sprout()?;
/// ```
pub struct TreeBuilder<T> {
    config: TreeConfig,
    default_profile: DefaultProfile,
    trunk: Option<Box<dyn Trunk>>,
    serializer: SerializerKind,
    typed_middleware: Vec<Box<dyn TypedMiddleware<T>>>,
    bytes_roots: Vec<Box<dyn BytesRoot>>,
    indexes: Vec<Box<dyn Index<T>>>,
    cache_strategy: Option<Box<dyn CacheStrategy>>,
    conflict_judge: Option<Box<dyn ConflictJudge<T>>>,
    metrics_collector: Option<Arc<MetricsCollector>>,
    cache_write_strategy: CacheWriteStrategy,
    squabble_journal: Option<Arc<SquabbleJournal>>,
    leaf_dedup_size: Option<usize>,
}

impl<T> TreeBuilder<T>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    pub fn new(collection: impl Into<String>) -> Self {
        let collection = collection.into();
        Self {
            config: TreeConfig {
                tree_id: collection.clone(),
                collection,
                ..Default::default()
            },
            default_profile: DefaultProfile::default(),
            trunk: None,
            serializer: SerializerKind::default(),
            typed_middleware: Vec::new(),
            bytes_roots: Vec::new(),
            indexes: Vec::new(),
            cache_strategy: None,
            conflict_judge: None,
            metrics_collector: None,
            cache_write_strategy: CacheWriteStrategy::WriteThrough,
            squabble_journal: None,
            leaf_dedup_size: None,
        }
    }

    pub fn tree_id(mut self, id: impl Into<String>) -> Self {
        self.config.tree_id = id.into();
        self
    }

    /// Set the default profile used when trunk/cache are not explicitly configured.
    pub fn with_default_profile(mut self, profile: DefaultProfile) -> Self {
        self.default_profile = profile;
        self
    }

    /// Use legacy defaults (in-memory + no-eviction cache).
    pub fn legacy_defaults(self) -> Self {
        self.with_default_profile(DefaultProfile::Legacy)
    }

    /// Use durable-local defaults (file backend + LRU cache).
    pub fn durable_local_defaults(self) -> Self {
        self.with_default_profile(DefaultProfile::DurableLocal)
    }

    pub fn with_trunk(mut self, trunk: impl Trunk + 'static) -> Self {
        self.trunk = Some(Box::new(trunk));
        self
    }

    pub fn with_boxed_trunk(mut self, trunk: Box<dyn Trunk>) -> Self {
        self.trunk = Some(trunk);
        self
    }

    pub fn in_memory(mut self) -> Self {
        self.trunk = Some(Box::new(MemoryTrunk::new()));
        self
    }

    /// Use a [`FileTrunk`] rooted at `base_dir`.
    ///
    /// The collection name is taken from the builder so it need not be
    /// repeated.  The directory is created automatically.
    pub fn with_file(mut self, base_dir: impl Into<PathBuf>) -> Result<Self> {
        let base_dir = base_dir.into();
        std::fs::create_dir_all(&base_dir)?;
        self.trunk = Some(Box::new(FileTrunk::new(
            &base_dir,
            &self.config.collection,
        )?));
        Ok(self)
    }

    /// Use a persistent [`BTreeTrunk`] backed by a file at `path`.
    ///
    /// The parent directory is created automatically.
    pub fn with_btree(mut self, path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        self.trunk = Some(Box::new(BTreeTrunk::persistent(&path)?));
        Ok(self)
    }

    /// Use a [`DocStoreTrunk`] rooted at `base_dir`.
    ///
    /// The collection name is taken from the builder so it need not be
    /// repeated.  The directory is created automatically.
    pub fn with_docstore(mut self, base_dir: impl Into<PathBuf>) -> Result<Self> {
        let base_dir = base_dir.into();
        self.trunk = Some(Box::new(DocStoreTrunk::new(
            &base_dir,
            &self.config.collection,
        )?));
        Ok(self)
    }

    /// Convenience alias for [`with_file`](Self::with_file).
    ///
    /// Uses `FileTrunk` as the default durable backend.
    pub fn durable(self, base_dir: impl Into<PathBuf>) -> Result<Self> {
        self.with_file(base_dir)
    }

    /// Create trunk from the default nursery (built-in factories only).
    pub fn with_trunk_from_nursery(
        mut self,
        trunk_id: &str,
        config: &std::collections::HashMap<String, String>,
    ) -> Result<Self> {
        let nursery = crate::nursery::Nursery::with_builtins();
        let trunk = nursery.create(trunk_id, &self.config.collection, config)?;
        self.trunk = Some(trunk);
        Ok(self)
    }

    /// Create trunk from a caller-supplied nursery (supports custom factories).
    pub fn with_trunk_from(
        mut self,
        nursery: &crate::nursery::Nursery,
        trunk_id: &str,
        config: &std::collections::HashMap<String, String>,
    ) -> Result<Self> {
        let trunk = nursery.create(trunk_id, &self.config.collection, config)?;
        self.trunk = Some(trunk);
        Ok(self)
    }

    /// Use a [`GitTrunk`](crate::backends::git::GitTrunk) at the given repo path.
    #[cfg(feature = "git")]
    pub fn with_git_storage(
        mut self,
        repo_path: impl Into<std::path::PathBuf>,
        author_name: impl Into<String>,
        author_email: impl Into<String>,
    ) -> Result<Self> {
        let trunk = crate::backends::git::GitTrunk::new(
            repo_path,
            &self.config.collection,
            author_name,
            author_email,
        )?;
        self.trunk = Some(Box::new(trunk));
        Ok(self)
    }

    pub fn with_serializer(mut self, kind: SerializerKind) -> Self {
        self.serializer = kind;
        self
    }

    pub fn with_compression(mut self, provider: impl CompressionProvider + 'static) -> Self {
        self.bytes_roots
            .push(Box::new(CompressionRoot::new(provider)));
        self
    }

    pub fn with_encryption(mut self, provider: impl EncryptionProvider + 'static) -> Self {
        self.bytes_roots
            .push(Box::new(EncryptionRoot::new(provider)));
        self
    }

    pub fn add_bytes_root(mut self, root: impl BytesRoot + 'static) -> Self {
        self.bytes_roots.push(Box::new(root));
        self
    }

    pub fn add_typed_middleware(mut self, mw: impl TypedMiddleware<T> + 'static) -> Self {
        self.typed_middleware.push(Box::new(mw));
        self
    }

    pub fn add_index(mut self, index: impl Index<T> + 'static) -> Self {
        self.indexes.push(Box::new(index));
        self
    }

    pub fn with_lru_cache(mut self, max_size: usize) -> Self {
        self.cache_strategy = Some(Box::new(LruStrategy::new(max_size)));
        self
    }

    pub fn with_cache_strategy(mut self, strategy: impl CacheStrategy + 'static) -> Self {
        self.cache_strategy = Some(Box::new(strategy));
        self
    }

    pub fn with_conflict_judge(mut self, judge: impl ConflictJudge<T> + 'static) -> Self {
        self.conflict_judge = Some(Box::new(judge));
        self
    }

    pub fn ttl_enabled(mut self, enabled: bool) -> Self {
        self.config.ttl_enforcement_enabled = enabled;
        self
    }

    /// Enable/disable automatic background TTL cleanup.
    pub fn ttl_auto_cleanup(mut self, enabled: bool) -> Self {
        self.config.ttl_auto_cleanup_enabled = enabled;
        self
    }

    /// Configure the background TTL cleanup interval.
    pub fn ttl_cleanup_interval(mut self, interval: Duration) -> Self {
        self.config.cleanup_interval = interval;
        self
    }

    /// Configure the cache write strategy (WriteThrough or WriteAround).
    pub fn with_cache_write_strategy(mut self, strategy: CacheWriteStrategy) -> Self {
        self.cache_write_strategy = strategy;
        self
    }

    pub fn with_metrics_collector(mut self, collector: Arc<MetricsCollector>) -> Self {
        self.metrics_collector = Some(collector);
        self
    }

    pub fn with_squabble_journal(mut self, journal: Arc<SquabbleJournal>) -> Self {
        self.squabble_journal = Some(journal);
        self
    }

    /// Enable leaf dedup cache with the given maximum capacity.
    pub fn with_leaf_dedup(mut self, max_entries: usize) -> Self {
        self.leaf_dedup_size = Some(max_entries);
        self
    }

    /// Build the tree using the active default profile when no explicit
    /// trunk/cache strategy was configured.
    pub fn sprout(self) -> Result<Tree<T>> {
        let ttl_enabled = self.config.ttl_enforcement_enabled;
        let ttl_auto_cleanup_enabled = self.config.ttl_auto_cleanup_enabled;
        let cleanup_interval = self.config.cleanup_interval;
        let profile = self.default_profile;
        let collection = self.config.collection.clone();

        let trunk: Box<dyn Trunk> = match self.trunk {
            Some(t) => t,
            None => match profile {
                DefaultProfile::Legacy => Box::new(MemoryTrunk::new()),
                DefaultProfile::DurableLocal => {
                    let base_dir = default_data_dir();
                    std::fs::create_dir_all(&base_dir)?;
                    Box::new(FileTrunk::new(base_dir, collection)?)
                }
            },
        };

        let cache_strategy: Box<dyn CacheStrategy> = match self.cache_strategy {
            Some(s) => s,
            None => match profile {
                DefaultProfile::Legacy => Box::new(NoEviction),
                DefaultProfile::DurableLocal => Box::new(LruStrategy::new(DEFAULT_LRU_CACHE_SIZE)),
            },
        };

        let conflict_judge: Box<dyn ConflictJudge<T>> = self
            .conflict_judge
            .unwrap_or_else(|| Box::new(TimestampJudge));

        let mut tree = Tree::new_with_options(
            self.config,
            trunk,
            self.serializer,
            self.typed_middleware,
            self.bytes_roots,
            self.indexes,
            cache_strategy,
            conflict_judge,
            self.metrics_collector,
        )?;

        tree.set_cache_write_strategy(self.cache_write_strategy);

        if let Some(journal) = self.squabble_journal {
            tree.set_squabble_journal(journal);
        }

        if let Some(max) = self.leaf_dedup_size {
            tree.set_leaf_dedup(Arc::new(crate::sync::leaf_dedup::LeafDedupCache::new(max)));
        }

        if ttl_enabled && ttl_auto_cleanup_enabled {
            tree.ensure_ttl_cleanup_running(cleanup_interval);
        }

        Ok(tree)
    }

    /// Build the tree wrapped in an `Arc` — convenient for tangle-based sync.
    pub fn sprout_arc(self) -> Result<Arc<Tree<T>>> {
        Ok(Arc::new(self.sprout()?))
    }
}
