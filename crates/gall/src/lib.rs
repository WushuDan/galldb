#![forbid(unsafe_code)]

#[cfg(feature = "async")]
pub mod async_trunk;
pub mod backends;
pub mod builder;
pub mod cache;
pub mod compression;
pub mod conflict;
pub mod encryption;
pub mod error;
pub mod events;
pub mod grove;
pub mod indexing;
pub mod metrics;
pub mod middleware;
pub mod model;
pub mod nursery;
pub mod policy;
pub mod query;
#[cfg(feature = "async")]
pub mod runtime;
pub mod serializer;
pub mod sync;
pub mod transaction;
pub mod tree;
pub mod trunk;

pub mod prelude {
    // Async trunk
    #[cfg(feature = "async")]
    pub use crate::async_trunk::{AsyncTrunk, AsyncTrunkAdapter, SyncTrunkAdapter};
    #[cfg(feature = "async")]
    pub use crate::runtime::BlockingRuntime;

    // Backends
    pub use crate::backends::btree::BTreeTrunk;
    pub use crate::backends::cached::{CachedTrunk, CachedTrunkConfig};
    pub use crate::backends::docstore::DocStoreTrunk;
    pub use crate::backends::file::FileTrunk;
    #[cfg(feature = "git")]
    pub use crate::backends::git::{DefaultGitProvider, GitProvider, GitRemoteConfig, GitTrunk};
    pub use crate::backends::memory::MemoryTrunk;
    pub use crate::backends::nearfar::{NearFarStats, NearFarTrunk, WriteStrategy};
    pub use crate::backends::resilient::{
        CircuitBreakerConfig, CircuitBreakerState, ResilienceStats, ResilientTrunk, RetryConfig,
        RetryStrategy,
    };

    // Builder
    pub use crate::builder::{DefaultProfile, TreeBuilder};

    // Cache
    pub use crate::cache::{CacheStats, CacheStrategy, LruCacheStats, LruStrategy, NoEviction};

    // Compression
    #[cfg(feature = "brotli-compression")]
    pub use crate::compression::BrotliProvider;
    #[cfg(feature = "compression")]
    pub use crate::compression::GzipProvider;
    pub use crate::compression::{CompressionProvider, CompressionRoot, NoCompression};

    // Conflict
    pub use crate::conflict::{
        ConflictJudge, ConflictOutcome, LocalWinsJudge, RemoteWinsJudge, TimestampJudge,
        VersionJudge,
    };

    // Encryption
    #[cfg(feature = "encryption")]
    pub use crate::encryption::AesGcmProvider;
    pub use crate::encryption::{EncryptionProvider, EncryptionRoot};

    // Errors
    pub use crate::error::{Error, Result};

    // Events
    pub use crate::events::{
        BufferedSubscription, ChangeType, FilteredSubscription, SampledSubscription,
        ThrottledSubscription, TreeChange,
    };

    // Grove
    pub use crate::grove::{Grove, SyncOverview};

    // Indexing
    pub use crate::indexing::composite::{CompositeIndex, CompositeKey};
    pub use crate::indexing::computed::ComputedIndex;
    pub use crate::indexing::identity::IdentityIndex;
    pub use crate::indexing::scalar::{CaseInsensitiveScalarIndex, ScalarIndex};
    pub use crate::indexing::text::{SimpleTokenizer, TextIndex, Tokenizer};
    pub use crate::indexing::timeseries::TimeSeriesIndex;
    pub use crate::indexing::{Index, IndexState, IndexStats, IndexType};

    // Metrics
    pub use crate::metrics::{
        BranchStats, GroveStats, LatencyHistogram, MetricsCollector, MetricsSnapshot,
        OperationTiming, TreeMetricsExport,
    };

    // Middleware
    pub use crate::middleware::{
        BytesRoot, PipelineMetrics, PipelineStageMetrics, RootCtx, RootPipeline, RootSignature,
        SuffixRoot, TypedMiddleware,
    };

    // Model
    pub use crate::model::{DocId, Nut, Nutment};

    // Nursery
    pub use crate::nursery::{ConfigDefault, Nursery, TrunkFactory, TrunkMetadata};

    // Policy
    pub use crate::policy::bytes_policy::PolicyRoot;
    pub use crate::policy::tags::{PolicyTaggable, TagAccessRule};
    pub use crate::policy::ttl::{HasTtl, MaxTtlRule};
    pub use crate::policy::{
        PolicyAction, PolicyContext, PolicyDecision, PolicyEngine, PolicyRule, PolicyViolation,
        RedactionRule, ViolationLog, ViolationRecord,
    };

    // Query
    pub use crate::query::builder::QueryBuilder;
    pub use crate::query::scan::{IndexScanQuery, ScanQuery};
    pub use crate::query::{QueryCost, QueryPlan, QueryPlanCandidate, QueryStrategy};

    // Serializer
    pub use crate::serializer::{JsonSerializer, Serializer, SerializerKind};

    // Sync
    pub use crate::sync::audit::{AuditBranch, AuditEntry};
    #[cfg(feature = "discovery")]
    pub use crate::sync::auto_entangle::{
        start_auto_entangle, AutoEntangleConfig, AutoEntangleHandle, PeerConnectFn,
        PeerDisconnectFn,
    };
    pub use crate::sync::branch::{Branch, BranchCapabilities};
    #[cfg(feature = "discovery")]
    pub use crate::sync::discovery::{
        discover_peers_for, start_discovery, start_discovery_listener, AutoConnectMonitor,
        DiscoveryConfig, DiscoveryHandle, DiscoveryMessage, DiscoveryNode, DiscoveryRegistry,
        PeerEvent,
    };
    #[cfg(feature = "http-sync")]
    pub use crate::sync::http::HttpBranch;
    pub use crate::sync::in_process::InProcessBranch;
    pub use crate::sync::leaf::{Leaf, LeafType};
    pub use crate::sync::leaf_dedup::{LeafDedupCache, LeafId};
    pub use crate::sync::mesh::{MeshCoordinator, MeshNetworkStats, MeshNodeStats, MeshTopology};
    pub use crate::sync::metrics_branch::{MetricsBranch, MetricsBranchSnapshot};
    pub use crate::sync::squabble::{Squabble, SquabbleResolution};
    pub use crate::sync::squabble_journal::{SquabbleJournal, SquabbleRecord};
    pub use crate::sync::tangle::{
        start_auto_sync, AutoSyncConfig, AutoSyncHandle, BatchConfig, ConflictStrategy, SyncResult,
        Tangle,
    };
    pub use crate::sync::tangle_handle::{TangleConfig, TangleId, TangleInfo};
    pub use crate::sync::SyncMode;

    // Transaction
    pub use crate::transaction::{TransactionResult, TreeTransaction};

    // Tree
    pub use crate::tree::{
        CacheWriteStrategy, PropagationErrorPolicy, Subscription, Tree, TreeConfig, TreeStats,
        TtlCleanupHandle,
    };

    // Trunk
    pub use crate::trunk::{ChangeRecord, ChangeSet, Trunk, TrunkCapabilities};

    // Derive macro
    pub use gall_macros::Nutment as DeriveNutment;
}
