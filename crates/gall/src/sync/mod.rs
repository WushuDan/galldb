pub mod audit;
#[cfg(feature = "discovery")]
pub mod auto_entangle;
pub mod branch;
#[cfg(feature = "discovery")]
pub mod discovery;
#[cfg(feature = "http-sync")]
pub mod http;
pub mod in_process;
pub mod leaf;
pub mod leaf_dedup;
pub mod mesh;
pub mod metrics_branch;
pub mod squabble;
pub mod squabble_journal;
pub mod tangle;
pub mod tangle_handle;

/// Controls how a sync endpoint pushes/pulls data.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SyncMode {
    #[default]
    Bidirectional,
    PushOnly,
    PullOnly,
    Disabled,
}
