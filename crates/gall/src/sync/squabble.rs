use crate::model::DocId;
use chrono::{DateTime, Utc};

/// Record of a conflict detected and resolved during sync.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Squabble {
    pub id: DocId,
    pub local_version: u32,
    pub remote_version: u32,
    pub local_timestamp: DateTime<Utc>,
    pub remote_timestamp: DateTime<Utc>,
    pub resolution: SquabbleResolution,
    pub resolved_at: DateTime<Utc>,
}

/// How a sync conflict was resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SquabbleResolution {
    KeptLocal,
    KeptRemote,
    Merged,
    Overwritten,
}
