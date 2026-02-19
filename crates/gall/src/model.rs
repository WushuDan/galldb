use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Interned document ID. Cheap to clone (Arc pointer copy) and
/// deref-coerces to `&str` for transparent use in string-expecting APIs.
pub type DocId = Arc<str>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Nut<T> {
    pub id: DocId,
    pub payload: T,
    pub timestamp: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub version: u32,
    /// The node/tree ID where this write originally came from (sync origin).
    #[serde(default)]
    pub origin_node_id: Option<String>,
    /// Number of hops this data has traversed through the sync mesh.
    #[serde(default)]
    pub hop_count: Option<u32>,
}

pub trait Nutment {
    fn id(&self) -> &str;
}
