use crate::error::Result;
use crate::metrics::BranchStats;
use crate::sync::branch::{Branch, BranchCapabilities};
use crate::sync::leaf::Leaf;
use chrono::{DateTime, Utc};
use parking_lot::RwLock;
use std::collections::VecDeque;

/// A record of a single sync operation observed by the audit branch.
#[derive(Debug, Clone)]
pub struct AuditEntry {
    pub timestamp: DateTime<Utc>,
    pub operation: String,
    pub document_id: String,
    pub hop_count: u32,
    pub origin_tree_id: String,
}

/// A branch that records all sync operations for audit purposes.
/// Does NOT propagate changes -- purely observational.
pub struct AuditBranch {
    entries: RwLock<VecDeque<AuditEntry>>,
    max_entries: usize,
}

impl AuditBranch {
    /// Create a new audit branch with the given maximum number of entries.
    /// When more entries arrive, the oldest are evicted.
    pub fn new(max_entries: usize) -> Self {
        Self {
            entries: RwLock::new(VecDeque::new()),
            max_entries,
        }
    }

    /// Return a clone of all entries.
    pub fn entries(&self) -> Vec<AuditEntry> {
        self.entries.read().iter().cloned().collect()
    }

    /// Return all entries with a timestamp after `since`.
    pub fn entries_since(&self, since: DateTime<Utc>) -> Vec<AuditEntry> {
        self.entries
            .read()
            .iter()
            .filter(|e| e.timestamp > since)
            .cloned()
            .collect()
    }

    /// Clear all recorded entries.
    pub fn clear(&self) {
        self.entries.write().clear();
    }

    fn record(&self, operation: &str, id: &str, hop_count: u32, origin_tree_id: &str) {
        let entry = AuditEntry {
            timestamp: Utc::now(),
            operation: operation.to_string(),
            document_id: id.to_string(),
            hop_count,
            origin_tree_id: origin_tree_id.to_string(),
        };
        let mut entries = self.entries.write();
        entries.push_front(entry);
        while entries.len() > self.max_entries {
            entries.pop_back();
        }
    }
}

impl<T: Send + Sync + 'static> Branch<T> for AuditBranch {
    fn try_push(&self, leaf: &Leaf<T>) -> Result<()> {
        self.record("push", &leaf.id, leaf.hop_count, &leaf.origin_tree_id);
        Ok(())
    }

    fn try_delete(&self, id: &str) -> Result<()> {
        self.record("delete", id, 0, "");
        Ok(())
    }

    fn shake(&self) -> Result<Vec<Leaf<T>>> {
        Ok(Vec::new())
    }

    fn stats(&self) -> BranchStats {
        BranchStats {
            pushed: self.entries.read().len() as u64,
            ..Default::default()
        }
    }

    fn capabilities(&self) -> BranchCapabilities {
        BranchCapabilities {
            supports_delta_sync: false,
            supports_batch_flush: false,
            is_durable: false,
            branch_type: "Audit",
        }
    }
}
