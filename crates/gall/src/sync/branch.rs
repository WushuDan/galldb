use crate::error::Result;
use crate::metrics::BranchStats;
use crate::sync::leaf::Leaf;
use chrono::{DateTime, Utc};

/// Describes the capabilities of a sync branch implementation.
#[derive(Debug, Clone)]
pub struct BranchCapabilities {
    pub supports_delta_sync: bool,
    pub supports_batch_flush: bool,
    pub is_durable: bool,
    pub branch_type: &'static str,
}

impl Default for BranchCapabilities {
    fn default() -> Self {
        Self {
            supports_delta_sync: false,
            supports_batch_flush: false,
            is_durable: false,
            branch_type: "unknown",
        }
    }
}

/// A sync endpoint that can push changes to and pull changes from a
/// remote tree.
pub trait Branch<T>: Send + Sync {
    /// Push a single leaf (change) to the remote.
    fn try_push(&self, leaf: &Leaf<T>) -> Result<()>;

    /// Push multiple leaves in one operation.
    ///
    /// Default implementation falls back to repeated `try_push()` calls.
    fn try_push_batch(&self, leaves: &[Leaf<T>]) -> Result<()> {
        for leaf in leaves {
            self.try_push(leaf)?;
        }
        Ok(())
    }

    /// Delete a document on the remote.
    fn try_delete(&self, id: &str) -> Result<()>;

    /// Delete multiple documents in one operation.
    ///
    /// Default implementation falls back to repeated `try_delete()` calls.
    fn try_delete_batch(&self, ids: &[String]) -> Result<()> {
        for id in ids {
            self.try_delete(id)?;
        }
        Ok(())
    }

    /// Pull all changes from the remote.
    fn shake(&self) -> Result<Vec<Leaf<T>>>;

    /// Pull only changes newer than `since`. Default filters `shake()`.
    fn shake_since(&self, since: DateTime<Utc>) -> Result<Vec<Leaf<T>>> {
        let all = self.shake()?;
        Ok(all.into_iter().filter(|l| l.timestamp > since).collect())
    }

    fn stats(&self) -> BranchStats;

    /// Report the capabilities of this branch implementation.
    fn capabilities(&self) -> BranchCapabilities {
        BranchCapabilities::default()
    }

    /// Flush any buffered data. Called after a sync push phase completes.
    fn flush(&self) -> Result<()> {
        Ok(())
    }
}
