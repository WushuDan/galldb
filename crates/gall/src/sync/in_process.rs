use crate::error::Result;
use crate::metrics::{BranchStats, BranchStatsAtomic};
use crate::model::Nutment;
use crate::sync::branch::{Branch, BranchCapabilities};
use crate::sync::leaf::Leaf;
use crate::tree::Tree;
use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::Arc;

/// In-process branch that syncs directly to another `Tree<T>` in the
/// same process — no HTTP, no serialization overhead.
pub struct InProcessBranch<T> {
    remote: Arc<Tree<T>>,
    stats: BranchStatsAtomic,
}

impl<T> InProcessBranch<T> {
    pub fn new(remote: Arc<Tree<T>>) -> Self {
        Self {
            remote,
            stats: BranchStatsAtomic::default(),
        }
    }
}

impl<T> Branch<T> for InProcessBranch<T>
where
    T: Serialize + DeserializeOwned + Clone + Nutment + Send + Sync + 'static,
{
    fn try_push(&self, leaf: &Leaf<T>) -> Result<()> {
        if leaf.should_skip(self.remote.tree_id()) {
            return Ok(());
        }

        self.remote.apply_leaf(leaf)?;
        self.stats.inc_pushed();
        Ok(())
    }

    fn try_push_batch(&self, leaves: &[Leaf<T>]) -> Result<()> {
        if leaves.is_empty() {
            return Ok(());
        }

        let mut pushed = 0u64;
        for leaf in leaves {
            if leaf.should_skip(self.remote.tree_id()) {
                continue;
            }
            self.remote.apply_leaf(leaf)?;
            pushed += 1;
        }
        self.stats.inc_pushed_by(pushed);
        self.stats.inc_batch_push();
        Ok(())
    }

    fn try_delete(&self, id: &str) -> Result<()> {
        self.remote.toss(id)?;
        self.stats.inc_pushed();
        Ok(())
    }

    fn try_delete_batch(&self, ids: &[String]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }

        for id in ids {
            self.remote.toss(id)?;
        }
        self.stats.inc_pushed_by(ids.len() as u64);
        self.stats.inc_batch_delete();
        Ok(())
    }

    fn shake(&self) -> Result<Vec<Leaf<T>>> {
        // Pull all documents from the remote tree.
        let ids = self.remote.list_ids()?;
        let mut leaves = Vec::new();
        for id in ids {
            if let Some(doc) = self.remote.crack(&id)? {
                leaves.push(Leaf::stash(id, doc, self.remote.tree_id().to_string()));
                self.stats.inc_pulled();
            }
        }
        Ok(leaves)
    }

    fn shake_since(&self, since: DateTime<Utc>) -> Result<Vec<Leaf<T>>> {
        let ids = self.remote.list_ids()?;
        let mut leaves = Vec::new();
        for id in ids {
            if let Some(nut) = self.remote.crack_nut(&id)? {
                if nut.timestamp > since {
                    leaves.push(Leaf::stash(
                        id,
                        nut.payload,
                        self.remote.tree_id().to_string(),
                    ));
                    self.stats.inc_pulled();
                }
            }
        }
        Ok(leaves)
    }

    fn stats(&self) -> BranchStats {
        self.stats.snapshot()
    }

    fn capabilities(&self) -> BranchCapabilities {
        BranchCapabilities {
            supports_delta_sync: true,
            supports_batch_flush: true,
            is_durable: false,
            branch_type: "InProcess",
        }
    }
}
