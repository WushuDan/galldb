use crate::error::Result;
use crate::model::Nutment;
use crate::sync::in_process::InProcessBranch;
use crate::sync::tangle::{SyncResult, Tangle};
use crate::tree::Tree;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::Arc;

/// Aggregate network statistics for a [`MeshCoordinator`].
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct MeshNetworkStats {
    pub topology: String,
    pub node_count: usize,
    pub link_count: usize,
    pub node_stats: Vec<MeshNodeStats>,
}

/// Per-node statistics within a mesh.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct MeshNodeStats {
    pub tree_id: String,
    pub stashed: u64,
    pub tossed: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
}

/// Describes the topology used to connect trees in a mesh.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeshTopology {
    /// Every tree syncs with every other tree.
    FullMesh,
    /// Each tree syncs with the next, forming a ring.
    Ring,
    /// One hub tree syncs with all spoke trees.
    Star { hub: usize },
}

/// Coordinates sync operations across multiple trees according to a
/// chosen topology.
pub struct MeshCoordinator<T> {
    trees: Vec<Arc<Tree<T>>>,
    topology: MeshTopology,
    tangles: Vec<Tangle<T>>,
}

impl<T> MeshCoordinator<T>
where
    T: Serialize + DeserializeOwned + Clone + Nutment + Send + Sync + 'static,
{
    /// Create a new mesh coordinator connecting the given trees according
    /// to the specified topology.
    pub fn new(trees: Vec<Arc<Tree<T>>>, topology: MeshTopology) -> Self {
        let mut tangles = Vec::new();

        match topology {
            MeshTopology::FullMesh => {
                for i in 0..trees.len() {
                    for j in (i + 1)..trees.len() {
                        // Branch from tree[i] -> tree[j]
                        let branch = InProcessBranch::new(trees[j].clone());
                        tangles.push(Tangle::new(branch));
                        // Branch from tree[j] -> tree[i]
                        let branch = InProcessBranch::new(trees[i].clone());
                        tangles.push(Tangle::new(branch));
                    }
                }
            }
            MeshTopology::Ring => {
                let n = trees.len();
                for i in 0..n {
                    let next = (i + 1) % n;
                    let branch = InProcessBranch::new(trees[next].clone());
                    tangles.push(Tangle::new(branch));
                }
            }
            MeshTopology::Star { hub } => {
                for (i, tree) in trees.iter().enumerate() {
                    if i != hub {
                        // Branch from hub -> spoke
                        let branch = InProcessBranch::new(tree.clone());
                        tangles.push(Tangle::new(branch));
                    }
                }
            }
        }

        Self {
            trees,
            topology,
            tangles,
        }
    }

    /// Run sync on every tangle in sequence, collecting the results.
    pub fn sync_all(&self) -> Result<Vec<SyncResult>> {
        let mut results = Vec::with_capacity(self.tangles.len());

        match self.topology {
            MeshTopology::FullMesh => {
                let mut tangle_idx = 0;
                for i in 0..self.trees.len() {
                    for _j in (i + 1)..self.trees.len() {
                        // Tangle from i -> j: sync with tree[i] as local
                        results.push(self.tangles[tangle_idx].sync(&self.trees[i])?);
                        tangle_idx += 1;
                        // Tangle from j -> i: sync with tree[j] as local
                        // (but we skip this since the bidirectional tangle already handles both directions)
                        // Actually, we need to sync the reverse tangle too
                        results.push(self.tangles[tangle_idx].sync(&self.trees[i])?);
                        tangle_idx += 1;
                    }
                }
            }
            MeshTopology::Ring => {
                for (i, tangle) in self.tangles.iter().enumerate() {
                    results.push(tangle.sync(&self.trees[i])?);
                }
            }
            MeshTopology::Star { hub } => {
                for tangle in &self.tangles {
                    results.push(tangle.sync(&self.trees[hub])?);
                }
            }
        }

        Ok(results)
    }

    /// Access the trees in this mesh.
    pub fn trees(&self) -> &[Arc<Tree<T>>] {
        &self.trees
    }

    /// Access the topology of this mesh.
    pub fn topology(&self) -> MeshTopology {
        self.topology
    }

    /// Number of configured tangles in this mesh.
    pub fn link_count(&self) -> usize {
        self.tangles.len()
    }

    /// Collect aggregate network statistics from all trees in this mesh.
    pub fn network_stats(&self) -> MeshNetworkStats {
        let topology = match self.topology {
            MeshTopology::FullMesh => "FullMesh".to_string(),
            MeshTopology::Ring => "Ring".to_string(),
            MeshTopology::Star { hub } => format!("Star(hub={})", hub),
        };
        let node_stats: Vec<MeshNodeStats> = self
            .trees
            .iter()
            .map(|tree| {
                let s = tree.stats();
                MeshNodeStats {
                    tree_id: tree.tree_id().to_string(),
                    stashed: s.stashed,
                    tossed: s.tossed,
                    cache_hits: s.cache_hits,
                    cache_misses: s.cache_misses,
                }
            })
            .collect();
        MeshNetworkStats {
            topology,
            node_count: self.trees.len(),
            link_count: self.tangles.len(),
            node_stats,
        }
    }

    /// Return planned directed links as `(source_index, target_index)`.
    pub fn planned_links(&self) -> Vec<(usize, usize)> {
        let mut links = Vec::new();
        match self.topology {
            MeshTopology::FullMesh => {
                for i in 0..self.trees.len() {
                    for j in (i + 1)..self.trees.len() {
                        links.push((i, j));
                        links.push((j, i));
                    }
                }
            }
            MeshTopology::Ring => {
                for i in 0..self.trees.len() {
                    links.push((i, (i + 1) % self.trees.len()));
                }
            }
            MeshTopology::Star { hub } => {
                for i in 0..self.trees.len() {
                    if i != hub {
                        links.push((hub, i));
                    }
                }
            }
        }
        links
    }
}
