use crate::error::{Error, Result};
use crate::metrics::GroveStats;
use crate::model::Nutment;
use crate::sync::in_process::InProcessBranch;
use crate::sync::tangle::{ConflictStrategy, SyncResult, Tangle};
use crate::tree::{Tree, TreeStats};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

type StashFn = Box<dyn Fn(&str, &[u8]) -> Result<()> + Send + Sync>;
type CrackFn = Box<dyn Fn(&str) -> Result<Option<Vec<u8>>> + Send + Sync>;
type TossFn = Box<dyn Fn(&str) -> Result<()> + Send + Sync>;

/// Type-erased handle stored inside the Grove.
///
/// We keep both the `Arc<dyn Any>` (for downcasting) and small
/// closures that can extract stats and perform CRUD without knowing `T`.
struct TreeSlot {
    tree: Arc<dyn Any + Send + Sync>,
    stats_fn: Box<dyn Fn() -> TreeStats + Send + Sync>,
    stash_fn: StashFn,
    crack_fn: CrackFn,
    toss_fn: TossFn,
}

/// Type-erased sync link between two trees.
///
/// The closure captures the typed `Tangle<T>` and both `Arc<Tree<T>>`
/// references, allowing `sync_all()` to run without knowing `T`.
struct GroveLink {
    source: String,
    target: String,
    sync_fn: Box<dyn Fn() -> Result<SyncResult> + Send + Sync>,
}

/// Summary of a tree's state within the grove.
#[derive(Debug, Clone, serde::Serialize)]
pub struct SyncOverview {
    pub tree_name: String,
    pub stats: TreeStats,
    pub link_count: usize,
    pub linked_to: Vec<String>,
}

/// Multi-tree container with type-erased storage.
///
/// Each tree is registered under a unique name and can be retrieved
/// (downcast) by callers who know the concrete `T`.
///
/// ```ignore
/// let mut grove = Grove::new();
/// let tree = Arc::new(Tree::<User>::new(cfg, trunk)?);
/// grove.plant("users", tree.clone());
///
/// let users: Arc<Tree<User>> = grove.uproot("users")?;
/// ```
pub struct Grove {
    trees: HashMap<String, TreeSlot>,
    links: Vec<GroveLink>,
}

impl Grove {
    pub fn new() -> Self {
        Self {
            trees: HashMap::new(),
            links: Vec::new(),
        }
    }

    /// Register a tree under `name`.
    pub fn plant<T>(&mut self, name: impl Into<String>, tree: Arc<Tree<T>>)
    where
        T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    {
        let stats_tree = tree.clone();
        let stash_tree = tree.clone();
        let crack_tree = tree.clone();
        let toss_tree = tree.clone();
        let slot = TreeSlot {
            tree,
            stats_fn: Box::new(move || stats_tree.stats()),
            stash_fn: Box::new(move |id: &str, json_bytes: &[u8]| {
                let item: T = serde_json::from_slice(json_bytes)
                    .map_err(|e| Error::serialization(format!("grove try_stash: {e}")))?;
                stash_tree.stash_with_id(id, &item)
            }),
            crack_fn: Box::new(move |id: &str| {
                let nut = crack_tree.crack_nut(id)?;
                match nut {
                    Some(n) => {
                        let bytes = serde_json::to_vec(&n.payload)
                            .map_err(|e| Error::serialization(format!("grove try_crack: {e}")))?;
                        Ok(Some(bytes))
                    }
                    None => Ok(None),
                }
            }),
            toss_fn: Box::new(move |id: &str| toss_tree.toss(id)),
        };
        self.trees.insert(name.into(), slot);
    }

    /// Retrieve a previously planted tree, downcasting to the expected `T`.
    pub fn uproot<T>(&self, name: &str) -> Result<Arc<Tree<T>>>
    where
        T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    {
        let slot = self
            .trees
            .get(name)
            .ok_or_else(|| Error::invalid(format!("no tree named '{name}' in grove")))?;

        slot.tree
            .clone()
            .downcast::<Tree<T>>()
            .map_err(|_| Error::invalid(format!("tree '{name}' type mismatch")))
    }

    /// Type-erased stash: serialize the given JSON value and stash it.
    pub fn try_stash(&self, name: &str, id: &str, json: &serde_json::Value) -> Result<()> {
        let slot = self
            .trees
            .get(name)
            .ok_or_else(|| Error::invalid(format!("no tree named '{name}' in grove")))?;
        let json_bytes = serde_json::to_vec(json)
            .map_err(|e| Error::serialization(format!("grove try_stash serialize: {e}")))?;
        (slot.stash_fn)(id, &json_bytes)
    }

    /// Type-erased crack: retrieve and return as JSON.
    pub fn try_crack(&self, name: &str, id: &str) -> Result<Option<serde_json::Value>> {
        let slot = self
            .trees
            .get(name)
            .ok_or_else(|| Error::invalid(format!("no tree named '{name}' in grove")))?;
        match (slot.crack_fn)(id)? {
            Some(bytes) => {
                let val: serde_json::Value = serde_json::from_slice(&bytes).map_err(|e| {
                    Error::serialization(format!("grove try_crack deserialize: {e}"))
                })?;
                Ok(Some(val))
            }
            None => Ok(None),
        }
    }

    /// Type-erased toss: delete by ID.
    pub fn try_toss(&self, name: &str, id: &str) -> Result<()> {
        let slot = self
            .trees
            .get(name)
            .ok_or_else(|| Error::invalid(format!("no tree named '{name}' in grove")))?;
        (slot.toss_fn)(id)
    }

    /// Remove a tree from the grove.
    pub fn remove(&mut self, name: &str) -> bool {
        self.trees.remove(name).is_some()
    }

    pub fn contains(&self, name: &str) -> bool {
        self.trees.contains_key(name)
    }

    pub fn tree_names(&self) -> Vec<String> {
        self.trees.keys().cloned().collect()
    }

    pub fn tree_count(&self) -> usize {
        self.trees.len()
    }

    /// Per-tree stats for all registered trees.
    pub fn tree_stats_map(&self) -> Vec<(String, TreeStats)> {
        self.trees
            .iter()
            .map(|(name, slot)| (name.clone(), (slot.stats_fn)()))
            .collect()
    }

    /// Aggregate stats across all registered trees.
    pub fn stats(&self) -> GroveStats {
        let mut gs = GroveStats {
            tree_count: self.trees.len(),
            ..Default::default()
        };
        for slot in self.trees.values() {
            let s = (slot.stats_fn)();
            gs.total_stashed += s.stashed;
            gs.total_tossed += s.tossed;
            gs.total_cache_hits += s.cache_hits;
            gs.total_cache_misses += s.cache_misses;
        }
        gs
    }

    /// Per-tree overview including sync link info.
    pub fn oversee(&self) -> Vec<SyncOverview> {
        self.trees
            .iter()
            .map(|(name, slot)| {
                let linked_to: Vec<String> = self
                    .links
                    .iter()
                    .filter_map(|l| {
                        if l.source == *name {
                            Some(l.target.clone())
                        } else if l.target == *name {
                            Some(l.source.clone())
                        } else {
                            None
                        }
                    })
                    .collect();
                SyncOverview {
                    tree_name: name.clone(),
                    stats: (slot.stats_fn)(),
                    link_count: linked_to.len(),
                    linked_to,
                }
            })
            .collect()
    }

    /// Run sync on all links that involve a specific tree.
    pub fn sync_tree(&self, name: &str) -> Result<Vec<SyncResult>> {
        let mut results = Vec::new();
        for link in &self.links {
            if link.source == name || link.target == name {
                results.push((link.sync_fn)()?);
            }
        }
        Ok(results)
    }

    // ── Sync orchestration ───────────────────────────────────────

    /// Create a bidirectional sync link between two trees.
    ///
    /// Idempotent: if a link already exists between `source` and `target`
    /// (in either direction), this is a no-op.
    pub fn entangle<T>(&mut self, source: &str, target: &str) -> Result<()>
    where
        T: Serialize + DeserializeOwned + Clone + Nutment + Send + Sync + 'static,
    {
        self.entangle_with_strategy::<T>(source, target, ConflictStrategy::default())
    }

    /// Create a bidirectional sync link with a custom conflict strategy.
    ///
    /// Idempotent: if a link already exists between `source` and `target`
    /// (in either direction), this is a no-op.
    pub fn entangle_with_strategy<T>(
        &mut self,
        source: &str,
        target: &str,
        strategy: ConflictStrategy,
    ) -> Result<()>
    where
        T: Serialize + DeserializeOwned + Clone + Nutment + Send + Sync + 'static,
    {
        // Check for existing link (either direction, since Tangle is bidirectional).
        if self.has_link(source, target) {
            return Ok(());
        }

        let source_tree: Arc<Tree<T>> = self.uproot(source)?;
        let target_tree: Arc<Tree<T>> = self.uproot(target)?;

        // Tangle syncs source ↔ target via InProcessBranch pointing at target.
        let branch = InProcessBranch::new(target_tree);
        let tangle = Tangle::new(branch).with_conflict_strategy(strategy);

        let src = source_tree;
        let sync_fn = Box::new(move || tangle.sync(&src));

        self.links.push(GroveLink {
            source: source.to_owned(),
            target: target.to_owned(),
            sync_fn,
        });

        Ok(())
    }

    /// Create links between all unique pairs (full mesh).
    pub fn entangle_all<T>(&mut self, names: &[&str]) -> Result<()>
    where
        T: Serialize + DeserializeOwned + Clone + Nutment + Send + Sync + 'static,
    {
        for i in 0..names.len() {
            for j in (i + 1)..names.len() {
                self.entangle::<T>(names[i], names[j])?;
            }
        }
        Ok(())
    }

    /// Create links from explicit (source, target) pairs.
    pub fn entangle_links<T>(&mut self, links: &[(String, String)]) -> Result<()>
    where
        T: Serialize + DeserializeOwned + Clone + Nutment + Send + Sync + 'static,
    {
        for (source, target) in links {
            self.entangle::<T>(source, target)?;
        }
        Ok(())
    }

    /// Run sync on every link in sequence.
    pub fn sync_all(&self) -> Result<Vec<SyncResult>> {
        let mut results = Vec::with_capacity(self.links.len());
        for link in &self.links {
            results.push((link.sync_fn)()?);
        }
        Ok(results)
    }

    /// Run `sync_all()` for `rounds` rounds and flatten results.
    pub fn sync_rounds(&self, rounds: usize) -> Result<Vec<SyncResult>> {
        let mut out = Vec::new();
        for _ in 0..rounds {
            out.extend(self.sync_all()?);
        }
        Ok(out)
    }

    /// Remove a specific link. Returns true if a link was removed.
    pub fn detangle(&mut self, source: &str, target: &str) -> bool {
        let before = self.links.len();
        self.links.retain(|l| {
            !((l.source == source && l.target == target)
                || (l.source == target && l.target == source))
        });
        self.links.len() < before
    }

    /// Remove all links.
    pub fn detangle_all(&mut self) {
        self.links.clear();
    }

    /// Number of active links.
    pub fn link_count(&self) -> usize {
        self.links.len()
    }

    /// List (source, target) pairs for all links.
    pub fn link_pairs(&self) -> Vec<(String, String)> {
        self.links
            .iter()
            .map(|l| (l.source.clone(), l.target.clone()))
            .collect()
    }

    /// Check if a link exists between two trees (either direction).
    fn has_link(&self, a: &str, b: &str) -> bool {
        self.links
            .iter()
            .any(|l| (l.source == a && l.target == b) || (l.source == b && l.target == a))
    }
}

impl Default for Grove {
    fn default() -> Self {
        Self::new()
    }
}
