use crate::sync::leaf_dedup::LeafId;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// A change-propagation envelope used by the sync system.
///
/// Carries metadata that prevents infinite loops when changes propagate
/// through a mesh of entangled trees:
///
/// * `visited_trees` — set of tree IDs that have already processed this
///   leaf; a tree skips the leaf if its own ID is in the set.
/// * `hop_count` — incremented at each hop; can be capped to limit
///   propagation depth.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(bound = "T: Serialize + serde::de::DeserializeOwned")]
pub struct Leaf<T> {
    pub leaf_type: LeafType,
    pub id: String,
    pub payload: Option<T>,
    pub origin_tree_id: String,
    pub visited_trees: HashSet<String>,
    pub hop_count: u32,
    pub max_hops: u32,
    pub timestamp: DateTime<Utc>,
    pub version: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LeafType {
    Stash,
    Toss,
}

impl<T: Clone> Leaf<T> {
    pub fn stash(id: impl Into<String>, payload: T, origin_tree_id: impl Into<String>) -> Self {
        let origin = origin_tree_id.into();
        let mut visited = HashSet::new();
        visited.insert(origin.clone());
        Self {
            leaf_type: LeafType::Stash,
            id: id.into(),
            payload: Some(payload),
            origin_tree_id: origin,
            visited_trees: visited,
            hop_count: 0,
            max_hops: 10,
            timestamp: Utc::now(),
            version: 1,
        }
    }

    pub fn toss(id: impl Into<String>, origin_tree_id: impl Into<String>) -> Self {
        let origin = origin_tree_id.into();
        let mut visited = HashSet::new();
        visited.insert(origin.clone());
        Self {
            leaf_type: LeafType::Toss,
            id: id.into(),
            payload: None,
            origin_tree_id: origin,
            visited_trees: visited,
            hop_count: 0,
            max_hops: 10,
            timestamp: Utc::now(),
            version: 1,
        }
    }

    /// Override the leaf version metadata.
    pub fn with_version(mut self, version: u32) -> Self {
        self.version = version;
        self
    }

    /// Override the max hop count for this leaf.
    pub fn with_max_hops(mut self, max_hops: u32) -> Self {
        self.max_hops = max_hops;
        self
    }

    /// Returns `true` if this leaf has already visited the given tree
    /// or has exceeded its hop limit.
    pub fn should_skip(&self, tree_id: &str) -> bool {
        self.visited_trees.contains(tree_id) || self.hop_count >= self.max_hops
    }

    /// Construct a dedup identity for this leaf.
    pub fn dedup_id(&self) -> LeafId {
        LeafId {
            origin_tree_id: self.origin_tree_id.clone(),
            doc_id: self.id.clone(),
            version: self.version,
            leaf_type: self.leaf_type as u8,
        }
    }

    /// Record a hop through `tree_id` and return an updated leaf for
    /// further propagation.
    pub fn hop(&self, tree_id: impl Into<String>) -> Self {
        let mut next = self.clone();
        next.visited_trees.insert(tree_id.into());
        next.hop_count = next.hop_count.saturating_add(1);
        next
    }
}
