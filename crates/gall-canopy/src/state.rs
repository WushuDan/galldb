#![forbid(unsafe_code)]

use dashmap::DashMap;
use gall::prelude::*;
use std::sync::Arc;

use crate::Doc;

/// Shared application state holding registered trees.
#[derive(Clone)]
pub struct AppState {
    trees: Arc<DashMap<String, Arc<Tree<Doc>>>>,
    metrics: Option<Arc<gall::metrics::MetricsCollector>>,
    grove: Option<Arc<parking_lot::RwLock<Grove>>>,
    #[cfg(feature = "discovery")]
    discovery: Option<gall::prelude::DiscoveryRegistry>,
}

impl AppState {
    pub fn new() -> Self {
        Self {
            trees: Arc::new(DashMap::new()),
            metrics: None,
            grove: None,
            #[cfg(feature = "discovery")]
            discovery: None,
        }
    }

    /// Attach a metrics collector to this state.
    pub fn with_metrics(mut self, collector: Arc<gall::metrics::MetricsCollector>) -> Self {
        self.metrics = Some(collector);
        self
    }

    /// Access the optional metrics collector.
    pub fn metrics(&self) -> Option<&Arc<gall::metrics::MetricsCollector>> {
        self.metrics.as_ref()
    }

    /// Attach a Grove for topology observability.
    pub fn with_grove(mut self, grove: Grove) -> Self {
        self.grove = Some(Arc::new(parking_lot::RwLock::new(grove)));
        self
    }

    /// Access the optional grove.
    pub fn grove(&self) -> Option<&Arc<parking_lot::RwLock<Grove>>> {
        self.grove.as_ref()
    }

    /// Attach a discovery registry for peer observability.
    #[cfg(feature = "discovery")]
    pub fn with_discovery(mut self, registry: gall::prelude::DiscoveryRegistry) -> Self {
        self.discovery = Some(registry);
        self
    }

    /// Access the optional discovery registry.
    #[cfg(feature = "discovery")]
    pub fn discovery(&self) -> Option<&gall::prelude::DiscoveryRegistry> {
        self.discovery.as_ref()
    }

    /// Register a tree under a collection name.
    pub fn register(&self, name: impl Into<String>, tree: Arc<Tree<Doc>>) {
        self.trees.insert(name.into(), tree);
    }

    /// Remove a collection.
    pub fn unregister(&self, name: &str) -> bool {
        self.trees.remove(name).is_some()
    }

    /// Look up a tree by collection name.
    pub fn tree(&self, name: &str) -> Option<Arc<Tree<Doc>>> {
        self.trees.get(name).map(|r| Arc::clone(r.value()))
    }

    /// List all registered collection names.
    pub fn collection_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.trees.iter().map(|r| r.key().clone()).collect();
        names.sort();
        names
    }

    /// Aggregate stats across all registered trees.
    pub fn aggregate_stats(&self) -> AggregateStats {
        let mut agg = AggregateStats::default();
        for entry in self.trees.iter() {
            let s = entry.value().stats();
            agg.tree_count += 1;
            agg.total_stashed += s.stashed;
            agg.total_tossed += s.tossed;
            agg.total_cache_hits += s.cache_hits;
            agg.total_cache_misses += s.cache_misses;
        }
        agg
    }
}

impl Default for AppState {
    fn default() -> Self {
        Self::new()
    }
}

/// Summed statistics across all registered trees.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct AggregateStats {
    pub tree_count: usize,
    pub total_stashed: u64,
    pub total_tossed: u64,
    pub total_cache_hits: u64,
    pub total_cache_misses: u64,
}
