#![forbid(unsafe_code)]

use crate::state::AppState;
use crate::Doc;
use gall::prelude::*;
use std::sync::Arc;

/// Ergonomic server wrapper — a one-liner to wire up AppState,
/// mount sync + API + WS routes, and start serving.
///
/// # Example
/// ```ignore
/// let grove = Grove::new();
/// let hardwood = Hardwood::new(grove).port(5000);
/// hardwood.grow().await?;
/// ```
pub struct Hardwood {
    state: AppState,
    port: u16,
}

impl Hardwood {
    /// Create a new Hardwood server backed by a Grove.
    pub fn new(grove: Grove) -> Self {
        let state = AppState::new().with_grove(grove);
        Self { state, port: 3000 }
    }

    /// Set the port to listen on (default: 3000).
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Attach a metrics collector.
    pub fn with_metrics(mut self, collector: Arc<MetricsCollector>) -> Self {
        self.state = self.state.with_metrics(collector);
        self
    }

    /// Register a collection backed by an existing tree.
    pub fn register(self, name: impl Into<String>, tree: Arc<Tree<Doc>>) -> Self {
        self.state.register(name, tree);
        self
    }

    /// Enable discovery by attaching a registry.
    #[cfg(feature = "discovery")]
    pub fn with_discovery(mut self, registry: DiscoveryRegistry) -> Self {
        self.state = self.state.with_discovery(registry);
        self
    }

    /// Access the inner AppState for advanced configuration.
    pub fn app_state(&self) -> &AppState {
        &self.state
    }

    /// Start the server with graceful shutdown.
    pub async fn grow(self) -> std::io::Result<()> {
        let addr = format!("0.0.0.0:{}", self.port);
        crate::serve(self.state, &addr).await
    }
}
