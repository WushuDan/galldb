#![forbid(unsafe_code)]

pub mod error;
pub mod handlers;
pub mod hardwood;
pub mod metrics_server;
pub mod router;
pub mod state;
pub mod websocket;

pub use error::CanopyError;
pub use hardwood::Hardwood;
pub use metrics_server::MetricsServer;
pub use router::canopy_router;
pub use state::{AggregateStats, AppState};

/// Generic JSON document type mirroring the CLI's `Doc`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Doc {
    pub id: String,
    pub json: serde_json::Value,
}

impl gall::model::Nutment for Doc {
    fn id(&self) -> &str {
        &self.id
    }
}

/// Start the canopy server on the given address with graceful shutdown.
pub async fn serve(state: AppState, addr: &str) -> std::io::Result<()> {
    let app = canopy_router(state);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!("canopy listening on {addr}");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
}

pub(crate) async fn shutdown_signal() {
    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for ctrl+c");
    tracing::info!("shutting down canopy");
}
