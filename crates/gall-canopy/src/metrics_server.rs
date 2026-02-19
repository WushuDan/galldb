use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use gall::metrics::MetricsCollector;
use std::sync::Arc;

#[derive(Clone)]
struct MetricsState {
    collector: Arc<MetricsCollector>,
}

/// Standalone metrics server exposing Prometheus, JSON, and health endpoints.
///
/// This provides a lightweight server that only serves metrics from a
/// `MetricsCollector`, without requiring the full canopy dashboard.
pub struct MetricsServer {
    collector: Arc<MetricsCollector>,
    port: u16,
}

impl MetricsServer {
    pub fn new(collector: Arc<MetricsCollector>) -> Self {
        Self {
            collector,
            port: 9090,
        }
    }

    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Build the axum router with `/metrics`, `/metrics/json`, and `/health` routes.
    pub fn router(&self) -> Router {
        let state = MetricsState {
            collector: Arc::clone(&self.collector),
        };
        Router::new()
            .route("/metrics", get(prometheus_handler))
            .route("/metrics/json", get(json_handler))
            .route("/health", get(health_handler))
            .with_state(state)
    }

    /// Start the metrics server on the configured port with graceful shutdown.
    pub async fn start(self) -> std::io::Result<()> {
        let app = self.router();
        let addr = format!("0.0.0.0:{}", self.port);
        let listener = tokio::net::TcpListener::bind(&addr).await?;
        tracing::info!("metrics server listening on {addr}");
        axum::serve(listener, app)
            .with_graceful_shutdown(crate::shutdown_signal())
            .await
    }
}

async fn prometheus_handler(State(state): State<MetricsState>) -> impl IntoResponse {
    (
        axum::http::StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4",
        )],
        state.collector.to_prometheus(),
    )
}

async fn json_handler(State(state): State<MetricsState>) -> impl IntoResponse {
    (axum::http::StatusCode::OK, Json(state.collector.to_json()))
}

async fn health_handler() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok" }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    fn test_router() -> Router {
        let collector = Arc::new(MetricsCollector::new());
        collector.record_stash("test-tree", 100);
        let server = MetricsServer::new(collector);
        server.router()
    }

    #[tokio::test]
    async fn metrics_server_prometheus() {
        let app = test_router();
        let req = Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let ct = resp
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(ct.contains("text/plain"));
    }

    #[tokio::test]
    async fn metrics_server_json() {
        let app = test_router();
        let req = Request::builder()
            .uri("/metrics/json")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let _: serde_json::Value = serde_json::from_slice(&body).unwrap();
    }

    #[tokio::test]
    async fn metrics_server_health() {
        let app = test_router();
        let req = Request::builder()
            .uri("/health")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "ok");
    }
}
