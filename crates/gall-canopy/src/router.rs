#![forbid(unsafe_code)]

use axum::routing::{delete, get, post, put};
use axum::Router;
use tower_http::cors::CorsLayer;

use crate::handlers;
use crate::state::AppState;
use crate::websocket;

/// Build the canopy router with all REST and WebSocket routes.
pub fn canopy_router(state: AppState) -> Router {
    let router = Router::new()
        // Collection-level
        .route("/api/collections", get(handlers::list_collections))
        .route("/api/stats", get(handlers::aggregate_stats))
        // Document CRUD
        .route("/api/{collection}/docs", get(handlers::list_docs))
        .route("/api/{collection}/docs/{id}", get(handlers::get_doc))
        .route("/api/{collection}/docs/{id}", put(handlers::put_doc))
        .route("/api/{collection}/docs/{id}", delete(handlers::delete_doc))
        // Nut envelope & history
        .route("/api/{collection}/docs/{id}/nut", get(handlers::get_nut))
        .route(
            "/api/{collection}/docs/{id}/history",
            get(handlers::get_history),
        )
        // Per-collection info
        .route("/api/{collection}/stats", get(handlers::collection_stats))
        .route(
            "/api/{collection}/capabilities",
            get(handlers::collection_capabilities),
        )
        // Sync protocol (bark routes)
        .route("/bark/{collection}/push", post(handlers::bark_push))
        .route(
            "/bark/{collection}/push-batch",
            post(handlers::bark_push_batch),
        )
        .route("/bark/{collection}/{id}", delete(handlers::bark_delete))
        .route(
            "/bark/{collection}/delete-batch",
            post(handlers::bark_delete_batch),
        )
        .route("/bark/{collection}/export", get(handlers::bark_export))
        // Metrics & health
        .route("/metrics", get(handlers::prometheus_metrics))
        .route("/metrics/json", get(handlers::json_metrics))
        .route("/health", get(handlers::health))
        // Topology
        .route("/api/topology", get(handlers::get_topology))
        .route("/api/topology/links", get(handlers::get_topology_links));

    // Discovery (feature-gated)
    #[cfg(feature = "discovery")]
    let router = router
        .route("/api/discovery/peers", get(handlers::get_discovery_peers))
        .route(
            "/api/discovery/peers/{collection}",
            get(handlers::get_discovery_peers_for_collection),
        );

    router
        // WebSocket
        .route("/ws", get(websocket::ws_handler))
        .route("/ws/{collection}", get(websocket::ws_collection_handler))
        .layer(CorsLayer::permissive())
        .with_state(state)
}
