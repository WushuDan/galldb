#![forbid(unsafe_code)]

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Json;
use gall::prelude::TreeStats;

use crate::error::CanopyError;
use crate::state::AppState;
use crate::Doc;

/// Helper to look up a tree or return 400.
fn get_tree(
    state: &AppState,
    collection: &str,
) -> Result<std::sync::Arc<gall::prelude::Tree<Doc>>, CanopyError> {
    state.tree(collection).ok_or_else(|| {
        CanopyError(gall::error::Error::InvalidArgument(format!(
            "unknown collection: {collection}"
        )))
    })
}

pub async fn list_collections(State(state): State<AppState>) -> impl IntoResponse {
    Json(state.collection_names())
}

pub async fn aggregate_stats(State(state): State<AppState>) -> impl IntoResponse {
    Json(state.aggregate_stats())
}

pub async fn list_docs(
    State(state): State<AppState>,
    Path(collection): Path<String>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    let ids = tree.list_ids().map_err(CanopyError::from)?;
    Ok(Json(ids))
}

pub async fn get_doc(
    State(state): State<AppState>,
    Path((collection, id)): Path<(String, String)>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    match tree.crack(&id).map_err(CanopyError::from)? {
        Some(doc) => Ok((StatusCode::OK, Json(doc.json)).into_response()),
        None => Ok(StatusCode::NOT_FOUND.into_response()),
    }
}

pub async fn put_doc(
    State(state): State<AppState>,
    Path((collection, id)): Path<(String, String)>,
    Json(value): Json<serde_json::Value>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    let doc = Doc {
        id: id.clone(),
        json: value,
    };
    tree.stash(&doc).map_err(CanopyError::from)?;
    Ok((StatusCode::OK, Json(serde_json::json!({ "stashed": id }))))
}

pub async fn delete_doc(
    State(state): State<AppState>,
    Path((collection, id)): Path<(String, String)>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    tree.toss(&id).map_err(CanopyError::from)?;
    Ok((StatusCode::OK, Json(serde_json::json!({ "tossed": id }))))
}

pub async fn get_nut(
    State(state): State<AppState>,
    Path((collection, id)): Path<(String, String)>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    match tree.crack_nut(&id).map_err(CanopyError::from)? {
        Some(nut) => Ok((StatusCode::OK, Json(nut)).into_response()),
        None => Ok(StatusCode::NOT_FOUND.into_response()),
    }
}

pub async fn get_history(
    State(state): State<AppState>,
    Path((collection, id)): Path<(String, String)>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    let versions = tree.crack_history(&id).map_err(CanopyError::from)?;
    Ok(Json(versions))
}

pub async fn collection_stats(
    State(state): State<AppState>,
    Path(collection): Path<String>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    Ok(Json(tree.stats()))
}

pub async fn collection_capabilities(
    State(state): State<AppState>,
    Path(collection): Path<String>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    Ok(Json(tree.capabilities()))
}

pub async fn prometheus_metrics(State(state): State<AppState>) -> impl IntoResponse {
    match state.metrics() {
        Some(mc) => (
            StatusCode::OK,
            [(
                axum::http::header::CONTENT_TYPE,
                "text/plain; version=0.0.4",
            )],
            mc.to_prometheus(),
        )
            .into_response(),
        None => (StatusCode::NOT_FOUND, "metrics not configured").into_response(),
    }
}

pub async fn json_metrics(State(state): State<AppState>) -> impl IntoResponse {
    match state.metrics() {
        Some(mc) => (StatusCode::OK, Json(mc.to_json())).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "metrics not configured"})),
        )
            .into_response(),
    }
}

pub async fn health(State(_state): State<AppState>) -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok" }))
}

// ── Topology handlers ────────────────────────────────────────────────

#[derive(serde::Serialize)]
pub struct TopologyNode {
    pub name: String,
    pub stats: TreeStats,
}

#[derive(serde::Serialize)]
pub struct TopologyEdge {
    pub source: String,
    pub target: String,
}

#[derive(serde::Serialize)]
pub struct TopologyResponse {
    pub nodes: Vec<TopologyNode>,
    pub edges: Vec<TopologyEdge>,
    pub grove_stats: gall::metrics::GroveStats,
}

#[derive(serde::Serialize)]
pub struct TopologyLinksResponse {
    pub links: Vec<TopologyEdge>,
    pub link_count: usize,
}

pub async fn get_topology(State(state): State<AppState>) -> impl IntoResponse {
    match state.grove() {
        Some(grove) => {
            let grove = grove.read();
            let nodes: Vec<TopologyNode> = grove
                .tree_stats_map()
                .into_iter()
                .map(|(name, stats)| TopologyNode { name, stats })
                .collect();
            let edges: Vec<TopologyEdge> = grove
                .link_pairs()
                .into_iter()
                .map(|(source, target)| TopologyEdge { source, target })
                .collect();
            let grove_stats = grove.stats();
            (
                StatusCode::OK,
                Json(serde_json::json!(TopologyResponse {
                    nodes,
                    edges,
                    grove_stats,
                })),
            )
                .into_response()
        }
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "grove not configured"})),
        )
            .into_response(),
    }
}

pub async fn get_topology_links(State(state): State<AppState>) -> impl IntoResponse {
    match state.grove() {
        Some(grove) => {
            let grove = grove.read();
            let links: Vec<TopologyEdge> = grove
                .link_pairs()
                .into_iter()
                .map(|(source, target)| TopologyEdge { source, target })
                .collect();
            let link_count = links.len();
            (
                StatusCode::OK,
                Json(serde_json::json!(TopologyLinksResponse {
                    links,
                    link_count,
                })),
            )
                .into_response()
        }
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "grove not configured"})),
        )
            .into_response(),
    }
}

// ── Discovery handlers ───────────────────────────────────────────────

// ── Sync handlers (bark routes) ─────────────────────────────────────

pub async fn bark_push(
    State(state): State<AppState>,
    Path(collection): Path<String>,
    Json(leaf): Json<gall::sync::leaf::Leaf<Doc>>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    tree.apply_leaf(&leaf).map_err(CanopyError::from)?;
    Ok((StatusCode::OK, Json(serde_json::json!({"pushed": 1}))))
}

pub async fn bark_push_batch(
    State(state): State<AppState>,
    Path(collection): Path<String>,
    Json(leaves): Json<Vec<gall::sync::leaf::Leaf<Doc>>>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    let count = leaves.len();
    for leaf in &leaves {
        tree.apply_leaf(leaf).map_err(CanopyError::from)?;
    }
    Ok((StatusCode::OK, Json(serde_json::json!({"pushed": count}))))
}

pub async fn bark_delete(
    State(state): State<AppState>,
    Path((collection, id)): Path<(String, String)>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    tree.toss(&id).map_err(CanopyError::from)?;
    Ok((StatusCode::OK, Json(serde_json::json!({"deleted": id}))))
}

pub async fn bark_delete_batch(
    State(state): State<AppState>,
    Path(collection): Path<String>,
    Json(ids): Json<Vec<String>>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    let count = ids.len();
    for id in &ids {
        tree.toss(id).map_err(CanopyError::from)?;
    }
    Ok((StatusCode::OK, Json(serde_json::json!({"deleted": count}))))
}

#[derive(serde::Deserialize)]
pub struct ExportQuery {
    pub since: Option<String>,
}

pub async fn bark_export(
    State(state): State<AppState>,
    Path(collection): Path<String>,
    axum::extract::Query(query): axum::extract::Query<ExportQuery>,
) -> Result<impl IntoResponse, CanopyError> {
    let tree = get_tree(&state, &collection)?;
    let ids = tree.list_ids().map_err(CanopyError::from)?;

    let since = query
        .since
        .as_deref()
        .map(|s| {
            chrono::DateTime::parse_from_rfc3339(s)
                .map(|dt| dt.with_timezone(&chrono::Utc))
                .map_err(|e| {
                    CanopyError(gall::error::Error::InvalidArgument(format!(
                        "invalid since timestamp: {e}"
                    )))
                })
        })
        .transpose()?;

    let mut leaves = Vec::new();
    for id in ids {
        if let Some(nut) = tree.crack_nut(&id).map_err(CanopyError::from)? {
            if let Some(cutoff) = since {
                if nut.timestamp < cutoff {
                    continue;
                }
            }
            let leaf = gall::sync::leaf::Leaf::stash(id, nut.payload, tree.tree_id().to_string())
                .with_version(nut.version);
            leaves.push(leaf);
        }
    }

    Ok(Json(leaves))
}

#[cfg(feature = "discovery")]
pub async fn get_discovery_peers(State(state): State<AppState>) -> impl IntoResponse {
    match state.discovery() {
        Some(registry) => {
            let peers = registry.peers();
            (StatusCode::OK, Json(serde_json::json!(peers))).into_response()
        }
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "discovery not configured"})),
        )
            .into_response(),
    }
}

#[cfg(feature = "discovery")]
pub async fn get_discovery_peers_for_collection(
    State(state): State<AppState>,
    Path(collection): Path<String>,
) -> impl IntoResponse {
    match state.discovery() {
        Some(registry) => {
            let peers = registry.peers_for_collection(&collection);
            (StatusCode::OK, Json(serde_json::json!(peers))).into_response()
        }
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "discovery not configured"})),
        )
            .into_response(),
    }
}
