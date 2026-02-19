#![forbid(unsafe_code)]

use axum::extract::ws::{Message, WebSocket};
use axum::extract::{Path, State, WebSocketUpgrade};
use axum::response::IntoResponse;
use gall::prelude::Subscription;

use crate::state::AppState;

pub async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws(socket, state, None))
}

pub async fn ws_collection_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    Path(collection): Path<String>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws(socket, state, Some(collection)))
}

async fn handle_ws(mut socket: WebSocket, state: AppState, filter: Option<String>) {
    // Subscribe to relevant trees.
    let mut subs: Vec<(String, Subscription)> = Vec::new();

    let names = match &filter {
        Some(name) => vec![name.clone()],
        None => state.collection_names(),
    };

    for name in &names {
        if let Some(tree) = state.tree(name) {
            subs.push((name.clone(), tree.subscribe()));
        }
    }

    let connected = serde_json::json!({
        "type": "connected",
        "collections": names,
    });
    if socket
        .send(Message::Text(connected.to_string().into()))
        .await
        .is_err()
    {
        return;
    }

    // Poll loop: drain events from all subscriptions.
    loop {
        let mut sent = false;

        for (collection, sub) in &subs {
            while let Some(ev) = sub.try_recv() {
                let msg = serde_json::json!({
                    "collection": collection,
                    "change_type": ev.change_type,
                    "id": ev.id,
                    "timestamp": ev.timestamp,
                    "version": ev.version,
                });
                if socket
                    .send(Message::Text(msg.to_string().into()))
                    .await
                    .is_err()
                {
                    return;
                }
                sent = true;
            }
        }

        // Check for incoming messages (close, ping).
        match tokio::time::timeout(
            std::time::Duration::from_millis(if sent { 1 } else { 50 }),
            socket.recv(),
        )
        .await
        {
            Ok(Some(Ok(Message::Close(_)))) | Ok(None) => return,
            Ok(Some(Err(_))) => return,
            _ => {}
        }
    }
}
