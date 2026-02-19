use gall::prelude::*;
use gall_canopy::{AppState, Doc};
use std::sync::Arc;

fn make_tree(collection: &str) -> Arc<Tree<Doc>> {
    let cfg = TreeConfig {
        collection: collection.to_string(),
        ..Default::default()
    };
    Arc::new(Tree::new(cfg, MemoryTrunk::new()).unwrap())
}

#[test]
fn app_state_is_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<AppState>();
}

#[test]
fn doc_implements_nutment() {
    let doc = Doc {
        id: "d1".into(),
        json: serde_json::json!({"x": 1}),
    };
    assert_eq!(doc.id(), "d1");
}

#[test]
fn register_and_list_collections() {
    let state = AppState::new();
    state.register("users", make_tree("users"));
    state.register("orders", make_tree("orders"));
    let names = state.collection_names();
    assert_eq!(names, vec!["orders", "users"]);
}

#[test]
fn stash_and_crack_through_state() {
    let state = AppState::new();
    let tree = make_tree("items");
    state.register("items", Arc::clone(&tree));

    let doc = Doc {
        id: "i1".into(),
        json: serde_json::json!({"name": "widget"}),
    };
    tree.stash(&doc).unwrap();

    let retrieved = state.tree("items").unwrap();
    let got = retrieved.crack("i1").unwrap().unwrap();
    assert_eq!(got.json, serde_json::json!({"name": "widget"}));
}

#[test]
fn unregister_removes_collection() {
    let state = AppState::new();
    state.register("tmp", make_tree("tmp"));
    assert!(state.tree("tmp").is_some());
    assert!(state.unregister("tmp"));
    assert!(state.tree("tmp").is_none());
    assert!(!state.unregister("tmp")); // idempotent
}

#[test]
fn aggregate_stats_sums_across_trees() {
    let state = AppState::new();
    let t1 = make_tree("a");
    let t2 = make_tree("b");

    t1.stash(&Doc {
        id: "x".into(),
        json: serde_json::json!(1),
    })
    .unwrap();
    t2.stash(&Doc {
        id: "y".into(),
        json: serde_json::json!(2),
    })
    .unwrap();
    t2.stash(&Doc {
        id: "z".into(),
        json: serde_json::json!(3),
    })
    .unwrap();

    state.register("a", t1);
    state.register("b", t2);

    let agg = state.aggregate_stats();
    assert_eq!(agg.tree_count, 2);
    assert_eq!(agg.total_stashed, 3);
}

#[test]
fn unknown_collection_returns_none() {
    let state = AppState::new();
    assert!(state.tree("nope").is_none());
}

#[test]
fn router_builds_without_panic() {
    let state = AppState::new();
    let _router = gall_canopy::canopy_router(state);
}

// ── Topology tests ───────────────────────────────────────────────────

#[test]
fn topology_with_grove_returns_nodes_and_links() {
    let t1 = make_tree("users");
    let t2 = make_tree("orders");

    // Stash some data so stats are non-zero.
    t1.stash(&Doc {
        id: "u1".into(),
        json: serde_json::json!({"name": "alice"}),
    })
    .unwrap();

    let mut grove = Grove::new();
    grove.plant("users", Arc::clone(&t1));
    grove.plant("orders", Arc::clone(&t2));
    grove.entangle::<Doc>("users", "orders").unwrap();

    let stats_map = grove.tree_stats_map();
    assert_eq!(stats_map.len(), 2);

    let links = grove.link_pairs();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].0, "users");
    assert_eq!(links[0].1, "orders");

    let grove_stats = grove.stats();
    assert_eq!(grove_stats.tree_count, 2);
    assert_eq!(grove_stats.total_stashed, 1);

    // Also verify through AppState
    let state = AppState::new().with_grove(grove);
    assert!(state.grove().is_some());
}

#[test]
fn topology_without_grove_returns_none() {
    let state = AppState::new();
    assert!(state.grove().is_none());
}

#[test]
fn topology_grove_trees_no_links() {
    let mut grove = Grove::new();
    grove.plant("a", make_tree("a"));
    grove.plant("b", make_tree("b"));

    let stats_map = grove.tree_stats_map();
    assert_eq!(stats_map.len(), 2);

    let links = grove.link_pairs();
    assert!(links.is_empty());
}

#[test]
fn topology_grove_stats_reflect_operations() {
    let t1 = make_tree("items");

    t1.stash(&Doc {
        id: "i1".into(),
        json: serde_json::json!(1),
    })
    .unwrap();
    t1.stash(&Doc {
        id: "i2".into(),
        json: serde_json::json!(2),
    })
    .unwrap();

    let mut grove = Grove::new();
    grove.plant("items", Arc::clone(&t1));

    let stats_map = grove.tree_stats_map();
    assert_eq!(stats_map.len(), 1);
    let (name, stats) = &stats_map[0];
    assert_eq!(name, "items");
    assert_eq!(stats.stashed, 2);
}

#[test]
fn router_builds_with_grove() {
    let mut grove = Grove::new();
    grove.plant("test", make_tree("test"));
    let state = AppState::new().with_grove(grove);
    let _router = gall_canopy::canopy_router(state);
}

// ── Discovery tests (feature-gated) ─────────────────────────────────

#[cfg(feature = "discovery")]
mod discovery_tests {
    use super::*;
    use chrono::Utc;

    #[test]
    fn discovery_peers_with_registry() {
        let registry = DiscoveryRegistry::new();
        registry.upsert(DiscoveryMessage {
            node_id: "node-1".into(),
            collections: vec!["users".into()],
            endpoint: "http://10.0.0.1:3000".into(),
            timestamp: Utc::now(),
        });

        let state = AppState::new().with_discovery(registry);
        let disc = state.discovery().unwrap();
        let peers = disc.peers();
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].message.node_id, "node-1");
    }

    #[test]
    fn discovery_peers_for_collection_filtering() {
        let registry = DiscoveryRegistry::new();
        registry.upsert(DiscoveryMessage {
            node_id: "n1".into(),
            collections: vec!["users".into()],
            endpoint: "http://10.0.0.1:3000".into(),
            timestamp: Utc::now(),
        });
        registry.upsert(DiscoveryMessage {
            node_id: "n2".into(),
            collections: vec!["orders".into()],
            endpoint: "http://10.0.0.2:3000".into(),
            timestamp: Utc::now(),
        });
        registry.upsert(DiscoveryMessage {
            node_id: "n3".into(),
            collections: vec!["users".into(), "orders".into()],
            endpoint: "http://10.0.0.3:3000".into(),
            timestamp: Utc::now(),
        });

        let state = AppState::new().with_discovery(registry);
        let disc = state.discovery().unwrap();

        let users_peers = disc.peers_for_collection("users");
        assert_eq!(users_peers.len(), 2);

        let orders_peers = disc.peers_for_collection("orders");
        assert_eq!(orders_peers.len(), 2);

        let empty_peers = disc.peers_for_collection("nonexistent");
        assert!(empty_peers.is_empty());
    }

    #[test]
    fn discovery_without_registry_returns_none() {
        let state = AppState::new();
        assert!(state.discovery().is_none());
    }
}

// ── Sync (bark) route tests ─────────────────────────────────────────

#[test]
fn bark_push_applies_leaf_to_tree() {
    let tree = make_tree("items");
    let state = AppState::new();
    state.register("items", Arc::clone(&tree));

    // Build a leaf
    let doc = Doc {
        id: "i1".into(),
        json: serde_json::json!({"name": "widget"}),
    };
    let leaf = gall::sync::leaf::Leaf::stash("i1", doc.clone(), "remote-tree");

    // Apply directly via tree.apply_leaf (simulates what bark_push handler does)
    tree.apply_leaf(&leaf).unwrap();

    let got = tree.crack("i1").unwrap().unwrap();
    assert_eq!(got.json, serde_json::json!({"name": "widget"}));
}

#[test]
fn bark_export_returns_leaves() {
    let tree = make_tree("items");
    let state = AppState::new();
    state.register("items", Arc::clone(&tree));

    tree.stash(&Doc {
        id: "i1".into(),
        json: serde_json::json!(1),
    })
    .unwrap();
    tree.stash(&Doc {
        id: "i2".into(),
        json: serde_json::json!(2),
    })
    .unwrap();

    // Simulate what bark_export handler does
    let ids = tree.list_ids().unwrap();
    let mut leaves: Vec<gall::sync::leaf::Leaf<Doc>> = Vec::new();
    for id in ids {
        if let Some(nut) = tree.crack_nut(&id).unwrap() {
            let leaf = gall::sync::leaf::Leaf::stash(id, nut.payload, tree.tree_id().to_string())
                .with_version(nut.version);
            leaves.push(leaf);
        }
    }
    assert_eq!(leaves.len(), 2);
}

#[test]
fn hardwood_builds_with_grove() {
    use gall_canopy::Hardwood;
    let grove = Grove::new();
    let hw = Hardwood::new(grove).port(9999);
    // Verify it can be constructed and state is accessible
    let _ = hw.app_state();
}

#[test]
fn hardwood_register_collection() {
    use gall_canopy::Hardwood;
    let grove = Grove::new();
    let tree = make_tree("test");
    let hw = Hardwood::new(grove).register("test", tree);
    assert!(hw.app_state().tree("test").is_some());
}
