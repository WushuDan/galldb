use chrono::{DateTime, Utc};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::net::UdpSocket;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::error::Result;

/// Configuration for the UDP discovery service.
#[derive(Debug, Clone)]
pub struct DiscoveryConfig {
    /// Unique identifier for this node.
    pub node_id: String,
    /// Advertised sync URL (e.g. `http://192.168.1.10:3000`).
    pub endpoint: String,
    /// Collections this node advertises.
    pub collections: Vec<String>,
    /// UDP port for discovery (default: 9410).
    pub port: u16,
    /// Broadcast address (default: `255.255.255.255`).
    pub broadcast_addr: String,
    /// How often to announce (default: 5s).
    pub broadcast_interval: Duration,
    /// Peer eviction threshold (default: 15s).
    pub stale_timeout: Duration,
}

impl DiscoveryConfig {
    pub fn new(node_id: impl Into<String>, endpoint: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            endpoint: endpoint.into(),
            collections: Vec::new(),
            port: 9410,
            broadcast_addr: "255.255.255.255".to_string(),
            broadcast_interval: Duration::from_secs(5),
            stale_timeout: Duration::from_secs(15),
        }
    }

    pub fn collections(mut self, collections: Vec<String>) -> Self {
        self.collections = collections;
        self
    }

    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    pub fn broadcast_addr(mut self, addr: impl Into<String>) -> Self {
        self.broadcast_addr = addr.into();
        self
    }

    pub fn broadcast_interval(mut self, interval: Duration) -> Self {
        self.broadcast_interval = interval;
        self
    }

    pub fn stale_timeout(mut self, timeout: Duration) -> Self {
        self.stale_timeout = timeout;
        self
    }
}

/// JSON wire format for discovery announcements.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct DiscoveryMessage {
    pub node_id: String,
    pub collections: Vec<String>,
    pub endpoint: String,
    pub timestamp: DateTime<Utc>,
}

/// A tracked peer in the discovery registry.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DiscoveryNode {
    pub message: DiscoveryMessage,
    pub last_seen: DateTime<Utc>,
}

/// Thread-safe peer store for discovered nodes.
#[derive(Debug, Clone)]
pub struct DiscoveryRegistry {
    peers: Arc<RwLock<HashMap<String, DiscoveryNode>>>,
}

impl DiscoveryRegistry {
    pub fn new() -> Self {
        Self {
            peers: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Insert or update a peer. Returns `true` if this is a newly seen node.
    pub fn upsert(&self, msg: DiscoveryMessage) -> bool {
        let mut peers = self.peers.write();
        let node_id = msg.node_id.clone();
        let now = Utc::now();
        let is_new = !peers.contains_key(&node_id);
        peers.insert(
            node_id,
            DiscoveryNode {
                message: msg,
                last_seen: now,
            },
        );
        is_new
    }

    /// Remove peers older than `timeout`.
    pub fn evict_stale(&self, timeout: Duration) {
        let cutoff =
            Utc::now() - chrono::Duration::from_std(timeout).unwrap_or(chrono::Duration::zero());
        let mut peers = self.peers.write();
        peers.retain(|_, node| node.last_seen > cutoff);
    }

    /// Snapshot of all tracked peers.
    pub fn peers(&self) -> Vec<DiscoveryNode> {
        self.peers.read().values().cloned().collect()
    }

    /// Peers that advertise the given collection.
    pub fn peers_for_collection(&self, collection: &str) -> Vec<DiscoveryNode> {
        self.peers
            .read()
            .values()
            .filter(|node| node.message.collections.iter().any(|c| c == collection))
            .cloned()
            .collect()
    }

    pub fn len(&self) -> usize {
        self.peers.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.peers.read().is_empty()
    }

    /// Remove a specific peer. Returns `true` if the peer existed.
    pub fn remove(&self, node_id: &str) -> bool {
        self.peers.write().remove(node_id).is_some()
    }
}

impl Default for DiscoveryRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Handle for the background discovery service.
///
/// Follows the same pattern as `TtlCleanupHandle`: signals shutdown via
/// `AtomicBool` and joins threads on `Drop`.
pub struct DiscoveryHandle {
    shutdown: Arc<AtomicBool>,
    broadcast_thread: Option<JoinHandle<()>>,
    listen_thread: Option<JoinHandle<()>>,
    registry: DiscoveryRegistry,
    config: DiscoveryConfig,
}

impl std::fmt::Debug for DiscoveryHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiscoveryHandle")
            .field("config", &self.config)
            .field("shutdown", &self.shutdown.load(Ordering::Relaxed))
            .finish()
    }
}

impl DiscoveryHandle {
    /// Signal the background threads to stop.
    pub fn stop(&self) {
        self.shutdown.store(true, Ordering::Relaxed);
    }

    /// Access the peer registry.
    pub fn registry(&self) -> &DiscoveryRegistry {
        &self.registry
    }

    /// Access the discovery config.
    pub fn config(&self) -> &DiscoveryConfig {
        &self.config
    }
}

impl Drop for DiscoveryHandle {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(t) = self.broadcast_thread.take() {
            let _ = t.join();
        }
        if let Some(t) = self.listen_thread.take() {
            let _ = t.join();
        }
    }
}

/// Start the full discovery service (broadcast + listen).
///
/// Spawns two background threads: one that periodically broadcasts this
/// node's presence, and one that listens for announcements from peers.
pub fn start_discovery(config: DiscoveryConfig) -> Result<DiscoveryHandle> {
    let registry = DiscoveryRegistry::new();
    let shutdown = Arc::new(AtomicBool::new(false));

    let socket = UdpSocket::bind(format!("0.0.0.0:{}", config.port))?;
    socket.set_broadcast(true)?;
    socket.set_read_timeout(Some(Duration::from_millis(500)))?;

    let send_socket = socket.try_clone()?;

    let broadcast_thread = {
        let shutdown = Arc::clone(&shutdown);
        let config = config.clone();
        thread::spawn(move || {
            run_broadcast_loop(&send_socket, &config, &shutdown);
        })
    };

    let listen_thread = {
        let shutdown = Arc::clone(&shutdown);
        let registry = registry.clone();
        let config = config.clone();
        thread::spawn(move || {
            run_listen_loop(&socket, &config, &registry, &shutdown);
        })
    };

    Ok(DiscoveryHandle {
        shutdown,
        broadcast_thread: Some(broadcast_thread),
        listen_thread: Some(listen_thread),
        registry,
        config,
    })
}

/// Start the discovery service in listen-only mode (no broadcasting).
///
/// Useful for passive peer discovery (e.g. CLI monitor mode).
pub fn start_discovery_listener(config: DiscoveryConfig) -> Result<DiscoveryHandle> {
    let registry = DiscoveryRegistry::new();
    let shutdown = Arc::new(AtomicBool::new(false));

    let socket = UdpSocket::bind(format!("0.0.0.0:{}", config.port))?;
    socket.set_broadcast(true)?;
    socket.set_read_timeout(Some(Duration::from_millis(500)))?;

    let listen_thread = {
        let shutdown = Arc::clone(&shutdown);
        let registry = registry.clone();
        let config = config.clone();
        thread::spawn(move || {
            run_listen_loop(&socket, &config, &registry, &shutdown);
        })
    };

    Ok(DiscoveryHandle {
        shutdown,
        broadcast_thread: None,
        listen_thread: Some(listen_thread),
        registry,
        config,
    })
}

/// Run discovery in listen-only mode for a bounded duration and return
/// the discovered peers.
pub fn discover_peers_for(
    config: DiscoveryConfig,
    duration: Duration,
) -> Result<Vec<DiscoveryNode>> {
    let handle = start_discovery_listener(config)?;
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        thread::sleep(Duration::from_millis(200));
    }
    let peers = handle.registry().peers();
    handle.stop();
    Ok(peers)
}

/// A newly discovered peer with its endpoint and advertised collections.
#[derive(Debug, Clone)]
pub struct PeerEvent {
    pub node_id: String,
    pub endpoint: String,
    pub collections: Vec<String>,
}

/// Monitors a [`DiscoveryRegistry`] for newly appearing peers.
///
/// Call `poll_new_peers()` to drain any peers that appeared since the last
/// poll. This allows callers to react to new peers (e.g. by creating
/// sync links) without giving the monitor ownership of a `Grove`.
pub struct AutoConnectMonitor {
    registry: DiscoveryRegistry,
    known: parking_lot::Mutex<std::collections::HashSet<String>>,
}

impl AutoConnectMonitor {
    /// Create a new monitor backed by the given registry.
    pub fn new(registry: DiscoveryRegistry) -> Self {
        // Snapshot existing peers so we only report *new* ones going forward.
        let existing: std::collections::HashSet<String> = registry
            .peers()
            .into_iter()
            .map(|p| p.message.node_id)
            .collect();
        Self {
            registry,
            known: parking_lot::Mutex::new(existing),
        }
    }

    /// Create a monitor from a [`DiscoveryHandle`].
    pub fn from_handle(handle: &DiscoveryHandle) -> Self {
        Self::new(handle.registry().clone())
    }

    /// Returns peers that have appeared since the last call to this method.
    pub fn poll_new_peers(&self) -> Vec<PeerEvent> {
        let current = self.registry.peers();
        let mut known = self.known.lock();
        let mut new_peers = Vec::new();
        for peer in current {
            if known.insert(peer.message.node_id.clone()) {
                new_peers.push(PeerEvent {
                    node_id: peer.message.node_id,
                    endpoint: peer.message.endpoint,
                    collections: peer.message.collections,
                });
            }
        }
        new_peers
    }

    /// Remove peers from the known set that are no longer in the registry.
    /// Returns the node IDs that were removed.
    pub fn poll_lost_peers(&self) -> Vec<String> {
        let current: std::collections::HashSet<String> = self
            .registry
            .peers()
            .into_iter()
            .map(|p| p.message.node_id)
            .collect();
        let mut known = self.known.lock();
        let lost: Vec<String> = known.difference(&current).cloned().collect();
        for id in &lost {
            known.remove(id);
        }
        lost
    }

    /// Access the underlying registry.
    pub fn registry(&self) -> &DiscoveryRegistry {
        &self.registry
    }

    /// Number of currently tracked (known) peers.
    pub fn known_count(&self) -> usize {
        self.known.lock().len()
    }
}

fn run_broadcast_loop(socket: &UdpSocket, config: &DiscoveryConfig, shutdown: &AtomicBool) {
    let target = format!("{}:{}", config.broadcast_addr, config.port);
    while !shutdown.load(Ordering::Relaxed) {
        let msg = DiscoveryMessage {
            node_id: config.node_id.clone(),
            collections: config.collections.clone(),
            endpoint: config.endpoint.clone(),
            timestamp: Utc::now(),
        };
        if let Ok(json) = serde_json::to_vec(&msg) {
            let _ = socket.send_to(&json, &target);
        }
        // Sleep in 500ms steps so we can check shutdown promptly.
        let steps = (config.broadcast_interval.as_millis() / 500).max(1) as u64;
        for _ in 0..steps {
            if shutdown.load(Ordering::Relaxed) {
                return;
            }
            thread::sleep(Duration::from_millis(500));
        }
    }
}

fn run_listen_loop(
    socket: &UdpSocket,
    config: &DiscoveryConfig,
    registry: &DiscoveryRegistry,
    shutdown: &AtomicBool,
) {
    let mut buf = [0u8; 4096];
    while !shutdown.load(Ordering::Relaxed) {
        match socket.recv_from(&mut buf) {
            Ok((len, _addr)) => {
                if let Ok(msg) = serde_json::from_slice::<DiscoveryMessage>(&buf[..len]) {
                    // Skip our own announcements.
                    if msg.node_id != config.node_id {
                        registry.upsert(msg);
                    }
                }
                registry.evict_stale(config.stale_timeout);
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                // Read timeout — just loop.
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::TimedOut => {
                // Windows uses TimedOut instead of WouldBlock.
            }
            Err(_) => {
                // Other errors — sleep briefly to avoid tight spin.
                thread::sleep(Duration::from_millis(100));
            }
        }
    }
}
