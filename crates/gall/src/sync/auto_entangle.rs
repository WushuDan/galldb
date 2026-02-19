use crate::error::Result;
use crate::sync::discovery::{AutoConnectMonitor, PeerEvent};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tracing::{debug, info, warn};

/// Closure invoked when a new peer is discovered. Returns the number
/// of connections established (for logging). Callers capture their own
/// `Arc<Tree<T>>` / `Grove` in the closure.
pub type PeerConnectFn = Box<dyn Fn(&PeerEvent) -> Result<usize> + Send + Sync>;

/// Optional closure invoked when a previously known peer is lost.
pub type PeerDisconnectFn = Box<dyn Fn(&str) -> Result<()> + Send + Sync>;

/// Configuration for the auto-entangle background loop.
#[derive(Debug, Clone)]
pub struct AutoEntangleConfig {
    /// How often to poll for new/lost peers.
    pub poll_interval: Duration,
}

impl Default for AutoEntangleConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(5),
        }
    }
}

/// Handle for the auto-entangle background thread.
/// Signals the thread to stop when dropped.
pub struct AutoEntangleHandle {
    shutdown: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl AutoEntangleHandle {
    /// Signal the auto-entangle thread to stop.
    pub fn stop(&self) {
        self.shutdown.store(true, Ordering::Relaxed);
    }

    /// Check whether the background thread is still running.
    pub fn is_running(&self) -> bool {
        !self.shutdown.load(Ordering::Relaxed)
    }
}

impl Drop for AutoEntangleHandle {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

/// Start a background thread that polls for new/lost peers and invokes
/// the provided callbacks.
///
/// Uses type-erased closures so callers can capture their own
/// `Arc<Tree<T>>` / Grove without coupling to generics.
pub fn start_auto_entangle(
    monitor: AutoConnectMonitor,
    config: AutoEntangleConfig,
    on_connect: PeerConnectFn,
    on_disconnect: Option<PeerDisconnectFn>,
) -> AutoEntangleHandle {
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_clone = shutdown.clone();

    let thread = thread::spawn(move || {
        info!(
            poll_interval_ms = config.poll_interval.as_millis(),
            "auto-entangle started"
        );

        loop {
            // Sleep in 250ms steps for responsive shutdown.
            let steps = (config.poll_interval.as_millis() / 250).max(1) as u64;
            for _ in 0..steps {
                if shutdown_clone.load(Ordering::Relaxed) {
                    info!("auto-entangle shutting down");
                    return;
                }
                thread::sleep(Duration::from_millis(250));
            }

            if shutdown_clone.load(Ordering::Relaxed) {
                return;
            }

            // Poll for new peers.
            let new_peers = monitor.poll_new_peers();
            for peer in &new_peers {
                debug!(node_id = %peer.node_id, "new peer discovered");
                match on_connect(peer) {
                    Ok(n) => {
                        info!(
                            node_id = %peer.node_id,
                            connections = n,
                            "peer connected"
                        );
                    }
                    Err(e) => {
                        warn!(
                            node_id = %peer.node_id,
                            error = %e,
                            "failed to connect to peer"
                        );
                    }
                }
            }

            // Poll for lost peers.
            let lost = monitor.poll_lost_peers();
            if let Some(ref disconnect) = on_disconnect {
                for node_id in &lost {
                    debug!(node_id, "peer lost");
                    if let Err(e) = disconnect(node_id) {
                        warn!(node_id, error = %e, "failed to disconnect peer");
                    }
                }
            }
        }
    });

    AutoEntangleHandle {
        shutdown,
        thread: Some(thread),
    }
}
