use crate::error::{Error, Result};
use std::future::Future;
use tokio::runtime::Runtime;

/// Centralized async-to-sync bridge.
///
/// Builds a single-threaded Tokio runtime (`current_thread`) with IO and time
/// drivers enabled, then exposes [`block_on`](Self::block_on) to run futures
/// synchronously. This is the same pattern used by cloud and RDBMS trunks.
pub struct BlockingRuntime {
    rt: Runtime,
}

impl BlockingRuntime {
    pub fn new() -> Result<Self> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()
            .map_err(|e| Error::storage(format!("tokio runtime: {e}")))?;
        Ok(Self { rt })
    }

    pub fn block_on<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(f)
    }
}
