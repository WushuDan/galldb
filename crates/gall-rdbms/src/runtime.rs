use gall::error::{Error, Result};
use std::future::Future;
use tokio::runtime::Runtime;

/// Shared async-to-sync bridge used by sqlx-based RDBMS trunks.
///
/// Builds a single-threaded Tokio runtime (current_thread) with IO and time
/// drivers enabled, then exposes `block_on` to run futures synchronously.
pub(crate) struct BlockingRuntime {
    rt: Runtime,
}

impl BlockingRuntime {
    pub fn new() -> Result<Self> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()
            .map_err(|e| Error::storage(format!("tokio runtime: {e}")))?;
        Ok(Self { rt })
    }

    pub fn block_on<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(f)
    }
}
