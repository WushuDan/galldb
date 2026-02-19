use crate::error::{Error, Result};
use crate::runtime::BlockingRuntime;
use crate::trunk::{ChangeSet, Trunk, TrunkCapabilities};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// Boxed future returning `Result<Option<Vec<u8>>>` — used by [`AsyncTrunk::crack_bytes`].
pub type BoxCrackFuture<'a> = Pin<Box<dyn Future<Output = Result<Option<Vec<u8>>>> + Send + 'a>>;

/// Boxed future returning `Result<Vec<(String, Vec<u8>)>>` — used by [`AsyncTrunk::crack_all_bytes`].
pub type BoxCrackAllFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<(String, Vec<u8>)>>> + Send + 'a>>;

/// Boxed future returning `Result<Vec<Vec<u8>>>` — used by [`AsyncTrunk::crack_history_bytes`].
pub type BoxHistoryFuture<'a> = Pin<Box<dyn Future<Output = Result<Vec<Vec<u8>>>> + Send + 'a>>;

/// Async counterpart of [`Trunk`].
///
/// Methods mirror `Trunk` but return boxed futures, keeping the trait
/// object-safe (no `async fn in trait`, no `async_trait` crate).
///
/// `capabilities()` remains synchronous — it returns a simple struct with no
/// I/O involved.
pub trait AsyncTrunk: Send + Sync {
    fn stash_bytes<'a>(
        &'a self,
        id: &'a str,
        bytes: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

    fn crack_bytes<'a>(&'a self, id: &'a str) -> BoxCrackFuture<'a>;

    fn toss<'a>(&'a self, id: &'a str) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

    fn list_ids(&self) -> Pin<Box<dyn Future<Output = Result<Vec<String>>> + Send + '_>>;

    fn capabilities(&self) -> TrunkCapabilities;

    fn crack_all_bytes(&self) -> BoxCrackAllFuture<'_> {
        Box::pin(async move {
            let ids = self.list_ids().await?;
            let mut out = Vec::new();
            for id in ids {
                if let Some(b) = self.crack_bytes(&id).await? {
                    out.push((id, b));
                }
            }
            Ok(out)
        })
    }

    fn crack_history_bytes<'a>(&'a self, id: &'a str) -> BoxHistoryFuture<'a> {
        let _ = id;
        let trunk_type = self.capabilities().trunk_type;
        Box::pin(async move {
            Err(Error::unsupported(format!(
                "{trunk_type} does not support history"
            )))
        })
    }

    fn export_changes(&self) -> Pin<Box<dyn Future<Output = Result<ChangeSet>> + Send + '_>> {
        Box::pin(async move {
            let all = self.crack_all_bytes().await?;
            let records = all
                .into_iter()
                .map(|(id, data)| crate::trunk::ChangeRecord {
                    id: id.into(),
                    data,
                    timestamp: chrono::Utc::now(),
                })
                .collect();
            Ok(ChangeSet {
                collection: String::new(),
                records,
                exported_at: chrono::Utc::now(),
            })
        })
    }

    fn import_changes<'a>(
        &'a self,
        changeset: &'a ChangeSet,
    ) -> Pin<Box<dyn Future<Output = Result<usize>> + Send + 'a>> {
        Box::pin(async move {
            let mut count = 0;
            for record in &changeset.records {
                self.stash_bytes(&record.id, &record.data).await?;
                count += 1;
            }
            Ok(count)
        })
    }
}

// ---------------------------------------------------------------------------
// AsyncTrunkAdapter: AsyncTrunk → Trunk (sync wrapper)
// ---------------------------------------------------------------------------

/// Wraps an [`AsyncTrunk`] into a synchronous [`Trunk`] using a
/// [`BlockingRuntime`] to drive each future to completion.
pub struct AsyncTrunkAdapter {
    inner: Box<dyn AsyncTrunk>,
    rt: BlockingRuntime,
}

impl AsyncTrunkAdapter {
    pub fn new(inner: impl AsyncTrunk + 'static) -> Result<Self> {
        Ok(Self {
            inner: Box::new(inner),
            rt: BlockingRuntime::new()?,
        })
    }

    pub fn from_boxed(inner: Box<dyn AsyncTrunk>) -> Result<Self> {
        Ok(Self {
            inner,
            rt: BlockingRuntime::new()?,
        })
    }
}

impl Trunk for AsyncTrunkAdapter {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        self.rt.block_on(self.inner.stash_bytes(id, bytes))
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        self.rt.block_on(self.inner.crack_bytes(id))
    }

    fn toss(&self, id: &str) -> Result<()> {
        self.rt.block_on(self.inner.toss(id))
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        self.rt.block_on(self.inner.list_ids())
    }

    fn capabilities(&self) -> TrunkCapabilities {
        let mut caps = self.inner.capabilities();
        caps.supports_async = true;
        caps
    }

    fn crack_all_bytes(&self) -> Result<Vec<(String, Vec<u8>)>> {
        self.rt.block_on(self.inner.crack_all_bytes())
    }

    fn crack_history_bytes(&self, id: &str) -> Result<Vec<Vec<u8>>> {
        self.rt.block_on(self.inner.crack_history_bytes(id))
    }

    fn export_changes(&self) -> Result<ChangeSet> {
        self.rt.block_on(self.inner.export_changes())
    }

    fn import_changes(&self, changeset: &ChangeSet) -> Result<usize> {
        self.rt.block_on(self.inner.import_changes(changeset))
    }
}

// ---------------------------------------------------------------------------
// SyncTrunkAdapter: Trunk → AsyncTrunk (async wrapper)
// ---------------------------------------------------------------------------

/// Wraps a synchronous [`Trunk`] into an [`AsyncTrunk`] by running each
/// operation inside [`tokio::task::spawn_blocking`].
///
/// Requires a multi-threaded Tokio runtime (the default `#[tokio::main]`).
pub struct SyncTrunkAdapter {
    inner: Arc<Box<dyn Trunk>>,
}

impl SyncTrunkAdapter {
    pub fn new(inner: impl Trunk + 'static) -> Self {
        Self {
            inner: Arc::new(Box::new(inner)),
        }
    }

    pub fn from_boxed(inner: Box<dyn Trunk>) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }
}

impl AsyncTrunk for SyncTrunkAdapter {
    fn stash_bytes<'a>(
        &'a self,
        id: &'a str,
        bytes: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let inner = Arc::clone(&self.inner);
        let id = id.to_string();
        let bytes = bytes.to_vec();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || inner.stash_bytes(&id, &bytes))
                .await
                .map_err(|e| Error::storage(format!("spawn_blocking: {e}")))?
        })
    }

    fn crack_bytes<'a>(&'a self, id: &'a str) -> BoxCrackFuture<'a> {
        let inner = Arc::clone(&self.inner);
        let id = id.to_string();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || inner.crack_bytes(&id))
                .await
                .map_err(|e| Error::storage(format!("spawn_blocking: {e}")))?
        })
    }

    fn toss<'a>(&'a self, id: &'a str) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let inner = Arc::clone(&self.inner);
        let id = id.to_string();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || inner.toss(&id))
                .await
                .map_err(|e| Error::storage(format!("spawn_blocking: {e}")))?
        })
    }

    fn list_ids(&self) -> Pin<Box<dyn Future<Output = Result<Vec<String>>> + Send + '_>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || inner.list_ids())
                .await
                .map_err(|e| Error::storage(format!("spawn_blocking: {e}")))?
        })
    }

    fn capabilities(&self) -> TrunkCapabilities {
        self.inner.capabilities()
    }

    fn crack_all_bytes(&self) -> BoxCrackAllFuture<'_> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || inner.crack_all_bytes())
                .await
                .map_err(|e| Error::storage(format!("spawn_blocking: {e}")))?
        })
    }

    fn crack_history_bytes<'a>(&'a self, id: &'a str) -> BoxHistoryFuture<'a> {
        let inner = Arc::clone(&self.inner);
        let id = id.to_string();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || inner.crack_history_bytes(&id))
                .await
                .map_err(|e| Error::storage(format!("spawn_blocking: {e}")))?
        })
    }

    fn export_changes(&self) -> Pin<Box<dyn Future<Output = Result<ChangeSet>> + Send + '_>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || inner.export_changes())
                .await
                .map_err(|e| Error::storage(format!("spawn_blocking: {e}")))?
        })
    }

    fn import_changes<'a>(
        &'a self,
        changeset: &'a ChangeSet,
    ) -> Pin<Box<dyn Future<Output = Result<usize>> + Send + 'a>> {
        let inner = Arc::clone(&self.inner);
        let changeset = changeset.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || inner.import_changes(&changeset))
                .await
                .map_err(|e| Error::storage(format!("spawn_blocking: {e}")))?
        })
    }
}
