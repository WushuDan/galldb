use crate::runtime::BlockingRuntime;
use azure_storage::StorageCredentials;
use azure_storage_blobs::prelude::*;
use gall::error::{Error, Result};
use gall::trunk::{require_collection_name, Trunk, TrunkCapabilities};

/// Azure Blob Storage-backed trunk.
///
/// Blob name layout: `{prefix}{collection}/{id}`
pub struct AzureBlobTrunk {
    container_client: ContainerClient,
    collection: String,
    prefix: String,
    rt: BlockingRuntime,
}

impl AzureBlobTrunk {
    /// Create a new Azure Blob trunk from explicit credentials.
    pub fn new(
        account: impl Into<String>,
        container: impl Into<String>,
        collection: impl Into<String>,
        prefix: impl Into<String>,
        credentials: StorageCredentials,
    ) -> Result<Self> {
        let collection = collection.into();
        require_collection_name(&collection)?;
        let rt = BlockingRuntime::new()?;
        let container_client = ClientBuilder::new(account, credentials).container_client(container);
        Ok(Self {
            container_client,
            collection,
            prefix: prefix.into(),
            rt,
        })
    }

    /// Create a trunk using the Azurite/emulator default credentials.
    pub fn emulator(container: impl Into<String>, collection: impl Into<String>) -> Result<Self> {
        let collection = collection.into();
        require_collection_name(&collection)?;
        let rt = BlockingRuntime::new()?;
        let container_client = ClientBuilder::emulator().container_client(container);
        Ok(Self {
            container_client,
            collection,
            prefix: String::new(),
            rt,
        })
    }

    /// Create a trunk from an access key (read from env or config).
    pub fn from_access_key(
        account: impl Into<String>,
        access_key: impl Into<String>,
        container: impl Into<String>,
        collection: impl Into<String>,
    ) -> Result<Self> {
        let account = account.into();
        let key: String = access_key.into();
        let credentials = StorageCredentials::access_key(&account, key);
        Self::new(account, container, collection, "", credentials)
    }

    fn blob_name(&self, id: &str) -> String {
        format!("{}{}/{}", self.prefix, self.collection, id)
    }

    fn dir_prefix(&self) -> String {
        format!("{}{}/", self.prefix, self.collection)
    }

    fn blob_client(&self, id: &str) -> BlobClient {
        self.container_client.blob_client(self.blob_name(id))
    }
}

impl Trunk for AzureBlobTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        self.rt
            .block_on(
                self.blob_client(id)
                    .put_block_blob(bytes.to_vec())
                    .into_future(),
            )
            .map_err(|e| Error::storage(format!("azure-blob put: {e}")))?;
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        match self.rt.block_on(self.blob_client(id).get_content()) {
            Ok(data) => Ok(Some(data)),
            Err(e) => {
                if is_not_found(&e) {
                    Ok(None)
                } else {
                    Err(Error::storage(format!("azure-blob get: {e}")))
                }
            }
        }
    }

    fn toss(&self, id: &str) -> Result<()> {
        match self
            .rt
            .block_on(self.blob_client(id).delete().into_future())
        {
            Ok(_) => Ok(()),
            Err(e) => {
                if is_not_found(&e) {
                    Ok(())
                } else {
                    Err(Error::storage(format!("azure-blob delete: {e}")))
                }
            }
        }
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        use futures::StreamExt;
        let dir = self.dir_prefix();
        let mut ids = Vec::new();
        let mut stream = self
            .container_client
            .list_blobs()
            .prefix(dir.clone())
            .into_stream();

        self.rt.block_on(async {
            while let Some(page) = stream.next().await {
                let page = page.map_err(|e| Error::storage(format!("azure-blob list: {e}")))?;
                for blob in page.blobs.blobs() {
                    if let Some(id) = blob.name.strip_prefix(&dir) {
                        if !id.is_empty() {
                            ids.push(id.to_string());
                        }
                    }
                }
            }
            Ok::<_, Error>(())
        })?;

        ids.sort();
        Ok(ids)
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: true,
            trunk_type: "azure-blob",
            ..Default::default()
        }
    }
}

fn is_not_found(err: &azure_storage::Error) -> bool {
    let msg = format!("{err}");
    msg.contains("404") || msg.contains("BlobNotFound") || msg.contains("not found")
}
