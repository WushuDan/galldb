use crate::runtime::BlockingRuntime;
use azure_data_tables::prelude::*;
use azure_storage::StorageCredentials;
use gall::error::{Error, Result};
use gall::trunk::{require_collection_name, Trunk, TrunkCapabilities};
use serde::{Deserialize, Serialize};

/// Azure Table Storage-backed trunk.
///
/// Layout: PartitionKey = collection, RowKey = id, data = base64-encoded bytes.
pub struct AzureTableTrunk {
    table_client: TableClient,
    collection: String,
    rt: BlockingRuntime,
}

#[derive(Debug, Serialize, Deserialize)]
struct GallEntity {
    #[serde(rename = "PartitionKey")]
    partition_key: String,
    #[serde(rename = "RowKey")]
    row_key: String,
    data: String,
}

impl AzureTableTrunk {
    /// Create a new Azure Table trunk from explicit credentials.
    pub fn new(
        account: impl Into<String>,
        table_name: impl Into<String>,
        collection: impl Into<String>,
        credentials: StorageCredentials,
    ) -> Result<Self> {
        let collection = collection.into();
        require_collection_name(&collection)?;
        let rt = BlockingRuntime::new()?;
        let table_service = TableServiceClient::new(account, credentials);
        let table_client = table_service.table_client(table_name);
        Ok(Self {
            table_client,
            collection,
            rt,
        })
    }

    /// Create a trunk using the Azurite/emulator default credentials.
    pub fn emulator(table_name: impl Into<String>, collection: impl Into<String>) -> Result<Self> {
        let collection = collection.into();
        require_collection_name(&collection)?;
        let rt = BlockingRuntime::new()?;
        let table_service =
            TableServiceClient::new("devstoreaccount1", StorageCredentials::emulator());
        let table_client = table_service.table_client(table_name);
        Ok(Self {
            table_client,
            collection,
            rt,
        })
    }

    /// Create a trunk from an access key.
    pub fn from_access_key(
        account: impl Into<String>,
        access_key: impl Into<String>,
        table_name: impl Into<String>,
        collection: impl Into<String>,
    ) -> Result<Self> {
        let account = account.into();
        let key: String = access_key.into();
        let credentials = StorageCredentials::access_key(&account, key);
        Self::new(account, table_name, collection, credentials)
    }

    /// Create the table if it doesn't exist. Convenience for testing with Azurite.
    pub fn ensure_table(&self) -> Result<()> {
        match self.rt.block_on(self.table_client.create().into_future()) {
            Ok(_) => Ok(()),
            Err(e) => {
                let msg = format!("{e}");
                if msg.contains("TableAlreadyExists") || msg.contains("409") {
                    Ok(())
                } else {
                    Err(Error::storage(format!("azure-table create: {e}")))
                }
            }
        }
    }
}

fn base64_encode(bytes: &[u8]) -> String {
    const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut result = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let triple = (b0 << 16) | (b1 << 8) | b2;
        result.push(CHARS[(triple >> 18 & 0x3F) as usize] as char);
        result.push(CHARS[(triple >> 12 & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            result.push(CHARS[(triple >> 6 & 0x3F) as usize] as char);
        } else {
            result.push('=');
        }
        if chunk.len() > 2 {
            result.push(CHARS[(triple & 0x3F) as usize] as char);
        } else {
            result.push('=');
        }
    }
    result
}

fn base64_decode(input: &str) -> std::result::Result<Vec<u8>, String> {
    fn val(c: u8) -> std::result::Result<u32, String> {
        match c {
            b'A'..=b'Z' => Ok((c - b'A') as u32),
            b'a'..=b'z' => Ok((c - b'a' + 26) as u32),
            b'0'..=b'9' => Ok((c - b'0' + 52) as u32),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(format!("invalid base64 char: {c}")),
        }
    }

    let input: Vec<u8> = input
        .bytes()
        .filter(|b| *b != b'\n' && *b != b'\r')
        .collect();
    let mut out = Vec::new();
    for chunk in input.chunks(4) {
        let len = chunk.iter().filter(|&&b| b != b'=').count();
        if len < 2 {
            break;
        }
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        out.push(((a << 2) | (b >> 4)) as u8);
        if len > 2 {
            let c = val(chunk[2])?;
            out.push(((b << 4) | (c >> 2)) as u8);
            if len > 3 {
                let d = val(chunk[3])?;
                out.push(((c << 6) | d) as u8);
            }
        }
    }
    Ok(out)
}

impl Trunk for AzureTableTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        let entity = GallEntity {
            partition_key: self.collection.clone(),
            row_key: id.to_string(),
            data: base64_encode(bytes),
        };
        let entity_client = self
            .table_client
            .partition_key_client(&self.collection)
            .entity_client(id);
        self.rt
            .block_on(
                entity_client
                    .insert_or_replace(&entity)
                    .map_err(|e| Error::storage(format!("azure-table upsert: {e}")))?
                    .into_future(),
            )
            .map_err(|e| Error::storage(format!("azure-table upsert: {e}")))?;
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let entity_client = self
            .table_client
            .partition_key_client(&self.collection)
            .entity_client(id);
        let result = self
            .rt
            .block_on(entity_client.get::<GallEntity>().into_future());

        match result {
            Ok(resp) => {
                let decoded = base64_decode(&resp.entity.data)
                    .map_err(|e| Error::storage(format!("azure-table decode: {e}")))?;
                Ok(Some(decoded))
            }
            Err(e) => {
                if is_not_found(&e) {
                    Ok(None)
                } else {
                    Err(Error::storage(format!("azure-table get: {e}")))
                }
            }
        }
    }

    fn toss(&self, id: &str) -> Result<()> {
        let entity_client = self
            .table_client
            .partition_key_client(&self.collection)
            .entity_client(id);
        let result = self.rt.block_on(entity_client.delete().into_future());
        match result {
            Ok(_) => Ok(()),
            Err(e) => {
                if is_not_found(&e) {
                    Ok(())
                } else {
                    Err(Error::storage(format!("azure-table delete: {e}")))
                }
            }
        }
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        use futures::StreamExt;
        let filter = format!("PartitionKey eq '{}'", self.collection);
        let mut ids = Vec::new();
        let mut stream = self
            .table_client
            .query()
            .filter(filter)
            .into_stream::<GallEntity>();

        self.rt.block_on(async {
            while let Some(page) = stream.next().await {
                let page: azure_data_tables::operations::QueryEntityResponse<GallEntity> =
                    page.map_err(|e| Error::storage(format!("azure-table list: {e}")))?;
                for entity in &page.entities {
                    ids.push(entity.row_key.clone());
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
            trunk_type: "azure-table",
            ..Default::default()
        }
    }
}

fn is_not_found(err: &azure_storage::Error) -> bool {
    let msg = format!("{err}");
    msg.contains("404") || msg.contains("ResourceNotFound") || msg.contains("not found")
}
