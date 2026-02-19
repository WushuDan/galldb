use crate::error::{Error, Result};
use crate::model::DocId;
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ChangeRecord {
    pub id: DocId,
    pub data: Vec<u8>,
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ChangeSet {
    pub collection: String,
    pub records: Vec<ChangeRecord>,
    pub exported_at: DateTime<Utc>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct TrunkCapabilities {
    pub supports_history: bool,
    pub supports_sync: bool,
    pub is_durable: bool,
    pub supports_async: bool,
    pub supports_native_indexes: bool,
    pub supports_full_text_search: bool,
    pub supports_computed_indexes: bool,
    pub trunk_type: &'static str,
}

impl Default for TrunkCapabilities {
    fn default() -> Self {
        Self {
            supports_history: false,
            supports_sync: false,
            is_durable: false,
            supports_async: false,
            supports_native_indexes: false,
            supports_full_text_search: false,
            supports_computed_indexes: false,
            trunk_type: "unknown",
        }
    }
}

pub trait Trunk: Send + Sync {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()>;
    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>>;
    fn toss(&self, id: &str) -> Result<()>;
    fn list_ids(&self) -> Result<Vec<String>>;
    fn capabilities(&self) -> TrunkCapabilities;

    fn crack_all_bytes(&self) -> Result<Vec<(String, Vec<u8>)>> {
        let mut out = Vec::new();
        for id in self.list_ids()? {
            if let Some(b) = self.crack_bytes(&id)? {
                out.push((id, b));
            }
        }
        Ok(out)
    }

    /// Retrieve all historical versions of a document (oldest first).
    ///
    /// The default implementation returns [`Error::Unsupported`] — only
    /// backends that set `supports_history: true` in their capabilities
    /// need to override this.
    fn crack_history_bytes(&self, id: &str) -> Result<Vec<Vec<u8>>> {
        let _ = id;
        Err(Error::unsupported(format!(
            "{} does not support history",
            self.capabilities().trunk_type
        )))
    }

    /// Export all data as a portable ChangeSet.
    fn export_changes(&self) -> Result<ChangeSet> {
        let all = self.crack_all_bytes()?;
        let records = all
            .into_iter()
            .map(|(id, data)| ChangeRecord {
                id: id.into(),
                data,
                timestamp: Utc::now(),
            })
            .collect();
        Ok(ChangeSet {
            collection: String::new(),
            records,
            exported_at: Utc::now(),
        })
    }

    /// Export data changed since the given timestamp as a portable ChangeSet.
    ///
    /// The default implementation filters the full export by record
    /// timestamp. Backends can override for efficiency.
    fn export_changes_since(&self, since: DateTime<Utc>) -> Result<ChangeSet> {
        let mut changeset = self.export_changes()?;
        changeset.records.retain(|r| r.timestamp >= since);
        Ok(changeset)
    }

    /// Import a ChangeSet, overwriting existing data.
    fn import_changes(&self, changeset: &ChangeSet) -> Result<usize> {
        let mut count = 0;
        for record in &changeset.records {
            self.stash_bytes(&record.id, &record.data)?;
            count += 1;
        }
        Ok(count)
    }
}

pub fn require_collection_name(collection: &str) -> Result<()> {
    if collection.trim().is_empty() {
        return Err(Error::invalid("collection name must be non-empty"));
    }
    if collection.contains(std::path::MAIN_SEPARATOR)
        || collection.contains('/')
        || collection.contains('\\')
    {
        return Err(Error::invalid(
            "collection name must not contain path separators",
        ));
    }
    Ok(())
}
