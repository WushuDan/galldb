use crate::error::{Error, Result};
use crate::trunk::{Trunk, TrunkCapabilities};
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

/// In-memory `BTreeMap`-backed trunk with optional file persistence.
///
/// Data is kept sorted by key in memory.  If a `path` is provided,
/// the entire map is serialised to disk on every write (simple but
/// correct).  On construction the file is loaded to restore state.
pub struct BTreeTrunk {
    map: RwLock<BTreeMap<String, Vec<u8>>>,
    path: Option<PathBuf>,
}

impl BTreeTrunk {
    /// Create an in-memory-only BTree trunk (non-durable).
    pub fn in_memory() -> Self {
        Self {
            map: RwLock::new(BTreeMap::new()),
            path: None,
        }
    }

    /// Create a BTree trunk backed by a file at `path`.
    pub fn persistent(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let map = if path.exists() {
            let bytes = fs::read(&path)?;
            serde_json::from_slice(&bytes).map_err(|e| Error::serialization(e.to_string()))?
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            map: RwLock::new(map),
            path: Some(path),
        })
    }

    fn flush(&self) -> Result<()> {
        if let Some(ref path) = self.path {
            let map = self.map.read();
            let bytes =
                serde_json::to_vec(&*map).map_err(|e| Error::serialization(e.to_string()))?;
            let tmp = path.with_extension("tmp");
            fs::write(&tmp, &bytes)?;
            fs::rename(&tmp, path)?;
        }
        Ok(())
    }
}

impl Trunk for BTreeTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        self.map.write().insert(id.to_string(), bytes.to_vec());
        self.flush()
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.map.read().get(id).cloned())
    }

    fn toss(&self, id: &str) -> Result<()> {
        self.map.write().remove(id);
        self.flush()
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        Ok(self.map.read().keys().cloned().collect())
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: self.path.is_some(),
            trunk_type: "btree",
            ..Default::default()
        }
    }
}
