use crate::error::{Error, Result};
use crate::trunk::{require_collection_name, Trunk, TrunkCapabilities};
use parking_lot::Mutex;
use std::fs;
use std::path::{Path, PathBuf};

/// Environment variable for overriding the default durable-local data directory.
pub const DEFAULT_DATA_DIR_ENV: &str = "GALL_DATA_DIR";
/// Default directory name used by the durable-local profile.
pub const DEFAULT_DATA_DIR_NAME: &str = ".gall-data";

/// Resolve the default durable-local base directory.
pub fn default_data_dir() -> PathBuf {
    match std::env::var(DEFAULT_DATA_DIR_ENV) {
        Ok(val) if !val.trim().is_empty() => PathBuf::from(val),
        _ => PathBuf::from(DEFAULT_DATA_DIR_NAME),
    }
}

#[derive(Debug)]
pub struct FileTrunk {
    base: PathBuf,
    collection: String,
    lock: Mutex<()>,
}

impl FileTrunk {
    pub fn new(base: impl Into<PathBuf>, collection: impl Into<String>) -> Result<Self> {
        let base = base.into();
        let collection = collection.into();
        require_collection_name(&collection)?;
        Ok(Self {
            base,
            collection,
            lock: Mutex::new(()),
        })
    }

    fn dir(&self) -> PathBuf {
        self.base.join(&self.collection)
    }

    fn path_for(&self, id: &str) -> PathBuf {
        let safe = id.replace(['/', '\\'], "_");
        self.dir().join(format!("{safe}.gall"))
    }

    fn ensure_dir(&self) -> Result<()> {
        fs::create_dir_all(self.dir())?;
        Ok(())
    }

    fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
        let tmp = path.with_extension("tmp");
        fs::write(&tmp, bytes)?;
        fs::rename(&tmp, path)?;
        Ok(())
    }
}

impl Trunk for FileTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        let _g = self.lock.lock();
        self.ensure_dir()?;
        let path = self.path_for(id);
        Self::atomic_write(&path, bytes)?;
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let path = self.path_for(id);
        match fs::read(&path) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Io(e)),
        }
    }

    fn toss(&self, id: &str) -> Result<()> {
        let _g = self.lock.lock();
        let path = self.path_for(id);
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::Io(e)),
        }
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        let dir = self.dir();
        let mut out = Vec::new();
        let entries = match fs::read_dir(&dir) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(out),
            Err(e) => return Err(Error::Io(e)),
        };
        for ent in entries {
            let ent = ent?;
            let p = ent.path();
            if p.extension().and_then(|s| s.to_str()) != Some("gall") {
                continue;
            }
            if let Some(stem) = p.file_stem().and_then(|s| s.to_str()) {
                out.push(stem.to_string());
            }
        }
        Ok(out)
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: true,
            trunk_type: "file",
            ..Default::default()
        }
    }
}
