use crate::backends::btree::BTreeTrunk;
use crate::backends::docstore::DocStoreTrunk;
use crate::backends::file::FileTrunk;
use crate::backends::memory::MemoryTrunk;
use crate::error::{Error, Result};
use crate::trunk::{Trunk, TrunkCapabilities};
use parking_lot::RwLock;
use std::collections::HashMap;

#[derive(Debug, Clone, serde::Serialize)]
pub struct TrunkMetadata {
    pub id: &'static str,
    pub name: &'static str,
    pub description: &'static str,
    pub required_config: &'static [&'static str],
    pub optional_config: &'static [ConfigDefault],
    pub capabilities: TrunkCapabilities,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ConfigDefault {
    pub key: &'static str,
    pub default: &'static str,
    pub description: &'static str,
}

pub trait TrunkFactory: Send + Sync {
    fn metadata(&self) -> &TrunkMetadata;
    fn create(&self, collection: &str, config: &HashMap<String, String>) -> Result<Box<dyn Trunk>>;

    fn validate_config(&self, config: &HashMap<String, String>) -> Vec<String> {
        let meta = self.metadata();
        let mut errors = Vec::new();
        for &key in meta.required_config {
            if !config.contains_key(key) {
                errors.push(format!("missing required config key: {key}"));
            }
        }
        errors
    }
}

pub struct Nursery {
    factories: RwLock<HashMap<String, Box<dyn TrunkFactory>>>,
}

impl Nursery {
    pub fn new() -> Self {
        Self {
            factories: RwLock::new(HashMap::new()),
        }
    }

    pub fn with_builtins() -> Self {
        let n = Self::new();
        n.register(Box::new(MemoryTrunkFactory)).ok();
        n.register(Box::new(FileTrunkFactory)).ok();
        n.register(Box::new(BTreeMemoryTrunkFactory)).ok();
        n.register(Box::new(BTreePersistentTrunkFactory)).ok();
        n.register(Box::new(DocStoreTrunkFactory)).ok();
        #[cfg(feature = "git")]
        n.register(Box::new(GitTrunkFactory)).ok();
        n
    }

    pub fn register(&self, factory: Box<dyn TrunkFactory>) -> Result<()> {
        let id = factory.metadata().id.to_string();
        let mut map = self.factories.write();
        if map.contains_key(&id) {
            return Err(Error::invalid(format!(
                "trunk factory already registered: {id}"
            )));
        }
        map.insert(id, factory);
        Ok(())
    }

    pub fn register_or_skip(&self, factory: Box<dyn TrunkFactory>) -> bool {
        let id = factory.metadata().id.to_string();
        let mut map = self.factories.write();
        if map.contains_key(&id) {
            return false;
        }
        map.insert(id, factory);
        true
    }

    pub fn create(
        &self,
        id: &str,
        collection: &str,
        config: &HashMap<String, String>,
    ) -> Result<Box<dyn Trunk>> {
        let map = self.factories.read();
        let factory = map
            .get(id)
            .ok_or_else(|| Error::invalid(format!("unknown trunk type: {id}")))?;
        let errors = factory.validate_config(config);
        if !errors.is_empty() {
            return Err(Error::invalid(errors.join("; ")));
        }
        factory.create(collection, config)
    }

    pub fn validate(&self, id: &str, config: &HashMap<String, String>) -> Result<Vec<String>> {
        let map = self.factories.read();
        let factory = map
            .get(id)
            .ok_or_else(|| Error::invalid(format!("unknown trunk type: {id}")))?;
        Ok(factory.validate_config(config))
    }

    pub fn catalog(&self) -> Vec<TrunkMetadata> {
        let map = self.factories.read();
        let mut entries: Vec<TrunkMetadata> = map.values().map(|f| f.metadata().clone()).collect();
        entries.sort_by(|a, b| a.id.cmp(b.id));
        entries
    }

    pub fn get_metadata(&self, id: &str) -> Option<TrunkMetadata> {
        let map = self.factories.read();
        map.get(id).map(|f| f.metadata().clone())
    }

    pub fn list_ids(&self) -> Vec<String> {
        let map = self.factories.read();
        let mut ids: Vec<String> = map.keys().cloned().collect();
        ids.sort();
        ids
    }

    pub fn contains(&self, id: &str) -> bool {
        self.factories.read().contains_key(id)
    }

    pub fn len(&self) -> usize {
        self.factories.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.factories.read().is_empty()
    }
}

impl Default for Nursery {
    fn default() -> Self {
        Self::with_builtins()
    }
}

// ---------------------------------------------------------------------------
// Built-in factories
// ---------------------------------------------------------------------------

struct MemoryTrunkFactory;

impl TrunkFactory for MemoryTrunkFactory {
    fn metadata(&self) -> &TrunkMetadata {
        static META: TrunkMetadata = TrunkMetadata {
            id: "memory",
            name: "Memory",
            description: "In-memory non-durable trunk",
            required_config: &[],
            optional_config: &[],
            capabilities: TrunkCapabilities {
                supports_history: false,
                supports_sync: false,
                is_durable: false,
                supports_async: false,
                supports_native_indexes: false,
                supports_full_text_search: false,
                supports_computed_indexes: false,
                trunk_type: "memory",
            },
        };
        &META
    }

    fn create(
        &self,
        _collection: &str,
        _config: &HashMap<String, String>,
    ) -> Result<Box<dyn Trunk>> {
        Ok(Box::new(MemoryTrunk::new()))
    }
}

struct FileTrunkFactory;

impl TrunkFactory for FileTrunkFactory {
    fn metadata(&self) -> &TrunkMetadata {
        static META: TrunkMetadata = TrunkMetadata {
            id: "file",
            name: "File",
            description: "Filesystem-backed durable trunk with atomic writes",
            required_config: &["base_dir"],
            optional_config: &[],
            capabilities: TrunkCapabilities {
                supports_history: false,
                supports_sync: false,
                is_durable: true,
                supports_async: false,
                supports_native_indexes: false,
                supports_full_text_search: false,
                supports_computed_indexes: false,
                trunk_type: "file",
            },
        };
        &META
    }

    fn create(&self, collection: &str, config: &HashMap<String, String>) -> Result<Box<dyn Trunk>> {
        let base_dir = config
            .get("base_dir")
            .ok_or_else(|| Error::invalid("missing required config key: base_dir"))?;
        Ok(Box::new(FileTrunk::new(base_dir, collection)?))
    }
}

struct BTreeMemoryTrunkFactory;

impl TrunkFactory for BTreeMemoryTrunkFactory {
    fn metadata(&self) -> &TrunkMetadata {
        static META: TrunkMetadata = TrunkMetadata {
            id: "btree-memory",
            name: "BTree (Memory)",
            description: "In-memory BTreeMap-backed trunk",
            required_config: &[],
            optional_config: &[],
            capabilities: TrunkCapabilities {
                supports_history: false,
                supports_sync: false,
                is_durable: false,
                supports_async: false,
                supports_native_indexes: false,
                supports_full_text_search: false,
                supports_computed_indexes: false,
                trunk_type: "btree",
            },
        };
        &META
    }

    fn create(
        &self,
        _collection: &str,
        _config: &HashMap<String, String>,
    ) -> Result<Box<dyn Trunk>> {
        Ok(Box::new(BTreeTrunk::in_memory()))
    }
}

struct BTreePersistentTrunkFactory;

impl TrunkFactory for BTreePersistentTrunkFactory {
    fn metadata(&self) -> &TrunkMetadata {
        static META: TrunkMetadata = TrunkMetadata {
            id: "btree-persistent",
            name: "BTree (Persistent)",
            description: "BTreeMap-backed trunk with JSON file persistence",
            required_config: &["path"],
            optional_config: &[],
            capabilities: TrunkCapabilities {
                supports_history: false,
                supports_sync: false,
                is_durable: true,
                supports_async: false,
                supports_native_indexes: false,
                supports_full_text_search: false,
                supports_computed_indexes: false,
                trunk_type: "btree",
            },
        };
        &META
    }

    fn create(
        &self,
        _collection: &str,
        config: &HashMap<String, String>,
    ) -> Result<Box<dyn Trunk>> {
        let path = config
            .get("path")
            .ok_or_else(|| Error::invalid("missing required config key: path"))?;
        Ok(Box::new(BTreeTrunk::persistent(path)?))
    }
}

struct DocStoreTrunkFactory;

impl TrunkFactory for DocStoreTrunkFactory {
    fn metadata(&self) -> &TrunkMetadata {
        static META: TrunkMetadata = TrunkMetadata {
            id: "docstore",
            name: "DocStore",
            description: "Append-only NDJSON document store with history support",
            required_config: &["base_dir"],
            optional_config: &[],
            capabilities: TrunkCapabilities {
                supports_history: true,
                supports_sync: false,
                is_durable: true,
                supports_async: false,
                supports_native_indexes: false,
                supports_full_text_search: false,
                supports_computed_indexes: false,
                trunk_type: "docstore",
            },
        };
        &META
    }

    fn create(&self, collection: &str, config: &HashMap<String, String>) -> Result<Box<dyn Trunk>> {
        let base_dir = config
            .get("base_dir")
            .ok_or_else(|| Error::invalid("missing required config key: base_dir"))?;
        Ok(Box::new(DocStoreTrunk::new(base_dir, collection)?))
    }
}

#[cfg(feature = "git")]
struct GitTrunkFactory;

#[cfg(feature = "git")]
impl TrunkFactory for GitTrunkFactory {
    fn metadata(&self) -> &TrunkMetadata {
        static META: TrunkMetadata = TrunkMetadata {
            id: "git",
            name: "Git",
            description: "Git-backed trunk with full version history via commits",
            required_config: &["repo_path"],
            optional_config: &[
                ConfigDefault {
                    key: "author_name",
                    default: "gall",
                    description: "Git commit author name",
                },
                ConfigDefault {
                    key: "author_email",
                    default: "gall@localhost",
                    description: "Git commit author email",
                },
            ],
            capabilities: TrunkCapabilities {
                supports_history: true,
                supports_sync: false,
                is_durable: true,
                supports_async: false,
                supports_native_indexes: false,
                supports_full_text_search: false,
                supports_computed_indexes: false,
                trunk_type: "git",
            },
        };
        &META
    }

    fn create(&self, collection: &str, config: &HashMap<String, String>) -> Result<Box<dyn Trunk>> {
        let repo_path = config
            .get("repo_path")
            .ok_or_else(|| Error::invalid("missing required config key: repo_path"))?;
        let author_name = config
            .get("author_name")
            .map(|s| s.as_str())
            .unwrap_or("gall");
        let author_email = config
            .get("author_email")
            .map(|s| s.as_str())
            .unwrap_or("gall@localhost");
        Ok(Box::new(crate::backends::git::GitTrunk::new(
            repo_path,
            collection,
            author_name,
            author_email,
        )?))
    }
}
