use crate::error::Result;
use crate::trunk::{Trunk, TrunkCapabilities};
use dashmap::DashMap;

#[derive(Debug, Default)]
pub struct MemoryTrunk {
    map: DashMap<String, Vec<u8>>,
}

impl MemoryTrunk {
    pub fn new() -> Self {
        Self {
            map: DashMap::new(),
        }
    }
}

impl Trunk for MemoryTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        self.map.insert(id.to_string(), bytes.to_vec());
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.map.get(id).map(|v| v.value().clone()))
    }

    fn toss(&self, id: &str) -> Result<()> {
        self.map.remove(id);
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        Ok(self.map.iter().map(|e| e.key().clone()).collect())
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: false,
            trunk_type: "memory",
            ..Default::default()
        }
    }
}
