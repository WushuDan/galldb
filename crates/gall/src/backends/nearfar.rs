use crate::error::Result;
use crate::trunk::{Trunk, TrunkCapabilities};

/// Write strategy for the NearFar trunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteStrategy {
    /// Write to near only; far is populated lazily on reads.
    NearOnly,
    /// Write to both near and far on every stash.
    WriteBoth,
}

/// Operational statistics for a [`NearFarTrunk`].
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct NearFarStats {
    pub near_count: usize,
    pub far_count: usize,
    pub backing_count: usize,
}

/// Three-tier storage trunk: near (fast), far (slower but durable),
/// and an optional backing store.
///
/// Reads check near first, then far, then backing.  Writes follow the
/// configured [`WriteStrategy`].
pub struct NearFarTrunk {
    near: Box<dyn Trunk>,
    far: Box<dyn Trunk>,
    backing: Option<Box<dyn Trunk>>,
    strategy: WriteStrategy,
}

impl NearFarTrunk {
    pub fn new(near: impl Trunk + 'static, far: impl Trunk + 'static) -> Self {
        Self {
            near: Box::new(near),
            far: Box::new(far),
            backing: None,
            strategy: WriteStrategy::WriteBoth,
        }
    }

    pub fn with_backing(mut self, backing: impl Trunk + 'static) -> Self {
        self.backing = Some(Box::new(backing));
        self
    }

    pub fn with_strategy(mut self, strategy: WriteStrategy) -> Self {
        self.strategy = strategy;
        self
    }

    /// Collect operational statistics by counting IDs in each tier.
    pub fn stats(&self) -> NearFarStats {
        NearFarStats {
            near_count: self.near.list_ids().map(|ids| ids.len()).unwrap_or(0),
            far_count: self.far.list_ids().map(|ids| ids.len()).unwrap_or(0),
            backing_count: self
                .backing
                .as_ref()
                .and_then(|b| b.list_ids().ok())
                .map(|ids| ids.len())
                .unwrap_or(0),
        }
    }
}

impl Trunk for NearFarTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        self.near.stash_bytes(id, bytes)?;
        if self.strategy == WriteStrategy::WriteBoth {
            self.far.stash_bytes(id, bytes)?;
            if let Some(ref b) = self.backing {
                b.stash_bytes(id, bytes)?;
            }
        }
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        if let Some(bytes) = self.near.crack_bytes(id)? {
            return Ok(Some(bytes));
        }
        if let Some(bytes) = self.far.crack_bytes(id)? {
            // Promote to near on read.
            self.near.stash_bytes(id, &bytes)?;
            return Ok(Some(bytes));
        }
        if let Some(ref b) = self.backing {
            if let Some(bytes) = b.crack_bytes(id)? {
                self.near.stash_bytes(id, &bytes)?;
                self.far.stash_bytes(id, &bytes)?;
                return Ok(Some(bytes));
            }
        }
        Ok(None)
    }

    fn toss(&self, id: &str) -> Result<()> {
        self.near.toss(id)?;
        self.far.toss(id)?;
        if let Some(ref b) = self.backing {
            b.toss(id)?;
        }
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        // Union of all tiers.
        let mut ids: std::collections::HashSet<String> = std::collections::HashSet::new();
        for id in self.near.list_ids()? {
            ids.insert(id);
        }
        for id in self.far.list_ids()? {
            ids.insert(id);
        }
        if let Some(ref b) = self.backing {
            for id in b.list_ids()? {
                ids.insert(id);
            }
        }
        Ok(ids.into_iter().collect())
    }

    fn crack_history_bytes(&self, id: &str) -> Result<Vec<Vec<u8>>> {
        // Try backing first (most likely to have full history), then far, then near.
        if let Some(ref b) = self.backing {
            if b.capabilities().supports_history {
                return b.crack_history_bytes(id);
            }
        }
        if self.far.capabilities().supports_history {
            return self.far.crack_history_bytes(id);
        }
        if self.near.capabilities().supports_history {
            return self.near.crack_history_bytes(id);
        }
        // Fall through to the default unsupported error.
        Err(crate::error::Error::unsupported(
            "nearfar does not support history",
        ))
    }

    fn capabilities(&self) -> TrunkCapabilities {
        let history = self.near.capabilities().supports_history
            || self.far.capabilities().supports_history
            || self
                .backing
                .as_ref()
                .is_some_and(|b| b.capabilities().supports_history);
        TrunkCapabilities {
            is_durable: self.far.capabilities().is_durable,
            supports_history: history,
            trunk_type: "nearfar",
            ..Default::default()
        }
    }
}
