use gall::error::Result;
use gall::trunk::{Trunk, TrunkCapabilities};
use std::collections::HashSet;

/// Write strategy for tiered storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TierStrategy {
    /// Writes go to hot only; cold is populated via `migrate_to_cold()`.
    HotOnly,
    /// Writes go to both hot and cold tiers.
    WriteBoth,
}

/// Statistics returned by a migration operation.
#[derive(Debug, Clone)]
pub struct MigrateStats {
    pub migrated: usize,
    pub already_in_cold: usize,
}

/// Two-tier hot/cold storage trunk with manual migration.
///
/// Writes go to the hot tier (and optionally cold, per [`TierStrategy`]).
/// Reads check hot first, then cold, promoting to hot on a cold read.
/// Callers invoke `migrate_to_cold()` on their own schedule.
pub struct TieredTrunk {
    hot: Box<dyn Trunk>,
    cold: Box<dyn Trunk>,
    strategy: TierStrategy,
}

impl TieredTrunk {
    pub fn new(
        hot: impl Trunk + 'static,
        cold: impl Trunk + 'static,
        strategy: TierStrategy,
    ) -> Self {
        Self {
            hot: Box::new(hot),
            cold: Box::new(cold),
            strategy,
        }
    }

    /// Copy all hot entries to cold, then clear the hot tier.
    pub fn migrate_to_cold(&self) -> Result<MigrateStats> {
        let hot_ids = self.hot.list_ids()?;
        let cold_ids: HashSet<String> = self.cold.list_ids()?.into_iter().collect();

        let mut migrated = 0;
        let mut already_in_cold = 0;

        for id in &hot_ids {
            if let Some(bytes) = self.hot.crack_bytes(id)? {
                if cold_ids.contains(id) {
                    already_in_cold += 1;
                } else {
                    migrated += 1;
                }
                // Always write to cold (update existing or insert new).
                self.cold.stash_bytes(id, &bytes)?;
            }
        }

        // Clear hot tier.
        for id in &hot_ids {
            self.hot.toss(id)?;
        }

        Ok(MigrateStats {
            migrated,
            already_in_cold,
        })
    }

    /// Explicitly promote a cold entry to the hot tier.
    pub fn promote_to_hot(&self, id: &str) -> Result<bool> {
        if let Some(bytes) = self.cold.crack_bytes(id)? {
            self.hot.stash_bytes(id, &bytes)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// List IDs currently in the hot tier.
    pub fn hot_ids(&self) -> Result<Vec<String>> {
        self.hot.list_ids()
    }

    /// List IDs currently in the cold tier.
    pub fn cold_ids(&self) -> Result<Vec<String>> {
        self.cold.list_ids()
    }
}

impl Trunk for TieredTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        self.hot.stash_bytes(id, bytes)?;
        if self.strategy == TierStrategy::WriteBoth {
            self.cold.stash_bytes(id, bytes)?;
        }
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        if let Some(bytes) = self.hot.crack_bytes(id)? {
            return Ok(Some(bytes));
        }
        if let Some(bytes) = self.cold.crack_bytes(id)? {
            // Promote to hot on cold read.
            self.hot.stash_bytes(id, &bytes)?;
            return Ok(Some(bytes));
        }
        Ok(None)
    }

    fn toss(&self, id: &str) -> Result<()> {
        self.hot.toss(id)?;
        self.cold.toss(id)?;
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        let mut ids: HashSet<String> = HashSet::new();
        for id in self.hot.list_ids()? {
            ids.insert(id);
        }
        for id in self.cold.list_ids()? {
            ids.insert(id);
        }
        Ok(ids.into_iter().collect())
    }

    fn crack_all_bytes(&self) -> Result<Vec<(String, Vec<u8>)>> {
        let mut merged: std::collections::HashMap<String, Vec<u8>> =
            std::collections::HashMap::new();
        // Cold first, then hot overwrites on overlap.
        for (id, bytes) in self.cold.crack_all_bytes()? {
            merged.insert(id, bytes);
        }
        for (id, bytes) in self.hot.crack_all_bytes()? {
            merged.insert(id, bytes);
        }
        Ok(merged.into_iter().collect())
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: self.cold.capabilities().is_durable,
            trunk_type: "tiered",
            ..Default::default()
        }
    }
}
