/// Compile-check: verify trunk types implement Trunk + Send + Sync.
fn _assert_trunk_send_sync<T: gall::trunk::Trunk + Send + Sync>() {}

#[cfg(feature = "parquet")]
#[test]
fn parquet_trunk_is_trunk_send_sync() {
    _assert_trunk_send_sync::<gall_datalake::ParquetTrunk>();
}

#[cfg(feature = "tiered")]
#[test]
fn tiered_trunk_is_trunk_send_sync() {
    _assert_trunk_send_sync::<gall_datalake::TieredTrunk>();
}

// ── ParquetTrunk tests ──────────────────────────────────────────────────

#[cfg(feature = "parquet")]
mod parquet_tests {
    use gall::trunk::Trunk;
    use gall_datalake::ParquetTrunk;
    use tempfile::TempDir;

    #[test]
    fn parquet_roundtrip() {
        let dir = TempDir::new().unwrap();
        let trunk = ParquetTrunk::new(dir.path(), "docs").unwrap();

        trunk.stash_bytes("k1", b"hello parquet").unwrap();
        assert_eq!(
            trunk.crack_bytes("k1").unwrap(),
            Some(b"hello parquet".to_vec())
        );

        let ids = trunk.list_ids().unwrap();
        assert_eq!(ids, vec!["k1"]);

        trunk.toss("k1").unwrap();
        assert_eq!(trunk.crack_bytes("k1").unwrap(), None);
        assert!(trunk.list_ids().unwrap().is_empty());
    }

    #[test]
    fn parquet_persistence() {
        let dir = TempDir::new().unwrap();

        {
            let trunk = ParquetTrunk::new(dir.path(), "docs").unwrap();
            trunk.stash_bytes("k1", b"persistent").unwrap();
        }

        // Re-open and verify data persists.
        let trunk2 = ParquetTrunk::new(dir.path(), "docs").unwrap();
        let data = trunk2.crack_bytes("k1").unwrap().unwrap();
        assert_eq!(data, b"persistent");
    }

    #[test]
    fn parquet_capabilities() {
        let dir = TempDir::new().unwrap();
        let trunk = ParquetTrunk::new(dir.path(), "test").unwrap();
        let caps = trunk.capabilities();
        assert!(caps.is_durable);
        assert_eq!(caps.trunk_type, "parquet");
    }
}

#[cfg(feature = "parquet")]
#[test]
fn partitioned_parquet_trunk_is_trunk_send_sync() {
    _assert_trunk_send_sync::<gall_datalake::PartitionedParquetTrunk>();
}

// ── PartitionStrategy tests ─────────────────────────────────────────────

#[cfg(feature = "parquet")]
mod partition_strategy_tests {
    use gall_datalake::{HashPartition, PartitionStrategy, PrefixPartition};
    use std::collections::HashSet;

    #[test]
    fn partition_strategy_hash_distribution() {
        let h = HashPartition::new(4);
        // Deterministic
        assert_eq!(h.partition_key("doc-1"), h.partition_key("doc-1"));

        // Spread across multiple buckets
        let mut buckets = HashSet::new();
        for i in 0..100 {
            buckets.insert(h.partition_key(&format!("doc-{i}")));
        }
        assert!(buckets.len() > 1, "expected multiple buckets, got 1");
    }

    #[test]
    fn partition_strategy_prefix() {
        let p = PrefixPartition::new(2);
        assert_eq!(p.partition_key("abc"), "ab");
        assert_eq!(p.partition_key("xyz123"), "xy");
        // Short IDs → _short
        assert_eq!(p.partition_key("a"), "_short");
        // Sanitizes slashes
        assert_eq!(p.partition_key("a/rest"), "a_");
    }
}

// ── PartitionedParquetTrunk tests ───────────────────────────────────────

#[cfg(feature = "parquet")]
mod partitioned_parquet_tests {
    use gall::trunk::Trunk;
    use gall_datalake::{HashPartition, PartitionedParquetTrunk, PrefixPartition};
    use tempfile::TempDir;

    #[test]
    fn partitioned_parquet_hash_roundtrip() {
        let dir = TempDir::new().unwrap();
        let trunk =
            PartitionedParquetTrunk::new(dir.path(), "docs", Box::new(HashPartition::new(4)))
                .unwrap();

        trunk.stash_bytes("k1", b"hello").unwrap();
        trunk.stash_bytes("k2", b"world").unwrap();

        assert_eq!(trunk.crack_bytes("k1").unwrap(), Some(b"hello".to_vec()));
        assert_eq!(trunk.crack_bytes("k2").unwrap(), Some(b"world".to_vec()));

        trunk.toss("k1").unwrap();
        assert_eq!(trunk.crack_bytes("k1").unwrap(), None);
        assert_eq!(trunk.crack_bytes("k2").unwrap(), Some(b"world".to_vec()));
    }

    #[test]
    fn partitioned_parquet_prefix_roundtrip() {
        let dir = TempDir::new().unwrap();
        let trunk =
            PartitionedParquetTrunk::new(dir.path(), "docs", Box::new(PrefixPartition::new(2)))
                .unwrap();

        trunk.stash_bytes("aa-1", b"data1").unwrap();
        trunk.stash_bytes("bb-1", b"data2").unwrap();

        assert_eq!(trunk.crack_bytes("aa-1").unwrap(), Some(b"data1".to_vec()));
        assert_eq!(trunk.crack_bytes("bb-1").unwrap(), Some(b"data2".to_vec()));
        assert_eq!(trunk.partition_count(), 2);
    }

    #[test]
    fn partitioned_parquet_persistence() {
        let dir = TempDir::new().unwrap();

        {
            let trunk =
                PartitionedParquetTrunk::new(dir.path(), "docs", Box::new(HashPartition::new(4)))
                    .unwrap();
            trunk.stash_bytes("k1", b"persistent").unwrap();
            trunk.stash_bytes("k2", b"also-persistent").unwrap();
        }

        // Re-open with same strategy and verify data persists.
        let trunk2 =
            PartitionedParquetTrunk::new(dir.path(), "docs", Box::new(HashPartition::new(4)))
                .unwrap();
        assert_eq!(
            trunk2.crack_bytes("k1").unwrap(),
            Some(b"persistent".to_vec())
        );
        assert_eq!(
            trunk2.crack_bytes("k2").unwrap(),
            Some(b"also-persistent".to_vec())
        );
    }

    #[test]
    fn partitioned_parquet_partition_isolation() {
        let dir = TempDir::new().unwrap();
        let trunk =
            PartitionedParquetTrunk::new(dir.path(), "iso", Box::new(PrefixPartition::new(2)))
                .unwrap();

        trunk.stash_bytes("aa-1", b"data").unwrap();

        // Only "aa" partition file should exist, not "bb".
        let aa_path = dir.path().join("iso_part_aa.parquet");
        let bb_path = dir.path().join("iso_part_bb.parquet");
        assert!(aa_path.exists());
        assert!(!bb_path.exists());
    }

    #[test]
    fn partitioned_parquet_list_ids_spans_partitions() {
        let dir = TempDir::new().unwrap();
        let trunk =
            PartitionedParquetTrunk::new(dir.path(), "docs", Box::new(PrefixPartition::new(2)))
                .unwrap();

        trunk.stash_bytes("aa-1", b"a").unwrap();
        trunk.stash_bytes("bb-1", b"b").unwrap();
        trunk.stash_bytes("cc-1", b"c").unwrap();

        let mut ids = trunk.list_ids().unwrap();
        ids.sort();
        assert_eq!(ids, vec!["aa-1", "bb-1", "cc-1"]);
    }

    #[test]
    fn partitioned_parquet_capabilities() {
        let dir = TempDir::new().unwrap();
        let trunk =
            PartitionedParquetTrunk::new(dir.path(), "test", Box::new(HashPartition::new(2)))
                .unwrap();
        let caps = trunk.capabilities();
        assert!(caps.is_durable);
        assert_eq!(caps.trunk_type, "partitioned-parquet");
    }
}

// ── TieredTrunk tests ───────────────────────────────────────────────────

#[cfg(feature = "tiered")]
mod tiered_tests {
    use gall::prelude::*;
    use gall::trunk::Trunk;
    use gall_datalake::{TierStrategy, TieredTrunk};

    fn memory_trunk() -> MemoryTrunk {
        MemoryTrunk::new()
    }

    #[test]
    fn tiered_hot_only_stash_crack() {
        let tiered = TieredTrunk::new(memory_trunk(), memory_trunk(), TierStrategy::HotOnly);

        tiered.stash_bytes("k1", b"hot data").unwrap();

        assert_eq!(
            tiered.crack_bytes("k1").unwrap(),
            Some(b"hot data".to_vec())
        );

        // With HotOnly, cold should be empty.
        assert!(tiered.cold_ids().unwrap().is_empty());
        assert_eq!(tiered.hot_ids().unwrap(), vec!["k1"]);
    }

    #[test]
    fn tiered_migrate_to_cold() {
        let tiered = TieredTrunk::new(memory_trunk(), memory_trunk(), TierStrategy::HotOnly);

        tiered.stash_bytes("k1", b"data1").unwrap();
        tiered.stash_bytes("k2", b"data2").unwrap();

        let stats = tiered.migrate_to_cold().unwrap();
        assert_eq!(stats.migrated, 2);
        assert_eq!(stats.already_in_cold, 0);

        // Hot should be empty after migration.
        assert!(tiered.hot_ids().unwrap().is_empty());

        // Cold should have the data.
        let mut cold = tiered.cold_ids().unwrap();
        cold.sort();
        assert_eq!(cold, vec!["k1", "k2"]);

        // crack still works (reads from cold, promotes to hot).
        assert_eq!(tiered.crack_bytes("k1").unwrap(), Some(b"data1".to_vec()));
    }

    #[test]
    fn tiered_promote_on_read() {
        let tiered = TieredTrunk::new(memory_trunk(), memory_trunk(), TierStrategy::HotOnly);

        tiered.stash_bytes("k1", b"original").unwrap();
        tiered.migrate_to_cold().unwrap();

        assert!(tiered.hot_ids().unwrap().is_empty());

        // Reading from cold promotes to hot.
        let data = tiered.crack_bytes("k1").unwrap().unwrap();
        assert_eq!(data, b"original");
        assert_eq!(tiered.hot_ids().unwrap(), vec!["k1"]);
    }

    #[test]
    fn tiered_write_both() {
        let tiered = TieredTrunk::new(memory_trunk(), memory_trunk(), TierStrategy::WriteBoth);

        tiered.stash_bytes("k1", b"both tiers").unwrap();

        assert_eq!(tiered.hot_ids().unwrap(), vec!["k1"]);
        assert_eq!(tiered.cold_ids().unwrap(), vec!["k1"]);
    }

    #[test]
    fn tiered_toss_removes_from_both() {
        let tiered = TieredTrunk::new(memory_trunk(), memory_trunk(), TierStrategy::WriteBoth);

        tiered.stash_bytes("k1", b"data").unwrap();
        tiered.toss("k1").unwrap();

        assert!(tiered.hot_ids().unwrap().is_empty());
        assert!(tiered.cold_ids().unwrap().is_empty());
        assert_eq!(tiered.crack_bytes("k1").unwrap(), None);
    }

    #[test]
    fn tiered_list_ids_is_union() {
        let tiered = TieredTrunk::new(memory_trunk(), memory_trunk(), TierStrategy::HotOnly);

        tiered.stash_bytes("k1", b"hot").unwrap();
        tiered.stash_bytes("k2", b"will-migrate").unwrap();
        tiered.migrate_to_cold().unwrap();
        tiered.stash_bytes("k3", b"new-hot").unwrap();

        let mut ids = tiered.list_ids().unwrap();
        ids.sort();
        assert_eq!(ids, vec!["k1", "k2", "k3"]);
    }
}
