use crate::partition::PartitionStrategy;
use gall::error::{Error, Result};
use gall::trunk::{require_collection_name, Trunk, TrunkCapabilities};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use arrow::array::{BinaryArray, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;

type PartitionMap = HashMap<String, RwLock<HashMap<String, Vec<u8>>>>;

/// Parquet trunk that spreads data across multiple Parquet files keyed by a
/// partition strategy. Only the affected partition is rewritten on mutation.
pub struct PartitionedParquetTrunk {
    strategy: Box<dyn PartitionStrategy>,
    base_dir: PathBuf,
    collection: String,
    /// Outer lock: read for existing partitions, write only when adding a new key.
    /// Inner lock per partition: isolates concurrent ops on different partitions.
    partitions: RwLock<PartitionMap>,
}

impl PartitionedParquetTrunk {
    pub fn new(
        base_dir: impl Into<PathBuf>,
        collection: &str,
        strategy: Box<dyn PartitionStrategy>,
    ) -> Result<Self> {
        require_collection_name(collection)?;
        let base = base_dir.into();
        fs::create_dir_all(&base)?;

        let prefix = format!("{collection}_part_");
        let suffix = ".parquet";

        let mut partitions: HashMap<String, RwLock<HashMap<String, Vec<u8>>>> = HashMap::new();

        if base.is_dir() {
            for entry in fs::read_dir(&base)? {
                let entry = entry?;
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if let Some(rest) = name.strip_prefix(&prefix) {
                    if let Some(key) = rest.strip_suffix(suffix) {
                        let map = Self::read_parquet(&entry.path())?;
                        partitions.insert(key.to_string(), RwLock::new(map));
                    }
                }
            }
        }

        Ok(Self {
            strategy,
            base_dir: base,
            collection: collection.to_string(),
            partitions: RwLock::new(partitions),
        })
    }

    /// Number of active partitions.
    pub fn partition_count(&self) -> usize {
        self.partitions.read().len()
    }

    /// Active partition keys (unsorted).
    pub fn partition_keys(&self) -> Vec<String> {
        self.partitions.read().keys().cloned().collect()
    }

    fn partition_path(&self, key: &str) -> PathBuf {
        self.base_dir
            .join(format!("{}_part_{key}.parquet", self.collection))
    }

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("data", DataType::Binary, false),
        ]))
    }

    fn read_parquet(path: &std::path::Path) -> Result<HashMap<String, Vec<u8>>> {
        let file = fs::File::open(path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| Error::storage(format!("parquet: {e}")))?;
        let reader = builder
            .build()
            .map_err(|e| Error::storage(format!("parquet: {e}")))?;

        let mut map = HashMap::new();
        for batch in reader {
            let batch = batch.map_err(|e| Error::storage(format!("parquet: {e}")))?;
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| Error::storage("parquet: expected Utf8 id column"))?;
            let data = batch
                .column(1)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| Error::storage("parquet: expected Binary data column"))?;

            for i in 0..batch.num_rows() {
                map.insert(ids.value(i).to_string(), data.value(i).to_vec());
            }
        }
        Ok(map)
    }

    /// Flush a single partition to disk. Caller must hold the inner write lock.
    fn flush_partition(&self, key: &str, map: &HashMap<String, Vec<u8>>) -> Result<()> {
        let path = self.partition_path(key);

        if map.is_empty() {
            if path.exists() {
                fs::remove_file(&path)?;
            }
            return Ok(());
        }

        let schema = Self::schema();

        let ids: Vec<&str> = map.keys().map(|s| s.as_str()).collect();
        let data: Vec<&[u8]> = map.values().map(|v| v.as_slice()).collect();

        let id_array = StringArray::from(ids);
        let data_array = BinaryArray::from(data);

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(id_array), Arc::new(data_array)],
        )
        .map_err(|e| Error::storage(format!("parquet: {e}")))?;

        let tmp = path.with_extension("tmp");
        let file = fs::File::create(&tmp)?;
        let mut writer = ArrowWriter::try_new(file, schema, None)
            .map_err(|e| Error::storage(format!("parquet: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| Error::storage(format!("parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| Error::storage(format!("parquet: {e}")))?;

        fs::rename(&tmp, &path)?;
        Ok(())
    }

    /// Ensure a partition exists, creating it if needed. Returns with outer read lock held.
    fn ensure_partition(&self, key: &str) {
        // Fast path: partition already exists.
        {
            let parts = self.partitions.read();
            if parts.contains_key(key) {
                return;
            }
        }
        // Slow path: acquire write lock to insert new partition.
        let mut parts = self.partitions.write();
        // Double-check after acquiring write lock.
        parts
            .entry(key.to_string())
            .or_insert_with(|| RwLock::new(HashMap::new()));
    }
}

impl Trunk for PartitionedParquetTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        let key = self.strategy.partition_key(id);
        self.ensure_partition(&key);

        let parts = self.partitions.read();
        let inner = parts.get(&key).expect("partition just ensured");
        let mut map = inner.write();
        map.insert(id.to_string(), bytes.to_vec());
        self.flush_partition(&key, &map)
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let key = self.strategy.partition_key(id);
        let parts = self.partitions.read();
        match parts.get(&key) {
            Some(inner) => Ok(inner.read().get(id).cloned()),
            None => Ok(None),
        }
    }

    fn toss(&self, id: &str) -> Result<()> {
        let key = self.strategy.partition_key(id);
        let parts = self.partitions.read();
        if let Some(inner) = parts.get(&key) {
            let mut map = inner.write();
            map.remove(id);
            self.flush_partition(&key, &map)?;
        }
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        let parts = self.partitions.read();
        let mut ids = Vec::new();
        for inner in parts.values() {
            ids.extend(inner.read().keys().cloned());
        }
        Ok(ids)
    }

    fn crack_all_bytes(&self) -> Result<Vec<(String, Vec<u8>)>> {
        let parts = self.partitions.read();
        let mut out = Vec::new();
        for inner in parts.values() {
            for (k, v) in inner.read().iter() {
                out.push((k.clone(), v.clone()));
            }
        }
        Ok(out)
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: true,
            trunk_type: "partitioned-parquet",
            ..Default::default()
        }
    }
}
