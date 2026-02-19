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

/// Parquet-backed trunk storing documents as `id: Utf8` + `data: Binary` columns.
///
/// Keeps an in-memory mirror of all entries (same pattern as `BTreeTrunk`).
/// On every write/delete the entire Parquet file is rewritten atomically.
pub struct ParquetTrunk {
    map: RwLock<HashMap<String, Vec<u8>>>,
    file_path: PathBuf,
}

impl ParquetTrunk {
    pub fn new(base_dir: impl Into<PathBuf>, collection: &str) -> Result<Self> {
        require_collection_name(collection)?;
        let base = base_dir.into();
        fs::create_dir_all(&base)?;

        let file_path = base.join(format!("{collection}.parquet"));

        let map = if file_path.exists() {
            Self::read_parquet(&file_path)?
        } else {
            HashMap::new()
        };

        Ok(Self {
            map: RwLock::new(map),
            file_path,
        })
    }

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("data", DataType::Binary, false),
        ]))
    }

    fn read_parquet(path: &PathBuf) -> Result<HashMap<String, Vec<u8>>> {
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

    fn flush(&self) -> Result<()> {
        let map = self.map.read();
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

        let tmp = self.file_path.with_extension("tmp");
        let file = fs::File::create(&tmp)?;
        let mut writer = ArrowWriter::try_new(file, schema, None)
            .map_err(|e| Error::storage(format!("parquet: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| Error::storage(format!("parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| Error::storage(format!("parquet: {e}")))?;

        fs::rename(&tmp, &self.file_path)?;
        Ok(())
    }
}

impl Trunk for ParquetTrunk {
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

    fn crack_all_bytes(&self) -> Result<Vec<(String, Vec<u8>)>> {
        Ok(self
            .map
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: true,
            trunk_type: "parquet",
            ..Default::default()
        }
    }
}
