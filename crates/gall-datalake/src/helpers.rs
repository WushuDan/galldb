use gall::error::{Error, Result};
use gall::model::Nutment;
use gall::tree::Tree;
use gall::trunk::{ChangeRecord, ChangeSet, Trunk};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{BinaryArray, StringArray, TimestampMillisecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;

fn helpers_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("data", DataType::Binary, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            false,
        ),
    ]))
}

/// Export all data from a tree to a Parquet file.
///
/// Returns the number of records written. Uses atomic write (temp + rename).
pub fn export_to_parquet<T>(tree: &Tree<T>, path: impl AsRef<Path>) -> Result<usize>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + Nutment + 'static,
{
    let changeset = tree.export()?;
    let count = changeset.records.len();
    let schema = helpers_schema();

    let ids: Vec<&str> = changeset.records.iter().map(|r| &*r.id).collect();
    let data: Vec<&[u8]> = changeset
        .records
        .iter()
        .map(|r| r.data.as_slice())
        .collect();
    let timestamps: Vec<i64> = changeset
        .records
        .iter()
        .map(|r| r.timestamp.timestamp_millis())
        .collect();

    let id_array = StringArray::from(ids);
    let data_array = BinaryArray::from(data);
    let ts_array = TimestampMillisecondArray::from(timestamps).with_timezone("UTC");

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(id_array), Arc::new(data_array), Arc::new(ts_array)],
    )
    .map_err(|e| Error::storage(format!("arrow: {e}")))?;

    let target = path.as_ref();
    let tmp_path = target.with_extension("parquet.tmp");
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file = std::fs::File::create(&tmp_path)?;
    let mut writer = ArrowWriter::try_new(file, schema, None)
        .map_err(|e| Error::storage(format!("parquet writer: {e}")))?;
    writer
        .write(&batch)
        .map_err(|e| Error::storage(format!("parquet write: {e}")))?;
    writer
        .close()
        .map_err(|e| Error::storage(format!("parquet close: {e}")))?;

    std::fs::rename(&tmp_path, target)?;
    Ok(count)
}

/// Import data from a Parquet file into a tree.
///
/// Returns the number of records imported.
pub fn import_from_parquet<T>(tree: &Tree<T>, path: impl AsRef<Path>) -> Result<usize>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + Nutment + 'static,
{
    let file = std::fs::File::open(path.as_ref())?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| Error::storage(format!("parquet: {e}")))?;
    let reader = builder
        .build()
        .map_err(|e| Error::storage(format!("parquet: {e}")))?;

    let mut records = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|e| Error::storage(format!("parquet: {e}")))?;
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| Error::storage("expected Utf8 id column"))?;
        let data = batch
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| Error::storage("expected Binary data column"))?;
        let timestamps = batch
            .column(2)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .ok_or_else(|| Error::storage("expected Timestamp column"))?;

        for i in 0..batch.num_rows() {
            let id = ids.value(i).to_string();
            let bytes = data.value(i).to_vec();
            let ts_millis = timestamps.value(i);
            let timestamp =
                chrono::DateTime::from_timestamp_millis(ts_millis).unwrap_or_else(chrono::Utc::now);
            records.push(ChangeRecord {
                id: id.into(),
                data: bytes,
                timestamp,
            });
        }
    }

    let changeset = ChangeSet {
        collection: tree.collection().to_string(),
        records,
        exported_at: chrono::Utc::now(),
    };

    tree.import(&changeset)
}

/// Sync data from a tree to any trunk backend.
///
/// Returns the number of records synced.
pub fn sync_to_datalake<T>(tree: &Tree<T>, target: &dyn Trunk) -> Result<usize>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + Nutment + 'static,
{
    let changeset = tree.export()?;
    let count = changeset.records.len();
    for record in &changeset.records {
        target.stash_bytes(&record.id, &record.data)?;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use gall::prelude::*;

    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize, DeriveNutment)]
    struct Item {
        id: String,
        value: String,
    }

    #[test]
    fn export_to_parquet_creates_file() {
        let dir = tempfile::tempdir().unwrap();
        let tree = TreeBuilder::<Item>::new("items")
            .in_memory()
            .legacy_defaults()
            .sprout()
            .unwrap();

        tree.stash(&Item {
            id: "i1".into(),
            value: "hello".into(),
        })
        .unwrap();
        tree.stash(&Item {
            id: "i2".into(),
            value: "world".into(),
        })
        .unwrap();

        let path = dir.path().join("export.parquet");
        let count = export_to_parquet(&tree, &path).unwrap();
        assert_eq!(count, 2);
        assert!(path.exists());
    }

    #[test]
    fn import_from_parquet_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let tree1 = TreeBuilder::<Item>::new("items")
            .in_memory()
            .legacy_defaults()
            .sprout()
            .unwrap();

        tree1
            .stash(&Item {
                id: "i1".into(),
                value: "hello".into(),
            })
            .unwrap();

        let path = dir.path().join("roundtrip.parquet");
        export_to_parquet(&tree1, &path).unwrap();

        let tree2 = TreeBuilder::<Item>::new("items")
            .in_memory()
            .legacy_defaults()
            .sprout()
            .unwrap();

        let count = import_from_parquet(&tree2, &path).unwrap();
        assert_eq!(count, 1);

        let item = tree2.crack("i1").unwrap().unwrap();
        assert_eq!(item.value, "hello");
    }

    #[test]
    fn sync_to_datalake_copies_data() {
        let tree = TreeBuilder::<Item>::new("items")
            .in_memory()
            .legacy_defaults()
            .sprout()
            .unwrap();

        tree.stash(&Item {
            id: "i1".into(),
            value: "data".into(),
        })
        .unwrap();

        let target = MemoryTrunk::new();
        let count = sync_to_datalake(&tree, &target).unwrap();
        assert_eq!(count, 1);
        assert!(target.crack_bytes("i1").unwrap().is_some());
    }

    #[test]
    fn export_empty_tree() {
        let dir = tempfile::tempdir().unwrap();
        let tree = TreeBuilder::<Item>::new("items")
            .in_memory()
            .legacy_defaults()
            .sprout()
            .unwrap();

        let path = dir.path().join("empty.parquet");
        let count = export_to_parquet(&tree, &path).unwrap();
        assert_eq!(count, 0);
        assert!(path.exists());
    }
}
