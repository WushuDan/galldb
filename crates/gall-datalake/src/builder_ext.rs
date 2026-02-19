#[allow(unused_imports)]
use gall::{builder::TreeBuilder, error::Result};
#[allow(unused_imports)]
use serde::{de::DeserializeOwned, Serialize};
#[allow(unused_imports)]
use std::path::PathBuf;

/// Extension trait that adds datalake backend convenience methods to [`TreeBuilder`].
pub trait DatalakeBuilderExt<T>: Sized {
    /// Use a [`ParquetTrunk`](crate::ParquetTrunk) at `path` for the given collection.
    #[cfg(feature = "parquet")]
    fn with_parquet(self, path: impl Into<PathBuf>, collection: &str) -> Result<Self>;

    /// Use a [`PartitionedParquetTrunk`](crate::PartitionedParquetTrunk) at `base_dir`
    /// with the given partition strategy.
    #[cfg(feature = "parquet")]
    fn with_partitioned_parquet(
        self,
        base_dir: impl Into<PathBuf>,
        collection: &str,
        strategy: Box<dyn crate::PartitionStrategy>,
    ) -> Result<Self>;
}

impl<T> DatalakeBuilderExt<T> for TreeBuilder<T>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    #[cfg(feature = "parquet")]
    fn with_parquet(self, path: impl Into<PathBuf>, collection: &str) -> Result<Self> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        Ok(self.with_trunk(crate::ParquetTrunk::new(&path, collection)?))
    }

    #[cfg(feature = "parquet")]
    fn with_partitioned_parquet(
        self,
        base_dir: impl Into<PathBuf>,
        collection: &str,
        strategy: Box<dyn crate::PartitionStrategy>,
    ) -> Result<Self> {
        let base_dir = base_dir.into();
        Ok(self.with_trunk(crate::PartitionedParquetTrunk::new(
            base_dir, collection, strategy,
        )?))
    }
}
