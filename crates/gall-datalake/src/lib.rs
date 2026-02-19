#![forbid(unsafe_code)]

pub mod builder_ext;
pub use builder_ext::DatalakeBuilderExt;

#[cfg(feature = "parquet")]
pub mod helpers;
#[cfg(feature = "parquet")]
pub use helpers::{export_to_parquet, import_from_parquet, sync_to_datalake};

#[cfg(feature = "parquet")]
pub mod parquet;
#[cfg(feature = "parquet")]
pub use self::parquet::ParquetTrunk;

#[cfg(feature = "parquet")]
pub mod partition;
#[cfg(feature = "parquet")]
pub use partition::{
    CompositePartition, DatePartition, HashPartition, PartitionStrategy, PrefixPartition,
    ValuePartition,
};

#[cfg(feature = "parquet")]
pub mod partitioned_parquet;
#[cfg(feature = "parquet")]
pub use partitioned_parquet::PartitionedParquetTrunk;

#[cfg(feature = "tiered")]
pub mod tiered;
#[cfg(feature = "tiered")]
pub use tiered::{MigrateStats, TierStrategy, TieredTrunk};
