#![forbid(unsafe_code)]

pub mod builder_ext;
pub use builder_ext::CloudBuilderExt;

pub mod provider;
pub use provider::CloudStorageProvider;

#[cfg(feature = "cloud-core")]
pub mod runtime;

#[cfg(feature = "cloud-core")]
pub mod cloud_trunk;
#[cfg(feature = "cloud-core")]
pub use cloud_trunk::CloudTrunk;

#[cfg(feature = "s3")]
pub mod s3;
#[cfg(feature = "s3")]
pub use s3::S3Trunk;

#[cfg(feature = "dynamodb")]
pub mod dynamodb;
#[cfg(feature = "dynamodb")]
pub use dynamodb::DynamoDbTrunk;

#[cfg(feature = "azure-blob")]
pub mod azure_blob;
#[cfg(feature = "azure-blob")]
pub use azure_blob::AzureBlobTrunk;

#[cfg(feature = "azure-table")]
pub mod azure_table;
#[cfg(feature = "azure-table")]
pub use azure_table::AzureTableTrunk;
