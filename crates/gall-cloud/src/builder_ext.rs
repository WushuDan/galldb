#[allow(unused_imports)]
use gall::{builder::TreeBuilder, error::Result};
#[allow(unused_imports)]
use serde::{de::DeserializeOwned, Serialize};

/// Extension trait that adds cloud backend convenience methods to [`TreeBuilder`].
pub trait CloudBuilderExt<T>: Sized {
    /// Use a generic [`CloudTrunk`](crate::CloudTrunk) with any [`CloudStorageProvider`](crate::CloudStorageProvider).
    #[cfg(feature = "cloud-core")]
    fn with_cloud(
        self,
        provider: Box<dyn crate::CloudStorageProvider>,
        collection: &str,
    ) -> Result<Self>;

    /// Use an [`S3Trunk`](crate::S3Trunk) with the given bucket, collection, and prefix.
    ///
    /// Uses default AWS SDK config (from environment).
    #[cfg(feature = "s3")]
    fn with_s3(self, bucket: &str, collection: &str, prefix: &str) -> Result<Self>;

    /// Use a [`DynamoDbTrunk`](crate::DynamoDbTrunk) with the given table and collection.
    ///
    /// Uses default AWS SDK config (from environment).
    #[cfg(feature = "dynamodb")]
    fn with_dynamodb(self, table: &str, collection: &str) -> Result<Self>;

    /// Use an [`S3Trunk`](crate::S3Trunk) with a custom endpoint for S3-compatible stores
    /// (e.g. MinIO, LocalStack, Ceph, Cloudflare R2).
    #[cfg(feature = "s3")]
    fn with_s3_compatible(self, bucket: &str, collection: &str, endpoint_url: &str)
        -> Result<Self>;

    /// Use an [`S3Trunk`](crate::S3Trunk) with a custom endpoint and key prefix.
    #[cfg(feature = "s3")]
    fn with_s3_compatible_with_prefix(
        self,
        bucket: &str,
        collection: &str,
        prefix: &str,
        endpoint_url: &str,
    ) -> Result<Self>;

    /// Use an [`AzureBlobTrunk`](crate::AzureBlobTrunk).
    #[cfg(feature = "azure-blob")]
    fn with_azure_blob(
        self,
        account: &str,
        container: &str,
        collection: &str,
        prefix: &str,
        credentials: azure_storage::StorageCredentials,
    ) -> Result<Self>;

    /// Use an [`AzureTableTrunk`](crate::AzureTableTrunk).
    #[cfg(feature = "azure-table")]
    fn with_azure_table(
        self,
        account: &str,
        table: &str,
        collection: &str,
        credentials: azure_storage::StorageCredentials,
    ) -> Result<Self>;
}

impl<T> CloudBuilderExt<T> for TreeBuilder<T>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    #[cfg(feature = "cloud-core")]
    fn with_cloud(
        self,
        provider: Box<dyn crate::CloudStorageProvider>,
        collection: &str,
    ) -> Result<Self> {
        Ok(self.with_trunk(crate::CloudTrunk::new(provider, collection)?))
    }

    #[cfg(feature = "s3")]
    fn with_s3(self, bucket: &str, collection: &str, prefix: &str) -> Result<Self> {
        Ok(self.with_trunk(crate::S3Trunk::new(bucket, collection, prefix, None)?))
    }

    #[cfg(feature = "s3")]
    fn with_s3_compatible(
        self,
        bucket: &str,
        collection: &str,
        endpoint_url: &str,
    ) -> Result<Self> {
        Ok(self.with_trunk(crate::S3Trunk::with_endpoint(
            bucket,
            collection,
            endpoint_url,
        )?))
    }

    #[cfg(feature = "s3")]
    fn with_s3_compatible_with_prefix(
        self,
        bucket: &str,
        collection: &str,
        prefix: &str,
        endpoint_url: &str,
    ) -> Result<Self> {
        Ok(self.with_trunk(crate::S3Trunk::with_endpoint_and_prefix(
            bucket,
            collection,
            prefix,
            endpoint_url,
        )?))
    }

    #[cfg(feature = "dynamodb")]
    fn with_dynamodb(self, table: &str, collection: &str) -> Result<Self> {
        Ok(self.with_trunk(crate::DynamoDbTrunk::new(table, collection, None)?))
    }

    #[cfg(feature = "azure-blob")]
    fn with_azure_blob(
        self,
        account: &str,
        container: &str,
        collection: &str,
        prefix: &str,
        credentials: azure_storage::StorageCredentials,
    ) -> Result<Self> {
        Ok(self.with_trunk(crate::AzureBlobTrunk::new(
            account,
            container,
            collection,
            prefix,
            credentials,
        )?))
    }

    #[cfg(feature = "azure-table")]
    fn with_azure_table(
        self,
        account: &str,
        table: &str,
        collection: &str,
        credentials: azure_storage::StorageCredentials,
    ) -> Result<Self> {
        Ok(self.with_trunk(crate::AzureTableTrunk::new(
            account,
            table,
            collection,
            credentials,
        )?))
    }
}
