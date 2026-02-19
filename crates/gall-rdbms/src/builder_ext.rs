use gall::builder::TreeBuilder;
use gall::error::Result;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::path::PathBuf;

/// Extension trait that adds RDBMS convenience methods to [`TreeBuilder`].
pub trait RdbmsBuilderExt<T>: Sized {
    /// Use a [`SqliteTrunk`](crate::SqliteTrunk) at `path`.
    ///
    /// The collection name is taken from the builder's configuration.
    #[cfg(feature = "sqlite")]
    fn with_sqlite(self, path: impl Into<PathBuf>) -> Result<Self>;

    /// Use a [`PostgresTrunk`](crate::PostgresTrunk) with the given connection string.
    #[cfg(feature = "postgres")]
    fn with_postgres(self, connection_string: &str, collection: &str) -> Result<Self>;

    /// Use a [`MySqlTrunk`](crate::MySqlTrunk) with the given connection string.
    #[cfg(feature = "mysql")]
    fn with_mysql(self, connection_string: &str, collection: &str) -> Result<Self>;

    /// Use an [`MsSqlTrunk`](crate::MsSqlTrunk) with the given connection string.
    #[cfg(feature = "mssql")]
    fn with_mssql(self, connection_string: &str, collection: &str) -> Result<Self>;
}

impl<T> RdbmsBuilderExt<T> for TreeBuilder<T>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    #[cfg(feature = "sqlite")]
    fn with_sqlite(self, path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        Ok(self.with_trunk(crate::SqliteTrunk::new(&path, "default")?))
    }

    #[cfg(feature = "postgres")]
    fn with_postgres(self, connection_string: &str, collection: &str) -> Result<Self> {
        Ok(self.with_trunk(crate::PostgresTrunk::new(connection_string, collection)?))
    }

    #[cfg(feature = "mysql")]
    fn with_mysql(self, connection_string: &str, collection: &str) -> Result<Self> {
        Ok(self.with_trunk(crate::MySqlTrunk::new(connection_string, collection)?))
    }

    #[cfg(feature = "mssql")]
    fn with_mssql(self, connection_string: &str, collection: &str) -> Result<Self> {
        Ok(self.with_trunk(crate::MsSqlTrunk::new(connection_string, collection)?))
    }
}
