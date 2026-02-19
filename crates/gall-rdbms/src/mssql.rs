use crate::runtime::BlockingRuntime;
use gall::error::{Error, Result};
use gall::trunk::{Trunk, TrunkCapabilities};

/// SQL Server-backed trunk using tiberius + bb8 connection pooling.
///
/// Schema: `(id NVARCHAR(255), collection NVARCHAR(255), data VARBINARY(MAX),
///           PRIMARY KEY (id, collection))`
/// Uses the `MERGE ... WHEN MATCHED / WHEN NOT MATCHED` upsert pattern for stash.
pub struct MsSqlTrunk {
    pool: bb8::Pool<bb8_tiberius::ConnectionManager>,
    collection: String,
    rt: BlockingRuntime,
}

impl MsSqlTrunk {
    /// Create a new MsSqlTrunk from an ADO.NET-style connection string.
    ///
    /// Example: `server=tcp:localhost,1433;user=sa;password=...;TrustServerCertificate=true`
    /// A table `gall_data` is created if it does not already exist.
    pub fn new(conn_str: &str, collection: &str) -> Result<Self> {
        let rt = BlockingRuntime::new()?;

        let mgr = bb8_tiberius::ConnectionManager::build(conn_str)
            .map_err(|e| Error::storage(format!("mssql config: {e}")))?;

        let pool = rt
            .block_on(async { bb8::Pool::builder().build(mgr).await })
            .map_err(|e| Error::storage(format!("mssql connect: {e}")))?;

        // Create table if not exists (SQL Server idiom)
        rt.block_on(async {
            let mut conn = pool
                .get()
                .await
                .map_err(|e| Error::storage(format!("mssql pool: {e}")))?;
            conn.execute(
                "IF OBJECT_ID('gall_data', 'U') IS NULL \
                 BEGIN \
                   CREATE TABLE gall_data ( \
                     id NVARCHAR(255) NOT NULL, \
                     collection NVARCHAR(255) NOT NULL, \
                     data VARBINARY(MAX) NOT NULL, \
                     PRIMARY KEY (id, collection) \
                   ) \
                 END",
                &[],
            )
            .await
            .map_err(|e| Error::storage(format!("mssql init: {e}")))?;
            Ok::<_, Error>(())
        })?;

        Ok(Self {
            pool,
            collection: collection.to_string(),
            rt,
        })
    }
}

impl Trunk for MsSqlTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        let collection = &self.collection;
        let data = bytes.to_vec();
        self.rt.block_on(async {
            let mut conn = self
                .pool
                .get()
                .await
                .map_err(|e| Error::storage(format!("mssql pool: {e}")))?;
            conn.execute(
                "MERGE gall_data WITH (HOLDLOCK) AS target \
                 USING (SELECT @P1 AS id, @P2 AS collection) AS source \
                 ON target.id = source.id AND target.collection = source.collection \
                 WHEN MATCHED THEN UPDATE SET data = @P3 \
                 WHEN NOT MATCHED THEN INSERT (id, collection, data) VALUES (@P1, @P2, @P3);",
                &[
                    &id as &dyn tiberius::ToSql,
                    &collection.as_str() as &dyn tiberius::ToSql,
                    &data.as_slice() as &dyn tiberius::ToSql,
                ],
            )
            .await
            .map_err(|e| Error::storage(format!("mssql stash: {e}")))?;
            Ok::<_, Error>(())
        })
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let collection = &self.collection;
        self.rt.block_on(async {
            let mut conn = self
                .pool
                .get()
                .await
                .map_err(|e| Error::storage(format!("mssql pool: {e}")))?;
            let row = conn
                .query(
                    "SELECT data FROM gall_data WHERE id = @P1 AND collection = @P2",
                    &[
                        &id as &dyn tiberius::ToSql,
                        &collection.as_str() as &dyn tiberius::ToSql,
                    ],
                )
                .await
                .map_err(|e| Error::storage(format!("mssql crack: {e}")))?
                .into_first_result()
                .await
                .map_err(|e| Error::storage(format!("mssql crack read: {e}")))?;

            if let Some(row) = row.first() {
                let data: Option<&[u8]> = row.get(0);
                Ok(data.map(|d| d.to_vec()))
            } else {
                Ok(None)
            }
        })
    }

    fn toss(&self, id: &str) -> Result<()> {
        let collection = &self.collection;
        self.rt.block_on(async {
            let mut conn = self
                .pool
                .get()
                .await
                .map_err(|e| Error::storage(format!("mssql pool: {e}")))?;
            conn.execute(
                "DELETE FROM gall_data WHERE id = @P1 AND collection = @P2",
                &[
                    &id as &dyn tiberius::ToSql,
                    &collection.as_str() as &dyn tiberius::ToSql,
                ],
            )
            .await
            .map_err(|e| Error::storage(format!("mssql toss: {e}")))?;
            Ok::<_, Error>(())
        })
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        let collection = &self.collection;
        self.rt.block_on(async {
            let mut conn = self
                .pool
                .get()
                .await
                .map_err(|e| Error::storage(format!("mssql pool: {e}")))?;
            let rows = conn
                .query(
                    "SELECT id FROM gall_data WHERE collection = @P1 ORDER BY id",
                    &[&collection.as_str() as &dyn tiberius::ToSql],
                )
                .await
                .map_err(|e| Error::storage(format!("mssql list: {e}")))?
                .into_first_result()
                .await
                .map_err(|e| Error::storage(format!("mssql list read: {e}")))?;

            let ids: Vec<String> = rows
                .iter()
                .filter_map(|r| {
                    let s: Option<&str> = r.get(0);
                    s.map(|s| s.to_string())
                })
                .collect();
            Ok(ids)
        })
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: true,
            supports_native_indexes: true,
            trunk_type: "MsSqlTrunk",
            ..Default::default()
        }
    }
}
