use crate::runtime::BlockingRuntime;
use gall::error::{Error, Result};
use gall::trunk::{Trunk, TrunkCapabilities};
use sqlx::MySqlPool;

/// MySQL-backed trunk using sqlx.
///
/// Schema: `(id VARCHAR(255), collection VARCHAR(255), data LONGBLOB,
///           PRIMARY KEY (id, collection))`
/// Uses the `ON DUPLICATE KEY UPDATE` upsert pattern for stash.
pub struct MySqlTrunk {
    pool: MySqlPool,
    collection: String,
    rt: BlockingRuntime,
}

impl MySqlTrunk {
    /// Create a new MySqlTrunk from a connection URL.
    ///
    /// The URL should be in the format `mysql://user:pass@host/db`.
    /// A table `gall_data` is created if it does not already exist.
    pub fn new(url: &str, collection: &str) -> Result<Self> {
        let rt = BlockingRuntime::new()?;
        let pool = rt
            .block_on(async { MySqlPool::connect(url).await })
            .map_err(|e| Error::storage(format!("mysql connect: {e}")))?;

        // Create table if not exists
        rt.block_on(async {
            sqlx::query(
                "CREATE TABLE IF NOT EXISTS gall_data (
                    id VARCHAR(255) NOT NULL,
                    collection VARCHAR(255) NOT NULL,
                    data LONGBLOB NOT NULL,
                    PRIMARY KEY (id, collection)
                )",
            )
            .execute(&pool)
            .await
        })
        .map_err(|e| Error::storage(format!("mysql init: {e}")))?;

        Ok(Self {
            pool,
            collection: collection.to_string(),
            rt,
        })
    }
}

impl Trunk for MySqlTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        self.rt
            .block_on(async {
                sqlx::query(
                    "INSERT INTO gall_data (id, collection, data) VALUES (?, ?, ?)
                     ON DUPLICATE KEY UPDATE data = VALUES(data)",
                )
                .bind(id)
                .bind(&self.collection)
                .bind(bytes)
                .execute(&self.pool)
                .await
            })
            .map_err(|e| Error::storage(format!("mysql stash: {e}")))?;
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let row: Option<(Vec<u8>,)> = self
            .rt
            .block_on(async {
                sqlx::query_as("SELECT data FROM gall_data WHERE id = ? AND collection = ?")
                    .bind(id)
                    .bind(&self.collection)
                    .fetch_optional(&self.pool)
                    .await
            })
            .map_err(|e| Error::storage(format!("mysql crack: {e}")))?;
        Ok(row.map(|(d,)| d))
    }

    fn toss(&self, id: &str) -> Result<()> {
        self.rt
            .block_on(async {
                sqlx::query("DELETE FROM gall_data WHERE id = ? AND collection = ?")
                    .bind(id)
                    .bind(&self.collection)
                    .execute(&self.pool)
                    .await
            })
            .map_err(|e| Error::storage(format!("mysql toss: {e}")))?;
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        let rows: Vec<(String,)> = self
            .rt
            .block_on(async {
                sqlx::query_as("SELECT id FROM gall_data WHERE collection = ? ORDER BY id")
                    .bind(&self.collection)
                    .fetch_all(&self.pool)
                    .await
            })
            .map_err(|e| Error::storage(format!("mysql list: {e}")))?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: true,
            supports_native_indexes: true,
            trunk_type: "MySqlTrunk",
            ..Default::default()
        }
    }
}
