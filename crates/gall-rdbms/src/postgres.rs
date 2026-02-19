use crate::runtime::BlockingRuntime;
use gall::error::{Error, Result};
use gall::trunk::{Trunk, TrunkCapabilities};
use sqlx::PgPool;

/// PostgreSQL-backed trunk using sqlx.
///
/// Schema: `(id TEXT, collection TEXT, data BYTEA, PRIMARY KEY (id, collection))`
/// Uses the `ON CONFLICT ... DO UPDATE` upsert pattern for stash.
pub struct PostgresTrunk {
    pool: PgPool,
    collection: String,
    rt: BlockingRuntime,
}

impl PostgresTrunk {
    /// Create a new PostgresTrunk from a connection URL.
    ///
    /// The URL should be in the format `postgres://user:pass@host/db`.
    /// A table `gall_data` is created if it does not already exist.
    pub fn new(url: &str, collection: &str) -> Result<Self> {
        let rt = BlockingRuntime::new()?;
        let pool = rt
            .block_on(async { PgPool::connect(url).await })
            .map_err(|e| Error::storage(format!("postgres connect: {e}")))?;

        // Create table if not exists
        rt.block_on(async {
            sqlx::query(
                "CREATE TABLE IF NOT EXISTS gall_data (
                    id TEXT NOT NULL,
                    collection TEXT NOT NULL,
                    data BYTEA NOT NULL,
                    PRIMARY KEY (id, collection)
                )",
            )
            .execute(&pool)
            .await
        })
        .map_err(|e| Error::storage(format!("postgres init: {e}")))?;

        Ok(Self {
            pool,
            collection: collection.to_string(),
            rt,
        })
    }
}

impl Trunk for PostgresTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        self.rt
            .block_on(async {
                sqlx::query(
                    "INSERT INTO gall_data (id, collection, data) VALUES ($1, $2, $3)
                     ON CONFLICT (id, collection) DO UPDATE SET data = $3",
                )
                .bind(id)
                .bind(&self.collection)
                .bind(bytes)
                .execute(&self.pool)
                .await
            })
            .map_err(|e| Error::storage(format!("postgres stash: {e}")))?;
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let row: Option<(Vec<u8>,)> = self
            .rt
            .block_on(async {
                sqlx::query_as("SELECT data FROM gall_data WHERE id = $1 AND collection = $2")
                    .bind(id)
                    .bind(&self.collection)
                    .fetch_optional(&self.pool)
                    .await
            })
            .map_err(|e| Error::storage(format!("postgres crack: {e}")))?;
        Ok(row.map(|(d,)| d))
    }

    fn toss(&self, id: &str) -> Result<()> {
        self.rt
            .block_on(async {
                sqlx::query("DELETE FROM gall_data WHERE id = $1 AND collection = $2")
                    .bind(id)
                    .bind(&self.collection)
                    .execute(&self.pool)
                    .await
            })
            .map_err(|e| Error::storage(format!("postgres toss: {e}")))?;
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        let rows: Vec<(String,)> = self
            .rt
            .block_on(async {
                sqlx::query_as("SELECT id FROM gall_data WHERE collection = $1 ORDER BY id")
                    .bind(&self.collection)
                    .fetch_all(&self.pool)
                    .await
            })
            .map_err(|e| Error::storage(format!("postgres list: {e}")))?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: true,
            supports_native_indexes: true,
            trunk_type: "PostgresTrunk",
            ..Default::default()
        }
    }
}
