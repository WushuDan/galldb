use gall::error::{Error, Result};
use gall::trunk::{Trunk, TrunkCapabilities};
use parking_lot::Mutex;
use rusqlite::Connection;
use std::path::Path;

/// SQLite-backed trunk using `rusqlite` (bundled).
///
/// Schema: `(id TEXT, collection TEXT, data BLOB, PRIMARY KEY (id, collection))`
/// WAL mode is enabled for concurrent readers.
pub struct SqliteTrunk {
    conn: Mutex<Connection>,
    collection: String,
}

impl SqliteTrunk {
    /// Open (or create) a SQLite database at `path` for the given
    /// collection.
    pub fn new(path: impl AsRef<Path>, collection: impl Into<String>) -> Result<Self> {
        let conn =
            Connection::open(path).map_err(|e| Error::storage(format!("sqlite open: {e}")))?;

        conn.execute_batch("PRAGMA journal_mode=WAL;")
            .map_err(|e| Error::storage(format!("sqlite WAL pragma: {e}")))?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS documents (
                id TEXT NOT NULL,
                collection TEXT NOT NULL,
                data BLOB NOT NULL,
                PRIMARY KEY (id, collection)
            )",
            [],
        )
        .map_err(|e| Error::storage(format!("sqlite create table: {e}")))?;

        Ok(Self {
            conn: Mutex::new(conn),
            collection: collection.into(),
        })
    }

    /// Open an in-memory SQLite database (non-durable).
    pub fn in_memory(collection: impl Into<String>) -> Result<Self> {
        let conn = Connection::open_in_memory()
            .map_err(|e| Error::storage(format!("sqlite in-memory: {e}")))?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS documents (
                id TEXT NOT NULL,
                collection TEXT NOT NULL,
                data BLOB NOT NULL,
                PRIMARY KEY (id, collection)
            )",
            [],
        )
        .map_err(|e| Error::storage(format!("sqlite create table: {e}")))?;

        Ok(Self {
            conn: Mutex::new(conn),
            collection: collection.into(),
        })
    }
}

impl Trunk for SqliteTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "INSERT OR REPLACE INTO documents (id, collection, data) VALUES (?1, ?2, ?3)",
            rusqlite::params![id, &self.collection, bytes],
        )
        .map_err(|e| Error::storage(format!("sqlite stash: {e}")))?;
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare("SELECT data FROM documents WHERE id = ?1 AND collection = ?2")
            .map_err(|e| Error::storage(format!("sqlite crack prepare: {e}")))?;

        let result = stmt.query_row(rusqlite::params![id, &self.collection], |row| {
            row.get::<_, Vec<u8>>(0)
        });

        match result {
            Ok(data) => Ok(Some(data)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(Error::storage(format!("sqlite crack: {e}"))),
        }
    }

    fn toss(&self, id: &str) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "DELETE FROM documents WHERE id = ?1 AND collection = ?2",
            rusqlite::params![id, &self.collection],
        )
        .map_err(|e| Error::storage(format!("sqlite toss: {e}")))?;
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare("SELECT id FROM documents WHERE collection = ?1 ORDER BY id")
            .map_err(|e| Error::storage(format!("sqlite list_ids prepare: {e}")))?;

        let ids = stmt
            .query_map(rusqlite::params![&self.collection], |row| {
                row.get::<_, String>(0)
            })
            .map_err(|e| Error::storage(format!("sqlite list_ids: {e}")))?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| Error::storage(format!("sqlite list_ids collect: {e}")))?;

        Ok(ids)
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: true,
            trunk_type: "sqlite",
            ..Default::default()
        }
    }

    fn crack_all_bytes(&self) -> Result<Vec<(String, Vec<u8>)>> {
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare("SELECT id, data FROM documents WHERE collection = ?1 ORDER BY id")
            .map_err(|e| Error::storage(format!("sqlite crack_all prepare: {e}")))?;

        let rows = stmt
            .query_map(rusqlite::params![&self.collection], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })
            .map_err(|e| Error::storage(format!("sqlite crack_all: {e}")))?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| Error::storage(format!("sqlite crack_all collect: {e}")))?;

        Ok(rows)
    }
}
