#[cfg(feature = "sqlite")]
use gall::error::{Error, Result};
#[cfg(feature = "sqlite")]
use parking_lot::Mutex;
#[cfg(feature = "sqlite")]
use rusqlite::Connection;
#[cfg(feature = "sqlite")]
use std::sync::Arc;

/// Creates and queries native SQLite indexes on JSON fields within stored data.
///
/// This leverages SQLite's `json_extract` function to build indexes directly
/// on JSON paths inside the `data` column, enabling fast lookups without
/// deserializing in application code.
#[cfg(feature = "sqlite")]
pub struct SqliteNativeIndex {
    conn: Arc<Mutex<Connection>>,
    table_name: String,
    json_path: String,
    index_name: String,
}

#[cfg(feature = "sqlite")]
impl SqliteNativeIndex {
    /// Create a native index on a JSON path within the data column.
    ///
    /// - `conn` — shared connection (same one used by `SqliteTrunk`).
    /// - `table_name` — the table to index (e.g. `"documents"`).
    /// - `index_name` — SQL index name (e.g. `"idx_email"`).
    /// - `json_path` — JSONPath expression (e.g. `"$.email"`).
    pub fn new(
        conn: Arc<Mutex<Connection>>,
        table_name: &str,
        index_name: &str,
        json_path: &str,
    ) -> Result<Self> {
        let idx = Self {
            conn,
            table_name: table_name.to_string(),
            json_path: json_path.to_string(),
            index_name: index_name.to_string(),
        };
        idx.create_index()?;
        Ok(idx)
    }

    fn create_index(&self) -> Result<()> {
        let sql = format!(
            "CREATE INDEX IF NOT EXISTS {} ON {} (json_extract(data, '{}'))",
            self.index_name, self.table_name, self.json_path
        );
        let conn = self.conn.lock();
        conn.execute(&sql, [])
            .map_err(|e| Error::storage(format!("create index: {e}")))?;
        Ok(())
    }

    /// Look up IDs where the JSON field equals the given text value.
    pub fn lookup(&self, value: &str) -> Result<Vec<String>> {
        let sql = format!(
            "SELECT id FROM {} WHERE json_extract(data, '{}') = ?1",
            self.table_name, self.json_path
        );
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|e| Error::storage(format!("prepare lookup: {e}")))?;
        let ids: Vec<String> = stmt
            .query_map([value], |row| row.get(0))
            .map_err(|e| Error::storage(format!("lookup: {e}")))?
            .filter_map(|r| r.ok())
            .collect();
        Ok(ids)
    }

    /// Look up IDs where the JSON field falls within a range (inclusive).
    pub fn range(&self, from: &str, to: &str) -> Result<Vec<String>> {
        let sql = format!(
            "SELECT id FROM {} WHERE json_extract(data, '{}') BETWEEN ?1 AND ?2",
            self.table_name, self.json_path
        );
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|e| Error::storage(format!("prepare range: {e}")))?;
        let ids: Vec<String> = stmt
            .query_map(rusqlite::params![from, to], |row| row.get(0))
            .map_err(|e| Error::storage(format!("range: {e}")))?
            .filter_map(|r| r.ok())
            .collect();
        Ok(ids)
    }
}
