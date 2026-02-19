// Compile-check tests for Postgres and MySQL Send+Sync bounds.

#[cfg(feature = "postgres")]
#[test]
fn postgres_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<gall_rdbms::PostgresTrunk>();
}

#[cfg(feature = "mysql")]
#[test]
fn mysql_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<gall_rdbms::MySqlTrunk>();
}

// Env-gated integration tests — only run when a real database URL is
// provided via the corresponding environment variable.

#[cfg(feature = "postgres")]
#[test]
fn postgres_trunk_roundtrip() {
    let url = match std::env::var("POSTGRES_URL") {
        Ok(u) => u,
        Err(_) => {
            eprintln!("POSTGRES_URL not set, skipping");
            return;
        }
    };
    use gall::trunk::Trunk;
    let trunk = gall_rdbms::PostgresTrunk::new(&url, "test_collection").unwrap();
    trunk.stash_bytes("key1", b"hello").unwrap();
    let got = trunk.crack_bytes("key1").unwrap().unwrap();
    assert_eq!(got, b"hello");
    trunk.toss("key1").unwrap();
    assert!(trunk.crack_bytes("key1").unwrap().is_none());
}

#[cfg(feature = "mysql")]
#[test]
fn mysql_trunk_roundtrip() {
    let url = match std::env::var("MYSQL_URL") {
        Ok(u) => u,
        Err(_) => {
            eprintln!("MYSQL_URL not set, skipping");
            return;
        }
    };
    use gall::trunk::Trunk;
    let trunk = gall_rdbms::MySqlTrunk::new(&url, "test_collection").unwrap();
    trunk.stash_bytes("key1", b"hello").unwrap();
    let got = trunk.crack_bytes("key1").unwrap().unwrap();
    assert_eq!(got, b"hello");
    trunk.toss("key1").unwrap();
    assert!(trunk.crack_bytes("key1").unwrap().is_none());
}

#[cfg(feature = "mssql")]
#[test]
fn mssql_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<gall_rdbms::MsSqlTrunk>();
}

#[cfg(feature = "mssql")]
#[test]
fn mssql_trunk_roundtrip() {
    let conn_str = match std::env::var("MSSQL_URL") {
        Ok(u) => u,
        Err(_) => {
            eprintln!("MSSQL_URL not set, skipping");
            return;
        }
    };
    use gall::trunk::Trunk;
    let trunk = gall_rdbms::MsSqlTrunk::new(&conn_str, "test_collection").unwrap();
    trunk.stash_bytes("key1", b"hello").unwrap();
    let got = trunk.crack_bytes("key1").unwrap().unwrap();
    assert_eq!(got, b"hello");
    trunk.toss("key1").unwrap();
    assert!(trunk.crack_bytes("key1").unwrap().is_none());
}

// SQLite native index test — always runs when the sqlite feature is on.

#[cfg(feature = "sqlite")]
#[test]
fn sqlite_native_index_create_and_lookup() {
    use gall_rdbms::native_index::SqliteNativeIndex;
    use parking_lot::Mutex;
    use rusqlite::Connection;
    use std::sync::Arc;

    let conn = Connection::open_in_memory().unwrap();
    // Create a table matching what SqliteTrunk might use.
    conn.execute(
        "CREATE TABLE IF NOT EXISTS gall_store (
            id TEXT PRIMARY KEY,
            collection TEXT NOT NULL,
            data TEXT NOT NULL
        )",
        [],
    )
    .unwrap();

    // Insert some JSON data.
    conn.execute(
        "INSERT INTO gall_store (id, collection, data) VALUES (?1, ?2, ?3)",
        ["u1", "users", r#"{"email":"a@b.com","name":"Alice"}"#],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO gall_store (id, collection, data) VALUES (?1, ?2, ?3)",
        ["u2", "users", r#"{"email":"c@d.com","name":"Bob"}"#],
    )
    .unwrap();

    let conn = Arc::new(Mutex::new(conn));
    let idx =
        SqliteNativeIndex::new(Arc::clone(&conn), "gall_store", "idx_email", "$.email").unwrap();

    let results = idx.lookup("a@b.com").unwrap();
    assert_eq!(results, vec!["u1".to_string()]);

    let range_results = idx.range("a", "d").unwrap();
    assert_eq!(range_results.len(), 2);
}

#[cfg(feature = "sqlite")]
#[test]
fn sqlite_native_index_range_query() {
    use gall_rdbms::native_index::SqliteNativeIndex;
    use parking_lot::Mutex;
    use rusqlite::Connection;
    use std::sync::Arc;

    let conn = Connection::open_in_memory().unwrap();
    conn.execute(
        "CREATE TABLE IF NOT EXISTS items (
            id TEXT PRIMARY KEY,
            collection TEXT NOT NULL,
            data TEXT NOT NULL
        )",
        [],
    )
    .unwrap();

    conn.execute(
        "INSERT INTO items (id, collection, data) VALUES (?1, ?2, ?3)",
        ["i1", "items", r#"{"price":"10"}"#],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO items (id, collection, data) VALUES (?1, ?2, ?3)",
        ["i2", "items", r#"{"price":"20"}"#],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO items (id, collection, data) VALUES (?1, ?2, ?3)",
        ["i3", "items", r#"{"price":"30"}"#],
    )
    .unwrap();

    let conn = Arc::new(Mutex::new(conn));
    let idx = SqliteNativeIndex::new(Arc::clone(&conn), "items", "idx_price", "$.price").unwrap();

    // Range from "10" to "20" should include i1 and i2.
    let results = idx.range("10", "20").unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.contains(&"i1".to_string()));
    assert!(results.contains(&"i2".to_string()));

    // Lookup exact value.
    let results = idx.lookup("30").unwrap();
    assert_eq!(results, vec!["i3".to_string()]);
}
