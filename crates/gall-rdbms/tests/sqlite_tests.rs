use gall::prelude::*;
use gall_rdbms::SqliteTrunk;
use tempfile::TempDir;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, DeriveNutment)]
struct User {
    id: String,
    email: String,
}

#[test]
fn sqlite_trunk_roundtrip() {
    let trunk = SqliteTrunk::in_memory("users").unwrap();
    let tree = Tree::<User>::new(
        TreeConfig {
            collection: "users".into(),
            ..Default::default()
        },
        trunk,
    )
    .unwrap();

    let u = User {
        id: "u1".into(),
        email: "a@b.com".into(),
    };
    tree.stash(&u).unwrap();

    let got = tree.crack("u1").unwrap().unwrap();
    assert_eq!(got.email, "a@b.com");
}

#[test]
fn sqlite_trunk_toss_and_list() {
    let trunk = SqliteTrunk::in_memory("users").unwrap();

    trunk.stash_bytes("a", b"hello").unwrap();
    trunk.stash_bytes("b", b"world").unwrap();

    let mut ids = trunk.list_ids().unwrap();
    ids.sort();
    assert_eq!(ids, vec!["a", "b"]);

    trunk.toss("a").unwrap();
    let ids = trunk.list_ids().unwrap();
    assert_eq!(ids, vec!["b"]);
}

#[test]
fn sqlite_trunk_crack_all() {
    let trunk = SqliteTrunk::in_memory("test").unwrap();

    trunk.stash_bytes("a", b"hello").unwrap();
    trunk.stash_bytes("b", b"world").unwrap();

    let all = trunk.crack_all_bytes().unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].0, "a");
    assert_eq!(all[1].0, "b");
}

#[test]
fn sqlite_trunk_collection_isolation() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("test.db");

    let trunk_a = SqliteTrunk::new(&path, "col_a").unwrap();
    let trunk_b = SqliteTrunk::new(&path, "col_b").unwrap();

    trunk_a.stash_bytes("k1", b"from_a").unwrap();
    trunk_b.stash_bytes("k1", b"from_b").unwrap();

    assert_eq!(trunk_a.crack_bytes("k1").unwrap().unwrap(), b"from_a");
    assert_eq!(trunk_b.crack_bytes("k1").unwrap().unwrap(), b"from_b");

    assert_eq!(trunk_a.list_ids().unwrap().len(), 1);
    assert_eq!(trunk_b.list_ids().unwrap().len(), 1);
}

#[test]
fn sqlite_trunk_persistent_file() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("test.db");

    {
        let trunk = SqliteTrunk::new(&path, "docs").unwrap();
        trunk.stash_bytes("k1", b"persistent").unwrap();
    }

    // Re-open and verify data persists.
    let trunk2 = SqliteTrunk::new(&path, "docs").unwrap();
    let data = trunk2.crack_bytes("k1").unwrap().unwrap();
    assert_eq!(data, b"persistent");
}

#[test]
fn sqlite_trunk_capabilities() {
    let trunk = SqliteTrunk::in_memory("test").unwrap();
    let caps = trunk.capabilities();
    assert!(caps.is_durable);
    assert_eq!(caps.trunk_type, "sqlite");
}
