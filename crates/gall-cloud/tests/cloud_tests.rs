/// Compile-check: verify trunk types implement Trunk + Send + Sync.
fn _assert_trunk_send_sync<T: gall::trunk::Trunk + Send + Sync>() {}

#[cfg(feature = "s3")]
#[test]
fn s3_trunk_is_trunk_send_sync() {
    _assert_trunk_send_sync::<gall_cloud::S3Trunk>();
}

#[cfg(feature = "dynamodb")]
#[test]
fn dynamodb_trunk_is_trunk_send_sync() {
    _assert_trunk_send_sync::<gall_cloud::DynamoDbTrunk>();
}

#[cfg(feature = "azure-blob")]
#[test]
fn azure_blob_trunk_is_trunk_send_sync() {
    _assert_trunk_send_sync::<gall_cloud::AzureBlobTrunk>();
}

#[cfg(feature = "azure-table")]
#[test]
fn azure_table_trunk_is_trunk_send_sync() {
    _assert_trunk_send_sync::<gall_cloud::AzureTableTrunk>();
}

// ── Integration tests (env-gated) ───────────────────────────────────────

#[cfg(feature = "s3")]
#[test]
fn s3_roundtrip() {
    use gall::trunk::Trunk;

    let endpoint = match std::env::var("GALL_TEST_S3_ENDPOINT") {
        Ok(v) => v,
        Err(_) => {
            eprintln!("skipping s3_roundtrip: GALL_TEST_S3_ENDPOINT not set");
            return;
        }
    };
    let bucket = std::env::var("GALL_TEST_S3_BUCKET").unwrap_or_else(|_| "gall-test".into());

    let trunk = gall_cloud::S3Trunk::with_endpoint(&bucket, "cloud-test", &endpoint).unwrap();

    let caps = trunk.capabilities();
    assert!(caps.is_durable);
    assert_eq!(caps.trunk_type, "s3");

    trunk.stash_bytes("s3-1", b"hello s3").unwrap();
    assert_eq!(
        trunk.crack_bytes("s3-1").unwrap(),
        Some(b"hello s3".to_vec())
    );

    let ids = trunk.list_ids().unwrap();
    assert!(ids.contains(&"s3-1".to_string()));

    trunk.toss("s3-1").unwrap();
    assert_eq!(trunk.crack_bytes("s3-1").unwrap(), None);
}

#[cfg(feature = "dynamodb")]
#[test]
fn dynamodb_roundtrip() {
    use gall::trunk::Trunk;

    let endpoint = match std::env::var("GALL_TEST_DYNAMODB_ENDPOINT") {
        Ok(v) => v,
        Err(_) => {
            eprintln!("skipping dynamodb_roundtrip: GALL_TEST_DYNAMODB_ENDPOINT not set");
            return;
        }
    };
    let table = std::env::var("GALL_TEST_DYNAMODB_TABLE").unwrap_or_else(|_| "gall-test".into());

    let trunk = gall_cloud::DynamoDbTrunk::with_endpoint(&table, "cloud-test", &endpoint).unwrap();
    trunk.ensure_table().unwrap();

    let caps = trunk.capabilities();
    assert!(caps.is_durable);
    assert_eq!(caps.trunk_type, "dynamodb");

    trunk.stash_bytes("ddb-1", b"hello dynamo").unwrap();
    assert_eq!(
        trunk.crack_bytes("ddb-1").unwrap(),
        Some(b"hello dynamo".to_vec())
    );

    let ids = trunk.list_ids().unwrap();
    assert!(ids.contains(&"ddb-1".to_string()));

    let all = trunk.crack_all_bytes().unwrap();
    assert!(all.iter().any(|(id, _)| id == "ddb-1"));

    trunk.toss("ddb-1").unwrap();
    assert_eq!(trunk.crack_bytes("ddb-1").unwrap(), None);
}

#[cfg(feature = "azure-blob")]
#[test]
fn azure_blob_roundtrip() {
    use gall::trunk::Trunk;

    if std::env::var("GALL_TEST_AZURE_BLOB_CONN").is_err() {
        eprintln!("skipping azure_blob_roundtrip: GALL_TEST_AZURE_BLOB_CONN not set");
        return;
    }

    let trunk = gall_cloud::AzureBlobTrunk::emulator("gall-test", "cloud-test").unwrap();

    let caps = trunk.capabilities();
    assert!(caps.is_durable);
    assert_eq!(caps.trunk_type, "azure-blob");

    trunk.stash_bytes("ab-1", b"hello blob").unwrap();
    assert_eq!(
        trunk.crack_bytes("ab-1").unwrap(),
        Some(b"hello blob".to_vec())
    );

    let ids = trunk.list_ids().unwrap();
    assert!(ids.contains(&"ab-1".to_string()));

    trunk.toss("ab-1").unwrap();
    assert_eq!(trunk.crack_bytes("ab-1").unwrap(), None);
}

#[cfg(feature = "azure-table")]
#[test]
fn azure_table_roundtrip() {
    use gall::trunk::Trunk;

    if std::env::var("GALL_TEST_AZURE_TABLE_CONN").is_err() {
        eprintln!("skipping azure_table_roundtrip: GALL_TEST_AZURE_TABLE_CONN not set");
        return;
    }

    let trunk = gall_cloud::AzureTableTrunk::emulator("galltest", "cloud-test").unwrap();
    trunk.ensure_table().unwrap();

    let caps = trunk.capabilities();
    assert!(caps.is_durable);
    assert_eq!(caps.trunk_type, "azure-table");

    trunk.stash_bytes("at-1", b"hello table").unwrap();
    assert_eq!(
        trunk.crack_bytes("at-1").unwrap(),
        Some(b"hello table".to_vec())
    );

    let ids = trunk.list_ids().unwrap();
    assert!(ids.contains(&"at-1".to_string()));

    trunk.toss("at-1").unwrap();
    assert_eq!(trunk.crack_bytes("at-1").unwrap(), None);
}
