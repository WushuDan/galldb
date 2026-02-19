use crate::provider::CloudStorageProvider;
use crate::runtime::BlockingRuntime;
use gall::error::Result;
use gall::trunk::{Trunk, TrunkCapabilities};

/// Generic cloud trunk backed by any [`CloudStorageProvider`].
///
/// Keys are scoped as `{collection}/{id}` within the provider's namespace.
pub struct CloudTrunk {
    provider: Box<dyn CloudStorageProvider>,
    collection: String,
    rt: BlockingRuntime,
}

impl CloudTrunk {
    pub fn new(
        provider: Box<dyn CloudStorageProvider>,
        collection: impl Into<String>,
    ) -> Result<Self> {
        Ok(Self {
            provider,
            collection: collection.into(),
            rt: BlockingRuntime::new()?,
        })
    }

    fn scoped_key(&self, id: &str) -> String {
        format!("{}/{}", self.collection, id)
    }

    fn strip_prefix<'a>(&self, key: &'a str) -> Option<&'a str> {
        let prefix = format!("{}/", self.collection);
        key.strip_prefix(&prefix)
    }
}

impl Trunk for CloudTrunk {
    fn stash_bytes(&self, id: &str, data: &[u8]) -> Result<()> {
        let key = self.scoped_key(id);
        self.rt.block_on(self.provider.put(&key, data))
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let key = self.scoped_key(id);
        self.rt.block_on(self.provider.get(&key))
    }

    fn toss(&self, id: &str) -> Result<()> {
        let key = self.scoped_key(id);
        self.rt.block_on(self.provider.delete(&key))
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        let keys = self.rt.block_on(self.provider.list_keys())?;
        Ok(keys
            .iter()
            .filter_map(|k| self.strip_prefix(k).map(|s| s.to_string()))
            .collect())
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: true,
            trunk_type: "cloud",
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::{CloudFuture, CloudStorageProvider};
    use dashmap::DashMap;
    use std::sync::Arc;

    /// In-memory cloud provider for testing.
    struct InMemoryCloudProvider {
        data: Arc<DashMap<String, Vec<u8>>>,
    }

    impl InMemoryCloudProvider {
        fn new() -> Self {
            Self {
                data: Arc::new(DashMap::new()),
            }
        }
    }

    impl CloudStorageProvider for InMemoryCloudProvider {
        fn put(&self, key: &str, data: &[u8]) -> CloudFuture<'_, ()> {
            let key = key.to_string();
            let data = data.to_vec();
            let store = Arc::clone(&self.data);
            Box::pin(async move {
                store.insert(key, data);
                Ok(())
            })
        }

        fn get(&self, key: &str) -> CloudFuture<'_, Option<Vec<u8>>> {
            let key = key.to_string();
            let store = Arc::clone(&self.data);
            Box::pin(async move { Ok(store.get(&key).map(|v| v.value().clone())) })
        }

        fn delete(&self, key: &str) -> CloudFuture<'_, ()> {
            let key = key.to_string();
            let store = Arc::clone(&self.data);
            Box::pin(async move {
                store.remove(&key);
                Ok(())
            })
        }

        fn list_keys(&self) -> CloudFuture<'_, Vec<String>> {
            let store = Arc::clone(&self.data);
            Box::pin(async move { Ok(store.iter().map(|e| e.key().clone()).collect()) })
        }

        fn provider_type(&self) -> &'static str {
            "in-memory"
        }
    }

    #[test]
    fn cloud_trunk_roundtrip() {
        let provider = InMemoryCloudProvider::new();
        let trunk = CloudTrunk::new(Box::new(provider), "test-col").unwrap();

        trunk.stash_bytes("doc1", b"hello").unwrap();
        let data = trunk.crack_bytes("doc1").unwrap();
        assert_eq!(data, Some(b"hello".to_vec()));

        trunk.toss("doc1").unwrap();
        let data = trunk.crack_bytes("doc1").unwrap();
        assert_eq!(data, None);
    }

    #[test]
    fn cloud_trunk_list_ids_scopes_by_collection() {
        let shared = Arc::new(DashMap::new());
        // Simulate two collections sharing the same provider storage
        shared.insert("col-a/id1".to_string(), b"a1".to_vec());
        shared.insert("col-a/id2".to_string(), b"a2".to_vec());
        shared.insert("col-b/id3".to_string(), b"b3".to_vec());

        let provider = InMemoryCloudProvider { data: shared };
        let trunk = CloudTrunk::new(Box::new(provider), "col-a").unwrap();

        let ids = trunk.list_ids().unwrap();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&"id1".to_string()));
        assert!(ids.contains(&"id2".to_string()));
    }

    #[test]
    fn cloud_provider_is_object_safe() {
        let _: Box<dyn CloudStorageProvider> = Box::new(InMemoryCloudProvider::new());
    }

    #[test]
    fn cloud_trunk_capabilities() {
        let provider = InMemoryCloudProvider::new();
        let trunk = CloudTrunk::new(Box::new(provider), "test").unwrap();
        let caps = trunk.capabilities();
        assert!(caps.is_durable);
        assert_eq!(caps.trunk_type, "cloud");
    }
}
