use crate::runtime::BlockingRuntime;
use aws_sdk_s3::Client;
use gall::error::{Error, Result};
use gall::trunk::{require_collection_name, Trunk, TrunkCapabilities};

/// S3-backed trunk.
///
/// Key layout: `{prefix}{collection}/{id}`
pub struct S3Trunk {
    client: Client,
    bucket: String,
    collection: String,
    prefix: String,
    rt: BlockingRuntime,
}

impl S3Trunk {
    /// Create a new S3 trunk.
    ///
    /// If `sdk_config` is `None`, the default credential chain is loaded from
    /// the environment.
    pub fn new(
        bucket: impl Into<String>,
        collection: impl Into<String>,
        prefix: impl Into<String>,
        sdk_config: Option<aws_config::SdkConfig>,
    ) -> Result<Self> {
        let collection = collection.into();
        require_collection_name(&collection)?;
        let rt = BlockingRuntime::new()?;
        let config = match sdk_config {
            Some(c) => c,
            None => rt.block_on(aws_config::load_defaults(
                aws_config::BehaviorVersion::latest(),
            )),
        };
        let client = Client::new(&config);
        Ok(Self {
            client,
            bucket: bucket.into(),
            collection,
            prefix: prefix.into(),
            rt,
        })
    }

    /// Create a new S3 trunk using a custom endpoint (useful for LocalStack).
    pub fn with_endpoint(
        bucket: impl Into<String>,
        collection: impl Into<String>,
        endpoint_url: &str,
    ) -> Result<Self> {
        Self::with_endpoint_and_prefix(bucket, collection, "", endpoint_url)
    }

    /// Create a new S3 trunk using a custom endpoint and key prefix.
    pub fn with_endpoint_and_prefix(
        bucket: impl Into<String>,
        collection: impl Into<String>,
        prefix: impl Into<String>,
        endpoint_url: &str,
    ) -> Result<Self> {
        let collection = collection.into();
        require_collection_name(&collection)?;
        let rt = BlockingRuntime::new()?;
        let config = rt.block_on(
            aws_config::defaults(aws_config::BehaviorVersion::latest())
                .endpoint_url(endpoint_url)
                .load(),
        );
        let client = Client::new(&config);
        Ok(Self {
            client,
            bucket: bucket.into(),
            collection,
            prefix: prefix.into(),
            rt,
        })
    }

    fn key(&self, id: &str) -> String {
        format!("{}{}/{}", self.prefix, self.collection, id)
    }

    fn strip_prefix(&self, key: &str) -> Option<String> {
        let dir = format!("{}{}/", self.prefix, self.collection);
        key.strip_prefix(&dir).map(|s| s.to_string())
    }
}

impl Trunk for S3Trunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        let key = self.key(id);
        self.rt
            .block_on(
                self.client
                    .put_object()
                    .bucket(&self.bucket)
                    .key(&key)
                    .body(bytes.to_vec().into())
                    .send(),
            )
            .map_err(|e| Error::storage(format!("s3 put_object: {e}")))?;
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let key = self.key(id);
        let result = self.rt.block_on(
            self.client
                .get_object()
                .bucket(&self.bucket)
                .key(&key)
                .send(),
        );

        match result {
            Ok(output) => {
                let data = self
                    .rt
                    .block_on(output.body.collect())
                    .map_err(|e| Error::storage(format!("s3 get_object body: {e}")))?;
                Ok(Some(data.into_bytes().to_vec()))
            }
            Err(e) => {
                let service_err = e.into_service_error();
                if service_err.is_no_such_key() {
                    Ok(None)
                } else {
                    Err(Error::storage(format!("s3 get_object: {service_err}")))
                }
            }
        }
    }

    fn toss(&self, id: &str) -> Result<()> {
        let key = self.key(id);
        self.rt
            .block_on(
                self.client
                    .delete_object()
                    .bucket(&self.bucket)
                    .key(&key)
                    .send(),
            )
            .map_err(|e| Error::storage(format!("s3 delete_object: {e}")))?;
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        let dir = format!("{}{}/", self.prefix, self.collection);
        let mut ids = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let mut req = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(&dir);

            if let Some(token) = &continuation_token {
                req = req.continuation_token(token);
            }

            let resp = self
                .rt
                .block_on(req.send())
                .map_err(|e| Error::storage(format!("s3 list_objects_v2: {e}")))?;

            for obj in resp.contents() {
                if let Some(key) = obj.key() {
                    if let Some(id) = self.strip_prefix(key) {
                        if !id.is_empty() {
                            ids.push(id);
                        }
                    }
                }
            }

            if resp.is_truncated.unwrap_or(false) {
                continuation_token = resp.next_continuation_token().map(|s| s.to_string());
            } else {
                break;
            }
        }

        ids.sort();
        Ok(ids)
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: true,
            trunk_type: "s3",
            ..Default::default()
        }
    }
}
