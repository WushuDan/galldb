use crate::runtime::BlockingRuntime;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, KeySchemaElement, KeyType,
    ScalarAttributeType,
};
use aws_sdk_dynamodb::Client;
use gall::error::{Error, Result};
use gall::trunk::{require_collection_name, Trunk, TrunkCapabilities};

/// DynamoDB-backed trunk.
///
/// Schema: `pk` (String, HASH) = collection, `sk` (String, RANGE) = id,
/// `data` (Binary) = document bytes.
pub struct DynamoDbTrunk {
    client: Client,
    table_name: String,
    collection: String,
    rt: BlockingRuntime,
}

impl DynamoDbTrunk {
    /// Create a new DynamoDB trunk.
    ///
    /// If `sdk_config` is `None`, the default credential chain is loaded from
    /// the environment.
    pub fn new(
        table_name: impl Into<String>,
        collection: impl Into<String>,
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
            table_name: table_name.into(),
            collection,
            rt,
        })
    }

    /// Create a new DynamoDB trunk using a custom endpoint (useful for LocalStack).
    pub fn with_endpoint(
        table_name: impl Into<String>,
        collection: impl Into<String>,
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
            table_name: table_name.into(),
            collection,
            rt,
        })
    }

    /// Create the DynamoDB table if it doesn't exist (on-demand billing).
    ///
    /// This is a convenience method for LocalStack testing — in production the
    /// table should be provisioned by infrastructure-as-code.
    pub fn ensure_table(&self) -> Result<()> {
        let result = self.rt.block_on(
            self.client
                .create_table()
                .table_name(&self.table_name)
                .key_schema(
                    KeySchemaElement::builder()
                        .attribute_name("pk")
                        .key_type(KeyType::Hash)
                        .build()
                        .map_err(|e| Error::storage(format!("dynamodb key schema: {e}")))?,
                )
                .key_schema(
                    KeySchemaElement::builder()
                        .attribute_name("sk")
                        .key_type(KeyType::Range)
                        .build()
                        .map_err(|e| Error::storage(format!("dynamodb key schema: {e}")))?,
                )
                .attribute_definitions(
                    AttributeDefinition::builder()
                        .attribute_name("pk")
                        .attribute_type(ScalarAttributeType::S)
                        .build()
                        .map_err(|e| Error::storage(format!("dynamodb attr def: {e}")))?,
                )
                .attribute_definitions(
                    AttributeDefinition::builder()
                        .attribute_name("sk")
                        .attribute_type(ScalarAttributeType::S)
                        .build()
                        .map_err(|e| Error::storage(format!("dynamodb attr def: {e}")))?,
                )
                .billing_mode(BillingMode::PayPerRequest)
                .send(),
        );

        match result {
            Ok(_) => Ok(()),
            Err(e) => {
                let service_err = e.into_service_error();
                // Table already exists — that's fine
                if format!("{service_err}").contains("Table already exists")
                    || format!("{service_err}").contains("ResourceInUseException")
                {
                    Ok(())
                } else {
                    Err(Error::storage(format!(
                        "dynamodb create_table: {service_err}"
                    )))
                }
            }
        }
    }
}

impl Trunk for DynamoDbTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        self.rt
            .block_on(
                self.client
                    .put_item()
                    .table_name(&self.table_name)
                    .item("pk", AttributeValue::S(self.collection.clone()))
                    .item("sk", AttributeValue::S(id.to_string()))
                    .item("data", AttributeValue::B(bytes.to_vec().into()))
                    .send(),
            )
            .map_err(|e| Error::storage(format!("dynamodb put_item: {e}")))?;
        Ok(())
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let result = self
            .rt
            .block_on(
                self.client
                    .get_item()
                    .table_name(&self.table_name)
                    .key("pk", AttributeValue::S(self.collection.clone()))
                    .key("sk", AttributeValue::S(id.to_string()))
                    .send(),
            )
            .map_err(|e| Error::storage(format!("dynamodb get_item: {e}")))?;

        match result.item() {
            Some(item) => match item.get("data") {
                Some(AttributeValue::B(blob)) => Ok(Some(blob.as_ref().to_vec())),
                _ => Err(Error::storage("dynamodb: missing data attribute")),
            },
            None => Ok(None),
        }
    }

    fn toss(&self, id: &str) -> Result<()> {
        self.rt
            .block_on(
                self.client
                    .delete_item()
                    .table_name(&self.table_name)
                    .key("pk", AttributeValue::S(self.collection.clone()))
                    .key("sk", AttributeValue::S(id.to_string()))
                    .send(),
            )
            .map_err(|e| Error::storage(format!("dynamodb delete_item: {e}")))?;
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        let mut ids = Vec::new();
        let mut exclusive_start_key: Option<std::collections::HashMap<String, AttributeValue>> =
            None;

        loop {
            let mut req = self
                .client
                .query()
                .table_name(&self.table_name)
                .key_condition_expression("pk = :pk")
                .expression_attribute_values(":pk", AttributeValue::S(self.collection.clone()))
                .projection_expression("sk");

            if let Some(start_key) = &exclusive_start_key {
                req = req.set_exclusive_start_key(Some(start_key.clone()));
            }

            let resp = self
                .rt
                .block_on(req.send())
                .map_err(|e| Error::storage(format!("dynamodb query: {e}")))?;

            for item in resp.items() {
                if let Some(AttributeValue::S(sk)) = item.get("sk") {
                    ids.push(sk.clone());
                }
            }

            match resp.last_evaluated_key() {
                Some(key) if !key.is_empty() => {
                    exclusive_start_key = Some(key.clone());
                }
                _ => break,
            }
        }

        ids.sort();
        Ok(ids)
    }

    fn capabilities(&self) -> TrunkCapabilities {
        TrunkCapabilities {
            is_durable: true,
            trunk_type: "dynamodb",
            ..Default::default()
        }
    }

    fn crack_all_bytes(&self) -> Result<Vec<(String, Vec<u8>)>> {
        let mut results = Vec::new();
        let mut exclusive_start_key: Option<std::collections::HashMap<String, AttributeValue>> =
            None;

        loop {
            let mut req = self
                .client
                .query()
                .table_name(&self.table_name)
                .key_condition_expression("pk = :pk")
                .expression_attribute_values(":pk", AttributeValue::S(self.collection.clone()))
                .projection_expression("sk, #d")
                .expression_attribute_names("#d", "data");

            if let Some(start_key) = &exclusive_start_key {
                req = req.set_exclusive_start_key(Some(start_key.clone()));
            }

            let resp = self
                .rt
                .block_on(req.send())
                .map_err(|e| Error::storage(format!("dynamodb query: {e}")))?;

            for item in resp.items() {
                if let (Some(AttributeValue::S(sk)), Some(AttributeValue::B(blob))) =
                    (item.get("sk"), item.get("data"))
                {
                    results.push((sk.clone(), blob.as_ref().to_vec()));
                }
            }

            match resp.last_evaluated_key() {
                Some(key) if !key.is_empty() => {
                    exclusive_start_key = Some(key.clone());
                }
                _ => break,
            }
        }

        results.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(results)
    }
}
