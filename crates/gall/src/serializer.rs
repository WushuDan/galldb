use crate::error::{Error, Result};
use serde::{de::DeserializeOwned, Serialize};

/// Trait describing a serialization format.
///
/// **Note:** The generic methods make this trait *not* object-safe.
/// Use [`SerializerKind`] (enum dispatch) when you need to store
/// a serializer in a struct field.
pub trait Serializer: Send + Sync {
    fn serialize<T: Serialize>(&self, val: &T) -> Result<Vec<u8>>;
    fn deserialize<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T>;
    fn name(&self) -> &'static str;
}

/// Enum-dispatched serializer that can be stored without `dyn`.
///
/// Solves the object-safety limitation of the [`Serializer`] trait.
#[derive(Debug, Clone, Default)]
pub enum SerializerKind {
    #[default]
    Json,
}

impl SerializerKind {
    pub fn serialize<T: Serialize>(&self, val: &T) -> Result<Vec<u8>> {
        match self {
            Self::Json => serde_json::to_vec(val).map_err(|e| Error::serialization(e.to_string())),
        }
    }

    pub fn deserialize<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T> {
        match self {
            Self::Json => {
                serde_json::from_slice(bytes).map_err(|e| Error::serialization(e.to_string()))
            }
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::Json => "json",
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct JsonSerializer;

impl Serializer for JsonSerializer {
    fn serialize<T: Serialize>(&self, val: &T) -> Result<Vec<u8>> {
        serde_json::to_vec(val).map_err(|e| Error::serialization(e.to_string()))
    }

    fn deserialize<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T> {
        serde_json::from_slice(bytes).map_err(|e| Error::serialization(e.to_string()))
    }

    fn name(&self) -> &'static str {
        "serde_json"
    }
}
