use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("storage error: {0}")]
    Storage(String),

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("middleware error: {0}")]
    Middleware(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("transaction error: {0}")]
    Transaction(String),

    #[error("policy violation: {0}")]
    Policy(String),

    #[error("encryption error: {0}")]
    Encryption(String),

    #[error("compression error: {0}")]
    Compression(String),

    #[error("query error: {0}")]
    Query(String),

    #[error("sync error: {0}")]
    Sync(String),

    #[error("index error: {0}")]
    Index(String),

    #[error("unsupported: {0}")]
    Unsupported(String),

    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl Error {
    pub fn storage(msg: impl Into<String>) -> Self {
        Self::Storage(msg.into())
    }
    pub fn serialization(msg: impl Into<String>) -> Self {
        Self::Serialization(msg.into())
    }
    pub fn middleware(msg: impl Into<String>) -> Self {
        Self::Middleware(msg.into())
    }
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::InvalidArgument(msg.into())
    }
    pub fn conflict(msg: impl Into<String>) -> Self {
        Self::Conflict(msg.into())
    }
    pub fn transaction(msg: impl Into<String>) -> Self {
        Self::Transaction(msg.into())
    }
    pub fn policy(msg: impl Into<String>) -> Self {
        Self::Policy(msg.into())
    }
    pub fn encryption(msg: impl Into<String>) -> Self {
        Self::Encryption(msg.into())
    }
    pub fn compression(msg: impl Into<String>) -> Self {
        Self::Compression(msg.into())
    }
    pub fn query(msg: impl Into<String>) -> Self {
        Self::Query(msg.into())
    }
    pub fn sync(msg: impl Into<String>) -> Self {
        Self::Sync(msg.into())
    }
    pub fn index(msg: impl Into<String>) -> Self {
        Self::Index(msg.into())
    }
    pub fn unsupported(msg: impl Into<String>) -> Self {
        Self::Unsupported(msg.into())
    }
}
