use thiserror::Error;

use crate::storage::StorageError;

#[derive(Clone, Debug, Error, PartialEq)]
pub enum DataError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("topic not found: {identifier}")]
    TopicNotFound { identifier: String },
    #[error("factor[{factor_id}] not found in topic[{topic_id}]")]
    FactorNotFound { topic_id: String, factor_id: String },
    #[error("invalid topic: {message}")]
    InvalidTopic { message: String },
    #[error("invalid factor: {message}")]
    InvalidFactor { message: String },
    #[error("invalid data: {message}")]
    InvalidData { message: String },
    #[error("unsupported factor type: {message}")]
    UnsupportedFactor { message: String },
    #[error("optimistic lock failed for {entity}[{id}] at version {version}")]
    OptimisticLock {
        entity: String,
        id: String,
        version: i64,
    },
    #[error("schema synchronization failed: {message}")]
    SchemaSync { message: String },
    #[error("id generation failed: {message}")]
    IdGeneration { message: String },
    #[error("invalid configuration: {message}")]
    InvalidConfig { message: String },
    #[error("encryption failed: {message}")]
    Cipher { message: String },
    #[error("metadata entity not found: {entity}")]
    NotFound { entity: String },
    #[error("too many entities found for {entity}: {found}")]
    TooManyEntities { entity: String, found: usize },
}

impl DataError {
    pub fn invalid_topic(message: impl Into<String>) -> Self {
        Self::InvalidTopic {
            message: message.into(),
        }
    }

    pub fn invalid_factor(message: impl Into<String>) -> Self {
        Self::InvalidFactor {
            message: message.into(),
        }
    }

    pub fn invalid_data(message: impl Into<String>) -> Self {
        Self::InvalidData {
            message: message.into(),
        }
    }

    pub fn cipher(message: impl Into<String>) -> Self {
        Self::Cipher {
            message: message.into(),
        }
    }

    pub fn schema_sync(message: impl Into<String>) -> Self {
        Self::SchemaSync {
            message: message.into(),
        }
    }

    pub fn id_generation(message: impl Into<String>) -> Self {
        Self::IdGeneration {
            message: message.into(),
        }
    }

    pub fn invalid_config(message: impl Into<String>) -> Self {
        Self::InvalidConfig {
            message: message.into(),
        }
    }
}
