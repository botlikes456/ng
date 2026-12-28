use thiserror::Error;

use ng_storage::StorageError;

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

#[cfg(test)]
mod tests {
    use super::*;
    use ng_storage::StorageError;

    #[test]
    fn constructors_produce_expected_variants_and_messages() {
        assert_eq!(
            DataError::invalid_topic("bad topic"),
            DataError::InvalidTopic {
                message: "bad topic".to_string()
            }
        );
        assert_eq!(
            DataError::invalid_factor("bad factor"),
            DataError::InvalidFactor {
                message: "bad factor".to_string()
            }
        );
        assert_eq!(
            DataError::invalid_data("bad data"),
            DataError::InvalidData {
                message: "bad data".to_string()
            }
        );
        assert_eq!(
            DataError::cipher("bad cipher"),
            DataError::Cipher {
                message: "bad cipher".to_string()
            }
        );
        assert_eq!(
            DataError::schema_sync("bad schema"),
            DataError::SchemaSync {
                message: "bad schema".to_string()
            }
        );
        assert_eq!(
            DataError::id_generation("bad id"),
            DataError::IdGeneration {
                message: "bad id".to_string()
            }
        );
        assert_eq!(
            DataError::invalid_config("bad config"),
            DataError::InvalidConfig {
                message: "bad config".to_string()
            }
        );
        assert_eq!(
            DataError::invalid_config("bad config").to_string(),
            "invalid configuration: bad config"
        );
        assert_eq!(
            DataError::UnsupportedFactor {
                message: "unsupported".to_string()
            }
            .to_string(),
            "unsupported factor type: unsupported"
        );
        let storage_error = StorageError::NotFound {
            entity: "thing".to_string(),
        };
        assert_eq!(
            DataError::from(storage_error.clone()),
            DataError::Storage(storage_error)
        );
    }
}
