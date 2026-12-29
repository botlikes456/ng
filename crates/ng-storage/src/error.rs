use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::capabilities::{BackendKind, Capability};
use crate::pager::PageableError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ConstraintKind {
    Unique,
    ForeignKey,
    NotNull,
    Check,
    Other,
}

#[derive(Clone, Debug, Error, PartialEq)]
pub enum StorageError {
    #[error("connection error on {backend}: {message}")]
    Connection {
        backend: BackendKind,
        message: String,
        retryable: bool,
    },
    #[error("timeout during {operation}: {message}")]
    Timeout { operation: String, message: String },
    #[error("constraint violation ({kind:?}): {message}")]
    Constraint {
        kind: ConstraintKind,
        constraint: Option<String>,
        message: String,
    },
    #[error("entity not found: {entity}")]
    NotFound { entity: String },
    #[error("too many rows found in {table}: {found}")]
    TooManyRows { table: String, found: usize },
    #[error("capability {capability} is not supported by {backend}")]
    UnsupportedCapability {
        backend: BackendKind,
        capability: Capability,
    },
    #[error("invalid criteria: {message}")]
    InvalidCriteria { message: String },
    #[error("invalid schema: {message}")]
    InvalidSchema { message: String },
    #[error("type conversion failed: {message}")]
    TypeConversion {
        column: Option<String>,
        message: String,
    },
    #[error("invalid transaction state: {message}")]
    Transaction { message: String },
    #[error("backend error on {backend}: {message}")]
    Backend {
        backend: BackendKind,
        code: Option<String>,
        message: String,
        retryable: bool,
    },
}

impl StorageError {
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Connection { retryable, .. } | Self::Backend { retryable, .. } => *retryable,
            Self::Timeout { .. } => true,
            _ => false,
        }
    }

    pub fn is_unique_violation(&self) -> bool {
        matches!(
            self,
            Self::Constraint {
                kind: ConstraintKind::Unique,
                ..
            }
        )
    }

    pub fn unsupported(backend: BackendKind, capability: Capability) -> Self {
        Self::UnsupportedCapability {
            backend,
            capability,
        }
    }

    pub fn invalid_criteria(message: impl Into<String>) -> Self {
        Self::InvalidCriteria {
            message: message.into(),
        }
    }

    pub fn invalid_schema(message: impl Into<String>) -> Self {
        Self::InvalidSchema {
            message: message.into(),
        }
    }

    pub fn backend(backend: BackendKind, message: impl Into<String>, retryable: bool) -> Self {
        Self::Backend {
            backend,
            code: None,
            message: message.into(),
            retryable,
        }
    }
}

impl From<PageableError> for StorageError {
    fn from(error: PageableError) -> Self {
        Self::InvalidCriteria {
            message: error.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pageable_error_converts_to_invalid_criteria() {
        assert_eq!(
            StorageError::from(PageableError::InvalidPageNumber),
            StorageError::InvalidCriteria {
                message: "page number must be greater than zero".to_string()
            }
        );
        assert_eq!(
            StorageError::from(PageableError::InvalidPageSize),
            StorageError::InvalidCriteria {
                message: "page size must be greater than zero".to_string()
            }
        );
    }

    #[test]
    fn constraint_kind_round_trips() {
        for (value, name) in [
            (ConstraintKind::Unique, "unique"),
            (ConstraintKind::ForeignKey, "foreign-key"),
            (ConstraintKind::NotNull, "not-null"),
            (ConstraintKind::Check, "check"),
            (ConstraintKind::Other, "other"),
        ] {
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{name}\""));
            let decoded: ConstraintKind = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }
    }

    #[test]
    fn storage_error_helpers_and_display_messages() {
        let connection = StorageError::Connection {
            backend: BackendKind::PostgreSql,
            message: "down".to_string(),
            retryable: true,
        };
        assert!(connection.is_retryable());
        assert!(!connection.is_unique_violation());
        assert_eq!(connection.to_string(), "connection error on postgresql: down");
        assert_eq!(connection.clone(), connection);
        assert!(!StorageError::Connection {
            backend: BackendKind::MySql,
            message: "down".to_string(),
            retryable: false,
        }
        .is_retryable());

        let timeout = StorageError::Timeout {
            operation: "query".to_string(),
            message: "slow".to_string(),
        };
        assert!(timeout.is_retryable());
        assert!(!timeout.is_unique_violation());
        assert_eq!(timeout.to_string(), "timeout during query: slow");

        let constraint = StorageError::Constraint {
            kind: ConstraintKind::Unique,
            constraint: Some("uk_name".to_string()),
            message: "duplicate".to_string(),
        };
        assert!(!constraint.is_retryable());
        assert!(constraint.is_unique_violation());
        assert_eq!(
            constraint.to_string(),
            "constraint violation (Unique): duplicate"
        );
        let foreign_key = StorageError::Constraint {
            kind: ConstraintKind::ForeignKey,
            constraint: None,
            message: "missing parent".to_string(),
        };
        assert!(!foreign_key.is_retryable());
        assert!(!foreign_key.is_unique_violation());

        let not_found = StorageError::NotFound {
            entity: "row".to_string(),
        };
        assert!(!not_found.is_retryable());
        assert!(!not_found.is_unique_violation());
        assert_eq!(not_found.to_string(), "entity not found: row");

        let too_many = StorageError::TooManyRows {
            table: "items".to_string(),
            found: 2,
        };
        assert!(!too_many.is_retryable());
        assert_eq!(too_many.to_string(), "too many rows found in items: 2");

        let unsupported = StorageError::unsupported(BackendKind::Memory, Capability::SchemaCreate);
        assert_eq!(
            unsupported,
            StorageError::UnsupportedCapability {
                backend: BackendKind::Memory,
                capability: Capability::SchemaCreate
            }
        );
        assert!(!unsupported.is_retryable());
        assert_eq!(
            unsupported.to_string(),
            "capability SchemaCreate is not supported by memory"
        );

        let invalid_criteria = StorageError::invalid_criteria("bad criteria");
        assert_eq!(
            invalid_criteria,
            StorageError::InvalidCriteria {
                message: "bad criteria".to_string()
            }
        );
        assert!(!invalid_criteria.is_retryable());
        assert_eq!(invalid_criteria.to_string(), "invalid criteria: bad criteria");

        let invalid_schema = StorageError::invalid_schema("bad schema");
        assert_eq!(
            invalid_schema,
            StorageError::InvalidSchema {
                message: "bad schema".to_string()
            }
        );
        assert!(!invalid_schema.is_retryable());
        assert_eq!(invalid_schema.to_string(), "invalid schema: bad schema");

        let conversion = StorageError::TypeConversion {
            column: Some("amount".to_string()),
            message: "not a number".to_string(),
        };
        assert!(!conversion.is_retryable());
        assert!(!conversion.is_unique_violation());
        assert_eq!(conversion.to_string(), "type conversion failed: not a number");

        let transaction = StorageError::Transaction {
            message: "aborted".to_string(),
        };
        assert!(!transaction.is_retryable());
        assert_eq!(transaction.to_string(), "invalid transaction state: aborted");

        let backend_retryable = StorageError::backend(BackendKind::MySql, "boom", true);
        assert_eq!(
            backend_retryable,
            StorageError::Backend {
                backend: BackendKind::MySql,
                code: None,
                message: "boom".to_string(),
                retryable: true
            }
        );
        assert!(backend_retryable.is_retryable());
        assert!(!backend_retryable.is_unique_violation());
        assert_eq!(backend_retryable.to_string(), "backend error on mysql: boom");

        let backend_fatal = StorageError::backend(BackendKind::Memory, "fatal", false);
        assert!(!backend_fatal.is_retryable());
        assert_eq!(
            backend_fatal,
            StorageError::Backend {
                backend: BackendKind::Memory,
                code: None,
                message: "fatal".to_string(),
                retryable: false
            }
        );
    }
}
