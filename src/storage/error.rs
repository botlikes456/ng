use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::capabilities::{BackendKind, Capability};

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
