use thiserror::Error;

use crate::data::DataError;
use crate::storage::StorageError;

#[derive(Clone, Debug, Error, PartialEq)]
pub enum KernelError {
    #[error(transparent)]
    Data(#[from] DataError),
    #[error("compile error: {message}")]
    Compile { message: String },
    #[error("runtime error: {message}")]
    Runtime { message: String },
    #[error("action[{action_id}] failed: {message}")]
    Action { action_id: String, message: String },
    #[error("writer error: {message}")]
    Writer { message: String },
    #[error("monitor log error: {message}")]
    MonitorLog { message: String },
    #[error("recursion limit[{limit}] exceeded")]
    RecursionLimit { limit: usize },
    #[error("configuration error: {message}")]
    Config { message: String },
    #[error("not found: {entity}")]
    NotFound { entity: String },
}

impl KernelError {
    pub fn compile(message: impl Into<String>) -> Self {
        Self::Compile {
            message: message.into(),
        }
    }

    pub fn runtime(message: impl Into<String>) -> Self {
        Self::Runtime {
            message: message.into(),
        }
    }

    pub fn action(action_id: impl ToString, message: impl Into<String>) -> Self {
        Self::Action {
            action_id: action_id.to_string(),
            message: message.into(),
        }
    }

    pub fn writer(message: impl Into<String>) -> Self {
        Self::Writer {
            message: message.into(),
        }
    }
}

impl From<StorageError> for KernelError {
    fn from(error: StorageError) -> Self {
        Self::Data(DataError::Storage(error))
    }
}
