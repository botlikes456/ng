use async_trait::async_trait;

use crate::model::{Row, Value};
use crate::storage::StorageError;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SqlStatement {
    pub sql: String,
    pub params: Vec<Value>,
}

impl SqlStatement {
    pub fn new(sql: impl Into<String>, params: Vec<Value>) -> Self {
        Self {
            sql: sql.into(),
            params,
        }
    }

    pub fn script(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            params: Vec::new(),
        }
    }
}

#[async_trait]
pub(crate) trait SqlConnection: Send + Sync {
    async fn fetch(&self, statement: SqlStatement) -> Result<Vec<Row>, StorageError>;

    async fn execute(&self, statement: SqlStatement) -> Result<u64, StorageError>;

    async fn execute_many(&self, statements: Vec<SqlStatement>) -> Result<(), StorageError>;
}

#[async_trait]
pub(crate) trait SqlExecutor: SqlConnection {
    async fn begin(&self) -> Result<Box<dyn SqlSessionExecutor>, StorageError>;
}

#[async_trait]
pub(crate) trait SqlSessionExecutor: SqlConnection {
    async fn commit(&mut self) -> Result<(), StorageError>;

    async fn rollback(&mut self) -> Result<(), StorageError>;
}
