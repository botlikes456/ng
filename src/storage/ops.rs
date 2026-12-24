use async_trait::async_trait;

use super::capabilities::{StorageCapabilities, capability_for_schema_change};
use super::criteria::Criteria;
use super::error::StorageError;
use super::request::{
    CountRequest, DeleteRequest, FindRequest, PageRequest, RowLock, TableRef, UpdateRequest,
};
use super::schema::{SchemaChange, TableSpec};
use crate::model::{Page, Row};

#[async_trait]
pub trait StorageOps: Send + Sync {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError>;

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError>;

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError>;

    async fn count(&self, request: &CountRequest) -> Result<u64, StorageError>;

    async fn exists(&self, table: &TableRef, criteria: &Criteria) -> Result<bool, StorageError>;

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError>;

    async fn insert_many(&self, table: &TableRef, rows: &[Row]) -> Result<u64, StorageError>;

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError>;

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError>;
}

#[async_trait]
pub trait Storage: StorageOps {
    fn capabilities(&self) -> StorageCapabilities;

    async fn begin(&self) -> Result<Box<dyn StorageSession>, StorageError>;

    async fn apply_schema(&self, change: &SchemaChange) -> Result<(), StorageError> {
        Err(StorageError::unsupported(
            self.capabilities().backend,
            capability_for_schema_change(change),
        ))
    }

    async fn describe_table(&self, _table: &TableRef) -> Result<Option<TableSpec>, StorageError> {
        Err(StorageError::unsupported(
            self.capabilities().backend,
            super::capabilities::Capability::SchemaReflect,
        ))
    }

    async fn truncate(&self, _table: &TableRef) -> Result<(), StorageError> {
        Err(StorageError::unsupported(
            self.capabilities().backend,
            super::capabilities::Capability::SchemaTruncate,
        ))
    }

    async fn health_check(&self) -> Result<(), StorageError> {
        Ok(())
    }
}

#[async_trait]
pub trait StorageSession: StorageOps {
    async fn commit(&mut self) -> Result<(), StorageError>;

    async fn rollback(&mut self) -> Result<(), StorageError>;
}

pub fn require_lock_capability(
    capabilities: &StorageCapabilities,
    lock: Option<RowLock>,
) -> Result<(), StorageError> {
    match lock {
        None => Ok(()),
        Some(RowLock::ForUpdate) => capabilities.require(super::capabilities::Capability::RowLock),
        Some(RowLock::ForUpdateNoWait) => {
            capabilities.require(super::capabilities::Capability::RowLockNoWait)
        }
        Some(RowLock::ForUpdateSkipLocked) => {
            capabilities.require(super::capabilities::Capability::SkipLocked)
        }
    }
}
