use async_trait::async_trait;

use super::capabilities::{StorageCapabilities, capability_for_schema_change};
use super::criteria::Criteria;
use super::error::StorageError;
use super::request::{
    CountRequest, DeleteRequest, FindRequest, PageRequest, RowLock, TableRef, UpdateRequest,
};
use super::schema::{SchemaChange, TableSpec};
use ng_model::{Page, Row};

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::{BackendKind, Capability, StorageCapabilities};
    use crate::criteria::Criteria;
    use crate::error::StorageError;
    use crate::pager::Pageable;
    use crate::request::{
        CountRequest, DeleteRequest, FindRequest, PageRequest, RowLock, TableRef, UpdateRequest,
    };
    use crate::schema::{IndexSpec, SchemaChange, TableSpec};
    use crate::test_support::StubStorage;
    use ng_model::{Row, Value};

    macro_rules! assert_unsupported {
        ($result:expr, $capability:expr) => {
            assert_eq!(
                $result.unwrap_err(),
                StorageError::UnsupportedCapability {
                    backend: BackendKind::Memory,
                    capability: $capability
                }
            );
        };
    }

    fn row(id: i64) -> Row {
        let mut row = Row::new();
        row.insert("id".to_string(), Value::Int(id));
        row
    }

    #[tokio::test]
    async fn stub_storage_operations_and_capabilities_work() {
        let storage = StubStorage::with_rows(vec![row(1)]);
        let table = TableRef::new("items");
        let find_request = FindRequest::new("items");
        assert_eq!(storage.find(&find_request).await.unwrap(), vec![row(1)]);
        assert_eq!(
            storage.find_one(&find_request).await.unwrap(),
            Some(row(1))
        );
        assert_eq!(
            storage
                .count(&CountRequest::new("items", Criteria::empty()))
                .await
                .unwrap(),
            1
        );
        assert!(storage.exists(&table, &Criteria::empty()).await.unwrap());
        let page = storage
            .page(&PageRequest::new(
                FindRequest::new("items"),
                Pageable::new(1, 10),
            ))
            .await
            .unwrap();
        assert_eq!(page.data, vec![row(1)]);
        assert_eq!(page.page_number, 1);
        assert_eq!(page.page_size, 10);
        assert_eq!(page.item_count, 1);
        assert_eq!(page.page_count, 1);

        storage.insert(&table, &row(2)).await.unwrap();
        assert_eq!(storage.snapshot().len(), 2);
        let inserted = storage.insert_many(&table, &[row(3), row(4)]).await.unwrap();
        assert_eq!(inserted, 2);
        assert_eq!(storage.snapshot().len(), 4);

        let mut values = Row::new();
        values.insert("name".to_string(), Value::String("updated".to_string()));
        let update_request = UpdateRequest::new("items", Criteria::empty(), values);
        assert_eq!(storage.update(&update_request).await.unwrap(), 4);
        assert!(storage.snapshot().iter().all(|stored| {
            stored.get("name") == Some(&Value::String("updated".to_string()))
        }));

        let delete_request = DeleteRequest::new("items", Criteria::empty());
        assert_eq!(storage.delete(&delete_request).await.unwrap(), 4);
        assert!(storage.snapshot().is_empty());
        assert!(!storage.exists(&table, &Criteria::empty()).await.unwrap());
        assert_eq!(storage.find_one(&find_request).await.unwrap(), None);
        assert!(storage.find(&find_request).await.unwrap().is_empty());

        let capabilities = storage.capabilities();
        assert_eq!(capabilities.backend, BackendKind::Memory);
        let error = storage.begin().await.map(|_| ()).unwrap_err();
        assert_eq!(
            error,
            StorageError::invalid_criteria("transactions are not supported")
        );
    }

    #[tokio::test]
    async fn storage_default_methods_report_unsupported_capabilities() {
        let storage = StubStorage::default();
        let table = TableRef::new("items");
        let spec = TableSpec::new("items", Vec::new());

        assert_unsupported!(storage
                .apply_schema(&SchemaChange::create_table(spec))
                .await, Capability::SchemaCreate);
        assert_unsupported!(storage
                .apply_schema(&SchemaChange::AlterTable {
                    table: table.clone(),
                    deltas: Vec::new(),
                })
                .await, Capability::SchemaAlter);
        assert_unsupported!(storage
                .apply_schema(&SchemaChange::drop_table("items"))
                .await, Capability::SchemaDrop);
        assert_unsupported!(storage
                .apply_schema(&SchemaChange::CreateIndex {
                    table: table.clone(),
                    index: IndexSpec::new(None, vec!["id".to_string()], false),
                })
                .await, Capability::SchemaAlter);
        assert_unsupported!(storage
                .apply_schema(&SchemaChange::DropIndex {
                    table: table.clone(),
                    name: "idx".to_string(),
                })
                .await, Capability::SchemaAlter);
        assert_unsupported!(storage.describe_table(&table).await, Capability::SchemaReflect);
        assert_unsupported!(storage.truncate(&table).await, Capability::SchemaTruncate);
        assert!(storage.health_check().await.is_ok());
        assert!(storage.begin().await.is_err());
    }

    #[test]
    fn lock_capabilities_are_required_per_lock_kind() {
        let empty = StorageCapabilities::new(BackendKind::Memory);
        assert!(require_lock_capability(&empty, None).is_ok());
        for (lock, capability) in [
            (RowLock::ForUpdate, Capability::RowLock),
            (RowLock::ForUpdateNoWait, Capability::RowLockNoWait),
            (RowLock::ForUpdateSkipLocked, Capability::SkipLocked),
        ] {
            let error = require_lock_capability(&empty, Some(lock)).unwrap_err();
            assert_eq!(
                error,
                StorageError::UnsupportedCapability {
                    backend: BackendKind::Memory,
                    capability
                }
            );
            let capabilities = StorageCapabilities::new(BackendKind::Memory).with(capability);
            assert!(require_lock_capability(&capabilities, Some(lock)).is_ok());
        }
        let wrong = StorageCapabilities::new(BackendKind::Memory).with(Capability::SkipLocked);
        assert!(require_lock_capability(&wrong, Some(RowLock::ForUpdate)).is_err());
    }

}
