use std::sync::Arc;

use async_trait::async_trait;
use ng_model::{Page, Row};
use ng_storage::{
    BackendKind, Capability, CountRequest, Criteria, DeleteRequest, FindRequest, PageRequest,
    SchemaChange, Storage, StorageCapabilities, StorageConfig, StorageError, StorageOps, TableRef,
    UpdateRequest, evaluate_criteria, require_non_empty_criteria,
};

use crate::memory::MemoryStorage;

use super::layout::ObjectLayout;
use super::store::{ListPage, ObjectStore};

fn encode_row(backend: &BackendKind, row: &Row) -> Result<Vec<u8>, StorageError> {
    serde_json::to_vec(row).map_err(|error| StorageError::backend(
        backend.clone(),
        format!("failed to serialize row to json: {error}"),
        false,
    ))
}

fn decode_row(backend: &BackendKind, bytes: &[u8]) -> Result<Row, StorageError> {
    serde_json::from_slice::<Row>(bytes).map_err(|error| StorageError::TypeConversion {
        column: None,
        message: format!(
            "failed to decode object json for backend {backend}: {error}"
        ),
    })
}

pub(crate) struct ObjectStorage {
    store: Arc<dyn ObjectStore>,
    layout: ObjectLayout,
    backend: BackendKind,
}

impl ObjectStorage {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        layout: ObjectLayout,
        backend: BackendKind,
    ) -> Self {
        Self {
            store,
            layout,
            backend,
        }
    }

    async fn scan_entries(&self, table: &TableRef) -> Result<Vec<(String, Row)>, StorageError> {
        let prefix = self.layout.table_prefix(table)?;
        let mut entries = Vec::new();
        let mut continuation: Option<String> = None;
        loop {
            let page: ListPage = self
                .store
                .list(&prefix, continuation.clone(), Some(1000))
                .await?;
            for meta in page.objects {
                if let Some(bytes) = self.store.get(&meta.key).await? {
                    let row = decode_row(&self.backend, &bytes)?;
                    entries.push((meta.key, row));
                }
            }
            match page.continuation {
                Some(token) if !token.is_empty() => continuation = Some(token),
                _ => break,
            }
        }
        Ok(entries)
    }

    async fn load_memory(&self, table: &TableRef) -> Result<MemoryStorage, StorageError> {
        let entries = self.scan_entries(table).await?;
        let memory = MemoryStorage::new();
        for (_, row) in entries {
            memory.insert(table, &row).await?;
        }
        Ok(memory)
    }
}

#[async_trait]
impl StorageOps for ObjectStorage {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        let memory = self.load_memory(&request.table).await?;
        memory.find(request).await
    }

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError> {
        let memory = self.load_memory(&request.table).await?;
        memory.find_one(request).await
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        let memory = self.load_memory(&request.query.table).await?;
        memory.page(request).await
    }

    async fn count(&self, request: &CountRequest) -> Result<u64, StorageError> {
        let memory = self.load_memory(&request.table).await?;
        memory.count(request).await
    }

    async fn exists(&self, table: &TableRef, criteria: &Criteria) -> Result<bool, StorageError> {
        let memory = self.load_memory(table).await?;
        memory.exists(table, criteria).await
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        let key = self.layout.key_for_row(table, row)?;
        let bytes = encode_row(&self.backend, row)?;
        self.store.put(&key, bytes).await
    }

    async fn insert_many(&self, table: &TableRef, rows: &[Row]) -> Result<u64, StorageError> {
        for row in rows {
            let key = self.layout.key_for_row(table, row)?;
            let bytes = encode_row(&self.backend, row)?;
            self.store.put(&key, bytes).await.map_err(|error| {
                StorageError::backend(
                    self.backend.clone(),
                    format!("failed to insert object[{key}]: {error}"),
                    false,
                )
            })?;
        }
        Ok(rows.len() as u64)
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        require_non_empty_criteria(&request.criteria, "update")?;
        if request.values.is_empty() {
            return Err(StorageError::invalid_criteria(
                "update requires at least one column",
            ));
        }
        let entries = self.scan_entries(&request.table).await?;
        let mut updated = 0u64;
        for (key, row) in entries {
            if !evaluate_criteria(&request.criteria, &row)? {
                continue;
            }
            let mut next = row;
            for (column, value) in &request.values {
                next.insert(column.clone(), value.clone());
            }
            let bytes = encode_row(&self.backend, &next)?;
            self.store.put(&key, bytes).await?;
            updated += 1;
        }
        Ok(updated)
    }

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError> {
        require_non_empty_criteria(&request.criteria, "delete")?;
        let entries = self.scan_entries(&request.table).await?;
        let mut deleted = 0u64;
        for (key, row) in entries {
            if !evaluate_criteria(&request.criteria, &row)? {
                continue;
            }
            if self.store.delete(&key).await? {
                deleted += 1;
            }
        }
        Ok(deleted)
    }
}

fn object_capabilities(backend: BackendKind) -> StorageCapabilities {
    StorageCapabilities::new(backend).with_all([
        Capability::SchemaTruncate,
        Capability::Distinct,
        Capability::Projection,
        Capability::GroupBy,
        Capability::AggregateCount,
        Capability::AggregateCountDistinct,
        Capability::AggregateSum,
        Capability::AggregateAvg,
        Capability::AggregateMax,
        Capability::AggregateMin,
        Capability::CriteriaIn,
        Capability::CriteriaLike,
        Capability::CriteriaComputedArithmetic,
        Capability::CriteriaComputedDate,
        Capability::CriteriaComputedCase,
        Capability::SortMultiple,
        Capability::OffsetPagination,
        Capability::BatchInsert,
    ])
}

#[async_trait]
impl Storage for ObjectStorage {
    fn capabilities(&self) -> StorageCapabilities {
        object_capabilities(self.backend.clone())
    }

    async fn begin(&self) -> Result<Box<dyn ng_storage::StorageSession>, StorageError> {
        Err(StorageError::unsupported(
            self.backend.clone(),
            Capability::Transactions,
        ))
    }

    async fn apply_schema(&self, change: &SchemaChange) -> Result<(), StorageError> {
        let capability = ng_storage::capabilities::capability_for_schema_change(change);
        Err(StorageError::unsupported(self.backend.clone(), capability))
    }

    async fn truncate(&self, table: &TableRef) -> Result<(), StorageError> {
        self.capabilities().require(Capability::SchemaTruncate)?;
        let prefix = self.layout.table_prefix(table)?;
        self.store.delete_prefix(&prefix).await?;
        Ok(())
    }

    async fn health_check(&self) -> Result<(), StorageError> {
        self.store.list("", None, Some(1)).await?;
        Ok(())
    }
}

pub(crate) fn factory_layout(
    config: &StorageConfig,
    backend: BackendKind,
) -> Result<ObjectLayout, StorageError> {
    ObjectLayout::from_config(config, backend, chrono::Utc::now().naive_utc())
}

pub(crate) fn storage_from_parts(
    store: Arc<dyn ObjectStore>,
    config: &StorageConfig,
    backend: BackendKind,
) -> Result<ObjectStorage, StorageError> {
    let layout = factory_layout(config, backend.clone())?;
    Ok(ObjectStorage::new(store, layout, backend))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    use chrono::NaiveDate;
    use ng_model::Value;
    use ng_storage::{
        Aggregate, ColumnRef, Condition, Criteria, Expr, IndexSpec, Literal, Pageable,
        SchemaChange, SelectColumn, Selection, SortDirection, SortKey, StorageSession, TableSpec,
    };
    use parking_lot::Mutex;

    use crate::object::layout::ObjectLayout;
    use crate::object::store::{ListPage, ObjectMeta};

    #[derive(Default)]
    struct FakeStore {
        objects: Mutex<HashMap<String, Vec<u8>>>,
        listed_only: Mutex<Vec<String>>,
        fail_put: Mutex<Option<String>>,
    }

    impl FakeStore {
        fn put_raw(&self, key: &str, bytes: Vec<u8>) {
            self.objects.lock().insert(key.to_string(), bytes);
        }

        fn keys(&self) -> Vec<String> {
            let mut keys: Vec<String> = self.objects.lock().keys().cloned().collect();
            keys.sort();
            keys
        }
    }

    #[async_trait]
    impl ObjectStore for FakeStore {
        async fn put(&self, key: &str, bytes: Vec<u8>) -> Result<(), StorageError> {
            if let Some(failure) = self.fail_put.lock().clone() {
                return Err(StorageError::backend(
                    BackendKind::S3,
                    format!("failed to put {key}: {failure}"),
                    false,
                ));
            }
            self.objects.lock().insert(key.to_string(), bytes);
            Ok(())
        }

        async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
            Ok(self.objects.lock().get(key).cloned())
        }

        async fn delete(&self, key: &str) -> Result<bool, StorageError> {
            Ok(self.objects.lock().remove(key).is_some())
        }

        async fn delete_prefix(&self, prefix: &str) -> Result<u64, StorageError> {
            let mut guard = self.objects.lock();
            let before = guard.len();
            guard.retain(|key, _| !key.starts_with(prefix));
            Ok((before - guard.len()) as u64)
        }

        async fn list(
            &self,
            prefix: &str,
            continuation: Option<String>,
            max_keys: Option<u32>,
        ) -> Result<ListPage, StorageError> {
            let mut objects: Vec<ObjectMeta> = Vec::new();
            for key in self.keys() {
                if key.starts_with(prefix) {
                    objects.push(ObjectMeta {
                        key,
                        size: 0,
                        last_modified: None,
                        etag: None,
                        storage_class: None,
                    });
                }
            }
            for key in self.listed_only.lock().iter() {
                if key.starts_with(prefix) {
                    objects.push(ObjectMeta {
                        key: key.clone(),
                        size: 0,
                        last_modified: None,
                        etag: None,
                        storage_class: None,
                    });
                }
            }
            if let Some(token) = continuation {
                objects.retain(|meta| meta.key > token);
            }
            let page_size = max_keys.unwrap_or(1000) as usize;
            let continuation = if objects.len() > page_size {
                objects.truncate(page_size);
                objects.last().map(|meta| meta.key.clone())
            } else {
                None
            };
            Ok(ListPage {
                objects,
                continuation,
            })
        }
    }

    fn fixed_config(backend: BackendKind, params: &[(&str, &str)]) -> StorageConfig {
        let mut config = StorageConfig::new(backend);
        for (key, value) in params {
            config.params.insert((*key).to_string(), value.to_string());
        }
        config
    }

    fn fixed_layout(backend: BackendKind, params: &[(&str, &str)]) -> ObjectLayout {
        let config = fixed_config(backend.clone(), params);
        ObjectLayout::from_config(
            &config,
            backend,
            NaiveDate::from_ymd_opt(2024, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )
        .unwrap()
    }

    fn row(id: i64, name: &str, amount: i64) -> Row {
        let mut row = Row::new();
        row.insert("id_".to_string(), Value::Int(id));
        row.insert("name".to_string(), Value::String(name.to_string()));
        row.insert("amount".to_string(), Value::Int(amount));
        row
    }

    fn storage(backend: BackendKind) -> (Arc<FakeStore>, ObjectStorage) {
        let store = Arc::new(FakeStore::default());
        let object_storage = ObjectStorage::new(
            store.clone(),
            fixed_layout(backend.clone(), &[]),
            backend,
        );
        (store, object_storage)
    }

    #[tokio::test]
    async fn crud_and_query_operations_work_over_objects() {
        let (store, storage) = storage(BackendKind::S3);
        let table = TableRef::new("items");
        storage.insert(&table, &row(1, "alpha", 10)).await.unwrap();
        assert_eq!(
            storage
                .insert_many(&table, &[row(2, "beta", 20), row(3, "alpha", 30)])
                .await
                .unwrap(),
            2
        );
        assert_eq!(storage.insert_many(&table, &[]).await.unwrap(), 0);
        assert_eq!(
            storage.find(&FindRequest::new("items")).await.unwrap().len(),
            3
        );
        assert_eq!(
            storage
                .find_one(&FindRequest::new("items").criteria(Criteria::single(
                    Condition::Expr(Expr::column_equals("id_", 1i64)),
                )))
                .await
                .unwrap()
                .unwrap()
                .get("name"),
            Some(&Value::String("alpha".to_string()))
        );
        assert!(storage
            .find_one(&FindRequest::new("items").criteria(Criteria::single(
                Condition::Expr(Expr::column_equals("id_", 99i64)),
            )))
            .await
            .unwrap()
            .is_none());
        let error = storage
            .find_one(&FindRequest::new("items"))
            .await
            .unwrap_err();
        assert!(matches!(error, StorageError::TooManyRows { found: 2, .. }));

        let page = storage
            .page(&PageRequest::new(
                FindRequest::new("items")
                    .sort(vec![SortKey {
                        column: "id_".to_string(),
                        direction: SortDirection::Asc,
                    }]),
                Pageable::new(1, 2),
            ))
            .await
            .unwrap();
        assert_eq!(page.item_count, 3);
        assert_eq!(page.page_count, 2);
        assert_eq!(page.data.len(), 2);

        assert_eq!(storage.count(&CountRequest::new("items", Criteria::empty())).await.unwrap(), 3);
        assert!(storage.exists(&table, &Criteria::empty()).await.unwrap());
        assert!(!storage
            .exists(
                &table,
                &Criteria::single(Condition::Expr(Expr::column_equals("id_", 99i64))),
            )
            .await
            .unwrap());

        let selection = Selection::Columns(vec![
            SelectColumn::column("name"),
            SelectColumn::aggregated(
                Literal::column("amount"),
                Aggregate::Sum,
                "total",
            ),
        ]);
        let aggregated = storage
            .find(&FindRequest::new("items").columns(selection))
            .await
            .unwrap();
        assert_eq!(aggregated.len(), 2);
        let distinct = storage
            .find(&FindRequest::new("items").distinct(true).columns(Selection::Columns(vec![
                SelectColumn::column("name"),
            ])))
            .await
            .unwrap();
        assert_eq!(distinct.len(), 2);

        let mut values = Row::new();
        values.insert("name".to_string(), Value::String("updated".to_string()));
        let updated = storage
            .update(&UpdateRequest::new(
                table.clone(),
                Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
                values,
            ))
            .await
            .unwrap();
        assert_eq!(updated, 1);
        let deleted = storage
            .delete(&DeleteRequest::new(
                table.clone(),
                Criteria::single(Condition::Expr(Expr::column_equals("id_", 2i64))),
            ))
            .await
            .unwrap();
        assert_eq!(deleted, 1);
        assert_eq!(storage.count(&CountRequest::new("items", Criteria::empty())).await.unwrap(), 2);

        storage.truncate(&table).await.unwrap();
        assert_eq!(storage.find(&FindRequest::new("items")).await.unwrap().len(), 0);
        storage.health_check().await.unwrap();
        assert_eq!(storage.capabilities().backend, BackendKind::S3);
        assert!(storage.capabilities().supports(Capability::Distinct));
        assert!(!storage.capabilities().supports(Capability::Transactions));
        let error = storage.begin().await.map(|_: Box<dyn StorageSession>| ()).unwrap_err();
        assert!(matches!(error, StorageError::UnsupportedCapability { .. }));
        let schema = schema_change();
        let error = storage.apply_schema(&schema).await.unwrap_err();
        assert!(matches!(error, StorageError::UnsupportedCapability { .. }));
        let keys = store.keys();
        assert!(keys.is_empty(), "{keys:?}");
    }

    fn schema_change() -> SchemaChange {
        SchemaChange::create_table(
            TableSpec::new("items", Vec::new())
                .primary_key(vec!["id".to_string()])
                .indexes(vec![IndexSpec::new(None, vec!["name".to_string()], false)]),
        )
    }

    #[tokio::test]
    async fn pagination_continuations_empty_objects_and_errors_are_handled() {
        let (store, storage) = storage(BackendKind::Oss);
        let table = TableRef::new("items");
        for id in 1..=3 {
            storage.insert(&table, &row(id, "x", id)).await.unwrap();
        }
        store.listed_only.lock().push("items/ghost".to_string());
        store.put_raw("items/bad", b"not-json".to_vec());
        let error = storage.find(&FindRequest::new("items")).await.unwrap_err();
        assert!(matches!(error, StorageError::TypeConversion { .. }));
        store.objects.lock().remove("items/bad");

        let page = storage
            .page(&PageRequest::new(
                FindRequest::new("items").limit(0),
                Pageable::new(1, 1),
            ))
            .await
            .unwrap();
        assert_eq!(page.item_count, 3);
        let empty_page = storage
            .page(&PageRequest::new(
                FindRequest::new("items").criteria(Criteria::single(Condition::Expr(
                    Expr::column_equals("id_", 99i64),
                ))),
                Pageable::new(1, 10),
            ))
            .await
            .unwrap();
        assert_eq!(empty_page.item_count, 0);

        *store.fail_put.lock() = Some("disk full".to_string());
        let error = storage
            .insert_many(&table, &[row(4, "y", 4)])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("failed to insert object"));
        let mut missing_id = Row::new();
        missing_id.insert("name".to_string(), Value::String("x".to_string()));
        assert!(storage.insert(&table, &missing_id).await.is_err());
        *store.fail_put.lock() = None;
        assert!(storage
            .update(&UpdateRequest::new(
                table.clone(),
                Criteria::empty(),
                row(1, "z", 1),
            ))
            .await
            .is_err());
        assert!(storage
            .delete(&DeleteRequest::new(table.clone(), Criteria::empty()))
            .await
            .is_err());
        let mut empty_values = Row::new();
        empty_values.clear();
        assert!(storage
            .update(&UpdateRequest::new(
                table,
                Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
                empty_values,
            ))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn storage_from_parts_builds_layout_and_factory_layout_uses_now() {
        let (store, _) = storage(BackendKind::S3);
        let config = fixed_config(BackendKind::S3, &[("prefix", "root")]);
        let object = storage_from_parts(store.clone(), &config, BackendKind::S3).unwrap();
        object
            .insert(&TableRef::new("t"), &row(1, "a", 1))
            .await
            .unwrap();
        let keys = store.keys();
        assert_eq!(keys.len(), 1);
        assert!(keys[0].starts_with("root/t/"));
        let layout = factory_layout(&fixed_config(BackendKind::Oss, &[]), BackendKind::Oss).unwrap();
        assert_eq!(
            layout.table_prefix(&TableRef::new("t")).unwrap(),
            "t/"
        );
        let _ = Literal::Column(ColumnRef::new("x"));
    }
}
