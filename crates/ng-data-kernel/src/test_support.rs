use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ng_backend::memory::MemoryStorage;
use ng_model::{Page, Row};
use ng_storage::{
    BackendKind, CountRequest, Criteria, DeleteRequest, FindRequest, PageRequest, SchemaChange,
    Storage, StorageCapabilities, StorageError, StorageOps, StorageSession, TableRef, TableSpec,
    UpdateRequest,
};

#[derive(Default)]
struct TestState {
    calls: Mutex<usize>,
    fail_at: Mutex<Option<usize>>,
    fail_from: Mutex<Option<usize>>,
}

impl TestState {
    fn check(&self) -> Result<(), StorageError> {
        let mut calls = self.calls.lock().unwrap();
        let current = *calls;
        *calls += 1;
        if *self.fail_at.lock().unwrap() == Some(current)
            || self
                .fail_from
                .lock()
                .unwrap()
                .is_some_and(|start| current >= start)
        {
            return Err(StorageError::backend(
                BackendKind::Memory,
                "injected failure",
                false,
            ));
        }
        Ok(())
    }
}

pub(crate) struct TestStorage {
    inner: MemoryStorage,
    state: Arc<TestState>,
}

impl TestStorage {
    pub(crate) fn new() -> Self {
        Self {
            inner: MemoryStorage::new(),
            state: Arc::new(TestState::default()),
        }
    }

    pub(crate) fn fail_at(&self, index: Option<usize>) {
        *self.state.calls.lock().unwrap() = 0;
        *self.state.fail_at.lock().unwrap() = index;
        *self.state.fail_from.lock().unwrap() = None;
    }

    pub(crate) fn fail_from(&self, start: Option<usize>) {
        *self.state.calls.lock().unwrap() = 0;
        *self.state.fail_at.lock().unwrap() = None;
        *self.state.fail_from.lock().unwrap() = start;
    }
}

impl Default for TestStorage {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl StorageOps for TestStorage {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        self.state.check()?;
        self.inner.find(request).await
    }

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError> {
        self.state.check()?;
        self.inner.find_one(request).await
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        self.state.check()?;
        self.inner.page(request).await
    }

    async fn count(&self, request: &CountRequest) -> Result<u64, StorageError> {
        self.state.check()?;
        self.inner.count(request).await
    }

    async fn exists(&self, table: &TableRef, criteria: &Criteria) -> Result<bool, StorageError> {
        self.state.check()?;
        self.inner.exists(table, criteria).await
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        self.state.check()?;
        self.inner.insert(table, row).await
    }

    async fn insert_many(&self, table: &TableRef, rows: &[Row]) -> Result<u64, StorageError> {
        self.state.check()?;
        self.inner.insert_many(table, rows).await
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        self.state.check()?;
        self.inner.update(request).await
    }

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError> {
        self.state.check()?;
        self.inner.delete(request).await
    }
}

#[async_trait]
impl Storage for TestStorage {
    fn capabilities(&self) -> StorageCapabilities {
        self.inner.capabilities()
    }

    async fn begin(&self) -> Result<Box<dyn StorageSession>, StorageError> {
        self.state.check()?;
        Ok(Box::new(TestSession {
            inner: self.inner.begin().await?,
            state: self.state.clone(),
        }))
    }

    async fn apply_schema(&self, change: &SchemaChange) -> Result<(), StorageError> {
        self.state.check()?;
        self.inner.apply_schema(change).await
    }

    async fn describe_table(&self, table: &TableRef) -> Result<Option<TableSpec>, StorageError> {
        self.state.check()?;
        self.inner.describe_table(table).await
    }

    async fn truncate(&self, table: &TableRef) -> Result<(), StorageError> {
        self.state.check()?;
        self.inner.truncate(table).await
    }

    async fn health_check(&self) -> Result<(), StorageError> {
        self.state.check()?;
        self.inner.health_check().await
    }
}

struct TestSession {
    inner: Box<dyn StorageSession>,
    state: Arc<TestState>,
}

#[async_trait]
impl StorageOps for TestSession {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        self.state.check()?;
        self.inner.find(request).await
    }

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError> {
        self.state.check()?;
        self.inner.find_one(request).await
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        self.state.check()?;
        self.inner.page(request).await
    }

    async fn count(&self, request: &CountRequest) -> Result<u64, StorageError> {
        self.state.check()?;
        self.inner.count(request).await
    }

    async fn exists(&self, table: &TableRef, criteria: &Criteria) -> Result<bool, StorageError> {
        self.state.check()?;
        self.inner.exists(table, criteria).await
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        self.state.check()?;
        self.inner.insert(table, row).await
    }

    async fn insert_many(&self, table: &TableRef, rows: &[Row]) -> Result<u64, StorageError> {
        self.state.check()?;
        self.inner.insert_many(table, rows).await
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        self.state.check()?;
        self.inner.update(request).await
    }

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError> {
        self.state.check()?;
        self.inner.delete(request).await
    }
}

#[async_trait]
impl StorageSession for TestSession {
    async fn commit(&mut self) -> Result<(), StorageError> {
        self.state.check()?;
        self.inner.commit().await
    }

    async fn rollback(&mut self) -> Result<(), StorageError> {
        self.state.check()?;
        self.inner.rollback().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ng_model::Value;
    use ng_storage::{
        ColumnSpec, ColumnType, Criteria, Pageable, SchemaChange, TableSpec,
    };

    fn table_spec() -> TableSpec {
        TableSpec::new(
            TableRef::new("items"),
            vec![
                ColumnSpec::new("id", ColumnType::BigInt).not_null(),
                ColumnSpec::new("name", ColumnType::VarChar { length: None }),
            ],
        )
        .primary_key(vec!["id".to_string()])
    }

    fn row(id: i64, name: &str) -> Row {
        let mut row = Row::new();
        row.insert("id".to_string(), Value::Int(id));
        row.insert("name".to_string(), Value::String(name.to_string()));
        row
    }

    async fn exercise_storage_success() -> (TestStorage, Box<dyn StorageSession>) {
        let storage = TestStorage::new();
        storage
            .apply_schema(&SchemaChange::create_table(table_spec()))
            .await
            .unwrap();
        let table = TableRef::new("items");
        let criteria = Criteria::empty();

        storage.insert(&table, &row(1, "a")).await.unwrap();
        let find = FindRequest::new(table.clone());
        assert!(storage.find_one(&find).await.unwrap().is_some());
        storage.insert_many(&table, &[row(2, "b")]).await.unwrap();
        assert_eq!(storage.find(&find).await.unwrap().len(), 2);
        assert_eq!(storage.page(&PageRequest::new(find.clone(), Pageable::new(1, 10))).await.unwrap().item_count, 2);
        assert_eq!(
            storage.count(&CountRequest::new(table.clone(), criteria.clone())).await.unwrap(),
            2
        );
        assert!(storage.exists(&table, &criteria).await.unwrap());
        let mut values = Row::new();
        values.insert("name".to_string(), Value::String("c".to_string()));
        let updated = storage
            .update(&UpdateRequest::new(
                table.clone(),
                Criteria::single(ng_storage::Condition::Expr(
                    ng_storage::Expr::column_equals("id", 1i64),
                )),
                values.clone(),
            ))
            .await
            .unwrap();
        assert_eq!(updated, 1);
        assert!(storage
            .delete(&DeleteRequest::new(
                table.clone(),
                Criteria::single(ng_storage::Condition::Expr(
                    ng_storage::Expr::column_equals("id", 2i64),
                )),
            ))
            .await
            .unwrap()
            == 1);
        assert!(storage
            .describe_table(&table)
            .await
            .unwrap()
            .is_some());
        storage.health_check().await.unwrap();
        let mut session = storage.begin().await.unwrap();
        assert_eq!(session.find(&find).await.unwrap().len(), 1);
        assert!(session.find_one(&find).await.unwrap().is_some());
        assert_eq!(
            session
                .page(&PageRequest::new(find.clone(), Pageable::new(1, 10)))
                .await
                .unwrap()
                .item_count,
            1
        );
        assert_eq!(
            session
                .count(&CountRequest::new(table.clone(), criteria.clone()))
                .await
                .unwrap(),
            1
        );
        assert!(session.exists(&table, &criteria).await.unwrap());
        session.insert(&table, &row(3, "d")).await.unwrap();
        session
            .insert_many(&table, &[row(4, "e")])
            .await
            .unwrap();
        session
            .update(&UpdateRequest::new(
                table.clone(),
                Criteria::single(ng_storage::Condition::Expr(
                    ng_storage::Expr::column_equals("id", 1i64),
                )),
                values,
            ))
            .await
            .unwrap();
        session
            .delete(&DeleteRequest::new(
                table.clone(),
                Criteria::single(ng_storage::Condition::Expr(
                    ng_storage::Expr::column_equals("id", 4i64),
                )),
            ))
            .await
            .unwrap();
        session.commit().await.unwrap();
        let mut session = storage.begin().await.unwrap();
        session.rollback().await.unwrap();
        storage.truncate(&table).await.unwrap();
        (storage, session)
    }

    #[tokio::test]
    async fn test_storage_and_session_forward_all_operations() {
        let (storage, mut session) = exercise_storage_success().await;
        let table = TableRef::new("items");
        let criteria = Criteria::empty();
        let find = FindRequest::new(table.clone());
        let mut values = Row::new();
        values.insert("name".to_string(), Value::String("x".to_string()));

        // Failure branches for every storage and session method.
        storage.fail_at(Some(0));
        assert!(storage.find(&find).await.is_err());
        storage.fail_from(Some(0));
        assert!(storage.find(&find).await.is_err());
        storage.fail_from(None);
        storage.fail_at(None);
        storage.fail_at(Some(0));
        assert!(storage.find_one(&find).await.is_err());
        storage.fail_at(Some(0));
        assert!(storage
            .page(&PageRequest::new(find.clone(), Pageable::new(1, 10)))
            .await
            .is_err());
        storage.fail_at(Some(0));
        assert!(storage
            .count(&CountRequest::new(table.clone(), criteria.clone()))
            .await
            .is_err());
        storage.fail_at(Some(0));
        assert!(storage.exists(&table, &criteria).await.is_err());
        storage.fail_at(Some(0));
        assert!(storage.insert(&table, &row(1, "a")).await.is_err());
        storage.fail_at(Some(0));
        assert!(storage.insert_many(&table, &[row(1, "a")]).await.is_err());
        storage.fail_at(Some(0));
        assert!(storage
            .update(&UpdateRequest::new(table.clone(), criteria.clone(), values.clone()))
            .await
            .is_err());
        storage.fail_at(Some(0));
        assert!(storage
            .delete(&DeleteRequest::new(table.clone(), criteria.clone()))
            .await
            .is_err());
        storage.fail_at(Some(0));
        assert!(storage.begin().await.is_err());
        storage.fail_at(Some(0));
        assert!(storage
            .apply_schema(&SchemaChange::create_table(table_spec()))
            .await
            .is_err());
        storage.fail_at(Some(0));
        assert!(storage.describe_table(&table).await.is_err());
        storage.fail_at(Some(0));
        assert!(storage.truncate(&table).await.is_err());
        storage.fail_at(Some(0));
        assert!(storage.health_check().await.is_err());

        storage.fail_at(Some(0));
        assert!(session.find(&find).await.is_err());
        storage.fail_at(Some(0));
        assert!(session.find_one(&find).await.is_err());
        storage.fail_at(Some(0));
        assert!(session
            .page(&PageRequest::new(find.clone(), Pageable::new(1, 10)))
            .await
            .is_err());
        storage.fail_at(Some(0));
        assert!(session
            .count(&CountRequest::new(table.clone(), criteria.clone()))
            .await
            .is_err());
        storage.fail_at(Some(0));
        assert!(session.exists(&table, &criteria).await.is_err());
        storage.fail_at(Some(0));
        assert!(session.insert(&table, &row(1, "a")).await.is_err());
        storage.fail_at(Some(0));
        assert!(session.insert_many(&table, &[row(1, "a")]).await.is_err());
        storage.fail_at(Some(0));
        assert!(session
            .update(&UpdateRequest::new(table.clone(), criteria.clone(), values))
            .await
            .is_err());
        storage.fail_at(Some(0));
        assert!(session
            .delete(&DeleteRequest::new(table.clone(), criteria))
            .await
            .is_err());
        storage.fail_at(Some(0));
        assert!(session.commit().await.is_err());
        storage.fail_at(Some(0));
        assert!(session.rollback().await.is_err());
    }
    #[test]
    fn default_and_capabilities_are_covered() {
        let storage = TestStorage::default();
        assert_eq!(storage.capabilities().backend, BackendKind::Memory);
    }

}

pub(crate) struct EnabledSubscriber;

pub(crate) fn enable_tracing() {
    static ONCE: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    ONCE.get_or_init(|| {
        let _ = tracing::subscriber::set_global_default(EnabledSubscriber);
        tracing::callsite::rebuild_interest_cache();
    });
}

impl tracing::Subscriber for EnabledSubscriber {
    fn register_callsite(
        &self,
        _metadata: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct IgnoreVisitor;
        impl tracing::field::Visit for IgnoreVisitor {
            fn record_debug(
                &mut self,
                _field: &tracing::field::Field,
                _value: &dyn std::fmt::Debug,
            ) {
            }
        }
        event.record(&mut IgnoreVisitor);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

#[cfg(test)]
mod tracing_tests {
    use super::*;

    #[test]
    fn enabled_subscriber_records_spans_and_events() {
        let subscriber = EnabledSubscriber;
        let id = tracing::span::Id::from_u64(1);
        tracing::Subscriber::record_follows_from(&subscriber, &id, &id);
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("test_span", value = 1);
            let _entered = span.enter();
            span.record("value", 2);
            tracing::warn!(message = "test event", answer = 42);
        });
        enable_tracing();
    }
}
