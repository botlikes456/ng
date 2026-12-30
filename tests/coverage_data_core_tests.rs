use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::NaiveDate;
use ng::backend::memory::MemoryStorage;
use ng::config::{SnowflakeGenerationMode, SnowflakeIdConfig};
use ng::data::data_source_service::DataSourceService;
use ng::data::internal_id::{
    FixedMillisTimeSource, IdGenerator, MillisTimeSource, SequenceIdGenerator, TWEPOCH,
    datetime_from_millis, extract_sequence, extract_timestamp_ms, extract_worker_id, pack_id,
};
use ng::data::key_store_service::KeyStoreService;
use ng::data::pipeline_service::{PipelineService, deserialize_pipeline};
use ng::data::snowflake_prefetch::{PrefetchIdGenerator, allocator_table_spec};
use ng::data::snowflake_worker::WorkerSlotGenerator;
use ng::data::storage_resolver::{RegistryStorageResolver, StaticStorageResolver};
use ng::data::encryption::KeyStoreLookup;
use ng::data::{DataContext, DataError, FixedClock, Principal, StorageResolver};
use ng::model::{
    AlarmActionSeverity, DataSourceId, KeyStore, Page, Pipeline, PipelineAction, PipelineStage,
    PipelineTriggerType, PipelineUnit, Row, TenantId, TopicId, Value,
};
use ng::storage::{
    BackendKind, Condition, CountRequest, Criteria, DeleteRequest, Expr, FindRequest, PageRequest,
    SchemaChange, Storage, StorageConfig, StorageError, StorageFactory, StorageOps,
    StorageRegistry, StorageSession, TableRef, TableSpec, UpdateRequest,
};

#[derive(Default)]
struct FaultyFlags {
    zero_updates: AtomicUsize,
    multi_updates: AtomicUsize,
    zero_deletes: AtomicBool,
    fail_updates: AtomicBool,
    direct_update_errors: AtomicUsize,
    zero_session_updates: AtomicUsize,
    fail_commit: AtomicBool,
    vanish_on_update: AtomicBool,
    session_find_delay_ms: AtomicU64,
    session_find_calls: AtomicUsize,
}

struct FaultyStorage {
    inner: Arc<MemoryStorage>,
    flags: Arc<FaultyFlags>,
}

impl FaultyStorage {
    fn new(inner: Arc<MemoryStorage>) -> Self {
        Self {
            inner,
            flags: Arc::new(FaultyFlags::default()),
        }
    }

    fn with_new_inner() -> Self {
        Self::new(Arc::new(MemoryStorage::new()))
    }

    fn flags(&self) -> &FaultyFlags {
        &self.flags
    }
}

struct FaultySession {
    inner: Box<dyn StorageSession>,
    flags: Arc<FaultyFlags>,
}

#[async_trait]
impl StorageOps for FaultyStorage {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        self.inner.find(request).await
    }

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError> {
        self.inner.find_one(request).await
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        self.inner.page(request).await
    }

    async fn count(&self, request: &CountRequest) -> Result<u64, StorageError> {
        self.inner.count(request).await
    }

    async fn exists(&self, table: &TableRef, criteria: &Criteria) -> Result<bool, StorageError> {
        self.inner.exists(table, criteria).await
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        self.inner.insert(table, row).await
    }

    async fn insert_many(&self, table: &TableRef, rows: &[Row]) -> Result<u64, StorageError> {
        self.inner.insert_many(table, rows).await
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        if self.flags.fail_updates.load(Ordering::SeqCst) {
            self.flags
                .direct_update_errors
                .fetch_add(1, Ordering::SeqCst);
            return Err(StorageError::backend(
                BackendKind::Memory,
                "injected update failure",
                false,
            ));
        }
        let zero = self
            .flags
            .zero_updates
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                if value > 0 { Some(value - 1) } else { None }
            })
            .is_ok();
        if zero {
            return Ok(0);
        }
        let multi = self
            .flags
            .multi_updates
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                if value > 0 { Some(value - 1) } else { None }
            })
            .is_ok();
        if multi {
            return Ok(2);
        }
        if self.flags.vanish_on_update.load(Ordering::SeqCst) {
            let _ = self
                .inner
                .delete(&DeleteRequest::new(
                    request.table.clone(),
                    request.criteria.clone(),
                ))
                .await;
            return Ok(1);
        }
        self.inner.update(request).await
    }

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError> {
        if self.flags.zero_deletes.load(Ordering::SeqCst) {
            return Ok(0);
        }
        self.inner.delete(request).await
    }
}

#[async_trait]
impl Storage for FaultyStorage {
    fn capabilities(&self) -> ng::storage::StorageCapabilities {
        self.inner.capabilities()
    }

    async fn begin(&self) -> Result<Box<dyn StorageSession>, StorageError> {
        Ok(Box::new(FaultySession {
            inner: self.inner.begin().await?,
            flags: self.flags.clone(),
        }))
    }

    async fn apply_schema(&self, change: &SchemaChange) -> Result<(), StorageError> {
        self.inner.apply_schema(change).await
    }

    async fn describe_table(&self, table: &TableRef) -> Result<Option<TableSpec>, StorageError> {
        self.inner.describe_table(table).await
    }

    async fn truncate(&self, table: &TableRef) -> Result<(), StorageError> {
        self.inner.truncate(table).await
    }

    async fn health_check(&self) -> Result<(), StorageError> {
        self.inner.health_check().await
    }
}

#[async_trait]
impl StorageOps for FaultySession {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        self.inner.find(request).await
    }

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError> {
        let delay = self.flags.session_find_delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            self.flags.session_find_calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        self.inner.find_one(request).await
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        self.inner.page(request).await
    }

    async fn count(&self, request: &CountRequest) -> Result<u64, StorageError> {
        self.inner.count(request).await
    }

    async fn exists(&self, table: &TableRef, criteria: &Criteria) -> Result<bool, StorageError> {
        self.inner.exists(table, criteria).await
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        self.inner.insert(table, row).await
    }

    async fn insert_many(&self, table: &TableRef, rows: &[Row]) -> Result<u64, StorageError> {
        self.inner.insert_many(table, rows).await
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        let zero = self
            .flags
            .zero_session_updates
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                if value > 0 { Some(value - 1) } else { None }
            })
            .is_ok();
        if zero {
            return Ok(0);
        }
        self.inner.update(request).await
    }

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError> {
        self.inner.delete(request).await
    }
}

#[async_trait]
impl StorageSession for FaultySession {
    async fn commit(&mut self) -> Result<(), StorageError> {
        if self.flags.fail_commit.load(Ordering::SeqCst) {
            return Err(StorageError::backend(
                BackendKind::Memory,
                "injected commit failure",
                false,
            ));
        }
        self.inner.commit().await
    }

    async fn rollback(&mut self) -> Result<(), StorageError> {
        self.inner.rollback().await
    }
}

struct RecordingFactory {
    backend: BackendKind,
    creates: AtomicUsize,
    configs: Mutex<Vec<StorageConfig>>,
}

impl RecordingFactory {
    fn new(backend: BackendKind) -> Self {
        Self {
            backend,
            creates: AtomicUsize::new(0),
            configs: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl StorageFactory for RecordingFactory {
    fn backend(&self) -> BackendKind {
        self.backend.clone()
    }

    async fn create(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>, StorageError> {
        self.creates.fetch_add(1, Ordering::SeqCst);
        self.configs.lock().unwrap().push(config.clone());
        Ok(Arc::new(MemoryStorage::new()))
    }
}

fn timestamp() -> chrono::NaiveDateTime {
    NaiveDate::from_ymd_opt(2026, 2, 15)
        .unwrap()
        .and_hms_opt(10, 20, 30)
        .unwrap()
}

fn pipeline_context() -> DataContext {
    DataContext::new(Principal::new("tenant-1").with_user("u-1", "User"))
        .with_ids(Arc::new(SequenceIdGenerator::new(100)))
        .with_clock(Arc::new(FixedClock::new(timestamp())))
}

fn new_pipeline(topic: &str, name: &str) -> Pipeline {
    Pipeline {
        topic_id: TopicId::new(topic),
        name: name.to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "stage".to_string(),
            units: vec![PipelineUnit {
                name: "unit".to_string(),
                actions: vec![PipelineAction::Alarm {
                    action_id: Default::default(),
                    conditional: false,
                    on: None,
                    severity: AlarmActionSeverity::Medium,
                    message: Some("msg".to_string()),
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    }
}

fn data_source_row(id: &str, data_source_type: Option<&str>) -> Row {
    let mut row = Row::new();
    row.insert("data_source_id".to_string(), Value::String(id.to_string()));
    row.insert(
        "data_source_code".to_string(),
        Value::String("code".to_string()),
    );
    row.insert(
        "data_source_type".to_string(),
        data_source_type
            .map(|value| Value::String(value.to_string()))
            .unwrap_or(Value::Null),
    );
    row.insert("host".to_string(), Value::String("127.0.0.1".to_string()));
    row.insert("port".to_string(), Value::String("5432".to_string()));
    row.insert("username".to_string(), Value::String("user".to_string()));
    row.insert("password".to_string(), Value::String("pass".to_string()));
    row.insert("name".to_string(), Value::String("db".to_string()));
    row.insert("url".to_string(), Value::Null);
    row.insert(
        "params".to_string(),
        Value::Array(vec![Value::Object(
            [
                ("name".to_string(), Value::String("schema".to_string())),
                ("value".to_string(), Value::String("app".to_string())),
            ]
            .into_iter()
            .collect(),
        )]),
    );
    row.insert("tenant_id".to_string(), Value::String("tenant-1".to_string()));
    row.insert("created_at".to_string(), Value::Null);
    row.insert("created_by".to_string(), Value::Null);
    row.insert("last_modified_at".to_string(), Value::Null);
    row.insert("last_modified_by".to_string(), Value::Null);
    row.insert("version".to_string(), Value::Int(1));
    row
}

#[tokio::test]
async fn metadata_services_missing_rows_and_key_store_lookup_trait() {
    let storage = Arc::new(MemoryStorage::new());
    let data_sources = DataSourceService::new(storage.clone());
    assert!(
        data_sources
            .find_by_id(&DataSourceId::new("missing"))
            .await
            .unwrap()
            .is_none()
    );

    let key_stores = Arc::new(KeyStoreService::new(storage.clone()));
    let lookup: Arc<dyn KeyStoreLookup> = key_stores.clone();
    assert!(
        lookup
            .find_by_type("MD5", &TenantId::new("tenant-1"))
            .await
            .unwrap()
            .is_none()
    );

    let mut row = Row::new();
    row.insert("tenant_id".to_string(), Value::String("tenant-1".to_string()));
    row.insert("key_type".to_string(), Value::String("MD5".to_string()));
    row.insert("params".to_string(), Value::Null);
    storage
        .insert(&TableRef::new("key_stores"), &row)
        .await
        .unwrap();
    let found = lookup
        .find_by_type("MD5", &TenantId::new("tenant-1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.key_type, "MD5");
    assert_eq!(found.params, None);
    assert!(
        lookups_via_service(&key_stores, "MD5", "tenant-2")
            .await
            .is_none()
    );
}

async fn lookups_via_service(
    service: &KeyStoreService,
    key_type: &str,
    tenant_id: &str,
) -> Option<KeyStore> {
    service
        .find_by_type(key_type, &TenantId::new(tenant_id))
        .await
        .unwrap()
}

#[tokio::test]
async fn registry_resolver_invalidate_missing_and_configuration_errors() {
    let metadata = Arc::new(MemoryStorage::new());
    metadata
        .insert(
            &TableRef::new("data_sources"),
            &data_source_row("ds-1", Some("postgresql")),
        )
        .await
        .unwrap();
    metadata
        .insert(
            &TableRef::new("data_sources"),
            &data_source_row("ds-dynamodb", Some("dynamodb")),
        )
        .await
        .unwrap();
    metadata
        .insert(
            &TableRef::new("data_sources"),
            &data_source_row("ds-untyped", None),
        )
        .await
        .unwrap();

    let registry = Arc::new(StorageRegistry::new());
    let factory = Arc::new(RecordingFactory::new(BackendKind::PostgreSql));
    registry.register(factory.clone());
    let resolver = RegistryStorageResolver::new(metadata.clone(), registry);

    let missing = resolver.resolve(&DataSourceId::new("missing")).await.err().unwrap();
    assert!(matches!(missing, DataError::NotFound { .. }));

    let first = resolver.resolve(&DataSourceId::new("ds-1")).await.unwrap();
    assert_eq!(first.namespace.as_deref(), Some("app"));
    assert_eq!(factory.creates.load(Ordering::SeqCst), 1);
    let config = factory.configs.lock().unwrap()[0].clone();
    assert_eq!(config.backend, BackendKind::PostgreSql);
    assert_eq!(config.database.as_deref(), Some("db"));
    assert_eq!(config.namespace.as_deref(), Some("app"));

    let cached = resolver.resolve(&DataSourceId::new("ds-1")).await.unwrap();
    assert!(Arc::ptr_eq(&first.storage, &cached.storage));
    assert_eq!(factory.creates.load(Ordering::SeqCst), 1);

    resolver.invalidate(&DataSourceId::new("ds-1"));
    let refreshed = resolver.resolve(&DataSourceId::new("ds-1")).await.unwrap();
    assert_eq!(factory.creates.load(Ordering::SeqCst), 2);
    assert!(!Arc::ptr_eq(&first.storage, &refreshed.storage));

    let unsupported = resolver
        .resolve(&DataSourceId::new("ds-dynamodb"))
        .await
        .err()
        .unwrap();
    assert!(unsupported.to_string().contains("data source type[dynamodb]"));
    let untyped = resolver
        .resolve(&DataSourceId::new("ds-untyped"))
        .await
        .err()
        .unwrap();
    assert!(untyped.to_string().contains("data source type[unknown]"));
}

#[tokio::test]
async fn static_resolver_inserts_resolves_and_reports_missing() {
    let resolver = StaticStorageResolver::default();
    let missing = resolver.resolve(&DataSourceId::new("missing")).await.err().unwrap();
    assert!(matches!(missing, DataError::NotFound { .. }));

    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    resolver.insert("ds-1", storage.clone(), Some("public".to_string()));
    let resolved = resolver.resolve(&DataSourceId::new("ds-1")).await.unwrap();
    assert!(Arc::ptr_eq(&storage, &resolved.storage));
    assert_eq!(resolved.namespace.as_deref(), Some("public"));
}

#[tokio::test]
async fn pipeline_service_optimistic_lock_and_too_many_entity_paths() {
    let faulty = Arc::new(FaultyStorage::with_new_inner());
    let storage: Arc<dyn Storage> = faulty.clone();
    let service = PipelineService::new(storage);
    let context = pipeline_context();

    let mut pipeline = new_pipeline("topic-a", "pipeline-a");
    let created = service.create(&mut pipeline, &context).await.unwrap();

    // Update returns zero rows: optimistic lock failure resets the version.
    faulty.flags().zero_updates.store(1, Ordering::SeqCst);
    let mut attempt = created.clone();
    let error = service.update(&mut attempt, &context).await.unwrap_err();
    assert!(matches!(error, DataError::OptimisticLock { .. }));
    assert_eq!(attempt.version, created.version);

    // Update returns more than one row: TooManyEntities.
    faulty.flags().multi_updates.store(1, Ordering::SeqCst);
    let mut attempt = created.clone();
    let error = service.update(&mut attempt, &context).await.unwrap_err();
    assert!(matches!(
        error,
        DataError::TooManyEntities { found: 2, .. }
    ));

    // Rename returns zero and then multiple rows.
    faulty.flags().zero_updates.store(1, Ordering::SeqCst);
    let error = service
        .update_name(&created.pipeline_id, "renamed", &context)
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::NotFound { .. }));
    faulty.flags().multi_updates.store(1, Ordering::SeqCst);
    let error = service
        .update_name(&created.pipeline_id, "renamed", &context)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        DataError::TooManyEntities { found: 2, .. }
    ));

    // Enablement update returns zero and then multiple rows.
    faulty.flags().zero_updates.store(1, Ordering::SeqCst);
    let error = service
        .update_enablement(&created.pipeline_id, false, &context)
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::NotFound { .. }));
    faulty.flags().multi_updates.store(1, Ordering::SeqCst);
    let error = service
        .update_enablement(&created.pipeline_id, false, &context)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        DataError::TooManyEntities { found: 2, .. }
    ));

    // Successful update whose follow-up lookup returns none surfaces NotFound.
    faulty.flags().vanish_on_update.store(true, Ordering::SeqCst);
    let error = service
        .update_name(&created.pipeline_id, "missing-after", &context)
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::NotFound { .. }));
    faulty.flags().vanish_on_update.store(false, Ordering::SeqCst);

    let mut pipeline = new_pipeline("topic-vanish", "pipeline-vanish");
    let created_second = service.create(&mut pipeline, &context).await.unwrap();
    faulty.flags().vanish_on_update.store(true, Ordering::SeqCst);
    let error = service
        .update_enablement(&created_second.pipeline_id, false, &context)
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::NotFound { .. }));
    faulty.flags().vanish_on_update.store(false, Ordering::SeqCst);

    // Delete returns zero rows: behaves as already gone.
    let mut delete_candidate = new_pipeline("topic-delete", "pipeline-delete");
    let created_delete = service.create(&mut delete_candidate, &context).await.unwrap();
    faulty.flags().zero_deletes.store(true, Ordering::SeqCst);
    let deleted = service
        .delete(&created_delete.pipeline_id, &context)
        .await
        .unwrap();
    assert!(deleted.is_none());
    assert!(
        service
            .find_by_id(&created_delete.pipeline_id)
            .await
            .unwrap()
            .is_some()
    );
    faulty.flags().zero_deletes.store(false, Ordering::SeqCst);
    let deleted = service
        .delete(&created_delete.pipeline_id, &context)
        .await
        .unwrap();
    assert!(deleted.is_some());
}

#[tokio::test]
async fn pipeline_service_topic_change_and_by_topic_cache_semantics() {
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let service = PipelineService::new(storage);
    let context = pipeline_context();

    let mut pipeline = new_pipeline("topic-a", "pipeline-a");
    let created = service.create(&mut pipeline, &context).await.unwrap();

    // Populate the by-topic cache and verify a cached hit.
    let by_topic = service
        .find_by_topic_id(&created.topic_id, context.tenant_id())
        .await
        .unwrap();
    assert_eq!(by_topic.len(), 1);
    assert_eq!(
        service
            .cache()
            .by_topic()
            .get(&created.topic_id)
            .unwrap()
            .len(),
        1
    );
    let cached = service
        .find_by_topic_id(&created.topic_id, context.tenant_id())
        .await
        .unwrap();
    assert_eq!(cached.len(), 1);

    // A different tenant invalidates the cached entry through a tenant-filtered query.
    let other_tenant = TenantId::new("tenant-2");
    let other_rows = service
        .find_by_topic_id(&created.topic_id, &other_tenant)
        .await
        .unwrap();
    assert!(other_rows.is_empty());
    assert!(
        service
            .cache()
            .by_topic()
            .get(&created.topic_id)
            .unwrap()
            .is_empty()
    );
    // Empty cached result is served directly.
    assert!(
        service
            .find_by_topic_id(&created.topic_id, &other_tenant)
            .await
            .unwrap()
            .is_empty()
    );
    service.cache().by_topic().remove(&created.topic_id);

    // Updating the topic invalidates the old by-topic entry.
    service
        .cache()
        .by_topic()
        .put(created.topic_id.clone(), vec![created.clone()]);
    let mut updated = created.clone();
    updated.topic_id = TopicId::new("topic-b");
    let saved = service.update(&mut updated, &context).await.unwrap();
    assert_eq!(saved.topic_id.as_str(), "topic-b");
    assert!(service.cache().by_topic().get(&created.topic_id).is_none());

    // Explicit ids on a new pipeline are preserved.
    let fixed_stage_id = ng::model::PipelineStageId::new("stage-fixed");
    let fixed_unit_id = ng::model::PipelineUnitId::new("unit-fixed");
    let fixed_action_id = ng::model::PipelineActionId::new("action-fixed");
    let mut fixed = Pipeline {
        pipeline_id: ng::model::PipelineId::new("pipeline-fixed"),
        topic_id: TopicId::new("topic-fixed"),
        name: "fixed".to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            stage_id: fixed_stage_id.clone(),
            name: "s".to_string(),
            units: vec![PipelineUnit {
                unit_id: fixed_unit_id.clone(),
                name: "u".to_string(),
                actions: vec![PipelineAction::Alarm {
                    action_id: fixed_action_id.clone(),
                    conditional: false,
                    on: None,
                    severity: AlarmActionSeverity::Low,
                    message: None,
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    };
    let created_fixed = service.create(&mut fixed, &context).await.unwrap();
    assert_eq!(created_fixed.pipeline_id.as_str(), "pipeline-fixed");
    assert_eq!(created_fixed.stages[0].stage_id, fixed_stage_id);
    assert_eq!(created_fixed.stages[0].units[0].unit_id, fixed_unit_id);
    assert_eq!(
        created_fixed.stages[0].units[0].actions[0].action_id(),
        &fixed_action_id
    );
}

#[tokio::test]
async fn pipeline_service_deserialize_errors_from_storage_rows() {
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let service = PipelineService::new(storage.clone());
    assert!(Arc::ptr_eq(service.storage(), &storage));

    // Stored rows with malformed JSON columns surface InvalidData errors.
    let mut bad_stages = Row::new();
    bad_stages.insert(
        "pipeline_id".to_string(),
        Value::String("p-bad-stages".to_string()),
    );
    bad_stages.insert("topic_id".to_string(), Value::String("t".to_string()));
    bad_stages.insert("name".to_string(), Value::String("bad".to_string()));
    bad_stages.insert("stages".to_string(), Value::String("not-json".to_string()));
    storage
        .insert(&TableRef::new("pipelines"), &bad_stages)
        .await
        .unwrap();
    let error = service
        .find_by_id(&"p-bad-stages".into())
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::InvalidData { .. }));

    let request = FindRequest::new(TableRef::new("pipelines")).criteria(Criteria::single(
        Condition::Expr(Expr::column_equals(
            "pipeline_id",
            Value::String("p-bad-stages".to_string()),
        )),
    ));
    let row = storage.find_one(&request).await.unwrap().unwrap();
    assert!(matches!(
        deserialize_pipeline(&row),
        Err(DataError::InvalidData { .. })
    ));
}

// ---------- Snowflake worker tests ----------

struct AtomicSource(Arc<AtomicI64>);

impl MillisTimeSource for AtomicSource {
    fn now_millis(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

struct SteppingSource {
    now: Arc<AtomicI64>,
    calls: AtomicUsize,
    advance_at_call: usize,
}

impl MillisTimeSource for SteppingSource {
    fn now_millis(&self) -> i64 {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call >= self.advance_at_call {
            self.now.fetch_add(1, Ordering::SeqCst);
        }
        self.now.load(Ordering::SeqCst)
    }
}

fn worker_config() -> SnowflakeIdConfig {
    let mut config = SnowflakeIdConfig {
        generation_mode: SnowflakeGenerationMode::WorkerSlot,
        ..Default::default()
    };
    config.worker_slot.background_heartbeat_enabled = false;
    config.worker_slot.claim_retry_limit = 0;
    config
}

fn prefetch_config(block_size: i64) -> SnowflakeIdConfig {
    let mut config = SnowflakeIdConfig {
        generation_mode: SnowflakeGenerationMode::Prefetch,
        ..Default::default()
    };
    config.prefetch.block_size = block_size;
    config.prefetch.claim_retry_limit = 0;
    config
}

fn worker_row(worker_id: i64, enabled: i64, last_beat_ms: i64, owner: Option<&str>) -> Row {
    let mut row = Row::new();
    row.insert("worker_id".to_string(), Value::Int(worker_id));
    row.insert("enabled".to_string(), Value::Int(enabled));
    row.insert(
        "last_beat_at".to_string(),
        Value::DateTime(datetime_from_millis(last_beat_ms)),
    );
    row.insert(
        "owner_token".to_string(),
        owner
            .map(|value| Value::String(value.to_string()))
            .unwrap_or(Value::Null),
    );
    row
}

async fn seeded_worker_storage(workers: i64) -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    let rows = (0..workers)
        .map(|worker_id| worker_row(worker_id, 0, 0, None))
        .collect::<Vec<_>>();
    storage
        .insert_many(&TableRef::new("snowflake_workers"), &rows)
        .await
        .unwrap();
    storage
}

async fn read_worker_row(storage: &Arc<MemoryStorage>, worker_id: i64) -> Row {
    storage
        .find_one(
            &FindRequest::new(TableRef::new("snowflake_workers")).criteria(Criteria::single(
                Condition::Expr(Expr::column_equals(
                    "worker_id",
                    Value::Int(worker_id),
                )),
            )),
        )
        .await
        .unwrap()
        .unwrap()
}

async fn seeded_allocator_storage(
    last_allocated_id: i64,
) -> Result<Arc<MemoryStorage>, StorageError> {
    let storage = Arc::new(MemoryStorage::new());
    storage
        .apply_schema(&SchemaChange::create_table(allocator_table_spec()))
        .await?;
    let mut row = Row::new();
    row.insert("allocator_id".to_string(), Value::Int(1));
    row.insert(
        "last_allocated_id".to_string(),
        Value::Int(last_allocated_id),
    );
    storage
        .insert(&TableRef::new("snowflake_id_allocator"), &row)
        .await?;
    Ok(storage)
}

#[tokio::test]
async fn worker_generator_new_validation_and_shutdown_before_start() {
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let mut invalid = worker_config();
    invalid.worker_slot.worker_table = "  ".to_string();
    assert!(WorkerSlotGenerator::new(storage.clone(), invalid).is_err());

    let generator = WorkerSlotGenerator::new(storage.clone(), worker_config()).unwrap();
    assert_eq!(generator.current_worker_id().await, None);
    generator.shutdown().await.unwrap();
    assert_eq!(generator.current_worker_id().await, None);
}

#[tokio::test]
async fn worker_claim_error_paths_missing_worker_id_and_session_failures() {
    // Row matching the claim criteria but missing worker_id.
    let storage = Arc::new(MemoryStorage::new());
    let mut row = Row::new();
    row.insert("enabled".to_string(), Value::Int(0));
    storage
        .insert(&TableRef::new("snowflake_workers"), &row)
        .await
        .unwrap();
    let now = Arc::new(AtomicI64::new(TWEPOCH + 10));
    let generator =
        WorkerSlotGenerator::with_source(storage, worker_config(), Box::new(AtomicSource(now.clone())))
            .unwrap();
    let error = generator.start().await.unwrap_err();
    assert!(error.to_string().contains("worker row has no worker_id"));

    // Session update returning zero rows fails the claim.
    let inner = seeded_worker_storage(2).await;
    let faulty = Arc::new(FaultyStorage::new(inner));
    let storage: Arc<dyn Storage> = faulty.clone();
    let generator =
        WorkerSlotGenerator::with_source(storage, worker_config(), Box::new(AtomicSource(now.clone())))
            .unwrap();
    faulty.flags().zero_session_updates.store(1, Ordering::SeqCst);
    let error = generator.start().await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("failed to claim snowflake worker slot[0]")
    );

    // Commit failure during claim fails start.
    faulty.flags().fail_commit.store(true, Ordering::SeqCst);
    let error = generator.start().await.unwrap_err();
    assert!(error.to_string().contains("injected commit failure"));
    faulty.flags().fail_commit.store(false, Ordering::SeqCst);
    generator.start().await.unwrap();
}

#[tokio::test]
async fn worker_renewal_error_reclaims_and_shutdown_reports_release_error() {
    let inner = seeded_worker_storage(2).await;
    let faulty = Arc::new(FaultyStorage::new(inner.clone()));
    let storage: Arc<dyn Storage> = faulty.clone();
    let now_ms = TWEPOCH + 10_000;
    let now = Arc::new(AtomicI64::new(now_ms));
    let mut config = worker_config();
    config.worker_slot.heartbeat_interval_ms = 20;
    config.worker_slot.heartbeat_tolerance_ms = 10;
    config.worker_slot.renew_threshold_ms = 10;
    let generator =
        WorkerSlotGenerator::with_source(storage, config, Box::new(AtomicSource(now.clone())))
            .unwrap();
    generator.start().await.unwrap();
    assert_eq!(generator.current_worker_id().await, Some(0));
    let _ = generator.next_id().await.unwrap();

    now.store(now_ms + 20, Ordering::SeqCst);
    faulty.flags().fail_updates.store(true, Ordering::SeqCst);
    let id = generator.next_id().await.unwrap();
    assert_eq!(extract_worker_id(id), 1);
    assert_eq!(generator.current_worker_id().await, Some(1));

    let error = generator.shutdown().await.unwrap_err();
    assert!(error.to_string().contains("injected update failure"));
    assert_eq!(generator.current_worker_id().await, None);
    faulty.flags().fail_updates.store(false, Ordering::SeqCst);
}

#[tokio::test]
async fn worker_release_file_lifecycle_and_error_branches() {
    let unique = format!("ng_release_{}_{}", std::process::id(), timestamp().and_utc().timestamp());
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir_all(&dir).unwrap();
    let release_file = dir.join("release.txt");

    // Success path: file is written on claim and removed on shutdown.
    let inner = seeded_worker_storage(1).await;
    let now = Arc::new(AtomicI64::new(TWEPOCH + 100));
    let mut config = worker_config();
    config.worker_slot.shutdown_release_file = Some(release_file.to_string_lossy().to_string());
    let generator = WorkerSlotGenerator::with_source(
        Arc::new(FaultyStorage::new(inner.clone())) as Arc<dyn Storage>,
        config.clone(),
        Box::new(AtomicSource(now.clone())),
    )
    .unwrap();
    generator.start().await.unwrap();
    let content = std::fs::read_to_string(&release_file).unwrap();
    assert!(content.starts_with("worker_id=0\nowner_token="));
    generator.shutdown().await.unwrap();
    assert!(!release_file.exists());

    // Missing file during shutdown is ignored.
    let inner = seeded_worker_storage(1).await;
    let generator = WorkerSlotGenerator::with_source(
        Arc::new(FaultyStorage::new(inner)) as Arc<dyn Storage>,
        config.clone(),
        Box::new(AtomicSource(now.clone())),
    )
    .unwrap();
    generator.start().await.unwrap();
    assert!(release_file.exists());
    std::fs::remove_file(&release_file).unwrap();
    generator.shutdown().await.unwrap();
    assert!(!release_file.exists());

    // Write failure path: parent directory does not exist.
    let missing_parent = dir.join("missing").join("release.txt");
    let mut missing_config = config.clone();
    missing_config.worker_slot.shutdown_release_file =
        Some(missing_parent.to_string_lossy().to_string());
    let inner = seeded_worker_storage(1).await;
    let generator = WorkerSlotGenerator::with_source(
        Arc::new(FaultyStorage::new(inner)) as Arc<dyn Storage>,
        missing_config,
        Box::new(AtomicSource(now.clone())),
    )
    .unwrap();
    generator.start().await.unwrap();
    generator.shutdown().await.unwrap();

    // Remove failure path: target path is a directory.
    let dir_target = dir.join("directory_target");
    std::fs::create_dir_all(&dir_target).unwrap();
    let mut dir_config = config;
    dir_config.worker_slot.shutdown_release_file =
        Some(dir_target.to_string_lossy().to_string());
    let inner = seeded_worker_storage(1).await;
    let generator = WorkerSlotGenerator::with_source(
        Arc::new(FaultyStorage::new(inner)) as Arc<dyn Storage>,
        dir_config,
        Box::new(AtomicSource(now)),
    )
    .unwrap();
    generator.start().await.unwrap();
    generator.shutdown().await.unwrap();
    assert!(dir_target.is_dir());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn worker_background_heartbeat_slot_loss_and_task_lifetime() {
    let inner = seeded_worker_storage(1).await;
    let now = Arc::new(AtomicI64::new(TWEPOCH + 5_000));
    let mut config = worker_config();
    config.worker_slot.background_heartbeat_enabled = true;
    config.worker_slot.heartbeat_interval_ms = 5;
    config.worker_slot.heartbeat_tolerance_ms = 5;
    config.worker_slot.renew_threshold_ms = 5;
    let generator = WorkerSlotGenerator::with_source(
        inner.clone(),
        config.clone(),
        Box::new(AtomicSource(now.clone())),
    )
    .unwrap();
    // Start twice covers the existing-heartbeat return path.
    generator.start().await.unwrap();
    generator.start().await.unwrap();
    assert_eq!(generator.current_worker_id().await, Some(0));

    // Revoking the row makes background renewal report a lost slot.
    let mut values = Row::new();
    values.insert("enabled".to_string(), Value::Int(0));
    inner
        .update(&UpdateRequest::new(
            TableRef::new("snowflake_workers"),
            Criteria::single(Condition::Expr(Expr::column_equals(
                "worker_id",
                Value::Int(0),
            ))),
            values,
        ))
        .await
        .unwrap();

    let mut reset = false;
    for _ in 0..200 {
        if generator.current_worker_id().await.is_none() {
            reset = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(reset, "background heartbeat should reset lost worker state");
    // Let the running heartbeat observe the reset state (no worker held).
    tokio::time::sleep(Duration::from_millis(25)).await;
    let reclaimed = generator.next_id().await.unwrap();
    assert_eq!(extract_worker_id(reclaimed), 0);
    generator.shutdown().await.unwrap();

    // Dropping the generator lets the background task exit via weak upgrade failure.
    let inner = seeded_worker_storage(1).await;
    let mut config = worker_config();
    config.worker_slot.background_heartbeat_enabled = true;
    config.worker_slot.heartbeat_interval_ms = 1;
    config.worker_slot.renew_threshold_ms = 1;
    let generator = WorkerSlotGenerator::with_source(
        inner,
        config,
        Box::new(AtomicSource(Arc::new(AtomicI64::new(TWEPOCH + 6_000)))),
    )
    .unwrap();
    generator.start().await.unwrap();
    drop(generator);
    tokio::time::sleep(Duration::from_millis(50)).await;
}

#[tokio::test]
async fn worker_background_heartbeat_logs_renewal_errors() {
    let inner = seeded_worker_storage(1).await;
    let faulty = Arc::new(FaultyStorage::new(inner));
    let now = Arc::new(AtomicI64::new(TWEPOCH + 7_000));
    let mut config = worker_config();
    config.worker_slot.background_heartbeat_enabled = true;
    config.worker_slot.heartbeat_interval_ms = 5;
    config.worker_slot.heartbeat_tolerance_ms = 5;
    config.worker_slot.renew_threshold_ms = 5;
    let generator = WorkerSlotGenerator::with_source(
        faulty.clone(),
        config,
        Box::new(AtomicSource(now)),
    )
    .unwrap();
    generator.start().await.unwrap();
    faulty.flags().fail_updates.store(true, Ordering::SeqCst);

    let mut saw_error = false;
    for _ in 0..200 {
        if faulty.flags().direct_update_errors.load(Ordering::SeqCst) > 0 {
            saw_error = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(saw_error, "background heartbeat should attempt renewal");
    // The Err branch keeps the worker state intact.
    assert_eq!(generator.current_worker_id().await, Some(0));
    faulty.flags().fail_updates.store(false, Ordering::SeqCst);
    generator.shutdown().await.unwrap();
}

#[tokio::test]
async fn worker_generate_id_wraps_sequence_and_rejects_pre_epoch_timestamps() {
    let inner = seeded_worker_storage(1).await;
    let now = Arc::new(AtomicI64::new(TWEPOCH + 2_000));
    let source = SteppingSource {
        now: now.clone(),
        calls: AtomicUsize::new(0),
        advance_at_call: 2053,
    };
    let generator =
        WorkerSlotGenerator::with_source(inner, worker_config(), Box::new(source)).unwrap();
    generator.start().await.unwrap();
    let mut last_id = 0;
    for expected in 0..1024i64 {
        last_id = generator.next_id().await.unwrap();
        assert_eq!(extract_timestamp_ms(last_id), TWEPOCH + 2_000);
        assert_eq!(extract_sequence(last_id), expected);
    }
    assert_eq!(extract_sequence(last_id), 1023);
    let wrapped = generator.next_id().await.unwrap();
    assert_eq!(extract_timestamp_ms(wrapped), TWEPOCH + 2_001);
    assert_eq!(extract_sequence(wrapped), 0);
    generator.shutdown().await.unwrap();

    // Timestamps before the epoch fail pack_id during generation.
    let inner = seeded_worker_storage(1).await;
    let before_epoch = Arc::new(AtomicI64::new(0));
    let generator = WorkerSlotGenerator::with_source(
        inner,
        worker_config(),
        Box::new(AtomicSource(before_epoch)),
    )
    .unwrap();
    generator.start().await.unwrap();
    let error = generator.next_id().await.unwrap_err();
    assert!(error.to_string().contains("outside the supported range"));
}

#[tokio::test]
async fn worker_table_schema_is_applied_to_storage_queries() {
    let storage = Arc::new(MemoryStorage::new());
    let table = TableRef::new("custom_workers").with_namespace(Some("public".to_string()));
    storage
        .insert(&table, &worker_row(0, 0, 0, None))
        .await
        .unwrap();
    let now = Arc::new(AtomicI64::new(TWEPOCH + 500));
    let mut config = worker_config();
    config.worker_slot.worker_table = "custom_workers".to_string();
    config.worker_slot.worker_table_schema = Some("public".to_string());
    let generator = WorkerSlotGenerator::with_source(
        storage.clone(),
        config,
        Box::new(AtomicSource(now.clone())),
    )
    .unwrap();
    generator.start().await.unwrap();
    assert_eq!(generator.current_worker_id().await, Some(0));
    let row = storage
        .find_one(
            &FindRequest::new(table).criteria(Criteria::single(Condition::Expr(
                Expr::column_equals("worker_id", Value::Int(0)),
            ))),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.get("enabled").and_then(Value::as_i64), Some(1));

    // Blank schema behaves like no namespace.
    let storage = seeded_worker_storage(1).await;
    let mut config = worker_config();
    config.worker_slot.worker_table_schema = Some("   ".to_string());
    let generator = WorkerSlotGenerator::with_source(
        storage,
        config,
        Box::new(AtomicSource(now)),
    )
    .unwrap();
    generator.start().await.unwrap();
    assert_eq!(generator.current_worker_id().await, Some(0));
}

#[tokio::test]
async fn worker_heartbeat_once_error_branch_and_ok_branch() {
    let inner = seeded_worker_storage(1).await;
    let faulty = Arc::new(FaultyStorage::new(inner));
    let now = Arc::new(AtomicI64::new(TWEPOCH + 8_000));
    let mut config = worker_config();
    config.worker_slot.background_heartbeat_enabled = false;
    let generator = WorkerSlotGenerator::with_source(
        faulty.clone(),
        config,
        Box::new(AtomicSource(now.clone())),
    )
    .unwrap();
    generator.start().await.unwrap();
    // Renewal error on next_id triggers reclaim path through ensure_ready as well.
    faulty.flags().fail_updates.store(true, Ordering::SeqCst);
    now.store(TWEPOCH + 8_000 + 120_000, Ordering::SeqCst);
    let id = generator.next_id().await.unwrap();
    assert_eq!(extract_worker_id(id), 0);
    faulty.flags().fail_updates.store(false, Ordering::SeqCst);
    generator.shutdown().await.unwrap();
}

#[tokio::test]
async fn worker_claims_fixed_clock_state() {
    let inner = seeded_worker_storage(1).await;
    let fixed = FixedMillisTimeSource::new(TWEPOCH + 42);
    let generator =
        WorkerSlotGenerator::with_source(inner.clone(), worker_config(), Box::new(fixed)).unwrap();
    generator.start().await.unwrap();
    let id = generator.next_id().await.unwrap();
    assert_eq!(id, pack_id(TWEPOCH + 42, 0, 0).unwrap());
    let row = read_worker_row(&inner, 0).await;
    assert_eq!(row.get("enabled").and_then(Value::as_i64), Some(1));
}

#[tokio::test]
async fn worker_generate_id_uses_last_timestamp_when_clock_moves_back() {
    let inner = seeded_worker_storage(1).await;
    let now = Arc::new(AtomicI64::new(TWEPOCH + 100));
    let generator = WorkerSlotGenerator::with_source(
        inner,
        worker_config(),
        Box::new(AtomicSource(now.clone())),
    )
    .unwrap();
    generator.start().await.unwrap();
    let first = generator.next_id().await.unwrap();
    assert_eq!(extract_timestamp_ms(first), TWEPOCH + 100);
    assert_eq!(extract_sequence(first), 0);

    now.store(TWEPOCH + 50, Ordering::SeqCst);
    let second = generator.next_id().await.unwrap();
    assert_eq!(extract_timestamp_ms(second), TWEPOCH + 100);
    assert_eq!(extract_sequence(second), 1);
    generator.shutdown().await.unwrap();
}

// ---------- Snowflake prefetch tests ----------

#[tokio::test]
async fn prefetch_new_constructor_validates_and_starts_twice() {
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let mut invalid = prefetch_config(4);
    invalid.prefetch.block_size = 0;
    assert!(PrefetchIdGenerator::new(storage.clone(), invalid).is_err());

    let allocator = seeded_allocator_storage(0).await.unwrap();
    let generator = PrefetchIdGenerator::new(allocator, prefetch_config(4)).unwrap();
    generator.start().await.unwrap();
    generator.start().await.unwrap();
    let first = generator.next_id().await.unwrap();
    let second = generator.next_id().await.unwrap();
    assert!(first > 0);
    assert_eq!(second, first + 1);
}

#[tokio::test]
async fn prefetch_error_paths_timeout_epoch_row_and_update_failures() {
    // Timeout while waiting for the allocator row lock.
    let inner = seeded_allocator_storage(0).await.unwrap();
    let faulty = Arc::new(FaultyStorage::new(inner));
    faulty.flags().session_find_delay_ms.store(50, Ordering::SeqCst);
    let mut config = prefetch_config(4);
    config.prefetch.lock_timeout_ms = 1;
    let now = Arc::new(AtomicI64::new(TWEPOCH + 1_000));
    let generator = PrefetchIdGenerator::with_source(
        faulty.clone(),
        config,
        Box::new(AtomicSource(now.clone())),
    )
    .unwrap();
    let error = generator.start().await.unwrap_err();
    assert!(error.to_string().contains("timed out waiting for snowflake allocator row lock"));
    assert!(faulty.flags().session_find_calls.load(Ordering::SeqCst) > 0);
    faulty.flags().session_find_delay_ms.store(0, Ordering::SeqCst);

    // Timestamp before epoch.
    let inner = seeded_allocator_storage(0).await.unwrap();
    let before_epoch = Arc::new(AtomicI64::new(TWEPOCH - 1));
    let generator = PrefetchIdGenerator::with_source(
        inner,
        prefetch_config(4),
        Box::new(AtomicSource(before_epoch)),
    )
    .unwrap();
    let error = generator.start().await.unwrap_err();
    assert!(error.to_string().contains("before snowflake epoch"));

    // Missing row for watermark verification.
    let storage = Arc::new(MemoryStorage::new());
    storage
        .apply_schema(&SchemaChange::create_table(allocator_table_spec()))
        .await
        .unwrap();
    let mut watermark_config = prefetch_config(4);
    watermark_config.switch_watermark_enabled = true;
    let generator = PrefetchIdGenerator::with_source(
        Arc::new(FaultyStorage::new(storage)) as Arc<dyn Storage>,
        watermark_config,
        Box::new(AtomicSource(now)),
    )
    .unwrap();
    let error = generator.start().await.unwrap_err();
    assert!(error.to_string().contains("for watermark check"));

    // Base allocator id overflow.
    let inner = seeded_allocator_storage(i64::MAX).await.unwrap();
    let generator = PrefetchIdGenerator::with_source(
        inner,
        prefetch_config(4),
        Box::new(AtomicSource(Arc::new(AtomicI64::new(TWEPOCH + 2_000)))),
    )
    .unwrap();
    let error = generator.start().await.unwrap_err();
    assert!(error.to_string().contains("base id overflow"));

    // Block end overflow.
    let inner = seeded_allocator_storage(i64::MAX - 1).await.unwrap();
    let generator = PrefetchIdGenerator::with_source(
        inner,
        prefetch_config(4),
        Box::new(AtomicSource(Arc::new(AtomicI64::new(TWEPOCH + 2_000)))),
    )
    .unwrap();
    let error = generator.start().await.unwrap_err();
    assert!(error.to_string().contains("block end overflow"));

    // Session update returning zero rows.
    let inner = seeded_allocator_storage(0).await.unwrap();
    let faulty = Arc::new(FaultyStorage::new(inner));
    let storage: Arc<dyn Storage> = faulty.clone();
    let generator = PrefetchIdGenerator::with_source(
        storage,
        prefetch_config(4),
        Box::new(AtomicSource(Arc::new(AtomicI64::new(TWEPOCH + 3_000)))),
    )
    .unwrap();
    faulty.flags().zero_session_updates.store(1, Ordering::SeqCst);
    let error = generator.start().await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("failed to update snowflake allocator row[1]")
    );

    // Commit failure.
    faulty.flags().fail_commit.store(true, Ordering::SeqCst);
    let error = generator.start().await.unwrap_err();
    assert!(error.to_string().contains("injected commit failure"));
}

#[tokio::test]
async fn prefetch_schema_namespace_and_watermark_success() {
    let storage = Arc::new(MemoryStorage::new());
    let table =
        TableRef::new("custom_allocator").with_namespace(Some("public".to_string()));
    let mut spec = allocator_table_spec();
    spec.table = table.clone();
    storage
        .apply_schema(&SchemaChange::create_table(spec))
        .await
        .unwrap();
    let mut row = Row::new();
    row.insert("allocator_id".to_string(), Value::Int(1));
    row.insert("last_allocated_id".to_string(), Value::Int(0));
    storage.insert(&table, &row).await.unwrap();
    let mut config = prefetch_config(2);
    config.prefetch.allocator_table = "custom_allocator".to_string();
    config.prefetch.allocator_table_schema = Some("public".to_string());
    config.switch_watermark_enabled = true;
    let now_ms = TWEPOCH + 4_000;
    let generator = PrefetchIdGenerator::with_source(
        storage.clone(),
        config,
        Box::new(AtomicSource(Arc::new(AtomicI64::new(now_ms)))),
    )
    .unwrap();
    generator.start().await.unwrap();
    let id = generator.next_id().await.unwrap();
    assert_eq!(id, (now_ms - TWEPOCH) << 22);
    let stored = storage
        .find_one(
            &FindRequest::new(table).criteria(Criteria::single(Condition::Expr(
                Expr::column_equals("allocator_id", Value::Int(1)),
            ))),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.get("last_allocated_id").and_then(Value::as_i64),
        Some(id + 1)
    );
}

#[tokio::test]
async fn prefetch_watermark_rejects_timestamp_not_after_watermark() {
    let now_ms = TWEPOCH + 20_000;
    let watermark = pack_id(now_ms, 0, 5).unwrap();
    let inner = seeded_allocator_storage(watermark).await.unwrap();
    let mut config = prefetch_config(2);
    config.switch_watermark_enabled = true;
    let generator = PrefetchIdGenerator::with_source(
        inner,
        config,
        Box::new(AtomicSource(Arc::new(AtomicI64::new(now_ms)))),
    )
    .unwrap();
    let error = generator.start().await.unwrap_err();
    assert!(error.to_string().contains("must be strictly greater"));
}
