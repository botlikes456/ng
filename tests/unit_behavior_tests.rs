use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use ng::backend::memory::MemoryStorage;
use ng::data::data_source_service::DataSourceService;
use ng::data::internal_id::{FixedMillisTimeSource, MillisTimeSource, TWEPOCH};
use ng::data::key_store_service::KeyStoreService;
use ng::data::metadata_schema;
use ng::data::{IdGenerator, RegistryStorageResolver, SnowflakeIdGenerator, StorageResolver};
use ng::kernel::{KernelConfig, RetryConfig};
use ng::model::{DataSourceId, Row, TenantId, Value};
use ng::storage::{
    BackendKind, Capability, SchemaChange, Storage, StorageCapabilities, StorageConfig,
    StorageError, StorageFactory, StorageOps, StorageRegistry,
};

struct TestMillisSource(Arc<AtomicI64>);

impl MillisTimeSource for TestMillisSource {
    fn now_millis(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

#[tokio::test]
async fn snowflake_layout_and_sequence_are_deterministic() {
    let millis = Arc::new(AtomicI64::new(TWEPOCH + 1000));
    let generator =
        SnowflakeIdGenerator::with_source(2, Box::new(TestMillisSource(millis.clone()))).unwrap();
    let first = generator.next_id().await.unwrap();
    let second = generator.next_id().await.unwrap();
    let base = (1000i64 << 22) | (2i64 << 10);
    assert_eq!(first, base);
    assert_eq!(second, base | 1);
    millis.store(TWEPOCH + 1001, Ordering::SeqCst);
    let third = generator.next_id().await.unwrap();
    assert_eq!(third, (1001i64 << 22) | (2i64 << 10));
    assert!(SnowflakeIdGenerator::new(4096).is_err());
    assert!(SnowflakeIdGenerator::new(4095).is_ok());
    let _ = FixedMillisTimeSource::new(TWEPOCH);
}

#[test]
fn retry_backoff_is_exponential_and_bounded() {
    let mut config = RetryConfig {
        jitter_ratio: 0.0,
        base_interval_ms: 10,
        minimum_interval_ms: 5,
        ..RetryConfig::default()
    };
    assert_eq!(config.delay_for_attempt(0), Duration::from_millis(10));
    assert_eq!(config.delay_for_attempt(1), Duration::from_millis(20));
    assert_eq!(config.delay_for_attempt(2), Duration::from_millis(40));
    config.jitter_ratio = 0.3;
    let delay = config.delay_for_attempt(2).as_millis() as i64;
    assert!((28..=52).contains(&delay));
    assert_eq!(
        KernelConfig::default().with_loop_parallel(4).loop_execution,
        ng::kernel::LoopExecutionMode::Parallel { max_concurrency: 4 }
    );
}

#[test]
fn capabilities_report_unsupported() {
    let capabilities = StorageCapabilities::new(BackendKind::Memory).with(Capability::Transactions);
    assert!(capabilities.supports(Capability::Transactions));
    assert!(!capabilities.supports(Capability::SchemaCreate));
    let error = capabilities.require(Capability::SchemaCreate).unwrap_err();
    assert!(matches!(
        error,
        StorageError::UnsupportedCapability {
            capability: Capability::SchemaCreate,
            ..
        }
    ));
}

async fn metadata_storage_with_specs() -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    for spec in metadata_schema::metadata_table_specs() {
        storage
            .apply_schema(&SchemaChange::create_table(spec))
            .await
            .unwrap();
    }
    storage
}

#[tokio::test]
async fn metadata_data_sources_and_key_stores_are_read_from_storage() {
    let storage = metadata_storage_with_specs().await;
    let mut ds_row = Row::new();
    ds_row.insert("data_source_id".to_string(), Value::String("ds1".into()));
    ds_row.insert("data_source_code".to_string(), Value::String("pg".into()));
    ds_row.insert(
        "data_source_type".to_string(),
        Value::String("postgresql".into()),
    );
    ds_row.insert("host".to_string(), Value::String("127.0.0.1".into()));
    ds_row.insert("port".to_string(), Value::String("5432".into()));
    ds_row.insert("username".to_string(), Value::String("u".into()));
    ds_row.insert("password".to_string(), Value::String("p".into()));
    ds_row.insert("name".to_string(), Value::String("ng".into()));
    ds_row.insert("url".to_string(), Value::Null);
    ds_row.insert(
        "params".to_string(),
        Value::Array(vec![Value::Object(
            [
                ("name".to_string(), Value::String("schema".into())),
                ("value".to_string(), Value::String("public".into())),
            ]
            .into_iter()
            .collect(),
        )]),
    );
    ds_row.insert("tenant_id".to_string(), Value::String("tenant-1".into()));
    ds_row.insert("created_at".to_string(), Value::Null);
    ds_row.insert("created_by".to_string(), Value::Null);
    ds_row.insert("last_modified_at".to_string(), Value::Null);
    ds_row.insert("last_modified_by".to_string(), Value::Null);
    ds_row.insert("version".to_string(), Value::Int(1));
    storage
        .insert(&ng::storage::TableRef::new("data_sources"), &ds_row)
        .await
        .unwrap();
    let service = DataSourceService::new(storage.clone());
    let data_source = service
        .find_by_id(&DataSourceId::new("ds1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(data_source.host.as_deref(), Some("127.0.0.1"));
    assert_eq!(data_source.param("schema"), Some("public"));
    assert_eq!(
        data_source.data_source_type,
        Some(ng::model::DataSourceType::Postgresql)
    );

    let mut key_row = Row::new();
    key_row.insert("tenant_id".to_string(), Value::String("tenant-1".into()));
    key_row.insert(
        "key_type".to_string(),
        Value::String("AES256-PKCS5-PADDING".into()),
    );
    key_row.insert(
        "params".to_string(),
        Value::Object(
            [
                ("key".to_string(), Value::String("k".repeat(32))),
                ("iv".to_string(), Value::String("i".repeat(16))),
            ]
            .into_iter()
            .collect(),
        ),
    );
    key_row.insert("created_at".to_string(), Value::Null);
    key_row.insert("created_by".to_string(), Value::Null);
    storage
        .insert(&ng::storage::TableRef::new("key_stores"), &key_row)
        .await
        .unwrap();
    let key_store = KeyStoreService::new(storage.clone())
        .find_by_type("AES256-PKCS5-PADDING", &TenantId::new("tenant-1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(key_store.params.unwrap()["key"].as_str().unwrap().len(), 32);
}

struct MemoryBackedFactory;

#[async_trait]
impl StorageFactory for MemoryBackedFactory {
    fn backend(&self) -> BackendKind {
        BackendKind::PostgreSql
    }

    async fn create(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>, StorageError> {
        Ok(Arc::new(MemoryStorage::new()))
    }
}

#[tokio::test]
async fn registry_resolver_reads_data_source_and_caches_storage() {
    let metadata = metadata_storage_with_specs().await;
    let mut ds_row = Row::new();
    ds_row.insert("data_source_id".to_string(), Value::String("ds1".into()));
    ds_row.insert("data_source_code".to_string(), Value::String("pg".into()));
    ds_row.insert(
        "data_source_type".to_string(),
        Value::String("postgresql".into()),
    );
    ds_row.insert("host".to_string(), Value::Null);
    ds_row.insert("port".to_string(), Value::Null);
    ds_row.insert("username".to_string(), Value::Null);
    ds_row.insert("password".to_string(), Value::Null);
    ds_row.insert("name".to_string(), Value::String("ng".into()));
    ds_row.insert("url".to_string(), Value::Null);
    ds_row.insert(
        "params".to_string(),
        Value::Array(vec![Value::Object(
            [
                ("name".to_string(), Value::String("schema".into())),
                ("value".to_string(), Value::String("app".into())),
            ]
            .into_iter()
            .collect(),
        )]),
    );
    ds_row.insert("tenant_id".to_string(), Value::String("tenant-1".into()));
    ds_row.insert("created_at".to_string(), Value::Null);
    ds_row.insert("created_by".to_string(), Value::Null);
    ds_row.insert("last_modified_at".to_string(), Value::Null);
    ds_row.insert("last_modified_by".to_string(), Value::Null);
    ds_row.insert("version".to_string(), Value::Int(1));
    metadata
        .insert(&ng::storage::TableRef::new("data_sources"), &ds_row)
        .await
        .unwrap();
    let registry = Arc::new(StorageRegistry::new());
    registry.register(Arc::new(MemoryBackedFactory));
    let resolver = RegistryStorageResolver::new(metadata, registry);
    let first = resolver.resolve(&DataSourceId::new("ds1")).await.unwrap();
    assert_eq!(first.namespace.as_deref(), Some("app"));
    let second = resolver.resolve(&DataSourceId::new("ds1")).await.unwrap();
    assert!(Arc::ptr_eq(&first.storage, &second.storage));
}
