use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use ng::config::SnowflakeIdConfig;
use ng::data::internal_id::{IdGenerator, datetime_from_millis, extract_worker_id};
use ng::data::snowflake_prefetch::{PrefetchIdGenerator, allocator_table_spec};
use ng::data::snowflake_worker::{WorkerSlotGenerator, worker_table_spec};
use ng::model::{Row, Value};
use ng::storage::{SchemaChange, Storage, StorageConfig, StorageFactory, TableRef};

fn nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0)
}

fn worker_row(worker_id: i64) -> Row {
    let mut row = Row::new();
    row.insert("worker_id".to_string(), Value::Int(worker_id));
    row.insert("enabled".to_string(), Value::Int(0));
    row.insert(
        "last_beat_at".to_string(),
        Value::DateTime(datetime_from_millis(0)),
    );
    row.insert("owner_token".to_string(), Value::Null);
    row
}

async fn run_worker_slot_sql(storage: Arc<dyn Storage>, prefix: &str) {
    let table_name = format!("{prefix}_{}", nanos());
    let mut spec = worker_table_spec();
    spec.table = TableRef::new(&table_name);
    storage
        .apply_schema(&SchemaChange::create_table(spec))
        .await
        .unwrap();
    let table = TableRef::new(&table_name);
    storage
        .insert_many(&table, &[worker_row(0), worker_row(1)])
        .await
        .unwrap();

    let mut config = SnowflakeIdConfig::default();
    config.worker_slot.worker_table = table_name.clone();
    config.worker_slot.background_heartbeat_enabled = false;
    config.worker_slot.claim_retry_limit = 0;
    let generator = WorkerSlotGenerator::new(storage.clone(), config).unwrap();
    generator.start().await.unwrap();
    assert_eq!(generator.current_worker_id().await, Some(0));
    let id = generator.next_id().await.unwrap();
    assert_eq!(extract_worker_id(id), 0);
    generator.shutdown().await.unwrap();
    let _ = storage.apply_schema(&SchemaChange::drop_table(table)).await;
}

async fn run_prefetch_sql(storage: Arc<dyn Storage>, prefix: &str) {
    let table_name = format!("{prefix}_{}", nanos());
    let mut spec = allocator_table_spec();
    spec.table = TableRef::new(&table_name);
    storage
        .apply_schema(&SchemaChange::create_table(spec))
        .await
        .unwrap();
    let table = TableRef::new(&table_name);
    let mut row = Row::new();
    row.insert("allocator_id".to_string(), Value::Int(1));
    row.insert("last_allocated_id".to_string(), Value::Int(0));
    storage.insert(&table, &row).await.unwrap();

    let mut config = SnowflakeIdConfig::default();
    config.prefetch.allocator_table = table_name.clone();
    config.prefetch.block_size = 3;
    config.prefetch.claim_retry_limit = 0;
    let first = PrefetchIdGenerator::new(storage.clone(), config.clone()).unwrap();
    let second = PrefetchIdGenerator::new(storage.clone(), config).unwrap();
    first.start().await.unwrap();
    second.start().await.unwrap();
    let a = first.next_id().await.unwrap();
    let b = second.next_id().await.unwrap();
    assert_ne!(a, b);
    assert!(a > 0 && b > 0);
    let _ = storage.apply_schema(&SchemaChange::drop_table(table)).await;
}

#[cfg(feature = "backend-postgres")]
#[tokio::test]
async fn postgres_snowflake_modes_when_url_provided() {
    let Ok(url) = std::env::var("NG_TEST_POSTGRES_URL") else {
        return;
    };
    let mut config = StorageConfig::new(ng::storage::BackendKind::PostgreSql);
    config.params.insert("url".to_string(), url);
    let storage = ng::backend::PostgresStorageFactory
        .create(&config)
        .await
        .unwrap();
    run_worker_slot_sql(storage.clone(), "ng_sf_pg_workers").await;
    run_prefetch_sql(storage, "ng_sf_pg_allocator").await;
}

#[cfg(feature = "backend-mysql")]
#[tokio::test]
async fn mysql_snowflake_modes_when_url_provided() {
    let Ok(url) = std::env::var("NG_TEST_MYSQL_URL") else {
        return;
    };
    let mut config = StorageConfig::new(ng::storage::BackendKind::MySql);
    config.params.insert("url".to_string(), url);
    let storage = ng::backend::MySqlStorageFactory
        .create(&config)
        .await
        .unwrap();
    run_worker_slot_sql(storage.clone(), "ng_sf_my_workers").await;
    run_prefetch_sql(storage, "ng_sf_my_allocator").await;
}
