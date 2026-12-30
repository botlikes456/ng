#![allow(dead_code, unused_imports)]

use std::str::FromStr;
use std::sync::Arc;

use bigdecimal::BigDecimal;
use chrono::NaiveDate;

use ng::data::{
    DataContext, FixedClock, IdGenerator, PipelineService, Principal, SequenceIdGenerator,
    StaticStorageResolver, TopicDataService, TopicService, metadata_schema,
};
use ng::kernel::{Engine, ExternalWriterRegistry, KernelConfig, KernelRuntime, TriggerRequest};
use ng::model::{
    Factor, FactorType, Pipeline, PipelineTriggerType, Row, Topic, TopicKind, TopicType, Value,
};
use ng::storage::{
    ColumnSpec, ColumnType, Condition, Criteria, DeleteRequest, Expr, FindRequest, PageRequest,
    Pageable, SchemaChange, Storage, StorageConfig, StorageFactory, StorageOps, TableRef,
    TableSpec, UpdateRequest,
};

fn table_name(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    format!("{prefix}_{nanos}")
}

fn keep_data() -> bool {
    matches!(
        std::env::var("NG_TEST_KEEP_DATA").as_deref(),
        Ok("1") | Ok("true") | Ok("yes")
    )
}

async fn smoke_test(storage: Arc<dyn Storage>, prefix: &str) {
    let keep = keep_data();
    let table_name = if keep {
        format!("{prefix}_evidence")
    } else {
        table_name(prefix)
    };
    storage.health_check().await.unwrap();
    let table = TableRef::new(&table_name);
    if keep {
        let _ = storage
            .apply_schema(&SchemaChange::drop_table(table.clone()))
            .await;
    }
    let spec = TableSpec::new(
        table.clone(),
        vec![
            ColumnSpec::new("id_", ColumnType::BigInt).not_null(),
            ColumnSpec::new("name", ColumnType::varchar(100)),
            ColumnSpec::new("amount", ColumnType::decimal(10, 2)),
        ],
    )
    .primary_key(vec!["id_".to_string()]);
    storage
        .apply_schema(&SchemaChange::create_table(spec))
        .await
        .unwrap();
    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(1));
    row.insert("name".to_string(), Value::String("alpha".into()));
    row.insert(
        "amount".to_string(),
        Value::Decimal(BigDecimal::from_str("10.25").unwrap()),
    );
    storage.insert(&table, &row).await.unwrap();
    let duplicate = storage.insert(&table, &row).await.unwrap_err();
    assert!(duplicate.is_unique_violation(), "error: {duplicate:?}");

    let found = storage
        .find_one(
            &FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
                Expr::column_equals("name", "alpha"),
            ))),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.get("id_"), Some(&Value::Int(1)));
    assert_eq!(
        found.get("amount"),
        Some(&Value::Decimal(BigDecimal::from_str("10.25").unwrap()))
    );

    let page = storage
        .page(&PageRequest::new(
            FindRequest::new(table.clone()),
            Pageable::new(1, 10),
        ))
        .await
        .unwrap();
    assert_eq!(page.item_count, 1);
    assert_eq!(page.data.len(), 1);

    let mut values = Row::new();
    values.insert("name".to_string(), Value::String("beta".into()));
    assert_eq!(
        storage
            .update(&UpdateRequest::new(
                table.clone(),
                Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
                values,
            ))
            .await
            .unwrap(),
        1
    );

    let mut session = storage.begin().await.unwrap();
    let mut rollback_row = Row::new();
    rollback_row.insert("id_".to_string(), Value::Int(2));
    rollback_row.insert("name".to_string(), Value::String("rolled-back".into()));
    rollback_row.insert("amount".to_string(), Value::Null);
    session.insert(&table, &rollback_row).await.unwrap();
    session.rollback().await.unwrap();
    assert_eq!(
        storage
            .count(&ng::storage::CountRequest::new(
                table.clone(),
                Criteria::empty()
            ))
            .await
            .unwrap(),
        1
    );

    assert_eq!(
        storage
            .delete(&DeleteRequest::new(
                table.clone(),
                Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
            ))
            .await
            .unwrap(),
        1
    );
    if keep {
        let mut evidence_row = Row::new();
        evidence_row.insert("id_".to_string(), Value::Int(1));
        evidence_row.insert("name".to_string(), Value::String("beta".into()));
        evidence_row.insert(
            "amount".to_string(),
            Value::Decimal(BigDecimal::from_str("10.25").unwrap()),
        );
        storage.insert(&table, &evidence_row).await.unwrap();
        return;
    }
    storage
        .apply_schema(&SchemaChange::drop_table(table))
        .await
        .unwrap();
}

#[cfg(feature = "backend-postgres")]
#[tokio::test]
async fn postgres_storage_smoke_when_url_provided() {
    let Ok(url) = std::env::var("NG_TEST_POSTGRES_URL") else {
        return;
    };
    let mut config = StorageConfig::new(ng::storage::BackendKind::PostgreSql);
    config.params.insert("url".to_string(), url);
    let storage = ng::backend::PostgresStorageFactory
        .create(&config)
        .await
        .unwrap();
    smoke_test(storage, "ng_it_pg").await;
}

#[cfg(feature = "backend-mysql")]
#[tokio::test]
async fn mysql_storage_smoke_when_url_provided() {
    let Ok(url) = std::env::var("NG_TEST_MYSQL_URL") else {
        return;
    };
    let mut config = StorageConfig::new(ng::storage::BackendKind::MySql);
    config.params.insert("url".to_string(), url);
    let storage = ng::backend::MySqlStorageFactory
        .create(&config)
        .await
        .unwrap();
    smoke_test(storage, "ng_it_mysql").await;
}

#[cfg(feature = "backend-mssql")]
#[tokio::test]
async fn mssql_storage_smoke_when_url_provided() {
    let Ok(url) = std::env::var("NG_TEST_MSSQL_URL") else {
        return;
    };
    let mut config = StorageConfig::new(ng::storage::BackendKind::MsSql);
    config.params.insert("url".to_string(), url);
    let storage = ng::backend::MsSqlStorageFactory
        .create(&config)
        .await
        .unwrap();
    smoke_test(storage, "ng_it_mssql").await;
}

const MONITOR_LOG_TOPIC_NAME: &str = "raw_pipeline_monitor_log";
const MONITOR_LOG_TABLE: &str = "topic_raw_pipeline_monitor_log";
const MONITOR_SOURCE_TOPIC_NAME: &str = "ng_monitor_source";
const MONITOR_SOURCE_TABLE: &str = "topic_ng_monitor_source";

async fn drop_table_if_exists(storage: &Arc<dyn Storage>, name: &str) {
    let _ = storage
        .apply_schema(&SchemaChange::drop_table(TableRef::new(name)))
        .await;
}

async fn monitor_log_evidence(storage: Arc<dyn Storage>) {
    let keep = keep_data();
    let tables = [
        MONITOR_SOURCE_TABLE,
        MONITOR_LOG_TABLE,
        "key_stores",
        "data_sources",
        "pipelines",
        "topics",
        "snapshot_schedulers",
        "snapshot_job_locks",
    ];
    for table in tables {
        drop_table_if_exists(&storage, table).await;
    }
    for spec in metadata_schema::metadata_table_specs() {
        storage
            .apply_schema(&SchemaChange::create_table(spec))
            .await
            .unwrap();
    }
    let resolver = Arc::new(StaticStorageResolver::new());
    resolver.insert("ds1", storage.clone(), None);
    let context = DataContext::new(
        Principal::new("tenant-1").with_user("u-1", "integration-user"),
    )
        .with_ids(Arc::new(SequenceIdGenerator::new(1000)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));
    let topics = Arc::new(TopicService::new(storage.clone(), resolver.clone()));
    let pipelines = Arc::new(PipelineService::new(storage.clone()));
    let writers = Arc::new(ExternalWriterRegistry::new());
    let runtime = Arc::new(KernelRuntime::new(
        topics.clone(),
        pipelines.clone(),
        resolver.clone(),
        writers,
        KernelConfig::default(),
    ));
    let engine = Engine::new(runtime, context.clone());

    let mut monitor_topic = Topic {
        name: MONITOR_LOG_TOPIC_NAME.to_string(),
        topic_type: TopicType::Raw,
        kind: TopicKind::System,
        data_source_id: Some("ds1".into()),
        ..Topic::default()
    };
    monitor_topic = topics.create(&mut monitor_topic, &context).await.unwrap();

    let mut source = Topic {
        name: MONITOR_SOURCE_TOPIC_NAME.to_string(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        data_source_id: Some("ds1".into()),
        factors: vec![Factor::new("", "name", FactorType::Text)],
        ..Topic::default()
    };
    source = topics.create(&mut source, &context).await.unwrap();

    let mut pipeline = Pipeline {
        topic_id: source.topic_id.clone(),
        name: "monitor-pipeline".to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: Vec::new(),
        ..Pipeline::default()
    };
    pipelines.create(&mut pipeline, &context).await.unwrap();

    let mut row = Row::new();
    row.insert("name".to_string(), Value::String("n".into()));
    let outcome = engine
        .trigger(TriggerRequest::insert_by_name(
            MONITOR_SOURCE_TOPIC_NAME,
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    assert!(outcome.internal_data_id > 0);

    let schema = topics
        .schema_by_id(&monitor_topic.topic_id)
        .await
        .unwrap()
        .unwrap();
    let service = TopicDataService::with_storage(schema, storage.clone(), None, context.clone());
    let rows = service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(rows.len(), 1);
    let payload = rows[0].get("data_").unwrap().as_object().unwrap();
    assert_eq!(
        payload.get("status"),
        Some(&Value::String("DONE".to_string()))
    );

    if !keep {
        for table in tables {
            drop_table_if_exists(&storage, table).await;
        }
    }
}

#[cfg(feature = "backend-postgres")]
#[tokio::test]
async fn postgres_pipeline_monitor_log_when_url_provided() {
    let Ok(url) = std::env::var("NG_TEST_POSTGRES_URL") else {
        return;
    };
    let mut config = StorageConfig::new(ng::storage::BackendKind::PostgreSql);
    config.params.insert("url".to_string(), url);
    let storage = ng::backend::PostgresStorageFactory
        .create(&config)
        .await
        .unwrap();
    monitor_log_evidence(storage).await;
}

#[cfg(feature = "backend-mysql")]
#[tokio::test]
async fn mysql_pipeline_monitor_log_when_url_provided() {
    let Ok(url) = std::env::var("NG_TEST_MYSQL_URL") else {
        return;
    };
    let mut config = StorageConfig::new(ng::storage::BackendKind::MySql);
    config.params.insert("url".to_string(), url);
    let storage = ng::backend::MySqlStorageFactory
        .create(&config)
        .await
        .unwrap();
    monitor_log_evidence(storage).await;
}
