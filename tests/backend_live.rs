use std::sync::Arc;

use ng::model::{Row, Value};
use ng::storage::{
    BackendKind, ColumnSpec, ColumnType, Condition, Criteria, DeleteRequest, Expr, FindRequest,
    PageRequest, Pageable, SchemaChange, Storage, StorageConfig, StorageFactory,
    TableRef, TableSpec, UpdateRequest,
};

async fn object_smoke(storage: Arc<dyn Storage>, prefix: &str) {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let table = TableRef::new(format!("{prefix}_{nanos}"));
    let mut first = Row::new();
    first.insert("id_".to_string(), Value::Int(1));
    first.insert("name".to_string(), Value::String("alpha".to_string()));
    let mut second = Row::new();
    second.insert("id_".to_string(), Value::Int(2));
    second.insert("name".to_string(), Value::String("beta".to_string()));
    storage.insert(&table, &first).await.unwrap();
    storage.insert_many(&table, &[second]).await.unwrap();
    assert_eq!(storage.find(&FindRequest::new(table.clone())).await.unwrap().len(), 2);
    let found = storage
        .find_one(
            &FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
                Expr::column_equals("id_", 1i64),
            ))),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.get("name"), Some(&Value::String("alpha".to_string())));
    let page = storage
        .page(&PageRequest::new(
            FindRequest::new(table.clone()),
            Pageable::new(1, 10),
        ))
        .await
        .unwrap();
    assert_eq!(page.item_count, 2);
    let mut values = Row::new();
    values.insert("name".to_string(), Value::String("changed".to_string()));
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
    assert_eq!(
        storage
            .delete(&DeleteRequest::new(
                table.clone(),
                Criteria::single(Condition::Expr(Expr::column_equals("id_", 2i64))),
            ))
            .await
            .unwrap(),
        1
    );
    storage.truncate(&table).await.unwrap();
    assert!(storage
        .find(&FindRequest::new(table))
        .await
        .unwrap()
        .is_empty());
}

#[cfg(feature = "backend-mongodb")]
#[tokio::test]
async fn mongodb_live_smoke_when_url_provided() {
    let Ok(url) = std::env::var("NG_TEST_MONGODB_URL") else {
        return;
    };
    let mut config = StorageConfig::new(BackendKind::MongoDb);
    config.params.insert("url".to_string(), url);
    let storage = ng::backend::MongoStorageFactory
        .create(&config)
        .await
        .unwrap();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let table = TableRef::new(format!("ng_mongo_it_{nanos}"));
    let spec = TableSpec::new(
        table.clone(),
        vec![
            ColumnSpec::new("id_", ColumnType::BigInt).not_null(),
            ColumnSpec::new("name", ColumnType::varchar(50)),
        ],
    )
    .primary_key(vec!["id_".to_string()]);
    storage
        .apply_schema(&SchemaChange::create_table(spec))
        .await
        .unwrap();
    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(1));
    row.insert("name".to_string(), Value::String("alpha".to_string()));
    storage.insert(&table, &row).await.unwrap();
    let duplicates = storage.insert(&table, &row).await;
    assert!(duplicates.is_err());
    let found = storage
        .find(&FindRequest::new(table.clone()))
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    let mut values = Row::new();
    values.insert("name".to_string(), Value::String("beta".to_string()));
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
    storage
        .apply_schema(&SchemaChange::drop_table(table))
        .await
        .unwrap();
}

#[cfg(feature = "backend-s3")]
#[tokio::test]
async fn s3_live_smoke_when_env_provided() {
    let (Ok(endpoint), Ok(bucket), Ok(access), Ok(secret)) = (
        std::env::var("NG_TEST_S3_ENDPOINT"),
        std::env::var("NG_TEST_S3_BUCKET"),
        std::env::var("NG_TEST_S3_ACCESS_KEY"),
        std::env::var("NG_TEST_S3_SECRET_KEY"),
    ) else {
        return;
    };
    let mut config = StorageConfig::new(BackendKind::S3);
    config.database = Some(bucket);
    config.username = Some(access);
    config.password = Some(secret);
    config
        .params
        .insert("endpoint".to_string(), endpoint);
    if let Ok(region) = std::env::var("NG_TEST_S3_REGION") {
        config.params.insert("region_name".to_string(), region);
    }
    let storage = ng::backend::S3StorageFactory
        .create(&config)
        .await
        .unwrap();
    object_smoke(storage, "ng_s3_it").await;
}

#[cfg(feature = "backend-oss")]
#[tokio::test]
async fn oss_live_smoke_when_env_provided() {
    let (Ok(endpoint), Ok(bucket), Ok(access), Ok(secret)) = (
        std::env::var("NG_TEST_OSS_ENDPOINT"),
        std::env::var("NG_TEST_OSS_BUCKET"),
        std::env::var("NG_TEST_OSS_ACCESS_KEY"),
        std::env::var("NG_TEST_OSS_SECRET_KEY"),
    ) else {
        return;
    };
    let mut config = StorageConfig::new(BackendKind::Oss);
    config.database = Some(bucket);
    config.username = Some(access);
    config.password = Some(secret);
    config.params.insert("endpoint".to_string(), endpoint);
    let storage = ng::backend::OssStorageFactory
        .create(&config)
        .await
        .unwrap();
    object_smoke(storage, "ng_oss_it").await;
}

#[cfg(feature = "backend-adls")]
#[tokio::test]
async fn adls_live_smoke_when_env_provided() {
    let (Ok(account), Ok(container), Ok(sas)) = (
        std::env::var("NG_TEST_ADLS_ACCOUNT"),
        std::env::var("NG_TEST_ADLS_CONTAINER"),
        std::env::var("NG_TEST_ADLS_SAS_TOKEN"),
    ) else {
        return;
    };
    let mut config = StorageConfig::new(BackendKind::Adls);
    config.username = Some(account);
    config.database = Some(container);
    config
        .params
        .insert("auth_type".to_string(), "sas".to_string());
    config.params.insert("sas_token".to_string(), sas);
    if let Ok(endpoint) = std::env::var("NG_TEST_ADLS_ENDPOINT") {
        config.params.insert("endpoint".to_string(), endpoint);
    }
    let storage = ng::backend::AdlsStorageFactory
        .create(&config)
        .await
        .unwrap();
    object_smoke(storage, "ng_adls_it").await;
}
