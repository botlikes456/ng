#![allow(dead_code, unused_imports)]

use std::str::FromStr;
use std::sync::Arc;

use bigdecimal::BigDecimal;

use ng::model::{Row, Value};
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

async fn smoke_test(storage: Arc<dyn Storage>, table_name: &str) {
    storage.health_check().await.unwrap();
    let table = TableRef::new(table_name);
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
    let table = table_name("ng_it_pg");
    smoke_test(storage, &table).await;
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
    let table = table_name("ng_it_mysql");
    smoke_test(storage, &table).await;
}
