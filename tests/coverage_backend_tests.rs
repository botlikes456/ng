use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};

use bigdecimal::BigDecimal;
use chrono::NaiveDate;

use ng::backend::register_builtin_backends;
use ng::model::{Row, Value};
use ng::storage::{
    Aggregate, BackendKind, ColumnSpec, ColumnType, Condition, CountRequest, Criteria, CriteriaOp,
    DeleteRequest, Expr, FindRequest, IndexSpec, Literal, PageRequest, Pageable, SchemaChange,
    SchemaDelta, SelectColumn, Selection, SortDirection, SortKey, Storage, StorageConfig,
    StorageRegistry, TableRef, TableSpec, UpdateRequest,
};

static NEXT_TABLE: AtomicU64 = AtomicU64::new(0);

fn unique_table(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let sequence = NEXT_TABLE.fetch_add(1, Ordering::SeqCst);
    format!("{prefix}_{nanos}_{sequence}")
}

fn decimal(text: &str) -> Value {
    Value::Decimal(BigDecimal::from_str(text).unwrap())
}

fn item_row(id: i64, name: &str, amount: &str, status: &str) -> Row {
    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(id));
    row.insert("name".to_string(), Value::String(name.to_string()));
    row.insert("amount".to_string(), decimal(amount));
    row.insert("status".to_string(), Value::String(status.to_string()));
    row.insert(
        "created_at".to_string(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 1, 2)
                .unwrap()
                .and_hms_opt(10, 20, 30)
                .unwrap(),
        ),
    );
    row.insert(
        "data_".to_string(),
        Value::from_json(serde_json::json!({"k": id})),
    );
    row
}

fn table_spec(table: &TableRef) -> TableSpec {
    TableSpec::new(
        table.clone(),
        vec![
            ColumnSpec::new("id_", ColumnType::BigInt).not_null(),
            ColumnSpec::new("name", ColumnType::varchar(100)).not_null(),
            ColumnSpec::new("amount", ColumnType::decimal(12, 2)).not_null(),
            ColumnSpec::new("status", ColumnType::varchar(20)),
            ColumnSpec::new("created_at", ColumnType::DateTime),
            ColumnSpec::new("data_", ColumnType::Json),
        ],
    )
    .primary_key(vec!["id_".to_string()])
}

fn id_criteria(id: i64) -> Criteria {
    Criteria::single(Condition::Expr(Expr::column_equals("id_", id)))
}

async fn storage_contract(storage: &dyn Storage, prefix: &str) {
    let table = TableRef::new(unique_table(prefix));
    storage.health_check().await.unwrap();
    storage
        .apply_schema(&SchemaChange::create_table(table_spec(&table)))
        .await
        .unwrap();
    assert!(
        storage
            .apply_schema(&SchemaChange::create_table(table_spec(&table)))
            .await
            .is_err()
    );

    let spec = storage.describe_table(&table).await.unwrap().unwrap();
    assert_eq!(spec.table, table);
    assert_eq!(spec.columns.len(), 6);
    assert_eq!(spec.columns[0].name, "id_");
    assert!(!spec.columns[0].nullable);
    assert!(!spec.column("name").unwrap().nullable);
    assert!(matches!(
        spec.column("amount").unwrap().data_type,
        ColumnType::Decimal { .. }
    ));

    let first = item_row(1, "alpha", "10.25", "paid");
    storage.insert(&table, &first).await.unwrap();
    let duplicate = storage.insert(&table, &first).await.unwrap_err();
    assert!(duplicate.is_unique_violation(), "error: {duplicate:?}");

    let batch = vec![
        item_row(2, "beta", "20.50", "new"),
        item_row(3, "gamma", "5.75", "paid"),
    ];
    assert_eq!(storage.insert_many(&table, &batch).await.unwrap(), 2);
    assert_eq!(storage.insert_many(&table, &[]).await.unwrap(), 0);

    let like = FindRequest::new(table.clone())
        .criteria(Criteria::single(Condition::Expr(Expr {
            left: Literal::column("name"),
            op: CriteriaOp::Like,
            right: Some(Literal::Value(Value::String("ALP".into()))),
        })))
        .sort(vec![SortKey::asc("id_")]);
    let rows = storage.find(&like).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("name"), Some(&Value::String("alpha".into())));
    assert_eq!(
        rows[0].get("data_"),
        Some(&Value::from_json(serde_json::json!({"k": 1})))
    );

    let in_request = FindRequest::new(table.clone())
        .criteria(Criteria::single(Condition::Expr(Expr::column_in(
            "id_",
            vec![Value::Int(1), Value::Int(3)],
        ))))
        .sort(vec![SortKey::desc("id_")]);
    let rows = storage.find(&in_request).await.unwrap();
    let ids: Vec<Value> = rows
        .iter()
        .map(|row| row.get("id_").unwrap().clone())
        .collect();
    assert_eq!(ids, vec![Value::Int(3), Value::Int(1)]);

    let sorted = FindRequest::new(table.clone()).sort(vec![
        SortKey {
            column: "status".to_string(),
            direction: SortDirection::Asc,
        },
        SortKey {
            column: "amount".to_string(),
            direction: SortDirection::Desc,
        },
    ]);
    let rows = storage.find(&sorted).await.unwrap();
    let ids: Vec<Value> = rows
        .iter()
        .map(|row| row.get("id_").unwrap().clone())
        .collect();
    assert_eq!(ids, vec![Value::Int(2), Value::Int(1), Value::Int(3)]);

    let distinct = FindRequest::new(table.clone())
        .columns(Selection::Columns(vec![SelectColumn::column("status")]))
        .distinct(true)
        .sort(vec![SortKey::asc("status")]);
    let rows = storage.find(&distinct).await.unwrap();
    assert_eq!(rows.len(), 2);

    let aggregate = FindRequest::new(table.clone()).columns(Selection::Columns(vec![
        SelectColumn::column("status"),
        SelectColumn::aggregated(Literal::column("amount"), Aggregate::Sum, "total"),
    ]));
    let rows = storage
        .find(
            &aggregate
                .clone()
                .sort(vec![SortKey::asc("status")]),
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);

    let found = storage
        .find_one(&FindRequest::new(table.clone()).criteria(id_criteria(2)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.get("name"), Some(&Value::String("beta".into())));
    assert_eq!(
        storage
            .find_one(&FindRequest::new(table.clone()).criteria(id_criteria(99)))
            .await
            .unwrap(),
        None
    );
    assert!(matches!(
        storage
            .find_one(&FindRequest::new(table.clone()))
            .await
            .unwrap_err(),
        ng::storage::StorageError::TooManyRows { found: 2, .. }
    ));

    assert_eq!(
        storage
            .count(&CountRequest::new(table.clone(), Criteria::empty()))
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        storage
            .count(&CountRequest::new(
                table.clone(),
                Criteria::single(Condition::Expr(Expr {
                    left: Literal::column("status"),
                    op: CriteriaOp::Eq,
                    right: Some(Literal::Value(Value::String("paid".into()))),
                }))
            ))
            .await
            .unwrap(),
        2
    );
    assert!(storage.exists(&table, &id_criteria(1)).await.unwrap());
    assert!(!storage.exists(&table, &id_criteria(99)).await.unwrap());
    assert!(storage.exists(&table, &Criteria::empty()).await.unwrap());

    let page = storage
        .page(&PageRequest::new(
            FindRequest::new(table.clone()).sort(vec![SortKey::asc("id_")]),
            Pageable::new(2, 2),
        ))
        .await
        .unwrap();
    assert_eq!(page.item_count, 3);
    assert_eq!(page.page_count, 2);
    assert_eq!(page.page_number, 2);
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].get("id_"), Some(&Value::Int(3)));
    let empty_page = storage
        .page(&PageRequest::new(
            FindRequest::new(table.clone()).criteria(id_criteria(99)),
            Pageable::new(1, 10),
        ))
        .await
        .unwrap();
    assert_eq!(empty_page.item_count, 0);
    assert_eq!(empty_page.data.len(), 0);

    let mut values = Row::new();
    values.insert("status".to_string(), Value::String("closed".into()));
    values.insert("amount".to_string(), decimal("11.00"));
    assert_eq!(
        storage
            .update(&UpdateRequest::new(table.clone(), id_criteria(1), values))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        storage
            .update(&UpdateRequest::new(
                table.clone(),
                Criteria::empty(),
                {
                    let mut row = Row::new();
                    row.insert("status".to_string(), Value::String("x".into()));
                    row
                },
            ))
            .await
            .unwrap_err(),
        ng::storage::StorageError::invalid_criteria("update requires non-empty criteria")
    );

    let mut session = storage.begin().await.unwrap();
    session
        .insert(&table, &item_row(10, "rollback", "1.00", "tmp"))
        .await
        .unwrap();
    session.rollback().await.unwrap();
    assert_eq!(
        storage
            .count(&CountRequest::new(table.clone(), Criteria::empty()))
            .await
            .unwrap(),
        3
    );

    let mut session = storage.begin().await.unwrap();
    session
        .insert(&table, &item_row(11, "commit", "2.00", "tmp"))
        .await
        .unwrap();
    assert_eq!(
        session
            .count(&CountRequest::new(table.clone(), Criteria::empty()))
            .await
            .unwrap(),
        4
    );
    session.commit().await.unwrap();
    assert_eq!(
        storage
            .count(&CountRequest::new(table.clone(), Criteria::empty()))
            .await
            .unwrap(),
        4
    );

    assert_eq!(
        storage
            .delete(&DeleteRequest::new(table.clone(), id_criteria(11)))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        storage
            .delete(&DeleteRequest::new(table.clone(), Criteria::empty()))
            .await
            .unwrap_err(),
        ng::storage::StorageError::invalid_criteria("delete requires non-empty criteria")
    );

    storage
        .apply_schema(&SchemaChange::AlterTable {
            table: table.clone(),
            deltas: vec![
                SchemaDelta::AddColumn {
                    column: ColumnSpec::new("note", ColumnType::Text),
                },
                SchemaDelta::AlterColumn {
                    name: "amount".to_string(),
                    data_type: ColumnType::decimal(14, 2),
                    nullable: Some(true),
                },
            ],
        })
        .await
        .unwrap();
    let spec = storage.describe_table(&table).await.unwrap().unwrap();
    assert!(spec.column("note").is_some());
    assert!(spec.column("amount").unwrap().nullable);
    let row = storage
        .find_one(&FindRequest::new(table.clone()).criteria(id_criteria(1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.get("note"), Some(&Value::Null));

    let index_name = format!("i_{}", table.name);
    storage
        .apply_schema(&SchemaChange::CreateIndex {
            table: table.clone(),
            index: IndexSpec::new(
                Some(index_name.clone()),
                vec!["status".to_string()],
                false,
            ),
        })
        .await
        .unwrap();
    storage
        .apply_schema(&SchemaChange::DropIndex {
            table: table.clone(),
            name: index_name,
        })
        .await
        .unwrap();
    storage
        .apply_schema(&SchemaChange::AlterTable {
            table: table.clone(),
            deltas: vec![SchemaDelta::DropColumn {
                name: "note".to_string(),
            }],
        })
        .await
        .unwrap();
    let spec = storage.describe_table(&table).await.unwrap().unwrap();
    assert!(spec.column("note").is_none());

    storage.truncate(&table).await.unwrap();
    assert_eq!(
        storage
            .count(&CountRequest::new(table.clone(), Criteria::empty()))
            .await
            .unwrap(),
        0
    );
    storage
        .apply_schema(&SchemaChange::drop_table(table.clone()))
        .await
        .unwrap();
    assert_eq!(storage.describe_table(&table).await.unwrap(), None);
}

fn config_for(backend: BackendKind, url_env: &str, fallback: &str) -> StorageConfig {
    let url = std::env::var(url_env).unwrap_or_else(|_| fallback.to_string());
    let mut config = StorageConfig::new(backend);
    config.params.insert("url".to_string(), url);
    config
}

#[test]
fn builtin_backends_register_enabled_factories() {
    let registry = StorageRegistry::new();
    register_builtin_backends(&registry);
    #[cfg(feature = "backend-postgres")]
    assert!(registry.has(&BackendKind::PostgreSql));
    #[cfg(feature = "backend-mysql")]
    assert!(registry.has(&BackendKind::MySql));
}

#[cfg(feature = "backend-postgres")]
#[tokio::test]
async fn postgres_backend_storage_contract() {
    let registry = StorageRegistry::new();
    register_builtin_backends(&registry);
    let config = config_for(
        BackendKind::PostgreSql,
        "NG_TEST_POSTGRES_URL",
        "postgres://ng_test:ng_test@127.0.0.1:5432/ng_test",
    );
    let storage = registry.create(&config).await.unwrap();
    storage_contract(storage.as_ref(), "ng_cov_pg").await;
}

#[cfg(feature = "backend-mysql")]
#[tokio::test]
async fn mysql_backend_storage_contract() {
    let registry = StorageRegistry::new();
    register_builtin_backends(&registry);
    let config = config_for(
        BackendKind::MySql,
        "NG_TEST_MYSQL_URL",
        "mysql://ng_test:ng_test@localhost:3306/ng_test",
    );
    let storage = registry.create(&config).await.unwrap();
    storage_contract(storage.as_ref(), "ng_cov_mysql").await;
}
