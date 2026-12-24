use std::str::FromStr;
use std::sync::Arc;

use bigdecimal::BigDecimal;

use ng::backend::memory::MemoryStorage;
use ng::model::{Page, Row, Value};
use ng::storage::eval::evaluate_criteria;
use ng::storage::{
    Aggregate, ColumnSpec, ColumnType, Condition, ConstraintKind, Criteria, CriteriaOp,
    DeleteRequest, Expr, FindRequest, IndexSpec, Joint, JointOp, Literal, PageRequest, Pageable,
    SchemaChange, SchemaDelta, SelectColumn, Selection, SortDirection, SortKey, Storage,
    StorageError, StorageOps, TableRef, TableSpec, UpdateRequest,
};

fn table_spec() -> TableSpec {
    TableSpec::new(
        TableRef::new("items"),
        vec![
            ColumnSpec::new("id_", ColumnType::BigInt).not_null(),
            ColumnSpec::new("name", ColumnType::varchar(100)),
            ColumnSpec::new("score", ColumnType::decimal(10, 2)),
            ColumnSpec::new("status", ColumnType::varchar(20)),
        ],
    )
    .primary_key(vec!["id_".to_string()])
    .indexes(vec![IndexSpec::new(
        Some("u_items_name".to_string()),
        vec!["name".to_string()],
        true,
    )])
}

fn row(id: i64, name: &str, score: &str, status: &str) -> Row {
    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(id));
    row.insert("name".to_string(), Value::String(name.to_string()));
    row.insert(
        "score".to_string(),
        Value::Decimal(BigDecimal::from_str(score).unwrap()),
    );
    row.insert("status".to_string(), Value::String(status.to_string()));
    row
}

async fn filled_storage() -> MemoryStorage {
    let storage = MemoryStorage::new();
    storage
        .apply_schema(&SchemaChange::create_table(table_spec()))
        .await
        .unwrap();
    for item in [
        row(1, "a", "10.5", "paid"),
        row(2, "b", "20.0", "paid"),
        row(3, "c", "5.5", "new"),
    ] {
        storage
            .insert(&TableRef::new("items"), &item)
            .await
            .unwrap();
    }
    storage
}

#[tokio::test]
async fn memory_storage_query_sort_page_and_projection() {
    let storage = filled_storage().await;
    let request = FindRequest::new(TableRef::new("items"))
        .criteria(Criteria::single(Condition::Expr(Expr {
            left: Literal::column("status"),
            op: CriteriaOp::Like,
            right: Some(Literal::Value(Value::String("PAID".into()))),
        })))
        .sort(vec![SortKey {
            column: "score".to_string(),
            direction: SortDirection::Desc,
        }]);
    let rows = storage.find(&request).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.get("name").unwrap().as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["b", "a"]
    );
    let page = storage
        .page(&PageRequest::new(
            FindRequest::new(TableRef::new("items")).sort(vec![SortKey::asc("id_")]),
            Pageable::new(2, 2),
        ))
        .await
        .unwrap();
    assert_eq!(page.item_count, 3);
    assert_eq!(page.page_count, 2);
    assert_eq!(page.page_number, 2);
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].get("name"), Some(&Value::String("c".into())));

    let aggregate_request = FindRequest::new(TableRef::new("items"))
        .columns(Selection::Columns(vec![
            SelectColumn::column("status"),
            SelectColumn::aggregated(Literal::column("score"), Aggregate::Sum, "total"),
        ]))
        .sort(vec![SortKey::asc("status")]);
    let rows = storage.find(&aggregate_request).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get("status"), Some(&Value::String("new".into())));
    assert_eq!(
        rows[0].get("total"),
        Some(&Value::Decimal(BigDecimal::from_str("5.5").unwrap()))
    );
    assert_eq!(
        rows[1].get("total"),
        Some(&Value::Decimal(BigDecimal::from_str("30.5").unwrap()))
    );

    let distinct = storage
        .find(
            &FindRequest::new(TableRef::new("items"))
                .columns(Selection::Columns(vec![SelectColumn::column("status")]))
                .distinct(true),
        )
        .await
        .unwrap();
    assert_eq!(distinct.len(), 2);
}

#[tokio::test]
async fn memory_storage_unique_update_delete_and_transactions() {
    let storage = filled_storage().await;
    let error = storage
        .insert(&TableRef::new("items"), &row(1, "dup", "1", "x"))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        StorageError::Constraint {
            kind: ConstraintKind::Unique,
            ..
        }
    ));
    let error = storage
        .insert(&TableRef::new("items"), &row(4, "a", "1", "x"))
        .await
        .unwrap_err();
    assert!(error.is_unique_violation());

    let criteria = Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64)));
    let mut values = Row::new();
    values.insert("status".to_string(), Value::String("closed".into()));
    assert_eq!(
        storage
            .update(&UpdateRequest::new(
                TableRef::new("items"),
                criteria.clone(),
                values
            ))
            .await
            .unwrap(),
        1
    );
    let found = storage
        .find_one(&FindRequest::new(TableRef::new("items")).criteria(criteria))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.get("status"), Some(&Value::String("closed".into())));

    let session = storage.begin().await.unwrap();
    session
        .delete(&DeleteRequest::new(
            TableRef::new("items"),
            Criteria::single(Condition::Expr(Expr::column_equals("id_", 2i64))),
        ))
        .await
        .unwrap();
    drop(session);
    let count = storage
        .count(&ng::storage::CountRequest::new(
            TableRef::new("items"),
            Criteria::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(count, 3);

    let mut session = storage.begin().await.unwrap();
    session
        .delete(&DeleteRequest::new(
            TableRef::new("items"),
            Criteria::single(Condition::Expr(Expr::column_equals("id_", 2i64))),
        ))
        .await
        .unwrap();
    session.commit().await.unwrap();
    let count = storage
        .count(&ng::storage::CountRequest::new(
            TableRef::new("items"),
            Criteria::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(count, 2);

    storage
        .apply_schema(&SchemaChange::AlterTable {
            table: TableRef::new("items"),
            deltas: vec![SchemaDelta::AddColumn {
                column: ColumnSpec::new("note", ColumnType::Text),
            }],
        })
        .await
        .unwrap();
    let spec = storage
        .describe_table(&TableRef::new("items"))
        .await
        .unwrap()
        .unwrap();
    assert!(spec.column("note").is_some());
    storage.truncate(&TableRef::new("items")).await.unwrap();
    assert_eq!(
        storage
            .count(&ng::storage::CountRequest::new(
                TableRef::new("items"),
                Criteria::empty()
            ))
            .await
            .unwrap(),
        0
    );
}

#[test]
fn criteria_ast_evaluates_joints_and_operators() {
    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(2));
    row.insert("name".to_string(), Value::String(" abc ".into()));
    let criteria = Criteria::new(vec![
        Condition::Expr(Expr::column_equals("id_", 2i64)),
        Condition::Joint(Joint::or(vec![
            Condition::Expr(Expr {
                left: Literal::column("name"),
                op: CriteriaOp::IsBlank,
                right: None,
            }),
            Condition::Expr(Expr {
                left: Literal::column("name"),
                op: CriteriaOp::Like,
                right: Some(Literal::Value(Value::String("abc".into()))),
            }),
        ])),
    ]);
    assert!(evaluate_criteria(&criteria, &row).unwrap());
    let empty = Row::new();
    let missing = Criteria::single(Condition::Expr(Expr {
        left: Literal::column("name"),
        op: CriteriaOp::IsEmpty,
        right: None,
    }));
    assert!(evaluate_criteria(&missing, &empty).unwrap());
    let _ = JointOp::And;
    let _ = Page::<Row>::empty(10);
}

#[allow(dead_code)]
fn _unused(_: Arc<MemoryStorage>) {}
