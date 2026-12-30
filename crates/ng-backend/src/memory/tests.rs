use std::str::FromStr;

use bigdecimal::BigDecimal;
use indexmap::IndexMap;
use ng_model::{Page, Row, Value};
use ng_storage::{
    Aggregate, BackendKind, Capability, ColumnSpec, ColumnType, Condition, ConstraintKind,
    CountRequest, Criteria, CriteriaOp, DeleteRequest, Expr, FindRequest, IndexSpec, Joint,
    Literal, PageRequest, Pageable, SchemaChange, SchemaDelta, SelectColumn, Selection, SortDirection,
    SortKey, Storage, StorageError, StorageOps, TableRef, TableSpec, UpdateRequest,
};

use super::{
    MemoryStorage, MemoryStore, MemoryTable, aggregate_values, apply_distinct, apply_schema,
    check_unique, count_rows, delete_rows, insert_row, insert_rows, output_name, output_row_key,
    page_rows, project_rows, query_rows, row_key, slice_rows, sort_rows, table_key, unique_constraints,
    update_rows, validate_row_columns,
};

fn table(name: &str) -> TableRef {
    TableRef::new(name)
}

fn row(entries: &[(&str, Value)]) -> Row {
    let mut row = Row::new();
    for (key, value) in entries {
        row.insert((*key).to_string(), value.clone());
    }
    row
}

fn decimal(text: &str) -> Value {
    Value::Decimal(BigDecimal::from_str(text).unwrap())
}

fn items_spec() -> TableSpec {
    TableSpec::new(
        table("items"),
        vec![
            ColumnSpec::new("id_", ColumnType::BigInt).not_null(),
            ColumnSpec::new("name", ColumnType::varchar(50)),
            ColumnSpec::new("score", ColumnType::decimal(10, 2)),
            ColumnSpec::new("status", ColumnType::varchar(20)),
        ],
    )
    .primary_key(vec!["id_".into()])
    .indexes(vec![
        IndexSpec::new(Some("u_name".into()), vec!["name".into()], true),
        IndexSpec::new(Some("i_status".into()), vec!["status".into()], false),
    ])
}

fn item(id: i64, name: &str, score: &str, status: &str) -> Row {
    row(&[
        ("id_", Value::Int(id)),
        ("name", Value::String(name.into())),
        ("score", decimal(score)),
        ("status", Value::String(status.into())),
    ])
}

fn store_with_spec() -> MemoryStore {
    let mut store = MemoryStore::default();
    apply_schema(
        &mut store,
        &SchemaChange::create_table(items_spec()),
    )
    .unwrap();
    store
}

fn find_all(table_ref: &TableRef) -> FindRequest {
    FindRequest::new(table_ref.clone())
}

fn assert_storage_variant(error: &StorageError, expected: &StorageError) {
    assert_eq!(
        std::mem::discriminant(error),
        std::mem::discriminant(expected)
    );
}

fn constraint_kind(error: &StorageError) -> Option<ConstraintKind> {
    match error {
        StorageError::Constraint { kind, .. } => Some(*kind),
        _ => None,
    }
}

#[test]
fn capabilities_defaults_and_simple_helpers() {
    let storage = MemoryStorage::default();
    let capabilities = storage.capabilities();
    assert_eq!(capabilities.backend, BackendKind::Memory);
    assert_eq!(
        capabilities,
        MemoryStorage::default_capabilities()
    );
    for capability in [
        Capability::Transactions,
        Capability::RowLock,
        Capability::RowLockNoWait,
        Capability::SkipLocked,
        Capability::SchemaCreate,
        Capability::SchemaAlter,
        Capability::SchemaDrop,
        Capability::SchemaReflect,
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
        Capability::NativeJson,
        Capability::QueryHints,
    ] {
        assert!(capabilities.supports(capability));
    }
    assert_eq!(capability_count(&storage), 28);

    assert_eq!(table_key(&table("items")), "items");
    assert_eq!(
        table_key(&TableRef::qualified(" app ", "items")),
        "app.items"
    );
    assert_eq!(
        table_key(&TableRef::new("items").with_namespace(Some("  ".into()))),
        "items"
    );

    let mut column = SelectColumn::column("name");
    assert_eq!(output_name(&column, 0), "name");
    assert_eq!(output_row_key(&column, 0), "name");
    column.alias = Some("alias".into());
    assert_eq!(output_name(&column, 0), "alias");
    column.alias = Some("  ".into());
    assert_eq!(output_name(&column, 0), "name");
    let literal = SelectColumn::new(Literal::Value(Value::Int(1)));
    assert_eq!(output_name(&literal, 2), "column_3");
    let literal_alias = SelectColumn::aliased(Literal::Value(Value::Int(1)), "v");
    assert_eq!(output_name(&literal_alias, 0), "v");
}

fn capability_count(storage: &MemoryStorage) -> usize {
    storage.capabilities().capabilities().count()
}

#[tokio::test]
async fn health_truncate_missing_and_describe_table() {
    let storage = MemoryStorage::new();
    storage.health_check().await.unwrap();
    storage.truncate(&table("missing")).await.unwrap();
    assert_eq!(storage.describe_table(&table("missing")).await.unwrap(), None);
    storage.insert(&table("loose"), &row(&[("a", Value::Int(1))])).await.unwrap();
    assert_eq!(storage.describe_table(&table("loose")).await.unwrap(), None);
    storage.truncate(&table("loose")).await.unwrap();
    assert!(
        storage
            .find(&find_all(&table("loose")))
            .await
            .unwrap()
            .is_empty()
    );
}

#[test]
fn aggregates_cover_every_operation_and_empty_inputs() {
    let rows = [
        row(&[("v", Value::Int(2)), ("label", Value::String("a".into()))]),
        row(&[("v", decimal("3.5")), ("label", Value::String("a".into()))]),
        row(&[("v", Value::String("0.5".into())), ("label", Value::String("b".into()))]),
        row(&[("v", Value::Null)]),
        row(&[("v", Value::Int(2))]),
    ];
    let refs: Vec<&Row> = rows.iter().collect();
    let value_column = SelectColumn::column("v");

    assert_eq!(
        aggregate_values(Aggregate::Count, &value_column, &refs).unwrap(),
        Value::Int(5)
    );
    assert_eq!(
        aggregate_values(Aggregate::CountDistinct, &value_column, &refs).unwrap(),
        Value::Int(3)
    );
    assert_eq!(
        aggregate_values(Aggregate::Sum, &value_column, &refs).unwrap(),
        decimal("8.0")
    );
    assert_eq!(
        aggregate_values(Aggregate::Avg, &value_column, &refs)
            .unwrap()
            .as_f64(),
        Some(2.0)
    );
    assert_eq!(
        aggregate_values(Aggregate::Max, &value_column, &refs).unwrap(),
        decimal("3.5")
    );
    assert_eq!(
        aggregate_values(Aggregate::Min, &value_column, &refs).unwrap(),
        Value::String("0.5".into())
    );

    let unparseable = [
        row(&[("v", Value::String("bad".into()))]),
        row(&[("v", Value::Null)]),
    ];
    let refs: Vec<&Row> = unparseable.iter().collect();
    assert_eq!(
        aggregate_values(Aggregate::Sum, &value_column, &refs).unwrap(),
        Value::Decimal(BigDecimal::from(0))
    );
    assert_eq!(
        aggregate_values(Aggregate::Avg, &value_column, &refs).unwrap(),
        Value::Null
    );

    let empty: Vec<&Row> = Vec::new();
    assert_eq!(
        aggregate_values(Aggregate::Sum, &value_column, &empty).unwrap(),
        Value::Decimal(BigDecimal::from(0))
    );
    assert_eq!(
        aggregate_values(Aggregate::Avg, &value_column, &empty).unwrap(),
        Value::Null
    );
    assert_eq!(
        aggregate_values(Aggregate::Max, &value_column, &empty).unwrap(),
        Value::Null
    );
    assert_eq!(
        aggregate_values(Aggregate::Min, &value_column, &empty).unwrap(),
        Value::Null
    );
    assert_eq!(
        aggregate_values(Aggregate::CountDistinct, &value_column, &empty).unwrap(),
        Value::Int(0)
    );
}

#[test]
fn aggregate_max_and_min_handle_ordering_comparisons() {
    let rows = [
        row(&[("v", Value::Int(5))]),
        row(&[("v", Value::Int(1))]),
        row(&[("v", Value::Int(3))]),
        row(&[("v", Value::Null)]),
    ];
    let refs: Vec<&Row> = rows.iter().collect();
    let column = SelectColumn::column("v");
    assert_eq!(
        aggregate_values(Aggregate::Min, &column, &refs).unwrap(),
        Value::Int(1)
    );
    assert_eq!(
        aggregate_values(Aggregate::Max, &column, &refs).unwrap(),
        Value::Int(5)
    );

    let ascending = [row(&[("v", Value::Int(1))]), row(&[("v", Value::Int(2))])];
    let refs: Vec<&Row> = ascending.iter().collect();
    assert_eq!(
        aggregate_values(Aggregate::Min, &column, &refs).unwrap(),
        Value::Int(1)
    );
    let descending = [row(&[("v", Value::Int(2))]), row(&[("v", Value::Int(1))])];
    let refs: Vec<&Row> = descending.iter().collect();
    assert_eq!(
        aggregate_values(Aggregate::Max, &column, &refs).unwrap(),
        Value::Int(2)
    );
}

#[test]
fn projection_covers_rows_groups_and_aggregate_mapping() {
    let rows = vec![
        row(&[
            ("status", Value::String("a".into())),
            ("v", Value::Int(1)),
        ]),
        row(&[
            ("status", Value::String("a".into())),
            ("v", Value::Int(3)),
        ]),
        row(&[
            ("status", Value::String("b".into())),
            ("v", Value::Int(5)),
        ]),
        row(&[("v", Value::Int(7))]),
    ];
    let refs: Vec<&Row> = rows.iter().collect();

    let all = project_rows(&refs, &Selection::All).unwrap();
    assert_eq!(all, rows);

    let empty = project_rows(&refs, &Selection::Columns(Vec::new())).unwrap_err();
    assert_eq!(
        empty,
        StorageError::invalid_criteria("projection requires at least one column")
    );

    let projection = Selection::Columns(vec![
        SelectColumn::column("status"),
        SelectColumn::new(Literal::Value(Value::Int(9))),
    ]);
    let projected = project_rows(&refs, &projection).unwrap();
    assert_eq!(projected[0].get("status"), Some(&Value::String("a".into())));
    assert_eq!(projected[0].get("column_2"), Some(&Value::Int(9)));

    let aggregate_only = Selection::Columns(vec![
        SelectColumn::aggregated(Literal::column("v"), Aggregate::Count, "cnt"),
        SelectColumn::aggregated(Literal::column("v"), Aggregate::Sum, "sum"),
    ]);
    let projected = project_rows(&refs, &aggregate_only).unwrap();
    assert_eq!(projected.len(), 1);
    assert_eq!(projected[0].get("cnt"), Some(&Value::Int(4)));
    assert_eq!(projected[0].get("sum"), Some(&decimal("16")));

    let grouped = Selection::Columns(vec![
        SelectColumn::column("status"),
        SelectColumn::aliased(Literal::column("status"), "status_copy"),
        SelectColumn::aggregated(Literal::column("v"), Aggregate::Sum, "total"),
    ]);
    let projected = project_rows(&refs, &grouped).unwrap();
    assert_eq!(projected.len(), 3);
    assert_eq!(projected[0].get("status"), Some(&Value::String("a".into())));
    assert_eq!(
        projected[0].get("status_copy"),
        Some(&Value::String("a".into()))
    );
    assert_eq!(projected[0].get("total"), Some(&decimal("4")));
    assert_eq!(projected[1].get("status"), Some(&Value::String("b".into())));
    assert_eq!(projected[2].get("status"), Some(&Value::Null));
    assert_eq!(projected[2].get("total"), Some(&decimal("7")));
}

#[test]
fn query_count_sort_distinct_slice_and_errors() {
    let mut store = store_with_spec();
    insert_rows(
        &mut store,
        &table("items"),
        &[
            item(1, "a", "1", "open"),
            item(2, "b", "3", "closed"),
            item(3, "c", "2", "open"),
        ],
    )
    .unwrap();

    assert_eq!(
        query_rows(&MemoryStore::default(), &find_all(&table("items"))).unwrap(),
        Vec::<Row>::new()
    );
    assert_eq!(
        count_rows(&MemoryStore::default(), &CountRequest::new(table("items"), Criteria::empty()))
            .unwrap(),
        0
    );

    let all = query_rows(&store, &find_all(&table("items"))).unwrap();
    assert_eq!(all.len(), 3);

    let distinct = FindRequest::new(table("items"))
        .columns(Selection::Columns(vec![SelectColumn::column("status")]))
        .distinct(true);
    let rows = query_rows(&store, &distinct).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get("status"), Some(&Value::String("open".into())));

    let sorted = FindRequest::new(table("items")).sort(vec![
        SortKey {
            column: "status".into(),
            direction: SortDirection::Asc,
        },
        SortKey {
            column: "score".into(),
            direction: SortDirection::Desc,
        },
    ]);
    let rows = query_rows(&store, &sorted).unwrap();
    let ids: Vec<Value> = rows.iter().map(|row| row.get("id_").unwrap().clone()).collect();
    assert_eq!(ids, vec![Value::Int(2), Value::Int(3), Value::Int(1)]);

    let descending = FindRequest::new(table("items")).sort(vec![SortKey {
        column: "missing".into(),
        direction: SortDirection::Desc,
    }]);
    assert_eq!(query_rows(&store, &descending).unwrap().len(), 3);

    let tie = FindRequest::new(table("items")).sort(vec![SortKey {
        column: "status".into(),
        direction: SortDirection::Asc,
    }]);
    let rows = query_rows(&store, &tie).unwrap();
    let ids: Vec<Value> = rows.iter().map(|row| row.get("id_").unwrap().clone()).collect();
    assert_eq!(ids, vec![Value::Int(2), Value::Int(1), Value::Int(3)]);

    let sliced = query_rows(
        &store,
        &FindRequest::new(table("items")).sort(vec![SortKey::asc("id_")]).offset(1),
    )
    .unwrap();
    assert_eq!(sliced.len(), 2);
    assert_eq!(sliced[0].get("id_"), Some(&Value::Int(2)));
    let limited = query_rows(
        &store,
        &FindRequest::new(table("items")).sort(vec![SortKey::asc("id_")]).limit(2),
    )
    .unwrap();
    assert_eq!(limited.len(), 2);
    let window = query_rows(
        &store,
        &FindRequest::new(table("items"))
            .sort(vec![SortKey::asc("id_")])
            .offset(1)
            .limit(1),
    )
    .unwrap();
    assert_eq!(window[0].get("id_"), Some(&Value::Int(2)));
    assert_eq!(window.len(), 1);

    let counts = count_rows(
        &store,
        &CountRequest::new(table("items"), Criteria::empty()),
    )
    .unwrap();
    assert_eq!(counts, 3);
    let filtered = count_rows(
        &store,
        &CountRequest::new(
            table("items"),
            Criteria::single(Condition::Expr(Expr::column_equals("name", "a"))),
        ),
    )
    .unwrap();
    assert_eq!(filtered, 1);

    let error_criteria = Criteria::single(Condition::Expr(Expr {
        left: Literal::column("name"),
        op: CriteriaOp::Eq,
        right: None,
    }));
    let error = count_rows(
        &store,
        &CountRequest::new(table("items"), error_criteria.clone()),
    )
    .unwrap_err();
    assert_eq!(
        error,
        StorageError::invalid_criteria("operator requires right operand")
    );
    let filtered = query_rows(
        &store,
        &FindRequest::new(table("items")).criteria(error_criteria),
    )
    .unwrap();
    assert!(filtered.is_empty());

    let joint = Criteria::single(Condition::Joint(Joint::and(vec![Condition::Expr(
        Expr::column_equals("status", "open"),
    )])));
    assert_eq!(
        query_rows(
            &store,
            &FindRequest::new(table("items")).criteria(joint.clone())
        )
        .unwrap()
        .len(),
        2
    );
    assert_eq!(
        count_rows(&store, &CountRequest::new(table("items"), joint)).unwrap(),
        2
    );

    let bad_projection = FindRequest::new(table("items"))
        .columns(Selection::Columns(Vec::new()));
    assert!(query_rows(&store, &bad_projection).is_err());

    assert_eq!(
        sort_rows(
            vec![row(&[("a", Value::Int(1))])],
            &FindRequest::new(table("items"))
        )
        .len(),
        1
    );
    let rows = sort_rows(
        vec![
            row(&[("a", Value::Int(1))]),
            row(&[("a", Value::Int(2))]),
        ],
        &FindRequest::new(table("items")).sort(vec![SortKey::asc("a")]),
    );
    assert_eq!(rows[0].get("a"), Some(&Value::Int(1)));
    let rows = sort_rows(
        vec![
            row(&[("a", Value::Int(1))]),
            row(&[("a", Value::Int(2))]),
        ],
        &FindRequest::new(table("items")).sort(vec![SortKey::desc("a")]),
    );
    assert_eq!(rows[0].get("a"), Some(&Value::Int(2)));
    let sliced = slice_rows(
        vec![row(&[("a", Value::Int(1))]), row(&[("a", Value::Int(2))])],
        &FindRequest::new(table("items")).offset(5),
    );
    assert!(sliced.is_empty());
    let distinct = apply_distinct(vec![
        row(&[("a", Value::Int(1))]),
        row(&[("a", Value::Int(1))]),
        row(&[("a", Value::Int(2))]),
    ]);
    assert_eq!(distinct.len(), 2);

    insert_row(&mut store, &table("items"), &item(4, "d", "4", "open")).unwrap();
    assert_eq!(
        find_all(&table("items")).criteria(Criteria::empty()),
        FindRequest::new(table("items"))
    );
}

#[tokio::test]
async fn page_rows_validation_empty_and_slicing() {
    let mut store = store_with_spec();
    assert!(page_rows(
        &store,
        &PageRequest::new(find_all(&table("items")), Pageable::new(0, 10))
    )
    .is_err());
    assert!(page_rows(
        &store,
        &PageRequest::new(find_all(&table("items")), Pageable::new(1, 0))
    )
    .is_err());
    let empty = page_rows(
        &store,
        &PageRequest::new(find_all(&table("items")), Pageable::new(1, 10)),
    )
    .unwrap();
    assert_eq!(empty, Page::empty(10));

    insert_rows(
        &mut store,
        &table("items"),
        &[
            item(1, "a", "1", "open"),
            item(2, "b", "2", "open"),
            item(3, "c", "3", "open"),
        ],
    )
    .unwrap();
    let page = page_rows(
        &store,
        &PageRequest::new(
            FindRequest::new(table("items")).sort(vec![SortKey::asc("id_")]),
            Pageable::new(2, 2),
        ),
    )
    .unwrap();
    assert_eq!(page.item_count, 3);
    assert_eq!(page.page_count, 2);
    assert_eq!(page.page_number, 2);
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].get("id_"), Some(&Value::Int(3)));

    let storage = MemoryStorage::new();
    storage
        .apply_schema(&SchemaChange::create_table(items_spec()))
        .await
        .unwrap();
    for row in [
        item(1, "a", "1", "open"),
        item(2, "b", "2", "open"),
        item(3, "c", "3", "open"),
    ] {
        storage.insert(&table("items"), &row).await.unwrap();
    }
    let page = storage
        .page(&PageRequest::new(
            FindRequest::new(table("items")).sort(vec![SortKey::asc("id_")]),
            Pageable::new(2, 2),
        ))
        .await
        .unwrap();
    assert_eq!(page.data.len(), 1);
}

#[test]
fn schema_constraints_and_validation_helpers() {
    let mut store = store_with_spec();
    let items = table("items");
    let spec = store.tables.get("items").unwrap().spec.clone().unwrap();
    assert_eq!(
        unique_constraints(&spec),
        vec![
            vec!["id_".to_string()],
            vec!["name".to_string()]
        ]
    );
    assert_eq!(
        row_key(&item(1, "a", "1", "open"), &["id_".into()]),
        Some(vec![Value::Int(1)])
    );
    assert_eq!(
        row_key(&row(&[("id_", Value::Null)]), &["id_".into()]),
        None
    );
    assert_eq!(row_key(&Row::new(), &["id_".into()]), None);

    let existing = vec![item(1, "a", "1", "open")];
    let memory_table = store.tables.get("items").unwrap();
    let error = check_unique(memory_table, &existing, &item(1, "b", "2", "open"))
        .unwrap_err();
    assert_eq!(constraint_kind(&error), Some(ConstraintKind::Unique));
    let error = check_unique(memory_table, &existing, &item(2, "a", "2", "open"))
        .unwrap_err();
    assert_eq!(constraint_kind(&error), Some(ConstraintKind::Unique));
    check_unique(memory_table, &existing, &item(2, "b", "2", "open")).unwrap();
    check_unique(memory_table, &existing, &row(&[("name", Value::Null)])).unwrap();
    check_unique(
        &MemoryTable::default(),
        &existing,
        &item(1, "a", "1", "open"),
    )
    .unwrap();

    let loose = MemoryTable::default();
    validate_row_columns(&loose, &item(1, "a", "1", "open")).unwrap();
    let error = validate_row_columns(memory_table, &row(&[("unknown", Value::Int(1))]))
        .unwrap_err();
    assert_eq!(
        error,
        StorageError::invalid_schema("column[unknown] does not exist on table[items]")
    );

    let error = insert_row(&mut store, &items, &row(&[("unknown", Value::Int(1))])).unwrap_err();
    assert_storage_variant(&error, &StorageError::invalid_schema(""));
    insert_row(&mut store, &items, &item(1, "a", "1", "open")).unwrap();
    let error = insert_row(&mut store, &items, &item(1, "z", "1", "open")).unwrap_err();
    assert!(error.is_unique_violation());

    let error = insert_rows(
        &mut store,
        &items,
        &[item(2, "b", "1", "open"), item(2, "c", "1", "open")],
    )
    .unwrap_err();
    assert!(error.is_unique_violation());
    assert_eq!(query_rows(&store, &find_all(&items)).unwrap().len(), 1);
    let error = insert_rows(
        &mut store,
        &items,
        &[item(2, "b", "1", "open"), row(&[("bad", Value::Int(1))])],
    )
    .unwrap_err();
    assert_storage_variant(&error, &StorageError::invalid_schema(""));
    assert_eq!(insert_rows(&mut store, &items, &[]).unwrap(), 0);
    assert_eq!(
        insert_rows(&mut store, &items, &[item(2, "b", "1", "open")]).unwrap(),
        1
    );
}

#[test]
fn update_and_delete_cover_errors_uniqueness_and_missing_tables() {
    let mut store = store_with_spec();
    let items = table("items");
    insert_rows(
        &mut store,
        &items,
        &[
            item(1, "a", "1", "open"),
            item(2, "b", "2", "open"),
        ],
    )
    .unwrap();

    let mut values = IndexMap::new();
    values.insert("name".to_string(), Value::String("z".into()));
    let error = update_rows(
        &mut store,
        &UpdateRequest::new(items.clone(), Criteria::empty(), values.clone()),
    )
    .unwrap_err();
    assert_eq!(
        error,
        StorageError::invalid_criteria("update requires non-empty criteria")
    );
    let error = update_rows(
        &mut store,
        &UpdateRequest::new(
            items.clone(),
            Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
            Row::new(),
        ),
    )
    .unwrap_err();
    assert_eq!(
        error,
        StorageError::invalid_criteria("update requires at least one column")
    );
    assert_eq!(
        update_rows(
            &mut store,
            &UpdateRequest::new(
                table("missing"),
                Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
                values.clone(),
            ),
        )
        .unwrap(),
        0
    );
    let mut unknown = Row::new();
    unknown.insert("unknown".to_string(), Value::Int(1));
    let error = update_rows(
        &mut store,
        &UpdateRequest::new(
            items.clone(),
            Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
            unknown,
        ),
    )
    .unwrap_err();
    assert_storage_variant(&error, &StorageError::invalid_schema(""));

    let mut status = Row::new();
    status.insert("status".to_string(), Value::String("closed".into()));
    let updated = update_rows(
        &mut store,
        &UpdateRequest::new(
            items.clone(),
            Criteria::single(Condition::Expr(Expr::column_equals("status", "open"))),
            status.clone(),
        ),
    )
    .unwrap();
    assert_eq!(updated, 2);

    let mut duplicate = Row::new();
    duplicate.insert("name".to_string(), Value::String("a".into()));
    let error = update_rows(
        &mut store,
        &UpdateRequest::new(
            items.clone(),
            Criteria::single(Condition::Expr(Expr::column_equals("id_", 2i64))),
            duplicate,
        ),
    )
    .unwrap_err();
    assert!(error.is_unique_violation());
    let stored = query_rows(
        &store,
        &FindRequest::new(items.clone()).criteria(Criteria::single(Condition::Expr(
            Expr::column_equals("id_", 2i64),
        ))),
    )
    .unwrap();
    assert_eq!(stored[0].get("name"), Some(&Value::String("b".into())));

    let mut null_name = Row::new();
    null_name.insert("name".to_string(), Value::Null);
    update_rows(
        &mut store,
        &UpdateRequest::new(
            items.clone(),
            Criteria::single(Condition::Expr(Expr::column_equals("id_", 2i64))),
            null_name,
        ),
    )
    .unwrap();

    let mut loose_store = MemoryStore::default();
    insert_row(&mut loose_store, &table("loose"), &row(&[("a", Value::Int(1))])).unwrap();
    let mut loose_values = Row::new();
    loose_values.insert("a".to_string(), Value::Int(2));
    assert_eq!(
        update_rows(
            &mut loose_store,
            &UpdateRequest::new(
                table("loose"),
                Criteria::single(Condition::Expr(Expr::column_equals("a", 1i64))),
                loose_values,
            ),
        )
        .unwrap(),
        1
    );

    let error = delete_rows(
        &mut store,
        &DeleteRequest::new(items.clone(), Criteria::empty()),
    )
    .unwrap_err();
    assert_eq!(
        error,
        StorageError::invalid_criteria("delete requires non-empty criteria")
    );
    assert_eq!(
        delete_rows(
            &mut store,
            &DeleteRequest::new(
                table("missing"),
                Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
            ),
        )
        .unwrap(),
        0
    );
    let deleted = delete_rows(
        &mut store,
        &DeleteRequest::new(
            items.clone(),
            Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
        ),
    )
    .unwrap();
    assert_eq!(deleted, 1);
    assert_eq!(query_rows(&store, &find_all(&items)).unwrap().len(), 1);
}

#[test]
fn apply_schema_handles_alter_index_and_drop_edges() {
    let mut store = store_with_spec();
    let items = table("items");
    insert_rows(&mut store, &items, &[item(1, "a", "1", "open")]).unwrap();

    let error = apply_schema(&mut store, &SchemaChange::create_table(items_spec())).unwrap_err();
    assert_eq!(
        error,
        StorageError::invalid_schema("table[items] already exists")
    );

    let error = apply_schema(
        &mut store,
        &SchemaChange::AlterTable {
            table: table("missing"),
            deltas: vec![SchemaDelta::AddColumn {
                column: ColumnSpec::new("x", ColumnType::Text),
            }],
        },
    )
    .unwrap_err();
    assert_eq!(
        error,
        StorageError::NotFound {
            entity: "table[missing]".to_string()
        }
    );

    apply_schema(
        &mut store,
        &SchemaChange::AlterTable {
            table: items.clone(),
            deltas: vec![
                SchemaDelta::AddColumn {
                    column: ColumnSpec::new("note", ColumnType::Text).with_default(Value::String("n".into())),
                },
                SchemaDelta::AddColumn {
                    column: ColumnSpec::new("empty", ColumnType::Text),
                },
                SchemaDelta::AlterColumn {
                    name: "name".into(),
                    data_type: ColumnType::varchar(80),
                    nullable: Some(false),
                },
                SchemaDelta::AlterColumn {
                    name: "score".into(),
                    data_type: ColumnType::decimal(12, 4),
                    nullable: None,
                },
                SchemaDelta::DropColumn {
                    name: "empty".into(),
                },
            ],
        },
    )
    .unwrap();
    let spec = store.tables.get("items").unwrap().spec.clone().unwrap();
    assert_eq!(spec.column("note").unwrap().data_type, ColumnType::Text);
    assert!(spec.column("empty").is_none());
    assert_eq!(spec.column("name").unwrap().data_type, ColumnType::varchar(80));
    assert!(!spec.column("name").unwrap().nullable);
    assert_eq!(spec.column("score").unwrap().data_type, ColumnType::decimal(12, 4));
    let stored = query_rows(&store, &find_all(&items)).unwrap();
    assert_eq!(stored[0].get("note"), Some(&Value::String("n".into())));
    assert!(stored[0].get("empty").is_none());

    let error = apply_schema(
        &mut store,
        &SchemaChange::AlterTable {
            table: items.clone(),
            deltas: vec![SchemaDelta::AlterColumn {
                name: "missing".into(),
                data_type: ColumnType::Text,
                nullable: Some(true),
            }],
        },
    )
    .unwrap_err();
    assert_eq!(
        error,
        StorageError::invalid_schema("column[missing] does not exist on table[items]")
    );

    apply_schema(
        &mut store,
        &SchemaChange::CreateIndex {
            table: items.clone(),
            index: IndexSpec::new(Some("i_new".into()), vec!["score".into()], false),
        },
    )
    .unwrap();
    apply_schema(
        &mut store,
        &SchemaChange::CreateIndex {
            table: items.clone(),
            index: IndexSpec::new(Some("i_new".into()), vec!["note".into()], true),
        },
    )
    .unwrap();
    apply_schema(
        &mut store,
        &SchemaChange::CreateIndex {
            table: items.clone(),
            index: IndexSpec::new(None, vec!["status".into()], false),
        },
    )
    .unwrap();
    let spec = store.tables.get("items").unwrap().spec.clone().unwrap();
    let replaced = spec
        .indexes
        .iter()
        .find(|index| index.name.as_deref() == Some("i_new"))
        .unwrap();
    assert_eq!(replaced.columns, vec!["note".to_string()]);
    assert!(replaced.unique);
    assert_eq!(spec.indexes.len(), 4);
    apply_schema(
        &mut store,
        &SchemaChange::DropIndex {
            table: items.clone(),
            name: "i_new".into(),
        },
    )
    .unwrap();
    let spec = store.tables.get("items").unwrap().spec.clone().unwrap();
    assert!(spec.indexes.iter().all(|index| index.name.as_deref() != Some("i_new")));
    assert_eq!(spec.indexes.len(), 3);

    let error = apply_schema(
        &mut store,
        &SchemaChange::CreateIndex {
            table: table("missing"),
            index: IndexSpec::new(None, vec!["a".into()], false),
        },
    )
    .unwrap_err();
    assert_storage_variant(&error, &StorageError::NotFound { entity: String::new() });
    let error = apply_schema(
        &mut store,
        &SchemaChange::DropIndex {
            table: table("missing"),
            name: "i".into(),
        },
    )
    .unwrap_err();
    assert_storage_variant(&error, &StorageError::NotFound { entity: String::new() });

    let mut loose = MemoryStore::default();
    insert_row(&mut loose, &table("loose"), &row(&[("a", Value::Int(1))])).unwrap();
    apply_schema(
        &mut loose,
        &SchemaChange::AlterTable {
            table: table("loose"),
            deltas: vec![
                SchemaDelta::AddColumn {
                    column: ColumnSpec::new("b", ColumnType::Text).with_default(Value::String("x".into())),
                },
                SchemaDelta::AlterColumn {
                    name: "a".into(),
                    data_type: ColumnType::Text,
                    nullable: Some(true),
                },
                SchemaDelta::DropColumn {
                    name: "a".into(),
                },
            ],
        },
    )
    .unwrap();
    let stored = query_rows(&loose, &find_all(&table("loose"))).unwrap();
    assert_eq!(stored[0].get("b"), Some(&Value::String("x".into())));
    assert!(stored[0].get("a").is_none());
    apply_schema(
        &mut loose,
        &SchemaChange::CreateIndex {
            table: table("loose"),
            index: IndexSpec::new(Some("i".into()), vec!["b".into()], false),
        },
    )
    .unwrap();
    apply_schema(
        &mut loose,
        &SchemaChange::DropIndex {
            table: table("loose"),
            name: "i".into(),
        },
    )
    .unwrap();

    apply_schema(&mut store, &SchemaChange::drop_table(items.clone())).unwrap();
    assert!(!store.tables.contains_key("items"));
    apply_schema(&mut store, &SchemaChange::drop_table(table("absent"))).unwrap();
}

#[tokio::test]
async fn memory_storage_public_operations_and_sessions() {
    let storage = MemoryStorage::new();
    storage
        .apply_schema(&SchemaChange::create_table(items_spec()))
        .await
        .unwrap();
    for row in [
        item(1, "a", "1", "open"),
        item(2, "b", "2", "open"),
    ] {
        storage.insert(&table("items"), &row).await.unwrap();
    }
    assert_eq!(
        storage.find(&find_all(&table("items"))).await.unwrap().len(),
        2
    );
    assert_eq!(
        storage
            .find_one(&FindRequest::new(table("items")).criteria(Criteria::single(
                Condition::Expr(Expr::column_equals("id_", 1i64)),
            )))
            .await
            .unwrap()
            .unwrap()
            .get("name"),
        Some(&Value::String("a".into()))
    );
    assert_eq!(
        storage
            .find_one(&FindRequest::new(table("items")).criteria(Criteria::single(
                Condition::Expr(Expr::column_equals("id_", 99i64)),
            )))
            .await
            .unwrap(),
        None
    );
    let too_many = storage.find_one(&find_all(&table("items"))).await.unwrap_err();
    assert_storage_variant(&too_many, &StorageError::TooManyRows { table: String::new(), found: 0 });
    assert_eq!(
        storage
            .count(&CountRequest::new(table("items"), Criteria::empty()))
            .await
            .unwrap(),
        2
    );
    assert!(
        storage
            .exists(
                &table("items"),
                &Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64)))
            )
            .await
            .unwrap()
    );
    assert!(
        !storage
            .exists(
                &table("items"),
                &Criteria::single(Condition::Expr(Expr::column_equals("id_", 99i64)))
            )
            .await
            .unwrap()
    );
    assert_eq!(
        storage
            .insert_many(&table("items"), &[item(3, "c", "3", "open")])
            .await
            .unwrap(),
        1
    );
    let mut values = Row::new();
    values.insert("status".to_string(), Value::String("closed".into()));
    assert_eq!(
        storage
            .update(&UpdateRequest::new(
                table("items"),
                Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
                values.clone(),
            ))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        storage
            .delete(&DeleteRequest::new(
                table("items"),
                Criteria::single(Condition::Expr(Expr::column_equals("id_", 3i64))),
            ))
            .await
            .unwrap(),
        1
    );
    let spec = storage
        .describe_table(&table("items"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(spec.table.name, "items");
    storage.truncate(&table("items")).await.unwrap();
    assert_eq!(
        storage
            .count(&CountRequest::new(table("items"), Criteria::empty()))
            .await
            .unwrap(),
        0
    );

    storage
        .insert(&table("items"), &item(10, "x", "1", "open"))
        .await
        .unwrap();
    let mut session = storage.begin().await.unwrap();
    session
        .insert(&table("items"), &item(11, "y", "2", "open"))
        .await
        .unwrap();
    assert_eq!(
        session.find(&find_all(&table("items"))).await.unwrap().len(),
        2
    );
    assert_eq!(
        session
            .find_one(&FindRequest::new(table("items")).criteria(Criteria::single(
                Condition::Expr(Expr::column_equals("id_", 11i64)),
            )))
            .await
            .unwrap()
            .unwrap()
            .get("id_"),
        Some(&Value::Int(11))
    );
    assert_eq!(
        session
            .find_one(&FindRequest::new(table("items")).criteria(Criteria::single(
                Condition::Expr(Expr::column_equals("id_", 99i64)),
            )))
            .await
            .unwrap(),
        None
    );
    let too_many = session.find_one(&find_all(&table("items"))).await.unwrap_err();
    assert_storage_variant(&too_many, &StorageError::TooManyRows { table: String::new(), found: 0 });
    assert_eq!(
        session
            .page(&PageRequest::new(find_all(&table("items")), Pageable::new(1, 1)))
            .await
            .unwrap()
            .data
            .len(),
        1
    );
    assert_eq!(
        session
            .count(&CountRequest::new(table("items"), Criteria::empty()))
            .await
            .unwrap(),
        2
    );
    assert!(
        session
            .exists(
                &table("items"),
                &Criteria::single(Condition::Expr(Expr::column_equals("id_", 11i64)))
            )
            .await
            .unwrap()
    );
    assert!(
        !session
            .exists(
                &table("items"),
                &Criteria::single(Condition::Expr(Expr::column_equals("id_", 99i64)))
            )
            .await
            .unwrap()
    );
    assert_eq!(
        session
            .insert_many(&table("items"), &[item(12, "z", "3", "open")])
            .await
            .unwrap(),
        1
    );
    let mut insert_row = Row::new();
    insert_row.insert("id_".to_string(), Value::Int(13));
    session.insert(&table("items"), &insert_row).await.unwrap();
    session
        .update(&UpdateRequest::new(
            table("items"),
            Criteria::single(Condition::Expr(Expr::column_equals("id_", 10i64))),
            values,
        ))
        .await
        .unwrap();
    session
        .delete(&DeleteRequest::new(
            table("items"),
            Criteria::single(Condition::Expr(Expr::column_equals("id_", 12i64))),
        ))
        .await
        .unwrap();
    assert_eq!(
        storage
            .count(&CountRequest::new(table("items"), Criteria::empty()))
            .await
            .unwrap(),
        1
    );
    session.commit().await.unwrap();
    assert_eq!(
        storage
            .count(&CountRequest::new(table("items"), Criteria::empty()))
            .await
            .unwrap(),
        3
    );

    let mut session = storage.begin().await.unwrap();
    session
        .insert(&table("items"), &item(20, "late", "9", "open"))
        .await
        .unwrap();
    storage
        .insert(&table("items"), &item(21, "base", "9", "open"))
        .await
        .unwrap();
    session.rollback().await.unwrap();
    assert_eq!(
        storage
            .count(&CountRequest::new(table("items"), Criteria::empty()))
            .await
            .unwrap(),
        4
    );
    let ids = session
        .find(&FindRequest::new(table("items")).sort(vec![SortKey::asc("id_")]))
        .await
        .unwrap();
    let ids: Vec<Value> = ids.iter().map(|row| row.get("id_").unwrap().clone()).collect();
    assert_eq!(
        ids,
        vec![
            Value::Int(10),
            Value::Int(11),
            Value::Int(13),
            Value::Int(21)
        ]
    );

    storage
        .apply_schema(&SchemaChange::AlterTable {
            table: table("items"),
            deltas: vec![SchemaDelta::DropColumn { name: "status".into() }],
        })
        .await
        .unwrap();
    assert!(
        storage
            .describe_table(&table("items"))
            .await
            .unwrap()
            .unwrap()
            .column("status")
            .is_none()
    );
}

#[tokio::test]
async fn missing_table_and_empty_list_paths() {
    let storage = MemoryStorage::new();
    let missing = table("missing");
    assert!(storage.find(&find_all(&missing)).await.unwrap().is_empty());
    assert_eq!(
        storage
            .count(&CountRequest::new(missing.clone(), Criteria::empty()))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        storage
            .page(&PageRequest::new(
                find_all(&missing),
                Pageable::new(1, 5)
            ))
            .await
            .unwrap(),
        Page::empty(5)
    );
    assert!(!storage.exists(&missing, &Criteria::empty()).await.unwrap());
    assert_eq!(storage.insert_many(&missing, &[]).await.unwrap(), 0);
    let mut values = Row::new();
    values.insert("a".to_string(), Value::Int(1));
    assert_eq!(
        storage
            .update(&UpdateRequest::new(
                missing.clone(),
                Criteria::single(Condition::Expr(Expr::column_equals("a", 1i64))),
                values,
            ))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        storage
            .delete(&DeleteRequest::new(
                missing,
                Criteria::single(Condition::Expr(Expr::column_equals("a", 1i64)))
            ))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        storage.find_one(&find_all(&table("none"))).await.unwrap(),
        None
    );
    let mut session = storage.begin().await.unwrap();
    assert_eq!(
        session.find_one(&find_all(&table("none"))).await.unwrap(),
        None
    );
    assert_eq!(
        session
            .page(&PageRequest::new(find_all(&table("none")), Pageable::new(1, 2)))
            .await
            .unwrap(),
        Page::empty(2)
    );
    assert_eq!(
        session
            .count(&CountRequest::new(table("none"), Criteria::empty()))
            .await
            .unwrap(),
        0
    );
    assert!(!session.exists(&table("none"), &Criteria::empty()).await.unwrap());
    assert_eq!(session.find(&find_all(&table("none"))).await.unwrap().len(), 0);
    session
        .insert_many(&table("none"), &[row(&[("a", Value::Int(1))])])
        .await
        .unwrap();
    let mut values = Row::new();
    values.insert("a".to_string(), Value::Int(2));
    assert_eq!(
        session
            .update(&UpdateRequest::new(
                table("none"),
                Criteria::single(Condition::Expr(Expr::column_equals("a", 1i64))),
                values,
            ))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        session
            .delete(&DeleteRequest::new(
                table("none"),
                Criteria::single(Condition::Expr(Expr::column_equals("a", 2i64))),
            ))
            .await
            .unwrap(),
        1
    );
    session.commit().await.unwrap();
}

fn failing_literal() -> Literal {
    Literal::function(
        ng_storage::ComputedOp::Divide,
        vec![
            Literal::Value(Value::Int(1)),
            Literal::Value(Value::Int(0)),
        ],
    )
}

#[test]
fn aggregates_and_projections_propagate_evaluation_errors() {
    let rows = [item(1, "a", "1", "open"), item(2, "b", "2", "open")];
    let refs: Vec<&Row> = rows.iter().collect();
    let failing_column = SelectColumn::new(failing_literal());

    for aggregate in [
        Aggregate::CountDistinct,
        Aggregate::Sum,
        Aggregate::Avg,
        Aggregate::Max,
        Aggregate::Min,
    ] {
        assert!(aggregate_values(aggregate, &failing_column, &refs).is_err());
    }

    let projection = Selection::Columns(vec![failing_column.clone()]);
    assert!(project_rows(&refs, &projection).is_err());

    let grouped_key_error = Selection::Columns(vec![
        failing_column,
        SelectColumn::aggregated(Literal::column("score"), Aggregate::Sum, "total"),
    ]);
    assert!(project_rows(&refs, &grouped_key_error).is_err());

    let grouped_aggregate_error = Selection::Columns(vec![
        SelectColumn::column("status"),
        SelectColumn::aggregated(failing_literal(), Aggregate::Sum, "total"),
    ]);
    assert!(project_rows(&refs, &grouped_aggregate_error).is_err());
}

#[tokio::test]
async fn page_update_and_delete_propagate_evaluation_errors() {
    let mut store = store_with_spec();
    insert_rows(
        &mut store,
        &table("items"),
        &[item(1, "a", "1", "open"), item(2, "b", "2", "closed")],
    )
    .unwrap();

    let page_request = PageRequest::new(
        FindRequest::new(table("items")).columns(Selection::Columns(vec![
            SelectColumn::new(failing_literal()),
        ])),
        Pageable::new(1, 10),
    );
    assert!(page_rows(&store, &page_request).is_err());

    let bad_criteria = Criteria::single(Condition::Expr(Expr {
        left: Literal::column("name"),
        op: CriteriaOp::Eq,
        right: None,
    }));
    let mut values = Row::new();
    values.insert("status".to_string(), Value::String("x".into()));
    let update = UpdateRequest::new(table("items"), bad_criteria.clone(), values);
    assert!(update_rows(&mut store, &update).is_err());

    let delete = DeleteRequest::new(table("items"), bad_criteria);
    assert!(delete_rows(&mut store, &delete).is_err());
}

#[test]
fn tables_without_primary_key_allow_duplicate_rows() {
    let spec = TableSpec::new(
        table("plain"),
        vec![ColumnSpec::new("id_", ColumnType::BigInt)],
    );
    assert!(unique_constraints(&spec).is_empty());
    let mut store = MemoryStore::default();
    apply_schema(&mut store, &SchemaChange::create_table(spec)).unwrap();
    let row = row(&[("id_", Value::Int(1))]);
    insert_row(&mut store, &table("plain"), &row).unwrap();
    insert_row(&mut store, &table("plain"), &row).unwrap();
    assert_eq!(
        count_rows(&store, &CountRequest::new(table("plain"), Criteria::empty())).unwrap(),
        2
    );
}

#[test]
fn constraint_kind_returns_none_for_other_errors() {
    assert_eq!(constraint_kind(&StorageError::invalid_criteria("x")), None);
}
