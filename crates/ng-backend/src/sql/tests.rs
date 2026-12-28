use std::str::FromStr;

use bigdecimal::BigDecimal;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use indexmap::IndexMap;
use ng_model::{FactorType, Row, Value};
use ng_storage::{
    Aggregate, BackendKind, Capability, ColumnRef, ColumnSpec, ColumnType, ComputedLiteral,
    ComputedOp, Condition, Criteria, CriteriaOp, DeleteRequest, Expr, FindRequest,
    IndexSpec, Joint, JointOp, Literal, PageRequest, Pageable, QueryHint, RowLock, SchemaChange,
    SchemaDelta, SelectColumn, Selection, SortDirection, SortKey, StorageCapabilities, StorageError,
    TableRef, TableSpec, UpdateRequest,
};

use super::dialect::SqlDialect;
use super::mysql::MySqlDialect;
use super::postgres::PostgresDialect;
use super::statement::SqlStatement;

fn sample_find() -> FindRequest {
    FindRequest {
        table: TableRef::new("topic_orders"),
        selection: Selection::All,
        distinct: false,
        criteria: Criteria::single(Condition::Expr(Expr {
            left: Literal::column("status"),
            op: CriteriaOp::Like,
            right: Some(Literal::Value(Value::String("paid".to_string()))),
        })),
        sort: vec![SortKey {
            column: "amount".to_string(),
            direction: SortDirection::Desc,
        }],
        limit: Some(10),
        offset: Some(5),
        lock: None,
        hints: Vec::new(),
    }
}

#[test]
fn postgres_renders_find_with_like_sort_and_pagination() {
    let dialect = PostgresDialect::new();
    let statement = dialect.render_find(&sample_find()).unwrap();
    assert_eq!(
        statement.sql,
        "SELECT * FROM \"topic_orders\" WHERE (\"status\" ILIKE $1) ORDER BY \"amount\" DESC LIMIT 10 OFFSET 5"
    );
    assert_eq!(statement.params, vec![Value::String("%paid%".to_string())]);
}

#[test]
fn mysql_renders_find_with_like_sort_and_pagination() {
    let dialect = MySqlDialect::new();
    let statement = dialect.render_find(&sample_find()).unwrap();
    assert_eq!(
        statement.sql,
        "SELECT * FROM `topic_orders` WHERE (LOWER(`status`) LIKE LOWER(?)) ORDER BY `amount` DESC LIMIT 10 OFFSET 5"
    );
    assert_eq!(statement.params, vec![Value::String("%paid%".to_string())]);
}

#[test]
fn renders_insert_update_delete() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let table = TableRef::new("topic_orders");
    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(1));
    row.insert("name".to_string(), Value::String("a".to_string()));
    row.insert("note".to_string(), Value::Null);
    let insert = pg.render_insert(&table, &[row.clone()]).unwrap();
    assert_eq!(
        insert.sql,
        "INSERT INTO \"topic_orders\" (\"id_\", \"name\", \"note\") VALUES ($1, $2, NULL)"
    );
    assert_eq!(
        insert.params,
        vec![Value::Int(1), Value::String("a".into())]
    );

    let criteria = Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64)));
    let mut values = Row::new();
    values.insert("name".to_string(), Value::String("b".into()));
    let update = mysql
        .render_update(&UpdateRequest::new(table.clone(), criteria.clone(), values))
        .unwrap();
    assert_eq!(
        update.sql,
        "UPDATE `topic_orders` SET `name` = ? WHERE (`id_` = ?)"
    );
    assert_eq!(
        update.params,
        vec![Value::String("b".into()), Value::Int(1)]
    );

    let delete = pg
        .render_delete(&DeleteRequest::new(table.clone(), criteria))
        .unwrap();
    assert_eq!(
        delete.sql,
        "DELETE FROM \"topic_orders\" WHERE (\"id_\" = $1)"
    );
}

#[test]
fn rejects_update_and_delete_without_criteria() {
    let pg = PostgresDialect::new();
    let table = TableRef::new("topic_orders");
    let mut values = Row::new();
    values.insert("name".to_string(), Value::String("b".into()));
    assert!(
        pg.render_update(&UpdateRequest::new(
            table.clone(),
            Criteria::empty(),
            values
        ))
        .is_err()
    );
    assert!(
        pg.render_delete(&DeleteRequest::new(table.clone(), Criteria::empty()))
            .is_err()
    );
}

#[test]
fn renders_projection_with_alias_and_aggregate() {
    let dialect = PostgresDialect::new();
    let request =
        FindRequest::new(TableRef::new("topic_orders")).columns(Selection::Columns(vec![
            SelectColumn::column("status"),
            SelectColumn::aliased(Literal::column("amount"), "amount"),
        ]));
    let sql = dialect.render_find(&request).unwrap().sql;
    assert!(sql.contains("\"status\", \"amount\" AS \"amount\""));

    let request =
        FindRequest::new(TableRef::new("topic_orders")).columns(Selection::Columns(vec![
            SelectColumn::column("status"),
            SelectColumn::aggregated(
                Literal::column("amount"),
                ng_storage::Aggregate::Sum,
                "total",
            ),
        ]));
    let sql = dialect.render_find(&request).unwrap().sql;
    assert!(sql.contains("SUM(\"amount\") AS \"total\""));
    assert!(sql.contains("GROUP BY \"status\""));
}

#[test]
fn renders_lock_and_pagination_variants() {
    let pg = PostgresDialect::new();
    let request = sample_find()
        .limit(0)
        .offset(0)
        .lock(RowLock::ForUpdateSkipLocked);
    let mut request = request;
    request.limit = None;
    request.offset = Some(3);
    let statement = pg.render_find(&request).unwrap();
    assert!(statement.sql.ends_with("OFFSET 3 FOR UPDATE SKIP LOCKED"));

    let mysql = MySqlDialect::new();
    let statement = mysql.render_find(&request).unwrap();
    assert!(
        statement
            .sql
            .ends_with("LIMIT 18446744073709551615 OFFSET 3 FOR UPDATE SKIP LOCKED")
    );
}

#[test]
fn renders_postgres_and_mysql_create_table_scripts() {
    let spec = TableSpec::new(
        TableRef::new("topic_orders"),
        vec![
            ColumnSpec::new("id_", ColumnType::BigInt).not_null(),
            ColumnSpec::new(
                "amount",
                ColumnType::Factor {
                    factor_type: FactorType::Number,
                    precision: None,
                },
            ),
            ColumnSpec::new("data_", ColumnType::Json),
        ],
    )
    .primary_key(vec!["id_".to_string()])
    .indexes(vec![IndexSpec::new(
        Some("i_topic_orders_tenant".to_string()),
        vec!["tenant_id_".to_string()],
        false,
    )]);
    let pg = PostgresDialect::new()
        .render_schema(&SchemaChange::create_table(spec.clone()))
        .unwrap();
    assert_eq!(pg.len(), 2);
    assert!(pg[0].sql.contains("DECIMAL(32,6)"));
    assert!(
        pg[0]
            .sql
            .contains("CONSTRAINT \"pk_topic_orders\" PRIMARY KEY (\"id_\")")
    );
    assert_eq!(
        pg[1].sql,
        "CREATE INDEX \"i_topic_orders_tenant\" ON \"topic_orders\" (\"tenant_id_\")"
    );
    let mysql = MySqlDialect::new()
        .render_schema(&SchemaChange::create_table(spec))
        .unwrap();
    assert_eq!(mysql.len(), 1);
    assert!(mysql[0].sql.contains("`amount` DECIMAL(32,6)"));
    assert!(
        mysql[0]
            .sql
            .contains("INDEX `i_topic_orders_tenant` (`tenant_id_`)")
    );
}

#[test]
fn renders_page_count_and_exists() {
    let pg = PostgresDialect::new();
    let request = PageRequest::new(
        FindRequest::new(TableRef::new("topic_orders")).criteria(Criteria::single(
            Condition::Expr(Expr::column_equals("id_", 1i64)),
        )),
        Pageable::new(1, 10),
    );
    let count = pg.render_page_count(&request).unwrap();
    assert_eq!(
        count.sql,
        "SELECT COUNT(*) AS __ng_count FROM \"topic_orders\" WHERE (\"id_\" = $1)"
    );
    let exists = pg
        .render_exists(
            &TableRef::new("topic_orders"),
            &Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
            &[],
        )
        .unwrap();
    assert_eq!(
        exists.sql,
        "SELECT 1 FROM \"topic_orders\" WHERE (\"id_\" = $1) LIMIT 1"
    );
}

#[test]
fn renders_computed_expression() {
    let pg = PostgresDialect::new();
    let request = FindRequest::new(TableRef::new("topic_orders")).criteria(Criteria::single(
        Condition::Expr(Expr {
            left: Literal::function(
                ng_storage::ComputedOp::YearOf,
                vec![Literal::column("created_at")],
            ),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(2026))),
        }),
    ));
    let statement = pg.render_find(&request).unwrap();
    assert!(statement.sql.contains("year(\"created_at\") = $1"));
    let mysql = MySqlDialect::new().render_find(&request).unwrap();
    assert!(mysql.sql.contains("YEAR(`created_at`) = ?"));
}

#[test]
fn renders_hints_for_mysql_only() {
    let request = FindRequest::new(TableRef::new("topic_orders"))
        .hints(vec![ng_storage::QueryHint::max_execution_time_ms(500)]);
    let mysql = MySqlDialect::new().render_find(&request).unwrap();
    assert!(
        mysql
            .sql
            .starts_with("SELECT /*+ MAX_EXECUTION_TIME(500) */ *")
    );
    assert!(PostgresDialect::new().render_find(&request).is_err());
}

#[test]
fn golden_sql_queries_match_fixture() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../../../../tests/golden/sql_queries.json")).unwrap();
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let table = TableRef::new("topic_orders");
    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(1));
    row.insert("name".to_string(), Value::String("a".to_string()));
    row.insert("note".to_string(), Value::Null);
    let criteria = Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64)));
    let mut values = Row::new();
    values.insert("name".to_string(), Value::String("b".to_string()));

    let cases = [
        (
            "postgres_find_like",
            pg.render_find(&sample_find()).unwrap(),
        ),
        (
            "mysql_find_like",
            mysql.render_find(&sample_find()).unwrap(),
        ),
        (
            "postgres_insert",
            pg.render_insert(&table, &[row.clone()]).unwrap(),
        ),
        ("mysql_insert", mysql.render_insert(&table, &[row]).unwrap()),
        (
            "postgres_update",
            pg.render_update(&UpdateRequest::new(
                table.clone(),
                criteria.clone(),
                values.clone(),
            ))
            .unwrap(),
        ),
        (
            "mysql_update",
            mysql
                .render_update(&UpdateRequest::new(table.clone(), criteria.clone(), values))
                .unwrap(),
        ),
        (
            "postgres_delete",
            pg.render_delete(&DeleteRequest::new(table.clone(), criteria.clone()))
                .unwrap(),
        ),
        (
            "mysql_delete",
            mysql
                .render_delete(&DeleteRequest::new(table, criteria))
                .unwrap(),
        ),
    ];
    for (name, statement) in cases {
        let expected = fixture.get(name).unwrap();
        assert_eq!(statement.sql, expected["sql"].as_str().unwrap(), "case {name}");
        assert_eq!(serde_json::to_value(&statement.params).unwrap(), expected["params"], "case {name}");
    }
}

fn date() -> NaiveDate {
    NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()
}

fn time() -> NaiveTime {
    NaiveTime::from_hms_opt(10, 20, 30).unwrap()
}

fn date_time() -> NaiveDateTime {
    date().and_hms_opt(10, 20, 30).unwrap()
}

fn decimal(text: &str) -> Value {
    Value::Decimal(BigDecimal::from_str(text).unwrap())
}

fn json_literal() -> (Value, Value) {
    let mut object = IndexMap::new();
    object.insert("k".to_string(), Value::String("v".to_string()));
    (Value::Object(object), Value::Array(vec![Value::Int(1), Value::Null]))
}

#[test]
fn renders_count_exists_and_namespaced_tables() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let table = TableRef::qualified("app", "orders");
    let criteria = Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64)));

    let count = pg.render_count(&table, &criteria, &[]).unwrap();
    assert_eq!(
        count.sql,
        "SELECT COUNT(*) AS __ng_count FROM \"app\".\"orders\" WHERE (\"id_\" = $1)"
    );
    assert_eq!(count.params, vec![Value::Int(1)]);

    let count = mysql
        .render_count(
            &table,
            &Criteria::empty(),
            &[QueryHint::max_execution_time_ms(25)],
        )
        .unwrap();
    assert_eq!(
        count.sql,
        "SELECT /*+ MAX_EXECUTION_TIME(25) */ COUNT(*) AS __ng_count FROM `app`.`orders`"
    );

    let exists = pg.render_exists(&table, &criteria, &[]).unwrap();
    assert_eq!(
        exists.sql,
        "SELECT 1 FROM \"app\".\"orders\" WHERE (\"id_\" = $1) LIMIT 1"
    );
    let exists = mysql.render_exists(&TableRef::new("orders"), &Criteria::empty(), &[]).unwrap();
    assert_eq!(exists.sql, "SELECT 1 FROM `orders` LIMIT 1");
}

#[test]
fn renders_page_count_for_distinct_and_projections() {
    let pg = PostgresDialect::new();
    let table = TableRef::new("orders");
    let distinct = PageRequest::new(
        FindRequest::new(table.clone())
            .distinct(true)
            .criteria(Criteria::single(Condition::Expr(Expr::column_equals("a", 1i64))))
            .sort(vec![SortKey::desc("a")])
            .limit(5)
            .offset(10)
            .lock(RowLock::ForUpdate),
        Pageable::new(1, 10),
    );
    let statement = pg.render_page_count(&distinct).unwrap();
    assert_eq!(
        statement.sql,
        "SELECT COUNT(*) AS __ng_count FROM (SELECT DISTINCT * FROM \"orders\" WHERE (\"a\" = $1)) AS __ng_count_sub"
    );

    let projected = PageRequest::new(
        FindRequest::new(table)
            .columns(Selection::Columns(vec![SelectColumn::column("a")]))
            .limit(2),
        Pageable::new(1, 10),
    );
    let statement = PostgresDialect::new().render_page_count(&projected).unwrap();
    assert_eq!(
        statement.sql,
        "SELECT COUNT(*) AS __ng_count FROM (SELECT \"a\" FROM \"orders\") AS __ng_count_sub"
    );
}

#[test]
fn insert_renders_all_assignment_values_and_validates_rows() {
    let pg = PostgresDialect::new();
    let table = TableRef::new("items");
    let (object, array) = json_literal();
    let mut row = Row::new();
    row.insert("null_".to_string(), Value::Null);
    row.insert("bool_".to_string(), Value::Bool(true));
    row.insert("int_".to_string(), Value::Int(7));
    row.insert("dec_".to_string(), decimal("1.50"));
    row.insert("str_".to_string(), Value::String("a".to_string()));
    row.insert("date_".to_string(), Value::Date(date()));
    row.insert("time_".to_string(), Value::Time(time()));
    row.insert("dt_".to_string(), Value::DateTime(date_time()));
    row.insert("obj_".to_string(), object);
    row.insert("arr_".to_string(), array);
    let statement = pg.render_insert(&table, &[row.clone()]).unwrap();
    assert_eq!(
        statement.sql,
        "INSERT INTO \"items\" (\"null_\", \"bool_\", \"int_\", \"dec_\", \"str_\", \"date_\", \"time_\", \"dt_\", \"obj_\", \"arr_\") VALUES (NULL, $1, $2, $3, $4, $5, $6, $7, $8, $9)"
    );
    assert_eq!(
        statement.params,
        vec![
            Value::Bool(true),
            Value::Int(7),
            decimal("1.50"),
            Value::String("a".to_string()),
            Value::Date(date()),
            Value::Time(time()),
            Value::DateTime(date_time()),
            row.get("obj_").unwrap().clone(),
            row.get("arr_").unwrap().clone(),
        ]
    );

    let mut second = Row::new();
    second.insert("str_".to_string(), Value::Null);
    second.insert("arr_".to_string(), Value::Array(Vec::new()));
    let mut first = Row::new();
    first.insert("str_".to_string(), Value::String("x".to_string()));
    first.insert("arr_".to_string(), Value::Null);
    let statement = pg.render_insert(&table, &[first, second]).unwrap();
    assert_eq!(
        statement.sql,
        "INSERT INTO \"items\" (\"str_\", \"arr_\") VALUES ($1, NULL), (NULL, $2)"
    );
    assert_eq!(
        statement.params,
        vec![
            Value::String("x".to_string()),
            Value::Array(Vec::new())
        ]
    );

    let error = pg.render_insert(&table, &[]).unwrap_err();
    assert_eq!(
        error,
        StorageError::invalid_criteria("insert requires at least one row")
    );
    let error = pg.render_insert(&table, &[Row::new()]).unwrap_err();
    assert_eq!(
        error,
        StorageError::invalid_criteria("insert row must have at least one column")
    );
    let mut mismatched = Row::new();
    mismatched.insert("other".to_string(), Value::Int(1));
    let error = pg
        .render_insert(
            &table,
            &[
                {
                    let mut r = Row::new();
                    r.insert("id_".to_string(), Value::Int(1));
                    r
                },
                mismatched,
            ],
        )
        .unwrap_err();
    assert_eq!(
        error,
        StorageError::invalid_criteria("all inserted rows must have the same columns")
    );
}

#[test]
fn criteria_renders_operators_joints_and_literals() {
    let pg = PostgresDialect::new();
    let table = TableRef::new("items");

    let empty_and = FindRequest::new(table.clone())
        .criteria(Criteria::single(Condition::Joint(Joint::and(Vec::new()))));
    assert!(
        pg.render_find(&empty_and)
            .unwrap()
            .sql
            .contains("WHERE (1 = 1)")
    );
    let empty_or = FindRequest::new(table.clone())
        .criteria(Criteria::single(Condition::Joint(Joint::or(Vec::new()))));
    assert!(
        pg.render_find(&empty_or)
            .unwrap()
            .sql
            .contains("WHERE (1 = 0)")
    );

    let joint = Joint::and(vec![
        Condition::Expr(Expr::column_equals("a", 1i64)),
        Condition::Joint(Joint::or(vec![
            Condition::Expr(Expr::column_equals("b", 2i64)),
            Condition::Expr(Expr::column_equals("c", 3i64)),
        ])),
    ]);
    let request = FindRequest::new(table.clone()).criteria(Criteria::new(vec![
        Condition::Expr(Expr::column_equals("x", 0i64)),
        Condition::Joint(joint),
    ]));
    let statement = pg.render_find(&request).unwrap();
    assert_eq!(
        statement.sql,
        "SELECT * FROM \"items\" WHERE ((\"x\" = $1)) AND ((((\"a\" = $2)) AND ((((\"b\" = $3)) OR ((\"c\" = $4))))))"
    );

    for op in [
        CriteriaOp::IsEmpty,
        CriteriaOp::IsNotEmpty,
        CriteriaOp::IsBlank,
        CriteriaOp::IsNotBlank,
    ] {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: Literal::column("name"),
                op,
                right: None,
            }),
        ));
        let sql = pg.render_find(&request).unwrap().sql;
        assert!(sql.contains("\"name\""), "op {op:?}");
    }

    let request = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr {
            left: Literal::qualified_column("t", "name"),
            op: CriteriaOp::Eq,
            right: Some(Literal::qualified_column(" ", "other")),
        },
    )));
    assert!(
        pg.render_find(&request)
            .unwrap()
            .sql
            .contains("(\"t\".\"name\" = \"other\")")
    );
}

#[test]
fn criteria_in_and_like_handle_every_literal_shape() {
    let pg = PostgresDialect::new();
    let table = TableRef::new("items");

    let in_values = [
        (
            Literal::List(vec![Literal::Value(Value::Int(1)), Literal::Value(Value::Int(2))]),
            2,
            false,
        ),
        (Literal::Value(Value::Array(vec![Value::String("a".into())])), 1, false),
        (
            Literal::Value(Value::String(" a, b , ,c ".into())),
            3,
            false,
        ),
        (Literal::Value(Value::Null), 0, true),
        (Literal::Value(Value::Int(9)), 1, false),
        (Literal::column("other"), 0, false),
        (
            Literal::Computed(ComputedLiteral::function(
                ComputedOp::YearOf,
                vec![Literal::column("d")],
            )),
            0,
            false,
        ),
    ];
    for (literal, expected_params, empty_values) in in_values {
        for op in [CriteriaOp::In, CriteriaOp::NotIn] {
            let request = FindRequest::new(table.clone()).criteria(Criteria::single(
                Condition::Expr(Expr {
                    left: Literal::column("id_"),
                    op,
                    right: Some(literal.clone()),
                }),
            ));
            let statement = pg.render_find(&request).unwrap();
            assert_eq!(statement.params.len(), expected_params, "literal {literal:?}");
            if empty_values {
                let expected = if op == CriteriaOp::In {
                    "(1 = 0)"
                } else {
                    "(1 = 1)"
                };
                assert!(statement.sql.contains(expected), "{}", statement.sql);
            }
        }
    }

    let request = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr {
            left: Literal::column("status"),
            op: CriteriaOp::Like,
            right: Some(Literal::Value(Value::String("paid".into()))),
        },
    )));
    assert_eq!(
        pg.render_find(&request).unwrap().params,
        vec![Value::String("%paid%".into())]
    );

    for (right, expected) in [
        (Literal::Value(Value::Null), "%%".to_string()),
        (Literal::Value(Value::Int(12)), "%12%".to_string()),
    ] {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: Literal::column("status"),
                op: CriteriaOp::Like,
                right: Some(right),
            }),
        ));
        let statement = pg.render_find(&request).unwrap();
        assert_eq!(statement.params, vec![Value::String(expected)]);
    }

    let request = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr {
            left: Literal::column("status"),
            op: CriteriaOp::NotLike,
            right: Some(Literal::column("pattern")),
        },
    )));
    let statement = pg.render_find(&request).unwrap();
    assert!(statement.sql.contains("NOT ILIKE"));
    assert!(statement.sql.contains("CONCAT('%', \"pattern\", '%')"));

    let request = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr {
            left: Literal::column("n"),
            op: CriteriaOp::Lt,
            right: Some(Literal::Value(Value::Null)),
        },
    )));
    assert!(
        pg.render_find(&request)
            .unwrap()
            .sql
            .contains("(\"n\" = NULL)")
    );
}

#[test]
fn criteria_comparison_and_error_cases() {
    let pg = PostgresDialect::new();
    let table = TableRef::new("items");

    let cases = [
        (CriteriaOp::Eq, "="),
        (CriteriaOp::Ne, "<>"),
        (CriteriaOp::Lt, "<"),
        (CriteriaOp::Le, "<="),
        (CriteriaOp::Gt, ">"),
        (CriteriaOp::Ge, ">="),
    ];
    for (op, operator) in cases {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: Literal::column("n"),
                op,
                right: Some(Literal::Value(Value::Int(3))),
            }),
        ));
        let sql = pg.render_find(&request).unwrap().sql;
        assert!(sql.contains(&format!("(\"n\" {operator} $1)")), "{sql}");
    }

    let eq_null = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr {
            left: Literal::column("n"),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Null)),
        },
    )));
    assert!(
        pg.render_find(&eq_null)
            .unwrap()
            .sql
            .contains("(\"n\" IS NULL)")
    );
    let ne_null = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr {
            left: Literal::column("n"),
            op: CriteriaOp::Ne,
            right: Some(Literal::Value(Value::Null)),
        },
    )));
    assert!(
        pg.render_find(&ne_null)
            .unwrap()
            .sql
            .contains("(\"n\" IS NOT NULL)")
    );

    for (op, message) in [
        (CriteriaOp::Eq, "comparison operator requires right operand"),
        (CriteriaOp::In, "in operator requires right operand"),
        (CriteriaOp::Like, "like operator requires right operand"),
    ] {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: Literal::column("n"),
                op,
                right: None,
            }),
        ));
        assert_eq!(
            pg.render_find(&request).unwrap_err(),
            StorageError::invalid_criteria(message)
        );
    }

    let list_left = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr {
            left: Literal::List(vec![Literal::Value(Value::Int(1))]),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        },
    )));
    assert_eq!(
        pg.render_find(&list_left).unwrap_err(),
        StorageError::invalid_criteria(
            "list literal is only supported as right operand of in/not-in"
        )
    );
}

#[test]
fn computed_functions_render_all_operations() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let table = TableRef::new("items");
    let col = || Literal::column("d");
    let int = || Literal::Value(Value::Int(2));
    let string = || Literal::Value(Value::String("x".into()));

    type ComputedCase = (ComputedOp, Vec<Literal>, Vec<Literal>, &'static str, &'static str);
    let cases: Vec<ComputedCase> = vec![
        (ComputedOp::Add, vec![col(), int(), int()], vec![col(), int(), int()], "CAST(\"d\" AS DECIMAL)", "CONVERT(`d`, DECIMAL(32, 6))"),
        (ComputedOp::Subtract, vec![col(), int(), int()], vec![col(), int(), int()], " - ", " - "),
        (ComputedOp::Multiply, vec![col(), int()], vec![col(), int()], " * ", " * "),
        (ComputedOp::Divide, vec![col(), int()], vec![col(), int()], " / ", " / "),
        (ComputedOp::Modulus, vec![col(), int()], vec![col(), int()], " % ", " % "),
        (ComputedOp::YearOf, vec![col()], vec![col()], "year(\"d\")", "YEAR(`d`)"),
        (ComputedOp::HalfYearOf, vec![col()], vec![col()], "CASE WHEN month(\"d\") <= 6", "CASE WHEN MONTH(`d`) <= 6"),
        (ComputedOp::QuarterOf, vec![col()], vec![col()], "quarter(\"d\")", "QUARTER(`d`)"),
        (ComputedOp::MonthOf, vec![col()], vec![col()], "month(\"d\")", "MONTH(`d`)"),
        (ComputedOp::WeekOfYear, vec![col()], vec![col()], "week(\"d\")", "WEEK(`d`, 0)"),
        (ComputedOp::WeekOfMonth, vec![col()], vec![col()], "weekofmonth(\"d\")", "weekofmonth(`d`)"),
        (ComputedOp::DayOfMonth, vec![col()], vec![col()], "day(\"d\")", "DAY(`d`)"),
        (ComputedOp::DayOfWeek, vec![col()], vec![col()], "weekday(\"d\")", "(WEEKDAY(`d`) + 1) % 7 + 1)"),
        (ComputedOp::Concat, vec![col(), string()], vec![col(), string()], "CONCAT(\"d\", $1)", "CONCAT(`d`, ?)"),
        (ComputedOp::YearDiff, vec![col(), col()], vec![col(), col()], "yeardiff(\"d\", \"d\")", "yeardiff(`d`, `d`)"),
        (ComputedOp::MonthDiff, vec![col(), col()], vec![col(), col()], "monthdiff(\"d\", \"d\")", "monthdiff(`d`, `d`)"),
        (ComputedOp::DayDiff, vec![col(), col()], vec![col(), col()], "datediff(\"d\", \"d\")", "datediff(`d`, `d`)"),
        (ComputedOp::MoveDate, vec![col(), int()], vec![col(), int()], "movedate(\"d\", $1)", "movedate(`d`, ?)"),
        (ComputedOp::FormatDate, vec![col(), string()], vec![col(), string()], "to_char(\"d\", $1)", "DATE_FORMAT(`d`, ?)"),
        (ComputedOp::CharLength, vec![col()], vec![col()], "length(coalesce(\"d\", ''))", "CHAR_LENGTH(IFNULL(`d`, ''))"),
    ];
    for (op, pg_args, mysql_args, pg_expected, mysql_expected) in cases {
        for (dialect, args, expected) in [
            (&pg as &dyn SqlDialect, pg_args, pg_expected),
            (&mysql as &dyn SqlDialect, mysql_args, mysql_expected),
        ] {
            let request = FindRequest::new(table.clone()).criteria(Criteria::single(
                Condition::Expr(Expr {
                    left: Literal::function(op, args),
                    op: CriteriaOp::Eq,
                    right: Some(Literal::Value(Value::Int(1))),
                }),
            ));
            let sql = dialect.render_find(&request).unwrap().sql;
            assert!(sql.contains(expected), "op {op:?}: {sql}");
        }
    }

    for op in [
        ComputedOp::Add,
        ComputedOp::Subtract,
        ComputedOp::Multiply,
        ComputedOp::Divide,
        ComputedOp::Modulus,
        ComputedOp::YearOf,
        ComputedOp::YearDiff,
        ComputedOp::FormatDate,
        ComputedOp::CharLength,
    ] {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: Literal::function(op, vec![]),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(1))),
            }),
        ));
        assert!(pg.render_find(&request).is_err(), "pg op {op:?}");
        assert!(mysql.render_find(&request).is_err(), "mysql op {op:?}");
    }
    let one_arg = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr {
            left: Literal::function(ComputedOp::Modulus, vec![col()]),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        },
    )));
    assert!(pg.render_find(&one_arg).is_err());
}

#[test]
fn computed_format_date_and_case_then_variants() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let table = TableRef::new("items");

    let pattern = "YyMDhHmsWwBbp!";
    let request = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr {
            left: Literal::function(
                ComputedOp::FormatDate,
                vec![
                    Literal::column("created_at"),
                    Literal::Value(Value::String(pattern.into())),
                ],
            ),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::String("x".into()))),
        },
    )));
    let pg_stmt = pg.render_find(&request).unwrap();
    assert_eq!(
        pg_stmt.params[0],
        Value::String("YYYYYYMMDDHH24HHMISSFMDayDyFMMonthMonPM!".into())
    );
    assert!(pg_stmt.sql.contains("to_char(\"created_at\", $1)"));
    let mysql_stmt = mysql.render_find(&request).unwrap();
    assert_eq!(
        mysql_stmt.params[0],
        Value::String("%Y%y%m%d%H%h%i%S%W%a%M%b%p!".into())
    );
    assert!(mysql_stmt.sql.contains("DATE_FORMAT(`created_at`, ?)"));

    let non_string = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr {
            left: Literal::function(
                ComputedOp::FormatDate,
                vec![
                    Literal::column("created_at"),
                    Literal::Value(Value::Int(2026)),
                ],
            ),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        },
    )));
    assert_eq!(
        pg.render_find(&non_string).unwrap().params[0],
        Value::String("2026".into())
    );

    let computed_pattern = FindRequest::new(table.clone()).criteria(Criteria::single(
        Condition::Expr(Expr {
            left: Literal::function(
                ComputedOp::FormatDate,
                vec![Literal::column("created_at"), Literal::column("fmt")],
            ),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        }),
    ));
    let statement = pg.render_find(&computed_pattern).unwrap();
    assert!(statement.sql.contains("to_char(\"created_at\", $1)"));
    assert_eq!(
        statement.params,
        vec![Value::String("CAST(\"fmt\" AS TEXT)".into()), Value::Int(1)]
    );

    let case = Literal::Computed(ComputedLiteral::CaseThen {
        branches: vec![(
            Condition::Expr(Expr::column_equals("status", "open")),
            Literal::Value(Value::Int(1)),
        )],
        otherwise: Some(Box::new(Literal::Value(Value::Int(0)))),
    });
    let request = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr {
            left: case,
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        },
    )));
    let sql = pg.render_find(&request).unwrap().sql;
    assert!(sql.contains("CASE WHEN (\"status\" = $1) THEN $2 ELSE $3 END"));

    let case_no_else = Literal::Computed(ComputedLiteral::CaseThen {
        branches: vec![(
            Condition::Expr(Expr::column_equals("status", "open")),
            Literal::column("v"),
        )],
        otherwise: None,
    });
    let request = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr {
            left: case_no_else,
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        },
    )));
    let sql = pg.render_find(&request).unwrap().sql;
    assert!(sql.contains("CASE WHEN (\"status\" = $1) THEN \"v\" END"));
    assert!(!sql.contains(" ELSE "));
}

#[test]
fn aggregates_aliases_and_projection_validation() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let table = TableRef::new("items");

    for (aggregate, pg_expected, mysql_expected) in [
        (Aggregate::Count, "COUNT(1) AS \"n\"", "COUNT(1) AS `n`"),
        (Aggregate::CountDistinct, "COUNT(DISTINCT \"v\") AS \"n\"", "COUNT(DISTINCT `v`) AS `n`"),
        (Aggregate::Sum, "SUM(\"v\") AS \"n\"", "SUM(`v`) AS `n`"),
        (Aggregate::Avg, "AVG(\"v\") AS \"n\"", "AVG(`v`) AS `n`"),
        (Aggregate::Max, "MAX(\"v\") AS \"n\"", "MAX(`v`) AS `n`"),
        (Aggregate::Min, "MIN(\"v\") AS \"n\"", "MIN(`v`) AS `n`"),
    ] {
        let request = FindRequest::new(table.clone()).columns(Selection::Columns(vec![
            SelectColumn::aggregated(Literal::column("v"), aggregate, "n"),
        ]));
        let sql = pg.render_find(&request).unwrap().sql;
        assert!(sql.contains(pg_expected), "{sql}");
        let sql = mysql.render_find(&request).unwrap().sql;
        assert!(sql.contains(mysql_expected), "{sql}");
    }

    let request = FindRequest::new(table.clone()).columns(Selection::Columns(vec![
        SelectColumn {
            expression: Literal::column("g"),
            alias: Some("  ".into()),
            aggregate: None,
        },
        SelectColumn {
            expression: Literal::function(
                ComputedOp::YearOf,
                vec![Literal::column("created_at")],
            ),
            alias: None,
            aggregate: None,
        },
    ]));
    let sql = pg.render_find(&request).unwrap().sql;
    assert_eq!(
        sql,
        "SELECT \"g\", year(\"created_at\") FROM \"items\""
    );

    let empty = FindRequest::new(table.clone()).columns(Selection::Columns(Vec::new()));
    assert_eq!(
        pg.render_find(&empty).unwrap_err(),
        StorageError::invalid_criteria("projection requires at least one column")
    );
}

#[test]
fn sort_pagination_lock_and_hints_variants() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let table = TableRef::new("items");

    let request = FindRequest::new(table.clone()).sort(vec![
        SortKey {
            column: "a".into(),
            direction: SortDirection::Asc,
        },
        SortKey {
            column: "b".into(),
            direction: SortDirection::Desc,
        },
    ]);
    assert_eq!(
        pg.render_find(&request).unwrap().sql,
        "SELECT * FROM \"items\" ORDER BY \"a\" ASC, \"b\" DESC"
    );

    for (lock, expected) in [
        (RowLock::ForUpdate, "FOR UPDATE"),
        (RowLock::ForUpdateNoWait, "FOR UPDATE NOWAIT"),
        (RowLock::ForUpdateSkipLocked, "FOR UPDATE SKIP LOCKED"),
    ] {
        let request = FindRequest::new(table.clone()).lock(lock);
        assert!(
            pg.render_find(&request)
                .unwrap()
                .sql
                .ends_with(expected)
        );
        assert!(
            mysql
                .render_find(&request)
                .unwrap()
                .sql
                .ends_with(expected)
        );
    }

    for (limit, offset, pg_expected, mysql_expected) in [
        (Some(5), Some(2), "LIMIT 5 OFFSET 2", "LIMIT 5 OFFSET 2"),
        (Some(5), None, "LIMIT 5", "LIMIT 5"),
        (
            None,
            Some(2),
            "OFFSET 2",
            "LIMIT 18446744073709551615 OFFSET 2",
        ),
        (None, None, "", ""),
    ] {
        assert_eq!(pg.pagination_clause(limit, offset), pg_expected);
        assert_eq!(mysql.pagination_clause(limit, offset), mysql_expected);
    }

    let hints = vec![
        QueryHint::max_execution_time_ms(100),
        QueryHint::read_only(),
        QueryHint::lock_timeout_ms(1500),
        QueryHint::Custom {
            name: "IDX".into(),
            value: "1".into(),
        },
    ];
    let request = FindRequest::new(table.clone()).hints(hints.clone());
    assert_eq!(
        mysql.render_find(&request).unwrap().sql,
        "SELECT /*+ MAX_EXECUTION_TIME(100) SET_VAR(transaction_read_only=1) SET_VAR(lock_wait_timeout=1) IDX(1) */ * FROM `items`"
    );
    let count = mysql.render_count(&table, &Criteria::empty(), &hints).unwrap();
    assert!(count.sql.starts_with("SELECT /*+ MAX_EXECUTION_TIME(100)"));
    let exists = mysql.render_exists(&table, &Criteria::empty(), &hints).unwrap();
    assert!(exists.sql.starts_with("SELECT /*+ MAX_EXECUTION_TIME(100)"));
    let mut values = Row::new();
    values.insert("v".into(), Value::Int(1));
    let update = mysql
        .render_update(&UpdateRequest {
            table: table.clone(),
            criteria: Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
            values,
            hints: hints.clone(),
        })
        .unwrap();
    assert!(update.sql.starts_with("UPDATE /*+ MAX_EXECUTION_TIME(100)"));
    let delete = mysql
        .render_delete(&DeleteRequest {
            table: table.clone(),
            criteria: Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
            hints: hints.clone(),
        })
        .unwrap();
    assert!(delete.sql.starts_with("DELETE FROM /*+ MAX_EXECUTION_TIME(100)"));

    let invalid_hint = FindRequest::new(table)
        .hints(vec![QueryHint::Custom {
            name: "bad-name".into(),
            value: "1".into(),
        }]);
    assert_eq!(
        mysql.render_find(&invalid_hint).unwrap_err(),
        StorageError::invalid_criteria("invalid hint name[bad-name]")
    );
    assert_eq!(mysql.hint_prefix(&[]).unwrap(), "");
    assert_eq!(pg.hint_prefix(&[]).unwrap(), "");
    assert_eq!(
        pg.hint_prefix(&[QueryHint::read_only()]).unwrap_err(),
        StorageError::unsupported(BackendKind::PostgreSql, Capability::QueryHints)
    );
}

#[test]
fn date_format_translation_maps_every_token() {
    let input = "YyMDhHmsWwBbp?";
    assert_eq!(
        PostgresDialect::new().translate_date_format(input),
        "YYYYYYMMDDHH24HHMISSFMDayDyFMMonthMonPM?"
    );
    assert_eq!(
        MySqlDialect::new().translate_date_format(input),
        "%Y%y%m%d%H%h%i%S%W%a%M%b%p?"
    );
}

#[test]
fn schema_create_table_covers_column_and_factor_types() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let table = TableRef::qualified("app", "items");

    let column_types = vec![
        ("big", ColumnType::BigInt, "BIGINT", "BIGINT"),
        ("int", ColumnType::Integer, "INTEGER", "INT"),
        ("small", ColumnType::SmallInt, "SMALLINT", "SMALLINT"),
        ("flag", ColumnType::Boolean, "BOOLEAN", "TINYINT"),
        (
            "dec_default",
            ColumnType::Decimal {
                precision: None,
                scale: None,
            },
            "DECIMAL(32,6)",
            "DECIMAL(32,6)",
        ),
        (
            "dec",
            ColumnType::Decimal {
                precision: Some(10),
                scale: Some(2),
            },
            "DECIMAL(10,2)",
            "DECIMAL(10,2)",
        ),
        (
            "vc_default",
            ColumnType::VarChar { length: None },
            "VARCHAR(255)",
            "VARCHAR(255)",
        ),
        ("vc", ColumnType::varchar(64), "VARCHAR(64)", "VARCHAR(64)"),
        ("text", ColumnType::Text, "TEXT", "TEXT"),
        ("date", ColumnType::Date, "DATE", "DATE"),
        ("time", ColumnType::Time, "TIME", "TIME"),
        ("ts", ColumnType::DateTime, "TIMESTAMP", "DATETIME"),
        ("json", ColumnType::Json, "JSON", "JSON"),
    ];
    let columns: Vec<ColumnSpec> = column_types
        .iter()
        .map(|(name, data_type, _, _)| ColumnSpec::new(*name, data_type.clone()))
        .collect();
    let spec = TableSpec::new(table.clone(), columns);
    let pg_sql = &pg
        .render_schema(&SchemaChange::create_table(spec.clone()))
        .unwrap()[0]
        .sql;
    let mysql_sql = &mysql
        .render_schema(&SchemaChange::create_table(spec))
        .unwrap()[0]
        .sql;
    for (name, _, pg_type, mysql_type) in column_types {
        assert!(pg_sql.contains(&format!("\"{name}\" {pg_type}")), "{name}: {pg_sql}");
        assert!(mysql_sql.contains(&format!("`{name}` {mysql_type}")), "{name}: {mysql_sql}");
    }
}

#[test]
fn schema_create_table_covers_every_factor_type_and_precision() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();

    let factors = [
        (FactorType::Sequence, "BIGINT", "BIGINT"),
        (FactorType::Number, "DECIMAL(32,6)", "DECIMAL(32,6)"),
        (FactorType::Unsigned, "DECIMAL(32,6)", "DECIMAL(32,6)"),
        (FactorType::Text, "VARCHAR(255)", "VARCHAR(255)"),
        (FactorType::Address, "VARCHAR(1024)", "TEXT"),
        (FactorType::Continent, "VARCHAR(10)", "VARCHAR(10)"),
        (FactorType::Region, "VARCHAR(10)", "VARCHAR(10)"),
        (FactorType::Country, "VARCHAR(10)", "VARCHAR(10)"),
        (FactorType::Province, "VARCHAR(10)", "VARCHAR(10)"),
        (FactorType::City, "VARCHAR(10)", "VARCHAR(10)"),
        (FactorType::District, "VARCHAR(255)", "VARCHAR(255)"),
        (FactorType::Road, "VARCHAR(255)", "VARCHAR(255)"),
        (FactorType::Community, "VARCHAR(100)", "VARCHAR(100)"),
        (FactorType::Floor, "SMALLINT", "SMALLINT"),
        (FactorType::ResidenceType, "VARCHAR(10)", "VARCHAR(10)"),
        (FactorType::ResidentialArea, "DECIMAL(10,2)", "DECIMAL(10,2)"),
        (FactorType::Email, "VARCHAR(100)", "VARCHAR(100)"),
        (FactorType::Phone, "VARCHAR(50)", "VARCHAR(50)"),
        (FactorType::Mobile, "VARCHAR(50)", "VARCHAR(50)"),
        (FactorType::Fax, "VARCHAR(50)", "VARCHAR(50)"),
        (FactorType::Datetime, "TIMESTAMP", "DATETIME"),
        (FactorType::FullDatetime, "TIMESTAMP", "DATETIME"),
        (FactorType::Date, "DATE", "DATE"),
        (FactorType::Time, "TIME", "TIME"),
        (FactorType::Year, "SMALLINT", "SMALLINT"),
        (FactorType::HalfYear, "SMALLINT", "TINYINT"),
        (FactorType::Quarter, "SMALLINT", "TINYINT"),
        (FactorType::Month, "SMALLINT", "TINYINT"),
        (FactorType::HalfMonth, "SMALLINT", "TINYINT"),
        (FactorType::TenDays, "SMALLINT", "TINYINT"),
        (FactorType::WeekOfYear, "SMALLINT", "TINYINT"),
        (FactorType::WeekOfMonth, "SMALLINT", "TINYINT"),
        (FactorType::HalfWeek, "SMALLINT", "TINYINT"),
        (FactorType::DayOfMonth, "SMALLINT", "TINYINT"),
        (FactorType::DayOfWeek, "SMALLINT", "TINYINT"),
        (FactorType::DayKind, "SMALLINT", "TINYINT"),
        (FactorType::Hour, "SMALLINT", "TINYINT"),
        (FactorType::HourKind, "SMALLINT", "TINYINT"),
        (FactorType::Minute, "SMALLINT", "TINYINT"),
        (FactorType::Second, "SMALLINT", "TINYINT"),
        (FactorType::Millisecond, "SMALLINT", "TINYINT"),
        (FactorType::AmPm, "SMALLINT", "TINYINT"),
        (FactorType::Gender, "VARCHAR(10)", "VARCHAR(10)"),
        (FactorType::Occupation, "VARCHAR(10)", "VARCHAR(10)"),
        (FactorType::DateOfBirth, "DATE", "DATE"),
        (FactorType::Age, "SMALLINT", "SMALLINT"),
        (FactorType::IdNo, "VARCHAR(50)", "VARCHAR(50)"),
        (FactorType::Religion, "VARCHAR(10)", "VARCHAR(10)"),
        (FactorType::Nationality, "VARCHAR(10)", "VARCHAR(10)"),
        (FactorType::BizTrade, "VARCHAR(10)", "VARCHAR(10)"),
        (FactorType::BizScale, "DECIMAL(9)", "INT"),
        (FactorType::Boolean, "SMALLINT", "TINYINT"),
        (FactorType::Enum, "VARCHAR(20)", "VARCHAR(20)"),
        (FactorType::Object, "JSON", "JSON"),
        (FactorType::Array, "JSON", "JSON"),
    ];
    for (index, (factor_type, pg_type, mysql_type)) in factors.iter().enumerate() {
        let spec = TableSpec::new(
            TableRef::new("factors"),
            vec![ColumnSpec::new(
                format!("f{index}"),
                ColumnType::factor(*factor_type, None),
            )],
        );
        let pg_sql = &pg
            .render_schema(&SchemaChange::create_table(spec.clone()))
            .unwrap()[0]
            .sql;
        let mysql_sql = &mysql
            .render_schema(&SchemaChange::create_table(spec))
            .unwrap()[0]
            .sql;
        assert!(pg_sql.contains(&format!("\"f{index}\" {pg_type}")), "{factor_type:?}: {pg_sql}");
        assert!(mysql_sql.contains(&format!("`f{index}` {mysql_type}")), "{factor_type:?}: {mysql_sql}");
    }

    let precision_spec = TableSpec::new(
        TableRef::new("factors"),
        vec![
            ColumnSpec::new("a", ColumnType::factor(FactorType::Text, Some(" 42 ".into()))),
            ColumnSpec::new("b", ColumnType::factor(FactorType::Text, Some("bad".into()))),
            ColumnSpec::new("c", ColumnType::factor(FactorType::Text, Some("  ".into()))),
            ColumnSpec::new(
                "d",
                ColumnType::factor(FactorType::Number, Some(" 18,4 ".into())),
            ),
            ColumnSpec::new("e", ColumnType::factor(FactorType::Number, Some("".into()))),
        ],
    );
    let pg_sql = &pg
        .render_schema(&SchemaChange::create_table(precision_spec.clone()))
        .unwrap()[0]
        .sql;
    assert!(pg_sql.contains("\"a\" VARCHAR(42)"));
    assert!(pg_sql.contains("\"b\" VARCHAR(255)"));
    assert!(pg_sql.contains("\"c\" VARCHAR(255)"));
    assert!(pg_sql.contains("\"d\" DECIMAL(18,4)"));
    assert!(pg_sql.contains("\"e\" DECIMAL(32,6)"));
    let mysql_sql = &mysql
        .render_schema(&SchemaChange::create_table(precision_spec))
        .unwrap()[0]
        .sql;
    assert!(mysql_sql.contains("`a` VARCHAR(42)"));
    assert!(mysql_sql.contains("`b` VARCHAR(255)"));
    assert!(mysql_sql.contains("`c` VARCHAR(255)"));
    assert!(mysql_sql.contains("`d` DECIMAL(18,4)"));
    assert!(mysql_sql.contains("`e` DECIMAL(32,6)"));
}

#[test]
fn schema_defaults_cover_all_literals_and_nullability() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let (object, array) = json_literal();
    let defaults = vec![
        Value::Null,
        Value::Bool(true),
        Value::Bool(false),
        Value::Int(-3),
        decimal("2.5"),
        Value::String("O'Brien".into()),
        Value::Date(date()),
        Value::Time(time()),
        Value::DateTime(date_time()),
        object,
        array,
    ];
    let columns: Vec<ColumnSpec> = defaults
        .into_iter()
        .enumerate()
        .map(|(index, default)| {
            ColumnSpec::new(format!("c{index}"), ColumnType::Text).with_default(default)
        })
        .collect();
    let spec = TableSpec::new(TableRef::new("defaults"), columns);
    let pg_sql = &pg
        .render_schema(&SchemaChange::create_table(spec.clone()))
        .unwrap()[0]
        .sql;
    for expected in [
        "\"c0\" TEXT DEFAULT NULL",
        "\"c1\" TEXT DEFAULT TRUE",
        "\"c2\" TEXT DEFAULT FALSE",
        "\"c3\" TEXT DEFAULT -3",
        "\"c4\" TEXT DEFAULT 2.5",
        "\"c5\" TEXT DEFAULT 'O''Brien'",
        "\"c6\" TEXT DEFAULT DATE '2024-01-02'",
        "\"c7\" TEXT DEFAULT TIME '10:20:30'",
        "\"c8\" TEXT DEFAULT TIMESTAMP '2024-01-02 10:20:30'",
        "\"c9\" TEXT DEFAULT '{\"k\":\"v\"}'::json",
        "\"c10\" TEXT DEFAULT '[1,null]'::json",
    ] {
        assert!(pg_sql.contains(expected), "missing {expected}: {pg_sql}");
    }

    let mysql_sql = &mysql
        .render_schema(&SchemaChange::create_table(spec))
        .unwrap()[0]
        .sql;
    for expected in [
        "`c0` TEXT DEFAULT NULL",
        "`c1` TEXT DEFAULT TRUE",
        "`c2` TEXT DEFAULT FALSE",
        "`c3` TEXT DEFAULT -3",
        "`c4` TEXT DEFAULT 2.5",
        "`c5` TEXT DEFAULT 'O''Brien'",
        "`c6` TEXT DEFAULT '2024-01-02'",
        "`c7` TEXT DEFAULT '10:20:30'",
        "`c8` TEXT DEFAULT '2024-01-02 10:20:30'",
        "`c9` TEXT DEFAULT '{\"k\":\"v\"}'",
        "`c10` TEXT DEFAULT '[1,null]'",
    ] {
        assert!(mysql_sql.contains(expected), "missing {expected}: {mysql_sql}");
    }

    let not_null = TableSpec::new(
        TableRef::new("required"),
        vec![ColumnSpec::new("id_", ColumnType::BigInt).not_null()],
    );
    let pg_sql = &pg
        .render_schema(&SchemaChange::create_table(not_null.clone()))
        .unwrap()[0]
        .sql;
    assert!(pg_sql.contains("\"id_\" BIGINT NOT NULL"));
    let mysql_sql = &mysql
        .render_schema(&SchemaChange::create_table(not_null))
        .unwrap()[0]
        .sql;
    assert!(mysql_sql.contains("`id_` BIGINT NOT NULL"));
}

#[test]
fn schema_indexes_drop_and_alter_statements() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let table = TableRef::qualified("app", "items");

    let spec = TableSpec::new(
        table.clone(),
        vec![
            ColumnSpec::new("id_", ColumnType::BigInt).not_null(),
            ColumnSpec::new("name", ColumnType::varchar(20)),
        ],
    )
    .primary_key(vec!["id_".into()])
    .indexes(vec![
        IndexSpec::new(None, vec!["name".into()], true),
        IndexSpec::new(Some("custom".into()), vec!["id_".into(), "name".into()], false),
    ]);
    let pg_statements = pg
        .render_schema(&SchemaChange::create_table(spec.clone()))
        .unwrap();
    assert_eq!(pg_statements.len(), 3);
    assert!(pg_statements[0].sql.contains(
        "CONSTRAINT \"pk_items\" PRIMARY KEY (\"id_\")"
    ));
    assert_eq!(
        pg_statements[1].sql,
        "CREATE UNIQUE INDEX \"u_items_1\" ON \"app\".\"items\" (\"name\")"
    );
    assert_eq!(
        pg_statements[2].sql,
        "CREATE INDEX \"custom\" ON \"app\".\"items\" (\"id_\", \"name\")"
    );
    let mysql_statements = mysql
        .render_schema(&SchemaChange::create_table(spec))
        .unwrap();
    assert_eq!(mysql_statements.len(), 1);
    assert!(mysql_statements[0].sql.contains(
        "PRIMARY KEY (`id_`)"
    ));
    assert!(mysql_statements[0].sql.contains(
        "UNIQUE INDEX `u_items_1` (`name`)"
    ));
    assert!(mysql_statements[0].sql.contains(
        "INDEX `custom` (`id_`, `name`)"
    ));

    let alter = SchemaChange::AlterTable {
        table: TableRef::new("items"),
        deltas: vec![
            SchemaDelta::AddColumn {
                column: ColumnSpec::new("extra", ColumnType::Integer).not_null(),
            },
            SchemaDelta::AlterColumn {
                name: "name".into(),
                data_type: ColumnType::varchar(50),
                nullable: None,
            },
            SchemaDelta::AlterColumn {
                name: "name".into(),
                data_type: ColumnType::varchar(50),
                nullable: Some(true),
            },
            SchemaDelta::AlterColumn {
                name: "name".into(),
                data_type: ColumnType::varchar(50),
                nullable: Some(false),
            },
            SchemaDelta::DropColumn {
                name: "old".into(),
            },
        ],
    };
    let pg_statements = pg.render_schema(&alter).unwrap();
    assert_eq!(
        pg_statements[0].sql,
        "ALTER TABLE \"items\" ADD COLUMN \"extra\" INTEGER NOT NULL"
    );
    assert_eq!(
        pg_statements[1].sql,
        "ALTER TABLE \"items\" ALTER COLUMN \"name\" TYPE VARCHAR(50)"
    );
    assert_eq!(pg_statements.len(), 7);
    assert_eq!(
        pg_statements[2].sql,
        "ALTER TABLE \"items\" ALTER COLUMN \"name\" TYPE VARCHAR(50)"
    );
    assert_eq!(
        pg_statements[3].sql,
        "ALTER TABLE \"items\" ALTER COLUMN \"name\" DROP NOT NULL"
    );
    assert_eq!(
        pg_statements[4].sql,
        "ALTER TABLE \"items\" ALTER COLUMN \"name\" TYPE VARCHAR(50)"
    );
    assert_eq!(
        pg_statements[5].sql,
        "ALTER TABLE \"items\" ALTER COLUMN \"name\" SET NOT NULL"
    );
    assert_eq!(
        pg_statements[6].sql,
        "ALTER TABLE \"items\" DROP COLUMN \"old\""
    );

    let mysql_statements = mysql.render_schema(&alter).unwrap();
    assert_eq!(
        mysql_statements[0].sql,
        "ALTER TABLE `items` ADD COLUMN `extra` INT NOT NULL"
    );
    assert_eq!(
        mysql_statements[1].sql,
        "ALTER TABLE `items` MODIFY COLUMN `name` VARCHAR(50)"
    );
    assert_eq!(
        mysql_statements[2].sql,
        "ALTER TABLE `items` MODIFY COLUMN `name` VARCHAR(50) NULL"
    );
    assert_eq!(
        mysql_statements[3].sql,
        "ALTER TABLE `items` MODIFY COLUMN `name` VARCHAR(50) NOT NULL"
    );
    assert_eq!(
        mysql_statements[4].sql,
        "ALTER TABLE `items` DROP COLUMN `old`"
    );

    let drop = pg.render_schema(&SchemaChange::drop_table(table.clone())).unwrap();
    assert_eq!(drop[0].sql, "DROP TABLE \"app\".\"items\"");
    let drop = mysql.render_schema(&SchemaChange::drop_table(TableRef::new("items"))).unwrap();
    assert_eq!(drop[0].sql, "DROP TABLE `items`");

    for dialect_script in [
        pg.render_schema(&SchemaChange::CreateIndex {
            table: table.clone(),
            index: IndexSpec::new(None, vec!["name".into()], false),
        })
        .unwrap()[0]
        .sql
        .clone(),
        mysql
            .render_schema(&SchemaChange::CreateIndex {
                table: table.clone(),
                index: IndexSpec::new(Some("named".into()), vec!["name".into()], true),
            })
            .unwrap()[0]
            .sql
            .clone(),
    ] {
        assert!(dialect_script.starts_with("CREATE "));
        assert!(dialect_script.contains("INDEX"));
        assert!(dialect_script.contains("`name`") || dialect_script.contains("\"name\""));
    }
    assert_eq!(
        pg.render_schema(&SchemaChange::CreateIndex {
            table: TableRef::new("items"),
            index: IndexSpec::new(None, vec!["a".into(), "b".into()], true),
        })
        .unwrap()[0]
        .sql,
        "CREATE UNIQUE INDEX \"u_items_1\" ON \"items\" (\"a\", \"b\")"
    );
    assert_eq!(
        pg.render_schema(&SchemaChange::DropIndex {
            table: table.clone(),
            name: "idx".into(),
        })
        .unwrap()[0]
        .sql,
        "DROP INDEX \"app\".\"idx\""
    );
    assert_eq!(
        pg.render_schema(&SchemaChange::DropIndex {
            table: TableRef::new("items"),
            name: "idx".into(),
        })
        .unwrap()[0]
        .sql,
        "DROP INDEX \"idx\""
    );
    assert_eq!(
        mysql
            .render_schema(&SchemaChange::DropIndex {
                table,
                name: "idx".into(),
            })
            .unwrap()[0]
            .sql,
        "DROP INDEX `idx` ON `app`.`items`"
    );
}

#[test]
fn describe_table_render_parse_and_truncate() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let table = TableRef::qualified("app", "items");

    let statement = pg.render_describe_table(&table).unwrap();
    assert_eq!(statement.sql, "SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position");
    assert_eq!(
        statement.params,
        vec![Value::String("app".into()), Value::String("items".into())]
    );
    let statement = pg.render_describe_table(&TableRef::new("items")).unwrap();
    assert!(statement.sql.contains("table_schema = current_schema()"));
    assert_eq!(statement.params, vec![Value::String("items".into())]);
    let statement = pg
        .render_describe_table(&TableRef::new("items").with_namespace(Some("  ".into())))
        .unwrap();
    assert!(statement.sql.contains("table_schema = current_schema()"));
    assert_eq!(statement.params, vec![Value::String("items".into())]);

    let statement = mysql.render_describe_table(&table).unwrap();
    assert_eq!(statement.sql, "SELECT column_name AS column_name, column_type AS column_type, is_nullable AS is_nullable FROM information_schema.columns WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position");
    assert_eq!(
        statement.params,
        vec![Value::String("app".into()), Value::String("items".into())]
    );
    let statement = mysql.render_describe_table(&TableRef::new("items")).unwrap();
    assert!(statement.sql.contains("table_schema = DATABASE()"));
    assert_eq!(statement.params, vec![Value::String("items".into())]);
    assert!(mysql
        .render_describe_table(&TableRef::new("items").with_namespace(Some(" ".into())))
        .unwrap()
        .sql
        .contains("table_schema = DATABASE()"));

    assert_eq!(
        pg.parse_describe_table(&table, Vec::new()).unwrap(),
        None
    );
    assert_eq!(
        mysql.parse_describe_table(&table, Vec::new()).unwrap(),
        None
    );
    let mut missing = Row::new();
    missing.insert("data_type".into(), Value::String("text".into()));
    assert_eq!(
        pg.parse_describe_table(&table, vec![missing.clone()])
            .unwrap_err(),
        StorageError::invalid_schema("column_name missing in describe result")
    );
    assert_eq!(
        mysql.parse_describe_table(&table, vec![missing]).unwrap_err(),
        StorageError::invalid_schema("column_name missing in describe result")
    );

    let mut full = Row::new();
    full.insert("column_name".into(), Value::String("id_".into()));
    full.insert("data_type".into(), Value::String("bigint".into()));
    full.insert("is_nullable".into(), Value::String("NO".into()));
    let mut defaults = Row::new();
    defaults.insert("column_name".into(), Value::String("name".into()));
    let spec = pg
        .parse_describe_table(&table, vec![full.clone(), defaults.clone()])
        .unwrap()
        .unwrap();
    assert_eq!(spec.columns[0].data_type, ColumnType::BigInt);
    assert!(!spec.columns[0].nullable);
    assert_eq!(spec.columns[1].data_type, ColumnType::Text);
    assert!(spec.columns[1].nullable);
    let mut yes = Row::new();
    yes.insert("column_name".into(), Value::String("x".into()));
    yes.insert("column_type".into(), Value::String("varchar(5)".into()));
    yes.insert("is_nullable".into(), Value::String("yes".into()));
    let spec = mysql
        .parse_describe_table(&table, vec![yes])
        .unwrap()
        .unwrap();
    assert_eq!(spec.columns[0].data_type, ColumnType::VarChar { length: Some(5) });
    assert!(spec.columns[0].nullable);

    assert_eq!(
        pg.render_truncate(&table).unwrap().sql,
        "TRUNCATE TABLE \"app\".\"items\""
    );
    assert_eq!(
        mysql.render_truncate(&TableRef::new("items")).unwrap().sql,
        "TRUNCATE TABLE `items`"
    );
}

fn describe_type(dialect: &dyn SqlDialect, data_type: &str) -> ColumnType {
    let row = describe_row(data_type);
    dialect
        .parse_describe_table(&TableRef::new("t"), vec![row])
        .unwrap()
        .unwrap()
        .columns[0]
        .data_type
        .clone()
}

fn describe_row(data_type: &str) -> Row {
    let mut row = Row::new();
    row.insert("column_name".into(), Value::String("c".into()));
    row.insert("data_type".into(), Value::String(data_type.into()));
    row.insert("column_type".into(), Value::String(data_type.into()));
    row.insert("is_nullable".into(), Value::String("YES".into()));
    row
}

#[test]
fn postgres_parses_all_column_type_names() {
    let pg = PostgresDialect::new();
    let cases = [
        ("bigint", ColumnType::BigInt),
        ("int8", ColumnType::BigInt),
        ("bigserial", ColumnType::BigInt),
        ("serial8", ColumnType::BigInt),
        ("integer", ColumnType::Integer),
        ("int", ColumnType::Integer),
        ("int4", ColumnType::Integer),
        ("serial", ColumnType::Integer),
        ("serial4", ColumnType::Integer),
        ("smallint", ColumnType::SmallInt),
        ("int2", ColumnType::SmallInt),
        ("smallserial", ColumnType::SmallInt),
        ("serial2", ColumnType::SmallInt),
        ("bit", ColumnType::SmallInt),
        ("boolean", ColumnType::Boolean),
        ("bool", ColumnType::Boolean),
        ("numeric", ColumnType::Decimal { precision: None, scale: None }),
        ("decimal(10,2)", ColumnType::Decimal { precision: Some(10), scale: Some(2) }),
        ("numeric(8)", ColumnType::Decimal { precision: Some(8), scale: None }),
        (
            "numeric(bad,scale)",
            ColumnType::Decimal { precision: None, scale: None },
        ),
        ("character varying(12)", ColumnType::VarChar { length: Some(12) }),
        ("varchar", ColumnType::VarChar { length: None }),
        ("character(4)", ColumnType::VarChar { length: Some(4) }),
        ("char", ColumnType::VarChar { length: None }),
        ("text", ColumnType::Text),
        ("date", ColumnType::Date),
        ("time", ColumnType::Time),
        ("time without time zone", ColumnType::Time),
        ("time with time zone", ColumnType::Time),
        ("timestamp", ColumnType::DateTime),
        ("timestamp without time zone", ColumnType::DateTime),
        ("timestamp with time zone", ColumnType::DateTime),
        ("json", ColumnType::Json),
        ("jsonb", ColumnType::Json),
        ("uuid", ColumnType::Text),
    ];
    for (name, expected) in cases {
        assert_eq!(describe_type(&pg, name), expected, "{name}");
    }
}

#[test]
fn mysql_parses_all_column_type_names() {
    let mysql = MySqlDialect::new();
    let cases = [
        ("bigint(20)", ColumnType::BigInt),
        ("int", ColumnType::Integer),
        ("integer", ColumnType::Integer),
        ("mediumint", ColumnType::Integer),
        ("smallint(6)", ColumnType::SmallInt),
        ("tinyint(4)", ColumnType::SmallInt),
        ("year", ColumnType::SmallInt),
        ("tinyint(1)", ColumnType::Boolean),
        ("decimal(12,3)", ColumnType::Decimal { precision: Some(12), scale: Some(3) }),
        ("numeric(7)", ColumnType::Decimal { precision: Some(7), scale: None }),
        ("float", ColumnType::Decimal { precision: None, scale: None }),
        ("double(8,2)", ColumnType::Decimal { precision: Some(8), scale: Some(2) }),
        ("varchar(30)", ColumnType::VarChar { length: Some(30) }),
        ("char", ColumnType::VarChar { length: None }),
        ("text", ColumnType::Text),
        ("tinytext", ColumnType::Text),
        ("mediumtext", ColumnType::Text),
        ("longtext", ColumnType::Text),
        ("blob", ColumnType::Text),
        ("tinyblob", ColumnType::Text),
        ("mediumblob", ColumnType::Text),
        ("longblob", ColumnType::Text),
        ("binary(10)", ColumnType::Text),
        ("varbinary(10)", ColumnType::Text),
        ("enum('a','b')", ColumnType::Text),
        ("set('a')", ColumnType::Text),
        ("date", ColumnType::Date),
        ("time", ColumnType::Time),
        ("datetime", ColumnType::DateTime),
        ("timestamp", ColumnType::DateTime),
        ("json", ColumnType::Json),
        ("boolean", ColumnType::Boolean),
        ("bool", ColumnType::Boolean),
        ("geometry", ColumnType::Text),
    ];
    for (name, expected) in cases {
        assert_eq!(describe_type(&mysql, name), expected, "{name}");
    }
}

#[test]
fn dialect_capabilities_lists_match_backend_features() {
    let pg = PostgresDialect::new().capabilities();
    assert_eq!(pg.backend, BackendKind::PostgreSql);
    for capability in [
        Capability::Transactions,
        Capability::Savepoints,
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
    ] {
        assert!(pg.supports(capability), "postgres missing {capability:?}");
    }
    assert!(!pg.supports(Capability::QueryHints));

    let mysql = MySqlDialect::new().capabilities();
    assert_eq!(mysql.backend, BackendKind::MySql);
    assert_eq!(mysql.capabilities().count(), 29);
    assert!(mysql.supports(Capability::QueryHints));
    for capability in [
        Capability::Transactions,
        Capability::SchemaTruncate,
        Capability::BatchInsert,
        Capability::CriteriaLike,
        Capability::AggregateMin,
    ] {
        assert!(mysql.supports(capability), "mysql missing {capability:?}");
    }
}

fn capability_limited(
    inner: &'static str,
    remove: Capability,
) -> RestrictedDialect {
    let (dialect, capabilities): (Box<dyn SqlDialect>, StorageCapabilities) = match inner {
        "pg" => (
            Box::new(PostgresDialect::new()),
            PostgresDialect::new().capabilities().without(remove),
        ),
        _ => (
            Box::new(MySqlDialect::new()),
            MySqlDialect::new().capabilities().without(remove),
        ),
    };
    RestrictedDialect {
        inner: dialect,
        capabilities,
    }
}

pub(super) struct RestrictedDialect {
    inner: Box<dyn SqlDialect>,
    capabilities: StorageCapabilities,
}

impl RestrictedDialect {
    pub(super) fn new(
        inner: Box<dyn SqlDialect>,
        capabilities: StorageCapabilities,
    ) -> Self {
        Self { inner, capabilities }
    }
}

impl SqlDialect for RestrictedDialect {
    fn capabilities(&self) -> StorageCapabilities {
        self.capabilities.clone()
    }
    fn quote_identifier(&self, name: &str) -> String {
        self.inner.quote_identifier(name)
    }
    fn placeholder(&self, index: usize) -> String {
        self.inner.placeholder(index)
    }
    fn render_like(&self, left: &str, right: &str, negated: bool) -> String {
        self.inner.render_like(left, right, negated)
    }
    fn render_computed(&self, op: ComputedOp, args: Vec<String>) -> Result<String, StorageError> {
        self.inner.render_computed(op, args)
    }
    fn pagination_clause(&self, limit: Option<u32>, offset: Option<u32>) -> String {
        self.inner.pagination_clause(limit, offset)
    }
    fn lock_clause(&self, lock: RowLock) -> Result<String, StorageError> {
        self.inner.lock_clause(lock)
    }
    fn hint_prefix(&self, hints: &[QueryHint]) -> Result<String, StorageError> {
        self.inner.hint_prefix(hints)
    }
    fn translate_date_format(&self, format: &str) -> String {
        self.inner.translate_date_format(format)
    }
    fn render_schema(&self, change: &SchemaChange) -> Result<Vec<SqlStatement>, StorageError> {
        self.inner.render_schema(change)
    }
    fn render_describe_table(&self, table: &TableRef) -> Result<SqlStatement, StorageError> {
        self.inner.render_describe_table(table)
    }
    fn parse_describe_table(
        &self,
        table: &TableRef,
        rows: Vec<Row>,
    ) -> Result<Option<TableSpec>, StorageError> {
        self.inner.parse_describe_table(table, rows)
    }
    fn render_truncate(&self, table: &TableRef) -> Result<SqlStatement, StorageError> {
        self.inner.render_truncate(table)
    }
}

struct BlankClauseDialect {
    inner: PostgresDialect,
}

impl SqlDialect for BlankClauseDialect {
    fn capabilities(&self) -> StorageCapabilities {
        self.inner.capabilities()
    }
    fn quote_identifier(&self, name: &str) -> String {
        self.inner.quote_identifier(name)
    }
    fn placeholder(&self, index: usize) -> String {
        self.inner.placeholder(index)
    }
    fn render_like(&self, left: &str, right: &str, negated: bool) -> String {
        self.inner.render_like(left, right, negated)
    }
    fn render_computed(&self, op: ComputedOp, args: Vec<String>) -> Result<String, StorageError> {
        self.inner.render_computed(op, args)
    }
    fn pagination_clause(&self, _limit: Option<u32>, _offset: Option<u32>) -> String {
        String::new()
    }
    fn lock_clause(&self, lock: RowLock) -> Result<String, StorageError> {
        match lock {
            RowLock::ForUpdateSkipLocked => {
                Err(StorageError::invalid_criteria("lock clause failed"))
            }
            _ => Ok(String::new()),
        }
    }
    fn hint_prefix(&self, hints: &[QueryHint]) -> Result<String, StorageError> {
        self.inner.hint_prefix(hints)
    }
    fn translate_date_format(&self, format: &str) -> String {
        self.inner.translate_date_format(format)
    }
    fn render_schema(&self, change: &SchemaChange) -> Result<Vec<SqlStatement>, StorageError> {
        self.inner.render_schema(change)
    }
    fn render_describe_table(&self, table: &TableRef) -> Result<SqlStatement, StorageError> {
        self.inner.render_describe_table(table)
    }
    fn parse_describe_table(
        &self,
        table: &TableRef,
        rows: Vec<Row>,
    ) -> Result<Option<TableSpec>, StorageError> {
        self.inner.parse_describe_table(table, rows)
    }
    fn render_truncate(&self, table: &TableRef) -> Result<SqlStatement, StorageError> {
        self.inner.render_truncate(table)
    }
}

#[test]
fn capability_gating_reports_unsupported_for_every_feature() {
    let table = TableRef::new("items");
    let criteria = Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64)));

    for (remove, request, capability) in [
        (
            Capability::Distinct,
            FindRequest::new(table.clone()).distinct(true),
            Capability::Distinct,
        ),
        (
            Capability::RowLock,
            FindRequest::new(table.clone()).lock(RowLock::ForUpdate),
            Capability::RowLock,
        ),
        (
            Capability::RowLockNoWait,
            FindRequest::new(table.clone()).lock(RowLock::ForUpdateNoWait),
            Capability::RowLockNoWait,
        ),
        (
            Capability::SkipLocked,
            FindRequest::new(table.clone()).lock(RowLock::ForUpdateSkipLocked),
            Capability::SkipLocked,
        ),
        (
            Capability::Projection,
            FindRequest::new(table.clone())
                .columns(Selection::Columns(vec![SelectColumn::column("id_")])),
            Capability::Projection,
        ),
        (
            Capability::GroupBy,
            FindRequest::new(table.clone()).columns(Selection::Columns(vec![
                SelectColumn::column("id_"),
                SelectColumn::aggregated(Literal::column("v"), Aggregate::Sum, "s"),
            ])),
            Capability::GroupBy,
        ),
        (
            Capability::SortMultiple,
            FindRequest::new(table.clone()).sort(vec![
                SortKey::asc("a"),
                SortKey::desc("b"),
            ]),
            Capability::SortMultiple,
        ),
        (
            Capability::OffsetPagination,
            FindRequest::new(table.clone()).limit(1),
            Capability::OffsetPagination,
        ),
        (
            Capability::CriteriaIn,
            FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
                Expr::column_in("id_", vec![Value::Int(1)]),
            ))),
            Capability::CriteriaIn,
        ),
        (
            Capability::CriteriaLike,
            FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
                Expr {
                    left: Literal::column("name"),
                    op: CriteriaOp::Like,
                    right: Some(Literal::Value(Value::String("a".into()))),
                },
            ))),
            Capability::CriteriaLike,
        ),
        (
            Capability::QueryHints,
            FindRequest::new(table.clone())
                .hints(vec![QueryHint::max_execution_time_ms(1)]),
            Capability::QueryHints,
        ),
    ] {
        let dialect = capability_limited("mysql", remove);
        let error = dialect.render_find(&request).unwrap_err();
        assert_eq!(error, StorageError::unsupported(BackendKind::MySql, capability), "remove {remove:?}");
    }

    for (aggregate, capability) in [
        (Aggregate::Count, Capability::AggregateCount),
        (Aggregate::CountDistinct, Capability::AggregateCountDistinct),
        (Aggregate::Sum, Capability::AggregateSum),
        (Aggregate::Avg, Capability::AggregateAvg),
        (Aggregate::Max, Capability::AggregateMax),
        (Aggregate::Min, Capability::AggregateMin),
    ] {
        let dialect = capability_limited("pg", capability);
        let request = FindRequest::new(table.clone()).columns(Selection::Columns(vec![
            SelectColumn::aggregated(Literal::column("v"), aggregate, "a"),
        ]));
        assert_eq!(
            dialect.render_find(&request).unwrap_err(),
            StorageError::unsupported(BackendKind::PostgreSql, capability)
        );
    }

    let dialect = capability_limited("pg", Capability::BatchInsert);
    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(1));
    assert_eq!(
        dialect.render_insert(&table, &[row.clone(), row]).unwrap_err(),
        StorageError::unsupported(BackendKind::PostgreSql, Capability::BatchInsert)
    );

    let dialect = capability_limited("pg", Capability::QueryHints);
    assert_eq!(
        dialect.render_count(&table, &criteria, &[QueryHint::read_only()]).unwrap_err(),
        StorageError::unsupported(BackendKind::PostgreSql, Capability::QueryHints)
    );
    assert_eq!(
        dialect.render_update(&UpdateRequest {
            table: table.clone(),
            criteria: criteria.clone(),
            values: {
                let mut row = Row::new();
                row.insert("v".to_string(), Value::Int(1));
                row
            },
            hints: vec![QueryHint::read_only()],
        })
        .unwrap_err(),
        StorageError::unsupported(BackendKind::PostgreSql, Capability::QueryHints)
    );
    assert_eq!(
        dialect.render_delete(&DeleteRequest {
            table: table.clone(),
            criteria: criteria.clone(),
            hints: vec![QueryHint::read_only()],
        })
        .unwrap_err(),
        StorageError::unsupported(BackendKind::PostgreSql, Capability::QueryHints)
    );

    let blank = BlankClauseDialect {
        inner: PostgresDialect::new(),
    };
    let request = FindRequest::new(table)
        .limit(1)
        .lock(RowLock::ForUpdate);
    assert_eq!(blank.render_find(&request).unwrap().sql, "SELECT * FROM \"items\"");
}

#[test]
fn update_and_delete_validate_inputs_and_null_values() {
    let pg = PostgresDialect::new();
    let table = TableRef::new("items");
    let criteria = Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64)));

    let mut values = Row::new();
    values.insert("a".to_string(), Value::Null);
    values.insert("b".to_string(), Value::Int(2));
    let statement = pg
        .render_update(&UpdateRequest::new(table.clone(), criteria.clone(), values))
        .unwrap();
    assert_eq!(
        statement.sql,
        "UPDATE \"items\" SET \"a\" = NULL, \"b\" = $1 WHERE (\"id_\" = $2)"
    );
    assert_eq!(statement.params, vec![Value::Int(2), Value::Int(1)]);

    let empty = UpdateRequest::new(table.clone(), criteria.clone(), Row::new());
    assert_eq!(
        pg.render_update(&empty).unwrap_err(),
        StorageError::invalid_criteria("update requires at least one column")
    );
    let mut values = Row::new();
    values.insert("a".to_string(), Value::Int(1));
    let missing_criteria = UpdateRequest::new(table.clone(), Criteria::empty(), values);
    assert_eq!(
        pg.render_update(&missing_criteria).unwrap_err(),
        StorageError::invalid_criteria("update requires non-empty criteria")
    );
    assert_eq!(
        pg.render_delete(&DeleteRequest::new(table.clone(), Criteria::empty()))
            .unwrap_err(),
        StorageError::invalid_criteria("delete requires non-empty criteria")
    );
    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(1));
    assert_eq!(
        pg.render_insert(&TableRef::new("items"), &[row]).unwrap().params,
        vec![Value::Int(1)]
    );
    assert_eq!(
        pg.quote_identifier("a\"b"),
        "\"a\"\"b\""
    );
    let _ = ColumnRef::new("id_");
}

fn rich_request() -> FindRequest {
    FindRequest::new(TableRef::qualified("app", "items"))
        .columns(Selection::Columns(vec![
            SelectColumn::column("status"),
            SelectColumn::aliased(
                Literal::function(
                    ComputedOp::FormatDate,
                    vec![
                        Literal::column("created_at"),
                        Literal::Value(Value::String("YMD".into())),
                    ],
                ),
                "fmt",
            ),
            SelectColumn::new(Literal::Computed(ComputedLiteral::CaseThen {
                branches: vec![(
                    Condition::Expr(Expr::column_equals("flag", true)),
                    Literal::Value(Value::Int(1)),
                )],
                otherwise: Some(Box::new(Literal::Value(Value::Int(0)))),
            })),
            SelectColumn::aggregated(Literal::column("amount"), Aggregate::Sum, "total"),
        ]))
        .distinct(true)
        .criteria(Criteria::new(vec![
            Condition::Expr(Expr {
                left: Literal::column("name"),
                op: CriteriaOp::Like,
                right: Some(Literal::column("pattern")),
            }),
            Condition::Joint(Joint::or(vec![
                Condition::Expr(Expr {
                    left: Literal::column("id_"),
                    op: CriteriaOp::In,
                    right: Some(Literal::List(vec![
                        Literal::Value(Value::Int(1)),
                        Literal::Value(Value::Int(2)),
                    ])),
                }),
                Condition::Expr(Expr {
                    left: Literal::column("id_"),
                    op: CriteriaOp::NotIn,
                    right: Some(Literal::Value(Value::Array(vec![Value::Int(3)]))),
                }),
                Condition::Expr(Expr {
                    left: Literal::function(
                        ComputedOp::Concat,
                        vec![Literal::column("a"), Literal::Value(Value::String("x".into()))],
                    ),
                    op: CriteriaOp::Eq,
                    right: Some(Literal::Value(Value::Null)),
                }),
                Condition::Expr(Expr {
                    left: Literal::column("id_"),
                    op: CriteriaOp::In,
                    right: Some(Literal::Value(Value::String("a, b ,c".into()))),
                }),
            ])),
        ]))
        .sort(vec![
            SortKey::asc("a"),
            SortKey::desc("b"),
        ])
        .limit(5)
        .offset(1)
        .lock(RowLock::ForUpdate)
}

#[test]
fn mysql_rich_render_and_null_literal_paths() {
    let mysql = MySqlDialect::new();
    let mut request = rich_request();
    request.hints = vec![QueryHint::read_only()];
    let statement = mysql.render_find(&request).unwrap();
    assert!(statement.sql.contains("SELECT /*+ SET_VAR(transaction_read_only=1) */ DISTINCT"));
    assert!(statement.sql.contains("GROUP BY"));
    assert!(statement.sql.ends_with("LIMIT 5 OFFSET 1 FOR UPDATE"));

    let table = TableRef::new("items");
    let criteria = request.criteria.clone();
    assert!(mysql.render_count(&table, &criteria, &request.hints).unwrap().sql.starts_with("SELECT /*+ SET_VAR"));
    assert!(mysql.render_exists(&table, &criteria, &request.hints).unwrap().sql.starts_with("SELECT /*+ SET_VAR"));
    mysql
        .render_page_count(&PageRequest::new(
            FindRequest::new(table.clone()),
            Pageable::new(1, 10),
        ))
        .unwrap();
    mysql
        .render_page_count(&PageRequest::new(rich_request(), Pageable::new(1, 10)))
        .unwrap();

    let mut row = Row::new();
    row.insert("a".to_string(), Value::Int(1));
    row.insert("b".to_string(), Value::Null);
    let mut second = Row::new();
    second.insert("a".to_string(), Value::Int(2));
    second.insert("b".to_string(), Value::String("x".into()));
    mysql.render_insert(&table, &[row.clone(), second]).unwrap();
    let mut values = Row::new();
    values.insert("a".to_string(), Value::Null);
    mysql
        .render_update(&UpdateRequest::new(table.clone(), criteria.clone(), values))
        .unwrap();
    mysql
        .render_delete(&DeleteRequest::new(table.clone(), criteria))
        .unwrap();

    let null_left = FindRequest::new(table.clone()).criteria(Criteria::single(
        Condition::Expr(Expr {
            left: Literal::Value(Value::Null),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        }),
    ));
    assert!(mysql.render_find(&null_left).unwrap().sql.contains("(NULL = ?)"));

    let not_like = FindRequest::new(table).criteria(Criteria::single(Condition::Expr(Expr {
        left: Literal::column("name"),
        op: CriteriaOp::NotLike,
        right: Some(Literal::Value(Value::String("x".into()))),
    })));
    assert!(mysql.render_find(&not_like).unwrap().sql.contains("NOT LIKE"));
}

#[test]
fn wrapper_dialects_cover_forwarding_and_rich_rendering() {
    let full = RestrictedDialect::new(
        Box::new(PostgresDialect::new()),
        PostgresDialect::new().capabilities(),
    );
    let statement = full.render_find(&rich_request()).unwrap();
    assert!(statement.sql.contains("SELECT DISTINCT"));

    let table = TableRef::new("items");
    let criteria = Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64)));
    assert!(!full.render_count(&table, &criteria, &[]).unwrap().sql.is_empty());
    assert!(!full.render_exists(&table, &criteria, &[]).unwrap().sql.is_empty());
    full.render_page_count(&PageRequest::new(
        FindRequest::new(table.clone()),
        Pageable::new(1, 10),
    ))
    .unwrap();
    full.render_page_count(&PageRequest::new(rich_request(), Pageable::new(1, 10)))
        .unwrap();

    let mut row = Row::new();
    row.insert("a".to_string(), Value::Int(1));
    full.render_insert(&table, &[row.clone()]).unwrap();
    let mut values = Row::new();
    values.insert("a".to_string(), Value::Null);
    full.render_update(&UpdateRequest::new(table.clone(), criteria.clone(), values))
        .unwrap();
    full.render_delete(&DeleteRequest::new(table.clone(), criteria))
        .unwrap();

    assert_eq!(full.placeholder(1), "$1");
    assert!(full.render_like("a", "b", false).contains("ILIKE"));
    assert!(full.render_like("a", "b", true).contains("NOT ILIKE"));
    assert!(full
        .render_computed(ComputedOp::Add, vec!["a".into(), "b".into()])
        .unwrap()
        .contains("CAST"));
    assert_eq!(full.pagination_clause(Some(1), None), "LIMIT 1");
    assert_eq!(full.lock_clause(RowLock::ForUpdate).unwrap(), "FOR UPDATE");
    assert_eq!(full.hint_prefix(&[]).unwrap(), "");
    assert_eq!(full.translate_date_format("Y"), "YYYY");
    assert_eq!(
        full.render_schema(&SchemaChange::drop_table(table.clone()))
            .unwrap()[0]
            .sql,
        "DROP TABLE \"items\""
    );
    assert!(full
        .render_describe_table(&table)
        .unwrap()
        .sql
        .contains("information_schema"));
    assert_eq!(full.parse_describe_table(&table, Vec::new()).unwrap(), None);
    assert_eq!(
        full.render_truncate(&table).unwrap().sql,
        "TRUNCATE TABLE \"items\""
    );

    let blank = BlankClauseDialect {
        inner: PostgresDialect::new(),
    };
    let statement = blank.render_find(&rich_request()).unwrap();
    assert!(statement.sql.contains("SELECT DISTINCT"));
    assert!(!statement.sql.contains("LIMIT"));
    assert_eq!(blank.quote_identifier("x"), "\"x\"");
    assert_eq!(blank.placeholder(1), "$1");
    assert!(blank.render_like("a", "b", false).contains("ILIKE"));
    assert!(blank
        .render_computed(ComputedOp::YearOf, vec!["a".into()])
        .unwrap()
        .contains("year"));
    assert_eq!(blank.hint_prefix(&[]).unwrap(), "");
    assert_eq!(blank.translate_date_format("Y"), "YYYY");
    assert!(blank
        .render_schema(&SchemaChange::drop_table(table.clone()))
        .unwrap()[0]
        .sql
        .starts_with("DROP TABLE"));
    assert!(blank
        .render_describe_table(&table)
        .unwrap()
        .sql
        .contains("information_schema"));
    assert_eq!(blank.parse_describe_table(&table, Vec::new()).unwrap(), None);
    assert_eq!(
        blank.render_truncate(&table).unwrap().sql,
        "TRUNCATE TABLE \"items\""
    );
}

fn assert_missing_operand_errors(dialect: &impl SqlDialect) {
    let table = TableRef::new("items");
    for (op, message) in [
        (CriteriaOp::In, "in operator requires right operand"),
        (CriteriaOp::Like, "like operator requires right operand"),
        (CriteriaOp::Eq, "comparison operator requires right operand"),
    ] {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: Literal::column("n"),
                op,
                right: None,
            }),
        ));
        assert_eq!(
            dialect.render_find(&request).unwrap_err(),
            StorageError::invalid_criteria(message)
        );
    }
}

#[test]
fn every_dialect_reports_missing_right_operands() {
    assert_missing_operand_errors(&MySqlDialect::new());
    assert_missing_operand_errors(&RestrictedDialect::new(
        Box::new(PostgresDialect::new()),
        PostgresDialect::new().capabilities(),
    ));
    assert_missing_operand_errors(&BlankClauseDialect {
        inner: PostgresDialect::new(),
    });
}

#[test]
fn render_error_paths_propagate_invalid_literals_and_conditions() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let dialects: [&dyn SqlDialect; 2] = [&pg, &mysql];
    let table = TableRef::new("items");
    let missing_right = || {
        Criteria::single(Condition::Expr(Expr {
            left: Literal::column("n"),
            op: CriteriaOp::Eq,
            right: None,
        }))
    };
    let error_list = || Literal::List(Vec::new());
    let bad_computed = || Literal::function(ComputedOp::Modulus, vec![Literal::Value(Value::Int(1))]);

    for dialect in dialects {
        let invalid_hint = vec![QueryHint::Custom {
            name: "bad-name".into(),
            value: "1".into(),
        }];
        assert!(dialect
            .render_exists(&table, &Criteria::empty(), &invalid_hint)
            .is_err());
        assert!(dialect
            .render_exists(&table, &missing_right(), &[])
            .is_err());

        let simple_page = PageRequest::new(
            FindRequest::new(table.clone()).criteria(missing_right()),
            Pageable::new(1, 10),
        );
        assert!(dialect.render_page_count(&simple_page).is_err());

        let non_simple_page = PageRequest::new(
            FindRequest::new(table.clone())
                .columns(Selection::Columns(vec![SelectColumn::column("id_")]))
                .criteria(missing_right()),
            Pageable::new(1, 10),
        );
        assert!(dialect.render_page_count(&non_simple_page).is_err());

        let valid = Condition::Expr(Expr::column_equals("id_", 1i64));
        let multi = Criteria::new(vec![valid.clone(), Condition::Expr(Expr {
            left: Literal::column("n"),
            op: CriteriaOp::Eq,
            right: None,
        })]);
        assert!(dialect
            .render_find(&FindRequest::new(table.clone()).criteria(multi))
            .is_err());

        let joint = Joint::and(vec![valid.clone(), Condition::Expr(Expr {
            left: Literal::column("n"),
            op: CriteriaOp::Eq,
            right: None,
        })]);
        assert!(dialect
            .render_find(
                &FindRequest::new(table.clone())
                    .criteria(Criteria::single(Condition::Joint(joint))),
            )
            .is_err());

        let in_nested_error = Criteria::single(Condition::Expr(Expr {
            left: Literal::column("id_"),
            op: CriteriaOp::In,
            right: Some(Literal::List(vec![error_list()])),
        }));
        assert!(dialect
            .render_find(&FindRequest::new(table.clone()).criteria(in_nested_error))
            .is_err());

        let in_computed_error = Criteria::single(Condition::Expr(Expr {
            left: Literal::column("id_"),
            op: CriteriaOp::In,
            right: Some(bad_computed()),
        }));
        assert!(dialect
            .render_find(&FindRequest::new(table.clone()).criteria(in_computed_error))
            .is_err());

        let like_list_error = Criteria::single(Condition::Expr(Expr {
            left: Literal::column("name"),
            op: CriteriaOp::Like,
            right: Some(error_list()),
        }));
        assert!(dialect
            .render_find(&FindRequest::new(table.clone()).criteria(like_list_error))
            .is_err());

        let compare_list_error = Criteria::single(Condition::Expr(Expr {
            left: Literal::column("name"),
            op: CriteriaOp::Eq,
            right: Some(error_list()),
        }));
        assert!(dialect
            .render_find(&FindRequest::new(table.clone()).criteria(compare_list_error))
            .is_err());

        let format_target_error = Criteria::single(Condition::Expr(Expr {
            left: Literal::function(
                ComputedOp::FormatDate,
                vec![error_list(), Literal::Value(Value::String("Y".into()))],
            ),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        }));
        assert!(dialect
            .render_find(&FindRequest::new(table.clone()).criteria(format_target_error))
            .is_err());

        let format_pattern_error = Criteria::single(Condition::Expr(Expr {
            left: Literal::function(
                ComputedOp::FormatDate,
                vec![Literal::column("d"), error_list()],
            ),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        }));
        assert!(dialect
            .render_find(&FindRequest::new(table.clone()).criteria(format_pattern_error))
            .is_err());

        let function_arg_error = Criteria::single(Condition::Expr(Expr {
            left: Literal::function(ComputedOp::Concat, vec![error_list()]),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        }));
        assert!(dialect
            .render_find(&FindRequest::new(table.clone()).criteria(function_arg_error))
            .is_err());

        let bad_condition = Condition::Expr(Expr {
            left: Literal::column("n"),
            op: CriteriaOp::Eq,
            right: None,
        });
        let case_condition_error = Criteria::single(Condition::Expr(Expr {
            left: Literal::Computed(ComputedLiteral::CaseThen {
                branches: vec![(bad_condition.clone(), Literal::Value(Value::Int(1)))],
                otherwise: None,
            }),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        }));
        assert!(dialect
            .render_find(&FindRequest::new(table.clone()).criteria(case_condition_error))
            .is_err());

        let case_literal_error = Criteria::single(Condition::Expr(Expr {
            left: Literal::Computed(ComputedLiteral::CaseThen {
                branches: vec![(valid.clone(), error_list())],
                otherwise: None,
            }),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        }));
        assert!(dialect
            .render_find(&FindRequest::new(table.clone()).criteria(case_literal_error))
            .is_err());

        let case_otherwise_error = Criteria::single(Condition::Expr(Expr {
            left: Literal::Computed(ComputedLiteral::CaseThen {
                branches: vec![(valid.clone(), Literal::Value(Value::Int(1)))],
                otherwise: Some(Box::new(error_list())),
            }),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        }));
        assert!(dialect
            .render_find(&FindRequest::new(table.clone()).criteria(case_otherwise_error))
            .is_err());

        let selection_error = FindRequest::new(table.clone())
            .columns(Selection::Columns(vec![SelectColumn::new(error_list())]));
        assert!(dialect.render_find(&selection_error).is_err());

        assert!(dialect
            .render_count(&table, &missing_right(), &[])
            .is_err());

        let mut update_values = Row::new();
        update_values.insert("v".to_string(), Value::Int(1));
        assert!(dialect
            .render_update(&UpdateRequest::new(
                table.clone(),
                missing_right(),
                update_values,
            ))
            .is_err());
        assert!(dialect
            .render_delete(&DeleteRequest::new(table.clone(), missing_right()))
            .is_err());
    }
}

#[test]
fn computed_functions_report_missing_arguments_for_every_operation() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let table = TableRef::new("items");
    let column = || Literal::column("d");
    let unary_or_binary = [
        ComputedOp::Add,
        ComputedOp::Subtract,
        ComputedOp::Multiply,
        ComputedOp::Divide,
        ComputedOp::Modulus,
        ComputedOp::YearOf,
        ComputedOp::HalfYearOf,
        ComputedOp::QuarterOf,
        ComputedOp::MonthOf,
        ComputedOp::WeekOfYear,
        ComputedOp::WeekOfMonth,
        ComputedOp::DayOfMonth,
        ComputedOp::DayOfWeek,
        ComputedOp::YearDiff,
        ComputedOp::MonthDiff,
        ComputedOp::DayDiff,
        ComputedOp::MoveDate,
        ComputedOp::FormatDate,
        ComputedOp::CharLength,
    ];
    for op in unary_or_binary {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: Literal::function(op, Vec::new()),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(1))),
            }),
        ));
        assert!(pg.render_find(&request).is_err(), "pg missing arg0 {op:?}");
        assert!(mysql.render_find(&request).is_err(), "mysql missing arg0 {op:?}");
    }
    let two_arg_ops = [
        ComputedOp::Modulus,
        ComputedOp::YearDiff,
        ComputedOp::MonthDiff,
        ComputedOp::DayDiff,
        ComputedOp::MoveDate,
        ComputedOp::FormatDate,
    ];
    for op in two_arg_ops {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: Literal::function(op, vec![column()]),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(1))),
            }),
        ));
        let pg_error = pg.render_find(&request).unwrap_err();
        assert!(pg_error.to_string().contains("computed expression misses argument 1"), "pg missing arg1 {op:?}: {pg_error}");
        let mysql_error = mysql.render_find(&request).unwrap_err();
        assert!(mysql_error.to_string().contains("computed expression misses argument 1"), "mysql missing arg1 {op:?}: {mysql_error}");
    }
}

#[test]
fn unnamed_indexes_render_auto_names_for_unique_and_plain_indexes() {
    let pg = PostgresDialect::new();
    let mysql = MySqlDialect::new();
    let table = TableRef::new("items");
    let spec = TableSpec::new(
        table.clone(),
        vec![ColumnSpec::new(
            "v",
            ColumnType::BigInt,
        )],
    )
    .indexes(vec![
        IndexSpec::new(None, vec!["v".into()], true),
        IndexSpec::new(None, vec!["v".into()], false),
    ]);
    let pg_statements = pg
        .render_schema(&SchemaChange::create_table(spec.clone()))
        .unwrap();
    assert!(pg_statements[0].sql.contains("CREATE TABLE \"items\""));
    assert!(pg_statements[1]
        .sql
        .contains("CREATE UNIQUE INDEX \"u_items_1\" ON \"items\" (\"v\")"));
    assert!(pg_statements[2]
        .sql
        .contains("CREATE INDEX \"i_items_2\" ON \"items\" (\"v\")"));

    let mysql_statements = mysql
        .render_schema(&SchemaChange::create_table(spec))
        .unwrap();
    assert!(mysql_statements[0]
        .sql
        .contains("UNIQUE INDEX `u_items_1` (`v`)"));
    assert!(mysql_statements[0]
        .sql
        .contains("INDEX `i_items_2` (`v`)"));

    for (index, expected) in [
        (IndexSpec::new(None, vec!["v".into()], true), "u_items_1"),
        (IndexSpec::new(None, vec!["v".into()], false), "i_items_1"),
    ] {
        let pg_index = pg
            .render_schema(&SchemaChange::CreateIndex {
                table: table.clone(),
                index: index.clone(),
            })
            .unwrap();
        assert!(pg_index[0].sql.contains(expected));
        let mysql_index = mysql
            .render_schema(&SchemaChange::CreateIndex {
                table: table.clone(),
                index,
            })
            .unwrap();
        assert!(mysql_index[0].sql.contains(expected));
    }
}

#[test]
fn render_find_propagates_lock_clause_errors() {
    let dialect = BlankClauseDialect {
        inner: PostgresDialect::new(),
    };
    let request = FindRequest::new(TableRef::new("items")).lock(RowLock::ForUpdateSkipLocked);
    assert_eq!(
        dialect.render_find(&request).unwrap_err(),
        StorageError::invalid_criteria("lock clause failed")
    );
}

#[test]
fn restricted_dialect_covers_every_renderer_branch() {
    let full = || {
        RestrictedDialect::new(
            Box::new(MySqlDialect::new()),
            MySqlDialect::new().capabilities(),
        )
    };
    let pg_full = RestrictedDialect::new(
        Box::new(PostgresDialect::new()),
        PostgresDialect::new().capabilities(),
    );
    let blank_full = RestrictedDialect::new(
        Box::new(BlankClauseDialect {
            inner: PostgresDialect::new(),
        }),
        PostgresDialect::new().capabilities(),
    );
    let dialect = full();
    let table = TableRef::new("items");
    let qualified = TableRef::qualified("app", "items");
    let column = || Literal::column("n");
    let one = || Literal::Value(Value::Int(1));
    let missing_right = || {
        Criteria::single(Condition::Expr(Expr {
            left: column(),
            op: CriteriaOp::Eq,
            right: None,
        }))
    };

    for op in [
        CriteriaOp::IsEmpty,
        CriteriaOp::IsNotEmpty,
        CriteriaOp::IsBlank,
        CriteriaOp::IsNotBlank,
    ] {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: column(),
                op,
                right: None,
            }),
        ));
        dialect.render_find(&request).unwrap();
    }
    for (op, right) in [
        (CriteriaOp::Eq, Literal::Value(Value::Null)),
        (CriteriaOp::Ne, Literal::Value(Value::Null)),
        (CriteriaOp::Lt, Literal::Value(Value::Null)),
        (CriteriaOp::Eq, one()),
        (CriteriaOp::Ne, one()),
        (CriteriaOp::Lt, one()),
        (CriteriaOp::Le, one()),
        (CriteriaOp::Gt, one()),
        (CriteriaOp::Ge, one()),
    ] {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: column(),
                op,
                right: Some(right),
            }),
        ));
        dialect.render_find(&request).unwrap();
    }
    for op in [CriteriaOp::In, CriteriaOp::NotIn] {
        for right in [
            Literal::Value(Value::Array(vec![Value::Int(1)])),
            Literal::Value(Value::String("1, 2,".into())),
            Literal::Value(Value::Null),
            Literal::Value(Value::Int(5)),
            Literal::List(vec![one(), Literal::Value(Value::String("a".into()))]),
            Literal::Column(ColumnRef::new("other")),
            Literal::function(ComputedOp::YearOf, vec![Literal::column("created_at")]),
        ] {
            let request = FindRequest::new(table.clone()).criteria(Criteria::single(
                Condition::Expr(Expr {
                    left: column(),
                    op,
                    right: Some(right),
                }),
            ));
            dialect.render_find(&request).unwrap();
        }
    }
    for op in [CriteriaOp::Like, CriteriaOp::NotLike] {
        for right in [
            Literal::Value(Value::String("a".into())),
            Literal::Value(Value::Null),
            Literal::Value(Value::Int(3)),
            Literal::Column(ColumnRef::new("pattern")),
            Literal::function(
                ComputedOp::Concat,
                vec![Literal::column("a"), Literal::column("b")],
            ),
        ] {
            let request = FindRequest::new(table.clone()).criteria(Criteria::single(
                Condition::Expr(Expr {
                    left: column(),
                    op,
                    right: Some(right),
                }),
            ));
            dialect.render_find(&request).unwrap();
        }
    }
    for (op, right) in [
        (CriteriaOp::In, None),
        (CriteriaOp::Like, None),
        (CriteriaOp::Eq, None),
        (CriteriaOp::In, Some(Literal::List(vec![Literal::List(Vec::new())]))),
        (CriteriaOp::In, Some(Literal::function(ComputedOp::Modulus, vec![one()]))),
        (CriteriaOp::Like, Some(Literal::List(Vec::new()))),
        (CriteriaOp::Eq, Some(Literal::List(Vec::new()))),
    ] {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: column(),
                op,
                right: if right.is_none() { None } else { right },
            }),
        ));
        assert!(dialect.render_find(&request).is_err());
    }
    assert!(dialect
        .render_find(
            &FindRequest::new(table.clone())
                .criteria(Criteria::new(vec![
                    Condition::Expr(Expr::column_equals("id_", 1i64)),
                    Condition::Expr(Expr {
                        left: column(),
                        op: CriteriaOp::Eq,
                        right: None,
                    }),
                ]))
        )
        .is_err());

    for op in [JointOp::And, JointOp::Or] {
        let empty = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Joint(Joint {
                op,
                children: Vec::new(),
            }),
        ));
        dialect.render_find(&empty).unwrap();
        let joint = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Joint(Joint {
                op,
                children: vec![
                    Condition::Expr(Expr::column_equals("id_", 1i64)),
                    Condition::Expr(Expr {
                        left: column(),
                        op: CriteriaOp::Eq,
                        right: None,
                    }),
                ],
            }),
        ));
        assert!(dialect.render_find(&joint).is_err());
        let success_joint = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Joint(Joint {
                op,
                children: vec![
                    Condition::Expr(Expr::column_equals("id_", 1i64)),
                    Condition::Expr(Expr::column_equals("n", 2i64)),
                ],
            }),
        ));
        dialect.render_find(&success_joint).unwrap();
    }

    let computed_args: Vec<(ComputedOp, Vec<Literal>)> = vec![
        (ComputedOp::Add, vec![column(), one(), one()]),
        (ComputedOp::Subtract, vec![column(), one()]),
        (ComputedOp::Multiply, vec![column(), one()]),
        (ComputedOp::Divide, vec![column(), one()]),
        (ComputedOp::Modulus, vec![column(), one()]),
        (ComputedOp::YearOf, vec![Literal::column("d")]),
        (ComputedOp::HalfYearOf, vec![Literal::column("d")]),
        (ComputedOp::QuarterOf, vec![Literal::column("d")]),
        (ComputedOp::MonthOf, vec![Literal::column("d")]),
        (ComputedOp::WeekOfYear, vec![Literal::column("d")]),
        (ComputedOp::WeekOfMonth, vec![Literal::column("d")]),
        (ComputedOp::DayOfMonth, vec![Literal::column("d")]),
        (ComputedOp::DayOfWeek, vec![Literal::column("d")]),
        (ComputedOp::Concat, vec![column(), Literal::column("b")]),
        (ComputedOp::YearDiff, vec![Literal::column("a"), Literal::column("b")]),
        (ComputedOp::MonthDiff, vec![Literal::column("a"), Literal::column("b")]),
        (ComputedOp::DayDiff, vec![Literal::column("a"), Literal::column("b")]),
        (ComputedOp::MoveDate, vec![Literal::column("a"), one()]),
        (ComputedOp::CharLength, vec![column()]),
    ];
    for (op, args) in computed_args {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: Literal::function(op, args),
                op: CriteriaOp::Eq,
                right: Some(one()),
            }),
        ));
        dialect.render_find(&request).unwrap();
    }
    for (args, expected) in [
        (
            vec![
                Literal::column("created_at"),
                Literal::Value(Value::String("YMD".into())),
            ],
            "%Y%m%d",
        ),
        (
            vec![Literal::column("created_at"), Literal::Value(Value::Int(2026))],
            "2026",
        ),
        (
            vec![Literal::column("created_at"), Literal::column("fmt")],
            "CAST",
        ),
    ] {
        let statement = dialect
            .render_find(&FindRequest::new(table.clone()).criteria(Criteria::single(
                Condition::Expr(Expr {
                    left: Literal::function(ComputedOp::FormatDate, args),
                    op: CriteriaOp::Eq,
                    right: Some(one()),
                }),
            )))
            .unwrap();
        let rendered = format!("{} {:?}", statement.sql, statement.params);
        assert!(rendered.contains(expected), "{rendered}");
    }
    for (args, should_error) in [
        (vec![Literal::List(Vec::new()), Literal::Value(Value::String("Y".into()))], true),
        (vec![Literal::column("d"), Literal::List(Vec::new())], true),
    ] {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: Literal::function(ComputedOp::FormatDate, args),
                op: CriteriaOp::Eq,
                right: Some(one()),
            }),
        ));
        let result = dialect.render_find(&request);
        assert_eq!(result.is_err(), should_error);
    }
    let request = FindRequest::new(table.clone()).criteria(Criteria::single(
        Condition::Expr(Expr {
            left: Literal::function(ComputedOp::Concat, vec![Literal::List(Vec::new())]),
            op: CriteriaOp::Eq,
            right: Some(one()),
        }),
    ));
    assert!(dialect.render_find(&request).is_err());

    let valid_condition = || Condition::Expr(Expr::column_equals("status", "open"));
    for (case, should_error) in [
        (
            ComputedLiteral::CaseThen {
                branches: vec![(valid_condition(), one())],
                otherwise: Some(Box::new(Literal::Value(Value::Int(0)))),
            },
            false,
        ),
        (
            ComputedLiteral::CaseThen {
                branches: vec![(valid_condition(), Literal::column("v"))],
                otherwise: None,
            },
            false,
        ),
        (
            ComputedLiteral::CaseThen {
                branches: vec![(
                    Condition::Expr(Expr {
                        left: column(),
                        op: CriteriaOp::Eq,
                        right: None,
                    }),
                    one(),
                )],
                otherwise: None,
            },
            true,
        ),
        (
            ComputedLiteral::CaseThen {
                branches: vec![(valid_condition(), Literal::List(Vec::new()))],
                otherwise: None,
            },
            true,
        ),
        (
            ComputedLiteral::CaseThen {
                branches: vec![(valid_condition(), one())],
                otherwise: Some(Box::new(Literal::List(Vec::new()))),
            },
            true,
        ),
    ] {
        let request = FindRequest::new(table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr {
                left: Literal::Computed(case),
                op: CriteriaOp::Eq,
                right: Some(one()),
            }),
        ));
        assert_eq!(dialect.render_find(&request).is_err(), should_error);
    }

    for aggregate in [
        Aggregate::Count,
        Aggregate::CountDistinct,
        Aggregate::Sum,
        Aggregate::Avg,
        Aggregate::Max,
        Aggregate::Min,
    ] {
        let request = FindRequest::new(table.clone()).columns(Selection::Columns(vec![
            SelectColumn::column("status"),
            SelectColumn::aggregated(Literal::column("amount"), aggregate, "total"),
        ]));
        dialect.render_find(&request).unwrap();
    }
    let flagged = FindRequest::new(table.clone()).columns(Selection::Columns(vec![
        SelectColumn {
            expression: Literal::column("g"),
            alias: Some("  ".into()),
            aggregate: None,
        },
        SelectColumn {
            expression: Literal::function(ComputedOp::YearOf, vec![Literal::column("d")]),
            alias: Some("year".into()),
            aggregate: None,
        },
    ]));
    dialect.render_find(&flagged).unwrap();
    for (selection, should_error) in [
        (Selection::Columns(Vec::new()), true),
        (
            Selection::Columns(vec![SelectColumn::new(Literal::List(Vec::new()))]),
            true,
        ),
        (
            Selection::Columns(vec![SelectColumn::new(Literal::Column(
                ColumnRef::qualified("t", "n"),
            ))]),
            false,
        ),
        (
            Selection::Columns(vec![SelectColumn::new(Literal::Column(
                ColumnRef::qualified("  ", "n"),
            ))]),
            false,
        ),
    ] {
        let request = FindRequest::new(table.clone()).columns(selection);
        assert_eq!(dialect.render_find(&request).is_err(), should_error);
    }

    for request in [
        FindRequest::new(table.clone()).distinct(true),
        FindRequest::new(table.clone()).sort(vec![SortKey::asc("a")]),
        FindRequest::new(table.clone()).sort(vec![SortKey::asc("a"), SortKey::desc("b")]),
        FindRequest::new(table.clone()).limit(1),
        FindRequest::new(table.clone()).offset(2),
        FindRequest::new(table.clone()).limit(3).offset(4),
        FindRequest::new(qualified.clone()),
        FindRequest::new(qualified.clone()).lock(RowLock::ForUpdate),
        FindRequest::new(table.clone()).lock(RowLock::ForUpdateNoWait),
        FindRequest::new(table.clone()).lock(RowLock::ForUpdateSkipLocked),
    ] {
        dialect.render_find(&request).unwrap();
    }
    let hints = vec![
        QueryHint::max_execution_time_ms(100),
        QueryHint::read_only(),
        QueryHint::lock_timeout_ms(1500),
        QueryHint::Custom {
            name: "IDX".into(),
            value: "1".into(),
        },
    ];
    dialect
        .render_find(&FindRequest::new(table.clone()).hints(hints.clone()))
        .unwrap();
    let bad_hint = vec![QueryHint::Custom {
        name: "bad-name".into(),
        value: "1".into(),
    }];
    assert!(dialect
        .render_find(&FindRequest::new(table.clone()).hints(bad_hint.clone()))
        .is_err());
    assert!(pg_full
        .render_find(&FindRequest::new(table.clone()).hints(hints.clone()))
        .is_err());
    assert!(dialect
        .render_find(&FindRequest::new(table.clone()).criteria(missing_right()))
        .is_err());
    assert!(dialect
        .render_find(&FindRequest::new(table.clone()).columns(Selection::Columns(vec![
            SelectColumn::new(Literal::function(ComputedOp::Modulus, vec![one()])),
        ])))
        .is_err());

    blank_full
        .render_find(
            &FindRequest::new(table.clone())
                .limit(2)
                .offset(1)
                .lock(RowLock::ForUpdate),
        )
        .unwrap();
    assert!(blank_full
        .render_find(&FindRequest::new(table.clone()).lock(RowLock::ForUpdateSkipLocked))
        .is_err());
    pg_full
        .render_find(&FindRequest::new(table.clone()).lock(RowLock::ForUpdate))
        .unwrap();
    pg_full
        .render_find(&FindRequest::new(table.clone()).criteria(Criteria::single(valid_condition())))
        .unwrap();
    assert!(pg_full
        .render_find(&FindRequest::new(table.clone()).criteria(missing_right()))
        .is_err());

    dialect
        .render_count(&table, &Criteria::empty(), &hints)
        .unwrap();
    assert!(dialect
        .render_count(&table, &missing_right(), &[])
        .is_err());
    dialect
        .render_exists(&table, &Criteria::empty(), &hints)
        .unwrap();
    assert!(dialect
        .render_exists(&table, &missing_right(), &[])
        .is_err());
    assert!(dialect
        .render_exists(&table, &Criteria::empty(), &bad_hint)
        .is_err());

    dialect
        .render_page_count(&PageRequest::new(
            FindRequest::new(table.clone()),
            Pageable::new(1, 10),
        ))
        .unwrap();
    dialect
        .render_page_count(&PageRequest::new(
            FindRequest::new(table.clone())
                .columns(Selection::Columns(vec![SelectColumn::column("id_")]))
                .distinct(true),
            Pageable::new(1, 10),
        ))
        .unwrap();
    assert!(dialect
        .render_page_count(&PageRequest::new(
            FindRequest::new(table.clone()).criteria(missing_right()),
            Pageable::new(1, 10),
        ))
        .is_err());
    assert!(dialect
        .render_page_count(&PageRequest::new(
            FindRequest::new(table.clone())
                .columns(Selection::Columns(vec![SelectColumn::column("id_")]))
                .criteria(missing_right()),
            Pageable::new(1, 10),
        ))
        .is_err());

    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(1));
    row.insert("note".to_string(), Value::Null);
    dialect.render_insert(&table, &[row.clone()]).unwrap();
    dialect.render_insert(&table, &[row.clone(), row.clone()]).unwrap();
    assert!(dialect.render_insert(&table, &[]).is_err());
    assert!(dialect.render_insert(&table, &[Row::new()]).is_err());
    let mut other = Row::new();
    other.insert("name".to_string(), Value::String("a".into()));
    assert!(dialect.render_insert(&table, &[row.clone(), other]).is_err());
    dialect.render_insert(&qualified, &[row.clone()]).unwrap();

    let mut values = Row::new();
    values.insert("note".to_string(), Value::Null);
    values.insert("name".to_string(), Value::String("b".into()));
    dialect
        .render_update(&UpdateRequest::new(
            table.clone(),
            Criteria::single(valid_condition()),
            values.clone(),
        ))
        .unwrap();
    assert!(dialect
        .render_update(&UpdateRequest::new(
            table.clone(),
            Criteria::empty(),
            values.clone(),
        ))
        .is_err());
    assert!(dialect
        .render_update(&UpdateRequest::new(
            table.clone(),
            Criteria::single(valid_condition()),
            Row::new(),
        ))
        .is_err());
    assert!(dialect
        .render_update(&UpdateRequest::new(
            table.clone(),
            missing_right(),
            values,
        ))
        .is_err());
    let mut empty_update_values = Row::new();
    empty_update_values.insert("note".to_string(), Value::Null);
    dialect
        .render_update(&UpdateRequest {
            table: table.clone(),
            criteria: Criteria::single(valid_condition()),
            values: empty_update_values,
            hints: hints.clone(),
        })
        .unwrap();

    dialect
        .render_delete(&DeleteRequest::new(
            table.clone(),
            Criteria::single(valid_condition()),
        ))
        .unwrap();
    assert!(dialect
        .render_delete(&DeleteRequest::new(table.clone(), Criteria::empty()))
        .is_err());
    assert!(dialect
        .render_delete(&DeleteRequest::new(table.clone(), missing_right()))
        .is_err());
    dialect
        .render_delete(&DeleteRequest {
            table: table.clone(),
            criteria: Criteria::single(valid_condition()),
            hints,
        })
        .unwrap();
}
