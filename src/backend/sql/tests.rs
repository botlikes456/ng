use crate::model::{FactorType, Row, Value};
use crate::storage::{
    ColumnSpec, ColumnType, Condition, Criteria, CriteriaOp, DeleteRequest, Expr, FindRequest,
    IndexSpec, Literal, PageRequest, Pageable, RowLock, SchemaChange, SelectColumn, Selection,
    SortDirection, SortKey, TableRef, TableSpec, UpdateRequest,
};

use super::dialect::SqlDialect;
use super::mysql::MySqlDialect;
use super::postgres::PostgresDialect;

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
                crate::storage::Aggregate::Sum,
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
                crate::storage::ComputedOp::YearOf,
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
        .hints(vec![crate::storage::QueryHint::max_execution_time_ms(500)]);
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
        serde_json::from_str(include_str!("../../../tests/golden/sql_queries.json")).unwrap();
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
        let expected = fixture
            .get(name)
            .unwrap_or_else(|| panic!("missing fixture {name}"));
        assert_eq!(
            statement.sql,
            expected["sql"].as_str().unwrap(),
            "case {name}"
        );
        assert_eq!(
            serde_json::to_value(&statement.params).unwrap(),
            expected["params"],
            "case {name}"
        );
    }
}
