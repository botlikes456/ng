use std::str::FromStr;

use bigdecimal::BigDecimal;
use chrono::{NaiveDate, NaiveTime};
use indexmap::IndexMap;
use ng_model::{FactorType, Row, Value};
use ng_storage::{
    BackendKind, Capability, ColumnSpec, ColumnType, ComputedOp, Condition, Criteria, CriteriaOp,
    DeleteRequest, Expr, FindRequest, IndexSpec, Literal, PageRequest, Pageable, RowLock,
    SchemaChange, SchemaDelta, SortDirection, SortKey, StorageError, TableRef, TableSpec,
    UpdateRequest,
};

use super::dialect::SqlDialect;
use super::mssql::MsSqlDialect;
use super::statement::SqlStatement;

fn row_with(pairs: &[(&str, Value)]) -> Row {
    let mut row = Row::new();
    for (key, value) in pairs {
        row.insert((*key).to_string(), value.clone());
    }
    row
}

fn describe_row(column: &str, data_type: &str, nullable: &str) -> Row {
    row_with(&[
        ("column_name", Value::String(column.to_string())),
        ("data_type", Value::String(data_type.to_string())),
        ("is_nullable", Value::String(nullable.to_string())),
    ])
}

#[test]
#[allow(clippy::default_constructed_unit_structs)]
fn mssql_capabilities_match_dialect_support() {
    let dialect = MsSqlDialect::default();
    let capabilities = dialect.capabilities();
    assert_eq!(capabilities.backend, BackendKind::MsSql);
    for capability in [
        Capability::Transactions,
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
    ] {
        assert!(capabilities.supports(capability), "{capability:?}");
    }
    for capability in [
        Capability::Savepoints,
        Capability::RowLock,
        Capability::RowLockNoWait,
        Capability::NativeJson,
        Capability::QueryHints,
    ] {
        assert!(!capabilities.supports(capability), "{capability:?}");
    }
}

#[test]
fn mssql_renders_find_with_like_sort_and_pagination() {
    let dialect = MsSqlDialect::new();
    let request = FindRequest {
        table: TableRef::new("topic_orders"),
        selection: ng_storage::Selection::All,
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
    };
    let statement = dialect.render_find(&request).unwrap();
    assert_eq!(
        statement.sql,
        "SELECT * FROM [topic_orders] WHERE (LOWER([status]) LIKE LOWER(@P1)) ORDER BY [amount] DESC OFFSET 5 ROWS FETCH NEXT 10 ROWS ONLY"
    );
    assert_eq!(statement.params, vec![Value::String("%paid%".to_string())]);

    let negated = Expr {
        left: Literal::column("status"),
        op: CriteriaOp::NotLike,
        right: Some(Literal::Value(Value::String("paid".to_string()))),
    };
    let statement = dialect
        .render_find(
            &FindRequest::new("topic_orders").criteria(Criteria::single(Condition::Expr(negated))),
        )
        .unwrap();
    assert_eq!(
        statement.sql,
        "SELECT * FROM [topic_orders] WHERE (LOWER([status]) NOT LIKE LOWER(@P1))"
    );
}

#[test]
fn mssql_renders_pagination_variants_and_order_fallback() {
    let dialect = MsSqlDialect::new();
    assert_eq!(
        dialect.pagination_clause(Some(10), Some(5)),
        "OFFSET 5 ROWS FETCH NEXT 10 ROWS ONLY"
    );
    assert_eq!(
        dialect.pagination_clause(Some(10), None),
        "OFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY"
    );
    assert_eq!(dialect.pagination_clause(None, Some(4)), "OFFSET 4 ROWS");
    assert_eq!(dialect.pagination_clause(None, None), "");
    assert_eq!(dialect.order_by_fallback(), Some("ORDER BY (SELECT NULL)"));
    assert_eq!(
        dialect.insert_chunk_size(0),
        1000
    );
    assert_eq!(dialect.insert_chunk_size(3), 666);
    assert_eq!(dialect.insert_chunk_size(1), 1000);
    assert_eq!(dialect.insert_chunk_size(5000), 1);

    let statement = dialect
        .render_find(&FindRequest::new("items").limit(5))
        .unwrap();
    assert_eq!(
        statement.sql,
        "SELECT * FROM [items] ORDER BY (SELECT NULL) OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY"
    );
    let statement = dialect
        .render_find(&FindRequest::new("items").offset(2))
        .unwrap();
    assert_eq!(
        statement.sql,
        "SELECT * FROM [items] ORDER BY (SELECT NULL) OFFSET 2 ROWS"
    );
    let statement = dialect.render_exists(&TableRef::new("items"), &Criteria::empty(), &[]).unwrap();
    assert_eq!(
        statement.sql,
        "SELECT 1 FROM [items] ORDER BY (SELECT NULL) OFFSET 0 ROWS FETCH NEXT 1 ROWS ONLY"
    );
}

#[test]
fn mssql_renders_skip_locked_table_hint_and_rejects_locks() {
    let dialect = MsSqlDialect::new();
    let statement = dialect
        .render_find(&FindRequest::new("items").lock(RowLock::ForUpdateSkipLocked))
        .unwrap();
    assert_eq!(
        statement.sql,
        "SELECT * FROM [items] WITH (UPDLOCK, READPAST)"
    );
    assert_eq!(dialect.lock_clause(RowLock::ForUpdateSkipLocked).unwrap(), "");
    for (lock, capability) in [
        (RowLock::ForUpdate, Capability::RowLock),
        (RowLock::ForUpdateNoWait, Capability::RowLockNoWait),
    ] {
        let error = dialect.lock_clause(lock).unwrap_err();
        assert_eq!(
            error,
            StorageError::UnsupportedCapability {
                backend: BackendKind::MsSql,
                capability
            }
        );
        let error = dialect
            .render_find(&FindRequest::new("items").lock(lock))
            .unwrap_err();
        assert!(matches!(
            error,
            StorageError::UnsupportedCapability { .. }
        ));
    }
    let error = dialect
        .render_find(&FindRequest::new("items").hints(vec![ng_storage::QueryHint::ReadOnly]))
        .unwrap_err();
    assert!(matches!(
        error,
        StorageError::UnsupportedCapability {
            capability: Capability::QueryHints,
            ..
        }
    ));
    assert_eq!(dialect.hint_prefix(&[]).unwrap(), "");
    let error = dialect
        .hint_prefix(&[ng_storage::QueryHint::ReadOnly])
        .unwrap_err();
    assert!(matches!(
        error,
        StorageError::UnsupportedCapability {
            capability: Capability::QueryHints,
            ..
        }
    ));
}

#[test]
fn mssql_quotes_identifiers_and_tables() {
    let dialect = MsSqlDialect::new();
    assert_eq!(dialect.quote_identifier("a]b"), "[a]]b]");
    let statement = dialect
        .render_find(&FindRequest::new(
            TableRef::new("orders").with_namespace(Some("tenant".to_string())),
        ))
        .unwrap();
    assert_eq!(statement.sql, "SELECT * FROM [tenant].[orders]");
    let statement = dialect
        .render_find(&FindRequest::new(
            TableRef::new("orders").with_namespace(Some("  ".to_string())),
        ))
        .unwrap();
    assert_eq!(statement.sql, "SELECT * FROM [orders]");
    let statement = dialect
        .render_insert(&TableRef::new("orders"), &[row_with(&[("id_", Value::Int(1))])])
        .unwrap();
    assert_eq!(statement.sql, "INSERT INTO [orders] ([id_]) VALUES (@P1)");
    let mut values = Row::new();
    values.insert("name".to_string(), Value::String("x".to_string()));
    let update = dialect
        .render_update(&UpdateRequest::new(
            TableRef::new("orders"),
            Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
            values,
        ))
        .unwrap();
    assert_eq!(
        update.sql,
        "UPDATE [orders] SET [name] = @P1 WHERE ([id_] = @P2)"
    );
    let delete = dialect
        .render_delete(&DeleteRequest::new(
            TableRef::new("orders"),
            Criteria::single(Condition::Expr(Expr::column_equals("id_", 1i64))),
        ))
        .unwrap();
    assert_eq!(delete.sql, "DELETE FROM [orders] WHERE ([id_] = @P1)");
}

#[test]
fn mssql_renders_all_computed_operations() {
    let dialect = MsSqlDialect::new();
    let args = |values: &[&str]| -> Vec<String> { values.iter().map(|v| v.to_string()).collect() };
    let cases: Vec<(ComputedOp, Vec<String>, &str)> = vec![
        (ComputedOp::Add, args(&["a", "b", "c"]), "(CONVERT(DECIMAL(24, 8), a) + CONVERT(DECIMAL(24, 8), b) + CONVERT(DECIMAL(24, 8), c))"),
        (ComputedOp::Subtract, args(&["a", "b"]), "(CONVERT(DECIMAL(24, 8), a) - CONVERT(DECIMAL(24, 8), b))"),
        (ComputedOp::Multiply, args(&["a", "b"]), "(CONVERT(DECIMAL(24, 8), a) * CONVERT(DECIMAL(24, 8), b))"),
        (ComputedOp::Divide, args(&["a", "b"]), "(CONVERT(DECIMAL(24, 8), a) / CONVERT(DECIMAL(24, 8), b))"),
        (ComputedOp::Modulus, args(&["a", "b"]), "(CONVERT(DECIMAL(24, 8), a) % CONVERT(DECIMAL(24, 8), b))"),
        (ComputedOp::YearOf, args(&["d"]), "YEAR(d)"),
        (ComputedOp::HalfYearOf, args(&["d"]), "(CASE WHEN MONTH(d) <= 6 THEN 1 ELSE 2 END)"),
        (ComputedOp::QuarterOf, args(&["d"]), "dbo.quarter(d)"),
        (ComputedOp::MonthOf, args(&["d"]), "MONTH(d)"),
        (ComputedOp::WeekOfYear, args(&["d"]), "dbo.week(d)"),
        (ComputedOp::WeekOfMonth, args(&["d"]), "dbo.weekofmonth(d)"),
        (ComputedOp::DayOfMonth, args(&["d"]), "DAY(d)"),
        (ComputedOp::DayOfWeek, args(&["d"]), "DATEPART(WEEKDAY, d)"),
        (ComputedOp::Concat, args(&["a", "b", "c"]), "CONCAT(a, b, c)"),
        (ComputedOp::YearDiff, args(&["a", "b"]), "dbo.yeardiff(a, b)"),
        (ComputedOp::MonthDiff, args(&["a", "b"]), "DATEDIFF(MONTH, b, a)"),
        (ComputedOp::DayDiff, args(&["a", "b"]), "DATEDIFF(DAY, b, a)"),
        (ComputedOp::MoveDate, args(&["a", "b"]), "dbo.movedate(a, b)"),
        (ComputedOp::FormatDate, args(&["a", "b"]), "FORMAT(a, b)"),
        (ComputedOp::CharLength, args(&["a"]), "(LEN(ISNULL(a, N'') + N'|') - 1)"),
    ];
    for (op, values, expected) in cases {
        assert_eq!(dialect.render_computed(op, values).unwrap(), expected, "{op:?}");
    }
    for (op, values) in [
        (ComputedOp::Add, Vec::new()),
        (ComputedOp::Modulus, args(&["a"])),
        (ComputedOp::YearOf, Vec::new()),
        (ComputedOp::HalfYearOf, Vec::new()),
        (ComputedOp::QuarterOf, Vec::new()),
        (ComputedOp::MonthOf, Vec::new()),
        (ComputedOp::WeekOfYear, Vec::new()),
        (ComputedOp::WeekOfMonth, Vec::new()),
        (ComputedOp::DayOfMonth, Vec::new()),
        (ComputedOp::DayOfWeek, Vec::new()),
        (ComputedOp::YearDiff, args(&["a"])),
        (ComputedOp::MonthDiff, args(&["a"])),
        (ComputedOp::DayDiff, args(&["a"])),
        (ComputedOp::MoveDate, args(&["a"])),
        (ComputedOp::FormatDate, args(&["a"])),
        (ComputedOp::CharLength, Vec::new()),
    ] {
        assert!(dialect.render_computed(op, values).is_err(), "{op:?}");
    }
}

#[test]
fn mssql_translates_date_format_tokens() {
    let dialect = MsSqlDialect::new();
    assert_eq!(
        dialect.translate_date_format("YyMDhHmsWwBbp!"),
        "yyyyyyMMddHHhhmmssdddddddMMMMMMMtt!"
    );
}

#[test]
fn mssql_literal_and_column_type_mapping_covers_every_variant() {
    let dialect = MsSqlDialect::new();
    let table = TableRef::new("values_table");
    let mut special = TableSpec::new(
        table.clone(),
        vec![
            ColumnSpec::new("s", ColumnType::Text).with_default(Value::String("a'b".to_string())),
            ColumnSpec::new("bool", ColumnType::Boolean).with_default(Value::Bool(true)),
            ColumnSpec::new("bool_f", ColumnType::Boolean).with_default(Value::Bool(false)),
            ColumnSpec::new("int", ColumnType::Integer).with_default(Value::Int(3)),
            ColumnSpec::new(
                "dec",
                ColumnType::Decimal {
                    precision: Some(10),
                    scale: Some(2),
                },
            )
            .with_default(Value::Decimal(BigDecimal::from_str("1.50").unwrap())),
            ColumnSpec::new("date", ColumnType::Date)
                .with_default(Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap())),
            ColumnSpec::new("time", ColumnType::Time)
                .with_default(Value::Time(NaiveTime::from_hms_opt(3, 4, 5).unwrap())),
            ColumnSpec::new("ts", ColumnType::DateTime).with_default(Value::DateTime(
                NaiveDate::from_ymd_opt(2024, 1, 2).unwrap().and_hms_opt(3, 4, 5).unwrap(),
            )),
            ColumnSpec::new("obj", ColumnType::Json)
                .with_default(Value::Object(IndexMap::new())),
            ColumnSpec::new("arr", ColumnType::Text)
                .with_default(Value::Array(Vec::new())),
            ColumnSpec::new("null_default", ColumnType::Text).with_default(Value::Null),
        ],
    );
    special.primary_key = vec!["int".to_string()];
    special.indexes = vec![
        IndexSpec::new(None, vec!["int".to_string()], true),
        IndexSpec::new(Some("named".to_string()), vec!["s".to_string()], false),
    ];
    let statements = dialect
        .render_schema(&SchemaChange::create_table(special))
        .unwrap();
    assert!(statements[0].sql.starts_with("CREATE TABLE [values_table]"));
    assert!(statements[0].sql.contains("[s] NVARCHAR(MAX) DEFAULT N'a''b'"));
    assert!(statements[0].sql.contains("[bool] TINYINT DEFAULT 1"));
    assert!(statements[0].sql.contains("[bool_f] TINYINT DEFAULT 0"));
    assert!(statements[0].sql.contains("[dec] DECIMAL(10,2) DEFAULT 1.50"));
    assert!(statements[0].sql.contains("[obj] NVARCHAR(MAX) DEFAULT N'{}'"));
    assert!(statements[0].sql.contains("[null_default] NVARCHAR(MAX) DEFAULT NULL"));
    assert!(statements[0].sql.contains("CONSTRAINT [pk_values_table] PRIMARY KEY ([int])"));
    assert_eq!(
        statements[1].sql,
        "CREATE UNIQUE INDEX [u_values_table_1] ON [values_table] ([int])"
    );
    assert_eq!(
        statements[2].sql,
        "CREATE INDEX [named] ON [values_table] ([s])"
    );

    let factor_types = [
        (FactorType::Sequence, "BIGINT"),
        (FactorType::Number, "DECIMAL(32,6)"),
        (FactorType::Unsigned, "DECIMAL(32,6)"),
        (FactorType::Text, "NVARCHAR(255)"),
        (FactorType::Address, "NVARCHAR(1024)"),
        (FactorType::Continent, "NVARCHAR(10)"),
        (FactorType::Region, "NVARCHAR(10)"),
        (FactorType::Country, "NVARCHAR(10)"),
        (FactorType::Province, "NVARCHAR(10)"),
        (FactorType::City, "NVARCHAR(10)"),
        (FactorType::District, "NVARCHAR(255)"),
        (FactorType::Road, "NVARCHAR(255)"),
        (FactorType::Community, "NVARCHAR(100)"),
        (FactorType::Floor, "DECIMAL(5)"),
        (FactorType::ResidenceType, "NVARCHAR(10)"),
        (FactorType::ResidentialArea, "DECIMAL(10,2)"),
        (FactorType::Email, "NVARCHAR(100)"),
        (FactorType::Phone, "NVARCHAR(50)"),
        (FactorType::Mobile, "NVARCHAR(50)"),
        (FactorType::Fax, "NVARCHAR(50)"),
        (FactorType::Datetime, "DATETIME"),
        (FactorType::FullDatetime, "DATETIME"),
        (FactorType::Date, "DATE"),
        (FactorType::Time, "TIME"),
        (FactorType::Year, "SMALLINT"),
        (FactorType::HalfYear, "SMALLINT"),
        (FactorType::Quarter, "SMALLINT"),
        (FactorType::Month, "SMALLINT"),
        (FactorType::HalfMonth, "SMALLINT"),
        (FactorType::TenDays, "SMALLINT"),
        (FactorType::WeekOfYear, "SMALLINT"),
        (FactorType::WeekOfMonth, "SMALLINT"),
        (FactorType::HalfWeek, "SMALLINT"),
        (FactorType::DayOfMonth, "SMALLINT"),
        (FactorType::DayOfWeek, "SMALLINT"),
        (FactorType::DayKind, "SMALLINT"),
        (FactorType::Hour, "SMALLINT"),
        (FactorType::HourKind, "SMALLINT"),
        (FactorType::Minute, "SMALLINT"),
        (FactorType::Second, "SMALLINT"),
        (FactorType::Millisecond, "SMALLINT"),
        (FactorType::AmPm, "SMALLINT"),
        (FactorType::Gender, "NVARCHAR(10)"),
        (FactorType::Occupation, "NVARCHAR(10)"),
        (FactorType::DateOfBirth, "DATE"),
        (FactorType::Age, "SMALLINT"),
        (FactorType::IdNo, "NVARCHAR(50)"),
        (FactorType::Religion, "NVARCHAR(10)"),
        (FactorType::Nationality, "NVARCHAR(10)"),
        (FactorType::BizTrade, "NVARCHAR(10)"),
        (FactorType::BizScale, "DECIMAL(9)"),
        (FactorType::Boolean, "TINYINT"),
        (FactorType::Enum, "NVARCHAR(20)"),
        (FactorType::Object, "NVARCHAR(MAX)"),
        (FactorType::Array, "NVARCHAR(MAX)"),
    ];
    for (factor_type, expected) in factor_types {
        let spec = TableSpec::new(
            table.clone(),
            vec![ColumnSpec::new(
                "f",
                ColumnType::factor(factor_type, None),
            )],
        );
        let sql = dialect
            .render_schema(&SchemaChange::create_table(spec))
            .unwrap()[0]
            .sql
            .clone();
        assert!(
            sql.contains(&format!("[f] {expected}")),
            "{factor_type:?} -> {sql}"
        );
    }
    let precision_spec = TableSpec::new(
        table.clone(),
        vec![
            ColumnSpec::new("n", ColumnType::factor(FactorType::Number, Some("10,2".into()))),
            ColumnSpec::new("t", ColumnType::factor(FactorType::Text, Some("40".into()))),
            ColumnSpec::new("bad", ColumnType::factor(FactorType::Number, Some(" ".into()))),
        ],
    );
    let precision_sql = dialect
        .render_schema(&SchemaChange::create_table(precision_spec))
        .unwrap()[0]
        .sql
        .clone();
    assert!(precision_sql.contains("[n] DECIMAL(10,2)"));
    assert!(precision_sql.contains("[t] NVARCHAR(40)"));
    assert!(precision_sql.contains("[bad] DECIMAL(32,6)"));

    let mut defaults = TableSpec::new(
        table.clone(),
        vec![
            ColumnSpec::new("a", ColumnType::BigInt),
            ColumnSpec::new("b", ColumnType::SmallInt),
            ColumnSpec::new("c", ColumnType::Boolean),
            ColumnSpec::new("d", ColumnType::Decimal { precision: None, scale: None }),
            ColumnSpec::new("e", ColumnType::VarChar { length: None }),
            ColumnSpec::new("f", ColumnType::Text),
            ColumnSpec::new("g", ColumnType::Date),
            ColumnSpec::new("h", ColumnType::Time),
            ColumnSpec::new("i", ColumnType::DateTime),
            ColumnSpec::new("j", ColumnType::Json),
        ],
    );
    defaults.indexes = Vec::new();
    let sql = dialect
        .render_schema(&SchemaChange::create_table(defaults))
        .unwrap()[0]
        .sql
        .clone();
    for fragment in [
        "[a] BIGINT",
        "[b] SMALLINT",
        "[c] TINYINT",
        "[d] DECIMAL(32,6)",
        "[e] NVARCHAR(255)",
        "[f] NVARCHAR(MAX)",
        "[g] DATE",
        "[h] TIME",
        "[i] DATETIME",
        "[j] NVARCHAR(MAX)",
    ] {
        assert!(sql.contains(fragment), "{fragment} missing from {sql}");
    }
}

#[test]
fn mssql_renders_alter_index_drop_and_truncate() {
    let dialect = MsSqlDialect::new();
    let table = TableRef::new("items");
    let change = SchemaChange::AlterTable {
        table: table.clone(),
        deltas: vec![
            SchemaDelta::AddColumn {
                column: ColumnSpec::new("added", ColumnType::Integer).not_null(),
            },
            SchemaDelta::AlterColumn {
                name: "name".to_string(),
                data_type: ColumnType::VarChar { length: Some(50) },
                nullable: Some(true),
            },
            SchemaDelta::AlterColumn {
                name: "name2".to_string(),
                data_type: ColumnType::Text,
                nullable: Some(false),
            },
            SchemaDelta::AlterColumn {
                name: "name3".to_string(),
                data_type: ColumnType::Integer,
                nullable: None,
            },
            SchemaDelta::DropColumn {
                name: "gone".to_string(),
            },
        ],
    };
    let statements = dialect.render_schema(&change).unwrap();
    let sql: Vec<&str> = statements.iter().map(|s| s.sql.as_str()).collect();
    assert_eq!(
        sql,
        vec![
            "ALTER TABLE [items] ADD [added] INT NOT NULL",
            "ALTER TABLE [items] ALTER COLUMN [name] NVARCHAR(50) NULL",
            "ALTER TABLE [items] ALTER COLUMN [name2] NVARCHAR(MAX) NOT NULL",
            "ALTER TABLE [items] ALTER COLUMN [name3] INT",
            "ALTER TABLE [items] DROP COLUMN [gone]",
        ]
    );
    let drop = dialect
        .render_schema(&SchemaChange::drop_table(table.clone()))
        .unwrap();
    assert_eq!(drop[0].sql, "DROP TABLE [items]");
    let create_index = dialect
        .render_schema(&SchemaChange::CreateIndex {
            table: table.clone(),
            index: IndexSpec::new(Some("idx".to_string()), vec!["a".to_string()], false),
        })
        .unwrap();
    assert_eq!(
        create_index[0].sql,
        "CREATE INDEX [idx] ON [items] ([a])"
    );
    let drop_index = dialect
        .render_schema(&SchemaChange::DropIndex {
            table: table.clone(),
            name: "idx".to_string(),
        })
        .unwrap();
    assert_eq!(drop_index[0].sql, "DROP INDEX [idx] ON [items]");
    let truncate = dialect.render_truncate(&table).unwrap();
    assert_eq!(truncate.sql, "TRUNCATE TABLE [items]");
    assert_eq!(
        dialect.render_truncate(&table).unwrap(),
        SqlStatement::script("TRUNCATE TABLE [items]")
    );
}

#[test]
fn mssql_renders_describe_queries() {
    let dialect = MsSqlDialect::new();
    let namespaced = TableRef::new("items").with_namespace(Some("sales".to_string()));
    let statement = dialect.render_describe_table(&namespaced).unwrap();
    assert!(statement.sql.contains("TABLE_SCHEMA = @P1 AND TABLE_NAME = @P2"));
    assert_eq!(
        statement.params,
        vec![
            Value::String("sales".to_string()),
            Value::String("items".to_string())
        ]
    );
    let statement = dialect.render_describe_table(&TableRef::new("items")).unwrap();
    assert!(statement.sql.contains("TABLE_SCHEMA = SCHEMA_NAME() AND TABLE_NAME = @P1"));
    assert_eq!(statement.params, vec![Value::String("items".to_string())]);
    let blank = TableRef::new("items").with_namespace(Some("  ".to_string()));
    assert_eq!(
        dialect.render_describe_table(&blank).unwrap().params,
        vec![Value::String("items".to_string())]
    );
}

#[test]
fn mssql_parses_describe_rows_and_types() {
    let dialect = MsSqlDialect::new();
    let table = TableRef::new("items");
    assert_eq!(
        dialect.parse_describe_table(&table, Vec::new()).unwrap(),
        None
    );
    let missing = row_with(&[("data_type", Value::String("int".to_string()))]);
    assert_eq!(
        dialect.parse_describe_table(&table, vec![missing]).unwrap_err(),
        StorageError::invalid_schema("column_name missing in describe result")
    );

    let parse = |row: Row| -> ColumnType {
        dialect
            .parse_describe_table(&table, vec![row])
            .unwrap()
            .unwrap()
            .columns[0]
            .data_type
            .clone()
    };
    assert_eq!(parse(describe_row("a", "bigint", "NO")), ColumnType::BigInt);
    assert_eq!(parse(describe_row("a", "int", "NO")), ColumnType::Integer);
    assert_eq!(parse(describe_row("a", "integer", "NO")), ColumnType::Integer);
    assert_eq!(parse(describe_row("a", "smallint", "YES")), ColumnType::SmallInt);
    assert_eq!(parse(describe_row("a", "tinyint", "YES")), ColumnType::SmallInt);
    assert_eq!(parse(describe_row("a", "bit", "YES")), ColumnType::Boolean);
    assert_eq!(parse(describe_row("a", "boolean", "YES")), ColumnType::Boolean);
    assert_eq!(parse(describe_row("a", "bool", "YES")), ColumnType::Boolean);
    assert_eq!(
        parse(describe_row("a", "decimal(10,2)", "YES")),
        ColumnType::Decimal {
            precision: Some(10),
            scale: Some(2)
        }
    );
    assert_eq!(
        parse(describe_row("a", "decimal", "YES")),
        ColumnType::Decimal {
            precision: None,
            scale: None
        }
    );
    let numeric_meta = row_with(&[
        ("column_name", Value::String("a".to_string())),
        ("data_type", Value::String("numeric".to_string())),
        ("is_nullable", Value::String("YES".to_string())),
        ("numeric_precision", Value::Int(12)),
        ("numeric_scale", Value::String("3".to_string())),
    ]);
    assert_eq!(
        parse(numeric_meta),
        ColumnType::Decimal {
            precision: Some(12),
            scale: Some(3)
        }
    );
    let float_meta = row_with(&[
        ("column_name", Value::String("a".to_string())),
        ("data_type", Value::String("float".to_string())),
        ("is_nullable", Value::String("YES".to_string())),
        ("numeric_precision", Value::Decimal(BigDecimal::from_str("24").unwrap())),
        ("numeric_scale", Value::Bool(true)),
    ]);
    assert_eq!(
        parse(float_meta),
        ColumnType::Decimal {
            precision: Some(24),
            scale: None
        }
    );
    for (data_type, expected) in [
        ("money", ColumnType::Decimal { precision: None, scale: None }),
        ("smallmoney", ColumnType::Decimal { precision: None, scale: None }),
        ("real", ColumnType::Decimal { precision: None, scale: None }),
    ] {
        assert_eq!(parse(describe_row("a", data_type, "YES")), expected);
    }
    assert_eq!(
        parse(describe_row("a", "nvarchar(50)", "YES")),
        ColumnType::VarChar { length: Some(50) }
    );
    assert_eq!(
        parse(describe_row("a", "nvarchar(max)", "YES")),
        ColumnType::Json
    );
    let max_len = row_with(&[
        ("column_name", Value::String("a".to_string())),
        ("data_type", Value::String("nvarchar".to_string())),
        ("is_nullable", Value::String("YES".to_string())),
        ("character_maximum_length", Value::Int(-1)),
    ]);
    assert_eq!(parse(max_len), ColumnType::Json);
    let sized = row_with(&[
        ("column_name", Value::String("a".to_string())),
        ("data_type", Value::String("varchar".to_string())),
        ("is_nullable", Value::String("YES".to_string())),
        ("character_maximum_length", Value::Int(32)),
    ]);
    assert_eq!(parse(sized), ColumnType::VarChar { length: Some(32) });
    assert_eq!(parse(describe_row("a", "text", "YES")), ColumnType::Text);
    assert_eq!(parse(describe_row("a", "ntext", "YES")), ColumnType::Text);
    assert_eq!(parse(describe_row("a", "binary", "YES")), ColumnType::Text);
    assert_eq!(parse(describe_row("a", "date", "YES")), ColumnType::Date);
    assert_eq!(parse(describe_row("a", "time", "YES")), ColumnType::Time);
    assert_eq!(parse(describe_row("a", "datetime", "YES")), ColumnType::DateTime);
    assert_eq!(parse(describe_row("a", "datetime2", "YES")), ColumnType::DateTime);
    assert_eq!(parse(describe_row("a", "smalldatetime", "YES")), ColumnType::DateTime);
    assert_eq!(parse(describe_row("a", "datetimeoffset", "YES")), ColumnType::DateTime);
    assert_eq!(parse(describe_row("a", "json", "YES")), ColumnType::Json);
    assert_eq!(parse(describe_row("a", "weird", "YES")), ColumnType::Text);
    let missing_type = row_with(&[
        ("column_name", Value::String("a".to_string())),
        ("is_nullable", Value::String("NO".to_string())),
    ]);
    let spec = dialect
        .parse_describe_table(&table, vec![missing_type])
        .unwrap()
        .unwrap();
    assert_eq!(spec.columns[0].data_type, ColumnType::Text);
    assert!(!spec.columns[0].nullable);
    let missing_nullable = row_with(&[("column_name", Value::String("a".to_string()))]);
    let spec = dialect
        .parse_describe_table(&table, vec![missing_nullable])
        .unwrap()
        .unwrap();
    assert!(spec.columns[0].nullable);
}

#[test]
fn mssql_criteria_and_group_by_render_with_expected_placeholders() {
    let dialect = MsSqlDialect::new();
    let criteria = Criteria::single(Condition::Expr(Expr {
        left: Literal::column("status"),
        op: CriteriaOp::In,
        right: Some(Literal::List(vec![Literal::Value(Value::String("a".to_string()))])),
    }));
    let page = PageRequest::new(
        FindRequest::new("items").criteria(criteria).distinct(true),
        Pageable::new(1, 10),
    );
    let statement = dialect.render_page_count(&page).unwrap();
    assert_eq!(statement.params.len(), 1);
    assert!(statement.sql.contains("SELECT COUNT(*) AS __ng_count FROM (SELECT DISTINCT"));
    let mut values = Row::new();
    values.insert("id_".to_string(), Value::Int(6));
    let insert = dialect
        .render_insert(&TableRef::new("items"), &[values.clone(), values])
        .unwrap();
    assert_eq!(
        insert.sql,
        "INSERT INTO [items] ([id_]) VALUES (@P1), (@P2)"
    );
    assert_eq!(insert.params, vec![Value::Int(6), Value::Int(6)]);
}
