use ng_model::{FactorType, Row, Value};
use ng_storage::{
    BackendKind, Capability, ColumnSpec, ColumnType, ComputedOp, IndexSpec, QueryHint, RowLock,
    SchemaChange, SchemaDelta, StorageCapabilities, StorageError, TableRef, TableSpec,
};

use super::dialect::SqlDialect;
use super::statement::SqlStatement;

#[derive(Clone, Debug, Default)]
pub(crate) struct MySqlDialect;

impl MySqlDialect {
    pub fn new() -> Self {
        Self
    }
}

fn capabilities() -> StorageCapabilities {
    StorageCapabilities::new(BackendKind::MySql).with_all([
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
        Capability::QueryHints,
    ])
}

fn quote_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn quote_table(table: &TableRef) -> String {
    match &table.namespace {
        Some(namespace) if !namespace.trim().is_empty() => {
            format!(
                "{}.{}",
                quote_identifier(namespace),
                quote_identifier(&table.name)
            )
        }
        _ => quote_identifier(&table.name),
    }
}

fn numeric_cast(sql: &str) -> String {
    format!("CONVERT({sql}, DECIMAL(32, 6))")
}

fn arg(args: &[String], index: usize) -> Result<&str, StorageError> {
    args.get(index).map(String::as_str).ok_or_else(|| {
        StorageError::invalid_criteria(format!("computed expression misses argument {index}"))
    })
}

fn sql_literal(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(value) => {
            if *value {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        Value::Int(value) => value.to_string(),
        Value::Decimal(value) => value.to_string(),
        Value::String(value) => format!("'{}'", value.replace('\'', "''")),
        Value::Date(value) => format!("'{}'", value.format("%Y-%m-%d")),
        Value::Time(value) => format!("'{}'", value.format("%H:%M:%S%.f")),
        Value::DateTime(value) => format!("'{}'", value.format("%Y-%m-%d %H:%M:%S%.f")),
        value @ (Value::Object(_) | Value::Array(_)) => {
            format!("'{}'", value.to_string().replace('\'', "''"))
        }
    }
}

fn factor_type_name(factor_type: FactorType, precision: Option<&str>) -> String {
    let varchar = |default_len: u32| {
        let len = precision
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .and_then(|value| value.parse::<u32>().ok())
            .unwrap_or(default_len);
        format!("VARCHAR({len})")
    };
    let decimal = |default: &str| {
        let spec = precision
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or(default);
        format!("DECIMAL({spec})")
    };
    match factor_type {
        FactorType::Sequence => "BIGINT".to_string(),
        FactorType::Number | FactorType::Unsigned => decimal("32,6"),
        FactorType::Text => varchar(255),
        FactorType::Address => "TEXT".to_string(),
        FactorType::Continent
        | FactorType::Region
        | FactorType::Country
        | FactorType::Province
        | FactorType::City
        | FactorType::ResidenceType
        | FactorType::Gender
        | FactorType::Occupation
        | FactorType::Religion
        | FactorType::Nationality
        | FactorType::BizTrade => varchar(10),
        FactorType::District | FactorType::Road => varchar(255),
        FactorType::Community | FactorType::Email => varchar(100),
        FactorType::Floor => "SMALLINT".to_string(),
        FactorType::ResidentialArea => decimal("10,2"),
        FactorType::Phone | FactorType::Mobile | FactorType::Fax | FactorType::IdNo => varchar(50),
        FactorType::Datetime | FactorType::FullDatetime => "DATETIME".to_string(),
        FactorType::Date | FactorType::DateOfBirth => "DATE".to_string(),
        FactorType::Time => "TIME".to_string(),
        FactorType::Year => "SMALLINT".to_string(),
        FactorType::HalfYear
        | FactorType::Quarter
        | FactorType::Month
        | FactorType::HalfMonth
        | FactorType::TenDays
        | FactorType::WeekOfYear
        | FactorType::WeekOfMonth
        | FactorType::HalfWeek
        | FactorType::DayOfMonth
        | FactorType::DayOfWeek
        | FactorType::DayKind
        | FactorType::Hour
        | FactorType::HourKind
        | FactorType::Minute
        | FactorType::Second
        | FactorType::Millisecond
        | FactorType::AmPm
        | FactorType::Boolean => "TINYINT".to_string(),
        FactorType::Age => "SMALLINT".to_string(),
        FactorType::BizScale => "INT".to_string(),
        FactorType::Enum => varchar(20),
        FactorType::Object | FactorType::Array => "JSON".to_string(),
    }
}

fn column_type_name(column_type: &ColumnType) -> String {
    match column_type {
        ColumnType::BigInt => "BIGINT".to_string(),
        ColumnType::Integer => "INT".to_string(),
        ColumnType::SmallInt => "SMALLINT".to_string(),
        ColumnType::Boolean => "TINYINT".to_string(),
        ColumnType::Decimal { precision, scale } => {
            format!(
                "DECIMAL({},{})",
                precision.unwrap_or(32),
                scale.unwrap_or(6)
            )
        }
        ColumnType::VarChar { length } => format!("VARCHAR({})", length.unwrap_or(255)),
        ColumnType::Text => "TEXT".to_string(),
        ColumnType::Date => "DATE".to_string(),
        ColumnType::Time => "TIME".to_string(),
        ColumnType::DateTime => "DATETIME".to_string(),
        ColumnType::Json => "JSON".to_string(),
        ColumnType::Factor {
            factor_type,
            precision,
        } => factor_type_name(*factor_type, precision.as_deref()),
    }
}

fn column_definition(column: &ColumnSpec) -> String {
    let mut sql = format!(
        "{} {}",
        quote_identifier(&column.name),
        column_type_name(&column.data_type)
    );
    if !column.nullable {
        sql.push_str(" NOT NULL");
    }
    if let Some(default) = &column.default {
        sql.push_str(&format!(" DEFAULT {}", sql_literal(default)));
    }
    sql
}

fn index_name(table: &TableRef, index: &IndexSpec, position: usize) -> String {
    if let Some(name) = &index.name {
        return name.clone();
    }
    let prefix = if index.unique { "u" } else { "i" };
    format!("{prefix}_{}_{}", table.name, position + 1)
}

fn inline_index(table: &TableRef, index: &IndexSpec, position: usize) -> String {
    let keyword = if index.unique {
        "UNIQUE INDEX"
    } else {
        "INDEX"
    };
    let columns = index
        .columns
        .iter()
        .map(|column| quote_identifier(column))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "{keyword} {} ({columns})",
        quote_identifier(&index_name(table, index, position))
    )
}

fn parse_column_type(data_type: &str) -> ColumnType {
    let raw = data_type.trim().to_ascii_lowercase();
    let base = raw.split('(').next().unwrap_or(raw.as_str()).trim();
    let precision_part = raw
        .split_once('(')
        .and_then(|(_, rest)| rest.split_once(')'))
        .map(|(inside, _)| inside);
    match base {
        "bigint" => ColumnType::BigInt,
        "int" | "integer" | "mediumint" => ColumnType::Integer,
        "smallint" | "tinyint" | "year" => {
            if base == "tinyint" && precision_part == Some("1") {
                ColumnType::Boolean
            } else {
                ColumnType::SmallInt
            }
        }
        "decimal" | "numeric" | "float" | "double" => {
            let (precision, scale) = precision_part
                .map(|part| {
                    let mut numbers = part.split(',');
                    let precision = numbers.next().and_then(|value| value.trim().parse().ok());
                    let scale = numbers.next().and_then(|value| value.trim().parse().ok());
                    (precision, scale)
                })
                .unwrap_or((None, None));
            ColumnType::Decimal { precision, scale }
        }
        "char" | "varchar" => ColumnType::VarChar {
            length: precision_part.and_then(|value| value.trim().parse().ok()),
        },
        "text" | "tinytext" | "mediumtext" | "longtext" | "blob" | "tinyblob" | "mediumblob"
        | "longblob" | "binary" | "varbinary" | "enum" | "set" => ColumnType::Text,
        "date" => ColumnType::Date,
        "time" => ColumnType::Time,
        "datetime" | "timestamp" => ColumnType::DateTime,
        "json" => ColumnType::Json,
        "boolean" | "bool" => ColumnType::Boolean,
        _ => ColumnType::Text,
    }
}

fn render_alter_column(
    table: &TableRef,
    name: &str,
    data_type: &ColumnType,
    nullable: Option<bool>,
) -> SqlStatement {
    let mut definition = format!(
        "{} {}",
        quote_identifier(name),
        column_type_name(data_type)
    );
    if let Some(nullable) = nullable {
        definition.push_str(if nullable { " NULL" } else { " NOT NULL" });
    }
    SqlStatement::script(format!(
        "ALTER TABLE {} MODIFY COLUMN {definition}",
        quote_table(table)
    ))
}

impl SqlDialect for MySqlDialect {
    fn capabilities(&self) -> StorageCapabilities {
        capabilities()
    }

    fn quote_identifier(&self, name: &str) -> String {
        quote_identifier(name)
    }

    fn placeholder(&self, _index: usize) -> String {
        "?".to_string()
    }

    fn render_like(&self, left: &str, right: &str, negated: bool) -> String {
        if negated {
            format!("(LOWER({left}) NOT LIKE LOWER({right}))")
        } else {
            format!("(LOWER({left}) LIKE LOWER({right}))")
        }
    }

    fn render_computed(&self, op: ComputedOp, args: Vec<String>) -> Result<String, StorageError> {
        match op {
            ComputedOp::Add => {
                let mut value = numeric_cast(arg(&args, 0)?);
                for current in args.iter().skip(1) {
                    value = format!("{value} + {}", numeric_cast(current));
                }
                Ok(format!("({value})"))
            }
            ComputedOp::Subtract => {
                let mut value = numeric_cast(arg(&args, 0)?);
                for current in args.iter().skip(1) {
                    value = format!("{value} - {}", numeric_cast(current));
                }
                Ok(format!("({value})"))
            }
            ComputedOp::Multiply => {
                let mut value = numeric_cast(arg(&args, 0)?);
                for current in args.iter().skip(1) {
                    value = format!("{value} * {}", numeric_cast(current));
                }
                Ok(format!("({value})"))
            }
            ComputedOp::Divide => {
                let mut value = numeric_cast(arg(&args, 0)?);
                for current in args.iter().skip(1) {
                    value = format!("{value} / {}", numeric_cast(current));
                }
                Ok(format!("({value})"))
            }
            ComputedOp::Modulus => {
                let left = numeric_cast(arg(&args, 0)?);
                let right = numeric_cast(arg(&args, 1)?);
                Ok(format!("({left} % {right})"))
            }
            ComputedOp::YearOf => Ok(format!("YEAR({})", arg(&args, 0)?)),
            ComputedOp::HalfYearOf => Ok(format!(
                "(CASE WHEN MONTH({}) <= 6 THEN 1 ELSE 2 END)",
                arg(&args, 0)?
            )),
            ComputedOp::QuarterOf => Ok(format!("QUARTER({})", arg(&args, 0)?)),
            ComputedOp::MonthOf => Ok(format!("MONTH({})", arg(&args, 0)?)),
            ComputedOp::WeekOfYear => Ok(format!("WEEK({}, 0)", arg(&args, 0)?)),
            ComputedOp::WeekOfMonth => Ok(format!("weekofmonth({})", arg(&args, 0)?)),
            ComputedOp::DayOfMonth => Ok(format!("DAY({})", arg(&args, 0)?)),
            ComputedOp::DayOfWeek => Ok(format!("((WEEKDAY({}) + 1) % 7 + 1)", arg(&args, 0)?)),
            ComputedOp::Concat => Ok(format!("CONCAT({})", args.join(", "))),
            ComputedOp::YearDiff => Ok(format!("yeardiff({}, {})", arg(&args, 0)?, arg(&args, 1)?)),
            ComputedOp::MonthDiff => {
                Ok(format!("monthdiff({}, {})", arg(&args, 0)?, arg(&args, 1)?))
            }
            ComputedOp::DayDiff => Ok(format!("datediff({}, {})", arg(&args, 0)?, arg(&args, 1)?)),
            ComputedOp::MoveDate => Ok(format!("movedate({}, {})", arg(&args, 0)?, arg(&args, 1)?)),
            ComputedOp::FormatDate => Ok(format!(
                "DATE_FORMAT({}, {})",
                arg(&args, 0)?,
                arg(&args, 1)?
            )),
            ComputedOp::CharLength => Ok(format!("CHAR_LENGTH(IFNULL({}, ''))", arg(&args, 0)?)),
        }
    }

    fn pagination_clause(&self, limit: Option<u32>, offset: Option<u32>) -> String {
        match (limit, offset) {
            (Some(limit), Some(offset)) => format!("LIMIT {limit} OFFSET {offset}"),
            (Some(limit), None) => format!("LIMIT {limit}"),
            (None, Some(offset)) => format!("LIMIT 18446744073709551615 OFFSET {offset}"),
            (None, None) => String::new(),
        }
    }

    fn lock_clause(&self, lock: RowLock) -> Result<String, StorageError> {
        Ok(match lock {
            RowLock::ForUpdate => "FOR UPDATE".to_string(),
            RowLock::ForUpdateNoWait => "FOR UPDATE NOWAIT".to_string(),
            RowLock::ForUpdateSkipLocked => "FOR UPDATE SKIP LOCKED".to_string(),
        })
    }

    fn hint_prefix(&self, hints: &[QueryHint]) -> Result<String, StorageError> {
        if hints.is_empty() {
            return Ok(String::new());
        }
        let mut parts = Vec::new();
        for hint in hints {
            match hint {
                QueryHint::MaxExecutionTimeMs(value) => {
                    parts.push(format!("MAX_EXECUTION_TIME({value})"));
                }
                QueryHint::ReadOnly => {
                    parts.push("SET_VAR(transaction_read_only=1)".to_string());
                }
                QueryHint::LockTimeoutMs(value) => {
                    parts.push(format!("SET_VAR(lock_wait_timeout={})", value / 1000));
                }
                QueryHint::Custom { name, value } => {
                    if name
                        .chars()
                        .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
                    {
                        parts.push(format!("{name}({value})"));
                    } else {
                        return Err(StorageError::invalid_criteria(format!(
                            "invalid hint name[{name}]"
                        )));
                    }
                }
            }
        }
        Ok(format!("/*+ {} */ ", parts.join(" ")))
    }

    fn translate_date_format(&self, format: &str) -> String {
        let mut result = String::new();
        for ch in format.chars() {
            match ch {
                'Y' => result.push_str("%Y"),
                'y' => result.push_str("%y"),
                'M' => result.push_str("%m"),
                'D' => result.push_str("%d"),
                'h' => result.push_str("%H"),
                'H' => result.push_str("%h"),
                'm' => result.push_str("%i"),
                's' => result.push_str("%S"),
                'W' => result.push_str("%W"),
                'w' => result.push_str("%a"),
                'B' => result.push_str("%M"),
                'b' => result.push_str("%b"),
                'p' => result.push_str("%p"),
                other => result.push(other),
            }
        }
        result
    }

    fn render_schema(&self, change: &SchemaChange) -> Result<Vec<SqlStatement>, StorageError> {
        match change {
            SchemaChange::CreateTable { table } => {
                let mut definitions: Vec<String> = table
                    .columns
                    .iter()
                    .map(column_definition)
                    .collect();
                if !table.primary_key.is_empty() {
                    let columns = table
                        .primary_key
                        .iter()
                        .map(|column| quote_identifier(column))
                        .collect::<Vec<_>>()
                        .join(", ");
                    definitions.push(format!("PRIMARY KEY ({columns})"));
                }
                for (position, index) in table.indexes.iter().enumerate() {
                    definitions.push(inline_index(&table.table, index, position));
                }
                Ok(vec![SqlStatement::script(format!(
                    "CREATE TABLE {} (\n\t{}\n)",
                    quote_table(&table.table),
                    definitions.join(",\n\t")
                ))])
            }
            SchemaChange::AlterTable { table, deltas } => {
                let table_name = quote_table(table);
                let mut statements = Vec::new();
                for delta in deltas {
                    match delta {
                        SchemaDelta::AddColumn { column } => {
                            statements.push(SqlStatement::script(format!(
                                "ALTER TABLE {table_name} ADD COLUMN {}",
                                column_definition(column)
                            )));
                        }
                        SchemaDelta::AlterColumn {
                            name,
                            data_type,
                            nullable,
                        } => {
                            statements.push(render_alter_column(
                                table, name, data_type, *nullable,
                            ));
                        }
                        SchemaDelta::DropColumn { name } => {
                            statements.push(SqlStatement::script(format!(
                                "ALTER TABLE {table_name} DROP COLUMN {}",
                                quote_identifier(name)
                            )));
                        }
                    }
                }
                Ok(statements)
            }
            SchemaChange::DropTable { table } => Ok(vec![SqlStatement::script(format!(
                "DROP TABLE {}",
                quote_table(table)
            ))]),
            SchemaChange::CreateIndex { table, index } => {
                let keyword = if index.unique { "UNIQUE " } else { "" };
                let columns = index
                    .columns
                    .iter()
                    .map(|column| quote_identifier(column))
                    .collect::<Vec<_>>()
                    .join(", ");
                Ok(vec![SqlStatement::script(format!(
                    "CREATE {keyword}INDEX {} ON {} ({columns})",
                    quote_identifier(&index_name(table, index, 0)),
                    quote_table(table)
                ))])
            }
            SchemaChange::DropIndex { table, name } => Ok(vec![SqlStatement::script(format!(
                "DROP INDEX {} ON {}",
                quote_identifier(name),
                quote_table(table)
            ))]),
        }
    }

    fn render_describe_table(&self, table: &TableRef) -> Result<SqlStatement, StorageError> {
        let namespace = table
            .namespace
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        match namespace {
            Some(namespace) => Ok(SqlStatement::new(
                "SELECT column_name AS column_name, column_type AS column_type, \
                 is_nullable AS is_nullable FROM information_schema.columns \
                 WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
                vec![
                    Value::String(namespace.to_string()),
                    Value::String(table.name.clone()),
                ],
            )),
            None => Ok(SqlStatement::new(
                "SELECT column_name AS column_name, column_type AS column_type, \
                 is_nullable AS is_nullable FROM information_schema.columns \
                 WHERE table_schema = DATABASE() AND table_name = ? ORDER BY ordinal_position",
                vec![Value::String(table.name.clone())],
            )),
        }
    }

    fn parse_describe_table(
        &self,
        table: &TableRef,
        rows: Vec<Row>,
    ) -> Result<Option<TableSpec>, StorageError> {
        if rows.is_empty() {
            return Ok(None);
        }
        let mut columns = Vec::with_capacity(rows.len());
        for row in rows {
            let name = row
                .get("column_name")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    StorageError::invalid_schema("column_name missing in describe result")
                })?;
            let data_type = row
                .get("column_type")
                .and_then(Value::as_str)
                .unwrap_or("text");
            let nullable = row
                .get("is_nullable")
                .and_then(Value::as_str)
                .map(|value| value.eq_ignore_ascii_case("YES"))
                .unwrap_or(true);
            let mut column = ColumnSpec::new(name.to_string(), parse_column_type(data_type));
            column.nullable = nullable;
            columns.push(column);
        }
        Ok(Some(TableSpec::new(table.clone(), columns)))
    }

    fn render_truncate(&self, table: &TableRef) -> Result<SqlStatement, StorageError> {
        Ok(SqlStatement::script(format!(
            "TRUNCATE TABLE {}",
            quote_table(table)
        )))
    }
}
