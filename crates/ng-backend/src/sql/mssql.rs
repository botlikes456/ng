use ng_model::{FactorType, Row, Value};
use ng_storage::{
    BackendKind, Capability, ColumnSpec, ColumnType, ComputedOp, IndexSpec, QueryHint, RowLock,
    SchemaChange, SchemaDelta, StorageCapabilities, StorageError, TableRef, TableSpec,
};

use super::dialect::SqlDialect;
use super::statement::SqlStatement;

const DECIMAL_INTEGRAL_DIGITS: u32 = 24;
const DECIMAL_FRACTION_DIGITS: u32 = 8;
const MAX_INSERT_ROWS: usize = 1000;
const MAX_BIND_PARAMS: usize = 2000;

#[derive(Clone, Debug, Default)]
pub(crate) struct MsSqlDialect;

impl MsSqlDialect {
    pub fn new() -> Self {
        Self
    }
}

fn capabilities() -> StorageCapabilities {
    StorageCapabilities::new(BackendKind::MsSql).with_all([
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
    ])
}

fn quote_identifier(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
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
    format!(
        "CONVERT(DECIMAL({DECIMAL_INTEGRAL_DIGITS}, {DECIMAL_FRACTION_DIGITS}), {sql})"
    )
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
                "1".to_string()
            } else {
                "0".to_string()
            }
        }
        Value::Int(value) => value.to_string(),
        Value::Decimal(value) => value.to_string(),
        Value::String(value) => format!("N'{}'", value.replace('\'', "''")),
        Value::Date(value) => format!("'{}'", value.format("%Y-%m-%d")),
        Value::Time(value) => format!("'{}'", value.format("%H:%M:%S%.f")),
        Value::DateTime(value) => format!("'{}'", value.format("%Y-%m-%d %H:%M:%S%.f")),
        value @ (Value::Object(_) | Value::Array(_)) => {
            format!("N'{}'", value.to_string().replace('\'', "''"))
        }
    }
}

fn varchar(precision: Option<&str>, default_len: u32) -> String {
    let len = precision
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(default_len);
    format!("NVARCHAR({len})")
}

fn decimal(precision: Option<&str>, default: &str) -> String {
    let spec = precision
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(default);
    format!("DECIMAL({spec})")
}

fn factor_type_name(factor_type: FactorType, precision: Option<&str>) -> String {
    match factor_type {
        FactorType::Sequence => "BIGINT".to_string(),
        FactorType::Number | FactorType::Unsigned => decimal(precision, "32,6"),
        FactorType::Text => varchar(precision, 255),
        FactorType::Address => "NVARCHAR(1024)".to_string(),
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
        | FactorType::BizTrade => varchar(precision, 10),
        FactorType::District | FactorType::Road => varchar(precision, 255),
        FactorType::Community | FactorType::Email => varchar(precision, 100),
        FactorType::Floor => "DECIMAL(5)".to_string(),
        FactorType::ResidentialArea => decimal(precision, "10,2"),
        FactorType::Phone | FactorType::Mobile | FactorType::Fax | FactorType::IdNo => {
            varchar(precision, 50)
        }
        FactorType::Datetime | FactorType::FullDatetime => "DATETIME".to_string(),
        FactorType::Date | FactorType::DateOfBirth => "DATE".to_string(),
        FactorType::Time => "TIME".to_string(),
        FactorType::Year
        | FactorType::HalfYear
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
        | FactorType::Age => "SMALLINT".to_string(),
        FactorType::Boolean => "TINYINT".to_string(),
        FactorType::BizScale => "DECIMAL(9)".to_string(),
        FactorType::Enum => varchar(precision, 20),
        FactorType::Object | FactorType::Array => "NVARCHAR(MAX)".to_string(),
    }
}

fn column_type_name(column_type: &ColumnType) -> String {
    match column_type {
        ColumnType::BigInt => "BIGINT".to_string(),
        ColumnType::Integer => "INT".to_string(),
        ColumnType::SmallInt => "SMALLINT".to_string(),
        ColumnType::Boolean => "TINYINT".to_string(),
        ColumnType::Decimal { precision, scale } => format!(
            "DECIMAL({},{})",
            precision.unwrap_or(32),
            scale.unwrap_or(6)
        ),
        ColumnType::VarChar { length } => format!("NVARCHAR({})", length.unwrap_or(255)),
        ColumnType::Text => "NVARCHAR(MAX)".to_string(),
        ColumnType::Date => "DATE".to_string(),
        ColumnType::Time => "TIME".to_string(),
        ColumnType::DateTime => "DATETIME".to_string(),
        ColumnType::Json => "NVARCHAR(MAX)".to_string(),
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

fn render_index(table: &TableRef, index: &IndexSpec, position: usize) -> SqlStatement {
    let unique = if index.unique { "UNIQUE " } else { "" };
    let columns = index
        .columns
        .iter()
        .map(|column| quote_identifier(column))
        .collect::<Vec<_>>()
        .join(", ");
    SqlStatement::script(format!(
        "CREATE {unique}INDEX {} ON {} ({columns})",
        quote_identifier(&index_name(table, index, position)),
        quote_table(table)
    ))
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
        "ALTER TABLE {} ALTER COLUMN {definition}",
        quote_table(table)
    ))
}

fn numeric_column_value(row: &Row, key: &str) -> Option<i64> {
    row.get(key).and_then(|value| match value {
        Value::Int(value) => Some(*value),
        Value::Decimal(value) => value.to_string().parse().ok(),
        Value::String(value) => value.trim().parse().ok(),
        _ => None,
    })
}

fn parse_column(row: &Row) -> Result<ColumnSpec, StorageError> {
    let name = row
        .get("column_name")
        .and_then(Value::as_str)
        .ok_or_else(|| StorageError::invalid_schema("column_name missing in describe result"))?;
    let raw_type = row
        .get("data_type")
        .and_then(Value::as_str)
        .unwrap_or("text")
        .trim()
        .to_ascii_lowercase();
    let base = raw_type
        .split('(')
        .next()
        .unwrap_or(raw_type.as_str())
        .trim();
    let inline_precision = raw_type
        .split_once('(')
        .and_then(|(_, rest)| rest.split_once(')'))
        .map(|(inside, _)| inside);
    let numeric_precision = numeric_column_value(row, "numeric_precision");
    let numeric_scale = numeric_column_value(row, "numeric_scale");
    let max_length = numeric_column_value(row, "character_maximum_length");
    let data_type = match base {
        "bigint" => ColumnType::BigInt,
        "int" | "integer" => ColumnType::Integer,
        "smallint" | "tinyint" => ColumnType::SmallInt,
        "bit" | "boolean" | "bool" => ColumnType::Boolean,
        "decimal" | "numeric" => {
            let (precision, scale) = if numeric_precision.is_some() || numeric_scale.is_some() {
                (
                    numeric_precision.map(|value| value as u32),
                    numeric_scale.map(|value| value as u32),
                )
            } else {
                inline_precision
                    .map(|part| {
                        let mut numbers = part.split(',');
                        let precision = numbers
                            .next()
                            .and_then(|value| value.trim().parse().ok());
                        let scale = numbers
                            .next()
                            .and_then(|value| value.trim().parse().ok());
                        (precision, scale)
                    })
                    .unwrap_or((None, None))
            };
            ColumnType::Decimal { precision, scale }
        }
        "money" | "smallmoney" | "float" | "real" => ColumnType::Decimal {
            precision: numeric_precision.map(|value| value as u32),
            scale: numeric_scale.map(|value| value as u32),
        },
        "char" | "varchar" | "nchar" | "nvarchar" => {
            if max_length == Some(-1) || inline_precision == Some("max") {
                ColumnType::Json
            } else {
                let length = max_length
                    .and_then(|value| u32::try_from(value).ok())
                    .or_else(|| {
                        inline_precision.and_then(|value| value.trim().parse::<u32>().ok())
                    });
                ColumnType::VarChar { length }
            }
        }
        "text" | "ntext" | "binary" | "varbinary" | "image" | "sysname" => ColumnType::Text,
        "date" => ColumnType::Date,
        "time" => ColumnType::Time,
        "datetime" | "datetime2" | "smalldatetime" | "datetimeoffset" => ColumnType::DateTime,
        "json" => ColumnType::Json,
        _ => ColumnType::Text,
    };
    let nullable = row
        .get("is_nullable")
        .and_then(Value::as_str)
        .map(|value| value.eq_ignore_ascii_case("YES"))
        .unwrap_or(true);
    let mut column = ColumnSpec::new(name.to_string(), data_type);
    column.nullable = nullable;
    Ok(column)
}

impl SqlDialect for MsSqlDialect {
    fn capabilities(&self) -> StorageCapabilities {
        capabilities()
    }

    fn quote_identifier(&self, name: &str) -> String {
        quote_identifier(name)
    }

    fn placeholder(&self, index: usize) -> String {
        format!("@P{index}")
    }

    fn render_from_table(
        &self,
        table: &TableRef,
        lock: Option<RowLock>,
    ) -> Result<String, StorageError> {
        let base = quote_table(table);
        match lock {
            Some(RowLock::ForUpdateSkipLocked) => Ok(format!("{base} WITH (UPDLOCK, READPAST)")),
            _ => Ok(base),
        }
    }

    fn order_by_fallback(&self) -> Option<&'static str> {
        Some("ORDER BY (SELECT NULL)")
    }

    fn insert_chunk_size(&self, columns: usize) -> usize {
        if columns == 0 {
            return MAX_INSERT_ROWS;
        }
        (MAX_BIND_PARAMS / columns).clamp(1, MAX_INSERT_ROWS)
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
            ComputedOp::QuarterOf => Ok(format!("dbo.quarter({})", arg(&args, 0)?)),
            ComputedOp::MonthOf => Ok(format!("MONTH({})", arg(&args, 0)?)),
            ComputedOp::WeekOfYear => Ok(format!("dbo.week({})", arg(&args, 0)?)),
            ComputedOp::WeekOfMonth => Ok(format!("dbo.weekofmonth({})", arg(&args, 0)?)),
            ComputedOp::DayOfMonth => Ok(format!("DAY({})", arg(&args, 0)?)),
            ComputedOp::DayOfWeek => Ok(format!("DATEPART(WEEKDAY, {})", arg(&args, 0)?)),
            ComputedOp::Concat => Ok(format!("CONCAT({})", args.join(", "))),
            ComputedOp::YearDiff => {
                Ok(format!("dbo.yeardiff({}, {})", arg(&args, 0)?, arg(&args, 1)?))
            }
            ComputedOp::MonthDiff => Ok(format!(
                "DATEDIFF(MONTH, {}, {})",
                arg(&args, 1)?,
                arg(&args, 0)?
            )),
            ComputedOp::DayDiff => Ok(format!(
                "DATEDIFF(DAY, {}, {})",
                arg(&args, 1)?,
                arg(&args, 0)?
            )),
            ComputedOp::MoveDate => {
                Ok(format!("dbo.movedate({}, {})", arg(&args, 0)?, arg(&args, 1)?))
            }
            ComputedOp::FormatDate => Ok(format!("FORMAT({}, {})", arg(&args, 0)?, arg(&args, 1)?)),
            ComputedOp::CharLength => {
                Ok(format!("(LEN(ISNULL({}, N'') + N'|') - 1)", arg(&args, 0)?))
            }
        }
    }

    fn pagination_clause(&self, limit: Option<u32>, offset: Option<u32>) -> String {
        match (limit, offset) {
            (Some(limit), Some(offset)) => {
                format!("OFFSET {offset} ROWS FETCH NEXT {limit} ROWS ONLY")
            }
            (Some(limit), None) => format!("OFFSET 0 ROWS FETCH NEXT {limit} ROWS ONLY"),
            (None, Some(offset)) => format!("OFFSET {offset} ROWS"),
            (None, None) => String::new(),
        }
    }

    fn lock_clause(&self, lock: RowLock) -> Result<String, StorageError> {
        match lock {
            RowLock::ForUpdateSkipLocked => Ok(String::new()),
            RowLock::ForUpdate => Err(StorageError::unsupported(
                BackendKind::MsSql,
                Capability::RowLock,
            )),
            RowLock::ForUpdateNoWait => Err(StorageError::unsupported(
                BackendKind::MsSql,
                Capability::RowLockNoWait,
            )),
        }
    }

    fn hint_prefix(&self, hints: &[QueryHint]) -> Result<String, StorageError> {
        if hints.is_empty() {
            Ok(String::new())
        } else {
            Err(StorageError::unsupported(
                BackendKind::MsSql,
                Capability::QueryHints,
            ))
        }
    }

    fn translate_date_format(&self, format: &str) -> String {
        let mut result = String::new();
        for ch in format.chars() {
            match ch {
                'Y' => result.push_str("yyyy"),
                'y' => result.push_str("yy"),
                'M' => result.push_str("MM"),
                'D' => result.push_str("dd"),
                'h' => result.push_str("HH"),
                'H' => result.push_str("hh"),
                'm' => result.push_str("mm"),
                's' => result.push_str("ss"),
                'W' => result.push_str("dddd"),
                'w' => result.push_str("ddd"),
                'B' => result.push_str("MMMM"),
                'b' => result.push_str("MMM"),
                'p' => result.push_str("tt"),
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
                    definitions.push(format!(
                        "CONSTRAINT {} PRIMARY KEY ({columns})",
                        quote_identifier(&format!("pk_{}", table.table.name))
                    ));
                }
                let mut statements = vec![SqlStatement::script(format!(
                    "CREATE TABLE {} (\n\t{}\n)",
                    quote_table(&table.table),
                    definitions.join(",\n\t")
                ))];
                for (position, index) in table.indexes.iter().enumerate() {
                    statements.push(render_index(&table.table, index, position));
                }
                Ok(statements)
            }
            SchemaChange::AlterTable { table, deltas } => {
                let table_name = quote_table(table);
                let mut statements = Vec::new();
                for delta in deltas {
                    match delta {
                        SchemaDelta::AddColumn { column } => {
                            statements.push(SqlStatement::script(format!(
                                "ALTER TABLE {table_name} ADD {}",
                                column_definition(column)
                            )));
                        }
                        SchemaDelta::AlterColumn {
                            name,
                            data_type,
                            nullable,
                        } => {
                            statements.push(render_alter_column(table, name, data_type, *nullable));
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
            SchemaChange::CreateIndex { table, index } => Ok(vec![render_index(table, index, 0)]),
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
                "SELECT COLUMN_NAME AS column_name, DATA_TYPE AS data_type, \
                 IS_NULLABLE AS is_nullable, CHARACTER_MAXIMUM_LENGTH AS \
                 character_maximum_length, NUMERIC_PRECISION AS numeric_precision, \
                 NUMERIC_SCALE AS numeric_scale FROM INFORMATION_SCHEMA.COLUMNS \
                 WHERE TABLE_SCHEMA = @P1 AND TABLE_NAME = @P2 ORDER BY ORDINAL_POSITION",
                vec![
                    Value::String(namespace.to_string()),
                    Value::String(table.name.clone()),
                ],
            )),
            None => Ok(SqlStatement::new(
                "SELECT COLUMN_NAME AS column_name, DATA_TYPE AS data_type, \
                 IS_NULLABLE AS is_nullable, CHARACTER_MAXIMUM_LENGTH AS \
                 character_maximum_length, NUMERIC_PRECISION AS numeric_precision, \
                 NUMERIC_SCALE AS numeric_scale FROM INFORMATION_SCHEMA.COLUMNS \
                 WHERE TABLE_SCHEMA = SCHEMA_NAME() AND TABLE_NAME = @P1 \
                 ORDER BY ORDINAL_POSITION",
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
        let columns = rows
            .iter()
            .map(parse_column)
            .collect::<Result<Vec<_>, StorageError>>()?;
        Ok(Some(TableSpec::new(table.clone(), columns)))
    }

    fn render_truncate(&self, table: &TableRef) -> Result<SqlStatement, StorageError> {
        Ok(SqlStatement::script(format!(
            "TRUNCATE TABLE {}",
            quote_table(table)
        )))
    }
}
