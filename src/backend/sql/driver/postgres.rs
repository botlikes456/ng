use std::error::Error as StdError;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use bigdecimal::BigDecimal;
use bigdecimal::num_traits::ToPrimitive;
use bytes::BytesMut;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use indexmap::IndexMap;
use tokio_postgres::types::{FromSql, IsNull, Json, ToSql, Type};
use tokio_postgres::{Client, NoTls};

use crate::backend::sql::dialect::SqlDialect;
use crate::backend::sql::postgres::PostgresDialect;
use crate::backend::sql::statement::{
    SqlConnection, SqlExecutor, SqlSessionExecutor, SqlStatement,
};
use crate::backend::sql::storage::SqlStorage;
use crate::model::{Row, Value};
use crate::storage::{
    BackendKind, ConstraintKind, Storage, StorageConfig, StorageError, StorageFactory,
};

type PgResult<T> = Result<T, Box<dyn StdError + Sync + Send>>;

fn map_pg_error(error: tokio_postgres::Error) -> StorageError {
    if let Some(db_error) = error.as_db_error() {
        let code = db_error.code().code().to_string();
        let message = db_error.message().to_string();
        let constraint = db_error.constraint().map(str::to_string);
        let kind = match code.as_str() {
            "23505" => Some(ConstraintKind::Unique),
            "23503" => Some(ConstraintKind::ForeignKey),
            "23502" => Some(ConstraintKind::NotNull),
            "23514" => Some(ConstraintKind::Check),
            _ => None,
        };
        if let Some(kind) = kind {
            return StorageError::Constraint {
                kind,
                constraint,
                message,
            };
        }
        return StorageError::Backend {
            backend: BackendKind::PostgreSql,
            code: Some(code),
            message,
            retryable: false,
        };
    }
    StorageError::Connection {
        backend: BackendKind::PostgreSql,
        message: error.to_string(),
        retryable: true,
    }
}

fn encode_base10000_groups(text: &str, pad_left: bool) -> Vec<u16> {
    if text.is_empty() {
        return Vec::new();
    }
    let mut groups = Vec::new();
    if pad_left {
        let remainder = text.len() % 4;
        if remainder != 0 {
            let mut padded = "0".repeat(4 - remainder);
            padded.push_str(text);
            for chunk in padded.as_bytes().chunks(4) {
                groups.push(
                    std::str::from_utf8(chunk)
                        .ok()
                        .and_then(|value| value.parse::<u16>().ok())
                        .unwrap_or(0),
                );
            }
        } else {
            for chunk in text.as_bytes().chunks(4) {
                groups.push(
                    std::str::from_utf8(chunk)
                        .ok()
                        .and_then(|value| value.parse::<u16>().ok())
                        .unwrap_or(0),
                );
            }
        }
    } else {
        let mut padded = text.to_string();
        let remainder = padded.len() % 4;
        if remainder != 0 {
            padded.push_str(&"0".repeat(4 - remainder));
        }
        for chunk in padded.as_bytes().chunks(4) {
            groups.push(
                std::str::from_utf8(chunk)
                    .ok()
                    .and_then(|value| value.parse::<u16>().ok())
                    .unwrap_or(0),
            );
        }
    }
    groups
}

fn encode_numeric(value: &BigDecimal, out: &mut BytesMut) -> PgResult<()> {
    let text = value.to_string();
    let (negative, digits_text) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.as_str()),
    };
    let (integer_part, fractional_part) = match digits_text.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (digits_text, ""),
    };
    let integer_groups = encode_base10000_groups(integer_part, true);
    let fractional_groups = encode_base10000_groups(fractional_part, false);
    let integer_group_count = integer_groups.len() as i32;
    let mut digits: Vec<u16> = integer_groups;
    digits.extend(fractional_groups);
    let mut weight = integer_group_count - 1;
    while digits.first() == Some(&0) {
        digits.remove(0);
        weight -= 1;
    }
    if digits.is_empty() {
        weight = 0;
    }
    let scale = fractional_part.len() as u16;
    let ndigits = digits.len() as i16;
    out.extend_from_slice(&ndigits.to_be_bytes());
    out.extend_from_slice(&(weight as i16).to_be_bytes());
    let sign: u16 = if negative { 0x4000 } else { 0 };
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&scale.to_be_bytes());
    for digit in digits {
        out.extend_from_slice(&digit.to_be_bytes());
    }
    Ok(())
}

fn decode_numeric(raw: &[u8]) -> PgResult<BigDecimal> {
    if raw.len() < 8 {
        return Err("numeric value is too short".into());
    }
    let ndigits = i16::from_be_bytes([raw[0], raw[1]]) as usize;
    let weight = i16::from_be_bytes([raw[2], raw[3]]) as i32;
    let sign = u16::from_be_bytes([raw[4], raw[5]]);
    let scale = u16::from_be_bytes([raw[6], raw[7]]) as usize;
    let mut digits = Vec::with_capacity(ndigits);
    for index in 0..ndigits {
        let offset = 8 + index * 2;
        if offset + 2 > raw.len() {
            return Err("numeric value is truncated".into());
        }
        digits.push(u16::from_be_bytes([raw[offset], raw[offset + 1]]));
    }
    if sign == 0xC000 {
        return Err("numeric NaN is not supported".into());
    }
    if sign != 0 && sign != 0x4000 {
        return Err("numeric infinite values are not supported".into());
    }
    let negative = sign == 0x4000;
    let digit_at = |position: i32| -> u16 {
        let index = weight - position;
        if index < 0 || index as usize >= digits.len() {
            0
        } else {
            digits[index as usize]
        }
    };
    let mut result = String::new();
    if negative && !digits.is_empty() {
        result.push('-');
    }
    if weight >= 0 {
        for position in (0..=weight).rev() {
            let group = digit_at(position);
            if position == weight {
                result.push_str(&group.to_string());
            } else {
                result.push_str(&format!("{group:04}"));
            }
        }
    } else {
        result.push('0');
    }
    if scale > 0 {
        result.push('.');
        let group_count = scale.div_ceil(4);
        let mut fractional = String::new();
        for group_index in 0..group_count {
            let position = -(group_index as i32) - 1;
            fractional.push_str(&format!("{:04}", digit_at(position)));
        }
        fractional.truncate(scale);
        result.push_str(&fractional);
    }
    BigDecimal::from_str(&result).map_err(|error| error.to_string().into())
}

#[derive(Debug, Clone)]
struct PgDecimal(BigDecimal);

impl<'a> FromSql<'a> for PgDecimal {
    fn from_sql(_ty: &Type, raw: &'a [u8]) -> PgResult<Self> {
        decode_numeric(raw).map(Self)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::NUMERIC)
    }
}

#[derive(Debug)]
enum PgParam {
    Null,
    Bool(bool),
    Int(i64),
    Decimal(BigDecimal),
    Text(String),
    Date(NaiveDate),
    Time(NaiveTime),
    DateTime(NaiveDateTime),
    Json(serde_json::Value),
}

impl PgParam {
    fn from_value(value: Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Bool(value) => Self::Bool(value),
            Value::Int(value) => Self::Int(value),
            Value::Decimal(value) => Self::Decimal(value),
            Value::String(value) => Self::Text(value),
            Value::Date(value) => Self::Date(value),
            Value::Time(value) => Self::Time(value),
            Value::DateTime(value) => Self::DateTime(value),
            value @ (Value::Object(_) | Value::Array(_)) => Self::Json(value.into_json()),
        }
    }
}

fn encode_int(value: i64, ty: &Type, out: &mut BytesMut) -> PgResult<IsNull> {
    match *ty {
        Type::INT2 => (value as i16).to_sql(ty, out),
        Type::INT4 => (value as i32).to_sql(ty, out),
        Type::INT8 => value.to_sql(ty, out),
        Type::BOOL => (value != 0).to_sql(ty, out),
        Type::FLOAT4 => (value as f32).to_sql(ty, out),
        Type::FLOAT8 => (value as f64).to_sql(ty, out),
        Type::NUMERIC => {
            encode_numeric(&BigDecimal::from(value), out)?;
            Ok(IsNull::No)
        }
        Type::VARCHAR | Type::TEXT | Type::BPCHAR | Type::NAME | Type::UNKNOWN => {
            value.to_string().as_str().to_sql(ty, out)
        }
        _ => Err(format!("cannot encode integer as postgres type {}", ty.name()).into()),
    }
}

fn encode_decimal(value: &BigDecimal, ty: &Type, out: &mut BytesMut) -> PgResult<IsNull> {
    match *ty {
        Type::NUMERIC => {
            encode_numeric(value, out)?;
            Ok(IsNull::No)
        }
        Type::INT2 | Type::INT4 | Type::INT8 => {
            let integer = value
                .to_i64()
                .ok_or_else(|| "decimal value cannot be converted to integer".to_string())?;
            encode_int(integer, ty, out)
        }
        Type::FLOAT4 => value
            .to_f64()
            .map(|value| value as f32)
            .unwrap_or(0.0)
            .to_sql(ty, out),
        Type::FLOAT8 => value.to_f64().unwrap_or(0.0).to_sql(ty, out),
        Type::VARCHAR | Type::TEXT | Type::BPCHAR | Type::NAME | Type::UNKNOWN => {
            value.to_string().as_str().to_sql(ty, out)
        }
        _ => Err(format!("cannot encode decimal as postgres type {}", ty.name()).into()),
    }
}

fn text_param(value: &str, ty: &Type, out: &mut BytesMut) -> PgResult<IsNull> {
    match *ty {
        Type::JSON | Type::JSONB => {
            let json = serde_json::from_str::<serde_json::Value>(value)
                .unwrap_or_else(|_| serde_json::Value::String(value.to_string()));
            Json(json).to_sql(ty, out)
        }
        _ => value.to_sql(ty, out),
    }
}

impl ToSql for PgParam {
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> PgResult<IsNull> {
        match self {
            Self::Null => Ok(IsNull::Yes),
            Self::Bool(value) => match *ty {
                Type::BOOL => value.to_sql(ty, out),
                Type::VARCHAR | Type::TEXT | Type::BPCHAR | Type::NAME | Type::UNKNOWN => {
                    if *value { "true" } else { "false" }.to_sql(ty, out)
                }
                _ => encode_int(if *value { 1 } else { 0 }, ty, out),
            },
            Self::Int(value) => encode_int(*value, ty, out),
            Self::Decimal(value) => encode_decimal(value, ty, out),
            Self::Text(value) => text_param(value, ty, out),
            Self::Date(value) => match *ty {
                Type::DATE => value.to_sql(ty, out),
                Type::TIMESTAMP => value
                    .and_hms_opt(0, 0, 0)
                    .unwrap_or_default()
                    .to_sql(ty, out),
                Type::VARCHAR | Type::TEXT | Type::BPCHAR | Type::NAME | Type::UNKNOWN => value
                    .format("%Y-%m-%d")
                    .to_string()
                    .as_str()
                    .to_sql(ty, out),
                _ => Err(format!("cannot encode date as postgres type {}", ty.name()).into()),
            },
            Self::Time(value) => match *ty {
                Type::TIME => value.to_sql(ty, out),
                Type::VARCHAR | Type::TEXT | Type::BPCHAR | Type::NAME | Type::UNKNOWN => value
                    .format("%H:%M:%S%.f")
                    .to_string()
                    .as_str()
                    .to_sql(ty, out),
                _ => Err(format!("cannot encode time as postgres type {}", ty.name()).into()),
            },
            Self::DateTime(value) => match *ty {
                Type::TIMESTAMP => value.to_sql(ty, out),
                Type::VARCHAR | Type::TEXT | Type::BPCHAR | Type::NAME | Type::UNKNOWN => value
                    .format("%Y-%m-%d %H:%M:%S%.f")
                    .to_string()
                    .as_str()
                    .to_sql(ty, out),
                _ => Err(format!("cannot encode datetime as postgres type {}", ty.name()).into()),
            },
            Self::Json(value) => match *ty {
                Type::JSON | Type::JSONB => Json(value).to_sql(ty, out),
                Type::VARCHAR | Type::TEXT | Type::BPCHAR | Type::NAME | Type::UNKNOWN => {
                    value.to_string().as_str().to_sql(ty, out)
                }
                _ => Err(format!("cannot encode json as postgres type {}", ty.name()).into()),
            },
        }
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }

    fn to_sql_checked(&self, ty: &Type, out: &mut BytesMut) -> PgResult<IsNull> {
        self.to_sql(ty, out)
    }
}

fn convert_row(row: &tokio_postgres::Row) -> Result<Row, StorageError> {
    let mut output = IndexMap::new();
    for (index, column) in row.columns().iter().enumerate() {
        let name = column.name().to_string();
        let type_name = column.type_().name();
        let value = match type_name {
            "bool" => row
                .try_get::<usize, Option<bool>>(index)
                .map_err(map_pg_error)?
                .map(Value::Bool)
                .unwrap_or(Value::Null),
            "int2" => row
                .try_get::<usize, Option<i16>>(index)
                .map_err(map_pg_error)?
                .map(|value| Value::Int(value as i64))
                .unwrap_or(Value::Null),
            "int4" => row
                .try_get::<usize, Option<i32>>(index)
                .map_err(map_pg_error)?
                .map(|value| Value::Int(value as i64))
                .unwrap_or(Value::Null),
            "int8" => row
                .try_get::<usize, Option<i64>>(index)
                .map_err(map_pg_error)?
                .map(Value::Int)
                .unwrap_or(Value::Null),
            "float4" => row
                .try_get::<usize, Option<f32>>(index)
                .map_err(map_pg_error)?
                .map(|value| {
                    BigDecimal::from_str(&value.to_string())
                        .map(Value::Decimal)
                        .unwrap_or_else(|_| Value::String(value.to_string()))
                })
                .unwrap_or(Value::Null),
            "float8" => row
                .try_get::<usize, Option<f64>>(index)
                .map_err(map_pg_error)?
                .map(|value| {
                    BigDecimal::from_str(&value.to_string())
                        .map(Value::Decimal)
                        .unwrap_or_else(|_| Value::String(value.to_string()))
                })
                .unwrap_or(Value::Null),
            "numeric" => row
                .try_get::<usize, Option<PgDecimal>>(index)
                .map_err(map_pg_error)?
                .map(|value| Value::Decimal(value.0))
                .unwrap_or(Value::Null),
            "date" => row
                .try_get::<usize, Option<NaiveDate>>(index)
                .map_err(map_pg_error)?
                .map(Value::Date)
                .unwrap_or(Value::Null),
            "time" => row
                .try_get::<usize, Option<NaiveTime>>(index)
                .map_err(map_pg_error)?
                .map(Value::Time)
                .unwrap_or(Value::Null),
            "timestamp" => row
                .try_get::<usize, Option<NaiveDateTime>>(index)
                .map_err(map_pg_error)?
                .map(Value::DateTime)
                .unwrap_or(Value::Null),
            "json" | "jsonb" => row
                .try_get::<usize, Option<Json<serde_json::Value>>>(index)
                .map_err(map_pg_error)?
                .map(|value| Value::from_json(value.0))
                .unwrap_or(Value::Null),
            _ => row
                .try_get::<usize, Option<String>>(index)
                .map_err(map_pg_error)?
                .map(Value::String)
                .unwrap_or(Value::Null),
        };
        output.insert(name, value);
    }
    Ok(output)
}

fn to_params(params: Vec<Value>) -> Vec<PgParam> {
    params.into_iter().map(PgParam::from_value).collect()
}

fn param_refs(params: &[PgParam]) -> Vec<&(dyn ToSql + Sync)> {
    params
        .iter()
        .map(|param| param as &(dyn ToSql + Sync))
        .collect()
}

async fn fetch_with(client: &Client, statement: SqlStatement) -> Result<Vec<Row>, StorageError> {
    let params = to_params(statement.params);
    let refs = param_refs(&params);
    let rows = client
        .query(statement.sql.as_str(), &refs)
        .await
        .map_err(map_pg_error)?;
    rows.iter().map(convert_row).collect()
}

async fn execute_with(client: &Client, statement: SqlStatement) -> Result<u64, StorageError> {
    let params = to_params(statement.params);
    let refs = param_refs(&params);
    client
        .execute(statement.sql.as_str(), &refs)
        .await
        .map_err(map_pg_error)
}

async fn execute_many_with(
    client: &Client,
    statements: Vec<SqlStatement>,
) -> Result<(), StorageError> {
    for statement in statements {
        execute_with(client, statement).await?;
    }
    Ok(())
}

pub(crate) struct PgExecutor {
    pool: deadpool_postgres::Pool,
    pg_config: tokio_postgres::Config,
}

impl PgExecutor {
    pub fn new(config: &StorageConfig) -> Result<Self, StorageError> {
        let mut pg_config = match config.param("url") {
            Some(url) if !url.trim().is_empty() => tokio_postgres::Config::from_str(url.trim())
                .map_err(|error| {
                    StorageError::backend(
                        BackendKind::PostgreSql,
                        format!("invalid postgres url: {error}"),
                        false,
                    )
                })?,
            _ => {
                let mut pg_config = tokio_postgres::Config::new();
                pg_config.host(config.host.as_deref().unwrap_or("localhost"));
                if let Some(port) = config.port {
                    pg_config.port(port);
                } else if let Some(port) = config.param("port").and_then(|value| value.parse().ok())
                {
                    pg_config.port(port);
                }
                pg_config.user(config.username.as_deref().unwrap_or("postgres"));
                if let Some(password) = &config.password {
                    pg_config.password(password);
                }
                let database = config
                    .database
                    .as_deref()
                    .or_else(|| config.param("database"))
                    .or_else(|| config.param("dbname"))
                    .ok_or_else(|| {
                        StorageError::backend(
                            BackendKind::PostgreSql,
                            "postgres database name is not configured",
                            false,
                        )
                    })?;
                pg_config.dbname(database);
                pg_config.application_name("ng");
                pg_config
            }
        };
        pg_config.application_name("ng");
        let max_size = config
            .param("pool_size")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(8);
        let manager = deadpool_postgres::Manager::new(pg_config.clone(), NoTls);
        let pool = deadpool_postgres::Pool::builder(manager)
            .max_size(max_size)
            .build()
            .map_err(|error| {
                StorageError::backend(
                    BackendKind::PostgreSql,
                    format!("failed to build postgres pool: {error}"),
                    false,
                )
            })?;
        Ok(Self { pool, pg_config })
    }
}

#[async_trait]
impl SqlConnection for PgExecutor {
    async fn fetch(&self, statement: SqlStatement) -> Result<Vec<Row>, StorageError> {
        let client = self
            .pool
            .get()
            .await
            .map_err(|error| StorageError::Connection {
                backend: BackendKind::PostgreSql,
                message: error.to_string(),
                retryable: true,
            })?;
        fetch_with(&client, statement).await
    }

    async fn execute(&self, statement: SqlStatement) -> Result<u64, StorageError> {
        let client = self
            .pool
            .get()
            .await
            .map_err(|error| StorageError::Connection {
                backend: BackendKind::PostgreSql,
                message: error.to_string(),
                retryable: true,
            })?;
        execute_with(&client, statement).await
    }

    async fn execute_many(&self, statements: Vec<SqlStatement>) -> Result<(), StorageError> {
        let client = self
            .pool
            .get()
            .await
            .map_err(|error| StorageError::Connection {
                backend: BackendKind::PostgreSql,
                message: error.to_string(),
                retryable: true,
            })?;
        execute_many_with(&client, statements).await
    }
}

#[async_trait]
impl SqlExecutor for PgExecutor {
    async fn begin(&self) -> Result<Box<dyn SqlSessionExecutor>, StorageError> {
        let (client, connection) = self.pg_config.connect(NoTls).await.map_err(map_pg_error)?;
        let task = tokio::spawn(async move {
            let _ = connection.await;
        });
        client.batch_execute("BEGIN").await.map_err(map_pg_error)?;
        Ok(Box::new(PgSession {
            client,
            task: Some(task),
        }))
    }
}

struct PgSession {
    client: Client,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for PgSession {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[async_trait]
impl SqlConnection for PgSession {
    async fn fetch(&self, statement: SqlStatement) -> Result<Vec<Row>, StorageError> {
        fetch_with(&self.client, statement).await
    }

    async fn execute(&self, statement: SqlStatement) -> Result<u64, StorageError> {
        execute_with(&self.client, statement).await
    }

    async fn execute_many(&self, statements: Vec<SqlStatement>) -> Result<(), StorageError> {
        execute_many_with(&self.client, statements).await
    }
}

#[async_trait]
impl SqlSessionExecutor for PgSession {
    async fn commit(&mut self) -> Result<(), StorageError> {
        self.client
            .batch_execute("COMMIT")
            .await
            .map_err(map_pg_error)
    }

    async fn rollback(&mut self) -> Result<(), StorageError> {
        self.client
            .batch_execute("ROLLBACK")
            .await
            .map_err(map_pg_error)
    }
}

pub struct PostgresStorageFactory;

#[async_trait]
impl StorageFactory for PostgresStorageFactory {
    fn backend(&self) -> BackendKind {
        BackendKind::PostgreSql
    }

    async fn create(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>, StorageError> {
        let executor = Arc::new(PgExecutor::new(config)?);
        let dialect: Arc<dyn SqlDialect> = Arc::new(PostgresDialect::new());
        Ok(Arc::new(SqlStorage::new(dialect, executor)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_binary_roundtrip() {
        for text in [
            "0",
            "-1",
            "10.5",
            "1234567890.123456",
            "-0.00001234",
            "0.0",
            "999999999999.999999",
        ] {
            let value = BigDecimal::from_str(text).unwrap();
            let mut buffer = BytesMut::new();
            encode_numeric(&value, &mut buffer).unwrap();
            let decoded = decode_numeric(&buffer).unwrap();
            assert_eq!(decoded, value, "value {text}");
        }
    }
}
