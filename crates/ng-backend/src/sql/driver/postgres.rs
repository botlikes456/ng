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

use crate::sql::dialect::SqlDialect;
use crate::sql::postgres::PostgresDialect;
use crate::sql::statement::{
    SqlConnection, SqlExecutor, SqlSessionExecutor, SqlStatement,
};
use crate::sql::storage::SqlStorage;
use ng_model::{Row, Value};
use ng_storage::{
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

fn encode_numeric(value: &BigDecimal, out: &mut BytesMut) {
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
    let value = BigDecimal::from_str(&result)
        .map_err(Box::<dyn StdError + Sync + Send>::from)?;
    Ok(value)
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

#[derive(Debug, PartialEq)]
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
            encode_numeric(&BigDecimal::from(value), out);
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
            encode_numeric(value, out);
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

fn map_pool_build_error(error: deadpool_postgres::BuildError) -> StorageError {
    StorageError::backend(
        BackendKind::PostgreSql,
        format!("failed to build postgres pool: {error}"),
        false,
    )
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
            .map_err(map_pool_build_error)?;
        Ok(Self { pool, pg_config })
    }
}

impl PgExecutor {
    pub(crate) async fn execute_script(&self, sql: &str) -> Result<(), StorageError> {
        let client = self
            .pool
            .get()
            .await
            .map_err(|error| StorageError::Connection {
                backend: BackendKind::PostgreSql,
                message: error.to_string(),
                retryable: true,
            })?;
        client.batch_execute(sql).await.map_err(map_pg_error)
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
        Ok(Box::new(PgSession { client, task }))
    }
}

struct PgSession {
    client: Client,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for PgSession {
    fn drop(&mut self) {
        self.task.abort();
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

    fn assert_variant<T>(actual: &T, expected: &T) {
        assert_eq!(std::mem::discriminant(actual), std::mem::discriminant(expected));
    }

    fn constraint_kind(error: &StorageError) -> Option<ConstraintKind> {
        if let StorageError::Constraint { kind, .. } = error {
            Some(*kind)
        } else {
            None
        }
    }

    fn backend_state(error: &StorageError) -> Option<(BackendKind, bool, bool)> {
        if let StorageError::Backend { backend, code, retryable, .. } = error {
            Some((backend.clone(), code.is_some(), *retryable))
        } else {
            None
        }
    }

    fn connection_state(error: &StorageError) -> Option<(BackendKind, bool)> {
        if let StorageError::Connection { backend, retryable, .. } = error {
            Some((backend.clone(), *retryable))
        } else {
            None
        }
    }

    fn is_transaction(error: &StorageError) -> bool {
        matches!(error, StorageError::Transaction { .. })
    }

    #[test]
    fn helper_negative_branches() {
        let other = StorageError::invalid_criteria("x");
        assert_eq!(constraint_kind(&other), None);
        assert_eq!(backend_state(&other), None);
        assert_eq!(connection_state(&other), None);
        assert!(!is_transaction(&other));
    }
    use ng_storage::{ConstraintKind, StorageConfig, StorageError};

    fn postgres_url() -> String {
        std::env::var("NG_TEST_POSTGRES_URL").unwrap_or("postgres://ng_test:ng_test@127.0.0.1:5432/ng_test".to_string())
    }

    fn unique_name(prefix: &str) -> String {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        format!("{prefix}_{nanos}")
    }

    fn url_config(url: &str) -> StorageConfig {
        let mut config = StorageConfig::new(BackendKind::PostgreSql);
        config.params.insert("url".to_string(), url.to_string());
        config
    }

    fn encode(param: &PgParam, ty: &Type) -> (IsNull, BytesMut) {
        let mut out = BytesMut::new();
        let result = param.to_sql(ty, &mut out).unwrap();
        (result, out)
    }

    fn decode_string(param: &PgParam, ty: &Type) -> String {
        let (is_null, out) = encode(param, ty);
        assert_variant(&is_null, &IsNull::No);
        <String as FromSql>::from_sql(ty, &out).unwrap()
    }

    #[test]
    fn base10000_group_encoding_handles_padding_and_invalid_chunks() {
        assert!(encode_base10000_groups("", true).is_empty());
        assert!(encode_base10000_groups("", false).is_empty());
        assert_eq!(encode_base10000_groups("12", true), vec![12]);
        assert_eq!(encode_base10000_groups("12345678", true), vec![1234, 5678]);
        assert_eq!(encode_base10000_groups("abc", true), vec![0]);
        assert_eq!(encode_base10000_groups("1", false), vec![1000]);
        assert_eq!(encode_base10000_groups("1234", false), vec![1234]);
        assert_eq!(encode_base10000_groups("abcd", false), vec![0]);
        assert_eq!(encode_base10000_groups("00012", false), vec![1, 2000]);
    }

    #[test]
    fn numeric_encoding_handles_zero_leading_groups_and_negative_fractions() {
        for text in [
            "0",
            "-0",
            "0.000",
            "-0.5",
            "10000.00",
            "00000000",
            "1.23456789",
        ] {
            let value = BigDecimal::from_str(text).unwrap();
            let mut buffer = BytesMut::new();
            encode_numeric(&value, &mut buffer);
            let decoded = decode_numeric(&buffer).unwrap();
            assert_eq!(decoded, value);
        }
        let mut buffer = BytesMut::new();
        encode_numeric(&BigDecimal::from_str("-1").unwrap(), &mut buffer);
        assert_eq!(u16::from_be_bytes([buffer[4], buffer[5]]), 0x4000);
    }

    #[test]
    fn numeric_decoding_rejects_truncated_nan_and_infinite_values() {
        assert_eq!(
            decode_numeric(&[0, 0, 0]).unwrap_err().to_string(),
            "numeric value is too short"
        );
        let mut truncated = vec![0u8; 8];
        truncated[1] = 2;
        assert_eq!(
            decode_numeric(&truncated).unwrap_err().to_string(),
            "numeric value is truncated"
        );
        let mut nan = vec![0u8; 8];
        nan[4] = 0xC0;
        assert_eq!(
            decode_numeric(&nan).unwrap_err().to_string(),
            "numeric NaN is not supported"
        );
        for sign in [0x4001u16, 0x8000] {
            let mut infinite = vec![0u8; 8];
            infinite[4] = (sign >> 8) as u8;
            infinite[5] = sign as u8;
            assert_eq!(
                decode_numeric(&infinite).unwrap_err().to_string(),
                "numeric infinite values are not supported"
            );
        }
        let mut sparse = vec![0u8; 10];
        sparse[1] = 1;
        sparse[3] = 1;
        sparse[7] = 2;
        sparse[9] = 7;
        assert_eq!(decode_numeric(&sparse).unwrap(), BigDecimal::from_str("70000.00").unwrap());
    }

    #[test]
    fn pg_decimal_from_sql_accepts_numeric_only() {
        assert!(PgDecimal::accepts(&Type::NUMERIC));
        assert!(!PgDecimal::accepts(&Type::INT4));
        let mut buffer = BytesMut::new();
        encode_numeric(&BigDecimal::from_str("42.5").unwrap(), &mut buffer);
        let decoded = <PgDecimal as FromSql>::from_sql(&Type::NUMERIC, &buffer).unwrap();
        assert_eq!(decoded.0, BigDecimal::from_str("42.5").unwrap());
    }

    #[test]
    fn pg_param_from_value_maps_every_value_variant() {
        let mut object = IndexMap::new();
        object.insert("k".to_string(), Value::Int(1));
        let values = vec![
            Value::Null,
            Value::Bool(true),
            Value::Int(3),
            Value::Decimal(BigDecimal::from_str("1.5").unwrap()),
            Value::String("s".to_string()),
            Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()),
            Value::Time(NaiveTime::from_hms_opt(10, 20, 30).unwrap()),
            Value::DateTime(
                NaiveDate::from_ymd_opt(2024, 1, 2)
                    .unwrap()
                    .and_hms_opt(10, 20, 30)
                    .unwrap(),
            ),
            Value::Object(object),
            Value::Array(vec![Value::Int(1)]),
        ];
        let params = to_params(values);
        assert_eq!(params.len(), 10);
        assert_eq!(param_refs(&params).len(), 10);
        assert_eq!(params[0], PgParam::Null);
        assert_eq!(params[1], PgParam::Bool(true));
        assert_eq!(params[2], PgParam::Int(3));
        assert_variant(&params[3], &PgParam::Decimal(BigDecimal::from(0)));
        assert_variant(&params[4], &PgParam::Text(String::new()));
        assert_variant(&params[5], &PgParam::Date(NaiveDate::default()));
        assert_variant(&params[6], &PgParam::Time(NaiveTime::default()));
        assert_variant(&params[7], &PgParam::DateTime(NaiveDateTime::default()));
        assert_variant(&params[8], &PgParam::Json(serde_json::Value::Null));
        assert_variant(&params[9], &PgParam::Json(serde_json::Value::Null));
    }

    #[test]
    fn pg_param_to_sql_encodes_null_bool_and_int_for_every_type() {
        let null = PgParam::Null;
        assert_variant(&encode(&null, &Type::INT4).0, &IsNull::Yes);
        assert_variant(
            &null.to_sql_checked(&Type::TEXT, &mut BytesMut::new()).unwrap(),
            &IsNull::Yes,
        );

        let t = PgParam::Bool(true);
        let f = PgParam::Bool(false);
        let (_, out) = encode(&t, &Type::BOOL);
        assert!(<bool as FromSql>::from_sql(&Type::BOOL, &out).unwrap());
        let (_, out) = encode(&f, &Type::BOOL);
        assert!(!<bool as FromSql>::from_sql(&Type::BOOL, &out).unwrap());
        for ty in [Type::VARCHAR, Type::TEXT, Type::BPCHAR, Type::NAME, Type::UNKNOWN] {
            assert_eq!(decode_string(&t, &ty), "true");
            assert_eq!(decode_string(&f, &ty), "false");
        }
        let (_, out) = encode(&t, &Type::INT4);
        assert_eq!(<i32 as FromSql>::from_sql(&Type::INT4, &out).unwrap(), 1);
        let (_, out) = encode(&f, &Type::INT4);
        assert_eq!(<i32 as FromSql>::from_sql(&Type::INT4, &out).unwrap(), 0);

        let (_, out) = encode(&PgParam::Int(7), &Type::INT2);
        assert_eq!(<i16 as FromSql>::from_sql(&Type::INT2, &out).unwrap(), 7);
        let (_, out) = encode(&PgParam::Int(7), &Type::INT4);
        assert_eq!(<i32 as FromSql>::from_sql(&Type::INT4, &out).unwrap(), 7);
        let (_, out) = encode(&PgParam::Int(7), &Type::INT8);
        assert_eq!(<i64 as FromSql>::from_sql(&Type::INT8, &out).unwrap(), 7);
        let (_, out) = encode(&PgParam::Int(7), &Type::BOOL);
        assert!(<bool as FromSql>::from_sql(&Type::BOOL, &out).unwrap());
        let (_, out) = encode(&PgParam::Int(0), &Type::BOOL);
        assert!(!<bool as FromSql>::from_sql(&Type::BOOL, &out).unwrap());
        let (_, out) = encode(&PgParam::Int(7), &Type::FLOAT4);
        assert_eq!(<f32 as FromSql>::from_sql(&Type::FLOAT4, &out).unwrap(), 7.0);
        let (_, out) = encode(&PgParam::Int(7), &Type::FLOAT8);
        assert_eq!(<f64 as FromSql>::from_sql(&Type::FLOAT8, &out).unwrap(), 7.0);
        let (_, out) = encode(&PgParam::Int(7), &Type::NUMERIC);
        assert_eq!(
            <PgDecimal as FromSql>::from_sql(&Type::NUMERIC, &out).unwrap().0,
            BigDecimal::from(7)
        );
        for ty in [Type::VARCHAR, Type::TEXT, Type::BPCHAR, Type::NAME, Type::UNKNOWN] {
            assert_eq!(decode_string(&PgParam::Int(-12), &ty), "-12");
        }
        let mut out = BytesMut::new();
        let error = PgParam::Int(1).to_sql(&Type::DATE, &mut out).err().expect("date encoding must fail");
        assert!(error.to_string().contains("cannot encode integer as postgres type date"));
        assert!(PgParam::accepts(&Type::DATE));
    }

    #[test]
    fn pg_param_to_sql_encodes_decimal_for_every_type() {
        let value = PgParam::Decimal(BigDecimal::from_str("12.50").unwrap());
        let (_, out) = encode(&value, &Type::NUMERIC);
        assert_eq!(
            <PgDecimal as FromSql>::from_sql(&Type::NUMERIC, &out).unwrap().0,
            BigDecimal::from_str("12.50").unwrap()
        );
        let (_, out) = encode(&value, &Type::INT2);
        assert_eq!(<i16 as FromSql>::from_sql(&Type::INT2, &out).unwrap(), 12);
        let (_, out) = encode(&value, &Type::INT4);
        assert_eq!(<i32 as FromSql>::from_sql(&Type::INT4, &out).unwrap(), 12);
        let (_, out) = encode(&value, &Type::INT8);
        assert_eq!(<i64 as FromSql>::from_sql(&Type::INT8, &out).unwrap(), 12);
        let (_, out) = encode(&value, &Type::FLOAT4);
        assert_eq!(<f32 as FromSql>::from_sql(&Type::FLOAT4, &out).unwrap(), 12.5);
        let (_, out) = encode(&value, &Type::FLOAT8);
        assert_eq!(<f64 as FromSql>::from_sql(&Type::FLOAT8, &out).unwrap(), 12.5);
        for ty in [Type::VARCHAR, Type::TEXT, Type::BPCHAR, Type::NAME, Type::UNKNOWN] {
            assert_eq!(decode_string(&value, &ty), "12.50");
        }
        let huge = PgParam::Decimal(
            BigDecimal::from_str("999999999999999999999999999999999999999999").unwrap(),
        );
        let mut out = BytesMut::new();
        let error = huge.to_sql(&Type::INT4, &mut out).err().expect("integer conversion must fail");
        assert!(error
            .to_string()
            .contains("decimal value cannot be converted to integer"));
        let error = value.to_sql(&Type::DATE, &mut BytesMut::new()).err().expect("decimal as date must fail");
        assert!(error
            .to_string()
            .contains("cannot encode decimal as postgres type date"));
    }

    #[test]
    fn pg_param_to_sql_encodes_text_date_time_datetime_and_json() {
        let text = PgParam::Text(r#"{"a":1}"#.to_string());
        let (_, out) = encode(&text, &Type::JSON);
        let decoded =
            <Json<serde_json::Value> as FromSql>::from_sql(&Type::JSON, &out).unwrap();
        assert_eq!(decoded.0, serde_json::json!({"a": 1}));
        let (_, out) = encode(&text, &Type::JSONB);
        let decoded =
            <Json<serde_json::Value> as FromSql>::from_sql(&Type::JSONB, &out).unwrap();
        assert_eq!(decoded.0, serde_json::json!({"a": 1}));
        let invalid = PgParam::Text("not-json".to_string());
        let (_, out) = encode(&invalid, &Type::JSON);
        let decoded =
            <Json<serde_json::Value> as FromSql>::from_sql(&Type::JSON, &out).unwrap();
        assert_eq!(decoded.0, serde_json::json!("not-json"));
        assert_eq!(decode_string(&text, &Type::TEXT), r#"{"a":1}"#);

        let date = NaiveDate::from_ymd_opt(2024, 1, 2).unwrap();
        let param = PgParam::Date(date);
        let (_, out) = encode(&param, &Type::DATE);
        assert_eq!(<NaiveDate as FromSql>::from_sql(&Type::DATE, &out).unwrap(), date);
        let (_, out) = encode(&param, &Type::TIMESTAMP);
        assert_eq!(
            <NaiveDateTime as FromSql>::from_sql(&Type::TIMESTAMP, &out).unwrap(),
            date.and_hms_opt(0, 0, 0).unwrap()
        );
        for ty in [Type::VARCHAR, Type::TEXT, Type::BPCHAR, Type::NAME, Type::UNKNOWN] {
            assert_eq!(decode_string(&param, &ty), "2024-01-02");
        }
        assert!(param.to_sql(&Type::TIME, &mut BytesMut::new()).err().expect("date as time must fail")
            .to_string()
            .contains("cannot encode date as postgres type time"));

        let time = NaiveTime::from_hms_opt(10, 20, 30).unwrap();
        let param = PgParam::Time(time);
        let (_, out) = encode(&param, &Type::TIME);
        assert_eq!(<NaiveTime as FromSql>::from_sql(&Type::TIME, &out).unwrap(), time);
        for ty in [Type::VARCHAR, Type::TEXT, Type::BPCHAR, Type::NAME, Type::UNKNOWN] {
            assert_eq!(decode_string(&param, &ty), "10:20:30");
        }
        assert!(param.to_sql(&Type::DATE, &mut BytesMut::new()).err().expect("time as date must fail")
            .to_string()
            .contains("cannot encode time as postgres type date"));

        let date_time = date.and_hms_opt(10, 20, 30).unwrap();
        let param = PgParam::DateTime(date_time);
        let (_, out) = encode(&param, &Type::TIMESTAMP);
        assert_eq!(
            <NaiveDateTime as FromSql>::from_sql(&Type::TIMESTAMP, &out).unwrap(),
            date_time
        );
        for ty in [Type::VARCHAR, Type::TEXT, Type::BPCHAR, Type::NAME, Type::UNKNOWN] {
            assert_eq!(decode_string(&param, &ty), "2024-01-02 10:20:30");
        }
        assert!(param.to_sql(&Type::DATE, &mut BytesMut::new()).err().expect("time as date must fail")
            .to_string()
            .contains("cannot encode datetime as postgres type date"));

        let json = PgParam::Json(serde_json::json!({"k": 2}));
        let (_, out) = encode(&json, &Type::JSON);
        let decoded =
            <Json<serde_json::Value> as FromSql>::from_sql(&Type::JSON, &out).unwrap();
        assert_eq!(decoded.0, serde_json::json!({"k": 2}));
        let (_, out) = encode(&json, &Type::JSONB);
        let decoded =
            <Json<serde_json::Value> as FromSql>::from_sql(&Type::JSONB, &out).unwrap();
        assert_eq!(decoded.0, serde_json::json!({"k": 2}));
        for ty in [Type::VARCHAR, Type::TEXT, Type::BPCHAR, Type::NAME, Type::UNKNOWN] {
            assert_eq!(decode_string(&json, &ty), r#"{"k":2}"#);
        }
        assert!(json.to_sql(&Type::DATE, &mut BytesMut::new()).err().expect("json as date must fail")
            .to_string()
            .contains("cannot encode json as postgres type date"));
    }

    #[test]
    fn pg_executor_config_builder_covers_url_and_field_variants() {
        let executor = PgExecutor::new(&url_config(&postgres_url())).unwrap();
        assert!(executor.pg_config.get_dbname().is_some());

        let invalid = PgExecutor::new(&url_config("postgres://user@[::1")).err().expect("invalid url must fail");
        assert_eq!(backend_state(&invalid), Some((BackendKind::PostgreSql, false, false)));
        assert!(invalid.to_string().contains("invalid postgres url"));

        let missing_database = PgExecutor::new(&url_config("  ")).err().expect("missing database must fail");
        assert_eq!(
            missing_database,
            StorageError::backend(
                BackendKind::PostgreSql,
                "postgres database name is not configured",
                false,
            )
        );

        let mut config = StorageConfig::new(BackendKind::PostgreSql);
        config.host = Some("127.0.0.1".into());
        config.port = Some(5432);
        config.username = Some("ng_test".into());
        config.password = Some("ng_test".into());
        config.database = Some("ng_test".into());
        config
            .params
            .insert("pool_size".to_string(), "2".to_string());
        PgExecutor::new(&config).unwrap();

        let mut config = StorageConfig::new(BackendKind::PostgreSql);
        config.params.insert("port".to_string(), "5432".to_string());
        config.params.insert("database".to_string(), "ng_test".to_string());
        config
            .params
            .insert("pool_size".to_string(), "bad".to_string());
        PgExecutor::new(&config).unwrap();

        let mut config = StorageConfig::new(BackendKind::PostgreSql);
        config
            .params
            .insert("port".to_string(), "not-a-port".to_string());
        config.params.insert("dbname".to_string(), "ng_test".to_string());
        PgExecutor::new(&config).unwrap();

        let mut default_host = StorageConfig::new(BackendKind::PostgreSql);
        default_host.database = Some("ng_test".into());
        PgExecutor::new(&default_host).unwrap();
    }

    #[tokio::test]
    async fn pg_executor_unreachable_database_maps_connection_errors() {
        let config = url_config(
            "postgres://ng_test:ng_test@127.0.0.1:1/ng_test?connect_timeout=1",
        );
        let executor = PgExecutor::new(&config).unwrap();
        let error = executor
            .fetch(SqlStatement::script("SELECT 1"))
            .await
            .unwrap_err();
        assert_eq!(connection_state(&error), Some((BackendKind::PostgreSql, true)));
        let error = executor
            .execute(SqlStatement::script("SELECT 1"))
            .await
            .unwrap_err();
        assert_eq!(connection_state(&error).map(|(b, _)| b), Some(BackendKind::PostgreSql));
        let error = executor
            .execute_many(vec![SqlStatement::script("SELECT 1")])
            .await
            .unwrap_err();
        assert_eq!(connection_state(&error).map(|(b, _)| b), Some(BackendKind::PostgreSql));
        let error = executor
            .begin()
            .await
            .err()
            .expect("begin should fail for unreachable database");
        assert_eq!(connection_state(&error), Some((BackendKind::PostgreSql, true)));
    }

    #[tokio::test]
    async fn pg_executor_fetches_and_converts_every_column_type() {
        let executor = PgExecutor::new(&url_config(&postgres_url())).unwrap();
        let statement = SqlStatement::script(
            r#"SELECT true AS b, 1::int2 AS i2, 2::int4 AS i4, 3::int8 AS i8,
               1.5::float4 AS f4, 2.5::float8 AS f8, 3.25::numeric AS num,
               DATE '2024-01-02' AS d, TIME '10:20:30' AS t,
               TIMESTAMP '2024-01-02 10:20:30' AS ts,
               '{"k":1}'::json AS j, '{"k":2}'::jsonb AS jb,
               'text'::text AS tx, 'vc'::varchar(10) AS vc,
               NULL::bool AS nb, NULL::int2 AS ni2, NULL::int4 AS ni4, NULL::int8 AS ni8,
               NULL::float4 AS nf4, NULL::float8 AS nf8, NULL::numeric AS nnum,
               NULL::date AS nd, NULL::time AS nt, NULL::timestamp AS nts,
               NULL::json AS nj, NULL::jsonb AS njb"#,
        );
        let rows = executor.fetch(statement).await.unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.get("b"), Some(&Value::Bool(true)));
        assert_eq!(row.get("i2"), Some(&Value::Int(1)));
        assert_eq!(row.get("i4"), Some(&Value::Int(2)));
        assert_eq!(row.get("i8"), Some(&Value::Int(3)));
        assert_eq!(
            row.get("f4"),
            Some(&Value::Decimal(BigDecimal::from_str("1.5").unwrap()))
        );
        assert_eq!(
            row.get("f8"),
            Some(&Value::Decimal(BigDecimal::from_str("2.5").unwrap()))
        );
        assert_eq!(
            row.get("num"),
            Some(&Value::Decimal(BigDecimal::from_str("3.25").unwrap()))
        );
        assert_eq!(
            row.get("d"),
            Some(&Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()))
        );
        assert_eq!(
            row.get("t"),
            Some(&Value::Time(NaiveTime::from_hms_opt(10, 20, 30).unwrap()))
        );
        assert_eq!(
            row.get("ts"),
            Some(&Value::DateTime(
                NaiveDate::from_ymd_opt(2024, 1, 2)
                    .unwrap()
                    .and_hms_opt(10, 20, 30)
                    .unwrap()
            ))
        );
        assert_eq!(
            row.get("j"),
            Some(&Value::from_json(serde_json::json!({"k": 1})))
        );
        assert_eq!(
            row.get("jb"),
            Some(&Value::from_json(serde_json::json!({"k": 2})))
        );
        assert_eq!(row.get("tx"), Some(&Value::String("text".into())));
        assert_eq!(row.get("vc"), Some(&Value::String("vc".into())));
        for column in [
            "nb", "ni2", "ni4", "ni8", "nf4", "nf8", "nnum", "nd", "nt", "nts", "nj", "njb",
        ] {
            assert_eq!(row.get(column), Some(&Value::Null));
        }

        let non_finite = executor
            .fetch(SqlStatement::script(
                "SELECT 'NaN'::float4 AS f4, 'NaN'::float8 AS f8",
            ))
            .await
            .unwrap();
        assert_eq!(
            non_finite[0].get("f4"),
            Some(&Value::String("NaN".into()))
        );
        assert_eq!(
            non_finite[0].get("f8"),
            Some(&Value::String("NaN".into()))
        );

        let params = executor
            .fetch(SqlStatement::new(
                "SELECT $1::text AS text_value, $2::int4 AS int_value, $3::jsonb AS json_value",
                vec![
                    Value::String("hello".into()),
                    Value::Int(9),
                    Value::Object({
                        let mut object = IndexMap::new();
                        object.insert("n".to_string(), Value::Int(1));
                        object
                    }),
                ],
            ))
            .await
            .unwrap();
        assert_eq!(params[0].get("text_value"), Some(&Value::String("hello".into())));
        assert_eq!(params[0].get("int_value"), Some(&Value::Int(9)));
        assert_eq!(
            params[0].get("json_value"),
            Some(&Value::from_json(serde_json::json!({"n": 1})))
        );
    }

    #[tokio::test]
    async fn pg_executor_maps_all_database_error_kinds() {
        let executor = PgExecutor::new(&url_config(&postgres_url())).unwrap();
        let parent = unique_name("ng_pg_parent");
        let child = unique_name("ng_pg_child");
        executor
            .execute(SqlStatement::script(format!(
                r#"CREATE TABLE "{parent}" (id_ BIGINT PRIMARY KEY, v INT NOT NULL CHECK (v > 0))"#
            )))
            .await
            .unwrap();
        executor
            .execute(SqlStatement::script(format!(
                r#"CREATE TABLE "{child}" (id_ BIGINT PRIMARY KEY, parent_id_ BIGINT REFERENCES "{parent}" (id_))"#
            )))
            .await
            .unwrap();

        executor
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO "{parent}" (id_, v) VALUES (1, 1)"#
            )))
            .await
            .unwrap();
        let duplicate = executor
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO "{parent}" (id_, v) VALUES (1, 1)"#
            )))
            .await
            .unwrap_err();
        assert_eq!(constraint_kind(&duplicate), Some(ConstraintKind::Unique));

        let foreign_key = executor
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO "{child}" (id_, parent_id_) VALUES (1, 99)"#
            )))
            .await
            .unwrap_err();
        assert_eq!(constraint_kind(&foreign_key), Some(ConstraintKind::ForeignKey));

        let not_null = executor
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO "{parent}" (id_, v) VALUES (2, NULL)"#
            )))
            .await
            .unwrap_err();
        assert_eq!(constraint_kind(&not_null), Some(ConstraintKind::NotNull));

        let check = executor
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO "{parent}" (id_, v) VALUES (3, -1)"#
            )))
            .await
            .unwrap_err();
        assert_eq!(constraint_kind(&check), Some(ConstraintKind::Check));

        let syntax = executor
            .execute(SqlStatement::script("SELEC 1"))
            .await
            .unwrap_err();
        assert!(matches!(
            syntax,
            StorageError::Backend {
                backend: BackendKind::PostgreSql,
                code: Some(ref code),
                retryable: false,
                ..
            } if code == "42601"
        ));

        executor
            .execute(SqlStatement::script(format!(r#"DROP TABLE "{child}""#)))
            .await
            .unwrap();
        executor
            .execute(SqlStatement::script(format!(r#"DROP TABLE "{parent}""#)))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn pg_executor_sessions_transactions_and_execute_many() {
        let executor = PgExecutor::new(&url_config(&postgres_url())).unwrap();
        let table_name = unique_name("ng_pg_tx");
        executor
            .execute_many(vec![
                SqlStatement::script(format!(
                    r#"CREATE TABLE "{table_name}" (id_ BIGINT PRIMARY KEY, name TEXT)"#
                )),
                SqlStatement::script(format!(
                    r#"INSERT INTO "{table_name}" (id_, name) VALUES (1, 'one')"#
                )),
            ])
            .await
            .unwrap();
        let count = executor
            .fetch(SqlStatement::script(format!(
                r#"SELECT COUNT(*)::bigint AS c FROM "{table_name}""#
            )))
            .await
            .unwrap();
        assert_eq!(count[0].get("c"), Some(&Value::Int(1)));

        let mut session = executor.begin().await.unwrap();
        session
            .execute(SqlStatement::new(
                format!(r#"INSERT INTO "{table_name}" (id_, name) VALUES ($1, $2)"#),
                vec![Value::Int(2), Value::String("two".into())],
            ))
            .await
            .unwrap();
        session
            .execute_many(vec![SqlStatement::new(
                format!(r#"INSERT INTO "{table_name}" (id_, name) VALUES ($1, $2)"#),
                vec![Value::Int(3), Value::String("three".into())],
            )])
            .await
            .unwrap();
        let inside = session
            .fetch(SqlStatement::script(format!(
                r#"SELECT COUNT(*)::bigint AS c FROM "{table_name}""#
            )))
            .await
            .unwrap();
        assert_eq!(inside[0].get("c"), Some(&Value::Int(3)));
        session.rollback().await.unwrap();
        drop(session);

        let count = executor
            .fetch(SqlStatement::script(format!(
                r#"SELECT COUNT(*)::bigint AS c FROM "{table_name}""#
            )))
            .await
            .unwrap();
        assert_eq!(count[0].get("c"), Some(&Value::Int(1)));

        let mut session = executor.begin().await.unwrap();
        session
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO "{table_name}" (id_, name) VALUES (4, 'four')"#
            )))
            .await
            .unwrap();
        session.commit().await.unwrap();
        drop(session);
        let count = executor
            .fetch(SqlStatement::script(format!(
                r#"SELECT COUNT(*)::bigint AS c FROM "{table_name}""#
            )))
            .await
            .unwrap();
        assert_eq!(count[0].get("c"), Some(&Value::Int(2)));

        executor
            .execute(SqlStatement::script(format!(r#"DROP TABLE "{table_name}""#)))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn pg_session_connection_task_finishes_when_backend_terminates() {
        let url = postgres_url();
        let executor = PgExecutor::new(&url_config(&url)).unwrap();
        let session = executor.begin().await.unwrap();
        let pid_row = session
            .fetch(SqlStatement::script(
                "SELECT pg_backend_pid()::bigint AS pid",
            ))
            .await
            .unwrap();
        let pid = pid_row[0].get("pid").unwrap().as_i64().unwrap();
        let (admin, admin_connection) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        let admin_task = tokio::spawn(async move {
            let _ = admin_connection.await;
        });
        let terminated = admin
            .query_one("SELECT pg_terminate_backend($1)", &[&(pid as i32)])
            .await
            .unwrap();
        let terminated: bool = terminated.get(0);
        assert!(terminated);
        drop(admin);
        let _ = admin_task.await;
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        drop(session);
    }

    #[test]
    fn pool_build_error_maps_to_backend_error() {
        let error = map_pool_build_error(deadpool_postgres::BuildError::NoRuntimeSpecified);
        assert!(matches!(
            error,
            StorageError::Backend {
                backend: BackendKind::PostgreSql,
                code: None,
                retryable: false,
                ..
            }
        ));
        assert!(error
            .to_string()
            .contains("failed to build postgres pool"));
    }

    #[tokio::test]
    async fn postgres_factory_creates_storage_and_reports_backend() {
        use ng_storage::StorageFactory;
        let factory = PostgresStorageFactory;
        assert_eq!(factory.backend(), BackendKind::PostgreSql);
        let storage = factory
            .create(&url_config(&postgres_url()))
            .await
            .unwrap();
        storage.health_check().await.unwrap();
    }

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
            encode_numeric(&value, &mut buffer);
            let decoded = decode_numeric(&buffer).unwrap();
            assert_eq!(decoded, value);
        }
    }

    #[tokio::test]
    async fn pg_executor_reports_query_and_row_conversion_errors() {
        let executor = PgExecutor::new(&url_config(&postgres_url())).unwrap();
        let error = executor
            .fetch(SqlStatement::script("SELECT * FROM missing_table_for_error"))
            .await
            .unwrap_err();
        assert_eq!(backend_state(&error), Some((BackendKind::PostgreSql, true, false)));

        let error = executor
            .fetch(SqlStatement::script(
                "SELECT INTERVAL '1 day' AS unsupported_interval",
            ))
            .await
            .unwrap_err();
        assert_eq!(connection_state(&error), Some((BackendKind::PostgreSql, true)));
        let error = executor
            .execute_many(vec![
                SqlStatement::script("SELECT 1"),
                SqlStatement::script("SELEC 1"),
            ])
            .await
            .unwrap_err();
        assert_eq!(backend_state(&error), Some((BackendKind::PostgreSql, true, false)));
    }

}
