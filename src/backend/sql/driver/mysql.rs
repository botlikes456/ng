use serde_json::Value as JsonValue;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use bigdecimal::BigDecimal;
use chrono::{NaiveDate, NaiveTime};
use indexmap::IndexMap;
use mysql_async::prelude::Queryable;
use mysql_async::{Params, Pool, Row as MyRow, Transaction, TxOpts, Value as MyValue};
use tokio::sync::Mutex;

use crate::backend::sql::dialect::SqlDialect;
use crate::backend::sql::mysql::MySqlDialect;
use crate::backend::sql::statement::{
    SqlConnection, SqlExecutor, SqlSessionExecutor, SqlStatement,
};
use crate::backend::sql::storage::SqlStorage;
use crate::model::{Row, Value};
use crate::storage::{
    BackendKind, ConstraintKind, Storage, StorageConfig, StorageError, StorageFactory,
};

fn map_mysql_error(error: mysql_async::Error) -> StorageError {
    match error {
        mysql_async::Error::Server(server) => {
            let constraint = None;
            let kind = match server.code {
                1062 => Some(ConstraintKind::Unique),
                1451 | 1452 => Some(ConstraintKind::ForeignKey),
                1048 | 1364 => Some(ConstraintKind::NotNull),
                3819 | 4025 => Some(ConstraintKind::Check),
                _ => None,
            };
            if let Some(kind) = kind {
                return StorageError::Constraint {
                    kind,
                    constraint,
                    message: server.message,
                };
            }
            StorageError::Backend {
                backend: BackendKind::MySql,
                code: Some(server.code.to_string()),
                message: server.message,
                retryable: false,
            }
        }
        mysql_async::Error::Io(error) => StorageError::Connection {
            backend: BackendKind::MySql,
            message: error.to_string(),
            retryable: true,
        },
        mysql_async::Error::Driver(error) => StorageError::Connection {
            backend: BackendKind::MySql,
            message: error.to_string(),
            retryable: true,
        },
        mysql_async::Error::Other(error) => StorageError::Connection {
            backend: BackendKind::MySql,
            message: error.to_string(),
            retryable: true,
        },
        mysql_async::Error::Url(error) => StorageError::Backend {
            backend: BackendKind::MySql,
            code: None,
            message: error.to_string(),
            retryable: false,
        },
    }
}

fn to_mysql_value(value: Value) -> MyValue {
    match value {
        Value::Null => MyValue::NULL,
        Value::Bool(value) => MyValue::Int(if value { 1 } else { 0 }),
        Value::Int(value) => MyValue::Int(value),
        Value::Decimal(value) => MyValue::Bytes(value.to_string().into_bytes()),
        Value::String(value) => MyValue::Bytes(value.into_bytes()),
        Value::Date(value) => MyValue::Bytes(value.format("%Y-%m-%d").to_string().into_bytes()),
        Value::Time(value) => MyValue::Bytes(value.format("%H:%M:%S%.f").to_string().into_bytes()),
        Value::DateTime(value) => MyValue::Bytes(
            value
                .format("%Y-%m-%d %H:%M:%S%.f")
                .to_string()
                .into_bytes(),
        ),
        value @ (Value::Object(_) | Value::Array(_)) => {
            MyValue::Bytes(value.into_json().to_string().into_bytes())
        }
    }
}

fn decimal_from_text(text: &str) -> Value {
    BigDecimal::from_str(text.trim())
        .map(Value::Decimal)
        .unwrap_or_else(|_| Value::String(text.to_string()))
}

fn mysql_value_to_value(value: MyValue) -> Value {
    match value {
        MyValue::NULL => Value::Null,
        MyValue::Bytes(bytes) => Value::String(String::from_utf8_lossy(&bytes).into_owned()),
        MyValue::Int(value) => Value::Int(value),
        MyValue::UInt(value) => {
            if value <= i64::MAX as u64 {
                Value::Int(value as i64)
            } else {
                decimal_from_text(&value.to_string())
            }
        }
        MyValue::Float(value) => decimal_from_text(&value.to_string()),
        MyValue::Double(value) => decimal_from_text(&value.to_string()),
        MyValue::Date(year, month, day, hour, minute, second, microsecond) => {
            let Some(date) = NaiveDate::from_ymd_opt(year as i32, month as u32, day as u32) else {
                return Value::Null;
            };
            if hour == 0 && minute == 0 && second == 0 && microsecond == 0 {
                Value::Date(date)
            } else {
                date.and_hms_micro_opt(hour as u32, minute as u32, second as u32, microsecond)
                    .map(Value::DateTime)
                    .unwrap_or(Value::Null)
            }
        }
        MyValue::Time(negative, days, hours, minutes, seconds, microseconds) => {
            let mut total_hours = days as i64 * 24 + hours as i64;
            if negative {
                total_hours += 0;
            }
            let hour = total_hours.rem_euclid(24) as u32;
            NaiveTime::from_hms_micro_opt(hour, minutes as u32, seconds as u32, microseconds)
                .map(Value::Time)
                .unwrap_or(Value::Null)
        }
    }
}

fn convert_mysql_value(value: MyValue, column_type: u8) -> Value {
    match value {
        MyValue::Bytes(bytes) if column_type == 245 => serde_json::from_slice::<JsonValue>(&bytes)
            .map(Value::from_json)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned())),
        MyValue::Bytes(bytes) if matches!(column_type, 0 | 246) => {
            decimal_from_text(&String::from_utf8_lossy(&bytes))
        }
        MyValue::Bytes(bytes) if matches!(column_type, 1 | 2 | 3 | 8 | 9 | 13) => {
            let text = String::from_utf8_lossy(&bytes);
            text.trim()
                .parse::<i64>()
                .map(Value::Int)
                .unwrap_or_else(|_| decimal_from_text(&text))
        }
        other => mysql_value_to_value(other),
    }
}

fn convert_mysql_row(columns: &[(String, u8)], row: MyRow) -> Row {
    let values = row.unwrap();
    let mut output = IndexMap::new();
    for ((column, column_type), value) in columns.iter().cloned().zip(values.into_iter()) {
        output.insert(column, convert_mysql_value(value, column_type));
    }
    output
}

fn to_params(values: Vec<Value>) -> Params {
    Params::Positional(values.into_iter().map(to_mysql_value).collect())
}

async fn fetch_with<Q>(
    connection: &mut Q,
    statement: SqlStatement,
) -> Result<Vec<Row>, StorageError>
where
    Q: Queryable + Send,
{
    let params = to_params(statement.params);
    let result = connection
        .exec_iter(statement.sql, params)
        .await
        .map_err(map_mysql_error)?;
    let columns: Vec<(String, u8)> = result
        .columns_ref()
        .iter()
        .map(|column| (column.name_str().to_string(), column.column_type() as u8))
        .collect();
    result
        .map_and_drop(move |row| convert_mysql_row(&columns, row))
        .await
        .map_err(map_mysql_error)
}

async fn execute_with<Q>(connection: &mut Q, statement: SqlStatement) -> Result<u64, StorageError>
where
    Q: Queryable + Send,
{
    let params = to_params(statement.params);
    let result = connection
        .exec_iter(statement.sql, params)
        .await
        .map_err(map_mysql_error)?;
    let affected = result.affected_rows();
    result.drop_result().await.map_err(map_mysql_error)?;
    Ok(affected)
}

async fn execute_many_with<Q>(
    connection: &mut Q,
    statements: Vec<SqlStatement>,
) -> Result<(), StorageError>
where
    Q: Queryable + Send,
{
    for statement in statements {
        execute_with(connection, statement).await?;
    }
    Ok(())
}

pub(crate) struct MySqlExecutor {
    pool: Pool,
}

impl MySqlExecutor {
    pub fn new(config: &StorageConfig) -> Result<Self, StorageError> {
        if let Some(url) = config.param("url")
            && !url.trim().is_empty()
        {
            let opts = mysql_async::Opts::from_str(url.trim()).map_err(|error| {
                StorageError::backend(
                    BackendKind::MySql,
                    format!("invalid mysql url: {error}"),
                    false,
                )
            })?;
            return Ok(Self {
                pool: Pool::new(opts),
            });
        }
        let host = config.host.as_deref().unwrap_or("localhost");
        let port = config
            .port
            .or_else(|| config.param("port").and_then(|value| value.parse().ok()))
            .unwrap_or(3306);
        let username = config.username.as_deref().unwrap_or("root");
        let password = config
            .password
            .clone()
            .or_else(|| config.param("password").map(str::to_string));
        let database = config
            .database
            .as_deref()
            .or_else(|| config.param("database"))
            .or_else(|| config.param("dbname"))
            .ok_or_else(|| {
                StorageError::backend(
                    BackendKind::MySql,
                    "mysql database name is not configured",
                    false,
                )
            })?;
        let mut builder = mysql_async::OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port)
            .user(Some(username.to_string()))
            .db_name(Some(database.to_string()));
        if let Some(password) = password {
            builder = builder.pass(Some(password));
        }
        let opts: mysql_async::Opts = builder.into();
        let pool = Pool::new(opts);
        Ok(Self { pool })
    }
}

#[async_trait]
impl SqlConnection for MySqlExecutor {
    async fn fetch(&self, statement: SqlStatement) -> Result<Vec<Row>, StorageError> {
        let mut connection = self.pool.get_conn().await.map_err(map_mysql_error)?;
        fetch_with(&mut connection, statement).await
    }

    async fn execute(&self, statement: SqlStatement) -> Result<u64, StorageError> {
        let mut connection = self.pool.get_conn().await.map_err(map_mysql_error)?;
        execute_with(&mut connection, statement).await
    }

    async fn execute_many(&self, statements: Vec<SqlStatement>) -> Result<(), StorageError> {
        let mut connection = self.pool.get_conn().await.map_err(map_mysql_error)?;
        execute_many_with(&mut connection, statements).await
    }
}

#[async_trait]
impl SqlExecutor for MySqlExecutor {
    async fn begin(&self) -> Result<Box<dyn SqlSessionExecutor>, StorageError> {
        let transaction = self
            .pool
            .start_transaction(TxOpts::default())
            .await
            .map_err(map_mysql_error)?;
        Ok(Box::new(MySqlSession {
            transaction: Mutex::new(Some(transaction)),
        }))
    }
}

struct MySqlSession {
    transaction: Mutex<Option<Transaction<'static>>>,
}

#[async_trait]
impl SqlConnection for MySqlSession {
    async fn fetch(&self, statement: SqlStatement) -> Result<Vec<Row>, StorageError> {
        let mut guard = self.transaction.lock().await;
        let transaction = guard.as_mut().ok_or_else(|| StorageError::Transaction {
            message: "transaction has already been finished".to_string(),
        })?;
        fetch_with(transaction, statement).await
    }

    async fn execute(&self, statement: SqlStatement) -> Result<u64, StorageError> {
        let mut guard = self.transaction.lock().await;
        let transaction = guard.as_mut().ok_or_else(|| StorageError::Transaction {
            message: "transaction has already been finished".to_string(),
        })?;
        execute_with(transaction, statement).await
    }

    async fn execute_many(&self, statements: Vec<SqlStatement>) -> Result<(), StorageError> {
        let mut guard = self.transaction.lock().await;
        let transaction = guard.as_mut().ok_or_else(|| StorageError::Transaction {
            message: "transaction has already been finished".to_string(),
        })?;
        execute_many_with(transaction, statements).await
    }
}

#[async_trait]
impl SqlSessionExecutor for MySqlSession {
    async fn commit(&mut self) -> Result<(), StorageError> {
        let transaction = {
            let mut guard = self.transaction.lock().await;
            guard.take()
        };
        let transaction = transaction.ok_or_else(|| StorageError::Transaction {
            message: "transaction has already been finished".to_string(),
        })?;
        transaction.commit().await.map_err(map_mysql_error)
    }

    async fn rollback(&mut self) -> Result<(), StorageError> {
        let transaction = {
            let mut guard = self.transaction.lock().await;
            guard.take()
        };
        let transaction = transaction.ok_or_else(|| StorageError::Transaction {
            message: "transaction has already been finished".to_string(),
        })?;
        transaction.rollback().await.map_err(map_mysql_error)
    }
}

pub struct MySqlStorageFactory;

#[async_trait]
impl StorageFactory for MySqlStorageFactory {
    fn backend(&self) -> BackendKind {
        BackendKind::MySql
    }

    async fn create(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>, StorageError> {
        let executor = Arc::new(MySqlExecutor::new(config)?);
        let dialect: Arc<dyn SqlDialect> = Arc::new(MySqlDialect::new());
        Ok(Arc::new(SqlStorage::new(dialect, executor)))
    }
}
