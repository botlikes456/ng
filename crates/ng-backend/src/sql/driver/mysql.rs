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

use crate::sql::dialect::SqlDialect;
use crate::sql::mysql::MySqlDialect;
use crate::sql::statement::{
    SqlConnection, SqlExecutor, SqlSessionExecutor, SqlStatement,
};
use crate::sql::storage::SqlStorage;
use ng_model::{Row, Value};
use ng_storage::{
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
    let values = row
        .unwrap_raw()
        .into_iter()
        .map(|value| value.unwrap_or(MyValue::NULL));
    let mut output = IndexMap::new();
    for ((column, column_type), value) in columns.iter().cloned().zip(values) {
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

#[cfg(test)]
mod tests {
    use super::*;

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
    use mysql_async::{DriverError, IoError, ServerError, UrlError};
    use ng_storage::{ConstraintKind, StorageConfig, StorageError, StorageFactory};

    fn mysql_url() -> String {
        std::env::var("NG_TEST_MYSQL_URL").unwrap_or("mysql://ng_test:ng_test@localhost:3306/ng_test".to_string())
    }

    fn unique_name(prefix: &str) -> String {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        format!("{prefix}_{nanos}")
    }

    fn url_config(url: &str) -> StorageConfig {
        let mut config = StorageConfig::new(BackendKind::MySql);
        config.params.insert("url".to_string(), url.to_string());
        config
    }

    fn server_error(code: u16, message: &str) -> mysql_async::Error {
        mysql_async::Error::Server(ServerError {
            code,
            message: message.to_string(),
            state: "HY000".to_string(),
        })
    }

    #[test]
    fn map_mysql_error_covers_every_variant_and_code() {
        for (code, kind) in [
            (1062u16, ConstraintKind::Unique),
            (1451, ConstraintKind::ForeignKey),
            (1452, ConstraintKind::ForeignKey),
            (1048, ConstraintKind::NotNull),
            (1364, ConstraintKind::NotNull),
            (3819, ConstraintKind::Check),
            (4025, ConstraintKind::Check),
        ] {
            let expected = StorageError::Constraint {
                kind,
                constraint: None,
                message: "boom".to_string(),
            };
            assert_eq!(map_mysql_error(server_error(code, "boom")), expected);
        }
        let other_code = map_mysql_error(server_error(9999, "other"));
        assert_eq!(
            other_code,
            StorageError::Backend {
                backend: BackendKind::MySql,
                code: Some("9999".to_string()),
                message: "other".to_string(),
                retryable: false,
            }
        );

        let io = map_mysql_error(mysql_async::Error::Io(IoError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "io down",
        ))));
        assert!(matches!(
            io,
            StorageError::Connection {
                backend: BackendKind::MySql,
                retryable: true,
                ..
            }
        ));
        assert!(io.to_string().contains("io down"));

        let driver = map_mysql_error(mysql_async::Error::Driver(DriverError::PoolDisconnected));
        assert!(matches!(
            driver,
            StorageError::Connection {
                backend: BackendKind::MySql,
                retryable: true,
                ..
            }
        ));

        let other = map_mysql_error(mysql_async::Error::Other(Box::new(
            std::io::Error::other("other down"),
        )));
        assert!(matches!(
            other,
            StorageError::Connection {
                backend: BackendKind::MySql,
                retryable: true,
                ..
            }
        ));
        assert!(other.to_string().contains("other down"));

        let url = map_mysql_error(mysql_async::Error::Url(UrlError::Invalid));
        assert_eq!(
            url,
            StorageError::Backend {
                backend: BackendKind::MySql,
                code: None,
                message: UrlError::Invalid.to_string(),
                retryable: false,
            }
        );
    }

    #[test]
    fn to_mysql_value_maps_every_value_variant() {
        let date = chrono::NaiveDate::from_ymd_opt(2024, 1, 2).unwrap();
        let time = chrono::NaiveTime::from_hms_opt(10, 20, 30).unwrap();
        let date_time = date.and_hms_opt(10, 20, 30).unwrap();
        let mut object = IndexMap::new();
        object.insert("k".to_string(), Value::Int(1));

        assert_eq!(to_mysql_value(Value::Null), MyValue::NULL);
        assert_eq!(to_mysql_value(Value::Bool(true)), MyValue::Int(1));
        assert_eq!(to_mysql_value(Value::Bool(false)), MyValue::Int(0));
        assert_eq!(to_mysql_value(Value::Int(-5)), MyValue::Int(-5));
        assert_eq!(
            to_mysql_value(Value::Decimal(BigDecimal::from_str("1.5").unwrap())),
            MyValue::Bytes(b"1.5".to_vec())
        );
        assert_eq!(
            to_mysql_value(Value::String("abc".into())),
            MyValue::Bytes(b"abc".to_vec())
        );
        assert_eq!(
            to_mysql_value(Value::Date(date)),
            MyValue::Bytes(b"2024-01-02".to_vec())
        );
        assert_eq!(
            to_mysql_value(Value::Time(time)),
            MyValue::Bytes(b"10:20:30".to_vec())
        );
        assert_eq!(
            to_mysql_value(Value::DateTime(date_time)),
            MyValue::Bytes(b"2024-01-02 10:20:30".to_vec())
        );
        assert_eq!(
            to_mysql_value(Value::Object(object)),
            MyValue::Bytes(br#"{"k":1}"#.to_vec())
        );
        assert_eq!(
            to_mysql_value(Value::Array(vec![Value::Int(1), Value::Null])),
            MyValue::Bytes(b"[1,null]".to_vec())
        );
    }

    #[test]
    fn decimal_from_text_parses_and_falls_back_to_string() {
        assert_eq!(
            decimal_from_text(" 12.50 "),
            Value::Decimal(BigDecimal::from_str("12.50").unwrap())
        );
        assert_eq!(decimal_from_text("not-a-number"), Value::String("not-a-number".into()));
    }

    #[test]
    fn mysql_value_to_value_maps_every_value_variant() {
        assert_eq!(mysql_value_to_value(MyValue::NULL), Value::Null);
        assert_eq!(
            mysql_value_to_value(MyValue::Bytes(b"text".to_vec())),
            Value::String("text".into())
        );
        assert_eq!(
            mysql_value_to_value(MyValue::Bytes(vec![0xff])),
            Value::String("\u{fffd}".into())
        );
        assert_eq!(mysql_value_to_value(MyValue::Int(-3)), Value::Int(-3));
        assert_eq!(
            mysql_value_to_value(MyValue::UInt(i64::MAX as u64)),
            Value::Int(i64::MAX)
        );
        assert_eq!(
            mysql_value_to_value(MyValue::UInt(u64::MAX)),
            Value::Decimal(BigDecimal::from_str(&u64::MAX.to_string()).unwrap())
        );
        assert_eq!(
            mysql_value_to_value(MyValue::Float(1.5)),
            Value::Decimal(BigDecimal::from_str("1.5").unwrap())
        );
        assert_eq!(
            mysql_value_to_value(MyValue::Double(2.25)),
            Value::Decimal(BigDecimal::from_str("2.25").unwrap())
        );

        let date = chrono::NaiveDate::from_ymd_opt(2024, 1, 2).unwrap();
        assert_eq!(
            mysql_value_to_value(MyValue::Date(2024, 1, 2, 0, 0, 0, 0)),
            Value::Date(date)
        );
        assert_eq!(
            mysql_value_to_value(MyValue::Date(2024, 1, 2, 10, 20, 30, 5)),
            Value::DateTime(
                date.and_hms_micro_opt(10, 20, 30, 5).unwrap()
            )
        );
        assert_eq!(
            mysql_value_to_value(MyValue::Date(2024, 13, 2, 0, 0, 0, 0)),
            Value::Null
        );
        assert_eq!(
            mysql_value_to_value(MyValue::Date(2024, 1, 2, 25, 0, 0, 0)),
            Value::Null
        );

        assert_eq!(
            mysql_value_to_value(MyValue::Time(false, 0, 10, 20, 30, 5)),
            Value::Time(
                chrono::NaiveTime::from_hms_micro_opt(10, 20, 30, 5).unwrap()
            )
        );
        assert_eq!(
            mysql_value_to_value(MyValue::Time(true, 2, 5, 0, 0, 0)),
            Value::Time(chrono::NaiveTime::from_hms_opt(5, 0, 0).unwrap())
        );
        assert_eq!(
            mysql_value_to_value(MyValue::Time(false, 0, 10, 60, 0, 0)),
            Value::Null
        );
    }

    #[test]
    fn convert_mysql_value_handles_json_decimal_integer_and_other_types() {
        assert_eq!(
            convert_mysql_value(MyValue::Bytes(br#"{"k":1}"#.to_vec()), 245),
            Value::from_json(serde_json::json!({"k": 1}))
        );
        assert_eq!(
            convert_mysql_value(MyValue::Bytes(b"not-json".to_vec()), 245),
            Value::String("not-json".into())
        );
        for column_type in [0u8, 246] {
            assert_eq!(
                convert_mysql_value(MyValue::Bytes(b" 12.50 ".to_vec()), column_type),
                Value::Decimal(BigDecimal::from_str("12.50").unwrap())
            );
            assert_eq!(
                convert_mysql_value(MyValue::Bytes(b"bad".to_vec()), column_type),
                Value::String("bad".into())
            );
        }
        for column_type in [1u8, 2, 3, 8, 9, 13] {
            assert_eq!(
                convert_mysql_value(MyValue::Bytes(b" 42 ".to_vec()), column_type),
                Value::Int(42)
            );
            assert_eq!(
                convert_mysql_value(MyValue::Bytes(b"bad".to_vec()), column_type),
                Value::String("bad".into())
            );
            assert_eq!(
                convert_mysql_value(
                    MyValue::Bytes(b"99999999999999999999999999999999".to_vec()),
                    column_type
                ),
                Value::Decimal(
                    BigDecimal::from_str("99999999999999999999999999999999").unwrap()
                )
            );
        }
        assert_eq!(
            convert_mysql_value(MyValue::Int(7), 245),
            Value::Int(7)
        );
        assert_eq!(
            convert_mysql_value(MyValue::Bytes(b"varchar".to_vec()), 253),
            Value::String("varchar".into())
        );
    }

    #[test]
    fn mysql_executor_config_builder_covers_url_and_field_variants() {
        MySqlExecutor::new(&url_config(&mysql_url())).unwrap();

        let invalid = MySqlExecutor::new(&url_config("not a mysql url")).err().expect("invalid url must fail");
        assert_eq!(backend_state(&invalid), Some((BackendKind::MySql, false, false)));
        assert!(invalid.to_string().contains("invalid mysql url"));

        let missing_database = MySqlExecutor::new(&url_config("   ")).err().expect("missing database must fail");
        assert_eq!(
            missing_database,
            StorageError::backend(
                BackendKind::MySql,
                "mysql database name is not configured",
                false,
            )
        );

        let mut config = StorageConfig::new(BackendKind::MySql);
        config.host = Some("127.0.0.1".into());
        config.port = Some(3306);
        config.username = Some("ng_test".into());
        config.password = Some("ng_test".into());
        config.database = Some("ng_test".into());
        MySqlExecutor::new(&config).unwrap();

        let mut config = StorageConfig::new(BackendKind::MySql);
        config.params.insert("port".to_string(), "3306".to_string());
        config.params.insert("database".to_string(), "ng_test".to_string());
        config
            .params
            .insert("password".to_string(), "ng_test".to_string());
        MySqlExecutor::new(&config).unwrap();

        let mut config = StorageConfig::new(BackendKind::MySql);
        config
            .params
            .insert("port".to_string(), "bad-port".to_string());
        config.params.insert("dbname".to_string(), "ng_test".to_string());
        MySqlExecutor::new(&config).unwrap();
    }

    #[tokio::test]
    async fn mysql_executor_unreachable_database_maps_connection_errors() {
        let config = url_config("mysql://ng_test:ng_test@127.0.0.1:1/ng_test");
        let executor = MySqlExecutor::new(&config).unwrap();
        let error = executor
            .fetch(SqlStatement::script("SELECT 1"))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            StorageError::Connection {
                backend: BackendKind::MySql,
                retryable: true,
                ..
            }
        ));
        let error = executor
            .execute(SqlStatement::script("SELECT 1"))
            .await
            .unwrap_err();
        assert_eq!(connection_state(&error).map(|(b, _)| b), Some(BackendKind::MySql));
        let error = executor
            .execute_many(vec![SqlStatement::script("SELECT 1")])
            .await
            .unwrap_err();
        assert_eq!(connection_state(&error).map(|(b, _)| b), Some(BackendKind::MySql));
        let error = executor.begin().await.err().expect("begin must fail");
        assert_eq!(connection_state(&error).map(|(b, _)| b), Some(BackendKind::MySql));
    }

    #[tokio::test]
    async fn mysql_executor_round_trips_all_supported_column_types() {
        let executor = MySqlExecutor::new(&url_config(&mysql_url())).unwrap();
        let table = unique_name("ng_mysql_types");
        executor
            .execute(SqlStatement::script(format!(
                r#"CREATE TABLE `{table}` (
                    id_ BIGINT PRIMARY KEY,
                    flag TINYINT NULL,
                    small_ SMALLINT NULL,
                    int_ INT NULL,
                    amount DECIMAL(10, 2) NULL,
                    name VARCHAR(50) NULL,
                    body TEXT NULL,
                    d DATE NULL,
                    t TIME NULL,
                    dt DATETIME NULL,
                    data_ JSON NULL
                )"#
            )))
            .await
            .unwrap();

        let date = chrono::NaiveDate::from_ymd_opt(2024, 1, 2).unwrap();
        let time = chrono::NaiveTime::from_hms_opt(10, 20, 30).unwrap();
        let date_time = date.and_hms_opt(10, 20, 30).unwrap();
        let mut object = IndexMap::new();
        object.insert("k".to_string(), Value::Int(1));
        let inserted = executor
            .execute(SqlStatement::new(
                format!(
                    r#"INSERT INTO `{table}`
                       (id_, flag, small_, int_, amount, name, body, d, t, dt, data_)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"#
                ),
                vec![
                    Value::Int(1),
                    Value::Bool(true),
                    Value::Int(2),
                    Value::Int(3),
                    Value::Decimal(BigDecimal::from_str("12.50").unwrap()),
                    Value::String("alice".into()),
                    Value::String("body text".into()),
                    Value::Date(date),
                    Value::Time(time),
                    Value::DateTime(date_time),
                    Value::Object(object.clone()),
                ],
            ))
            .await
            .unwrap();
        assert_eq!(inserted, 1);
        executor
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO `{table}` (id_) VALUES (2)"#
            )))
            .await
            .unwrap();

        let rows = executor
            .fetch(SqlStatement::script(format!(
                r#"SELECT * FROM `{table}` ORDER BY id_"#
            )))
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        let row = &rows[0];
        assert_eq!(row.get("id_"), Some(&Value::Int(1)));
        assert_eq!(row.get("flag"), Some(&Value::Int(1)));
        assert_eq!(row.get("small_"), Some(&Value::Int(2)));
        assert_eq!(row.get("int_"), Some(&Value::Int(3)));
        assert_eq!(
            row.get("amount"),
            Some(&Value::Decimal(BigDecimal::from_str("12.5").unwrap()))
        );
        assert_eq!(row.get("name"), Some(&Value::String("alice".into())));
        assert_eq!(row.get("body"), Some(&Value::String("body text".into())));
        assert_eq!(row.get("d"), Some(&Value::Date(date)));
        assert_eq!(row.get("t"), Some(&Value::Time(time)));
        assert_eq!(row.get("dt"), Some(&Value::DateTime(date_time)));
        assert_eq!(
            row.get("data_"),
            Some(&Value::from_json(serde_json::json!({"k": 1})))
        );
        let null_row = &rows[1];
        for column in [
            "flag", "small_", "int_", "amount", "name", "body", "d", "t", "dt", "data_",
        ] {
            assert_eq!(null_row.get(column), Some(&Value::Null));
        }

        let count = executor
            .fetch(SqlStatement::script(format!(
                r#"SELECT COUNT(*) AS c FROM `{table}`"#
            )))
            .await
            .unwrap();
        assert_eq!(count[0].get("c"), Some(&Value::Int(2)));

        executor
            .execute_many(vec![
                SqlStatement::script(format!(r#"INSERT INTO `{table}` (id_) VALUES (3)"#)),
                SqlStatement::script(format!(r#"INSERT INTO `{table}` (id_) VALUES (4)"#)),
            ])
            .await
            .unwrap();
        let count = executor
            .fetch(SqlStatement::script(format!(
                r#"SELECT COUNT(*) AS c FROM `{table}`"#
            )))
            .await
            .unwrap();
        assert_eq!(count[0].get("c"), Some(&Value::Int(4)));

        executor
            .execute(SqlStatement::script(format!(r#"DROP TABLE `{table}`"#)))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn mysql_executor_maps_database_errors() {
        let executor = MySqlExecutor::new(&url_config(&mysql_url())).unwrap();
        let parent = unique_name("ng_mysql_parent");
        let child = unique_name("ng_mysql_child");
        executor
            .execute(SqlStatement::script(format!(
                r#"CREATE TABLE `{parent}` (
                    id_ BIGINT PRIMARY KEY,
                    v INT NOT NULL,
                    CONSTRAINT `chk_v_{parent}` CHECK (v > 0)
                )"#
            )))
            .await
            .unwrap();
        executor
            .execute(SqlStatement::script(format!(
                r#"CREATE TABLE `{child}` (
                    id_ BIGINT PRIMARY KEY,
                    parent_id_ BIGINT,
                    CONSTRAINT `fk_parent_{child}` FOREIGN KEY (parent_id_) REFERENCES `{parent}` (id_)
                )"#
            )))
            .await
            .unwrap();
        executor
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO `{parent}` (id_, v) VALUES (1, 1)"#
            )))
            .await
            .unwrap();
        let duplicate = executor
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO `{parent}` (id_, v) VALUES (1, 1)"#
            )))
            .await
            .unwrap_err();
        assert_eq!(constraint_kind(&duplicate), Some(ConstraintKind::Unique));
        let foreign_key = executor
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO `{child}` (id_, parent_id_) VALUES (1, 99)"#
            )))
            .await
            .unwrap_err();
        assert_eq!(constraint_kind(&foreign_key), Some(ConstraintKind::ForeignKey));
        let not_null = executor
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO `{parent}` (id_, v) VALUES (2, NULL)"#
            )))
            .await
            .unwrap_err();
        assert_eq!(constraint_kind(&not_null), Some(ConstraintKind::NotNull));
        let check = executor
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO `{parent}` (id_, v) VALUES (3, -1)"#
            )))
            .await
            .unwrap_err();
        assert_eq!(constraint_kind(&check), Some(ConstraintKind::Check));
        let syntax = executor
            .execute(SqlStatement::script("SELEC 1"))
            .await
            .unwrap_err();
        assert_eq!(backend_state(&syntax), Some((BackendKind::MySql, true, false)));
        executor
            .execute(SqlStatement::script(format!(r#"DROP TABLE `{child}`"#)))
            .await
            .unwrap();
        executor
            .execute(SqlStatement::script(format!(r#"DROP TABLE `{parent}`"#)))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn mysql_executor_sessions_transactions_and_finished_state() {
        let executor = MySqlExecutor::new(&url_config(&mysql_url())).unwrap();
        let table = unique_name("ng_mysql_tx");
        executor
            .execute(SqlStatement::script(format!(
                r#"CREATE TABLE `{table}` (id_ BIGINT PRIMARY KEY, name VARCHAR(50))"#
            )))
            .await
            .unwrap();
        executor
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO `{table}` (id_, name) VALUES (1, 'one')"#
            )))
            .await
            .unwrap();

        let mut session = executor.begin().await.unwrap();
        session
            .execute(SqlStatement::new(
                format!(r#"INSERT INTO `{table}` (id_, name) VALUES (?, ?)"#),
                vec![Value::Int(2), Value::String("two".into())],
            ))
            .await
            .unwrap();
        session
            .execute_many(vec![SqlStatement::new(
                format!(r#"INSERT INTO `{table}` (id_, name) VALUES (?, ?)"#),
                vec![Value::Int(3), Value::String("three".into())],
            )])
            .await
            .unwrap();
        let inside = session
            .fetch(SqlStatement::script(format!(
                r#"SELECT COUNT(*) AS c FROM `{table}`"#
            )))
            .await
            .unwrap();
        assert_eq!(inside[0].get("c"), Some(&Value::Int(3)));
        session.rollback().await.unwrap();
        drop(session);
        let count = executor
            .fetch(SqlStatement::script(format!(
                r#"SELECT COUNT(*) AS c FROM `{table}`"#
            )))
            .await
            .unwrap();
        assert_eq!(count[0].get("c"), Some(&Value::Int(1)));

        let mut session = executor.begin().await.unwrap();
        session
            .execute(SqlStatement::script(format!(
                r#"INSERT INTO `{table}` (id_, name) VALUES (4, 'four')"#
            )))
            .await
            .unwrap();
        session.commit().await.unwrap();
        let error = session
            .fetch(SqlStatement::script("SELECT 1"))
            .await
            .unwrap_err();
        assert_eq!(
            error,
            StorageError::Transaction {
                message: "transaction has already been finished".to_string(),
            }
        );
        let error = session
            .execute(SqlStatement::script("SELECT 1"))
            .await
            .unwrap_err();
        assert!(is_transaction(&error));
        let error = session
            .execute_many(vec![SqlStatement::script("SELECT 1")])
            .await
            .unwrap_err();
        assert!(is_transaction(&error));
        let error = session.commit().await.unwrap_err();
        assert!(is_transaction(&error));
        let error = session.rollback().await.unwrap_err();
        assert!(is_transaction(&error));
        drop(session);

        let mut session = executor.begin().await.unwrap();
        session.rollback().await.unwrap();
        let error = session.commit().await.expect_err("commit must fail");
        assert!(is_transaction(&error));
        drop(session);

        let count = executor
            .fetch(SqlStatement::script(format!(
                r#"SELECT COUNT(*) AS c FROM `{table}`"#
            )))
            .await
            .unwrap();
        assert_eq!(count[0].get("c"), Some(&Value::Int(2)));
        executor
            .execute(SqlStatement::script(format!(r#"DROP TABLE `{table}`"#)))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn mysql_factory_creates_storage_and_reports_backend() {
        let factory = MySqlStorageFactory;
        assert_eq!(factory.backend(), BackendKind::MySql);
        let storage = factory
            .create(&url_config(&mysql_url()))
            .await
            .unwrap();
        storage.health_check().await.unwrap();
    }

    #[tokio::test]
    async fn mysql_executor_reports_fetch_and_result_drain_errors() {
        let executor = MySqlExecutor::new(&url_config(&mysql_url())).unwrap();
        let error = executor
            .fetch(SqlStatement::script("SELECT * FROM missing_table_for_error"))
            .await
            .unwrap_err();
        assert_eq!(backend_state(&error), Some((BackendKind::MySql, true, false)));

        let procedure = unique_name("ng_mysql_proc");
        let mut conn = mysql_async::Conn::from_url(mysql_url()).await.unwrap();
        conn.query_drop(format!(
            r#"CREATE PROCEDURE `{procedure}`() BEGIN SELECT 1; SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'boom'; END"#
        ))
        .await
        .unwrap();
        let error = executor
            .execute(SqlStatement::script(format!("CALL `{procedure}`()")))
            .await
            .unwrap_err();
        assert_eq!(backend_state(&error).map(|(b, _, _)| b), Some(BackendKind::MySql));
        conn.query_drop(format!("DROP PROCEDURE `{procedure}`"))
            .await
            .unwrap();
        let error = executor
            .execute_many(vec![
                SqlStatement::script("SELECT 1"),
                SqlStatement::script("SELEC 1"),
            ])
            .await
            .unwrap_err();
        assert_eq!(backend_state(&error).map(|(b, _, _)| b), Some(BackendKind::MySql));
        conn.disconnect().await.unwrap();
    }
}
