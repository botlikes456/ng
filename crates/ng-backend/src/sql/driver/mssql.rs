use std::borrow::Cow;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use bigdecimal::BigDecimal;
use bigdecimal::num_traits::ToPrimitive;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use tiberius::numeric::Numeric;
use tiberius::{AuthMethod, ColumnData, Config, EncryptionLevel, FromSql, ToSql};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use url::Url;

use crate::sql::dialect::SqlDialect;
use crate::sql::mssql::MsSqlDialect;
use crate::sql::statement::{SqlConnection, SqlExecutor, SqlSessionExecutor, SqlStatement};
use crate::sql::storage::SqlStorage;
use ng_model::{Row, Value};
use ng_storage::{
    BackendKind, ConstraintKind, Storage, StorageConfig, StorageError, StorageFactory,
};

type MsSqlClient = tiberius::Client<Compat<TcpStream>>;

fn map_io_error(error: std::io::Error) -> StorageError {
    StorageError::Connection {
        backend: BackendKind::MsSql,
        message: error.to_string(),
        retryable: true,
    }
}

fn map_server_error(code: u32, message: &str) -> StorageError {
    let kind = match code {
        2601 | 2627 => Some(ConstraintKind::Unique),
        547 => Some(ConstraintKind::ForeignKey),
        515 => Some(ConstraintKind::NotNull),
        _ => None,
    };
    if let Some(kind) = kind {
        return StorageError::Constraint {
            kind,
            constraint: None,
            message: message.to_string(),
        };
    }
    StorageError::Backend {
        backend: BackendKind::MsSql,
        code: Some(code.to_string()),
        message: message.to_string(),
        retryable: false,
    }
}

fn map_mssql_error(error: tiberius::error::Error) -> StorageError {
    match error {
        tiberius::error::Error::Server(server) => {
            map_server_error(server.code(), server.message())
        }
        tiberius::error::Error::Io { message, .. } => StorageError::Connection {
            backend: BackendKind::MsSql,
            message,
            retryable: true,
        },
        tiberius::error::Error::Tls(message) => StorageError::Connection {
            backend: BackendKind::MsSql,
            message,
            retryable: false,
        },
        other => StorageError::Backend {
            backend: BackendKind::MsSql,
            code: None,
            message: other.to_string(),
            retryable: false,
        },
    }
}

fn invalid_config(message: impl Into<String>) -> StorageError {
    StorageError::backend(BackendKind::MsSql, message.into(), false)
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let (Some(high), Some(low)) = (
                hex_value(bytes[index + 1]),
                hex_value(bytes[index + 2]),
            )
        {
            output.push(high * 16 + low);
            index += 3;
            continue;
        }
        output.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&output).into_owned()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn parse_bool(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" => Some(false),
        _ => None,
    }
}

fn apply_params(
    config: &mut Config,
    params: &[(String, String)],
) -> Result<(), StorageError> {
    let mut trust_cert = false;
    let mut ca_path: Option<String> = None;
    let mut hostname: Option<String> = None;
    for (key, value) in params {
        let key = key.trim().to_ascii_lowercase();
        let value = value.trim();
        match key.as_str() {
            "encrypt" | "encryption" => {
                let encryption = match value.to_ascii_lowercase().as_str() {
                    "true" | "1" | "yes" | "required" => EncryptionLevel::Required,
                    "false" | "0" | "no" | "off" => EncryptionLevel::Off,
                    "on" => EncryptionLevel::On,
                    "not_supported" | "not-supported" => EncryptionLevel::NotSupported,
                    "strict" => EncryptionLevel::Strict,
                    _ => {
                        return Err(invalid_config(format!(
                            "invalid mssql encrypt value[{value}]"
                        )));
                    }
                };
                config.encryption(encryption);
            }
            "trust_server_certificate" | "trustservercertificate" | "trust_cert" => {
                trust_cert = parse_bool(value).ok_or_else(|| {
                    invalid_config(format!("invalid mssql trust certificate value[{value}]"))
                })?;
            }
            "ssl_ca" | "trust_cert_ca" => {
                if !value.is_empty() {
                    ca_path = Some(value.to_string());
                }
            }
            "hostname_in_certificate" => {
                if !value.is_empty() {
                    hostname = Some(value.to_string());
                }
            }
            "instance_name" => {
                if !value.is_empty() {
                    config.instance_name(value);
                }
            }
            "application_name" => {
                if !value.is_empty() {
                    config.application_name(value);
                }
            }
            _ => {}
        }
    }
    if trust_cert && ca_path.is_some() {
        return Err(invalid_config(
            "mssql trust_server_certificate and ssl_ca are mutually exclusive",
        ));
    }
    if trust_cert {
        config.trust_cert();
    }
    if let Some(path) = ca_path {
        config.trust_cert_ca(path);
    }
    if let Some(hostname) = hostname {
        config.hostname_in_certificate(hostname);
    }
    Ok(())
}

fn config_from_url(url: &str) -> Result<Config, StorageError> {
    let parsed = Url::parse(url)
        .map_err(|error| invalid_config(format!("invalid mssql url: {error}")))?;
    match parsed.scheme() {
        "mssql" | "sqlserver" => {}
        other => {
            return Err(invalid_config(format!(
                "unsupported mssql url scheme[{other}]"
            )));
        }
    }
    let host = parsed
        .host_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid_config("mssql url requires a host"))?;
    let mut config = Config::new();
    config.host(host);
    if let Some(port) = parsed.port() {
        config.port(port);
    }
    let database = parsed.path().trim_start_matches('/');
    if !database.is_empty() {
        config.database(percent_decode(database));
    }
    let username = percent_decode(parsed.username());
    let password = parsed
        .password()
        .map(percent_decode)
        .unwrap_or_default();
    if !username.is_empty() {
        config.authentication(AuthMethod::sql_server(username, password));
    }
    let mut params: Vec<(String, String)> = Vec::new();
    for (name, value) in parsed.query_pairs() {
        params.push((name.into_owned(), value.into_owned()));
    }
    apply_params(&mut config, &params)?;
    Ok(config)
}

fn config_from_storage(config: &StorageConfig) -> Result<Config, StorageError> {
    if let Some(url) = config.param("url") {
        let trimmed = url.trim();
        if !trimmed.is_empty() {
            if trimmed.contains('=') {
                let mut parsed = Config::from_ado_string(trimmed)
                    .map_err(|error| invalid_config(format!("invalid mssql dsn: {error}")))?;
                let mut params: Vec<(String, String)> = config
                    .params
                    .iter()
                    .filter(|(key, _)| key.as_str() != "url")
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect();
                params.sort();
                apply_params(&mut parsed, &params)?;
                return Ok(parsed);
            }
            let mut parsed = config_from_url(trimmed)?;
            let mut params: Vec<(String, String)> = config
                .params
                .iter()
                .filter(|(key, _)| key.as_str() != "url")
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            params.sort();
            apply_params(&mut parsed, &params)?;
            return Ok(parsed);
        }
    }
    if let Some(dsn) = config.param("dsn") {
        let trimmed = dsn.trim();
        if !trimmed.is_empty() {
            let mut parsed = Config::from_ado_string(trimmed)
                .map_err(|error| invalid_config(format!("invalid mssql dsn: {error}")))?;
            let mut params: Vec<(String, String)> = config
                .params
                .iter()
                .filter(|(key, _)| key.as_str() != "dsn")
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            params.sort();
            apply_params(&mut parsed, &params)?;
            return Ok(parsed);
        }
    }
    let host = config.host.as_deref().unwrap_or("localhost");
    let port = config
        .port
        .or_else(|| config.param("port").and_then(|value| value.parse().ok()))
        .unwrap_or(1433);
    let database = config
        .database
        .as_deref()
        .or_else(|| config.param("database"))
        .or_else(|| config.param("dbname"))
        .ok_or_else(|| invalid_config("mssql database name is not configured"))?;
    let username = config
        .username
        .as_deref()
        .or_else(|| config.param("username"))
        .ok_or_else(|| invalid_config("mssql username is not configured"))?;
    let password = config
        .password
        .clone()
        .or_else(|| config.param("password").map(str::to_string))
        .unwrap_or_default();
    let mut parsed = Config::new();
    parsed.host(host);
    parsed.port(port);
    parsed.database(database);
    parsed.authentication(AuthMethod::sql_server(username, password));
    let mut params: Vec<(String, String)> = config
        .params
        .iter()
        .filter(|(key, _)| {
            !matches!(
                key.to_ascii_lowercase().as_str(),
                "database" | "dbname" | "username" | "password" | "port"
            )
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    params.sort();
    apply_params(&mut parsed, &params)?;
    Ok(parsed)
}

fn decimal_to_numeric(value: &BigDecimal) -> Result<Numeric, StorageError> {
    let (int, exp) = value.as_bigint_and_exponent();
    let (int, exp) = if exp < 0 {
        value.with_scale(0).into_bigint_and_exponent()
    } else {
        (int, exp)
    };
    let scaled = int.to_i128().ok_or_else(|| StorageError::TypeConversion {
        column: None,
        message: "decimal value overflows SQL Server numeric range".to_string(),
    })?;
    let scale = u8::try_from(exp)
        .ok()
        .filter(|scale| *scale <= Numeric::MAX_NUMERIC_SCALE)
        .ok_or_else(|| StorageError::TypeConversion {
            column: None,
            message: format!("decimal scale[{exp}] exceeds SQL Server max scale 38"),
        })?;
    Ok(Numeric::new_with_scale(scaled, scale))
}

enum MsSqlParam {
    Null,
    Bool(bool),
    Int(i64),
    Decimal(Numeric),
    String(String),
    Date(NaiveDate),
    Time(NaiveTime),
    DateTime(NaiveDateTime),
}

impl ToSql for MsSqlParam {
    fn to_sql(&self) -> ColumnData<'_> {
        match self {
            Self::Null => ColumnData::String(None),
            Self::Bool(value) => ColumnData::Bit(Some(*value)),
            Self::Int(value) => ColumnData::I64(Some(*value)),
            Self::Decimal(value) => ToSql::to_sql(value),
            Self::String(value) => ColumnData::String(Some(Cow::Borrowed(value.as_str()))),
            Self::Date(value) => ToSql::to_sql(value),
            Self::Time(value) => ToSql::to_sql(value),
            Self::DateTime(value) => ToSql::to_sql(value),
        }
    }
}

fn convert_param(value: &Value) -> Result<MsSqlParam, StorageError> {
    Ok(match value {
        Value::Null => MsSqlParam::Null,
        Value::Bool(value) => MsSqlParam::Bool(*value),
        Value::Int(value) => MsSqlParam::Int(*value),
        Value::Decimal(value) => MsSqlParam::Decimal(decimal_to_numeric(value)?),
        Value::String(value) => MsSqlParam::String(value.clone()),
        Value::Date(value) => MsSqlParam::Date(*value),
        Value::Time(value) => MsSqlParam::Time(*value),
        Value::DateTime(value) => MsSqlParam::DateTime(*value),
        value @ (Value::Object(_) | Value::Array(_)) => {
            MsSqlParam::String(value.clone().into_json().to_string())
        }
    })
}

fn convert_params(values: &[Value]) -> Result<Vec<MsSqlParam>, StorageError> {
    values.iter().map(convert_param).collect()
}

fn decimal_from_text(text: &str) -> Value {
    let text = text.trim();
    let text = text.strip_suffix('.').unwrap_or(text);
    BigDecimal::from_str(text)
        .map(Value::Decimal)
        .unwrap_or_else(|_| Value::String(text.to_string()))
}

fn convert_column_data(data: &ColumnData<'static>) -> Result<Value, StorageError> {
    let value = match data {
        ColumnData::U8(Some(value)) => Value::Int(i64::from(*value)),
        ColumnData::I16(Some(value)) => Value::Int(i64::from(*value)),
        ColumnData::I32(Some(value)) => Value::Int(i64::from(*value)),
        ColumnData::I64(Some(value)) => Value::Int(*value),
        ColumnData::F32(Some(value)) => decimal_from_text(&value.to_string()),
        ColumnData::F64(Some(value)) => decimal_from_text(&value.to_string()),
        ColumnData::Bit(Some(value)) => Value::Bool(*value),
        ColumnData::String(Some(value)) => Value::String(value.as_ref().to_string()),
        ColumnData::Guid(Some(value)) => Value::String(value.to_string()),
        ColumnData::Binary(Some(value)) => {
            Value::String(String::from_utf8_lossy(value.as_ref()).into_owned())
        }
        ColumnData::Numeric(Some(value)) => decimal_from_text(&value.to_string()),
        ColumnData::Xml(Some(value)) => {
            Value::String(value.as_ref().to_string())
        }
        ColumnData::Date(Some(_)) => NaiveDate::from_sql(data)
            .map_err(map_mssql_error)?
            .map(Value::Date)
            .unwrap_or(Value::Null),
        ColumnData::Time(Some(_)) => NaiveTime::from_sql(data)
            .map_err(map_mssql_error)?
            .map(Value::Time)
            .unwrap_or(Value::Null),
        ColumnData::DateTime2(Some(_))
        | ColumnData::DateTime(Some(_))
        | ColumnData::SmallDateTime(Some(_)) => NaiveDateTime::from_sql(data)
            .map_err(map_mssql_error)?
            .map(Value::DateTime)
            .unwrap_or(Value::Null),
        ColumnData::DateTimeOffset(Some(_)) => {
            chrono::DateTime::<chrono::Utc>::from_sql(data)
                .map_err(map_mssql_error)?
                .map(|value| Value::DateTime(value.naive_utc()))
                .unwrap_or(Value::Null)
        }
        ColumnData::U8(None)
        | ColumnData::I16(None)
        | ColumnData::I32(None)
        | ColumnData::I64(None)
        | ColumnData::F32(None)
        | ColumnData::F64(None)
        | ColumnData::Bit(None)
        | ColumnData::String(None)
        | ColumnData::Guid(None)
        | ColumnData::Binary(None)
        | ColumnData::Numeric(None)
        | ColumnData::Xml(None)
        | ColumnData::DateTime(None)
        | ColumnData::SmallDateTime(None)
        | ColumnData::Time(None)
        | ColumnData::Date(None)
        | ColumnData::DateTime2(None)
        | ColumnData::DateTimeOffset(None) => Value::Null,
    };
    Ok(value)
}

fn convert_row(row: tiberius::Row) -> Result<Row, StorageError> {
    let mut output = Row::new();
    for (column, data) in row.cells() {
        let value = convert_column_data(data)?;
        output.insert(column.name().to_string(), value);
    }
    Ok(output)
}

pub(crate) struct MsSqlExecutor {
    config: Config,
}

impl MsSqlExecutor {
    pub fn new(config: &StorageConfig) -> Result<Self, StorageError> {
        Ok(Self {
            config: config_from_storage(config)?,
        })
    }

    async fn connect(&self) -> Result<MsSqlClient, StorageError> {
        let tcp = TcpStream::connect(self.config.get_addr())
            .await
            .map_err(map_io_error)?;
        tcp.set_nodelay(true).map_err(map_io_error)?;
        tiberius::Client::connect(self.config.clone(), tcp.compat_write())
            .await
            .map_err(map_mssql_error)
    }
}

async fn fetch_with(client: &mut MsSqlClient, statement: SqlStatement) -> Result<Vec<Row>, StorageError> {
    let params = convert_params(&statement.params)?;
    let bindings: Vec<&dyn ToSql> = params
        .iter()
        .map(|param| param as &dyn ToSql)
        .collect();
    let stream = client
        .query(statement.sql, &bindings)
        .await
        .map_err(map_mssql_error)?;
    let rows = stream.into_first_result().await.map_err(map_mssql_error)?;
    rows.into_iter().map(convert_row).collect()
}

async fn execute_with(
    client: &mut MsSqlClient,
    statement: SqlStatement,
) -> Result<u64, StorageError> {
    let params = convert_params(&statement.params)?;
    let bindings: Vec<&dyn ToSql> = params
        .iter()
        .map(|param| param as &dyn ToSql)
        .collect();
    let result = client
        .execute(statement.sql, &bindings)
        .await
        .map_err(map_mssql_error)?;
    Ok(result.total())
}

async fn execute_many_with(
    client: &mut MsSqlClient,
    statements: Vec<SqlStatement>,
) -> Result<(), StorageError> {
    for statement in statements {
        execute_with(client, statement).await?;
    }
    Ok(())
}

#[async_trait]
impl SqlConnection for MsSqlExecutor {
    async fn fetch(&self, statement: SqlStatement) -> Result<Vec<Row>, StorageError> {
        let mut client = self.connect().await?;
        fetch_with(&mut client, statement).await
    }

    async fn execute(&self, statement: SqlStatement) -> Result<u64, StorageError> {
        let mut client = self.connect().await?;
        execute_with(&mut client, statement).await
    }

    async fn execute_many(&self, statements: Vec<SqlStatement>) -> Result<(), StorageError> {
        let mut client = self.connect().await?;
        execute_many_with(&mut client, statements).await
    }
}

#[async_trait]
impl SqlExecutor for MsSqlExecutor {
    async fn begin(&self) -> Result<Box<dyn SqlSessionExecutor>, StorageError> {
        let mut client = self.connect().await?;
        client
            .begin_transaction()
            .await
            .map_err(map_mssql_error)?;
        Ok(Box::new(MsSqlSession {
            client: Mutex::new(Some(client)),
        }))
    }
}

struct MsSqlSession {
    client: Mutex<Option<MsSqlClient>>,
}

fn finished_transaction() -> StorageError {
    StorageError::Transaction {
        message: "transaction has already been finished".to_string(),
    }
}

#[async_trait]
impl SqlConnection for MsSqlSession {
    async fn fetch(&self, statement: SqlStatement) -> Result<Vec<Row>, StorageError> {
        let mut guard = self.client.lock().await;
        let client = guard.as_mut().ok_or_else(finished_transaction)?;
        fetch_with(client, statement).await
    }

    async fn execute(&self, statement: SqlStatement) -> Result<u64, StorageError> {
        let mut guard = self.client.lock().await;
        let client = guard.as_mut().ok_or_else(finished_transaction)?;
        execute_with(client, statement).await
    }

    async fn execute_many(&self, statements: Vec<SqlStatement>) -> Result<(), StorageError> {
        let mut guard = self.client.lock().await;
        let client = guard.as_mut().ok_or_else(finished_transaction)?;
        execute_many_with(client, statements).await
    }
}

#[async_trait]
impl SqlSessionExecutor for MsSqlSession {
    async fn commit(&mut self) -> Result<(), StorageError> {
        let mut guard = self.client.lock().await;
        let client = guard.as_mut().ok_or_else(finished_transaction)?;
        client
            .commit_transaction()
            .await
            .map_err(map_mssql_error)?;
        *guard = None;
        Ok(())
    }

    async fn rollback(&mut self) -> Result<(), StorageError> {
        let mut guard = self.client.lock().await;
        let client = guard.as_mut().ok_or_else(finished_transaction)?;
        client
            .rollback_transaction()
            .await
            .map_err(map_mssql_error)?;
        *guard = None;
        Ok(())
    }
}

pub struct MsSqlStorageFactory;

#[async_trait]
impl StorageFactory for MsSqlStorageFactory {
    fn backend(&self) -> BackendKind {
        BackendKind::MsSql
    }

    async fn create(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>, StorageError> {
        let executor = Arc::new(MsSqlExecutor::new(config)?);
        let dialect: Arc<dyn SqlDialect> = Arc::new(MsSqlDialect::new());
        Ok(Arc::new(SqlStorage::new(dialect, executor)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bigdecimal::num_bigint::BigInt;
    use ng_storage::ConstraintKind;
    use tiberius::time::{Date, DateTime2, Time};

    fn constraint_kind(error: &StorageError) -> Option<ConstraintKind> {
        if let StorageError::Constraint { kind, .. } = error {
            Some(*kind)
        } else {
            None
        }
    }

    fn url_config(url: &str) -> StorageConfig {
        let mut config = StorageConfig::new(BackendKind::MsSql);
        config
            .params
            .insert("url".to_string(), url.to_string());
        config
    }

    #[test]
    fn map_server_error_covers_constraint_and_backend_codes() {
        assert_eq!(
            constraint_kind(&map_server_error(2627, "dup")),
            Some(ConstraintKind::Unique)
        );
        assert_eq!(
            constraint_kind(&map_server_error(2601, "dup")),
            Some(ConstraintKind::Unique)
        );
        assert_eq!(
            constraint_kind(&map_server_error(547, "fk")),
            Some(ConstraintKind::ForeignKey)
        );
        assert_eq!(
            constraint_kind(&map_server_error(515, "null")),
            Some(ConstraintKind::NotNull)
        );
        let error = map_server_error(102, "syntax");
        assert!(matches!(
            error,
            StorageError::Backend {
                backend: BackendKind::MsSql,
                code: Some(ref code),
                retryable: false,
                ..
            } if code == "102"
        ));
        assert_eq!(constraint_kind(&error), None);
    }

    #[test]
    fn map_mssql_error_covers_driver_variants() {
        let io = map_mssql_error(tiberius::error::Error::Io {
            kind: std::io::ErrorKind::ConnectionRefused,
            message: "refused".to_string(),
        });
        assert!(matches!(
            io,
            StorageError::Connection {
                backend: BackendKind::MsSql,
                retryable: true,
                ..
            }
        ));
        let tls = map_mssql_error(tiberius::error::Error::Tls("bad cert".to_string()));
        assert!(matches!(
            tls,
            StorageError::Connection {
                backend: BackendKind::MsSql,
                retryable: false,
                ..
            }
        ));
        let protocol = map_mssql_error(tiberius::error::Error::Protocol("bad".into()));
        assert!(matches!(
            protocol,
            StorageError::Backend {
                backend: BackendKind::MsSql,
                code: None,
                retryable: false,
                ..
            }
        ));
    }

    #[test]
    fn percent_decode_and_http_helpers() {
        assert_eq!(percent_decode("user%40name"), "user@name");
        assert_eq!(percent_decode("100%"), "100%");
        assert_eq!(percent_decode("%zz"), "%zz");
        assert!(parse_bool("yes") == Some(true));
        assert!(parse_bool("off") == Some(false));
        assert!(parse_bool("maybe").is_none());
    }

    #[test]
    fn apply_params_covers_remaining_options() {
        let mut config = Config::new();
        apply_params(
            &mut config,
            &[
                ("encrypt".to_string(), "on".to_string()),
                ("hostname_in_certificate".to_string(), "db.example.com".to_string()),
                ("instance_name".to_string(), "SQLEXPRESS".to_string()),
                ("application_name".to_string(), "ng".to_string()),
                ("ssl_ca".to_string(), "/tmp/ca.pem".to_string()),
                ("unknown".to_string(), "ignored".to_string()),
            ],
        )
        .unwrap();
        let mut empty = Config::new();
        apply_params(
            &mut empty,
            &[
                ("hostname_in_certificate".to_string(), String::new()),
                ("instance_name".to_string(), String::new()),
                ("application_name".to_string(), String::new()),
                ("ssl_ca".to_string(), String::new()),
            ],
        )
        .unwrap();
        let mut both = Config::new();
        let error = apply_params(
            &mut both,
            &[
                ("trust_cert".to_string(), "true".to_string()),
                ("ssl_ca".to_string(), "/tmp/ca.pem".to_string()),
            ],
        )
        .unwrap_err();
        assert!(matches!(error, StorageError::Backend { .. }));
    }

    #[test]
    fn config_from_storage_handles_url_with_params_and_dsn_param() {
        let mut url = url_config("mssql://sa:pw@localhost:1433/db");
        url.params.insert("encrypt".to_string(), "off".to_string());
        assert_eq!(config_from_storage(&url).unwrap().get_addr(), "localhost:1433");

        let mut dsn = StorageConfig::new(BackendKind::MsSql);
        dsn.params.insert(
            "dsn".to_string(),
            "Server=tcp:localhost,1433;Database=master;User Id=sa;Password=x;TrustServerCertificate=true"
                .to_string(),
        );
        dsn.params.insert("encrypt".to_string(), "off".to_string());
        assert_eq!(config_from_storage(&dsn).unwrap().get_addr(), "localhost:1433");
    }

    #[test]
    fn config_from_url_builds_and_applies_query_params() {
        let config = config_from_url(
            "mssql://user%40domain:p%40ss@db.example.com:1434/sample?encrypt=false&trust_server_certificate=true&application_name=ng",
        )
        .unwrap();
        assert_eq!(config.get_addr(), "db.example.com:1434");
        let parsed = config_from_url("sqlserver://localhost/db?encrypt=strict").unwrap();
        assert_eq!(parsed.get_addr(), "localhost:1433");
        assert!(config_from_url("postgres://localhost/db").is_err());
        assert!(config_from_url("mssql:///db").is_err());
        assert!(config_from_url("mssql://localhost/db?encrypt=bogus").is_err());
        assert!(
            config_from_url("mssql://localhost/db?trust_server_certificate=true&ssl_ca=/tmp/ca.pem")
                .is_err()
        );
        assert!(config_from_url("not a url").is_err());
    }

    #[test]
    fn config_from_storage_supports_fields_dsn_and_validation() {
        let mut config = StorageConfig::new(BackendKind::MsSql);
        config.host = Some("localhost".to_string());
        config.port = Some(1435);
        config.database = Some("db".to_string());
        config.username = Some("sa".to_string());
        config.password = Some("secret".to_string());
        config.params.insert("encrypt".to_string(), "off".to_string());
        let parsed = config_from_storage(&config).unwrap();
        assert_eq!(parsed.get_addr(), "localhost:1435");

        let dsn = url_config(
            "Server=tcp:localhost,1433;Database=master;User Id=sa;Password=x;TrustServerCertificate=true",
        );
        let dsn_config = config_from_storage(&dsn).unwrap();
        assert_eq!(dsn_config.get_addr(), "localhost:1433");

        let url = url_config("mssql://sa:pw@localhost:1433/db?encrypt=false");
        assert_eq!(config_from_storage(&url).unwrap().get_addr(), "localhost:1433");

        let mut missing_db = StorageConfig::new(BackendKind::MsSql);
        missing_db.username = Some("sa".to_string());
        assert!(config_from_storage(&missing_db).is_err());

        let mut missing_user = StorageConfig::new(BackendKind::MsSql);
        missing_user.database = Some("db".to_string());
        assert!(config_from_storage(&missing_user).is_err());

        let mut invalid_encrypt = url_config("mssql://sa:pw@localhost/db");
        invalid_encrypt
            .params
            .insert("encrypt".to_string(), "bogus".to_string());
        assert!(config_from_storage(&invalid_encrypt).is_err());

        let mut invalid_trust = url_config("mssql://sa:pw@localhost/db");
        invalid_trust
            .params
            .insert("trust_cert".to_string(), "maybe".to_string());
        assert!(config_from_storage(&invalid_trust).is_err());

        let mut defaults = StorageConfig::new(BackendKind::MsSql);
        defaults.database = Some("db".to_string());
        defaults.username = Some("sa".to_string());
        defaults.params.insert("port".to_string(), "1440".to_string());
        assert_eq!(
            config_from_storage(&defaults).unwrap().get_addr(),
            "localhost:1440"
        );

        let mut blank_url = StorageConfig::new(BackendKind::MsSql);
        blank_url.database = Some("db".to_string());
        blank_url.username = Some("sa".to_string());
        blank_url.params.insert("url".to_string(), "   ".to_string());
        blank_url.params.insert("dsn".to_string(), "  ".to_string());
        assert_eq!(
            config_from_storage(&blank_url).unwrap().get_addr(),
            "localhost:1433"
        );
    }

    #[test]
    fn decimal_to_numeric_handles_scale_and_overflow() {
        let numeric = decimal_to_numeric(&BigDecimal::from_str("12345.6789").unwrap()).unwrap();
        assert_eq!(numeric.value(), 123456789);
        assert_eq!(numeric.scale(), 4);

        let integer = decimal_to_numeric(&BigDecimal::from_str("9000").unwrap()).unwrap();
        assert_eq!(integer.value(), 9000);
        assert_eq!(integer.scale(), 0);

        let negative_scale =
            BigDecimal::new(BigInt::from(9), -3);
        let scaled = decimal_to_numeric(&negative_scale).unwrap();
        assert_eq!(scaled.value(), 9000);
        assert_eq!(scaled.scale(), 0);

        let huge = BigDecimal::from_str("1e50").unwrap();
        assert!(decimal_to_numeric(&huge).is_err());

        let too_many_scale = BigDecimal::from_str("0.1234567890123456789012345678901234567890")
            .unwrap();
        assert!(decimal_to_numeric(&too_many_scale).is_err());

        let tiny = BigDecimal::from_str("0.0000000000000000000000000000000000000001").unwrap();
        assert!(decimal_to_numeric(&tiny).is_err());
    }

    #[test]
    fn convert_tiberius_row_maps_columns() {
        let row = tiberius::Row::builder()
            .column("id", tiberius::ColumnType::Int4, ColumnData::I32(Some(7)))
            .column(
                "name",
                tiberius::ColumnType::NVarchar,
                ColumnData::String(Some(Cow::Owned("alice".to_string()))),
            )
            .build();
        let converted = convert_row(row).unwrap();
        assert_eq!(converted.get("id"), Some(&Value::Int(7)));
        assert_eq!(
            converted.get("name"),
            Some(&Value::String("alice".to_string()))
        );
    }

    #[test]
    fn convert_param_covers_all_value_variants() {
        let date = NaiveDate::from_ymd_opt(2024, 1, 2).unwrap();
        let time = NaiveTime::from_hms_opt(3, 4, 5).unwrap();
        let datetime = date.and_time(time);
        let values = vec![
            Value::Null,
            Value::Bool(true),
            Value::Int(7),
            Value::Decimal(BigDecimal::from_str("1.5").unwrap()),
            Value::String("text".to_string()),
            Value::Date(date),
            Value::Time(time),
            Value::DateTime(datetime),
            Value::Object(indexmap::IndexMap::new()),
            Value::Array(Vec::new()),
        ];
        let params = convert_params(&values).unwrap();
        assert_eq!(params.len(), values.len());
        assert!(matches!(params[0].to_sql(), ColumnData::String(None)));
        assert!(matches!(params[1].to_sql(), ColumnData::Bit(Some(true))));
        assert!(matches!(params[2].to_sql(), ColumnData::I64(Some(7))));
        assert!(matches!(params[3].to_sql(), ColumnData::Numeric(Some(_))));
        assert!(matches!(params[4].to_sql(), ColumnData::String(Some(_))));
        assert!(matches!(params[5].to_sql(), ColumnData::Date(Some(_))));
        assert!(matches!(params[6].to_sql(), ColumnData::Time(Some(_))));
        assert!(matches!(params[7].to_sql(), ColumnData::DateTime2(Some(_))));
        assert!(matches!(params[8].to_sql(), ColumnData::String(Some(_))));
        assert!(matches!(params[9].to_sql(), ColumnData::String(Some(_))));

        let overflow = Value::Decimal(BigDecimal::from_str("1e50").unwrap());
        assert!(convert_param(&overflow).is_err());
    }

    #[test]
    fn convert_column_data_covers_every_variant() {
        let cases: Vec<(ColumnData<'static>, Value)> = vec![
            (ColumnData::U8(Some(1)), Value::Int(1)),
            (ColumnData::I16(Some(2)), Value::Int(2)),
            (ColumnData::I32(Some(3)), Value::Int(3)),
            (ColumnData::I64(Some(4)), Value::Int(4)),
            (ColumnData::F32(Some(1.5)), Value::Decimal(BigDecimal::from_str("1.5").unwrap())),
            (ColumnData::F64(Some(2.5)), Value::Decimal(BigDecimal::from_str("2.5").unwrap())),
            (ColumnData::Bit(Some(true)), Value::Bool(true)),
            (ColumnData::String(Some(Cow::Owned("s".to_string()))), Value::String("s".to_string())),
            (ColumnData::Guid(Some(tiberius::Uuid::nil())), Value::String(tiberius::Uuid::nil().to_string())),
            (ColumnData::Binary(Some(Cow::Owned(vec![104, 105]))), Value::String("hi".to_string())),
            (ColumnData::Numeric(Some(Numeric::new_with_scale(1234, 2))), Value::Decimal(BigDecimal::from_str("12.34").unwrap())),
            (ColumnData::Numeric(Some(Numeric::new_with_scale(7, 0))), Value::Decimal(BigDecimal::from_str("7").unwrap())),
            (ColumnData::Date(Some(Date::new(0))), Value::Date(NaiveDate::from_ymd_opt(1, 1, 1).unwrap())),
            (ColumnData::Time(Some(Time::new(0, 7))), Value::Time(NaiveTime::from_hms_opt(0, 0, 0).unwrap())),
            (
                ColumnData::DateTime2(Some(DateTime2::new(Date::new(0), Time::new(0, 7)))),
                Value::DateTime(NaiveDate::from_ymd_opt(1, 1, 1).unwrap().and_hms_opt(0, 0, 0).unwrap()),
            ),
            (
                ColumnData::DateTime(Some(tiberius::time::DateTime::new(0, 0))),
                Value::DateTime(NaiveDate::from_ymd_opt(1900, 1, 1).unwrap().and_hms_opt(0, 0, 0).unwrap()),
            ),
            (
                ColumnData::SmallDateTime(Some(tiberius::time::SmallDateTime::new(0, 0))),
                Value::DateTime(NaiveDate::from_ymd_opt(1900, 1, 1).unwrap().and_hms_opt(0, 0, 0).unwrap()),
            ),
            (
                ColumnData::DateTimeOffset(Some(tiberius::time::DateTimeOffset::new(
                    DateTime2::new(Date::new(0), Time::new(0, 7)),
                    0,
                ))),
                Value::DateTime(NaiveDate::from_ymd_opt(1, 1, 1).unwrap().and_hms_opt(0, 0, 0).unwrap()),
            ),
            (ColumnData::U8(None), Value::Null),
            (ColumnData::I16(None), Value::Null),
            (ColumnData::I32(None), Value::Null),
            (ColumnData::I64(None), Value::Null),
            (ColumnData::F32(None), Value::Null),
            (ColumnData::F64(None), Value::Null),
            (ColumnData::Bit(None), Value::Null),
            (ColumnData::String(None), Value::Null),
            (ColumnData::Guid(None), Value::Null),
            (ColumnData::Binary(None), Value::Null),
            (ColumnData::Numeric(None), Value::Null),
            (ColumnData::Xml(None), Value::Null),
            (ColumnData::DateTime(None), Value::Null),
            (ColumnData::SmallDateTime(None), Value::Null),
            (ColumnData::Time(None), Value::Null),
            (ColumnData::Date(None), Value::Null),
            (ColumnData::DateTime2(None), Value::Null),
            (ColumnData::DateTimeOffset(None), Value::Null),
        ];
        for (data, expected) in cases {
            assert_eq!(convert_column_data(&data).unwrap(), expected);
        }
        let xml = ColumnData::Xml(Some(Cow::Owned(tiberius::xml::XmlData::new("<a/>".to_string()))));
        assert_eq!(convert_column_data(&xml).unwrap(), Value::String("<a/>".to_string()));
    }

    #[test]
    fn decimal_from_text_handles_edge_cases() {
        assert_eq!(
            decimal_from_text("12."),
            Value::Decimal(BigDecimal::from_str("12").unwrap())
        );
        assert_eq!(
            decimal_from_text("not-a-number"),
            Value::String("not-a-number".to_string())
        );
    }

    #[tokio::test]
    async fn mssql_executor_reports_connection_errors_and_finished_sessions() {
        let mut config = StorageConfig::new(BackendKind::MsSql);
        config.host = Some("127.0.0.1".to_string());
        config.port = Some(1);
        config.database = Some("db".to_string());
        config.username = Some("sa".to_string());
        config.password = Some("pw".to_string());
        config.params.insert("encrypt".to_string(), "false".to_string());
        let executor = MsSqlExecutor::new(&config).unwrap();
        let error = executor
            .fetch(SqlStatement::script("SELECT 1"))
            .await
            .unwrap_err();
        assert!(matches!(error, StorageError::Connection { .. }));
        let error = executor.begin().await.map(|_| ()).unwrap_err();
        assert!(matches!(error, StorageError::Connection { .. }));

        let session = MsSqlSession {
            client: Mutex::new(None),
        };
        let error = SqlConnection::fetch(&session, SqlStatement::script("SELECT 1"))
            .await
            .unwrap_err();
        assert!(matches!(error, StorageError::Transaction { .. }));
        let mut session = session;
        assert!(SqlSessionExecutor::commit(&mut session).await.is_err());
        assert!(SqlSessionExecutor::rollback(&mut session).await.is_err());
    }

    #[tokio::test]
    async fn mssql_factory_creates_storage_with_mssql_capabilities() {
        let mut config = StorageConfig::new(BackendKind::MsSql);
        config.host = Some("127.0.0.1".to_string());
        config.port = Some(1);
        config.database = Some("db".to_string());
        config.username = Some("sa".to_string());
        config.password = Some("pw".to_string());
        config.params.insert("encrypt".to_string(), "false".to_string());
        let factory = MsSqlStorageFactory;
        assert_eq!(factory.backend(), BackendKind::MsSql);
        let storage = factory.create(&config).await.unwrap();
        let capabilities = storage.capabilities();
        assert_eq!(capabilities.backend, BackendKind::MsSql);
        assert!(capabilities.supports(ng_storage::Capability::SkipLocked));
        assert!(!capabilities.supports(ng_storage::Capability::RowLock));
        assert!(!capabilities.supports(ng_storage::Capability::NativeJson));
        let error = storage.begin().await.map(|_| ()).unwrap_err();
        assert!(matches!(error, StorageError::Connection { .. }));
    }
}
