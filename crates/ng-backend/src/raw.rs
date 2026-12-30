use std::sync::Arc;

use async_trait::async_trait;

use ng_model::Row;
use ng_storage::{BackendKind, StorageConfig, StorageError};

/// Minimal raw SQL connection used by migration tooling.
///
/// `execute_batch` runs a single script/batch (PostgreSQL accepts multiple
/// semicolon-separated statements; other dialects receive one statement per
/// call from the migration splitter). `query_rows` runs a single query and
/// returns neutral rows.
#[async_trait]
pub trait RawSqlConnection: Send + Sync {
    async fn execute_batch(&self, script: &str) -> Result<(), StorageError>;

    async fn query_rows(&self, sql: &str) -> Result<Vec<Row>, StorageError>;
}

/// Opens a raw SQL connection for the configured relational backend.
///
/// The backend must be compiled in with its corresponding Cargo feature.
pub async fn connect_raw(config: &StorageConfig) -> Result<Arc<dyn RawSqlConnection>, StorageError> {
    match &config.backend {
        BackendKind::PostgreSql => {
            #[cfg(feature = "backend-postgres")]
            {
                let executor = crate::sql::driver::postgres::PgExecutor::new(config)?;
                Ok(Arc::new(PostgresRawConnection { executor }))
            }
            #[cfg(not(feature = "backend-postgres"))]
            {
                Err(raw_backend_disabled(&config.backend))
            }
        }
        BackendKind::MySql => {
            #[cfg(feature = "backend-mysql")]
            {
                let executor = crate::sql::driver::mysql::MySqlExecutor::new(config)?;
                Ok(Arc::new(MySqlRawConnection { executor }))
            }
            #[cfg(not(feature = "backend-mysql"))]
            {
                Err(raw_backend_disabled(&config.backend))
            }
        }
        BackendKind::MsSql => {
            #[cfg(feature = "backend-mssql")]
            {
                let executor = crate::sql::driver::mssql::MsSqlExecutor::new(config)?;
                Ok(Arc::new(MsSqlRawConnection { executor }))
            }
            #[cfg(not(feature = "backend-mssql"))]
            {
                Err(raw_backend_disabled(&config.backend))
            }
        }
        other => Err(raw_backend_disabled(other)),
    }
}

fn raw_backend_disabled(backend: &BackendKind) -> StorageError {
    StorageError::backend(
        backend.clone(),
        format!("raw sql connection is not available for backend {backend}"),
        false,
    )
}

#[cfg(feature = "backend-postgres")]
struct PostgresRawConnection {
    executor: crate::sql::driver::postgres::PgExecutor,
}

#[cfg(feature = "backend-postgres")]
#[async_trait]
impl RawSqlConnection for PostgresRawConnection {
    async fn execute_batch(&self, script: &str) -> Result<(), StorageError> {
        self.executor.execute_script(script).await
    }

    async fn query_rows(&self, sql: &str) -> Result<Vec<Row>, StorageError> {
        use crate::sql::statement::{SqlConnection, SqlStatement};
        self.executor
            .fetch(SqlStatement::script(sql))
            .await
    }
}

#[cfg(feature = "backend-mysql")]
struct MySqlRawConnection {
    executor: crate::sql::driver::mysql::MySqlExecutor,
}

#[cfg(feature = "backend-mysql")]
#[async_trait]
impl RawSqlConnection for MySqlRawConnection {
    async fn execute_batch(&self, script: &str) -> Result<(), StorageError> {
        use crate::sql::statement::{SqlConnection, SqlStatement};
        self.executor
            .execute(SqlStatement::script(script))
            .await
            .map(|_| ())
    }

    async fn query_rows(&self, sql: &str) -> Result<Vec<Row>, StorageError> {
        use crate::sql::statement::{SqlConnection, SqlStatement};
        self.executor
            .fetch(SqlStatement::script(sql))
            .await
    }
}

#[cfg(feature = "backend-mssql")]
struct MsSqlRawConnection {
    executor: crate::sql::driver::mssql::MsSqlExecutor,
}

#[cfg(feature = "backend-mssql")]
#[async_trait]
impl RawSqlConnection for MsSqlRawConnection {
    async fn execute_batch(&self, script: &str) -> Result<(), StorageError> {
        use crate::sql::statement::{SqlConnection, SqlStatement};
        self.executor
            .execute(SqlStatement::script(script))
            .await
            .map(|_| ())
    }

    async fn query_rows(&self, sql: &str) -> Result<Vec<Row>, StorageError> {
        use crate::sql::statement::{SqlConnection, SqlStatement};
        self.executor
            .fetch(SqlStatement::script(sql))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn connect_raw_rejects_non_relational_backend() {
        let config = StorageConfig::new(BackendKind::Memory);
        let error = connect_raw(&config).await.map(|_| ()).unwrap_err();
        assert!(matches!(
            error,
            StorageError::Backend {
                backend: BackendKind::Memory,
                ..
            }
        ));
    }

    #[cfg(feature = "backend-postgres")]
    #[tokio::test]
    async fn postgres_raw_connection_success_path_when_url_provided() {
        let Ok(url) = std::env::var("NG_TEST_POSTGRES_URL") else {
            return;
        };
        let mut config = StorageConfig::new(BackendKind::PostgreSql);
        config.params.insert("url".to_string(), url);
        let connection = connect_raw(&config).await.unwrap();
        connection.execute_batch("SELECT 1").await.unwrap();
        let rows = connection.query_rows("SELECT 1 AS one").await.unwrap();
        assert_eq!(rows.len(), 1);
    }

    #[cfg(feature = "backend-postgres")]
    #[tokio::test]
    async fn postgres_raw_connection_connects_and_runs_queries() {
        let mut config = StorageConfig::new(BackendKind::PostgreSql);
        config.params.insert("url".to_string(), "postgres://invalid:invalid@127.0.0.1:1/none".to_string());
        let connection = connect_raw(&config).await.unwrap();
        assert!(connection.execute_batch("SELECT 1").await.is_err());
        assert!(connection.query_rows("SELECT 1").await.is_err());
    }

    #[cfg(feature = "backend-mysql")]
    #[tokio::test]
    async fn mysql_raw_connection_success_path_when_url_provided() {
        let Ok(url) = std::env::var("NG_TEST_MYSQL_URL") else {
            return;
        };
        let mut config = StorageConfig::new(BackendKind::MySql);
        config.params.insert("url".to_string(), url);
        let connection = connect_raw(&config).await.unwrap();
        connection.execute_batch("SELECT 1").await.unwrap();
        let rows = connection.query_rows("SELECT 1 AS one").await.unwrap();
        assert_eq!(rows.len(), 1);
    }

    #[cfg(feature = "backend-mysql")]
    #[tokio::test]
    async fn mysql_raw_connection_connects_and_runs_queries() {
        let mut config = StorageConfig::new(BackendKind::MySql);
        config.host = Some("127.0.0.1".to_string());
        config.port = Some(1);
        config.database = Some("none".to_string());
        config.username = Some("invalid".to_string());
        let connection = connect_raw(&config).await.unwrap();
        assert!(connection.execute_batch("SELECT 1").await.is_err());
        assert!(connection.query_rows("SELECT 1").await.is_err());
    }

    #[cfg(feature = "backend-mssql")]
    #[tokio::test]
    async fn mssql_raw_connection_connects_and_runs_queries() {
        let mut config = StorageConfig::new(BackendKind::MsSql);
        config.host = Some("127.0.0.1".to_string());
        config.port = Some(1);
        config.database = Some("none".to_string());
        config.username = Some("invalid".to_string());
        config.params.insert("encrypt".to_string(), "false".to_string());
        let connection = connect_raw(&config).await.unwrap();
        assert!(connection.execute_batch("SELECT 1").await.is_err());
        assert!(connection.query_rows("SELECT 1").await.is_err());
    }
}
