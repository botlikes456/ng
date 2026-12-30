use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use ng_backend::raw::{RawSqlConnection, connect_raw};
use ng_storage::{StorageConfig, StorageError};

use crate::preflight::{preflight, row_text};
use crate::{Dialect, EmbeddedScript, MigrationError, scripts_for, split_script};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationReport {
    pub applied: Vec<String>,
    pub skipped: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationStatus {
    pub applied: Vec<String>,
    pub pending: Vec<String>,
    pub mismatched: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdoptReport {
    pub recorded: usize,
    pub already_recorded: usize,
}

pub struct MigrationRunner {
    dialect: Dialect,
    connection: Arc<dyn RawSqlConnection>,
}

fn ledger_ddl(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::PostgreSql => {
            "CREATE TABLE IF NOT EXISTS ng_schema_migrations (
                dialect VARCHAR(20) NOT NULL,
                phase VARCHAR(20) NOT NULL,
                script_id VARCHAR(255) NOT NULL,
                version VARCHAR(50) NOT NULL,
                checksum VARCHAR(64) NOT NULL,
                applied_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                execution_ms BIGINT NOT NULL,
                PRIMARY KEY (dialect, phase, script_id)
            )"
        }
        Dialect::MySql => {
            "CREATE TABLE IF NOT EXISTS ng_schema_migrations (
                dialect VARCHAR(20) NOT NULL,
                phase VARCHAR(20) NOT NULL,
                script_id VARCHAR(255) NOT NULL,
                version VARCHAR(50) NOT NULL,
                checksum VARCHAR(64) NOT NULL,
                applied_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                execution_ms BIGINT NOT NULL,
                PRIMARY KEY (dialect, phase, script_id)
            ) ENGINE=InnoDB"
        }
        Dialect::MsSql => {
            "IF OBJECT_ID(N'ng_schema_migrations', N'U') IS NULL
             CREATE TABLE ng_schema_migrations (
                dialect NVARCHAR(20) NOT NULL,
                phase NVARCHAR(20) NOT NULL,
                script_id NVARCHAR(255) NOT NULL,
                version NVARCHAR(50) NOT NULL,
                checksum NVARCHAR(64) NOT NULL,
                applied_at DATETIME NOT NULL DEFAULT GETDATE(),
                execution_ms BIGINT NOT NULL,
                CONSTRAINT pk_ng_schema_migrations PRIMARY KEY (dialect, phase, script_id)
            )"
        }
    }
}

fn escape_sql(value: &str) -> String {
    value.replace('\'', "''")
}

fn ledger_select(dialect: Dialect) -> String {
    format!(
        "SELECT script_id, checksum FROM ng_schema_migrations WHERE dialect = '{}'",
        dialect.key()
    )
}

fn ledger_insert(
    dialect: Dialect,
    script: &EmbeddedScript,
    execution_ms: u128,
) -> String {
    format!(
        "INSERT INTO ng_schema_migrations (dialect, phase, script_id, version, checksum, execution_ms) VALUES ('{}', '{}', '{}', '{}', '{}', {})",
        dialect.key(),
        escape_sql(script.phase),
        escape_sql(script.script_id),
        escape_sql(script.version),
        escape_sql(script.checksum),
        execution_ms
    )
}

impl MigrationRunner {
    pub async fn connect(config: &StorageConfig) -> Result<Self, MigrationError> {
        let dialect = Dialect::from_backend(&config.backend)?;
        let connection = connect_raw(config).await?;
        Ok(Self {
            dialect,
            connection,
        })
    }

    pub fn from_connection(dialect: Dialect, connection: Arc<dyn RawSqlConnection>) -> Self {
        Self {
            dialect,
            connection,
        }
    }

    pub fn dialect(&self) -> Dialect {
        self.dialect
    }

    pub async fn ensure_ledger(&self) -> Result<(), MigrationError> {
        self.connection
            .execute_batch(ledger_ddl(self.dialect))
            .await
            .map_err(MigrationError::Storage)
    }

    async fn load_applied(&self) -> Result<HashMap<String, String>, MigrationError> {
        let rows = self
            .connection
            .query_rows(&ledger_select(self.dialect))
            .await
            .map_err(MigrationError::Storage)?;
        let mut applied = HashMap::new();
        for row in &rows {
            let Some(script_id) = row_text(row, "script_id") else {
                continue;
            };
            let checksum = row_text(row, "checksum").unwrap_or_default();
            applied.insert(script_id, checksum);
        }
        Ok(applied)
    }

    async fn acquire_lock(&self) -> Result<(), MigrationError> {
        match self.dialect {
            Dialect::PostgreSql => {
                self.connection
                    .execute_batch("SELECT pg_advisory_lock(731029)")
                    .await
                    .map_err(MigrationError::Storage)?;
            }
            Dialect::MySql => {
                self.connection
                    .query_rows("SELECT GET_LOCK('ng_migration', 60)")
                    .await
                    .map_err(MigrationError::Storage)?;
            }
            Dialect::MsSql => {
                self.connection
                    .execute_batch(
                        "EXEC sp_getapplock @Resource='ng_migration', @LockMode='Exclusive', @LockOwner='Session', @LockTimeout=60000",
                    )
                    .await
                    .map_err(MigrationError::Storage)?;
            }
        }
        Ok(())
    }

    async fn release_lock(&self) -> Result<(), MigrationError> {
        match self.dialect {
            Dialect::PostgreSql => {
                self.connection
                    .execute_batch("SELECT pg_advisory_unlock(731029)")
                    .await
                    .map_err(MigrationError::Storage)?;
            }
            Dialect::MySql => {
                self.connection
                    .query_rows("SELECT RELEASE_LOCK('ng_migration')")
                    .await
                    .map_err(MigrationError::Storage)?;
            }
            Dialect::MsSql => {
                self.connection
                    .execute_batch(
                        "EXEC sp_releaseapplock @Resource='ng_migration', @LockOwner='Session'",
                    )
                    .await
                    .map_err(MigrationError::Storage)?;
            }
        }
        Ok(())
    }

    async fn execute_script(&self, script: &EmbeddedScript) -> Result<(), MigrationError> {
        let batches = split_script(self.dialect, script.content)?;
        let transactional = matches!(self.dialect, Dialect::PostgreSql | Dialect::MsSql);
        let (begin, commit, rollback) = match self.dialect {
            Dialect::PostgreSql => ("BEGIN", "COMMIT", "ROLLBACK"),
            Dialect::MsSql => ("BEGIN TRANSACTION", "COMMIT TRANSACTION", "ROLLBACK TRANSACTION"),
            Dialect::MySql => ("", "", ""),
        };
        if transactional {
            self.connection
                .execute_batch(begin)
                .await
                .map_err(MigrationError::Storage)?;
        }
        for (index, batch) in batches.iter().enumerate() {
            if let Err(error) = self.connection.execute_batch(batch).await {
                let message = match error {
                    StorageError::Backend { message, .. } => message,
                    other => other.to_string(),
                };
                if transactional {
                    let _ = self.connection.execute_batch(rollback).await;
                }
                return Err(MigrationError::ScriptFailed {
                    script_id: script.script_id.to_string(),
                    statement: index + 1,
                    message,
                });
            }
        }
        if transactional {
            self.connection
                .execute_batch(commit)
                .await
                .map_err(MigrationError::Storage)?;
        }
        Ok(())
    }

    async fn record_script(&self, script: &EmbeddedScript) -> Result<(), MigrationError> {
        let started = Instant::now();
        let sql = ledger_insert(self.dialect, script, started.elapsed().as_millis());
        self.connection
            .execute_batch(&sql)
            .await
            .map_err(MigrationError::Storage)
    }

    pub async fn migrate(&self) -> Result<MigrationReport, MigrationError> {
        self.ensure_ledger().await?;
        self.acquire_lock().await?;
        let result = self.migrate_locked().await;
        let _ = self.release_lock().await;
        result
    }

    async fn migrate_locked(&self) -> Result<MigrationReport, MigrationError> {
        let applied = self.load_applied().await?;
        let mut applied_scripts = Vec::new();
        let mut skipped = 0usize;
        for script in scripts_for(self.dialect) {
            if let Some(checksum) = applied.get(script.script_id) {
                if checksum != script.checksum {
                    return Err(MigrationError::ChecksumMismatch {
                        script_id: script.script_id.to_string(),
                        applied: checksum.clone(),
                        expected: script.checksum.to_string(),
                    });
                }
                skipped += 1;
                continue;
            }
            self.execute_script(script).await?;
            self.record_script(script).await?;
            applied_scripts.push(script.script_id.to_string());
        }
        Ok(MigrationReport {
            applied: applied_scripts,
            skipped,
        })
    }

    pub async fn status(&self) -> Result<MigrationStatus, MigrationError> {
        self.ensure_ledger().await?;
        let applied = self.load_applied().await?;
        let mut applied_scripts = Vec::new();
        let mut pending = Vec::new();
        let mut mismatched = Vec::new();
        for script in scripts_for(self.dialect) {
            match applied.get(script.script_id) {
                Some(checksum) if checksum == script.checksum => {
                    applied_scripts.push(script.script_id.to_string());
                }
                Some(_) => {
                    mismatched.push(script.script_id.to_string());
                }
                None => pending.push(script.script_id.to_string()),
            }
        }
        Ok(MigrationStatus {
            applied: applied_scripts,
            pending,
            mismatched,
        })
    }

    pub async fn verify(&self) -> Result<(), MigrationError> {
        self.ensure_ledger().await?;
        let applied = self.load_applied().await?;
        for script in scripts_for(self.dialect) {
            if let Some(checksum) = applied.get(script.script_id)
                && checksum != script.checksum
            {
                return Err(MigrationError::ChecksumMismatch {
                    script_id: script.script_id.to_string(),
                    applied: checksum.clone(),
                    expected: script.checksum.to_string(),
                });
            }
        }
        Ok(())
    }

    pub async fn dry_run(&self) -> Result<Vec<String>, MigrationError> {
        self.ensure_ledger().await?;
        let applied = self.load_applied().await?;
        Ok(scripts_for(self.dialect)
            .into_iter()
            .filter(|script| !applied.contains_key(script.script_id))
            .map(|script| script.script_id.to_string())
            .collect())
    }

    pub async fn adopt(&self) -> Result<AdoptReport, MigrationError> {
        preflight(self.dialect, self.connection.as_ref()).await?;
        self.ensure_ledger().await?;
        self.acquire_lock().await?;
        let result = self.adopt_locked().await;
        let _ = self.release_lock().await;
        result
    }

    async fn adopt_locked(&self) -> Result<AdoptReport, MigrationError> {
        let applied = self.load_applied().await?;
        let mut recorded = 0usize;
        let mut already_recorded = 0usize;
        for script in scripts_for(self.dialect) {
            if let Some(checksum) = applied.get(script.script_id) {
                if checksum != script.checksum {
                    return Err(MigrationError::ChecksumMismatch {
                        script_id: script.script_id.to_string(),
                        applied: checksum.clone(),
                        expected: script.checksum.to_string(),
                    });
                }
                already_recorded += 1;
                continue;
            }
            self.record_script(script).await?;
            recorded += 1;
        }
        Ok(AdoptReport {
            recorded,
            already_recorded,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ng_storage::BackendKind;
    use parking_lot::Mutex;

    use crate::preflight::REQUIRED_COLUMNS;
    use crate::{EXPECTED_FUNCTIONS, EXPECTED_TABLES, SCRIPTS};

    #[derive(Default)]
    struct FakeState {
        applied: HashMap<String, String>,
        executed: Vec<String>,
        fail_contains: Option<String>,
        tables: Option<Vec<String>>,
        functions: Option<Vec<String>>,
        columns: Option<Vec<(String, String)>>,
        lock_acquired: bool,
    }

    struct FakeConnection {
        dialect: Dialect,
        state: Mutex<FakeState>,
    }

    impl FakeConnection {
        fn new(dialect: Dialect) -> Arc<Self> {
            let tables = EXPECTED_TABLES
                .iter()
                .filter(|(key, _)| *key == dialect.key())
                .map(|(_, table)| (*table).to_string())
                .collect();
            let functions = EXPECTED_FUNCTIONS
                .iter()
                .filter(|(key, _)| *key == dialect.key())
                .map(|(_, function)| (*function).to_string())
                .collect();
            let mut columns = Vec::new();
            for (table, names) in REQUIRED_COLUMNS {
                for name in *names {
                    columns.push(((*table).to_string(), (*name).to_string()));
                }
            }
            Arc::new(Self {
                dialect,
                state: Mutex::new(FakeState {
                    applied: HashMap::new(),
                    executed: Vec::new(),
                    fail_contains: None,
                    tables: Some(tables),
                    functions: Some(functions),
                    columns: Some(columns),
                    lock_acquired: false,
                }),
            })
        }
    }

    fn parse_ledger_insert(sql: &str) -> Option<(String, String)> {
        let lower = sql.to_ascii_lowercase();
        let marker = "insert into ng_schema_migrations";
        if !lower.contains(marker) {
            return None;
        }
        let values = lower.split_once("values (").map(|(_, rest)| rest)?;
        let values = values.trim_end();
        let mut parts = Vec::new();
        let mut current = String::new();
        let mut in_quotes = false;
        let mut chars = values.chars().peekable();
        while let Some(ch) = chars.next() {
            if ch == '\'' {
                if in_quotes && chars.peek() == Some(&'\'') {
                    current.push('\'');
                    chars.next();
                } else {
                    in_quotes = !in_quotes;
                }
            } else if ch == ',' && !in_quotes {
                parts.push(current.trim().to_string());
                current.clear();
            } else if ch == ')' && !in_quotes {
                parts.push(current.trim().to_string());
                break;
            } else {
                current.push(ch);
            }
        }
        if parts.len() < 5 {
            return None;
        }
        Some((parts[2].clone(), parts[4].clone()))
    }

    #[async_trait::async_trait]
    impl RawSqlConnection for FakeConnection {
        async fn execute_batch(&self, script: &str) -> Result<(), StorageError> {
            let mut state = self.state.lock();
            state.executed.push(script.to_string());
            if let Some((script_id, checksum)) = parse_ledger_insert(script) {
                state.applied.insert(script_id, checksum);
                return Ok(());
            }
            if let Some(failure) = &state.fail_contains
                && script.contains(failure.as_str())
            {
                return Err(StorageError::backend(
                    BackendKind::MySql,
                    "simulated failure in script".to_string(),
                    false,
                ));
            }
            if script.to_ascii_uppercase().contains("SP_GETAPPLOCK") {
                state.lock_acquired = true;
            }
            Ok(())
        }

        async fn query_rows(&self, sql: &str) -> Result<Vec<ng_model::Row>, StorageError> {
            use ng_model::Value;
            let state = self.state.lock();
            let mut rows = Vec::new();
            let lower = sql.to_ascii_lowercase();
            if lower.contains("ng_schema_migrations") {
                for (script_id, checksum) in &state.applied {
                    let mut row = ng_model::Row::new();
                    row.insert("script_id".to_string(), Value::String(script_id.clone()));
                    row.insert("checksum".to_string(), Value::String(checksum.clone()));
                    rows.push(row);
                }
            } else if lower.contains("information_schema.tables") || lower.contains("sys.tables") {
                if let Some(tables) = &state.tables {
                    for table in tables {
                        let mut row = ng_model::Row::new();
                        row.insert("name".to_string(), Value::String(table.clone()));
                        rows.push(row);
                    }
                }
            } else if lower.contains("information_schema.routines")
                || lower.contains("sys.objects")
            {
                if let Some(functions) = &state.functions {
                    for function in functions {
                        let mut row = ng_model::Row::new();
                        row.insert("name".to_string(), Value::String(function.clone()));
                        rows.push(row);
                    }
                }
            } else if lower.contains("information_schema.columns") || lower.contains("sys.columns")
            {
                if let Some(columns) = &state.columns {
                    for (table, column) in columns {
                        let mut row = ng_model::Row::new();
                        row.insert(
                            "table_name".to_string(),
                            Value::String(table.clone()),
                        );
                        row.insert(
                            "column_name".to_string(),
                            Value::String(column.clone()),
                        );
                        rows.push(row);
                    }
                }
            } else if lower.contains("pg_advisory_unlock")
                || lower.contains("release_lock")
            {
                let mut row = ng_model::Row::new();
                row.insert("released".to_string(), Value::Int(1));
                rows.push(row);
            } else if lower.contains("pg_advisory_lock") || lower.contains("get_lock") {
                let mut row = ng_model::Row::new();
                row.insert("locked".to_string(), Value::Int(1));
                rows.push(row);
            }
            let _ = &self.dialect;
            Ok(rows)
        }
    }

    #[test]
    fn manifest_is_ordered_and_complete() {
        assert!(!SCRIPTS.is_empty());
        for dialect in [Dialect::PostgreSql, Dialect::MySql, Dialect::MsSql] {
            let scripts = scripts_for(dialect);
            assert!(scripts.len() > 100, "{dialect:?}");
            let first_data = scripts
                .iter()
                .position(|script| script.phase == "data")
                .unwrap();
            assert!(scripts[..first_data].iter().all(|script| script.phase == "meta"));
            assert!(scripts[first_data..].iter().all(|script| script.phase == "data"));
            let mut ids: Vec<&str> = scripts.iter().map(|script| script.script_id).collect();
            ids.sort();
            ids.dedup();
            assert_eq!(ids.len(), scripts.len());
            assert!(scripts.iter().all(|script| script.checksum.len() == 64));
            let tables: Vec<&str> = EXPECTED_TABLES
                .iter()
                .filter(|(key, _)| *key == dialect.key())
                .map(|(_, table)| *table)
                .collect();
            assert!(tables.contains(&"snapshot_schedulers"));
            assert!(tables.contains(&"snapshot_job_locks"));
            assert!(tables.contains(&"topics"));
            let functions: Vec<&str> = EXPECTED_FUNCTIONS
                .iter()
                .filter(|(key, _)| *key == dialect.key())
                .map(|(_, function)| *function)
                .collect();
            assert!(functions.contains(&"movedate"));
            assert!(functions.contains(&"drop_indexes_on_topic_changed"));
        }
        assert!(Dialect::from_backend(&BackendKind::PostgreSql).is_ok());
        assert!(Dialect::from_backend(&BackendKind::Memory).is_err());
    }

    #[tokio::test]
    async fn migrate_status_verify_and_dry_run_flow() {
        let connection = FakeConnection::new(Dialect::MySql);
        let runner = MigrationRunner::from_connection(Dialect::MySql, connection.clone());
        assert_eq!(runner.dialect(), Dialect::MySql);
        let pending = runner.dry_run().await.unwrap();
        assert_eq!(pending.len(), scripts_for(Dialect::MySql).len());
        let status = runner.status().await.unwrap();
        assert_eq!(status.pending.len(), pending.len());
        assert!(status.applied.is_empty());
        assert!(status.mismatched.is_empty());

        let report = runner.migrate().await.unwrap();
        assert_eq!(report.applied.len(), pending.len());
        assert_eq!(report.skipped, 0);
        let second = runner.migrate().await.unwrap();
        assert!(second.applied.is_empty());
        assert_eq!(second.skipped, pending.len());
        assert!(runner.dry_run().await.unwrap().is_empty());
        runner.verify().await.unwrap();
        let status = runner.status().await.unwrap();
        assert_eq!(status.applied.len(), pending.len());
        assert!(status.pending.is_empty());
    }

    #[tokio::test]
    async fn checksum_mismatch_is_reported_for_all_commands() {
        let connection = FakeConnection::new(Dialect::MySql);
        let runner = MigrationRunner::from_connection(Dialect::MySql, connection.clone());
        runner.migrate().await.unwrap();
        {
            let mut state = connection.state.lock();
            let first = scripts_for(Dialect::MySql)[0].script_id.to_string();
            state.applied.insert(first, "tampered".to_string());
        }
        let error = runner.verify().await.unwrap_err();
        assert!(matches!(error, MigrationError::ChecksumMismatch { .. }));
        let error = runner.migrate().await.unwrap_err();
        assert!(matches!(error, MigrationError::ChecksumMismatch { .. }));
        let error = runner.adopt().await.unwrap_err();
        assert!(matches!(error, MigrationError::ChecksumMismatch { .. }));
        let status = runner.status().await.unwrap();
        assert_eq!(status.mismatched.len(), 1);
    }

    #[tokio::test]
    async fn migrate_reports_failed_statement_and_rolls_back() {
        let connection = FakeConnection::new(Dialect::PostgreSql);
        let first_line = scripts_for(Dialect::PostgreSql)[0]
            .content
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .unwrap()
            .to_string();
        connection.state.lock().fail_contains = Some(first_line);
        let runner = MigrationRunner::from_connection(Dialect::PostgreSql, connection.clone());
        let error = runner.migrate().await.unwrap_err();
        assert!(matches!(error, MigrationError::ScriptFailed { .. }));
        let executed = connection.state.lock().executed.clone();
        assert!(executed.iter().any(|sql| sql == "BEGIN"));
        assert!(executed.iter().any(|sql| sql == "ROLLBACK"));
        assert!(!executed.iter().any(|sql| sql == "COMMIT"));
        assert!(connection.state.lock().applied.is_empty());

        let connection = FakeConnection::new(Dialect::MsSql);
        let first_line = scripts_for(Dialect::MsSql)[0]
            .content
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .unwrap()
            .to_string();
        connection.state.lock().fail_contains = Some(first_line);
        let runner = MigrationRunner::from_connection(Dialect::MsSql, connection.clone());
        assert!(runner.migrate().await.is_err());
        let executed = connection.state.lock().executed.clone();
        assert!(executed.iter().any(|sql| sql == "BEGIN TRANSACTION"));
        assert!(executed.iter().any(|sql| sql == "ROLLBACK TRANSACTION"));
        assert!(connection.state.lock().lock_acquired);
    }

    #[tokio::test]
    async fn adopt_preflight_detects_missing_tables_functions_and_columns() {
        let connection = FakeConnection::new(Dialect::PostgreSql);
        let runner = MigrationRunner::from_connection(Dialect::PostgreSql, connection.clone());
        let report = runner.adopt().await.unwrap();
        assert_eq!(report.recorded, scripts_for(Dialect::PostgreSql).len());
        assert_eq!(report.already_recorded, 0);
        let second = runner.adopt().await.unwrap();
        assert_eq!(second.recorded, 0);
        assert_eq!(second.already_recorded, report.recorded);

        connection
            .state
            .lock()
            .tables
            .as_mut()
            .unwrap()
            .retain(|table| table != "snapshot_schedulers");
        let error = runner.adopt().await.unwrap_err();
        match error {
            MigrationError::PreflightMissing(message) => {
                assert!(message.contains("table:snapshot_schedulers"), "{message}");
            }
            other => panic!("unexpected error: {other:?}"),
        }

        let connection = FakeConnection::new(Dialect::MySql);
        connection
            .state
            .lock()
            .functions
            .as_mut()
            .unwrap()
            .retain(|name| name != "movedate");
        let runner = MigrationRunner::from_connection(Dialect::MySql, connection);
        let error = runner.adopt().await.unwrap_err();
        match error {
            MigrationError::PreflightMissing(message) => {
                assert!(message.contains("function:movedate"), "{message}");
            }
            other => panic!("unexpected error: {other:?}"),
        }

        let connection = FakeConnection::new(Dialect::MsSql);
        connection
            .state
            .lock()
            .columns
            .as_mut()
            .unwrap()
            .retain(|(table, column)| !(table == "topics" && column == "name"));
        let runner = MigrationRunner::from_connection(Dialect::MsSql, connection);
        let error = runner.adopt().await.unwrap_err();
        match error {
            MigrationError::PreflightMissing(message) => {
                assert!(message.contains("column:topics.name"), "{message}");
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[tokio::test]
    async fn connect_rejects_unsupported_backend() {
        let config = StorageConfig::new(BackendKind::Memory);
        let error = MigrationRunner::connect(&config).await.err().unwrap();
        assert!(matches!(error, MigrationError::UnsupportedDialect(_)));
        let error = Dialect::parse("oracle").unwrap_err();
        assert!(matches!(error, MigrationError::UnsupportedDialect(_)));
        assert_eq!(Dialect::parse("pg").unwrap(), Dialect::PostgreSql);
        assert_eq!(Dialect::parse("sqlserver").unwrap(), Dialect::MsSql);
        assert!(ledger_ddl(Dialect::MySql).contains("InnoDB"));
        assert!(ledger_ddl(Dialect::MsSql).contains("OBJECT_ID"));
        assert!(ledger_ddl(Dialect::PostgreSql).contains("ng_schema_migrations"));
    }
}
