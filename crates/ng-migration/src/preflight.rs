use std::collections::{BTreeSet, HashMap};

use ng_backend::raw::RawSqlConnection;
use ng_model::{Row, Value};
use ng_storage::StorageError;

use crate::{Dialect, EXPECTED_FUNCTIONS, EXPECTED_TABLES, MigrationError};

pub(crate) const REQUIRED_COLUMNS: &[(&str, &[&str])] = &[
    (
        "topics",
        &[
            "topic_id",
            "name",
            "description",
            "type",
            "kind",
            "data_source_id",
            "factors",
            "tenant_id",
            "created_at",
            "created_by",
            "last_modified_at",
            "last_modified_by",
            "version",
        ],
    ),
    (
        "pipelines",
        &[
            "pipeline_id",
            "topic_id",
            "name",
            "type",
            "prerequisite_enabled",
            "prerequisite_on",
            "stages",
            "enabled",
            "validated",
            "tenant_id",
            "created_at",
            "created_by",
            "last_modified_at",
            "last_modified_by",
            "version",
        ],
    ),
    (
        "data_sources",
        &[
            "data_source_id",
            "data_source_code",
            "data_source_type",
            "host",
            "port",
            "username",
            "password",
            "name",
            "url",
            "params",
            "tenant_id",
            "created_at",
            "created_by",
            "last_modified_at",
            "last_modified_by",
            "version",
        ],
    ),
    (
        "key_stores",
        &["tenant_id", "key_type", "params", "created_at", "created_by"],
    ),
    (
        "snapshot_schedulers",
        &[
            "scheduler_id",
            "topic_id",
            "target_topic_name",
            "target_topic_id",
            "pipeline_id",
            "frequency",
            "filter",
            "weekday",
            "day",
            "hour",
            "minute",
            "enabled",
            "tenant_id",
            "created_at",
            "created_by",
            "last_modified_at",
            "last_modified_by",
            "version",
        ],
    ),
    (
        "snapshot_job_locks",
        &[
            "lock_id",
            "tenant_id",
            "scheduler_id",
            "frequency",
            "process_date",
            "row_count",
            "status",
            "user_id",
            "created_at",
        ],
    ),
];

pub(crate) fn row_text(row: &Row, key: &str) -> Option<String> {
    row.get(key)
        .or_else(|| {
            row.iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(key))
                .map(|(_, value)| value)
        })
        .and_then(|value| match value {
            Value::String(text) => Some(text.clone()),
            Value::Null => None,
            other => Some(other.to_string()),
        })
}

fn required_columns_sql(dialect: Dialect) -> String {
    let tables = REQUIRED_COLUMNS
        .iter()
        .map(|(table, _)| format!("'{table}'"))
        .collect::<Vec<_>>()
        .join(", ");
    match dialect {
        Dialect::PostgreSql => format!(
            "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name IN ({tables})"
        ),
        Dialect::MySql => format!(
            "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name IN ({tables})"
        ),
        Dialect::MsSql => format!(
            "SELECT t.name AS table_name, c.name AS column_name FROM sys.tables t JOIN sys.columns c ON t.object_id = c.object_id WHERE t.name IN ({tables})"
        ),
    }
}

fn table_queries(dialect: Dialect) -> (&'static str, &'static str) {
    match dialect {
        Dialect::PostgreSql => (
            "SELECT table_name AS name FROM information_schema.tables WHERE table_schema = current_schema()",
            "SELECT routine_name AS name FROM information_schema.routines WHERE routine_schema = current_schema()",
        ),
        Dialect::MySql => (
            "SELECT table_name AS name FROM information_schema.tables WHERE table_schema = DATABASE()",
            "SELECT routine_name AS name FROM information_schema.routines WHERE routine_schema = DATABASE()",
        ),
        Dialect::MsSql => (
            "SELECT name FROM sys.tables",
            "SELECT name FROM sys.objects WHERE type IN ('FN','IF','TF','P','PC')",
        ),
    }
}

pub(crate) async fn preflight(
    dialect: Dialect,
    connection: &dyn RawSqlConnection,
) -> Result<(), MigrationError> {
    let (tables_sql, functions_sql) = table_queries(dialect);
    let table_rows = connection
        .query_rows(tables_sql)
        .await
        .map_err(map_storage)?;
    let mut tables: BTreeSet<String> = BTreeSet::new();
    for row in &table_rows {
        if let Some(name) = row_text(row, "name") {
            tables.insert(name.to_lowercase());
        }
    }
    let function_rows = connection
        .query_rows(functions_sql)
        .await
        .map_err(map_storage)?;
    let mut functions: BTreeSet<String> = BTreeSet::new();
    for row in &function_rows {
        if let Some(name) = row_text(row, "name") {
            functions.insert(name.to_lowercase());
        }
    }
    let column_rows = connection
        .query_rows(&required_columns_sql(dialect))
        .await
        .map_err(map_storage)?;
    let mut columns: HashMap<String, BTreeSet<String>> = HashMap::new();
    for row in &column_rows {
        let table = row_text(row, "table_name").map(|value| value.to_lowercase());
        let column = row_text(row, "column_name").map(|value| value.to_lowercase());
        if let (Some(table), Some(column)) = (table, column) {
            columns.entry(table).or_default().insert(column);
        }
    }
    let mut missing = Vec::new();
    for (expected_dialect, table) in EXPECTED_TABLES {
        if *expected_dialect == dialect.key() && !tables.contains(*table) {
            missing.push(format!("table:{table}"));
        }
    }
    for (expected_dialect, function) in EXPECTED_FUNCTIONS {
        if *expected_dialect == dialect.key() && !functions.contains(*function) {
            missing.push(format!("function:{function}"));
        }
    }
    for (table, expected_columns) in REQUIRED_COLUMNS {
        if !tables.contains(*table) {
            continue;
        }
        let present = columns.get(*table);
        for column in *expected_columns {
            if !present.is_some_and(|present| present.contains(*column)) {
                missing.push(format!("column:{table}.{column}"));
            }
        }
    }
    if missing.is_empty() {
        Ok(())
    } else {
        missing.sort();
        missing.dedup();
        Err(MigrationError::PreflightMissing(missing.join(", ")))
    }
}

fn map_storage(error: StorageError) -> MigrationError {
    MigrationError::Storage(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn required_columns_cover_all_six_tables() {
        assert_eq!(REQUIRED_COLUMNS.len(), 6);
        let tables: Vec<&str> = REQUIRED_COLUMNS.iter().map(|(table, _)| *table).collect();
        assert!(tables.contains(&"topics"));
        assert!(tables.contains(&"snapshot_schedulers"));
        assert!(tables.contains(&"snapshot_job_locks"));
        assert!(required_columns_sql(Dialect::PostgreSql).contains("information_schema.columns"));
        assert!(required_columns_sql(Dialect::MySql).contains("DATABASE()"));
        assert!(required_columns_sql(Dialect::MsSql).contains("sys.columns"));
        assert!(table_queries(Dialect::PostgreSql).0.contains("information_schema.tables"));
        assert!(table_queries(Dialect::MsSql).1.contains("sys.objects"));
    }

    #[test]
    fn row_text_is_case_insensitive_and_maps_values() {
        let mut row = Row::new();
        row.insert("Name".to_string(), Value::String("x".to_string()));
        row.insert("N".to_string(), Value::Int(3));
        row.insert("E".to_string(), Value::Null);
        assert_eq!(row_text(&row, "name").as_deref(), Some("x"));
        assert_eq!(row_text(&row, "n").as_deref(), Some("3"));
        assert_eq!(row_text(&row, "e"), None);
        assert_eq!(row_text(&row, "missing"), None);
    }
}
