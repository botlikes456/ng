use ng_model::Row;
use ng_storage::{
    ComputedOp, FindRequest, PageRequest, QueryHint, RowLock, SchemaChange, StorageCapabilities,
    StorageError, TableRef, TableSpec,
};

use super::render;
use super::statement::SqlStatement;

/// SQL syntax boundary. It renders neutral storage requests into SQL and bound parameters and
/// never executes SQL or owns connections.
pub(crate) trait SqlDialect: Send + Sync {
    fn capabilities(&self) -> StorageCapabilities;

    fn quote_identifier(&self, name: &str) -> String;

    fn placeholder(&self, index: usize) -> String;

    fn render_like(&self, left: &str, right: &str, negated: bool) -> String;

    fn render_computed(&self, op: ComputedOp, args: Vec<String>) -> Result<String, StorageError>;

    fn pagination_clause(&self, limit: Option<u32>, offset: Option<u32>) -> String;

    fn lock_clause(&self, lock: RowLock) -> Result<String, StorageError>;

    fn hint_prefix(&self, hints: &[QueryHint]) -> Result<String, StorageError>;

    fn translate_date_format(&self, format: &str) -> String;

    /// Renders a table reference for use in FROM/INTO/UPDATE/DELETE clauses, optionally
    /// applying dialect-specific lock syntax (for example SQL Server table hints).
    fn render_from_table(
        &self,
        table: &TableRef,
        _lock: Option<RowLock>,
    ) -> Result<String, StorageError> {
        match &table.namespace {
            Some(namespace) if !namespace.trim().is_empty() => Ok(format!(
                "{}.{}",
                self.quote_identifier(namespace),
                self.quote_identifier(&table.name)
            )),
            _ => Ok(self.quote_identifier(&table.name)),
        }
    }

    /// Optional ORDER BY expression injected when pagination is requested without an
    /// explicit sort (SQL Server requires ORDER BY for OFFSET/FETCH).
    fn order_by_fallback(&self) -> Option<&'static str> {
        None
    }

    /// Maximum number of rows rendered per INSERT statement for batch inserts.
    /// Dialects with row or parameter limits override this; `usize::MAX` means one
    /// multi-row statement for the whole batch.
    fn insert_chunk_size(&self, _columns: usize) -> usize {
        usize::MAX
    }

    fn render_schema(&self, change: &SchemaChange) -> Result<Vec<SqlStatement>, StorageError>;

    fn render_describe_table(&self, table: &TableRef) -> Result<SqlStatement, StorageError>;

    fn parse_describe_table(
        &self,
        table: &TableRef,
        rows: Vec<Row>,
    ) -> Result<Option<TableSpec>, StorageError>;

    fn render_truncate(&self, table: &TableRef) -> Result<SqlStatement, StorageError>;

    fn render_find(&self, request: &FindRequest) -> Result<SqlStatement, StorageError> {
        render::render_find(self, request)
    }

    fn render_count(
        &self,
        table: &TableRef,
        criteria: &ng_storage::Criteria,
        hints: &[QueryHint],
    ) -> Result<SqlStatement, StorageError> {
        render::render_count(self, table, criteria, hints)
    }

    fn render_exists(
        &self,
        table: &TableRef,
        criteria: &ng_storage::Criteria,
        hints: &[QueryHint],
    ) -> Result<SqlStatement, StorageError> {
        render::render_exists(self, table, criteria, hints)
    }

    fn render_insert(&self, table: &TableRef, rows: &[Row]) -> Result<SqlStatement, StorageError> {
        render::render_insert(self, table, rows)
    }

    fn render_update(
        &self,
        request: &ng_storage::UpdateRequest,
    ) -> Result<SqlStatement, StorageError> {
        render::render_update(self, request)
    }

    fn render_delete(
        &self,
        request: &ng_storage::DeleteRequest,
    ) -> Result<SqlStatement, StorageError> {
        render::render_delete(self, request)
    }

    fn render_page_count(&self, request: &PageRequest) -> Result<SqlStatement, StorageError> {
        render::render_page_count(self, request)
    }
}
