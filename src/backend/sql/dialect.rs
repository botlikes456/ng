use crate::model::Row;
use crate::storage::{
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
        criteria: &crate::storage::Criteria,
        hints: &[QueryHint],
    ) -> Result<SqlStatement, StorageError> {
        render::render_count(self, table, criteria, hints)
    }

    fn render_exists(
        &self,
        table: &TableRef,
        criteria: &crate::storage::Criteria,
        hints: &[QueryHint],
    ) -> Result<SqlStatement, StorageError> {
        render::render_exists(self, table, criteria, hints)
    }

    fn render_insert(&self, table: &TableRef, rows: &[Row]) -> Result<SqlStatement, StorageError> {
        render::render_insert(self, table, rows)
    }

    fn render_update(
        &self,
        request: &crate::storage::UpdateRequest,
    ) -> Result<SqlStatement, StorageError> {
        render::render_update(self, request)
    }

    fn render_delete(
        &self,
        request: &crate::storage::DeleteRequest,
    ) -> Result<SqlStatement, StorageError> {
        render::render_delete(self, request)
    }

    fn render_page_count(&self, request: &PageRequest) -> Result<SqlStatement, StorageError> {
        render::render_page_count(self, request)
    }
}
