use std::sync::Arc;

use async_trait::async_trait;

use ng_model::{Page, Row, Value};
use ng_storage::{
    BackendKind, CountRequest, Criteria, DeleteRequest, FindRequest, PageRequest, SchemaChange,
    Storage, StorageCapabilities, StorageError, StorageOps, StorageSession, TableRef, TableSpec,
    UpdateRequest, compute_page, page_offset, require_non_empty_criteria,
};

use super::dialect::SqlDialect;
use super::statement::{SqlConnection, SqlExecutor, SqlSessionExecutor, SqlStatement};

pub(crate) struct SqlStorage {
    dialect: Arc<dyn SqlDialect>,
    executor: Arc<dyn SqlExecutor>,
}

impl SqlStorage {
    pub fn new(dialect: Arc<dyn SqlDialect>, executor: Arc<dyn SqlExecutor>) -> Self {
        Self { dialect, executor }
    }

    fn connection(&self) -> &dyn SqlConnection {
        self.executor.as_ref()
    }
}

pub(crate) struct SqlSession {
    dialect: Arc<dyn SqlDialect>,
    session: Box<dyn SqlSessionExecutor>,
}

impl SqlSession {
    fn connection(&self) -> &dyn SqlConnection {
        self.session.as_ref()
    }
}

async fn fetch_rows(
    connection: &dyn SqlConnection,
    statement: SqlStatement,
) -> Result<Vec<Row>, StorageError> {
    connection.fetch(statement).await
}

async fn run_find(
    dialect: &dyn SqlDialect,
    connection: &dyn SqlConnection,
    request: &FindRequest,
) -> Result<Vec<Row>, StorageError> {
    let statement = dialect.render_find(request)?;
    fetch_rows(connection, statement).await
}

async fn run_find_one(
    dialect: &dyn SqlDialect,
    connection: &dyn SqlConnection,
    request: &FindRequest,
) -> Result<Option<Row>, StorageError> {
    let mut request = request.clone();
    request.limit = Some(request.limit.unwrap_or(2).min(2));
    let rows = run_find(dialect, connection, &request).await?;
    match rows.len() {
        0 => Ok(None),
        1 => Ok(rows.into_iter().next()),
        found => Err(StorageError::TooManyRows {
            table: request.table.name,
            found,
        }),
    }
}

fn extract_count(row: Option<&Row>) -> Result<u64, StorageError> {
    let row = row.ok_or_else(|| {
        StorageError::backend(BackendKind::Memory, "count returned no row", false)
    })?;
    let value = row
        .get("__ng_count")
        .or_else(|| row.get("count"))
        .or_else(|| row.values().next())
        .ok_or_else(|| StorageError::backend(BackendKind::Memory, "count row is empty", false))?;
    match value {
        Value::Decimal(value) => {
            value
                .to_string()
                .parse::<u64>()
                .map_err(|error| StorageError::TypeConversion {
                    column: Some("__ng_count".to_string()),
                    message: error.to_string(),
                })
        }
        other => match other.as_i64() {
            Some(value) if value >= 0 => Ok(value as u64),
            _ => Err(StorageError::TypeConversion {
                column: Some("__ng_count".to_string()),
                message: format!("value[{other}] is not a count"),
            }),
        },
    }
}

async fn run_count(
    dialect: &dyn SqlDialect,
    connection: &dyn SqlConnection,
    request: &CountRequest,
) -> Result<u64, StorageError> {
    let statement = dialect.render_count(&request.table, &request.criteria, &request.hints)?;
    let rows = fetch_rows(connection, statement).await?;
    extract_count(rows.first())
}

async fn run_page(
    dialect: &dyn SqlDialect,
    connection: &dyn SqlConnection,
    request: &PageRequest,
) -> Result<Page<Row>, StorageError> {
    request.pageable.validate()?;
    let count_statement = dialect.render_page_count(request)?;
    let count_rows = fetch_rows(connection, count_statement).await?;
    let item_count = extract_count(count_rows.first())?;
    if item_count == 0 {
        return Ok(Page::empty(request.pageable.page_size));
    }
    let (page_number, page_count) = compute_page(
        item_count,
        request.pageable.page_size,
        request.pageable.page_number,
    );
    let mut query = request.query.clone();
    query.limit = Some(request.pageable.page_size as u32);
    query.offset = Some(page_offset(request.pageable.page_size, page_number) as u32);
    let data = run_find(dialect, connection, &query).await?;
    Ok(Page {
        data,
        page_number,
        page_size: request.pageable.page_size,
        item_count,
        page_count,
    })
}

async fn run_exists(
    dialect: &dyn SqlDialect,
    connection: &dyn SqlConnection,
    table: &TableRef,
    criteria: &Criteria,
) -> Result<bool, StorageError> {
    let statement = dialect.render_exists(table, criteria, &[])?;
    let rows = fetch_rows(connection, statement).await?;
    Ok(!rows.is_empty())
}

async fn run_insert(
    dialect: &dyn SqlDialect,
    connection: &dyn SqlConnection,
    table: &TableRef,
    row: &Row,
) -> Result<(), StorageError> {
    let statement = dialect.render_insert(table, std::slice::from_ref(row))?;
    connection.execute(statement).await?;
    Ok(())
}

async fn run_insert_many(
    dialect: &dyn SqlDialect,
    connection: &dyn SqlConnection,
    table: &TableRef,
    rows: &[Row],
) -> Result<u64, StorageError> {
    if rows.is_empty() {
        return Ok(0);
    }
    let columns = rows.first().map(|row| row.len()).unwrap_or(0);
    let chunk_size = dialect.insert_chunk_size(columns).max(1);
    if chunk_size >= rows.len() {
        let statement = dialect.render_insert(table, rows)?;
        return connection.execute(statement).await;
    }
    let mut affected = 0;
    for chunk in rows.chunks(chunk_size) {
        let statement = dialect.render_insert(table, chunk)?;
        affected += connection.execute(statement).await?;
    }
    Ok(affected)
}

async fn run_update(
    dialect: &dyn SqlDialect,
    connection: &dyn SqlConnection,
    request: &UpdateRequest,
) -> Result<u64, StorageError> {
    require_non_empty_criteria(&request.criteria, "update")?;
    let statement = dialect.render_update(request)?;
    connection.execute(statement).await
}

async fn run_delete(
    dialect: &dyn SqlDialect,
    connection: &dyn SqlConnection,
    request: &DeleteRequest,
) -> Result<u64, StorageError> {
    require_non_empty_criteria(&request.criteria, "delete")?;
    let statement = dialect.render_delete(request)?;
    connection.execute(statement).await
}

#[async_trait]
impl StorageOps for SqlStorage {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        run_find(self.dialect.as_ref(), self.connection(), request).await
    }

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError> {
        run_find_one(self.dialect.as_ref(), self.connection(), request).await
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        run_page(self.dialect.as_ref(), self.connection(), request).await
    }

    async fn count(&self, request: &CountRequest) -> Result<u64, StorageError> {
        run_count(self.dialect.as_ref(), self.connection(), request).await
    }

    async fn exists(&self, table: &TableRef, criteria: &Criteria) -> Result<bool, StorageError> {
        run_exists(self.dialect.as_ref(), self.connection(), table, criteria).await
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        run_insert(self.dialect.as_ref(), self.connection(), table, row).await
    }

    async fn insert_many(&self, table: &TableRef, rows: &[Row]) -> Result<u64, StorageError> {
        run_insert_many(self.dialect.as_ref(), self.connection(), table, rows).await
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        run_update(self.dialect.as_ref(), self.connection(), request).await
    }

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError> {
        run_delete(self.dialect.as_ref(), self.connection(), request).await
    }
}

#[async_trait]
impl Storage for SqlStorage {
    fn capabilities(&self) -> StorageCapabilities {
        self.dialect.capabilities()
    }

    async fn begin(&self) -> Result<Box<dyn StorageSession>, StorageError> {
        self.capabilities()
            .require(ng_storage::Capability::Transactions)?;
        let session = self.executor.begin().await?;
        Ok(Box::new(SqlSession {
            dialect: self.dialect.clone(),
            session,
        }))
    }

    async fn apply_schema(&self, change: &SchemaChange) -> Result<(), StorageError> {
        let capability = ng_storage::capabilities::capability_for_schema_change(change);
        self.capabilities().require(capability)?;
        let statements = self.dialect.render_schema(change)?;
        self.executor.execute_many(statements).await
    }

    async fn describe_table(&self, table: &TableRef) -> Result<Option<TableSpec>, StorageError> {
        self.capabilities()
            .require(ng_storage::Capability::SchemaReflect)?;
        let statement = self.dialect.render_describe_table(table)?;
        let rows = fetch_rows(self.connection(), statement).await?;
        self.dialect.parse_describe_table(table, rows)
    }

    async fn truncate(&self, table: &TableRef) -> Result<(), StorageError> {
        self.capabilities()
            .require(ng_storage::Capability::SchemaTruncate)?;
        let statement = self.dialect.render_truncate(table)?;
        self.executor.execute(statement).await?;
        Ok(())
    }

    async fn health_check(&self) -> Result<(), StorageError> {
        fetch_rows(self.connection(), SqlStatement::script("SELECT 1")).await?;
        Ok(())
    }
}

#[async_trait]
impl StorageOps for SqlSession {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        run_find(self.dialect.as_ref(), self.connection(), request).await
    }

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError> {
        run_find_one(self.dialect.as_ref(), self.connection(), request).await
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        run_page(self.dialect.as_ref(), self.connection(), request).await
    }

    async fn count(&self, request: &CountRequest) -> Result<u64, StorageError> {
        run_count(self.dialect.as_ref(), self.connection(), request).await
    }

    async fn exists(&self, table: &TableRef, criteria: &Criteria) -> Result<bool, StorageError> {
        run_exists(self.dialect.as_ref(), self.connection(), table, criteria).await
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        run_insert(self.dialect.as_ref(), self.connection(), table, row).await
    }

    async fn insert_many(&self, table: &TableRef, rows: &[Row]) -> Result<u64, StorageError> {
        run_insert_many(self.dialect.as_ref(), self.connection(), table, rows).await
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        run_update(self.dialect.as_ref(), self.connection(), request).await
    }

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError> {
        run_delete(self.dialect.as_ref(), self.connection(), request).await
    }
}

#[async_trait]
impl StorageSession for SqlSession {
    async fn commit(&mut self) -> Result<(), StorageError> {
        self.session.commit().await
    }

    async fn rollback(&mut self) -> Result<(), StorageError> {
        self.session.rollback().await
    }
}
