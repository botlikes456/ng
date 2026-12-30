use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use ng_model::{Row, Value};
use ng_storage::{
    Condition, Criteria, DeleteRequest, FindRequest, PageRequest, Pageable, SchemaChange, Storage,
    StorageError, StorageOps, TableRef, UpdateRequest,
};

use super::dialect::SqlDialect;
use super::postgres::PostgresDialect;
use super::statement::{SqlConnection, SqlExecutor, SqlSessionExecutor, SqlStatement};
use super::storage::SqlStorage;

#[derive(Default)]
struct FakeState {
    statements: Vec<SqlStatement>,
    fetch_results: VecDeque<Result<Vec<Row>, StorageError>>,
    execute_results: VecDeque<Result<u64, StorageError>>,
    begins: usize,
    commits: usize,
    rollbacks: usize,
}

struct FakeExecutor {
    state: Arc<Mutex<FakeState>>,
}

impl FakeExecutor {
    fn new() -> (Arc<Self>, Arc<Mutex<FakeState>>) {
        let state = Arc::new(Mutex::new(FakeState::default()));
        (
            Arc::new(Self {
                state: state.clone(),
            }),
            state,
        )
    }
}

#[async_trait]
impl SqlConnection for FakeExecutor {
    async fn fetch(&self, statement: SqlStatement) -> Result<Vec<Row>, StorageError> {
        let mut state = self.state.lock().unwrap();
        state.statements.push(statement);
        state
            .fetch_results
            .pop_front()
            .unwrap_or(Ok(Vec::new()))
    }

    async fn execute(&self, statement: SqlStatement) -> Result<u64, StorageError> {
        let mut state = self.state.lock().unwrap();
        state.statements.push(statement);
        state.execute_results.pop_front().unwrap_or(Ok(0))
    }

    async fn execute_many(&self, statements: Vec<SqlStatement>) -> Result<(), StorageError> {
        let mut state = self.state.lock().unwrap();
        state.statements.extend(statements);
        Ok(())
    }
}

#[async_trait]
impl SqlExecutor for FakeExecutor {
    async fn begin(&self) -> Result<Box<dyn SqlSessionExecutor>, StorageError> {
        self.state.lock().unwrap().begins += 1;
        Ok(Box::new(FakeSession {
            state: self.state.clone(),
        }))
    }
}

struct FakeSession {
    state: Arc<Mutex<FakeState>>,
}

#[async_trait]
impl SqlConnection for FakeSession {
    async fn fetch(&self, statement: SqlStatement) -> Result<Vec<Row>, StorageError> {
        let mut state = self.state.lock().unwrap();
        state.statements.push(statement);
        state
            .fetch_results
            .pop_front()
            .unwrap_or(Ok(Vec::new()))
    }

    async fn execute(&self, statement: SqlStatement) -> Result<u64, StorageError> {
        let mut state = self.state.lock().unwrap();
        state.statements.push(statement);
        state.execute_results.pop_front().unwrap_or(Ok(0))
    }

    async fn execute_many(&self, statements: Vec<SqlStatement>) -> Result<(), StorageError> {
        let mut state = self.state.lock().unwrap();
        state.statements.extend(statements);
        Ok(())
    }
}

#[async_trait]
impl SqlSessionExecutor for FakeSession {
    async fn commit(&mut self) -> Result<(), StorageError> {
        self.state.lock().unwrap().commits += 1;
        Ok(())
    }

    async fn rollback(&mut self) -> Result<(), StorageError> {
        self.state.lock().unwrap().rollbacks += 1;
        Ok(())
    }
}

fn storage() -> (SqlStorage, Arc<Mutex<FakeState>>) {
    let (executor, state) = FakeExecutor::new();
    let dialect: Arc<dyn SqlDialect> = Arc::new(PostgresDialect::new());
    (SqlStorage::new(dialect, executor), state)
}

fn count_row(count: i64) -> Row {
    let mut row = Row::new();
    row.insert("__ng_count".to_string(), Value::Int(count));
    row
}

fn assert_storage_variant(error: &StorageError, expected: &StorageError) {
    assert_eq!(
        std::mem::discriminant(error),
        std::mem::discriminant(expected)
    );
}

#[tokio::test]
async fn sql_storage_runs_find_find_one_and_page() {
    let (storage, state) = storage();
    let table = TableRef::new("topic_orders");
    {
        let mut guard = state.lock().unwrap();
        guard.fetch_results.push_back(Ok(vec![count_row(5)]));
        let mut first = Row::new();
        first.insert("id_".to_string(), Value::Int(1));
        let mut second = Row::new();
        second.insert("id_".to_string(), Value::Int(2));
        guard.fetch_results.push_back(Ok(vec![first, second]));
        guard.fetch_results.push_back(Ok(vec![count_row(0)]));
        guard
            .fetch_results
            .push_back(Ok(vec![Row::new(), Row::new()]));
    }
    let page = storage
        .page(&PageRequest::new(
            FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
                ng_storage::Expr::column_equals("status", "paid"),
            ))),
            Pageable::new(2, 2),
        ))
        .await
        .unwrap();
    assert_eq!(page.item_count, 5);
    assert_eq!(page.page_count, 3);
    assert_eq!(page.page_number, 2);
    assert_eq!(page.data.len(), 2);
    {
        let guard = state.lock().unwrap();
        assert_eq!(guard.statements.len(), 2);
        assert_eq!(
            guard.statements[0].sql,
            "SELECT COUNT(*) AS __ng_count FROM \"topic_orders\" WHERE (\"status\" = $1)"
        );
        assert_eq!(
            guard.statements[1].sql,
            "SELECT * FROM \"topic_orders\" WHERE (\"status\" = $1) LIMIT 2 OFFSET 2"
        );
    }
    let empty = storage
        .page(&PageRequest::new(
            FindRequest::new(table.clone()),
            Pageable::new(1, 10),
        ))
        .await
        .unwrap();
    assert_eq!(empty.item_count, 0);
    assert_eq!(empty.page_count, 0);
    let error = storage
        .find_one(&FindRequest::new(table))
        .await
        .unwrap_err();
    assert_storage_variant(&error, &StorageError::TooManyRows { table: String::new(), found: 0 });
}

#[tokio::test]
async fn sql_storage_runs_writes_schema_and_transactions() {
    let (storage, state) = storage();
    let table = TableRef::new("topic_orders");
    {
        let mut guard = state.lock().unwrap();
        guard.execute_results.push_back(Ok(1));
        guard.execute_results.push_back(Ok(1));
        guard.execute_results.push_back(Ok(1));
    }
    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(1));
    storage.insert(&table, &row).await.unwrap();
    let criteria = Criteria::single(Condition::Expr(ng_storage::Expr::column_equals(
        "id_", 1i64,
    )));
    let mut values = Row::new();
    values.insert("name".to_string(), Value::String("a".into()));
    assert_eq!(
        storage
            .update(&UpdateRequest::new(table.clone(), criteria.clone(), values))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        storage
            .delete(&DeleteRequest::new(table.clone(), criteria))
            .await
            .unwrap(),
        1
    );
    let spec = ng_storage::TableSpec::new(
        TableRef::new("topic_it"),
        vec![ng_storage::ColumnSpec::new(
            "id_",
            ng_storage::ColumnType::BigInt,
        )],
    )
    .primary_key(vec!["id_".into()]);
    storage
        .apply_schema(&SchemaChange::create_table(spec))
        .await
        .unwrap();
    let mut session = storage.begin().await.unwrap();
    session
        .insert(&table, &{
            let mut row = Row::new();
            row.insert("id_".to_string(), Value::Int(9));
            row
        })
        .await
        .unwrap();
    session.commit().await.unwrap();
    let mut session = storage.begin().await.unwrap();
    session.rollback().await.unwrap();
    let guard = state.lock().unwrap();
    assert_eq!(guard.begins, 2);
    assert_eq!(guard.commits, 1);
    assert_eq!(guard.rollbacks, 1);
    assert!(
        guard
            .statements
            .iter()
            .any(|statement| statement.sql.starts_with("CREATE TABLE \"topic_it\""))
    );
    assert!(
        guard
            .statements
            .iter()
            .any(|statement| statement.sql.starts_with("INSERT INTO \"topic_orders\""))
    );
}

use ng_storage::{
    BackendKind, Capability, ColumnSpec, ColumnType, CountRequest, StorageCapabilities, TableSpec,
};

use super::tests::RestrictedDialect;

fn row_with(key: &str, value: Value) -> Row {
    let mut row = Row::new();
    row.insert(key.to_string(), value);
    row
}

fn limited_storage(
    capabilities: StorageCapabilities,
) -> (SqlStorage, Arc<Mutex<FakeState>>) {
    let (executor, state) = FakeExecutor::new();
    let dialect = RestrictedDialect::new(
        Box::new(PostgresDialect::new()),
        capabilities,
    );
    (SqlStorage::new(Arc::new(dialect), executor), state)
}

#[tokio::test]
async fn sql_storage_count_extracts_every_count_representation() {
    let (storage, state) = storage();
    let table = TableRef::new("counts");
    let cases = [
        (Ok(vec![count_row(7)]), Ok(7)),
        (Ok(vec![row_with("count", Value::Int(3))]), Ok(3)),
        (Ok(vec![row_with("other", Value::Decimal(
            "4".parse().unwrap(),
        ))]), Ok(4)),
        (
            Ok(vec![row_with("other", Value::String("8".into()))]),
            Err(StorageError::TypeConversion {
                column: Some("__ng_count".to_string()),
                message: "value[8] is not a count".to_string(),
            }),
        ),
        (
            Ok(vec![count_row(-2)]),
            Err(StorageError::TypeConversion {
                column: Some("__ng_count".to_string()),
                message: "value[-2] is not a count".to_string(),
            }),
        ),
        (
            Ok(vec![row_with("__ng_count", Value::Decimal(
                "-3".parse().unwrap(),
            ))]),
            Err(StorageError::TypeConversion {
                column: Some("__ng_count".to_string()),
                message: "invalid digit found in string".to_string(),
            }),
        ),
        (
            Ok(Vec::new()),
            Err(StorageError::backend(
                BackendKind::Memory,
                "count returned no row",
                false,
            )),
        ),
        (
            Ok(vec![Row::new()]),
            Err(StorageError::backend(
                BackendKind::Memory,
                "count row is empty",
                false,
            )),
        ),
    ];
    for (fetch_result, expected) in cases {
        state.lock().unwrap().fetch_results.push_back(fetch_result);
        let actual = storage
            .count(&CountRequest::new(table.clone(), Criteria::empty()))
            .await;
        assert_eq!(actual, expected);
    }
    let guard = state.lock().unwrap();
    assert_eq!(guard.statements.len(), 8);
    assert!(guard.statements.iter().all(|statement| statement.sql
        == "SELECT COUNT(*) AS __ng_count FROM \"counts\""));
}

#[tokio::test]
async fn sql_storage_exists_find_one_and_crud_methods() {
    let (storage, state) = storage();
    let table = TableRef::new("items");
    let criteria = Criteria::single(Condition::Expr(ng_storage::Expr::column_equals(
        "id_", 1i64,
    )));

    let push_fetch = |result: Result<Vec<Row>, StorageError>| {
        state.lock().unwrap().fetch_results.push_back(result);
    };
    let push_execute = |result: Result<u64, StorageError>| {
        state.lock().unwrap().execute_results.push_back(result);
    };

    push_fetch(Ok(vec![row_with("id_", Value::Int(1))]));
    assert!(storage.exists(&table, &criteria).await.unwrap());
    push_fetch(Ok(Vec::new()));
    assert!(!storage.exists(&table, &criteria).await.unwrap());
    push_fetch(Ok(Vec::new()));
    assert_eq!(storage.find_one(&FindRequest::new(table.clone())).await.unwrap(), None);
    push_fetch(Ok(vec![row_with("id_", Value::Int(2))]));
    assert_eq!(
        storage
            .find_one(&FindRequest::new(table.clone()))
            .await
            .unwrap(),
        Some(row_with("id_", Value::Int(2)))
    );
    push_fetch(Ok(vec![
        row_with("id_", Value::Int(3)),
        row_with("id_", Value::Int(4)),
    ]));
    let too_many = storage.find_one(&FindRequest::new(table.clone())).await.unwrap_err();
    assert_storage_variant(&too_many, &StorageError::TooManyRows { table: String::new(), found: 0 });

    let mut first = Row::new();
    first.insert("id_".to_string(), Value::Int(1));
    let mut second = Row::new();
    second.insert("id_".to_string(), Value::Int(2));
    push_execute(Ok(2));
    assert_eq!(
        storage.insert_many(&table, &[first.clone(), second]).await.unwrap(),
        2
    );
    assert_eq!(storage.insert_many(&table, &[]).await.unwrap(), 0);
    push_fetch(Ok(Vec::new()));
    assert_eq!(storage.find(&FindRequest::new(table)).await.unwrap(), Vec::<Row>::new());
    let guard = state.lock().unwrap();
    assert_eq!(guard.statements.len(), 7);
    assert!(guard.statements[5].sql.starts_with("INSERT INTO \"items\""));
    assert!(guard.statements[5].sql.contains("VALUES ($1), ($2)"));
    assert!(guard.statements[6].sql.starts_with("SELECT * FROM \"items\""));
}

#[tokio::test]
async fn sql_storage_schema_describe_truncate_and_health() {
    let (storage, state) = storage();
    let table = TableRef::new("items");
    assert_eq!(storage.capabilities().backend, BackendKind::PostgreSql);
    {
        let mut guard = state.lock().unwrap();
        guard.fetch_results.push_back(Ok(Vec::new()));
        let mut row = Row::new();
        row.insert("column_name".to_string(), Value::String("id_".to_string()));
        row.insert("data_type".to_string(), Value::String("bigint".to_string()));
        row.insert("is_nullable".to_string(), Value::String("NO".to_string()));
        guard.fetch_results.push_back(Ok(vec![row]));
        guard.fetch_results.push_back(Ok(Vec::new()));
        guard.execute_results.push_back(Ok(0));
    }
    assert_eq!(storage.describe_table(&table).await.unwrap(), None);
    let spec = storage.describe_table(&table).await.unwrap().unwrap();
    assert_eq!(
        spec,
        TableSpec::new(
            table.clone(),
            vec![ColumnSpec::new("id_", ColumnType::BigInt).not_null()],
        )
    );
    assert!(!spec.columns[0].nullable);
    storage.truncate(&table).await.unwrap();
    storage.health_check().await.unwrap();
    let guard = state.lock().unwrap();
    assert!(guard.statements.iter().any(|statement| statement.sql
        == "SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1 ORDER BY ordinal_position"));
    assert!(guard
        .statements
        .iter()
        .any(|statement| statement.sql == "TRUNCATE TABLE \"items\""));
    assert!(guard
        .statements
        .iter()
        .any(|statement| statement.sql == "SELECT 1"));
}

#[tokio::test]
async fn sql_storage_reports_missing_capabilities() {
    let table = TableRef::new("items");
    let spec = TableSpec::new(
        table.clone(),
        vec![ColumnSpec::new("id_", ColumnType::BigInt)],
    );

    let (storage, _) = limited_storage(
        PostgresDialect::new()
            .capabilities()
            .without(Capability::Transactions),
    );
    let error = storage
        .begin()
        .await
        .err()
        .expect("begin should require transactions capability");
    assert_eq!(
        error,
        StorageError::unsupported(BackendKind::PostgreSql, Capability::Transactions)
    );

    let (storage, _) = limited_storage(
        PostgresDialect::new()
            .capabilities()
            .without(Capability::SchemaCreate),
    );
    assert_eq!(
        storage
            .apply_schema(&SchemaChange::create_table(spec))
            .await
            .unwrap_err(),
        StorageError::unsupported(BackendKind::PostgreSql, Capability::SchemaCreate)
    );

    let (storage, _) = limited_storage(
        PostgresDialect::new()
            .capabilities()
            .without(Capability::SchemaReflect),
    );
    assert_eq!(
        storage.describe_table(&table).await.unwrap_err(),
        StorageError::unsupported(BackendKind::PostgreSql, Capability::SchemaReflect)
    );

    let (storage, _) = limited_storage(
        PostgresDialect::new()
            .capabilities()
            .without(Capability::SchemaTruncate),
    );
    assert_eq!(
        storage.truncate(&table).await.unwrap_err(),
        StorageError::unsupported(BackendKind::PostgreSql, Capability::SchemaTruncate)
    );
}

#[tokio::test]
async fn sql_session_exposes_every_storage_operation() {
    let (storage, state) = storage();
    let table = TableRef::new("items");
    let criteria = Criteria::single(Condition::Expr(ng_storage::Expr::column_equals(
        "id_", 1i64,
    )));
    let mut session = storage.begin().await.unwrap();

    let push_fetch = |result: Result<Vec<Row>, StorageError>| {
        state.lock().unwrap().fetch_results.push_back(result);
    };
    let push_execute = |result: Result<u64, StorageError>| {
        state.lock().unwrap().execute_results.push_back(result);
    };

    push_fetch(Ok(vec![row_with("id_", Value::Int(1))]));
    assert_eq!(session.find(&FindRequest::new(table.clone())).await.unwrap().len(), 1);
    push_fetch(Ok(Vec::new()));
    assert_eq!(session.find_one(&FindRequest::new(table.clone())).await.unwrap(), None);
    push_fetch(Ok(vec![row_with("id_", Value::Int(1))]));
    assert_eq!(
        session.find_one(&FindRequest::new(table.clone())).await.unwrap(),
        Some(row_with("id_", Value::Int(1)))
    );
    push_fetch(Ok(vec![count_row(1)]));
    push_fetch(Ok(vec![row_with("id_", Value::Int(1))]));
    let page = session
        .page(&PageRequest::new(
            FindRequest::new(table.clone()),
            Pageable::new(1, 10),
        ))
        .await
        .unwrap();
    assert_eq!(page.item_count, 1);
    assert_eq!(page.data.len(), 1);
    push_fetch(Ok(vec![count_row(5)]));
    assert_eq!(
        session.count(&CountRequest::new(table.clone(), Criteria::empty())).await.unwrap(),
        5
    );
    push_fetch(Ok(vec![row_with("id_", Value::Int(1))]));
    assert!(session.exists(&table, &criteria).await.unwrap());
    push_fetch(Ok(Vec::new()));
    assert!(!session.exists(&table, &criteria).await.unwrap());
    push_fetch(Ok(vec![
        row_with("id_", Value::Int(1)),
        row_with("id_", Value::Int(2)),
    ]));
    let too_many = session.find_one(&FindRequest::new(table.clone())).await.unwrap_err();
    assert_storage_variant(&too_many, &StorageError::TooManyRows { table: String::new(), found: 0 });
    push_execute(Ok(1));
    push_execute(Ok(1));
    push_execute(Ok(1));
    push_execute(Ok(1));
    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(1));
    session.insert(&table, &row).await.unwrap();
    assert_eq!(session.insert_many(&table, &[row.clone()]).await.unwrap(), 1);
    assert_eq!(session.insert_many(&table, &[]).await.unwrap(), 0);
    let mut values = Row::new();
    values.insert("name".to_string(), Value::String("a".into()));
    session
        .update(&UpdateRequest::new(table.clone(), criteria.clone(), values))
        .await
        .unwrap();
    session
        .delete(&DeleteRequest::new(table.clone(), criteria))
        .await
        .unwrap();
    session.commit().await.unwrap();
    session.rollback().await.unwrap();
    let guard = state.lock().unwrap();
    assert_eq!(guard.commits, 1);
    assert_eq!(guard.rollbacks, 1);
    assert!(guard.statements.iter().any(|statement| statement.sql
        .starts_with("INSERT INTO \"items\"")));
}

#[tokio::test]
async fn fake_executor_and_session_helpers_cover_defaults() {
    let (executor, state) = FakeExecutor::new();
    assert!(executor
        .fetch(SqlStatement::script("SELECT 1"))
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        executor
            .execute(SqlStatement::script("SELECT 1"))
            .await
            .unwrap(),
        0
    );
    executor
        .execute_many(vec![SqlStatement::script("SELECT 1")])
        .await
        .unwrap();

    let mut session = FakeSession {
        state: state.clone(),
    };
    assert!(session
        .fetch(SqlStatement::script("SELECT 2"))
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        session
            .execute(SqlStatement::script("SELECT 2"))
            .await
            .unwrap(),
        0
    );
    session
        .execute_many(vec![SqlStatement::script("SELECT 2")])
        .await
        .unwrap();
    session.commit().await.unwrap();
    session.rollback().await.unwrap();
    let guard = state.lock().unwrap();
    assert_eq!(guard.statements.len(), 6);
    assert_eq!(guard.commits, 1);
    assert_eq!(guard.rollbacks, 1);
}

fn failing_criteria() -> Criteria {
    Criteria::single(Condition::Expr(ng_storage::Expr {
        left: ng_storage::Literal::column("id_"),
        op: ng_storage::CriteriaOp::Eq,
        right: None,
    }))
}

fn backend_error(message: &str) -> StorageError {
    StorageError::backend(BackendKind::PostgreSql, message, false)
}

#[tokio::test]
async fn sql_storage_propagates_render_connection_and_validation_errors() {
    let (storage, state) = storage();
    let table = TableRef::new("items");
    let bad = failing_criteria();
    let valid = Criteria::single(Condition::Expr(ng_storage::Expr::column_equals(
        "id_", 1i64,
    )));
    let mut values = Row::new();
    values.insert("name".to_string(), Value::String("a".into()));
    let mut row = Row::new();
    row.insert("id_".to_string(), Value::Int(1));
    let empty = Row::new();

    // Render failures occur before any connection call.
    assert!(storage.find(&FindRequest::new(table.clone()).criteria(bad.clone())).await.is_err());
    assert!(storage.find_one(&FindRequest::new(table.clone()).criteria(bad.clone())).await.is_err());
    assert!(storage.count(&CountRequest::new(table.clone(), bad.clone())).await.is_err());
    assert!(storage.exists(&table, &bad).await.is_err());
    assert!(storage.insert(&table, &empty).await.is_err());
    assert!(storage
        .insert_many(&table, &[empty.clone(), empty.clone()])
        .await
        .is_err());
    let mut mismatch = Row::new();
    mismatch.insert("id_".to_string(), Value::Int(1));
    let mut other_columns = Row::new();
    other_columns.insert("name".to_string(), Value::String("b".into()));
    assert!(storage
        .insert_many(&table, &[mismatch, other_columns])
        .await
        .is_err());
    assert!(storage
        .update(&UpdateRequest::new(table.clone(), bad.clone(), values.clone()))
        .await
        .is_err());
    assert!(storage
        .delete(&DeleteRequest::new(table.clone(), bad.clone()))
        .await
        .is_err());
    assert!(storage
        .update(&UpdateRequest::new(
            table.clone(),
            Criteria::empty(),
            values.clone(),
        ))
        .await
        .is_err());
    assert!(storage
        .delete(&DeleteRequest::new(table.clone(), Criteria::empty()))
        .await
        .is_err());
    assert!(storage
        .page(&PageRequest::new(
            FindRequest::new(table.clone()).criteria(bad.clone()),
            Pageable::new(1, 10),
        ))
        .await
        .is_err());

    // Page validation rejects invalid page settings.
    assert!(storage
        .page(&PageRequest::new(
            FindRequest::new(table.clone()),
            Pageable::new(0, 10),
        ))
        .await
        .is_err());

    let push_fetch = |result: Result<Vec<Row>, StorageError>| {
        state.lock().unwrap().fetch_results.push_back(result);
    };
    let push_execute = |result: Result<u64, StorageError>| {
        state.lock().unwrap().execute_results.push_back(result);
    };

    push_fetch(Err(backend_error("find failed")));
    assert_eq!(
        storage.find(&FindRequest::new(table.clone())).await.unwrap_err(),
        backend_error("find failed")
    );
    push_fetch(Err(backend_error("find one failed")));
    assert_eq!(
        storage.find_one(&FindRequest::new(table.clone())).await.unwrap_err(),
        backend_error("find one failed")
    );
    push_fetch(Err(backend_error("count failed")));
    assert_eq!(
        storage
            .count(&CountRequest::new(table.clone(), Criteria::empty()))
            .await
            .unwrap_err(),
        backend_error("count failed")
    );
    push_fetch(Err(backend_error("exists failed")));
    assert_eq!(
        storage.exists(&table, &valid).await.unwrap_err(),
        backend_error("exists failed")
    );

    // Page failures: count fetch, count extraction, and data fetch.
    push_fetch(Err(backend_error("page count fetch failed")));
    assert_eq!(
        storage
            .page(&PageRequest::new(
                FindRequest::new(table.clone()),
                Pageable::new(1, 10),
            ))
            .await
            .unwrap_err(),
        backend_error("page count fetch failed")
    );
    push_fetch(Ok(Vec::new()));
    assert_eq!(
        storage
            .page(&PageRequest::new(
                FindRequest::new(table.clone()),
                Pageable::new(1, 10),
            ))
            .await
            .unwrap_err(),
        StorageError::backend(BackendKind::Memory, "count returned no row", false)
    );
    push_fetch(Ok(vec![count_row(1)]));
    push_fetch(Err(backend_error("page data fetch failed")));
    assert_eq!(
        storage
            .page(&PageRequest::new(
                FindRequest::new(table.clone()),
                Pageable::new(1, 10),
            ))
            .await
            .unwrap_err(),
        backend_error("page data fetch failed")
    );

    // Execution failures propagate for single and batch writes.
    push_execute(Err(backend_error("insert execute failed")));
    assert_eq!(
        storage.insert(&table, &row).await.unwrap_err(),
        backend_error("insert execute failed")
    );
    push_execute(Err(backend_error("insert many failed")));
    assert_eq!(
        storage
            .insert_many(&table, &[row.clone()])
            .await
            .unwrap_err(),
        backend_error("insert many failed")
    );
    push_execute(Err(backend_error("update execute failed")));
    assert_eq!(
        storage
            .update(&UpdateRequest::new(table.clone(), valid.clone(), values))
            .await
            .unwrap_err(),
        backend_error("update execute failed")
    );
    push_execute(Err(backend_error("delete execute failed")));
    assert_eq!(
        storage
            .delete(&DeleteRequest::new(table.clone(), valid))
            .await
            .unwrap_err(),
        backend_error("delete execute failed")
    );
}

#[tokio::test]
async fn mssql_storage_chunks_batch_inserts_to_parameter_limit() {
    let (executor, state) = FakeExecutor::new();
    let dialect: Arc<dyn SqlDialect> = Arc::new(super::mssql::MsSqlDialect::new());
    let storage = SqlStorage::new(dialect, executor);
    let mut rows = Vec::new();
    for id in 0..667i64 {
        let mut row = Row::new();
        row.insert("a".to_string(), Value::Int(id));
        row.insert("b".to_string(), Value::Int(id));
        row.insert("c".to_string(), Value::Int(id));
        rows.push(row);
    }
    {
        let mut guard = state.lock().unwrap();
        guard.execute_results.push_back(Ok(666));
        guard.execute_results.push_back(Ok(1));
    }
    let inserted = storage
        .insert_many(&TableRef::new("items"), &rows)
        .await
        .unwrap();
    assert_eq!(inserted, 667);
    let guard = state.lock().unwrap();
    assert_eq!(guard.statements.len(), 2);
    assert_eq!(guard.statements[0].params.len(), 666 * 3);
    assert_eq!(guard.statements[1].params.len(), 3);
}
