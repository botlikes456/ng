use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::model::{Row, Value};
use crate::storage::{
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
            .unwrap_or_else(|| Ok(Vec::new()))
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
            .unwrap_or_else(|| Ok(Vec::new()))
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
                crate::storage::Expr::column_equals("status", "paid"),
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
    assert!(matches!(error, StorageError::TooManyRows { found: 2, .. }));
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
    let criteria = Criteria::single(Condition::Expr(crate::storage::Expr::column_equals(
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
    let spec = crate::storage::TableSpec::new(
        TableRef::new("topic_it"),
        vec![crate::storage::ColumnSpec::new(
            "id_",
            crate::storage::ColumnType::BigInt,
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
