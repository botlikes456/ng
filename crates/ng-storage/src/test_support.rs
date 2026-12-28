use std::sync::Mutex;

use async_trait::async_trait;

use super::capabilities::{BackendKind, StorageCapabilities};
use super::criteria::Criteria;
use super::error::StorageError;
use super::ops::{Storage, StorageOps, StorageSession};
use super::request::{
    CountRequest, DeleteRequest, FindRequest, PageRequest, TableRef, UpdateRequest,
};
use ng_model::{Page, Row};

#[derive(Default)]
pub(crate) struct StubStorage {
    pub rows: Mutex<Vec<Row>>,
}

impl StubStorage {
    pub(crate) fn with_rows(rows: Vec<Row>) -> Self {
        Self {
            rows: Mutex::new(rows),
        }
    }

    pub(crate) fn snapshot(&self) -> Vec<Row> {
        self.rows.lock().unwrap().clone()
    }
}

#[async_trait]
impl StorageOps for StubStorage {
    async fn find(&self, _request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        Ok(self.snapshot())
    }

    async fn find_one(&self, _request: &FindRequest) -> Result<Option<Row>, StorageError> {
        Ok(self.snapshot().into_iter().next())
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        let rows = self.snapshot();
        let total = rows.len() as u64;
        let (page_number, page_count) = ng_model::pager::compute_page(
            total,
            request.pageable.page_size,
            request.pageable.page_number,
        );
        Ok(Page {
            data: rows,
            page_number,
            page_size: request.pageable.page_size,
            item_count: total,
            page_count,
        })
    }

    async fn count(&self, _request: &CountRequest) -> Result<u64, StorageError> {
        Ok(self.snapshot().len() as u64)
    }

    async fn exists(&self, _table: &TableRef, _criteria: &Criteria) -> Result<bool, StorageError> {
        Ok(!self.snapshot().is_empty())
    }

    async fn insert(&self, _table: &TableRef, row: &Row) -> Result<(), StorageError> {
        self.rows.lock().unwrap().push(row.clone());
        Ok(())
    }

    async fn insert_many(&self, _table: &TableRef, rows: &[Row]) -> Result<u64, StorageError> {
        let mut stored = self.rows.lock().unwrap();
        stored.extend(rows.iter().cloned());
        Ok(rows.len() as u64)
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        let mut stored = self.rows.lock().unwrap();
        for row in stored.iter_mut() {
            for (key, value) in &request.values {
                row.insert(key.clone(), value.clone());
            }
        }
        Ok(stored.len() as u64)
    }

    async fn delete(&self, _request: &DeleteRequest) -> Result<u64, StorageError> {
        let mut stored = self.rows.lock().unwrap();
        let count = stored.len() as u64;
        stored.clear();
        Ok(count)
    }
}

#[async_trait]
impl Storage for StubStorage {
    fn capabilities(&self) -> StorageCapabilities {
        StorageCapabilities::new(BackendKind::Memory)
    }

    async fn begin(&self) -> Result<Box<dyn StorageSession>, StorageError> {
        Err(StorageError::invalid_criteria(
            "transactions are not supported",
        ))
    }
}
