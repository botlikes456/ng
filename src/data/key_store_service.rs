use std::sync::Arc;

use async_trait::async_trait;

use crate::model::{KeyStore, Row, TenantId, Value};
use crate::storage::{Condition, Criteria, Expr, FindRequest, Storage, TableRef};

use super::encryption::KeyStoreLookup;
use super::error::DataError;
use super::row_utils::{get_json, get_naive_datetime, get_string};

pub struct KeyStoreService {
    storage: Arc<dyn Storage>,
    table: TableRef,
}

impl KeyStoreService {
    pub fn new(storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            table: TableRef::new("key_stores"),
        }
    }

    pub async fn find_by_type(
        &self,
        key_type: &str,
        tenant_id: &TenantId,
    ) -> Result<Option<KeyStore>, DataError> {
        let request = FindRequest::new(self.table.clone()).criteria(Criteria::new(vec![
            Condition::Expr(Expr::column_equals(
                "tenant_id",
                Value::String(tenant_id.to_string()),
            )),
            Condition::Expr(Expr::column_equals(
                "key_type",
                Value::String(key_type.to_string()),
            )),
        ]));
        let row = self.storage.find_one(&request).await?;
        row.map(|row| deserialize_key_store(&row)).transpose()
    }
}

#[async_trait]
impl KeyStoreLookup for KeyStoreService {
    async fn find_by_type(
        &self,
        key_type: &str,
        tenant_id: &TenantId,
    ) -> Result<Option<KeyStore>, DataError> {
        KeyStoreService::find_by_type(self, key_type, tenant_id).await
    }
}

pub fn deserialize_key_store(row: &Row) -> Result<KeyStore, DataError> {
    Ok(KeyStore {
        tenant_id: get_string(row, "tenant_id")
            .map(TenantId::new)
            .unwrap_or_default(),
        key_type: get_string(row, "key_type").unwrap_or_default(),
        params: get_json(row, "params"),
        created_at: get_naive_datetime(row, "created_at"),
        created_by: get_string(row, "created_by"),
    })
}
