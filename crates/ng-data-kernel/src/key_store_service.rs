use std::sync::Arc;

use async_trait::async_trait;

use ng_model::{KeyStore, Row, TenantId, Value};
use ng_storage::{Condition, Criteria, Expr, FindRequest, Storage, TableRef};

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

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    #[test]
    fn deserialize_key_store_defaults_missing_fields() {
        let empty = Row::new();
        let key_store = deserialize_key_store(&empty).unwrap();
        assert_eq!(key_store.tenant_id.as_str(), "");
        assert_eq!(key_store.key_type, "");
        assert_eq!(key_store.params, None);
        assert_eq!(key_store.created_at, None);
        assert_eq!(key_store.created_by, None);
    }

    #[test]
    fn deserialize_key_store_reads_all_columns() {
        let created = NaiveDate::from_ymd_opt(2026, 2, 15)
            .unwrap()
            .and_hms_opt(10, 20, 30)
            .unwrap();
        let mut row = Row::new();
        row.insert("tenant_id".to_string(), Value::String("tenant-1".into()));
        row.insert(
            "key_type".to_string(),
            Value::String("AES256-PKCS5-PADDING".into()),
        );
        row.insert(
            "params".to_string(),
            Value::Object(
                [("key".to_string(), Value::String("k".repeat(32)))]
                    .into_iter()
                    .collect(),
            ),
        );
        row.insert("created_at".to_string(), Value::DateTime(created));
        row.insert("created_by".to_string(), Value::String("user-1".into()));

        let key_store = deserialize_key_store(&row).unwrap();
        assert_eq!(key_store.tenant_id.as_str(), "tenant-1");
        assert_eq!(key_store.key_type, "AES256-PKCS5-PADDING");
        assert_eq!(
            key_store.params.as_ref().unwrap()["key"].as_str(),
            Some("k".repeat(32).as_str())
        );
        assert_eq!(key_store.created_at, Some(created));
        assert_eq!(key_store.created_by.as_deref(), Some("user-1"));
    }
    #[tokio::test]
    async fn find_by_type_propagates_storage_errors() {
        let storage = std::sync::Arc::new(crate::test_support::TestStorage::new());
        storage.fail_at(Some(0));
        let service = KeyStoreService::new(storage);
        let error = service
            .find_by_type("AES", &TenantId::new("t1"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("injected failure"));
    }

}
