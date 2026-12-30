use std::sync::Arc;

use ng_model::{DataSource, DataSourceId, DataSourceParam, DataSourceType, Row, Value};
use ng_storage::{Condition, Criteria, Expr, FindRequest, Storage, TableRef};

use super::error::DataError;
use super::row_utils::{get_i64, get_json, get_naive_datetime, get_string};

pub struct DataSourceService {
    storage: Arc<dyn Storage>,
    table: TableRef,
}

impl DataSourceService {
    pub fn new(storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            table: TableRef::new("data_sources"),
        }
    }

    pub async fn find_by_id(
        &self,
        data_source_id: &DataSourceId,
    ) -> Result<Option<DataSource>, DataError> {
        let request =
            FindRequest::new(self.table.clone()).criteria(Criteria::single(Condition::Expr(
                Expr::column_equals("data_source_id", Value::String(data_source_id.to_string())),
            )));
        let row = self.storage.find_one(&request).await?;
        row.map(|row| deserialize_data_source(&row)).transpose()
    }
}

pub fn deserialize_data_source(row: &Row) -> Result<DataSource, DataError> {
    let data_source_type = match get_string(row, "data_source_type") {
        Some(value) if !value.trim().is_empty() => serde_json::from_value::<DataSourceType>(
            serde_json::Value::String(value.trim().to_ascii_lowercase()),
        )
        .unwrap_or(DataSourceType::Unknown),
        _ => DataSourceType::Unknown,
    };
    let params = match get_json(row, "params") {
        Some(serde_json::Value::Array(_)) | Some(serde_json::Value::Object(_)) => {
            get_json(row, "params")
                .and_then(|value| serde_json::from_value::<Vec<DataSourceParam>>(value).ok())
                .unwrap_or_default()
        }
        _ => Vec::new(),
    };
    Ok(DataSource {
        data_source_id: DataSourceId::new(get_string(row, "data_source_id").unwrap_or_default()),
        data_source_code: get_string(row, "data_source_code"),
        data_source_type: Some(data_source_type),
        host: get_string(row, "host"),
        port: get_string(row, "port"),
        username: get_string(row, "username"),
        password: get_string(row, "password"),
        name: get_string(row, "name"),
        url: get_string(row, "url"),
        params,
        tenant_id: get_string(row, "tenant_id")
            .map(ng_model::TenantId::new)
            .unwrap_or_default(),
        created_at: get_naive_datetime(row, "created_at"),
        created_by: get_string(row, "created_by"),
        last_modified_at: get_naive_datetime(row, "last_modified_at"),
        last_modified_by: get_string(row, "last_modified_by"),
        version: get_i64(row, "version").unwrap_or(1),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    #[test]
    fn deserialize_data_source_defaults_and_unknown_type() {
        let empty = Row::new();
        let data_source = deserialize_data_source(&empty).unwrap();
        assert_eq!(data_source.data_source_id.as_str(), "");
        assert_eq!(data_source.data_source_type, Some(DataSourceType::Unknown));
        assert!(data_source.params.is_empty());
        assert_eq!(data_source.version, 1);
        assert_eq!(data_source.tenant_id.as_str(), "");

        let mut row = Row::new();
        row.insert(
            "data_source_type".to_string(),
            Value::String("  not-a-type ".into()),
        );
        row.insert("params".to_string(), Value::String("not-json-container".into()));
        let data_source = deserialize_data_source(&row).unwrap();
        assert_eq!(data_source.data_source_type, Some(DataSourceType::Unknown));
        assert!(data_source.params.is_empty());

        let mut row = Row::new();
        row.insert("data_source_type".to_string(), Value::String("   ".into()));
        let data_source = deserialize_data_source(&row).unwrap();
        assert_eq!(data_source.data_source_type, Some(DataSourceType::Unknown));
    }

    #[test]
    fn deserialize_data_source_parses_params_and_columns() {
        let created = NaiveDate::from_ymd_opt(2026, 2, 15)
            .unwrap()
            .and_hms_opt(10, 20, 30)
            .unwrap();
        let mut row = Row::new();
        row.insert("data_source_id".to_string(), Value::String("ds-1".into()));
        row.insert(
            "data_source_code".to_string(),
            Value::String("pg".into()),
        );
        row.insert(
            "data_source_type".to_string(),
            Value::String(" PostgreSQL ".into()),
        );
        row.insert("host".to_string(), Value::String("127.0.0.1".into()));
        row.insert("port".to_string(), Value::Int(5432));
        row.insert("username".to_string(), Value::String("user".into()));
        row.insert("password".to_string(), Value::String("pass".into()));
        row.insert("name".to_string(), Value::String("db".into()));
        row.insert("url".to_string(), Value::String("postgres://x".into()));
        row.insert(
            "params".to_string(),
            Value::Array(vec![
                Value::Object(
                    [
                        ("name".to_string(), Value::String("schema".into())),
                        ("value".to_string(), Value::String("public".into())),
                    ]
                    .into_iter()
                    .collect(),
                ),
                Value::Object(
                    [
                        ("name".to_string(), Value::String("database".into())),
                        ("value".to_string(), Value::Int(5)),
                    ]
                    .into_iter()
                    .collect(),
                ),
            ]),
        );
        row.insert("tenant_id".to_string(), Value::String("tenant-1".into()));
        row.insert("created_at".to_string(), Value::DateTime(created));
        row.insert("created_by".to_string(), Value::String("creator".into()));
        row.insert("last_modified_at".to_string(), Value::Date(created.date()));
        row.insert("last_modified_by".to_string(), Value::String("modifier".into()));
        row.insert("version".to_string(), Value::Int(3));

        let data_source = deserialize_data_source(&row).unwrap();
        assert_eq!(data_source.data_source_id.as_str(), "ds-1");
        assert_eq!(data_source.data_source_code.as_deref(), Some("pg"));
        assert_eq!(
            data_source.data_source_type,
            Some(DataSourceType::Postgresql)
        );
        assert_eq!(data_source.port.as_deref(), Some("5432"));
        assert_eq!(data_source.params.len(), 2);
        assert_eq!(data_source.params[0].name, "schema");
        assert_eq!(data_source.params[0].value.as_deref(), Some("public"));
        assert_eq!(data_source.params[1].value.as_deref(), Some("5"));
        assert_eq!(data_source.tenant_id.as_str(), "tenant-1");
        assert_eq!(data_source.created_at, Some(created));
        assert_eq!(data_source.created_by.as_deref(), Some("creator"));
        assert_eq!(
            data_source.last_modified_at,
            Some(created.date().and_hms_opt(0, 0, 0).unwrap())
        );
        assert_eq!(data_source.last_modified_by.as_deref(), Some("modifier"));
        assert_eq!(data_source.version, 3);
    }

    #[test]
    fn deserialize_data_source_handles_object_or_invalid_params() {
        let mut object_row = Row::new();
        object_row.insert(
            "params".to_string(),
            Value::Object(
                [("schema".to_string(), Value::String("public".into()))]
                    .into_iter()
                    .collect(),
            ),
        );
        let data_source = deserialize_data_source(&object_row).unwrap();
        assert!(data_source.params.is_empty());

        let mut invalid_entries = Row::new();
        invalid_entries.insert(
            "params".to_string(),
            Value::Array(vec![Value::String("not-an-object".into())]),
        );
        let data_source = deserialize_data_source(&invalid_entries).unwrap();
        assert!(data_source.params.is_empty());
    }
    #[tokio::test]
    async fn find_by_id_returns_stored_data_source() {
        use ng_storage::StorageOps;
        let storage = std::sync::Arc::new(ng_backend::memory::MemoryStorage::new());
        let mut row = Row::new();
        row.insert(
            "data_source_id".to_string(),
            Value::String("ds-1".to_string()),
        );
        row.insert(
            "data_source_type".to_string(),
            Value::String("postgres".to_string()),
        );
        storage
            .insert(&TableRef::new("data_sources"), &row)
            .await
            .unwrap();
        let service = DataSourceService::new(storage);
        let found = service
            .find_by_id(&DataSourceId::new("ds-1"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.data_source_id.as_str(), "ds-1");
    }

    #[tokio::test]
    async fn find_by_id_propagates_storage_errors() {
        let storage = std::sync::Arc::new(crate::test_support::TestStorage::new());
        storage.fail_at(Some(0));
        let service = DataSourceService::new(storage);
        let error = service
            .find_by_id(&DataSourceId::new("ds"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("injected failure"));
    }

}
