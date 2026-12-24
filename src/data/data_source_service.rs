use std::str::FromStr;
use std::sync::Arc;

use crate::model::{DataSource, DataSourceId, DataSourceParam, DataSourceType, Row, Value};
use crate::storage::{Condition, Criteria, Expr, FindRequest, Storage, TableRef};

use super::error::DataError;
use super::row_utils::{get_bool, get_i64, get_json, get_naive_datetime, get_string};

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
            .map(crate::model::TenantId::new)
            .unwrap_or_default(),
        created_at: get_naive_datetime(row, "created_at"),
        created_by: get_string(row, "created_by"),
        last_modified_at: get_naive_datetime(row, "last_modified_at"),
        last_modified_by: get_string(row, "last_modified_by"),
        version: get_i64(row, "version").unwrap_or(1),
    })
}

#[allow(dead_code)]
fn _ensure_bool_used(row: &Row) -> Option<bool> {
    get_bool(row, "enabled")
}

#[allow(dead_code)]
fn _ensure_from_str_used() {
    let _ = f64::from_str("0");
}
