use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;

use ng_model::{DataSource, DataSourceId, DataSourceType};
use ng_storage::{BackendKind, Storage, StorageConfig, StorageRegistry};

use super::data_source_service::DataSourceService;
use super::error::DataError;

#[derive(Clone)]
pub struct ResolvedStorage {
    pub storage: Arc<dyn Storage>,
    pub namespace: Option<String>,
}

#[async_trait]
pub trait StorageResolver: Send + Sync {
    async fn resolve(&self, data_source_id: &DataSourceId) -> Result<ResolvedStorage, DataError>;
}

pub struct RegistryStorageResolver {
    data_sources: Arc<DataSourceService>,
    registry: Arc<StorageRegistry>,
    cache: RwLock<HashMap<DataSourceId, ResolvedStorage>>,
}

impl RegistryStorageResolver {
    pub fn new(storage: Arc<dyn Storage>, registry: Arc<StorageRegistry>) -> Self {
        Self {
            data_sources: Arc::new(DataSourceService::new(storage)),
            registry,
            cache: RwLock::new(HashMap::new()),
        }
    }

    pub fn invalidate(&self, data_source_id: &DataSourceId) {
        let mut cache = self.cache.write().expect("storage resolver lock poisoned");
        cache.remove(data_source_id);
    }
}

pub fn backend_kind(data_source_type: DataSourceType) -> Result<BackendKind, DataError> {
    match data_source_type {
        DataSourceType::Postgresql | DataSourceType::Snowflake => Ok(BackendKind::PostgreSql),
        DataSourceType::Mysql => Ok(BackendKind::MySql),
        DataSourceType::Oracle => Ok(BackendKind::Oracle),
        DataSourceType::Mssql => Ok(BackendKind::MsSql),
        DataSourceType::Mongodb => Ok(BackendKind::MongoDb),
        other => Err(DataError::invalid_topic(format!(
            "data source type[{}] is not supported",
            other.as_str()
        ))),
    }
}

pub fn storage_config_from_data_source(
    data_source: &DataSource,
) -> Result<StorageConfig, DataError> {
    let data_source_type = data_source.data_source_type.ok_or_else(|| {
        DataError::invalid_topic(format!(
            "data source[{}] has no type",
            data_source.data_source_id
        ))
    })?;
    let backend = backend_kind(data_source_type)?;
    let mut config = StorageConfig::new(backend);
    config.host = data_source.host.clone();
    config.port = data_source
        .port
        .as_deref()
        .and_then(|value| value.trim().parse::<u16>().ok());
    config.database = data_source
        .name
        .clone()
        .or_else(|| data_source.param("database").map(str::to_string))
        .or_else(|| data_source.param("dbname").map(str::to_string));
    config.username = data_source.username.clone();
    config.password = data_source.password.clone();
    config.namespace = data_source.param("schema").map(str::to_string);
    for param in &data_source.params {
        if param.name.trim().is_empty() {
            continue;
        }
        if let Some(value) = &param.value {
            config
                .params
                .insert(param.name.trim().to_ascii_lowercase(), value.clone());
        }
    }
    if let Some(url) = &data_source.url
        && !url.trim().is_empty()
    {
        config
            .params
            .insert("url".to_string(), url.trim().to_string());
    }
    Ok(config)
}

#[async_trait]
impl StorageResolver for RegistryStorageResolver {
    async fn resolve(&self, data_source_id: &DataSourceId) -> Result<ResolvedStorage, DataError> {
        if let Some(found) = self
            .cache
            .read()
            .expect("storage resolver lock poisoned")
            .get(data_source_id)
            .cloned()
        {
            return Ok(found);
        }
        let data_source = self
            .data_sources
            .find_by_id(data_source_id)
            .await?
            .ok_or_else(|| DataError::NotFound {
                entity: format!("data_source[{data_source_id}]"),
            })?;
        let config = storage_config_from_data_source(&data_source)?;
        let namespace = config.namespace.clone();
        let storage = self.registry.create(&config).await?;
        let resolved = ResolvedStorage { storage, namespace };
        self.cache
            .write()
            .expect("storage resolver lock poisoned")
            .insert(data_source_id.clone(), resolved.clone());
        Ok(resolved)
    }
}

pub struct StaticStorageResolver {
    storages: RwLock<HashMap<DataSourceId, ResolvedStorage>>,
}

impl Default for StaticStorageResolver {
    fn default() -> Self {
        Self::new()
    }
}

impl StaticStorageResolver {
    pub fn new() -> Self {
        Self {
            storages: RwLock::new(HashMap::new()),
        }
    }

    pub fn insert(
        &self,
        data_source_id: impl Into<DataSourceId>,
        storage: Arc<dyn Storage>,
        namespace: Option<String>,
    ) {
        self.storages
            .write()
            .expect("static storage resolver lock poisoned")
            .insert(
                data_source_id.into(),
                ResolvedStorage { storage, namespace },
            );
    }
}

#[async_trait]
impl StorageResolver for StaticStorageResolver {
    async fn resolve(&self, data_source_id: &DataSourceId) -> Result<ResolvedStorage, DataError> {
        self.storages
            .read()
            .expect("static storage resolver lock poisoned")
            .get(data_source_id)
            .cloned()
            .ok_or_else(|| DataError::NotFound {
                entity: format!("data_source[{data_source_id}]"),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ng_model::DataSourceParam;

    #[test]
    fn backend_kind_maps_supported_data_source_types() {
        assert_eq!(
            backend_kind(DataSourceType::Postgresql),
            Ok(BackendKind::PostgreSql)
        );
        assert_eq!(
            backend_kind(DataSourceType::Snowflake),
            Ok(BackendKind::PostgreSql)
        );
        assert_eq!(backend_kind(DataSourceType::Mysql), Ok(BackendKind::MySql));
        assert_eq!(backend_kind(DataSourceType::Oracle), Ok(BackendKind::Oracle));
        assert_eq!(backend_kind(DataSourceType::Mssql), Ok(BackendKind::MsSql));
        assert_eq!(
            backend_kind(DataSourceType::Mongodb),
            Ok(BackendKind::MongoDb)
        );
        for unsupported in [
            DataSourceType::Oss,
            DataSourceType::Dynamodb,
            DataSourceType::S3,
            DataSourceType::Adls,
            DataSourceType::Dsql,
            DataSourceType::Unknown,
        ] {
            let error = backend_kind(unsupported).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("data source type[{}] is not supported", unsupported.as_str()))
            );
        }
    }

    #[test]
    fn storage_config_requires_known_data_source_type() {
        let error = storage_config_from_data_source(&DataSource::default()).unwrap_err();
        assert!(error.to_string().contains("has no type"));
        let data_source = DataSource {
            data_source_id: DataSourceId::new("ds-1"),
            data_source_type: Some(DataSourceType::Oss),
            ..DataSource::default()
        };
        let error = storage_config_from_data_source(&data_source).unwrap_err();
        assert!(error.to_string().contains("data source type[oss] is not supported"));
    }

    #[test]
    fn storage_config_maps_columns_params_and_url() {
        let data_source = DataSource {
            data_source_id: DataSourceId::new("ds-1"),
            data_source_type: Some(DataSourceType::Mysql),
            host: Some("db.local".to_string()),
            port: Some(" 3307 ".to_string()),
            name: Some("app".to_string()),
            username: Some("user".to_string()),
            password: Some("secret".to_string()),
            url: Some(" mysql://db.local/app ".to_string()),
            params: vec![
                DataSourceParam {
                    name: " Schema ".to_string(),
                    value: Some("public".to_string()),
                },
                DataSourceParam {
                    name: "   ".to_string(),
                    value: Some("ignored".to_string()),
                },
                DataSourceParam {
                    name: "empty".to_string(),
                    value: None,
                },
                DataSourceParam {
                    name: "Database".to_string(),
                    value: Some("param_db".to_string()),
                },
            ],
            ..DataSource::default()
        };
        let config = storage_config_from_data_source(&data_source).unwrap();
        assert_eq!(config.backend, BackendKind::MySql);
        assert_eq!(config.host.as_deref(), Some("db.local"));
        assert_eq!(config.port, Some(3307));
        assert_eq!(config.database.as_deref(), Some("app"));
        assert_eq!(config.username.as_deref(), Some("user"));
        assert_eq!(config.password.as_deref(), Some("secret"));
        assert_eq!(config.namespace.as_deref(), Some("public"));
        assert_eq!(config.params.get("schema").map(String::as_str), Some("public"));
        assert_eq!(
            config.params.get("database").map(String::as_str),
            Some("param_db")
        );
        assert_eq!(
            config.params.get("url").map(String::as_str),
            Some("mysql://db.local/app")
        );
        assert!(!config.params.contains_key("empty"));
    }

    #[test]
    fn storage_config_falls_back_to_database_params_and_invalid_port() {
        let with_database_param = DataSource {
            data_source_type: Some(DataSourceType::Postgresql),
            port: Some("not-a-port".to_string()),
            params: vec![DataSourceParam {
                name: "database".to_string(),
                value: Some("from_database".to_string()),
            }],
            url: Some("   ".to_string()),
            ..DataSource::default()
        };
        let config = storage_config_from_data_source(&with_database_param).unwrap();
        assert_eq!(config.port, None);
        assert_eq!(config.database.as_deref(), Some("from_database"));
        assert!(!config.params.contains_key("url"));

        let with_dbname_param = DataSource {
            data_source_type: Some(DataSourceType::Postgresql),
            params: vec![DataSourceParam {
                name: "dbname".to_string(),
                value: Some("from_dbname".to_string()),
            }],
            ..DataSource::default()
        };
        let config = storage_config_from_data_source(&with_dbname_param).unwrap();
        assert_eq!(config.database.as_deref(), Some("from_dbname"));

        let without_database = DataSource {
            data_source_type: Some(DataSourceType::Snowflake),
            ..DataSource::default()
        };
        let config = storage_config_from_data_source(&without_database).unwrap();
        assert_eq!(config.database, None);
        assert_eq!(config.namespace, None);
    }
}
