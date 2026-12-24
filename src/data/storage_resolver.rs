use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;

use crate::model::{DataSource, DataSourceId, DataSourceType};
use crate::storage::{BackendKind, Storage, StorageConfig, StorageRegistry};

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
