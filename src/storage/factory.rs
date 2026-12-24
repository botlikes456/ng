use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;

use super::capabilities::BackendKind;
use super::error::StorageError;
use super::ops::Storage;

#[derive(Clone, PartialEq, Eq)]
pub struct StorageConfig {
    pub backend: BackendKind,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub database: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub namespace: Option<String>,
    pub params: HashMap<String, String>,
}

impl Debug for StorageConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageConfig")
            .field("backend", &self.backend)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("namespace", &self.namespace)
            .field("params", &self.params)
            .finish()
    }
}

impl StorageConfig {
    pub fn new(backend: BackendKind) -> Self {
        Self {
            backend,
            host: None,
            port: None,
            database: None,
            username: None,
            password: None,
            namespace: None,
            params: HashMap::new(),
        }
    }

    pub fn param(&self, key: &str) -> Option<&str> {
        self.params
            .get(&key.to_ascii_lowercase())
            .map(String::as_str)
    }
}

#[async_trait]
pub trait StorageFactory: Send + Sync {
    fn backend(&self) -> BackendKind;

    async fn create(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>, StorageError>;
}

pub struct StorageRegistry {
    factories: RwLock<HashMap<BackendKind, Arc<dyn StorageFactory>>>,
}

impl Default for StorageRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl StorageRegistry {
    pub fn new() -> Self {
        Self {
            factories: RwLock::new(HashMap::new()),
        }
    }

    pub fn register(&self, factory: Arc<dyn StorageFactory>) {
        let backend = factory.backend();
        let mut guard = self
            .factories
            .write()
            .expect("storage registry lock poisoned");
        guard.insert(backend, factory);
    }

    pub fn unregister(&self, backend: &BackendKind) -> Option<Arc<dyn StorageFactory>> {
        let mut guard = self
            .factories
            .write()
            .expect("storage registry lock poisoned");
        guard.remove(backend)
    }

    pub fn has(&self, backend: &BackendKind) -> bool {
        let guard = self
            .factories
            .read()
            .expect("storage registry lock poisoned");
        guard.contains_key(backend)
    }

    pub async fn create(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>, StorageError> {
        let factory = {
            let guard = self
                .factories
                .read()
                .expect("storage registry lock poisoned");
            guard.get(&config.backend).cloned()
        };
        let factory = factory.ok_or_else(|| {
            StorageError::backend(
                config.backend.clone(),
                format!(
                    "no storage factory registered for backend {}",
                    config.backend
                ),
                false,
            )
        })?;
        factory.create(config).await
    }
}
