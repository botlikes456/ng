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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::BackendKind;
    use async_trait::async_trait;
    use crate::test_support::StubStorage;
    use std::sync::{Arc, Mutex};

    struct StubFactory {
        backend: BackendKind,
        fail: bool,
        configs: Arc<Mutex<Vec<StorageConfig>>>,
    }

    impl StubFactory {
        fn new(backend: BackendKind, fail: bool) -> Self {
            Self {
                backend,
                fail,
                configs: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn configs(&self) -> Vec<StorageConfig> {
            self.configs.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl StorageFactory for StubFactory {
        fn backend(&self) -> BackendKind {
            self.backend.clone()
        }

        async fn create(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>, StorageError> {
            self.configs.lock().unwrap().push(config.clone());
            if self.fail {
                Err(StorageError::invalid_criteria("factory failure"))
            } else {
                Ok(Arc::new(StubStorage::default()))
            }
        }
    }

    #[test]
    fn storage_config_debug_redacts_password_and_lookup_is_case_insensitive() {
        let mut config = StorageConfig::new(BackendKind::PostgreSql);
        assert_eq!(config.backend, BackendKind::PostgreSql);
        assert_eq!(config.host, None);
        assert_eq!(config.port, None);
        assert_eq!(config.database, None);
        assert_eq!(config.username, None);
        assert_eq!(config.password, None);
        assert_eq!(config.namespace, None);
        assert!(config.params.is_empty());
        assert_eq!(config.param("missing"), None);

        config.host = Some("localhost".to_string());
        config.port = Some(5432);
        config.database = Some("app".to_string());
        config.username = Some("user".to_string());
        config.password = Some("secret".to_string());
        config.namespace = Some("public".to_string());
        config.params.insert("schema".to_string(), "app".to_string());
        assert_eq!(config.param("SCHEMA"), Some("app"));
        assert_eq!(config.param("other"), None);

        let debug = format!("{config:?}");
        assert!(debug.contains("PostgreSql"));
        assert!(debug.contains("localhost"));
        assert!(debug.contains("***"));
        assert!(!debug.contains("secret"));
        assert_eq!(config.clone(), config);
        let mut different = config.clone();
        different.database = Some("other".to_string());
        assert_ne!(different, config);

        let without_password = StorageConfig::new(BackendKind::Memory);
        let debug_without = format!("{without_password:?}");
        assert!(debug_without.contains("password: None"));
        assert!(!debug_without.contains("***"));
    }

    #[tokio::test]
    async fn registry_registers_creates_and_unregisters_factories() {
        let registry = StorageRegistry::default();
        let backend = BackendKind::PostgreSql;
        assert!(!registry.has(&backend));
        let factory = Arc::new(StubFactory::new(backend.clone(), false));
        registry.register(factory.clone());
        assert!(registry.has(&backend));

        let mut config = StorageConfig::new(backend.clone());
        config.host = Some("localhost".to_string());
        let storage = registry.create(&config).await.unwrap();
        assert_eq!(storage.capabilities().backend, BackendKind::Memory);
        assert_eq!(factory.configs(), vec![config.clone()]);

        let removed = registry.unregister(&backend).unwrap();
        let factory_trait: Arc<dyn StorageFactory> = factory.clone();
        assert!(Arc::ptr_eq(&removed, &factory_trait));
        assert!(!registry.has(&backend));
        assert!(registry.unregister(&backend).is_none());
    }

    #[tokio::test]
    async fn registry_reports_missing_and_propagates_factory_errors() {
        let registry = StorageRegistry::new();
        let config = StorageConfig::new(BackendKind::MySql);
        let error = registry.create(&config).await.map(|_| ()).unwrap_err();
        assert_eq!(
            error,
            StorageError::Backend {
                backend: BackendKind::MySql,
                code: None,
                message: "no storage factory registered for backend mysql".to_string(),
                retryable: false
            }
        );

        let factory = Arc::new(StubFactory::new(BackendKind::MySql, true));
        registry.register(factory.clone());
        let error = registry.create(&config).await.map(|_| ()).unwrap_err();
        assert_eq!(
            error,
            StorageError::invalid_criteria("factory failure")
        );
        assert_eq!(factory.configs(), vec![config]);
    }
}
