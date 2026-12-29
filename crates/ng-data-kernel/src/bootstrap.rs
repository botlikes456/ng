use std::sync::Arc;

use ng_model::{TenantId, UserId};
use ng_storage::{Storage, StorageRegistry};

use crate::config::{
    MetaStorageSettings, SnowflakeGenerationMode, SnowflakeIdConfig, SuperAdminSettings,
};
use crate::context::Principal;
use crate::error::DataError;
use crate::internal_id::IdGenerator;
use crate::snowflake_prefetch::PrefetchIdGenerator;
use crate::snowflake_worker::WorkerSlotGenerator;

/// Builds the upstream super-admin principal from settings.
pub fn super_admin_principal(settings: &SuperAdminSettings) -> Principal {
    Principal {
        tenant_id: TenantId::new(&settings.tenant_id),
        user_id: Some(UserId::new(&settings.user_id)),
        user_name: Some(settings.user_name.clone()),
        role: Some("superadmin".to_string()),
    }
}

/// Creates the meta storage through the provided registry.
pub async fn create_meta_storage(
    registry: &StorageRegistry,
    settings: &MetaStorageSettings,
) -> Result<Arc<dyn Storage>, DataError> {
    let config = settings.to_storage_config()?;
    Ok(registry.create(&config).await?)
}

/// Builds the configured Snowflake generator.
pub fn build_id_generator(
    storage: Arc<dyn Storage>,
    config: &SnowflakeIdConfig,
) -> Result<Arc<dyn IdGenerator>, DataError> {
    match config.generation_mode {
        SnowflakeGenerationMode::WorkerSlot => Ok(Arc::new(WorkerSlotGenerator::new(
            storage,
            config.clone(),
        )?)),
        SnowflakeGenerationMode::Prefetch => Ok(Arc::new(PrefetchIdGenerator::new(
            storage,
            config.clone(),
        )?)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use ng_backend::memory::MemoryStorage;
    use ng_storage::{BackendKind, StorageConfig, StorageError, StorageFactory};

    use super::*;

    struct StubFactory {
        backend: BackendKind,
        fail: bool,
        configs: Mutex<Vec<StorageConfig>>,
    }

    impl StubFactory {
        fn new(backend: BackendKind, fail: bool) -> Self {
            Self {
                backend,
                fail,
                configs: Mutex::new(Vec::new()),
            }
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
                Ok(Arc::new(MemoryStorage::new()))
            }
        }
    }

    #[test]
    fn super_admin_principal_uses_settings_and_role() {
        let settings = SuperAdminSettings::default();
        let principal = super_admin_principal(&settings);
        assert_eq!(principal.tenant_id.as_str(), "1");
        assert_eq!(principal.user_id.as_ref().unwrap().as_str(), "1");
        assert_eq!(principal.user_name.as_deref(), Some("imma-super"));
        assert_eq!(principal.role.as_deref(), Some("superadmin"));

        let custom = SuperAdminSettings {
            tenant_id: "t".to_string(),
            user_id: "u".to_string(),
            user_name: "root".to_string(),
            nick_name: "Root".to_string(),
        };
        let principal = super_admin_principal(&custom);
        assert_eq!(principal.tenant_id.as_str(), "t");
        assert_eq!(principal.user_id.as_ref().unwrap().as_str(), "u");
        assert_eq!(principal.user_name.as_deref(), Some("root"));
    }

    #[tokio::test]
    async fn create_meta_storage_maps_settings_through_registry() {
        let registry = StorageRegistry::new();
        let settings = MetaStorageSettings {
            storage_type: ng_model::DataSourceType::Postgresql,
            host: "db.local".to_string(),
            port: 5433,
            ..MetaStorageSettings::default()
        };
        let error = create_meta_storage(&registry, &settings).await.err().unwrap();
        assert!(error.to_string().contains("no storage factory registered"));

        let factory = Arc::new(StubFactory::new(BackendKind::PostgreSql, false));
        registry.register(factory.clone());
        let storage = create_meta_storage(&registry, &settings).await.unwrap();
        assert_eq!(
            storage.capabilities().backend,
            BackendKind::Memory
        );
        let configs = factory.configs.lock().unwrap().clone();
        assert_eq!(configs.len(), 1);
        assert_eq!(configs[0].backend, BackendKind::PostgreSql);
        assert_eq!(configs[0].host.as_deref(), Some("db.local"));
        assert_eq!(configs[0].port, Some(5433));
        assert_eq!(configs[0].database.as_deref(), Some("watchmen"));
        assert_eq!(configs[0].username.as_deref(), Some("watchmen"));
        assert_eq!(configs[0].password.as_deref(), Some("watchmen"));

        let failing_registry = StorageRegistry::new();
        failing_registry.register(Arc::new(StubFactory::new(BackendKind::PostgreSql, true)));
        let error = create_meta_storage(&failing_registry, &settings)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("factory failure"));

        let invalid = MetaStorageSettings {
            storage_type: ng_model::DataSourceType::S3,
            ..MetaStorageSettings::default()
        };
        let error = create_meta_storage(&registry, &invalid)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("meta storage type[s3]"));
    }

    #[tokio::test]
    async fn build_id_generator_selects_configured_mode() {
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        let worker = SnowflakeIdConfig::default();
        assert_eq!(worker.generation_mode, SnowflakeGenerationMode::WorkerSlot);
        let generator = build_id_generator(storage.clone(), &worker).unwrap();
        // Worker slot generator construction succeeds without touching storage.
        let _ = generator;

        let prefetch = SnowflakeIdConfig {
            generation_mode: SnowflakeGenerationMode::Prefetch,
            ..SnowflakeIdConfig::default()
        };
        let generator = build_id_generator(storage.clone(), &prefetch).unwrap();
        let _ = generator;

        let invalid = SnowflakeIdConfig {
            prefetch: crate::config::PrefetchConfig {
                block_size: 0,
                ..crate::config::PrefetchConfig::default()
            },
            generation_mode: SnowflakeGenerationMode::Prefetch,
            ..SnowflakeIdConfig::default()
        };
        let error = build_id_generator(storage.clone(), &invalid).err().unwrap();
        assert!(error.to_string().contains("block_size"));
        let invalid_worker = SnowflakeIdConfig {
            worker_slot: crate::config::WorkerSlotConfig {
                worker_table: " ".to_string(),
                ..crate::config::WorkerSlotConfig::default()
            },
            ..SnowflakeIdConfig::default()
        };
        let error = build_id_generator(storage, &invalid_worker).err().unwrap();
        assert!(error.to_string().contains("worker_table"));
    }
}
