pub mod memory;
#[cfg(feature = "backend-mongodb")]
pub mod mongo;
#[cfg(any(feature = "backend-s3", feature = "backend-oss", feature = "backend-adls"))]
pub mod object;
pub mod raw;
pub mod sql;

#[cfg(feature = "backend-mssql")]
pub use sql::MsSqlStorageFactory;
#[cfg(feature = "backend-mongodb")]
pub use mongo::MongoStorageFactory;
#[cfg(feature = "backend-s3")]
pub use object::S3StorageFactory;
#[cfg(feature = "backend-oss")]
pub use object::OssStorageFactory;
#[cfg(feature = "backend-adls")]
pub use object::AdlsStorageFactory;
#[cfg(feature = "backend-mysql")]
pub use sql::MySqlStorageFactory;
#[cfg(feature = "backend-postgres")]
pub use sql::PostgresStorageFactory;

use ng_storage::StorageRegistry;

/// Registers the storage factories enabled by Cargo features.
pub fn register_builtin_backends(registry: &StorageRegistry) {
    let _ = registry;
    #[cfg(feature = "backend-postgres")]
    registry.register(std::sync::Arc::new(PostgresStorageFactory));
    #[cfg(feature = "backend-mssql")]
    registry.register(std::sync::Arc::new(MsSqlStorageFactory));
    #[cfg(feature = "backend-mongodb")]
    registry.register(std::sync::Arc::new(MongoStorageFactory));
    #[cfg(feature = "backend-s3")]
    registry.register(std::sync::Arc::new(S3StorageFactory));
    #[cfg(feature = "backend-oss")]
    registry.register(std::sync::Arc::new(OssStorageFactory));
    #[cfg(feature = "backend-adls")]
    registry.register(std::sync::Arc::new(AdlsStorageFactory));
    #[cfg(feature = "backend-mysql")]
    registry.register(std::sync::Arc::new(MySqlStorageFactory));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_builtin_backends_registers_feature_enabled_factories() {
        let registry = StorageRegistry::new();
        register_builtin_backends(&registry);
        #[cfg(feature = "backend-postgres")]
        assert!(registry.has(&ng_storage::BackendKind::PostgreSql));
        #[cfg(feature = "backend-mssql")]
        assert!(registry.has(&ng_storage::BackendKind::MsSql));
        #[cfg(feature = "backend-mongodb")]
        assert!(registry.has(&ng_storage::BackendKind::MongoDb));
        #[cfg(feature = "backend-s3")]
        assert!(registry.has(&ng_storage::BackendKind::S3));
        #[cfg(feature = "backend-oss")]
        assert!(registry.has(&ng_storage::BackendKind::Oss));
        #[cfg(feature = "backend-adls")]
        assert!(registry.has(&ng_storage::BackendKind::Adls));
        #[cfg(feature = "backend-mysql")]
        assert!(registry.has(&ng_storage::BackendKind::MySql));
    }
}
