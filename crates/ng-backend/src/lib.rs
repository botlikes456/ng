pub mod memory;
pub mod sql;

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
        #[cfg(feature = "backend-mysql")]
        assert!(registry.has(&ng_storage::BackendKind::MySql));
    }
}
