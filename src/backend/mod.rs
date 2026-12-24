pub mod memory;
pub mod sql;

#[cfg(feature = "backend-mysql")]
pub use sql::MySqlStorageFactory;
#[cfg(feature = "backend-postgres")]
pub use sql::PostgresStorageFactory;

use crate::storage::StorageRegistry;

/// Registers the storage factories enabled by Cargo features.
pub fn register_builtin_backends(registry: &StorageRegistry) {
    let _ = registry;
    #[cfg(feature = "backend-postgres")]
    registry.register(std::sync::Arc::new(PostgresStorageFactory));
    #[cfg(feature = "backend-mysql")]
    registry.register(std::sync::Arc::new(MySqlStorageFactory));
}
