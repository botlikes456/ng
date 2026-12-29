use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, RwLock};

use super::fifo::{Cache, CacheError, CacheHandle, CacheOptions, CacheOptionsPatch};

pub const TOPIC_BY_ID: &str = "TOPIC_BY_ID";
pub const TOPIC_BY_TENANT_AND_NAME: &str = "TOPIC_BY_TENANT_AND_NAME";
pub const TOPIC_SCHEMA_BY_ID: &str = "TOPIC_SCHEMA_BY_ID";
pub const TOPIC_ENTITY_HELPER_BY_ID: &str = "TOPIC_ENTITY_HELPER_BY_ID";
pub const PIPELINE_BY_ID: &str = "PIPELINE_BY_ID";
pub const PIPELINE_BY_TOPIC_ID: &str = "PIPELINE_BY_TOPIC_ID";
pub const DATA_SOURCE_BY_ID: &str = "DATA_SOURCE_BY_ID";
pub const DATA_STORAGE_BUILDER_BY_ID: &str = "DATA_STORAGE_BUILDER_BY_ID";
pub const EXTERNAL_WRITER_BY_ID: &str = "EXTERNAL_WRITER_BY_ID";
pub const TENANT_BY_ID: &str = "TENANT_BY_ID";
pub const KEY_STORE_BY_TYPE: &str = "KEY_STORE_BY_TYPE";

pub fn default_cache_options() -> Vec<(&'static str, CacheOptions)> {
    vec![
        (TOPIC_BY_ID, CacheOptions { maxsize: 512, ttl: None }),
        (TOPIC_BY_TENANT_AND_NAME, CacheOptions { maxsize: 512, ttl: None }),
        (TOPIC_SCHEMA_BY_ID, CacheOptions { maxsize: 512, ttl: None }),
        (TOPIC_ENTITY_HELPER_BY_ID, CacheOptions { maxsize: 512, ttl: None }),
        (PIPELINE_BY_ID, CacheOptions { maxsize: 1024, ttl: None }),
        (PIPELINE_BY_TOPIC_ID, CacheOptions { maxsize: 512, ttl: None }),
        (DATA_SOURCE_BY_ID, CacheOptions { maxsize: 64, ttl: None }),
        (DATA_STORAGE_BUILDER_BY_ID, CacheOptions { maxsize: 64, ttl: None }),
        (EXTERNAL_WRITER_BY_ID, CacheOptions { maxsize: 16, ttl: None }),
        (TENANT_BY_ID, CacheOptions { maxsize: 32, ttl: None }),
        (KEY_STORE_BY_TYPE, CacheOptions { maxsize: 32, ttl: None }),
    ]
}

enum ManagerEntry {
    Pending(CacheOptions),
    Bound(Arc<dyn CacheHandle>),
}

impl ManagerEntry {
    fn options(&self) -> CacheOptions {
        match self {
            Self::Pending(options) => options.clone(),
            Self::Bound(handle) => handle.options(),
        }
    }
}

pub struct CacheManager {
    entries: RwLock<HashMap<String, ManagerEntry>>,
}

impl Default for CacheManager {
    fn default() -> Self {
        Self::new()
    }
}

impl CacheManager {
    pub fn new() -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
        }
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, HashMap<String, ManagerEntry>> {
        self.entries.read().expect("cache manager lock poisoned")
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, HashMap<String, ManagerEntry>> {
        self.entries.write().expect("cache manager lock poisoned")
    }

    /// Replaces all named cache definitions with pending configurations.
    pub fn setup_definitions(&self, definitions: &[(&str, CacheOptions)]) {
        let mut entries = self.write();
        entries.clear();
        for (name, options) in definitions {
            entries.insert((*name).to_string(), ManagerEntry::Pending(options.clone()));
        }
    }

    pub fn define(&self, name: impl Into<String>, options: CacheOptions) {
        self.write()
            .insert(name.into(), ManagerEntry::Pending(options));
    }

    /// Configures an existing cache or creates a pending cache definition.
    pub fn configure(&self, name: &str, patch: CacheOptionsPatch) -> Result<(), CacheError> {
        let mut entries = self.write();
        match entries.get_mut(name) {
            Some(ManagerEntry::Pending(options)) => patch.apply_to(options),
            Some(ManagerEntry::Bound(handle)) => handle.configure(&patch),
            None => {
                let mut options = CacheOptions::default();
                patch.apply_to(&mut options);
                entries.insert(name.to_string(), ManagerEntry::Pending(options));
            }
        }
        Ok(())
    }

    pub fn register<K, V>(&self, name: impl Into<String>, cache: Arc<Cache<K, V>>)
    where
        K: Clone + Eq + Hash + Send + Sync + 'static,
        V: Clone + Send + Sync + 'static,
    {
        let handle: Arc<dyn CacheHandle> = cache;
        self.write()
            .insert(name.into(), ManagerEntry::Bound(handle));
    }

    pub fn get_typed<K, V>(&self, name: &str) -> Result<Arc<Cache<K, V>>, CacheError>
    where
        K: Clone + Eq + Hash + Send + Sync + 'static,
        V: Clone + Send + Sync + 'static,
    {
        let mut entries = self.write();
        let entry = entries
            .remove(name)
            .ok_or_else(|| CacheError::NotFound(name.to_string()))?;
        match entry {
            ManagerEntry::Bound(handle) => {
                let typed = handle
                    .clone()
                    .as_any()
                    .downcast::<Cache<K, V>>()
                    .map_err(|_| CacheError::TypeMismatch(name.to_string()));
                entries.insert(name.to_string(), ManagerEntry::Bound(handle));
                typed
            }
            ManagerEntry::Pending(options) => {
                let cache = Arc::new(Cache::new(options));
                let handle: Arc<dyn CacheHandle> = cache.clone();
                entries.insert(name.to_string(), ManagerEntry::Bound(handle));
                Ok(cache)
            }
        }
    }

    pub fn options(&self, name: &str) -> Result<CacheOptions, CacheError> {
        self.read()
            .get(name)
            .map(ManagerEntry::options)
            .ok_or_else(|| CacheError::NotFound(name.to_string()))
    }

    pub fn contains(&self, name: &str) -> bool {
        self.read().contains_key(name)
    }

    pub fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.read().keys().cloned().collect();
        names.sort();
        names
    }

    pub fn clear_all(&self) {
        for entry in self.read().values() {
            if let ManagerEntry::Bound(handle) = entry {
                handle.clear();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn default_definitions_and_options_match_upstream_table() {
        let definitions = default_cache_options();
        assert_eq!(definitions.len(), 11);
        let by_name: HashMap<&str, usize> = definitions
            .iter()
            .map(|(name, options)| (*name, options.maxsize))
            .collect();
        assert_eq!(by_name.get(TOPIC_BY_ID), Some(&512));
        assert_eq!(by_name.get(TOPIC_BY_TENANT_AND_NAME), Some(&512));
        assert_eq!(by_name.get(TOPIC_SCHEMA_BY_ID), Some(&512));
        assert_eq!(by_name.get(TOPIC_ENTITY_HELPER_BY_ID), Some(&512));
        assert_eq!(by_name.get(PIPELINE_BY_ID), Some(&1024));
        assert_eq!(by_name.get(PIPELINE_BY_TOPIC_ID), Some(&512));
        assert_eq!(by_name.get(DATA_SOURCE_BY_ID), Some(&64));
        assert_eq!(by_name.get(DATA_STORAGE_BUILDER_BY_ID), Some(&64));
        assert_eq!(by_name.get(EXTERNAL_WRITER_BY_ID), Some(&16));
        assert_eq!(by_name.get(TENANT_BY_ID), Some(&32));
        assert_eq!(by_name.get(KEY_STORE_BY_TYPE), Some(&32));
        assert!(definitions.iter().all(|(_, options)| options.ttl.is_none()));

        let manager = CacheManager::default();
        manager.setup_definitions(&definitions);
        assert_eq!(manager.names().len(), 11);
        assert!(manager.contains(TOPIC_BY_ID));
        assert_eq!(manager.options(TOPIC_BY_ID).unwrap().maxsize, 512);
        assert_eq!(
            manager.options("missing").unwrap_err(),
            CacheError::NotFound("missing".to_string())
        );
        assert_eq!(manager.clear_all(), ());
    }

    #[test]
    fn pending_caches_bind_lazily_by_type_and_reject_mismatches() {
        let manager = CacheManager::new();
        manager.setup_definitions(&default_cache_options());
        let typed: Arc<Cache<String, i32>> = manager.get_typed(PIPELINE_BY_ID).unwrap();
        typed.set("a".to_string(), 1);
        let again = manager.get_typed::<String, i32>(PIPELINE_BY_ID).unwrap();
        assert!(Arc::ptr_eq(&typed, &again));
        assert_eq!(again.get(&"a".to_string()), Some(1));

        let mismatch = manager.get_typed::<String, String>(PIPELINE_BY_ID).err().unwrap();
        assert_eq!(mismatch, CacheError::TypeMismatch(PIPELINE_BY_ID.to_string()));
        assert!(manager.contains(PIPELINE_BY_ID));
        assert_eq!(manager.options(PIPELINE_BY_ID).unwrap().maxsize, 1024);

        let missing = manager.get_typed::<String, i32>("missing").err().unwrap();
        assert_eq!(missing, CacheError::NotFound("missing".to_string()));
    }

    #[test]
    fn configure_updates_pending_and_bound_caches_and_creates_missing() {
        let manager = CacheManager::new();
        manager.define("PENDING", CacheOptions { maxsize: 5, ttl: None });
        manager
            .configure(
                "PENDING",
                CacheOptionsPatch {
                    maxsize: Some(7),
                    ttl: Some(Duration::from_secs(3)),
                },
            )
            .unwrap();
        assert_eq!(manager.options("PENDING").unwrap().maxsize, 7);
        assert_eq!(manager.options("PENDING").unwrap().ttl, Some(Duration::from_secs(3)));

        manager
            .configure(
                "CREATED",
                CacheOptionsPatch {
                    maxsize: Some(2),
                    ttl: None,
                },
            )
            .unwrap();
        assert_eq!(manager.options("CREATED").unwrap().maxsize, 2);

        manager
            .configure(
                "CREATED",
                CacheOptionsPatch {
                    maxsize: Some(4),
                    ttl: None,
                },
            )
            .unwrap();
        let bound = manager.get_typed::<String, i32>("CREATED").unwrap();
        assert_eq!(bound.options().maxsize, 4);
        manager
            .configure(
                "CREATED",
                CacheOptionsPatch {
                    maxsize: Some(9),
                    ttl: None,
                },
            )
            .unwrap();
        assert_eq!(manager.options("CREATED").unwrap().maxsize, 9);
        bound.set("k".into(), 1);
        manager.clear_all();
        assert_eq!(bound.len(), 0);
    }

    #[test]
    fn register_replaces_definitions_and_clear_all_ignores_pending() {
        let manager = CacheManager::new();
        manager.define("EXTRA", CacheOptions::default());
        let cache = Arc::new(Cache::<String, i32>::new(CacheOptions {
            maxsize: 3,
            ttl: None,
        }));
        cache.set("a".into(), 1);
        manager.register("EXTRA", cache.clone());
        assert_eq!(manager.options("EXTRA").unwrap().maxsize, 3);
        assert_eq!(manager.get_typed::<String, i32>("EXTRA").unwrap().len(), 1);
        manager.clear_all();
        assert!(cache.is_empty());
        manager.configure("PENDING_ONLY", CacheOptionsPatch::default()).unwrap();
        manager.clear_all();
        assert_eq!(manager.names(), vec!["EXTRA".to_string(), "PENDING_ONLY".to_string()]);
    }
}
