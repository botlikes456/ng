use ng_model::{KeyStore, TenantId};

use crate::cache::internal_cache::InternalCache;

#[derive(Clone, Debug, PartialEq)]
pub enum KeyStoreEntry {
    Found(KeyStore),
    Missing,
}

#[derive(Clone, Debug, PartialEq)]
pub enum KeyStoreLookup {
    Miss,
    Hit(Option<KeyStore>),
}

/// Key store cache keyed by `{tenantId}-{keyType}` with a typed missing sentinel.
pub struct KeyStoreCache {
    by_type: InternalCache<String, KeyStoreEntry>,
}

impl KeyStoreCache {
    pub fn from_cache(by_type: InternalCache<String, KeyStoreEntry>) -> Self {
        Self { by_type }
    }

    fn make_key(key_type: &str, tenant_id: &TenantId) -> String {
        format!("{tenant_id}-{key_type}")
    }

    pub fn put(&self, key_store: KeyStore) -> Option<KeyStore> {
        let key = Self::make_key(&key_store.key_type, &key_store.tenant_id);
        match self.by_type.put(key, KeyStoreEntry::Found(key_store)) {
            Some(KeyStoreEntry::Found(existing)) => Some(existing),
            _ => None,
        }
    }

    pub fn declare_not_existing(
        &self,
        key_type: &str,
        tenant_id: &TenantId,
    ) -> Option<KeyStore> {
        match self
            .by_type
            .put(Self::make_key(key_type, tenant_id), KeyStoreEntry::Missing)
        {
            Some(KeyStoreEntry::Found(existing)) => Some(existing),
            _ => None,
        }
    }

    pub fn get(&self, key_type: &str, tenant_id: &TenantId) -> KeyStoreLookup {
        match self.by_type.get(&Self::make_key(key_type, tenant_id)) {
            None => KeyStoreLookup::Miss,
            Some(KeyStoreEntry::Missing) => KeyStoreLookup::Hit(None),
            Some(KeyStoreEntry::Found(key_store)) => KeyStoreLookup::Hit(Some(key_store)),
        }
    }

    pub fn remove(&self, key_type: &str, tenant_id: &TenantId) -> Option<KeyStore> {
        match self.by_type.remove(&Self::make_key(key_type, tenant_id)) {
            Some(KeyStoreEntry::Found(key_store)) => Some(key_store),
            _ => None,
        }
    }

    pub fn all(&self) -> Vec<KeyStore> {
        self.by_type
            .values()
            .into_iter()
            .filter_map(|entry| match entry {
                KeyStoreEntry::Found(key_store) => Some(key_store),
                KeyStoreEntry::Missing => None,
            })
            .collect()
    }

    pub fn clear(&self) {
        self.by_type.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::service::CacheService;
    use crate::config::CacheSettings;

    fn key_store(tenant: &str, key_type: &str, key: &str) -> KeyStore {
        KeyStore {
            tenant_id: TenantId::new(tenant),
            key_type: key_type.to_string(),
            params: Some(serde_json::json!({"key": key})),
            ..KeyStore::default()
        }
    }

    #[test]
    fn put_lookup_missing_sentinel_remove_and_all() {
        let service = CacheService::new(&CacheSettings::default());
        let cache = service.key_store();
        let tenant = TenantId::new("tenant-1");
        assert_eq!(cache.get("AES", &tenant), KeyStoreLookup::Miss);

        let first = key_store("tenant-1", "AES", "one");
        assert_eq!(cache.put(first.clone()), None);
        assert_eq!(
            cache.get("AES", &tenant),
            KeyStoreLookup::Hit(Some(first.clone()))
        );
        let second = key_store("tenant-1", "AES", "two");
        assert_eq!(cache.put(second.clone()), Some(first));
        assert_eq!(cache.all(), vec![second.clone()]);

        assert_eq!(cache.declare_not_existing("AES", &tenant), Some(second));
        assert_eq!(cache.get("AES", &tenant), KeyStoreLookup::Hit(None));
        assert!(cache.all().is_empty());
        assert_eq!(cache.declare_not_existing("AES", &tenant), None);
        assert_eq!(cache.get("AES", &tenant), KeyStoreLookup::Hit(None));
        assert_eq!(cache.remove("AES", &tenant), None);
        assert_eq!(cache.get("AES", &tenant), KeyStoreLookup::Miss);

        let third = key_store("tenant-1", "AES", "three");
        cache.put(third.clone());
        assert_eq!(cache.remove("AES", &tenant), Some(third));
        cache.put(key_store("tenant-1", "AES", "four"));
        cache.clear();
        assert_eq!(cache.get("AES", &tenant), KeyStoreLookup::Miss);
        assert!(cache.all().is_empty());
    }

    #[test]
    fn disabled_key_store_cache_is_noop() {
        let service = CacheService::new(&CacheSettings {
            enabled: false,
            ..CacheSettings::default()
        });
        let cache = service.key_store();
        let tenant = TenantId::new("tenant-1");
        let store = key_store("tenant-1", "AES", "one");
        assert_eq!(cache.put(store), None);
        assert_eq!(cache.get("AES", &tenant), KeyStoreLookup::Miss);
        assert_eq!(cache.declare_not_existing("AES", &tenant), None);
        assert_eq!(cache.get("AES", &tenant), KeyStoreLookup::Miss);
        assert_eq!(cache.remove("AES", &tenant), None);
        assert!(cache.all().is_empty());
        cache.clear();
    }
}
