use std::hash::Hash;
use std::sync::Arc;

use super::fifo::Cache;

/// Cache wrapper that becomes a no-op when caching is disabled.
pub struct InternalCache<K, V> {
    cache: Option<Arc<Cache<K, V>>>,
}

impl<K, V> Clone for InternalCache<K, V> {
    fn clone(&self) -> Self {
        Self {
            cache: self.cache.clone(),
        }
    }
}

impl<K, V> InternalCache<K, V>
where
    K: Clone + Eq + Hash,
    V: Clone,
{
    pub fn disabled() -> Self {
        Self { cache: None }
    }

    pub fn enabled(cache: Arc<Cache<K, V>>) -> Self {
        Self { cache: Some(cache) }
    }

    pub fn from_option(cache: Option<Arc<Cache<K, V>>>) -> Self {
        Self { cache }
    }

    pub fn is_enabled(&self) -> bool {
        self.cache.is_some()
    }

    pub fn put(&self, key: K, value: V) -> Option<V> {
        let cache = self.cache.as_ref()?;
        let existing = cache.get(&key);
        cache.set(key, value);
        existing
    }

    pub fn get(&self, key: &K) -> Option<V> {
        self.cache.as_ref()?.get(key)
    }

    pub fn remove(&self, key: &K) -> Option<V> {
        let cache = self.cache.as_ref()?;
        let existing = cache.get(key);
        cache.remove(key);
        existing
    }

    pub fn keys(&self) -> Vec<K> {
        match self.cache.as_ref() {
            Some(cache) => cache.keys(),
            None => Vec::new(),
        }
    }

    pub fn values(&self) -> Vec<V> {
        match self.cache.as_ref() {
            Some(cache) => cache.values(),
            None => Vec::new(),
        }
    }

    pub fn clear(&self) {
        if let Some(cache) = self.cache.as_ref() {
            cache.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::fifo::CacheOptions;

    #[test]
    fn enabled_cache_delegates_all_operations() {
        let cache = Arc::new(Cache::new(CacheOptions {
            maxsize: 10,
            ttl: None,
        }));
        let wrapper = InternalCache::enabled(cache);
        assert!(wrapper.is_enabled());
        assert_eq!(wrapper.get(&"a".to_string()), None);
        assert_eq!(wrapper.put("a".into(), 1), None);
        assert_eq!(wrapper.put("a".into(), 2), Some(1));
        assert_eq!(wrapper.get(&"a".to_string()), Some(2));
        assert_eq!(wrapper.keys(), vec!["a".to_string()]);
        assert_eq!(wrapper.values(), vec![2]);
        assert_eq!(wrapper.remove(&"a".to_string()), Some(2));
        assert_eq!(wrapper.remove(&"a".to_string()), None);
        wrapper.put("b".into(), 3);
        wrapper.clear();
        assert!(wrapper.values().is_empty());
        let from_option: InternalCache<String, i32> =
            InternalCache::from_option(Some(Arc::new(Cache::new(CacheOptions {
                maxsize: 1,
                ttl: None,
            }))));
        assert!(from_option.is_enabled());
    }

    #[test]
    fn disabled_cache_is_noop() {
        let wrapper: InternalCache<String, i32> = InternalCache::disabled();
        assert!(!wrapper.is_enabled());
        assert_eq!(wrapper.put("a".into(), 1), None);
        assert_eq!(wrapper.get(&"a".to_string()), None);
        assert_eq!(wrapper.remove(&"a".to_string()), None);
        assert!(wrapper.keys().is_empty());
        assert!(wrapper.values().is_empty());
        wrapper.clear();
        let none: Option<Arc<Cache<String, i32>>> = None;
        assert!(!InternalCache::from_option(none).is_enabled());
    }
}
