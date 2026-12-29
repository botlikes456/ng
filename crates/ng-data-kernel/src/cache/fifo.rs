use std::any::Any;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use indexmap::IndexMap;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CacheError {
    #[error("cache[{0}] is not configured")]
    NotFound(String),
    #[error("cache[{0}] is bound to a different key/value type")]
    TypeMismatch(String),
}

/// Injectable time source for TTL handling.
pub trait CacheClock: Send + Sync {
    fn now(&self) -> Instant;
}

#[derive(Clone, Debug, Default)]
pub struct MonotonicClock;

impl CacheClock for MonotonicClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheOptions {
    pub maxsize: usize,
    pub ttl: Option<Duration>,
}

impl Default for CacheOptions {
    fn default() -> Self {
        Self {
            maxsize: 256,
            ttl: None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CacheOptionsPatch {
    pub maxsize: Option<usize>,
    pub ttl: Option<Duration>,
}

impl CacheOptionsPatch {
    pub fn apply_to(&self, options: &mut CacheOptions) {
        if let Some(maxsize) = self.maxsize {
            options.maxsize = maxsize;
        }
        if let Some(ttl) = self.ttl {
            options.ttl = Some(ttl);
        }
    }
}

struct CacheSlot<V> {
    value: V,
    expires_at: Option<Instant>,
}

struct CacheState<K, V> {
    options: CacheOptions,
    entries: IndexMap<K, CacheSlot<V>>,
}

/// Object-safe cache operations needed by the named cache manager.
pub trait CacheHandle: Send + Sync {
    fn configure(&self, patch: &CacheOptionsPatch);
    fn clear(&self);
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool;
    fn options(&self) -> CacheOptions;
    fn as_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;
}

/// FIFO cache with optional maxsize and TTL, mirroring cacheout `Cache` semantics.
pub struct Cache<K, V> {
    clock: Arc<dyn CacheClock>,
    state: Mutex<CacheState<K, V>>,
}

impl<K, V> Cache<K, V>
where
    K: Clone + Eq + Hash,
    V: Clone,
{
    pub fn new(options: CacheOptions) -> Self {
        Self::with_clock(options, Arc::new(MonotonicClock))
    }

    pub fn with_clock(options: CacheOptions, clock: Arc<dyn CacheClock>) -> Self {
        Self {
            clock,
            state: Mutex::new(CacheState {
                options,
                entries: IndexMap::new(),
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, CacheState<K, V>> {
        self.state.lock().expect("cache lock poisoned")
    }

    pub fn options(&self) -> CacheOptions {
        self.lock().options.clone()
    }

    pub fn configure(&self, patch: &CacheOptionsPatch) {
        let mut state = self.lock();
        patch.apply_to(&mut state.options);
    }

    fn evict_expired_locked(state: &mut CacheState<K, V>, now: Instant) -> usize {
        let expired: Vec<K> = state
            .entries
            .iter()
            .filter(|(_, slot)| slot.expires_at.is_some_and(|expires| expires <= now))
            .map(|(key, _)| key.clone())
            .collect();
        let count = expired.len();
        for key in expired {
            state.entries.shift_remove(&key);
        }
        count
    }

    fn evict_locked(&self, state: &mut CacheState<K, V>, now: Instant) -> usize {
        let mut count = Self::evict_expired_locked(state, now);
        while state.options.maxsize > 0 && state.entries.len() >= state.options.maxsize {
            let _ = state.entries.shift_remove_index(0);
            count += 1;
        }
        count
    }

    pub fn set(&self, key: K, value: V) {
        self.set_with_ttl(key, value, None);
    }

    pub fn set_with_ttl(&self, key: K, value: V, ttl: Option<Duration>) {
        let mut state = self.lock();
        let now = self.clock.now();
        if state.entries.contains_key(&key) {
            state.entries.shift_remove(&key);
        } else {
            self.evict_locked(&mut state, now);
        }
        let ttl = ttl.or(state.options.ttl).filter(|ttl| !ttl.is_zero());
        let expires_at = ttl.map(|ttl| now + ttl);
        state.entries.insert(key, CacheSlot { value, expires_at });
    }

    pub fn get(&self, key: &K) -> Option<V> {
        let mut state = self.lock();
        let now = self.clock.now();
        let expired = match state.entries.get(key) {
            Some(slot) => slot.expires_at.is_some_and(|expires| expires <= now),
            None => return None,
        };
        if expired {
            state.entries.shift_remove(key);
            return None;
        }
        state.entries.get(key).map(|slot| slot.value.clone())
    }

    pub fn remove(&self, key: &K) -> Option<V> {
        self.lock()
            .entries
            .shift_remove(key)
            .map(|slot| slot.value)
    }

    pub fn contains(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    pub fn keys(&self) -> Vec<K> {
        self.lock().entries.keys().cloned().collect()
    }

    pub fn values(&self) -> Vec<V> {
        self.lock()
            .entries
            .values()
            .map(|slot| slot.value.clone())
            .collect()
    }

    pub fn all(&self) -> Vec<(K, V)> {
        self.lock()
            .entries
            .iter()
            .map(|(key, slot)| (key.clone(), slot.value.clone()))
            .collect()
    }

    pub fn len(&self) -> usize {
        self.lock().entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn clear(&self) {
        self.lock().entries.clear();
    }

    pub fn evict_expired(&self) -> usize {
        let mut state = self.lock();
        let now = self.clock.now();
        Self::evict_expired_locked(&mut state, now)
    }

    pub fn evict(&self) -> usize {
        let mut state = self.lock();
        let now = self.clock.now();
        self.evict_locked(&mut state, now)
    }
}

impl<K, V> CacheHandle for Cache<K, V>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    fn configure(&self, patch: &CacheOptionsPatch) {
        Cache::configure(self, patch);
    }

    fn clear(&self) {
        Cache::clear(self);
    }

    fn len(&self) -> usize {
        Cache::len(self)
    }

    fn is_empty(&self) -> bool {
        Cache::is_empty(self)
    }

    fn options(&self) -> CacheOptions {
        Cache::options(self)
    }

    fn as_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    struct FakeClock {
        start: Instant,
        offset_ms: AtomicU64,
    }

    impl FakeClock {
        fn new() -> Self {
            Self {
                start: Instant::now(),
                offset_ms: AtomicU64::new(0),
            }
        }

        fn advance(&self, millis: u64) {
            self.offset_ms.fetch_add(millis, Ordering::SeqCst);
        }
    }

    impl CacheClock for FakeClock {
        fn now(&self) -> Instant {
            self.start + Duration::from_millis(self.offset_ms.load(Ordering::SeqCst))
        }
    }

    fn make_cache(maxsize: usize) -> Cache<String, i32> {
        Cache::new(CacheOptions {
            maxsize,
            ttl: None,
        })
    }

    #[test]
    fn options_patch_applies_each_field() {
        let mut options = CacheOptions::default();
        assert_eq!(options.maxsize, 256);
        assert_eq!(options.ttl, None);
        CacheOptionsPatch {
            maxsize: Some(10),
            ttl: Some(Duration::from_secs(5)),
        }
        .apply_to(&mut options);
        assert_eq!(options.maxsize, 10);
        assert_eq!(options.ttl, Some(Duration::from_secs(5)));
        CacheOptionsPatch::default().apply_to(&mut options);
        assert_eq!(options.maxsize, 10);
        assert_eq!(options.ttl, Some(Duration::from_secs(5)));
        let now = MonotonicClock.now();
        assert!(now.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn fifo_eviction_set_refresh_and_unbounded_maxsize() {
        let cache = make_cache(2);
        assert!(cache.is_empty());
        cache.set("a".into(), 1);
        cache.set("b".into(), 2);
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.keys(), vec!["a".to_string(), "b".to_string()]);
        assert_eq!(cache.values(), vec![1, 2]);
        assert_eq!(
            cache.all(),
            vec![("a".to_string(), 1), ("b".to_string(), 2)]
        );

        // get does not refresh order; setting an existing key moves it to newest.
        assert_eq!(cache.get(&"a".to_string()), Some(1));
        cache.set("a".into(), 10);
        assert_eq!(cache.keys(), vec!["b".to_string(), "a".to_string()]);
        cache.set("c".into(), 3);
        assert_eq!(cache.keys(), vec!["a".to_string(), "c".to_string()]);
        assert_eq!(cache.remove(&"a".to_string()), Some(10));
        assert_eq!(cache.remove(&"a".to_string()), None);
        assert!(cache.contains(&"c".to_string()));
        assert!(!cache.contains(&"a".to_string()));

        let unbounded = make_cache(0);
        for index in 0..600 {
            unbounded.set(index.to_string(), index);
        }
        assert_eq!(unbounded.len(), 600);
        assert_eq!(unbounded.evict_expired(), 0);
        let bounded = make_cache(1);
        bounded.set("x".into(), 1);
        assert_eq!(bounded.evict(), 1);
        assert!(bounded.is_empty());
        bounded.set("x".into(), 1);
        bounded.set("y".into(), 2);
        assert_eq!(bounded.keys(), vec!["y".to_string()]);
        bounded.clear();
        assert!(bounded.is_empty());
    }

    #[test]
    fn cache_handle_methods_delegate_to_cache() {
        let inner = Arc::new(make_cache(3));
        let handle: Arc<dyn CacheHandle> = inner.clone();
        assert_eq!(handle.len(), 0);
        assert!(handle.is_empty());
        inner.set("a".into(), 1);
        assert_eq!(handle.len(), 1);
        assert!(!handle.is_empty());
        handle.configure(&CacheOptionsPatch {
            maxsize: Some(5),
            ttl: None,
        });
        assert_eq!(handle.options().maxsize, 5);
        handle.clear();
        assert_eq!(handle.len(), 0);
        assert_eq!(Arc::strong_count(&inner), 2);
    }

    #[test]
    fn configure_changes_options_without_immediate_eviction() {
        let cache = make_cache(5);
        for index in 0..3 {
            cache.set(index.to_string(), index);
        }
        cache.configure(&CacheOptionsPatch {
            maxsize: Some(1),
            ttl: Some(Duration::from_secs(60)),
        });
        assert_eq!(cache.len(), 3);
        assert_eq!(cache.options().maxsize, 1);
        assert_eq!(cache.options().ttl, Some(Duration::from_secs(60)));
        cache.set("3".into(), 3);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.keys(), vec!["3".to_string()]);
    }

    #[test]
    fn ttl_expiry_eviction_and_raw_queries_match_cacheout() {
        let clock = Arc::new(FakeClock::new());
        let cache: Cache<String, i32> = Cache::with_clock(
            CacheOptions {
                maxsize: 4,
                ttl: None,
            },
            clock.clone(),
        );
        cache.set_with_ttl("expired".into(), 1, Some(Duration::from_secs(1)));
        cache.set_with_ttl("zero".into(), 2, Some(Duration::ZERO));
        cache.set("plain".into(), 3);
        clock.advance(1000);
        assert_eq!(cache.keys(), vec!["expired".to_string(), "zero".to_string(), "plain".to_string()]);
        assert_eq!(cache.get(&"expired".to_string()), None);
        assert_eq!(cache.keys(), vec!["zero".to_string(), "plain".to_string()]);
        assert_eq!(cache.get(&"plain".to_string()), Some(3));
        assert_eq!(cache.evict_expired(), 0);

        cache.set_with_ttl("short".into(), 4, Some(Duration::from_secs(2)));
        clock.advance(2000);
        assert_eq!(cache.evict_expired(), 1);
        assert!(!cache.contains(&"short".to_string()));

        let default_ttl: Cache<String, i32> = Cache::with_clock(
            CacheOptions {
                maxsize: 2,
                ttl: Some(Duration::from_secs(1)),
            },
            clock.clone(),
        );
        default_ttl.set_with_ttl("a".into(), 1, None);
        default_ttl.set_with_ttl("b".into(), 2, Some(Duration::from_secs(5)));
        clock.advance(1000);
        assert_eq!(default_ttl.get(&"a".to_string()), None);
        assert_eq!(default_ttl.get(&"b".to_string()), Some(2));

        // Expired entry removal during eviction on insert.
        let evicting: Cache<String, i32> = Cache::with_clock(
            CacheOptions {
                maxsize: 1,
                ttl: None,
            },
            clock.clone(),
        );
        evicting.set_with_ttl("old".into(), 1, Some(Duration::from_secs(1)));
        clock.advance(1000);
        evicting.set("new".into(), 2);
        assert_eq!(evicting.keys(), vec!["new".to_string()]);

        // Evict removes oldest entries while over configured maxsize.
        let shrink = make_cache(3);
        shrink.set("a".into(), 1);
        shrink.set("b".into(), 2);
        shrink.set("c".into(), 3);
        shrink.configure(&CacheOptionsPatch {
            maxsize: Some(1),
            ttl: None,
        });
        assert_eq!(shrink.evict(), 3);
        assert!(shrink.is_empty());

        // Fully expired cache evicts via expired pass.
        let full_expired: Cache<String, i32> = Cache::with_clock(
            CacheOptions {
                maxsize: 1,
                ttl: Some(Duration::from_secs(1)),
            },
            clock.clone(),
        );
        full_expired.set("x".into(), 1);
        clock.advance(1000);
        assert_eq!(full_expired.evict(), 1);
        assert!(full_expired.is_empty());
    }
}
