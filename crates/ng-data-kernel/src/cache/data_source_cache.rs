use ng_model::{DataSource, DataSourceId};

use crate::cache::internal_cache::InternalCache;
use crate::storage_resolver::ResolvedStorage;

/// Data source caches: data source by id and resolved storage builder by data source id.
pub struct DataSourceCache {
    by_id: InternalCache<DataSourceId, DataSource>,
    builder_by_id: InternalCache<DataSourceId, ResolvedStorage>,
}

impl DataSourceCache {
    pub fn from_caches(
        by_id: InternalCache<DataSourceId, DataSource>,
        builder_by_id: InternalCache<DataSourceId, ResolvedStorage>,
    ) -> Self {
        Self {
            by_id,
            builder_by_id,
        }
    }

    pub fn put(&self, data_source: &DataSource) -> Option<DataSource> {
        let existing = self
            .by_id
            .put(data_source.data_source_id.clone(), data_source.clone());
        if existing.is_some() {
            self.builder_by_id.remove(&data_source.data_source_id);
        }
        existing
    }

    pub fn put_builder(
        &self,
        data_source_id: &DataSourceId,
        builder: ResolvedStorage,
    ) -> Option<ResolvedStorage> {
        self.builder_by_id.put(data_source_id.clone(), builder)
    }

    pub fn get(&self, data_source_id: &DataSourceId) -> Option<DataSource> {
        self.by_id.get(data_source_id)
    }

    pub fn get_builder(&self, data_source_id: &DataSourceId) -> Option<ResolvedStorage> {
        self.builder_by_id.get(data_source_id)
    }

    pub fn remove(&self, data_source_id: &DataSourceId) -> Option<DataSource> {
        let data_source = self.by_id.remove(data_source_id);
        self.builder_by_id.remove(data_source_id);
        data_source
    }

    pub fn all(&self) -> Vec<DataSource> {
        self.by_id.values()
    }

    pub fn clear(&self) {
        self.by_id.clear();
        self.builder_by_id.clear();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ng_backend::memory::MemoryStorage;

    use super::*;
    use crate::cache::service::CacheService;
    use crate::config::CacheSettings;

    fn data_source(id: &str, name: &str) -> DataSource {
        DataSource {
            data_source_id: DataSourceId::new(id),
            name: Some(name.to_string()),
            ..DataSource::default()
        }
    }

    fn resolved(namespace: &str) -> ResolvedStorage {
        ResolvedStorage {
            storage: Arc::new(MemoryStorage::new()),
            namespace: Some(namespace.to_string()),
        }
    }

    #[test]
    fn put_replace_remove_and_clear_cover_data_source_cache() {
        let service = CacheService::new(&CacheSettings::default());
        let cache = service.data_source();
        let id = DataSourceId::new("ds-1");
        let first = data_source("ds-1", "first");
        assert!(cache.put(&first).is_none());
        assert_eq!(cache.get(&id).unwrap().name.as_deref(), Some("first"));
        assert_eq!(cache.all().len(), 1);

        assert!(cache.put_builder(&id, resolved("public")).is_none());
        assert_eq!(
            cache.get_builder(&id).unwrap().namespace.as_deref(),
            Some("public")
        );
        let replacement = resolved("other");
        cache.put_builder(&id, replacement);
        assert_eq!(
            cache.get_builder(&id).unwrap().namespace.as_deref(),
            Some("other")
        );

        // Replacing an existing data source invalidates its builder.
        let second = data_source("ds-1", "second");
        let previous = cache.put(&second).unwrap();
        assert_eq!(previous.name.as_deref(), Some("first"));
        assert!(cache.get_builder(&id).is_none());

        cache.put_builder(&id, resolved("public"));
        let removed = cache.remove(&id).unwrap();
        assert_eq!(removed.name.as_deref(), Some("second"));
        assert!(cache.get(&id).is_none());
        assert!(cache.get_builder(&id).is_none());

        cache.put(&second);
        assert!(cache.put_builder(&id, resolved("public")).is_none());
        cache.clear();
        assert!(cache.all().is_empty());
        assert!(cache.get_builder(&id).is_none());
    }

    #[test]
    fn disabled_data_source_cache_is_noop() {
        let service = CacheService::new(&CacheSettings {
            enabled: false,
            ..CacheSettings::default()
        });
        let cache = service.data_source();
        let id = DataSourceId::new("ds-1");
        assert!(cache.put(&data_source("ds-1", "first")).is_none());
        assert!(cache.get(&id).is_none());
        assert!(cache.put_builder(&id, resolved("public")).is_none());
        assert!(cache.get_builder(&id).is_none());
        assert!(cache.remove(&id).is_none());
        assert!(cache.all().is_empty());
        cache.clear();
    }
}
