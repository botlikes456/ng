use std::sync::Arc;

use crate::cache::data_source_cache::DataSourceCache;
use crate::cache::key_store_cache::KeyStoreCache;
use crate::cache::manager::{
    CacheManager, DATA_SOURCE_BY_ID, DATA_STORAGE_BUILDER_BY_ID, KEY_STORE_BY_TYPE,
    PIPELINE_BY_ID, TOPIC_BY_ID, TOPIC_BY_TENANT_AND_NAME, TOPIC_SCHEMA_BY_ID,
    default_cache_options,
};
use crate::cache::topic_cache::TopicCache;
use crate::config::CacheSettings;
use crate::pipeline_cache::{PipelineByTopicCache, PipelineCache, bind_cache};

/// Facade owning the named cache manager and typed domain caches.
pub struct CacheService {
    manager: CacheManager,
    pipeline: Arc<PipelineCache>,
    topic: TopicCache,
    data_source: DataSourceCache,
    key_store: KeyStoreCache,
}

impl Default for CacheService {
    fn default() -> Self {
        Self::new(&CacheSettings::default())
    }
}

impl CacheService {
    pub fn new(settings: &CacheSettings) -> Self {
        let manager = CacheManager::new();
        manager.setup_definitions(&default_cache_options());
        let enabled = settings.enabled;
        let pipeline_by_topic = PipelineByTopicCache::from_manager(&manager, enabled);
        let pipeline = Arc::new(PipelineCache::from_caches(
            bind_cache(&manager, PIPELINE_BY_ID, enabled),
            pipeline_by_topic.clone(),
        ));
        let topic = TopicCache::from_caches(
            bind_cache(&manager, TOPIC_BY_ID, enabled),
            bind_cache(&manager, TOPIC_BY_TENANT_AND_NAME, enabled),
            bind_cache(&manager, TOPIC_SCHEMA_BY_ID, enabled),
            pipeline_by_topic,
        );
        let data_source = DataSourceCache::from_caches(
            bind_cache(&manager, DATA_SOURCE_BY_ID, enabled),
            bind_cache(&manager, DATA_STORAGE_BUILDER_BY_ID, enabled),
        );
        let key_store = KeyStoreCache::from_cache(bind_cache(&manager, KEY_STORE_BY_TYPE, enabled));
        Self {
            manager,
            pipeline,
            topic,
            data_source,
            key_store,
        }
    }

    pub fn manager(&self) -> &CacheManager {
        &self.manager
    }

    pub fn pipeline(&self) -> &PipelineCache {
        self.pipeline.as_ref()
    }

    pub fn pipelines_by_topic(&self) -> &PipelineByTopicCache {
        self.pipeline.by_topic()
    }

    pub(crate) fn pipeline_shared(&self) -> Arc<PipelineCache> {
        Arc::clone(&self.pipeline)
    }

    pub fn topic(&self) -> &TopicCache {
        &self.topic
    }

    pub fn data_source(&self) -> &DataSourceCache {
        &self.data_source
    }

    pub fn key_store(&self) -> &KeyStoreCache {
        &self.key_store
    }

    pub fn clear_all(&self) {
        self.pipeline.clear();
        self.topic.clear();
        self.data_source.clear();
        self.key_store.clear();
        self.manager.clear_all();
    }

}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ng_backend::memory::MemoryStorage;
    use ng_model::{DataSource, DataSourceId, KeyStore, Pipeline, PipelineId, TenantId, Topic, TopicId};
    use ng_storage::Storage;

    use super::*;
    use crate::cache::key_store_cache::KeyStoreLookup;
    use crate::pipeline_service::PipelineService;

    #[test]
    fn cache_service_exposes_named_and_typed_caches() {
        let service = CacheService::default();
        assert_eq!(service.manager().names().len(), 11);
        assert_eq!(
            service.manager().options(PIPELINE_BY_ID).unwrap().maxsize,
            1024
        );
        assert_eq!(
            service
                .manager()
                .options(DATA_SOURCE_BY_ID)
                .unwrap()
                .maxsize,
            64
        );

        let pipeline = Pipeline {
            pipeline_id: PipelineId::new("p1"),
            ..Pipeline::default()
        };
        service.pipeline().put(pipeline.clone());
        assert_eq!(
            service.pipeline().get(&pipeline.pipeline_id).unwrap().pipeline_id,
            pipeline.pipeline_id
        );
        let topic_id = TopicId::new("topic-1");
        service
            .pipelines_by_topic()
            .put(topic_id.clone(), vec![pipeline.clone()]);
        assert_eq!(
            service.pipelines_by_topic().get(&topic_id).unwrap().len(),
            1
        );

        let topic = Topic {
            topic_id: topic_id.clone(),
            name: "orders".to_string(),
            tenant_id: TenantId::new("t1"),
            ..Topic::default()
        };
        service.topic().put(&topic).unwrap();
        assert!(service.topic().get(&topic_id).is_some());

        let data_source = DataSource {
            data_source_id: DataSourceId::new("ds1"),
            ..DataSource::default()
        };
        service.data_source().put(&data_source);
        assert!(service
            .data_source()
            .get(&data_source.data_source_id)
            .is_some());

        let key_store = KeyStore {
            tenant_id: TenantId::new("t1"),
            key_type: "AES".to_string(),
            ..KeyStore::default()
        };
        service.key_store().put(key_store.clone());
        assert_eq!(
            service.key_store().get("AES", &TenantId::new("t1")),
            KeyStoreLookup::Hit(Some(key_store))
        );

        service.clear_all();
        assert!(service.pipeline().get(&pipeline.pipeline_id).is_none());
        assert!(service.pipelines_by_topic().get(&topic_id).is_none());
        assert!(service.topic().get(&topic_id).is_none());
        assert!(service
            .data_source()
            .get(&data_source.data_source_id)
            .is_none());
        assert_eq!(
            service.key_store().get("AES", &TenantId::new("t1")),
            KeyStoreLookup::Miss
        );
    }

    #[test]
    fn pipeline_service_shares_cache_service_pipeline_cache() {
        let service = CacheService::default();
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        let pipeline_service = PipelineService::with_cache_service(storage, &service);
        let pipeline = Pipeline {
            pipeline_id: PipelineId::new("shared"),
            ..Pipeline::default()
        };
        service.pipeline().put(pipeline.clone());
        assert_eq!(
            pipeline_service
                .cache()
                .get(&pipeline.pipeline_id)
                .unwrap()
                .pipeline_id,
            pipeline.pipeline_id
        );
        pipeline_service
            .cache()
            .remove(&pipeline.pipeline_id);
        assert!(service.pipeline().get(&pipeline.pipeline_id).is_none());
    }

    #[test]
    fn disabled_cache_service_has_noop_typed_caches_and_clears_safely() {
        let service = CacheService::new(&CacheSettings {
            enabled: false,
            ..CacheSettings::default()
        });
        assert_eq!(service.manager().names().len(), 11);
        let pipeline = Pipeline {
            pipeline_id: PipelineId::new("p1"),
            ..Pipeline::default()
        };
        assert!(service.pipeline().put(pipeline).is_none());
        assert!(service.pipeline().all().is_empty());
        service.clear_all();
        assert!(service.topic().all().is_empty());
        assert!(service.data_source().all().is_empty());
        assert!(service.key_store().all().is_empty());
    }
}
