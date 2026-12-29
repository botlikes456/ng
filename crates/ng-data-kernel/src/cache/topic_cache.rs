use ng_model::{TenantId, Topic, TopicId};

use crate::cache::internal_cache::InternalCache;
use crate::error::DataError;
use crate::pipeline_cache::PipelineByTopicCache;
use crate::topic_schema::TopicSchema;

/// Topic caches: by id, by `{tenantId}-{name}`, schema by id, plus topic invalidation of
/// the pipeline-by-topic cache.
pub struct TopicCache {
    by_id: InternalCache<TopicId, Topic>,
    by_tenant_and_name: InternalCache<String, Topic>,
    schema_by_id: InternalCache<TopicId, TopicSchema>,
    pipeline_by_topic: PipelineByTopicCache,
}

impl TopicCache {
    pub fn from_caches(
        by_id: InternalCache<TopicId, Topic>,
        by_tenant_and_name: InternalCache<String, Topic>,
        schema_by_id: InternalCache<TopicId, TopicSchema>,
        pipeline_by_topic: PipelineByTopicCache,
    ) -> Self {
        Self {
            by_id,
            by_tenant_and_name,
            schema_by_id,
            pipeline_by_topic,
        }
    }

    pub fn to_tenant_and_name_key(name: &str, tenant_id: &TenantId) -> String {
        format!("{tenant_id}-{name}")
    }

    pub fn put(&self, topic: &Topic) -> Result<Option<Topic>, DataError> {
        let schema = TopicSchema::new(topic.clone())?;
        let existing = self.by_id.put(topic.topic_id.clone(), topic.clone());
        self.by_tenant_and_name.put(
            Self::to_tenant_and_name_key(&topic.name, &topic.tenant_id),
            topic.clone(),
        );
        self.schema_by_id.put(topic.topic_id.clone(), schema);
        Ok(existing)
    }

    pub fn get(&self, topic_id: &TopicId) -> Option<Topic> {
        self.by_id.get(topic_id)
    }

    pub fn get_schema(&self, topic_id: &TopicId) -> Option<TopicSchema> {
        self.schema_by_id.get(topic_id)
    }

    pub fn get_by_name(&self, name: &str, tenant_id: &TenantId) -> Option<Topic> {
        self.by_tenant_and_name
            .get(&Self::to_tenant_and_name_key(name, tenant_id))
    }

    pub fn remove(&self, topic_id: &TopicId) -> Option<Topic> {
        let existing = self.by_id.remove(topic_id);
        if let Some(existing) = &existing {
            self.pipeline_by_topic.remove(topic_id);
            self.by_tenant_and_name.remove(&Self::to_tenant_and_name_key(
                &existing.name,
                &existing.tenant_id,
            ));
        }
        self.schema_by_id.remove(topic_id);
        existing
    }

    pub fn all(&self) -> Vec<Topic> {
        self.by_id.values()
    }

    pub fn clear(&self) {
        self.by_id.clear();
        self.by_tenant_and_name.clear();
        self.schema_by_id.clear();
        self.pipeline_by_topic.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::manager::{CacheManager, default_cache_options};
    use crate::config::CacheSettings;
    use crate::cache::service::CacheService;

    fn topic(id: &str, name: &str, tenant: &str) -> Topic {
        Topic {
            topic_id: TopicId::new(id),
            name: name.to_string(),
            tenant_id: TenantId::new(tenant),
            ..Topic::default()
        }
    }

    #[test]
    fn put_get_remove_and_clear_cover_topic_cache() {
        let service = CacheService::new(&CacheSettings::default());
        let cache = service.topic();
        let item = topic("t1", "orders", "tenant-1");
        assert_eq!(
            TopicCache::to_tenant_and_name_key("orders", &TenantId::new("tenant-1")),
            "tenant-1-orders"
        );
        assert_eq!(cache.put(&item).unwrap(), None);
        assert_eq!(cache.get(&item.topic_id).unwrap().name, "orders");
        assert_eq!(
            cache
                .get_by_name("orders", &TenantId::new("tenant-1"))
                .unwrap()
                .topic_id,
            item.topic_id
        );
        assert!(cache.get_schema(&item.topic_id).is_some());
        assert_eq!(cache.all().len(), 1);

        service
            .pipelines_by_topic()
            .put(item.topic_id.clone(), vec![ng_model::Pipeline::default()]);
        assert!(cache.remove(&TopicId::new("missing")).is_none());
        let removed = cache.remove(&item.topic_id).unwrap();
        assert_eq!(removed.name, "orders");
        assert!(cache.get(&item.topic_id).is_none());
        assert!(cache.get_schema(&item.topic_id).is_none());
        assert!(cache
            .get_by_name("orders", &TenantId::new("tenant-1"))
            .is_none());
        assert!(service.pipelines_by_topic().get(&item.topic_id).is_none());

        cache.put(&item).unwrap();
        service
            .pipelines_by_topic()
            .put(item.topic_id.clone(), vec![]);
        cache.clear();
        assert!(cache.all().is_empty());
        assert!(service.pipelines_by_topic().get(&item.topic_id).is_none());
    }

    #[test]
    fn invalid_topic_does_not_mutate_caches() {
        let service = CacheService::new(&CacheSettings::default());
        let cache = service.topic();
        let invalid = topic("bad", "   ", "tenant-1");
        let error = cache.put(&invalid).unwrap_err();
        assert!(error.to_string().contains("topic name cannot be blank"));
        assert!(cache.get(&invalid.topic_id).is_none());
        assert!(cache.get_schema(&invalid.topic_id).is_none());
    }

    #[test]
    fn disabled_cache_service_topic_is_noop() {
        let settings = CacheSettings {
            enabled: false,
            ..CacheSettings::default()
        };
        let service = CacheService::new(&settings);
        let cache = service.topic();
        let item = topic("t1", "orders", "tenant-1");
        assert_eq!(cache.put(&item).unwrap(), None);
        assert!(cache.get(&item.topic_id).is_none());
        assert!(cache.get_by_name("orders", &TenantId::new("tenant-1")).is_none());
        assert!(cache.get_schema(&item.topic_id).is_none());
        assert!(cache.all().is_empty());
        cache.clear();
    }

    #[test]
    fn cache_manager_default_options_are_defined_for_all_caches() {
        let manager = CacheManager::new();
        manager.setup_definitions(&default_cache_options());
        assert_eq!(manager.names().len(), 11);
    }
}
