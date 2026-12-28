use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use ng_model::{Pipeline, PipelineId, TopicId};

pub trait PipelineCacheListener: Send + Sync {
    fn on_pipeline_added(&self, pipeline: &Pipeline);
    fn on_pipeline_removed(&self, pipeline: &Pipeline);
    fn on_cache_cleared(&self);
}

#[derive(Default)]
pub struct PipelineByTopicCache {
    entries: RwLock<HashMap<TopicId, Vec<Pipeline>>>,
}

impl PipelineByTopicCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, topic_id: &TopicId) -> Option<Vec<Pipeline>> {
        self.entries
            .read()
            .expect("pipeline by-topic cache lock poisoned")
            .get(topic_id)
            .cloned()
    }

    pub fn declare_no_pipelines(&self, topic_id: &TopicId) {
        self.entries
            .write()
            .expect("pipeline by-topic cache lock poisoned")
            .insert(topic_id.clone(), Vec::new());
    }

    pub fn remove(&self, topic_id: &TopicId) {
        self.entries
            .write()
            .expect("pipeline by-topic cache lock poisoned")
            .remove(topic_id);
    }

    pub fn clear(&self) {
        self.entries
            .write()
            .expect("pipeline by-topic cache lock poisoned")
            .clear();
    }

    pub fn put(&self, topic_id: TopicId, pipelines: Vec<Pipeline>) -> Vec<Pipeline> {
        self.entries
            .write()
            .expect("pipeline by-topic cache lock poisoned")
            .insert(topic_id, pipelines.clone())
            .unwrap_or_default()
    }

    pub fn keys(&self) -> Vec<TopicId> {
        self.entries
            .read()
            .expect("pipeline by-topic cache lock poisoned")
            .keys()
            .cloned()
            .collect()
    }
}

pub struct PipelineCache {
    by_id: RwLock<HashMap<PipelineId, Pipeline>>,
    listeners: RwLock<Vec<Arc<dyn PipelineCacheListener>>>,
    by_topic: PipelineByTopicCache,
}

impl Default for PipelineCache {
    fn default() -> Self {
        Self::new()
    }
}

impl PipelineCache {
    pub fn new() -> Self {
        Self {
            by_id: RwLock::new(HashMap::new()),
            listeners: RwLock::new(Vec::new()),
            by_topic: PipelineByTopicCache::new(),
        }
    }

    pub fn by_topic(&self) -> &PipelineByTopicCache {
        &self.by_topic
    }

    pub fn add_cache_listener(&self, listener: Arc<dyn PipelineCacheListener>) {
        let mut listeners = self
            .listeners
            .write()
            .expect("pipeline cache listener lock poisoned");
        if !listeners
            .iter()
            .any(|existing| Arc::ptr_eq(existing, &listener))
        {
            listeners.push(listener);
        }
    }

    pub fn remove_cache_listener(&self, listener: &Arc<dyn PipelineCacheListener>) {
        self.listeners
            .write()
            .expect("pipeline cache listener lock poisoned")
            .retain(|existing| !Arc::ptr_eq(existing, listener));
    }

    fn fire_pipeline_added(&self, pipeline: &Pipeline) {
        let listeners = self
            .listeners
            .read()
            .expect("pipeline cache listener lock poisoned")
            .clone();
        for listener in listeners {
            listener.on_pipeline_added(pipeline);
        }
    }

    fn fire_pipeline_removed(&self, pipeline: &Pipeline) {
        let listeners = self
            .listeners
            .read()
            .expect("pipeline cache listener lock poisoned")
            .clone();
        for listener in listeners {
            listener.on_pipeline_removed(pipeline);
        }
    }

    fn fire_cache_cleared(&self) {
        let listeners = self
            .listeners
            .read()
            .expect("pipeline cache listener lock poisoned")
            .clone();
        for listener in listeners {
            listener.on_cache_cleared();
        }
    }

    pub fn put(&self, pipeline: Pipeline) -> Option<Pipeline> {
        let existing = self
            .by_id
            .write()
            .expect("pipeline cache lock poisoned")
            .insert(pipeline.pipeline_id.clone(), pipeline.clone());
        if let Some(existing) = &existing {
            self.fire_pipeline_removed(existing);
        }
        self.by_topic.remove(&pipeline.topic_id);
        self.fire_pipeline_added(&pipeline);
        existing
    }

    pub fn get(&self, pipeline_id: &PipelineId) -> Option<Pipeline> {
        self.by_id
            .read()
            .expect("pipeline cache lock poisoned")
            .get(pipeline_id)
            .cloned()
    }

    pub fn remove(&self, pipeline_id: &PipelineId) -> Option<Pipeline> {
        let existing = self
            .by_id
            .write()
            .expect("pipeline cache lock poisoned")
            .remove(pipeline_id);
        if let Some(existing) = &existing {
            self.by_topic.remove(&existing.topic_id);
        }
        existing
    }

    pub fn all(&self) -> Vec<Pipeline> {
        self.by_id
            .read()
            .expect("pipeline cache lock poisoned")
            .values()
            .cloned()
            .collect()
    }

    pub fn clear(&self) {
        self.by_id
            .write()
            .expect("pipeline cache lock poisoned")
            .clear();
        self.fire_cache_cleared();
        self.by_topic.clear();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    #[derive(Default)]
    struct RecordingListener {
        events: Mutex<Vec<String>>,
    }

    impl PipelineCacheListener for RecordingListener {
        fn on_pipeline_added(&self, pipeline: &Pipeline) {
            self.events
                .lock()
                .unwrap()
                .push(format!("added:{}", pipeline.pipeline_id));
        }

        fn on_pipeline_removed(&self, pipeline: &Pipeline) {
            self.events
                .lock()
                .unwrap()
                .push(format!("removed:{}", pipeline.pipeline_id));
        }

        fn on_cache_cleared(&self) {
            self.events.lock().unwrap().push("cleared".to_string());
        }
    }

    fn pipeline(id: &str, topic: &str, name: &str) -> Pipeline {
        Pipeline {
            pipeline_id: PipelineId::new(id),
            topic_id: TopicId::new(topic),
            name: name.to_string(),
            ..Pipeline::default()
        }
    }

    #[test]
    fn put_replaces_existing_and_notifies_listeners() {
        let cache = PipelineCache::new();
        let listener = Arc::new(RecordingListener::default());
        cache.add_cache_listener(listener.clone());
        cache.add_cache_listener(listener.clone());
        assert_eq!(listener.events.lock().unwrap().len(), 0);

        let first = pipeline("p1", "topic-a", "first");
        assert!(cache.put(first.clone()).is_none());
        cache
            .by_topic()
            .put(first.topic_id.clone(), vec![first.clone()]);
        assert_eq!(
            cache.by_topic().get(&first.topic_id).unwrap().len(),
            1
        );
        assert_eq!(cache.all().len(), 1);

        let replacement = pipeline("p1", "topic-b", "second");
        cache
            .by_topic()
            .put(replacement.topic_id.clone(), vec![replacement.clone()]);
        let previous = cache.put(replacement.clone()).unwrap();
        assert_eq!(previous.name, "first");
        assert_eq!(cache.get(&replacement.pipeline_id).unwrap().name, "second");
        // put invalidates the by-topic entry for the incoming pipeline's topic.
        assert!(cache.by_topic().get(&replacement.topic_id).is_none());
        let events = listener.events.lock().unwrap().clone();
        assert_eq!(
            events,
            vec![
                "added:p1".to_string(),
                "removed:p1".to_string(),
                "added:p1".to_string()
            ]
        );

        let trait_listener: Arc<dyn PipelineCacheListener> = listener.clone();
        cache.remove_cache_listener(&trait_listener);
        cache.remove_cache_listener(&trait_listener);
        assert!(cache.remove(&replacement.pipeline_id).is_some());
        assert!(cache.remove(&replacement.pipeline_id).is_none());

        cache.clear();
        assert_eq!(
            listener.events.lock().unwrap().last().map(String::as_str),
            Some("added:p1")
        );
        assert!(cache.all().is_empty());
    }

    #[test]
    fn clear_notifies_remaining_listener_once_even_when_empty() {
        let cache = PipelineCache::default();
        let listener = Arc::new(RecordingListener::default());
        cache.add_cache_listener(listener.clone());
        cache.clear();
        assert_eq!(
            listener.events.lock().unwrap().as_slice(),
            ["cleared".to_string()]
        );
        assert!(cache.by_topic().keys().is_empty());
    }

    #[test]
    fn by_topic_cache_tracks_empty_and_replaced_entries() {
        let cache = PipelineCache::new();
        let topic = TopicId::new("topic-x");
        cache.by_topic().declare_no_pipelines(&topic);
        assert!(cache.by_topic().get(&topic).unwrap().is_empty());
        assert_eq!(cache.by_topic().keys(), vec![topic.clone()]);

        let previous = cache
            .by_topic()
            .put(topic.clone(), vec![pipeline("p1", "topic-x", "p1")]);
        assert!(previous.is_empty());
        assert_eq!(cache.by_topic().get(&topic).unwrap().len(), 1);

        let previous = cache
            .by_topic()
            .put(topic.clone(), vec![pipeline("p2", "topic-x", "p2")]);
        assert_eq!(previous.len(), 1);
        assert_eq!(previous[0].pipeline_id.as_str(), "p1");

        cache.by_topic().remove(&topic);
        assert!(cache.by_topic().get(&topic).is_none());
        cache.by_topic().clear();
        assert!(cache.by_topic().keys().is_empty());
    }
}
