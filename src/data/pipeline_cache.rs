use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use crate::model::{Pipeline, PipelineId, TopicId};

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
