use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use crate::data::TopicService;
use crate::kernel::error::KernelError;
use crate::model::{Pipeline, PipelineId, TopicId};

use super::pipeline::CompiledPipeline;

struct CacheEntry {
    signature: String,
    topic_versions: Vec<(TopicId, i64)>,
    compiled: Arc<CompiledPipeline>,
}

#[derive(Default)]
pub struct CompiledPipelineCache {
    entries: RwLock<HashMap<PipelineId, CacheEntry>>,
}

impl CompiledPipelineCache {
    pub fn new() -> Self {
        Self::default()
    }

    fn signature(pipeline: &Pipeline) -> String {
        serde_json::to_string(pipeline).unwrap_or_default()
    }

    pub async fn get(
        &self,
        pipeline: &Pipeline,
        topics: &TopicService,
    ) -> Result<Option<Arc<CompiledPipeline>>, KernelError> {
        let signature = Self::signature(pipeline);
        let entry = {
            let guard = self
                .entries
                .read()
                .expect("compiled pipeline cache lock poisoned");
            guard.get(&pipeline.pipeline_id).map(|entry| {
                (
                    entry.signature.clone(),
                    entry.topic_versions.clone(),
                    entry.compiled.clone(),
                )
            })
        };
        let Some((cached_signature, topic_versions, compiled)) = entry else {
            return Ok(None);
        };
        if cached_signature != signature {
            self.invalidate(&pipeline.pipeline_id);
            return Ok(None);
        }
        for (topic_id, expected_version) in &topic_versions {
            let topic = topics.find_by_id(topic_id).await?;
            let matches = topic
                .as_ref()
                .map(|topic| topic.version == *expected_version)
                .unwrap_or(false);
            if !matches {
                self.invalidate(&pipeline.pipeline_id);
                return Ok(None);
            }
        }
        Ok(Some(compiled))
    }

    pub fn put(&self, pipeline: &Pipeline, compiled: Arc<CompiledPipeline>) {
        let entry = CacheEntry {
            signature: Self::signature(pipeline),
            topic_versions: compiled.topic_versions.clone(),
            compiled,
        };
        self.entries
            .write()
            .expect("compiled pipeline cache lock poisoned")
            .insert(pipeline.pipeline_id.clone(), entry);
    }

    pub fn invalidate(&self, pipeline_id: &PipelineId) {
        self.entries
            .write()
            .expect("compiled pipeline cache lock poisoned")
            .remove(pipeline_id);
    }

    pub fn clear(&self) {
        self.entries
            .write()
            .expect("compiled pipeline cache lock poisoned")
            .clear();
    }
}
