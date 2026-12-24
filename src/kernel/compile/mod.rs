pub mod action;
pub mod cache;
pub mod pipeline;

use std::sync::Arc;

use crate::data::TopicService;
use crate::kernel::config::KernelConfig;
use crate::kernel::error::KernelError;
use crate::kernel::writer::ExternalWriterRegistry;
use crate::model::Pipeline;

pub use action::CompiledAction;
pub use cache::CompiledPipelineCache;
pub use pipeline::{
    CompileContext, CompiledPipeline, CompiledStage, CompiledUnit, build_compile_context,
    compile_pipeline, compile_pipeline_with_context,
};

pub struct PipelineCompiler {
    topics: Arc<TopicService>,
    writers: Arc<ExternalWriterRegistry>,
    config: KernelConfig,
    cache: CompiledPipelineCache,
}

impl PipelineCompiler {
    pub fn new(
        topics: Arc<TopicService>,
        writers: Arc<ExternalWriterRegistry>,
        config: KernelConfig,
    ) -> Self {
        Self {
            topics,
            writers,
            config,
            cache: CompiledPipelineCache::new(),
        }
    }

    pub fn cache(&self) -> &CompiledPipelineCache {
        &self.cache
    }

    pub fn config(&self) -> &KernelConfig {
        &self.config
    }

    pub async fn compile(&self, pipeline: &Pipeline) -> Result<Arc<CompiledPipeline>, KernelError> {
        let compiled =
            compile_pipeline(pipeline, &self.topics, self.writers.clone(), &self.config).await?;
        Ok(Arc::new(compiled))
    }

    pub async fn compile_cached(
        &self,
        pipeline: &Pipeline,
    ) -> Result<Arc<CompiledPipeline>, KernelError> {
        if let Some(compiled) = self.cache.get(pipeline, &self.topics).await? {
            return Ok(compiled);
        }
        let compiled = self.compile(pipeline).await?;
        self.cache.put(pipeline, compiled.clone());
        Ok(compiled)
    }
}
