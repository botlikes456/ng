pub mod context;
pub mod engine;
pub mod runner;

use std::sync::Arc;

use ng_data_kernel::{
    DataContext, DataError, PipelineService, StorageResolver, TopicDataService, TopicSchema,
    TopicService,
};
use crate::compile::PipelineCompiler;
use crate::config::KernelConfig;
use crate::error::KernelError;
use crate::writer::ExternalWriterRegistry;

pub use context::{PipelineRunContext, PipelineRunOutput};
pub use engine::Engine;
pub use runner::run_pipeline;

pub struct KernelRuntime {
    pub topics: Arc<TopicService>,
    pub pipelines: Arc<PipelineService>,
    pub resolver: Arc<dyn StorageResolver>,
    pub writers: Arc<ExternalWriterRegistry>,
    pub compiler: Arc<PipelineCompiler>,
    pub config: KernelConfig,
}

impl KernelRuntime {
    pub fn new(
        topics: Arc<TopicService>,
        pipelines: Arc<PipelineService>,
        resolver: Arc<dyn StorageResolver>,
        writers: Arc<ExternalWriterRegistry>,
        config: KernelConfig,
    ) -> Self {
        let compiler = Arc::new(PipelineCompiler::new(
            topics.clone(),
            writers.clone(),
            config.clone(),
        ));
        Self {
            topics,
            pipelines,
            resolver,
            writers,
            compiler,
            config,
        }
    }

    pub async fn topic_data_service(
        &self,
        schema: &Arc<TopicSchema>,
        data_context: &DataContext,
    ) -> Result<TopicDataService, KernelError> {
        let topic = schema.topic();
        let data_source_id = topic.data_source_id.as_ref().ok_or_else(|| {
            KernelError::runtime(format!(
                "Data source is not defined for topic[id={}, name={}]",
                topic.topic_id, topic.name
            ))
        })?;
        let resolved = self
            .resolver
            .resolve(data_source_id)
            .await
            .map_err(|error: DataError| KernelError::from(error))?;
        Ok(TopicDataService::new(
            schema.clone(),
            resolved,
            data_context.clone(),
        ))
    }
}
