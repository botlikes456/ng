use std::sync::Arc;

use ng_data_kernel::{DataContext, TopicSchema};
use crate::action::TriggeredPipeline;
use ng_model::{Pipeline, PipelineMonitorLog, Row};

#[derive(Clone)]
pub struct PipelineRunContext {
    pub pipeline: Pipeline,
    pub trigger_topic_id: ng_model::TopicId,
    pub trigger_topic_schema: Arc<TopicSchema>,
    pub previous_data: Option<Row>,
    pub current_data: Option<Row>,
    pub data_context: DataContext,
    pub trace_id: String,
    pub data_id: i64,
    pub depth: usize,
}

pub struct PipelineRunOutput {
    pub monitor_log: PipelineMonitorLog,
    pub triggered: Vec<TriggeredPipeline>,
}
