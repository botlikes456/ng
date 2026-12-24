mod service;

use std::sync::Arc;

use async_trait::async_trait;

use crate::data::TopicService;
use crate::kernel::config::KernelConfig;
use crate::kernel::error::KernelError;
use crate::kernel::trigger::{TopicSelector, TriggerPort, TriggerPortSlot, TriggerRequest};
use crate::model::{MonitorLogStatus, PipelineMonitorLog, TenantId, TopicKind, row_from_json};

pub use service::PipelineMonitorLogDataService;

#[async_trait]
pub trait MonitorLogSink: Send + Sync {
    async fn emit(&self, log: PipelineMonitorLog, tenant_id: &TenantId) -> Result<(), KernelError>;
}

pub struct NoopMonitorLogSink;

#[async_trait]
impl MonitorLogSink for NoopMonitorLogSink {
    async fn emit(
        &self,
        _log: PipelineMonitorLog,
        _tenant_id: &TenantId,
    ) -> Result<(), KernelError> {
        Ok(())
    }
}

pub struct TopicMonitorLogSink {
    trigger_port: Arc<TriggerPortSlot>,
    topics: Arc<TopicService>,
    config: KernelConfig,
}

impl TopicMonitorLogSink {
    pub fn new(
        trigger_port: Arc<TriggerPortSlot>,
        topics: Arc<TopicService>,
        config: KernelConfig,
    ) -> Self {
        Self {
            trigger_port,
            topics,
            config,
        }
    }
}

#[async_trait]
impl MonitorLogSink for TopicMonitorLogSink {
    async fn emit(&self, log: PipelineMonitorLog, tenant_id: &TenantId) -> Result<(), KernelError> {
        if self.config.monitor_log_error_only && log.status != Some(MonitorLogStatus::Error) {
            return Ok(());
        }
        let Some(topic_id) = log.topic_id.clone() else {
            return Ok(());
        };
        let Some(topic) = self.topics.find_by_id(&topic_id).await? else {
            return Ok(());
        };
        if topic.kind == TopicKind::System {
            return Ok(());
        }
        let Some(schema) = self
            .topics
            .schema_by_name(&self.config.monitor_log_topic_name, tenant_id)
            .await?
        else {
            return Ok(());
        };
        let value = serde_json::to_value(&log).map_err(|error| KernelError::MonitorLog {
            message: error.to_string(),
        })?;
        let Some(data) = row_from_json(&value) else {
            return Err(KernelError::MonitorLog {
                message: "monitor log is not an object".to_string(),
            });
        };
        let request = TriggerRequest {
            topic: TopicSelector::Id(schema.topic().topic_id.clone()),
            trigger_type: crate::model::PipelineTriggerType::Insert,
            data,
            tenant_id: tenant_id.clone(),
            trace_id: log.trace_id.clone(),
            target_pipeline_id: None,
        };
        self.trigger_port.trigger(request).await?;
        Ok(())
    }
}
