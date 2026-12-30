mod service;

use std::sync::Arc;

use async_trait::async_trait;

use serde::Serialize;
use ng_data_kernel::TopicService;
use crate::config::KernelConfig;
use crate::error::KernelError;
use crate::trigger::{TopicSelector, TriggerPort, TriggerPortSlot, TriggerRequest};
use ng_model::{MonitorLogStatus, PipelineMonitorLog, TenantId, TopicKind, row_from_json};

pub use service::PipelineMonitorLogDataService;

fn serialize_monitor_log<T: Serialize>(value: &T) -> Result<serde_json::Value, KernelError> {
    serde_json::to_value(value).map_err(|error| KernelError::MonitorLog {
        message: format!("monitor log serialization failed: {error}"),
    })
}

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
        let value = serialize_monitor_log(&log)?;
        let Some(data) = row_from_json(&value) else {
            return Err(KernelError::MonitorLog {
                message: "monitor log is not an object".to_string(),
            });
        };
        let request = TriggerRequest {
            topic: TopicSelector::Id(schema.topic().topic_id.clone()),
            trigger_type: ng_model::PipelineTriggerType::Insert,
            data,
            tenant_id: tenant_id.clone(),
            trace_id: log.trace_id.clone(),
            target_pipeline_id: None,
        };
        self.trigger_port.trigger(request).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FailingSerialize;

    impl Serialize for FailingSerialize {
        fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            Err(serde::ser::Error::custom("boom"))
        }
    }

    #[test]
    fn serialize_monitor_log_reports_serialization_errors() {
        let error = serialize_monitor_log(&FailingSerialize).unwrap_err();
        assert!(error.to_string().contains("serialization failed"));
    }
}
