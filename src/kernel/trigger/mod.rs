use std::sync::{Arc, RwLock, Weak};

use async_trait::async_trait;

use crate::kernel::error::KernelError;
use crate::model::{PipelineId, PipelineTriggerType, Row, TenantId, TopicId};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TopicSelector {
    Id(TopicId),
    Name(String),
}

#[derive(Clone, Debug)]
pub struct TriggerRequest {
    pub topic: TopicSelector,
    pub trigger_type: PipelineTriggerType,
    pub data: Row,
    pub tenant_id: TenantId,
    pub trace_id: Option<String>,
    pub target_pipeline_id: Option<PipelineId>,
}

impl TriggerRequest {
    pub fn insert_by_name(
        code: impl Into<String>,
        data: Row,
        tenant_id: impl Into<TenantId>,
    ) -> Self {
        Self {
            topic: TopicSelector::Name(code.into()),
            trigger_type: PipelineTriggerType::Insert,
            data,
            tenant_id: tenant_id.into(),
            trace_id: None,
            target_pipeline_id: None,
        }
    }

    pub fn by_id(
        topic_id: impl Into<TopicId>,
        trigger_type: PipelineTriggerType,
        data: Row,
        tenant_id: impl Into<TenantId>,
    ) -> Self {
        Self {
            topic: TopicSelector::Id(topic_id.into()),
            trigger_type,
            data,
            tenant_id: tenant_id.into(),
            trace_id: None,
            target_pipeline_id: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TriggerOutcome {
    pub internal_data_id: i64,
    pub trace_id: String,
}

#[async_trait]
pub trait TriggerPort: Send + Sync {
    async fn trigger(&self, request: TriggerRequest) -> Result<TriggerOutcome, KernelError>;
}

/// Late-bound port reference used by the default monitor log sink to avoid a construction cycle.
pub struct TriggerPortSlot {
    port: RwLock<Option<Weak<dyn TriggerPort>>>,
}

impl Default for TriggerPortSlot {
    fn default() -> Self {
        Self::new()
    }
}

impl TriggerPortSlot {
    pub fn new() -> Self {
        Self {
            port: RwLock::new(None),
        }
    }

    pub fn bind(&self, port: Arc<dyn TriggerPort>) {
        *self.port.write().expect("trigger port slot lock poisoned") = Some(Arc::downgrade(&port));
    }
}

#[async_trait]
impl TriggerPort for TriggerPortSlot {
    async fn trigger(&self, request: TriggerRequest) -> Result<TriggerOutcome, KernelError> {
        let port = self
            .port
            .read()
            .expect("trigger port slot lock poisoned")
            .as_ref()
            .and_then(|weak| weak.upgrade())
            .ok_or_else(|| KernelError::runtime("trigger port is not bound"))?;
        port.trigger(request).await
    }
}
