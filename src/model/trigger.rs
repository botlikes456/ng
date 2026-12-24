use serde::{Deserialize, Serialize};

use super::ids::TenantId;
use super::pipeline::PipelineTriggerType;
use super::value::Row;

pub type TraceId = String;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicTrigger {
    #[serde(default)]
    pub previous: Option<Row>,
    #[serde(default)]
    pub current: Option<Row>,
    #[serde(default = "default_trigger_type")]
    pub trigger_type: PipelineTriggerType,
    #[serde(default = "default_internal_data_id")]
    pub internal_data_id: i64,
}

fn default_trigger_type() -> PipelineTriggerType {
    PipelineTriggerType::Insert
}

fn default_internal_data_id() -> i64 {
    -1
}

impl TopicTrigger {
    pub fn insert(current: Row, internal_data_id: i64) -> Self {
        Self {
            previous: None,
            current: Some(current),
            trigger_type: PipelineTriggerType::Insert,
            internal_data_id,
        }
    }

    pub fn merge(previous: Row, current: Row, internal_data_id: i64) -> Self {
        Self {
            previous: Some(previous),
            current: Some(current),
            trigger_type: PipelineTriggerType::Merge,
            internal_data_id,
        }
    }

    pub fn delete(previous: Row, internal_data_id: i64) -> Self {
        Self {
            previous: Some(previous),
            current: None,
            trigger_type: PipelineTriggerType::Delete,
            internal_data_id,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineTriggerData {
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub data: Option<Row>,
    #[serde(default)]
    pub trigger_type: PipelineTriggerType,
    #[serde(default)]
    pub tenant_id: Option<TenantId>,
    #[serde(default)]
    pub trace_id: Option<TraceId>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineTriggerDataWithPat {
    #[serde(flatten)]
    pub trigger: PipelineTriggerData,
    #[serde(default)]
    pub pat: Option<String>,
}

fn default_received() -> bool {
    true
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineTriggerResult {
    #[serde(default = "default_received")]
    pub received: bool,
    #[serde(default)]
    pub trace_id: Option<TraceId>,
    #[serde(default)]
    pub internal_data_id: String,
    #[serde(default)]
    pub log_id: Option<String>,
}

impl Default for PipelineTriggerResult {
    fn default() -> Self {
        Self {
            received: true,
            trace_id: None,
            internal_data_id: String::new(),
            log_id: None,
        }
    }
}
