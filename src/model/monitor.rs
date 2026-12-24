use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use super::ids::{
    PipelineActionId, PipelineId, PipelineStageId, PipelineUnitId, TenantId, TopicId,
};
use super::pipeline::ActionType;
use super::value::Row;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum MonitorLogStatus {
    #[default]
    Done,
    Ignored,
    Error,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StandardMonitorLog {
    #[serde(default)]
    pub status: Option<MonitorLogStatus>,
    #[serde(default)]
    pub start_time: Option<NaiveDateTime>,
    #[serde(default)]
    pub spent_in_mills: i64,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConditionalMonitorLog {
    #[serde(default)]
    pub status: Option<MonitorLogStatus>,
    #[serde(default)]
    pub start_time: Option<NaiveDateTime>,
    #[serde(default)]
    pub spent_in_mills: i64,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub prerequisite: Option<bool>,
    #[serde(default)]
    pub prerequisite_defined_as: Option<JsonValue>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MonitorLogAction {
    #[serde(default)]
    pub uid: String,
    #[serde(default)]
    pub action_id: PipelineActionId,
    #[serde(rename = "type")]
    pub action_type: Option<ActionType>,
    #[serde(default)]
    pub status: Option<MonitorLogStatus>,
    #[serde(default)]
    pub start_time: Option<NaiveDateTime>,
    #[serde(default)]
    pub spent_in_mills: i64,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub prerequisite: Option<bool>,
    #[serde(default)]
    pub prerequisite_defined_as: Option<JsonValue>,
    #[serde(default)]
    pub insert_count: i64,
    #[serde(default)]
    pub update_count: i64,
    #[serde(default)]
    pub delete_count: i64,
    #[serde(default)]
    pub defined_as: Option<JsonValue>,
    #[serde(default)]
    pub find_by: Option<JsonValue>,
    #[serde(default)]
    pub touched: Option<JsonValue>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MonitorLogUnit {
    #[serde(default)]
    pub unit_id: PipelineUnitId,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub loop_variable_name: Option<String>,
    #[serde(default)]
    pub loop_variable_value: Option<JsonValue>,
    #[serde(default)]
    pub actions: Vec<MonitorLogAction>,
    #[serde(default)]
    pub status: Option<MonitorLogStatus>,
    #[serde(default)]
    pub start_time: Option<NaiveDateTime>,
    #[serde(default)]
    pub spent_in_mills: i64,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub prerequisite: Option<bool>,
    #[serde(default)]
    pub prerequisite_defined_as: Option<JsonValue>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MonitorLogStage {
    #[serde(default)]
    pub stage_id: Option<PipelineStageId>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub units: Option<Vec<MonitorLogUnit>>,
    #[serde(default)]
    pub status: Option<MonitorLogStatus>,
    #[serde(default)]
    pub start_time: Option<NaiveDateTime>,
    #[serde(default)]
    pub spent_in_mills: i64,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub prerequisite: Option<bool>,
    #[serde(default)]
    pub prerequisite_defined_as: Option<JsonValue>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineMonitorLog {
    #[serde(default)]
    pub uid: Option<String>,
    #[serde(default)]
    pub trace_id: Option<String>,
    #[serde(default)]
    pub pipeline_id: Option<PipelineId>,
    #[serde(default)]
    pub topic_id: Option<TopicId>,
    #[serde(default)]
    pub data_id: Option<i64>,
    #[serde(default)]
    pub old_value: Option<Row>,
    #[serde(default)]
    pub new_value: Option<Row>,
    #[serde(default)]
    pub stages: Option<Vec<MonitorLogStage>>,
    #[serde(default)]
    pub status: Option<MonitorLogStatus>,
    #[serde(default)]
    pub start_time: Option<NaiveDateTime>,
    #[serde(default)]
    pub spent_in_mills: i64,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub prerequisite: Option<bool>,
    #[serde(default)]
    pub prerequisite_defined_as: Option<JsonValue>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineMonitorLogCriteria {
    #[serde(default)]
    pub topic_id: Option<TopicId>,
    #[serde(default)]
    pub pipeline_id: Option<PipelineId>,
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
    #[serde(default)]
    pub status: Option<MonitorLogStatus>,
    #[serde(default)]
    pub trace_id: Option<String>,
    #[serde(default)]
    pub tenant_id: Option<TenantId>,
    #[serde(default = "default_page_number")]
    pub page_number: u64,
    #[serde(default = "default_page_size")]
    pub page_size: u64,
}

fn default_page_number() -> u64 {
    1
}

fn default_page_size() -> u64 {
    10
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MonitorLogStatsCriteria {
    #[serde(default)]
    pub topic_id: Option<TopicId>,
    #[serde(default)]
    pub pipeline_id: Option<PipelineId>,
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
    #[serde(default)]
    pub tenant_id: Option<TenantId>,
    #[serde(default)]
    pub sample_size: Option<u32>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MonitorLogInsightCriteria {
    #[serde(default)]
    pub topic_id: Option<TopicId>,
    #[serde(default)]
    pub pipeline_id: Option<PipelineId>,
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
    #[serde(default)]
    pub tenant_id: Option<TenantId>,
    #[serde(default)]
    pub sample_size: Option<u32>,
    #[serde(default)]
    pub slow_count: Option<u32>,
}

impl PipelineMonitorLogCriteria {
    pub fn pageable(&self) -> crate::storage::Pageable {
        crate::storage::Pageable::new(
            if self.page_number == 0 {
                1
            } else {
                self.page_number
            },
            if self.page_size == 0 {
                10
            } else {
                self.page_size
            },
        )
    }
}
