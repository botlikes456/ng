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
    pub fn pageable(&self) -> crate::pager::Pageable {
        crate::pager::Pageable::new(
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::Value;
    use chrono::NaiveDate;
    use serde_json::json;

    fn timestamp() -> NaiveDateTime {
        NaiveDate::from_ymd_opt(2026, 1, 2)
            .unwrap()
            .and_hms_opt(3, 4, 5)
            .unwrap()
    }

    fn sample_row() -> Row {
        let mut row = Row::new();
        row.insert("id".to_string(), Value::Int(1));
        row
    }

    #[test]
    fn monitor_log_status_round_trips_and_defaults() {
        assert_eq!(MonitorLogStatus::default(), MonitorLogStatus::Done);
        for (value, name) in [
            (MonitorLogStatus::Done, "DONE"),
            (MonitorLogStatus::Ignored, "IGNORED"),
            (MonitorLogStatus::Error, "ERROR"),
        ] {
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{name}\""));
            let decoded: MonitorLogStatus = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }
    }

    #[test]
    fn monitor_log_models_default_and_round_trip() {
        assert_eq!(StandardMonitorLog::default(), StandardMonitorLog {
            status: None,
            start_time: None,
            spent_in_mills: 0,
            error: None,
        });
        let default_standard: StandardMonitorLog = serde_json::from_value(json!({})).unwrap();
        assert_eq!(default_standard, StandardMonitorLog::default());
        let standard = StandardMonitorLog {
            status: Some(MonitorLogStatus::Done),
            start_time: Some(timestamp()),
            spent_in_mills: 12,
            error: Some("none".to_string()),
        };
        let encoded = serde_json::to_value(&standard).unwrap();
        assert_eq!(encoded["startTime"], json!("2026-01-02T03:04:05"));
        assert_eq!(encoded["spentInMills"], json!(12));
        assert_eq!(
            serde_json::from_value::<StandardMonitorLog>(encoded).unwrap(),
            standard
        );

        let default_conditional: ConditionalMonitorLog =
            serde_json::from_value(json!({})).unwrap();
        assert_eq!(default_conditional, ConditionalMonitorLog::default());
        let conditional = ConditionalMonitorLog {
            status: Some(MonitorLogStatus::Ignored),
            start_time: Some(timestamp()),
            spent_in_mills: 3,
            error: Some("ignored".to_string()),
            prerequisite: Some(false),
            prerequisite_defined_as: Some(json!({"conditional": true})),
        };
        let encoded = serde_json::to_value(&conditional).unwrap();
        assert_eq!(encoded["prerequisiteDefinedAs"], json!({"conditional": true}));
        assert_eq!(
            serde_json::from_value::<ConditionalMonitorLog>(encoded).unwrap(),
            conditional
        );

        let default_action: MonitorLogAction = serde_json::from_value(json!({"type": null})).unwrap();
        assert_eq!(default_action, MonitorLogAction::default());
        let action = MonitorLogAction {
            uid: "uid-1".to_string(),
            action_id: PipelineActionId::new("a-1"),
            action_type: Some(ActionType::InsertRow),
            status: Some(MonitorLogStatus::Done),
            start_time: Some(timestamp()),
            spent_in_mills: 5,
            error: None,
            prerequisite: Some(true),
            prerequisite_defined_as: Some(json!({"cond": true})),
            insert_count: 1,
            update_count: 2,
            delete_count: 3,
            defined_as: Some(json!({"mapping": []})),
            find_by: Some(json!({"a": 1})),
            touched: Some(json!([1, 2])),
        };
        let encoded = serde_json::to_value(&action).unwrap();
        assert_eq!(encoded["actionId"], json!("a-1"));
        assert_eq!(encoded["type"], json!("insert-row"));
        assert_eq!(encoded["insertCount"], json!(1));
        let decoded: MonitorLogAction = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, action);

        let default_unit: MonitorLogUnit = serde_json::from_value(json!({})).unwrap();
        assert_eq!(default_unit, MonitorLogUnit::default());
        let unit = MonitorLogUnit {
            unit_id: PipelineUnitId::new("u-1"),
            name: "unit".to_string(),
            loop_variable_name: Some("item".to_string()),
            loop_variable_value: Some(json!({"x": 1})),
            actions: vec![action.clone()],
            status: Some(MonitorLogStatus::Done),
            start_time: Some(timestamp()),
            spent_in_mills: 7,
            error: None,
            prerequisite: Some(true),
            prerequisite_defined_as: Some(json!({"u": 1})),
        };
        let encoded = serde_json::to_value(&unit).unwrap();
        assert_eq!(encoded["unitId"], json!("u-1"));
        assert_eq!(encoded["loopVariableValue"], json!({"x": 1}));
        let decoded: MonitorLogUnit = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, unit);

        let default_stage: MonitorLogStage = serde_json::from_value(json!({})).unwrap();
        assert_eq!(default_stage, MonitorLogStage::default());
        let stage = MonitorLogStage {
            stage_id: Some(PipelineStageId::new("s-1")),
            name: Some("stage".to_string()),
            units: Some(vec![unit]),
            status: Some(MonitorLogStatus::Error),
            start_time: Some(timestamp()),
            spent_in_mills: 9,
            error: Some("failed".to_string()),
            prerequisite: Some(false),
            prerequisite_defined_as: Some(json!({"s": 1})),
        };
        let encoded = serde_json::to_value(&stage).unwrap();
        assert_eq!(encoded["stageId"], json!("s-1"));
        let decoded: MonitorLogStage = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, stage);

        let default_log: PipelineMonitorLog = serde_json::from_value(json!({})).unwrap();
        assert_eq!(default_log, PipelineMonitorLog::default());
        let log = PipelineMonitorLog {
            uid: Some("log-1".to_string()),
            trace_id: Some("trace-1".to_string()),
            pipeline_id: Some(PipelineId::new("p-1")),
            topic_id: Some(TopicId::new("t-1")),
            data_id: Some(42),
            old_value: Some(sample_row()),
            new_value: Some(sample_row()),
            stages: Some(vec![stage]),
            status: Some(MonitorLogStatus::Done),
            start_time: Some(timestamp()),
            spent_in_mills: 15,
            error: None,
            prerequisite: Some(true),
            prerequisite_defined_as: Some(json!({"log": 1})),
        };
        let encoded = serde_json::to_value(&log).unwrap();
        assert_eq!(encoded["pipelineId"], json!("p-1"));
        assert_eq!(encoded["traceId"], json!("trace-1"));
        assert_eq!(encoded["dataId"], json!(42));
        let decoded: PipelineMonitorLog = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, log);
    }

    #[test]
    fn monitor_log_criteria_defaults_paging_and_round_trip() {
        let default_criteria = PipelineMonitorLogCriteria::default();
        assert_eq!(default_criteria.page_number, 0);
        assert_eq!(default_criteria.page_size, 0);
        let zero_pageable = default_criteria.pageable();
        assert_eq!(zero_pageable.page_number, 1);
        assert_eq!(zero_pageable.page_size, 10);

        let parsed: PipelineMonitorLogCriteria = serde_json::from_value(json!({})).unwrap();
        assert_eq!(parsed.page_number, 1);
        assert_eq!(parsed.page_size, 10);
        let parsed_pageable = parsed.pageable();
        assert_eq!(parsed_pageable.page_number, 1);
        assert_eq!(parsed_pageable.page_size, 10);

        let criteria = PipelineMonitorLogCriteria {
            topic_id: Some(TopicId::new("t-1")),
            pipeline_id: Some(PipelineId::new("p-1")),
            start_date: Some("2026-01-01".to_string()),
            end_date: Some("2026-01-02".to_string()),
            status: Some(MonitorLogStatus::Done),
            trace_id: Some("trace-1".to_string()),
            tenant_id: Some(TenantId::new("tenant-1")),
            page_number: 3,
            page_size: 25,
        };
        let pageable = criteria.pageable();
        assert_eq!(pageable, crate::pager::Pageable::new(3, 25));
        let encoded = serde_json::to_value(&criteria).unwrap();
        assert_eq!(encoded["topicId"], json!("t-1"));
        assert_eq!(encoded["tenantId"], json!("tenant-1"));
        assert_eq!(encoded["pageNumber"], json!(3));
        assert_eq!(encoded["pageSize"], json!(25));
        let decoded: PipelineMonitorLogCriteria = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, criteria);

        let default_stats: MonitorLogStatsCriteria = serde_json::from_value(json!({})).unwrap();
        assert_eq!(default_stats, MonitorLogStatsCriteria::default());
        let stats = MonitorLogStatsCriteria {
            topic_id: Some(TopicId::new("t-1")),
            pipeline_id: Some(PipelineId::new("p-1")),
            start_date: Some("2026-01-01".to_string()),
            end_date: Some("2026-01-02".to_string()),
            tenant_id: Some(TenantId::new("tenant-1")),
            sample_size: Some(50),
        };
        let encoded = serde_json::to_value(&stats).unwrap();
        assert_eq!(encoded["sampleSize"], json!(50));
        assert_eq!(
            serde_json::from_value::<MonitorLogStatsCriteria>(encoded).unwrap(),
            stats
        );

        let default_insight: MonitorLogInsightCriteria = serde_json::from_value(json!({})).unwrap();
        assert_eq!(default_insight, MonitorLogInsightCriteria::default());
        let insight = MonitorLogInsightCriteria {
            topic_id: Some(TopicId::new("t-1")),
            pipeline_id: Some(PipelineId::new("p-1")),
            start_date: Some("2026-01-01".to_string()),
            end_date: Some("2026-01-02".to_string()),
            tenant_id: Some(TenantId::new("tenant-1")),
            sample_size: Some(50),
            slow_count: Some(5),
        };
        let encoded = serde_json::to_value(&insight).unwrap();
        assert_eq!(encoded["slowCount"], json!(5));
        assert_eq!(
            serde_json::from_value::<MonitorLogInsightCriteria>(encoded).unwrap(),
            insight
        );
    }
}
