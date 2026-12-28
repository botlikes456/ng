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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::Value;
    use serde_json::json;

    fn sample_row() -> Row {
        let mut row = Row::new();
        row.insert("id".to_string(), Value::Int(1));
        row
    }

    #[test]
    fn topic_trigger_constructors_and_serde_defaults() {
        let default_trigger: TopicTrigger = serde_json::from_value(json!({})).unwrap();
        assert_eq!(default_trigger.previous, None);
        assert_eq!(default_trigger.current, None);
        assert_eq!(default_trigger.trigger_type, PipelineTriggerType::Insert);
        assert_eq!(default_trigger.internal_data_id, -1);

        let inserted = TopicTrigger::insert(sample_row(), 7);
        assert_eq!(inserted.previous, None);
        assert_eq!(inserted.current, Some(sample_row()));
        assert_eq!(inserted.trigger_type, PipelineTriggerType::Insert);
        assert_eq!(inserted.internal_data_id, 7);

        let merged = TopicTrigger::merge(sample_row(), sample_row(), 8);
        assert_eq!(merged.previous, Some(sample_row()));
        assert_eq!(merged.current, Some(sample_row()));
        assert_eq!(merged.trigger_type, PipelineTriggerType::Merge);
        assert_eq!(merged.internal_data_id, 8);

        let deleted = TopicTrigger::delete(sample_row(), 9);
        assert_eq!(deleted.previous, Some(sample_row()));
        assert_eq!(deleted.current, None);
        assert_eq!(deleted.trigger_type, PipelineTriggerType::Delete);
        assert_eq!(deleted.internal_data_id, 9);

        let encoded = serde_json::to_value(&merged).unwrap();
        assert_eq!(encoded["triggerType"], json!("merge"));
        assert_eq!(encoded["internalDataId"], json!(8));
        assert_eq!(encoded["current"], json!({"id": 1}));
        let decoded: TopicTrigger = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, merged);
    }

    #[test]
    fn pipeline_trigger_data_round_trip_and_flatten() {
        let default_data: PipelineTriggerData = serde_json::from_value(json!({})).unwrap();
        assert_eq!(default_data, PipelineTriggerData::default());
        let data = PipelineTriggerData {
            code: Some("orders".to_string()),
            data: Some(sample_row()),
            trigger_type: PipelineTriggerType::InsertOrMerge,
            tenant_id: Some(TenantId::new("tenant-1")),
            trace_id: Some("trace-1".to_string()),
        };
        let encoded = serde_json::to_value(&data).unwrap();
        assert_eq!(encoded["triggerType"], json!("insert-or-merge"));
        assert_eq!(encoded["tenantId"], json!("tenant-1"));
        assert_eq!(encoded["traceId"], json!("trace-1"));
        let decoded: PipelineTriggerData = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, data);

        let with_pat: PipelineTriggerDataWithPat = serde_json::from_value(json!({
            "code": "orders",
            "data": {"id": 1},
            "triggerType": "merge",
            "tenantId": "tenant-1",
            "traceId": "trace-1",
            "pat": "token"
        }))
        .unwrap();
        assert_eq!(with_pat.pat.as_deref(), Some("token"));
        assert_eq!(with_pat.trigger.code.as_deref(), Some("orders"));
        assert_eq!(with_pat.trigger.data, Some(sample_row()));
        assert_eq!(with_pat.trigger.trigger_type, PipelineTriggerType::Merge);
        let encoded = serde_json::to_value(&with_pat).unwrap();
        assert!(encoded.get("trigger").is_none());
        assert_eq!(encoded["pat"], json!("token"));
        assert_eq!(encoded["code"], json!("orders"));
        let decoded: PipelineTriggerDataWithPat = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, with_pat);

        let default_with_pat: PipelineTriggerDataWithPat =
            serde_json::from_value(json!({})).unwrap();
        assert_eq!(default_with_pat.trigger, PipelineTriggerData::default());
        assert_eq!(default_with_pat.pat, None);
    }

    #[test]
    fn pipeline_trigger_result_defaults_and_round_trip() {
        let default_result = PipelineTriggerResult::default();
        assert!(default_result.received);
        assert_eq!(default_result.trace_id, None);
        assert_eq!(default_result.internal_data_id, "");
        assert_eq!(default_result.log_id, None);
        let parsed: PipelineTriggerResult = serde_json::from_value(json!({})).unwrap();
        assert_eq!(parsed, default_result);

        let result = PipelineTriggerResult {
            received: false,
            trace_id: Some("trace-1".to_string()),
            internal_data_id: "42".to_string(),
            log_id: Some("log-1".to_string()),
        };
        let encoded = serde_json::to_value(&result).unwrap();
        assert_eq!(encoded["internalDataId"], json!("42"));
        assert_eq!(encoded["logId"], json!("log-1"));
        let decoded: PipelineTriggerResult = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, result);
    }
}
