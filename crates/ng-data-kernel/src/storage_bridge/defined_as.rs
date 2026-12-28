use serde_json::{Value as JsonValue, json};

use ng_model::{ParameterJoint, PipelineAction};

pub fn prerequisite_defined_as(conditional: bool, on: Option<&ParameterJoint>) -> JsonValue {
    json!({
        "conditional": conditional,
        "on": on.map(|joint| serde_json::to_value(joint).unwrap_or(JsonValue::Null)),
    })
}

pub fn action_defined_as(action: &PipelineAction) -> JsonValue {
    serde_json::to_value(action).unwrap_or(JsonValue::Null)
}

pub fn condition_defined_as(condition: &ng_model::ParameterCondition) -> JsonValue {
    serde_json::to_value(condition).unwrap_or(JsonValue::Null)
}
