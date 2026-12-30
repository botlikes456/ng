use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::header;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as JsonValue};

use ng_data_kernel::{DataContext, TopicService};
use crate::surface::{ApiError, PipelineSurface};
use ng_model::{Pipeline, PipelineId, TenantId, Topic, TopicKind};

fn bad_request(message: impl Into<String>) -> ApiError {
    ApiError::bad_request(message)
}

fn not_found(message: impl Into<String>) -> ApiError {
    ApiError::not_found(message)
}

#[derive(Clone, Debug, Default)]
pub struct AgentPipelineYaml {
    pub name: String,
    pub source_topic_name: String,
    pub trigger_type: Option<String>,
    pub enabled: Option<bool>,
    pub validated: Option<bool>,
    pub conditional: Option<bool>,
    pub on: Option<JsonValue>,
    pub stages: Option<Vec<JsonValue>>,
}

fn agent_yaml_string(object: &Map<String, JsonValue>, key: &str) -> Result<String, String> {
    match object.get(key) {
        None => Ok(String::new()),
        Some(JsonValue::String(value)) => Ok(value.clone()),
        Some(_) => Err(format!("invalid type for field `{key}`")),
    }
}

fn agent_yaml_optional_string(
    object: &Map<String, JsonValue>,
    key: &str,
) -> Result<Option<String>, String> {
    match object.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(format!("invalid type for field `{key}`")),
    }
}

fn agent_yaml_optional_bool(
    object: &Map<String, JsonValue>,
    key: &str,
) -> Result<Option<bool>, String> {
    match object.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::Bool(value)) => Ok(Some(*value)),
        Some(_) => Err(format!("invalid type for field `{key}`")),
    }
}

fn parse_agent_pipeline_yaml(value: &JsonValue) -> Result<AgentPipelineYaml, String> {
    let Some(object) = value.as_object() else {
        return Err("invalid type: expected a map".to_string());
    };
    let on = match object.get("on") {
        None | Some(JsonValue::Null) => None,
        Some(value) => Some(value.clone()),
    };
    let stages = match object.get("stages") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::Array(items)) => Some(items.clone()),
        Some(_) => return Err("invalid type for field `stages`".to_string()),
    };
    Ok(AgentPipelineYaml {
        name: agent_yaml_string(object, "name")?,
        source_topic_name: agent_yaml_string(object, "sourceTopicName")?,
        trigger_type: agent_yaml_optional_string(object, "type")?,
        enabled: agent_yaml_optional_bool(object, "enabled")?,
        validated: agent_yaml_optional_bool(object, "validated")?,
        conditional: agent_yaml_optional_bool(object, "conditional")?,
        on,
        stages,
    })
}

impl AgentPipelineYaml {
    pub fn to_json_value(&self) -> JsonValue {
        JsonValue::Object(self.to_json_map())
    }

    pub fn to_json_map(&self) -> Map<String, JsonValue> {
        let mut map = Map::new();
        map.insert("name".to_string(), JsonValue::String(self.name.clone()));
        map.insert(
            "sourceTopicName".to_string(),
            JsonValue::String(self.source_topic_name.clone()),
        );
        if let Some(trigger_type) = &self.trigger_type {
            map.insert("type".to_string(), JsonValue::String(trigger_type.clone()));
        }
        if let Some(enabled) = self.enabled {
            map.insert("enabled".to_string(), JsonValue::Bool(enabled));
        }
        if let Some(validated) = self.validated {
            map.insert("validated".to_string(), JsonValue::Bool(validated));
        }
        if let Some(conditional) = self.conditional {
            map.insert("conditional".to_string(), JsonValue::Bool(conditional));
        }
        if let Some(on) = &self.on {
            map.insert("on".to_string(), on.clone());
        }
        if let Some(stages) = &self.stages {
            map.insert("stages".to_string(), JsonValue::Array(stages.clone()));
        }
        map
    }
}

impl Serialize for AgentPipelineYaml {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.to_json_value().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for AgentPipelineYaml {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = JsonValue::deserialize(deserializer)?;
        parse_agent_pipeline_yaml(&value).map_err(serde::de::Error::custom)
    }
}

fn serialize_json<T: Serialize>(value: &T) -> Result<JsonValue, ApiError> {
    serde_json::to_value(value)
        .map_err(|error| ApiError::internal(format!("JSON serialization failed: {error}")))
}

fn serialize_yaml<T: Serialize>(value: &T) -> Result<String, ApiError> {
    serde_yaml::to_string(value)
        .map_err(|error| ApiError::internal(format!("YAML serialization failed: {error}")))
}

fn json_object(value: JsonValue) -> Result<Map<String, JsonValue>, ApiError> {
    match value {
        JsonValue::Object(map) => Ok(map),
        other => Err(ApiError::internal(format!(
            "expected JSON object, got {other}"
        ))),
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentPipelineUpsertResult {
    pub action: String,
    pub dry_run: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<JsonValue>,
    #[serde(default)]
    pub topic_id_mapping: BTreeMap<String, String>,
    #[serde(default)]
    pub factor_id_mapping: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default)]
pub struct AgentPipelineTopicResolver {
    pub topic_by_id: HashMap<String, Topic>,
    pub topic_by_name: HashMap<String, Topic>,
    pub factor_id_to_name: HashMap<String, String>,
    pub factor_id_to_topic_name: HashMap<String, String>,
    pub factor_name_by_topic_name: HashMap<String, HashMap<String, String>>,
}

impl AgentPipelineTopicResolver {
    pub fn new(topics: Vec<Topic>) -> Self {
        let mut resolver = Self::default();
        for topic in topics {
            let topic_id = topic.topic_id.to_string();
            if !topic_id.trim().is_empty() {
                resolver.topic_by_id.insert(topic_id, topic.clone());
            }
            resolver
                .topic_by_name
                .insert(topic.name.clone(), topic.clone());
            let mut factors = HashMap::new();
            for factor in &topic.factors {
                let factor_id = factor.factor_id.to_string();
                if factor_id.trim().is_empty() {
                    continue;
                }
                resolver
                    .factor_id_to_name
                    .insert(factor_id.clone(), factor.name.clone());
                resolver
                    .factor_id_to_topic_name
                    .insert(factor_id.clone(), topic.name.clone());
                factors.insert(factor.name.clone(), factor_id);
            }
            resolver
                .factor_name_by_topic_name
                .insert(topic.name.clone(), factors);
        }
        resolver
    }

    pub fn topic_id_to_name(&self, topic_id: &str) -> Option<String> {
        self.topic_by_id
            .get(topic_id)
            .map(|topic| topic.name.clone())
    }

    pub fn factor_id_to_name_safe(&self, factor_id: &str) -> Option<String> {
        self.factor_id_to_name.get(factor_id).cloned()
    }

    pub fn factor_id_to_topic_name_safe(&self, factor_id: &str) -> Option<String> {
        self.factor_id_to_topic_name.get(factor_id).cloned()
    }
}

pub fn joint_to_agent_view(joint: &mut JsonValue, resolver: &AgentPipelineTopicResolver) {
    let Some(object) = joint.as_object_mut() else {
        return;
    };
    if let Some(filters) = object.get_mut("filters").and_then(JsonValue::as_array_mut) {
        for condition in filters {
            condition_to_agent_view(condition, resolver);
        }
    }
}

fn condition_to_agent_view(condition: &mut JsonValue, resolver: &AgentPipelineTopicResolver) {
    let Some(object) = condition.as_object_mut() else {
        return;
    };
    if object.contains_key("jointType") {
        joint_to_agent_view(condition, resolver);
        return;
    }
    if let Some(left) = object.get_mut("left") {
        parameter_to_agent_view(left, resolver);
    }
    if let Some(right) = object.get_mut("right") {
        parameter_to_agent_view(right, resolver);
    }
}

pub fn parameter_to_agent_view(parameter: &mut JsonValue, resolver: &AgentPipelineTopicResolver) {
    let Some(object) = parameter.as_object_mut() else {
        return;
    };
    let kind = object
        .get("kind")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string();
    if kind == "topic" {
        if let Some(topic_id) = object
            .get("topicId")
            .and_then(JsonValue::as_str)
            .map(str::to_string)
        {
            object.remove("topicId");
            if let Some(topic_name) = resolver.topic_id_to_name(&topic_id) {
                object.insert("topicName".to_string(), JsonValue::String(topic_name));
            }
        }
        if let Some(factor_id) = object
            .get("factorId")
            .and_then(JsonValue::as_str)
            .map(str::to_string)
        {
            object.remove("factorId");
            if let Some(factor_name) = resolver.factor_id_to_name_safe(&factor_id) {
                object.insert("factorName".to_string(), JsonValue::String(factor_name));
            }
        }
    }
    if let Some(parameters) = object
        .get_mut("parameters")
        .and_then(JsonValue::as_array_mut)
    {
        for child in parameters {
            parameter_to_agent_view(child, resolver);
        }
    }
    if let Some(on) = object.get_mut("on") {
        joint_to_agent_view(on, resolver);
    }
}

fn action_to_agent_view(action: &mut JsonValue, resolver: &AgentPipelineTopicResolver) {
    let Some(object) = action.as_object_mut() else {
        return;
    };
    object.remove("actionId");
    if let Some(topic_id) = object
        .get("topicId")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
    {
        object.remove("topicId");
        if let Some(name) = resolver.topic_id_to_name(&topic_id) {
            object.insert("topicName".to_string(), JsonValue::String(name));
        }
    }
    if let Some(factor_id) = object
        .get("factorId")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
    {
        object.remove("factorId");
        if let Some(factor_name) = resolver.factor_id_to_name_safe(&factor_id) {
            object.insert("factorName".to_string(), JsonValue::String(factor_name));
        }
        if !object.contains_key("topicName")
            && let Some(factor_topic) = resolver.factor_id_to_topic_name_safe(&factor_id)
        {
            object.insert("topicName".to_string(), JsonValue::String(factor_topic));
        }
    }
    if let Some(by) = object.get_mut("by") {
        joint_to_agent_view(by, resolver);
    }
    if let Some(source) = object.get_mut("source") {
        parameter_to_agent_view(source, resolver);
    }
    if let Some(mapping) = object.get_mut("mapping").and_then(JsonValue::as_array_mut) {
        for item in mapping {
            let Some(mapping_object) = item.as_object_mut() else {
                continue;
            };
            if let Some(factor_id) = mapping_object
                .get("factorId")
                .and_then(JsonValue::as_str)
                .map(str::to_string)
            {
                mapping_object.remove("factorId");
                if let Some(factor_name) = resolver.factor_id_to_name_safe(&factor_id) {
                    mapping_object.insert("factorName".to_string(), JsonValue::String(factor_name));
                }
            }
            if let Some(source) = mapping_object.get_mut("source") {
                parameter_to_agent_view(source, resolver);
            }
        }
    }
    if let Some(on) = object.get_mut("on") {
        joint_to_agent_view(on, resolver);
    }
}

fn unit_to_agent_view(unit: &mut JsonValue, resolver: &AgentPipelineTopicResolver) {
    let Some(object) = unit.as_object_mut() else {
        return;
    };
    object.remove("unitId");
    if let Some(on) = object.get_mut("on") {
        joint_to_agent_view(on, resolver);
    }
    if let Some(actions) = object.get_mut("do").and_then(JsonValue::as_array_mut) {
        for action in actions {
            action_to_agent_view(action, resolver);
        }
    }
}

fn stage_to_agent_view(stage: &mut JsonValue, resolver: &AgentPipelineTopicResolver) {
    let Some(object) = stage.as_object_mut() else {
        return;
    };
    object.remove("stageId");
    if let Some(on) = object.get_mut("on") {
        joint_to_agent_view(on, resolver);
    }
    if let Some(units) = object.get_mut("units").and_then(JsonValue::as_array_mut) {
        for unit in units {
            unit_to_agent_view(unit, resolver);
        }
    }
}

pub fn to_agent_pipeline_view(
    pipeline: &Pipeline,
    resolver: &AgentPipelineTopicResolver,
) -> Result<AgentPipelineYaml, ApiError> {
    let Some(source_topic_name) = resolver.topic_id_to_name(pipeline.topic_id.as_str()) else {
        return Err(bad_request_only(
            "Pipeline source topic is missing or resolved failed.",
        ));
    };
    let object = json_object(serialize_json(pipeline)?)?;
    agent_view_from_object(object, source_topic_name, resolver)
}

fn agent_view_from_object(
    mut object: Map<String, JsonValue>,
    source_topic_name: String,
    resolver: &AgentPipelineTopicResolver,
) -> Result<AgentPipelineYaml, ApiError> {
    object.remove("pipelineId");
    object.remove("tenantId");
    object.remove("version");
    object.remove("topicId");
    if let Some(on) = object.get_mut("on") {
        joint_to_agent_view(on, resolver);
    }
    for stage in object
        .get_mut("stages")
        .and_then(JsonValue::as_array_mut)
        .into_iter()
        .flatten()
    {
        stage_to_agent_view(stage, resolver);
    }
    let value = JsonValue::Object(object);
    let mut view = parse_agent_pipeline_yaml(&value).map_err(|error| {
        ApiError::internal(format!("pipeline agent view deserialization failed: {error}"))
    })?;
    view.source_topic_name = source_topic_name;
    Ok(view)
}

fn bad_request_only(message: impl Into<String>) -> ApiError {
    ApiError::bad_request(message)
}

pub fn dump_agent_pipeline_view_yaml(view: &AgentPipelineYaml) -> Result<String, ApiError> {
    serialize_yaml(&view.to_json_value())
}

fn joint_from_agent_view(
    joint: &mut JsonValue,
    resolver: &AgentPipelineTopicResolver,
    topic_id_mapping: &mut BTreeMap<String, String>,
    factor_id_mapping: &mut BTreeMap<String, String>,
) -> Result<(), ApiError> {
    let Some(object) = joint.as_object_mut() else {
        return Ok(());
    };
    if let Some(filters) = object.get_mut("filters").and_then(JsonValue::as_array_mut) {
        for condition in filters {
            condition_from_agent_view(condition, resolver, topic_id_mapping, factor_id_mapping)?;
        }
    }
    Ok(())
}

fn condition_from_agent_view(
    condition: &mut JsonValue,
    resolver: &AgentPipelineTopicResolver,
    topic_id_mapping: &mut BTreeMap<String, String>,
    factor_id_mapping: &mut BTreeMap<String, String>,
) -> Result<(), ApiError> {
    let Some(object) = condition.as_object_mut() else {
        return Ok(());
    };
    if object.contains_key("jointType") {
        return joint_from_agent_view(condition, resolver, topic_id_mapping, factor_id_mapping);
    }
    if let Some(left) = object.get_mut("left") {
        parameter_from_agent_view(left, resolver, topic_id_mapping, factor_id_mapping)?;
    }
    if let Some(right) = object.get_mut("right") {
        parameter_from_agent_view(right, resolver, topic_id_mapping, factor_id_mapping)?;
    }
    Ok(())
}

fn parameter_from_agent_view(
    parameter: &mut JsonValue,
    resolver: &AgentPipelineTopicResolver,
    topic_id_mapping: &mut BTreeMap<String, String>,
    factor_id_mapping: &mut BTreeMap<String, String>,
) -> Result<(), ApiError> {
    let Some(object) = parameter.as_object_mut() else {
        return Ok(());
    };
    let kind = object
        .get("kind")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string();
    if kind == "topic" {
        let topic_name = object
            .remove("topicName")
            .and_then(|value| value.as_str().map(str::to_string));
        let factor_name = object
            .remove("factorName")
            .and_then(|value| value.as_str().map(str::to_string));
        if let Some(topic_name) = topic_name {
            let Some(topic) = resolver.topic_by_name.get(&topic_name) else {
                return Err(bad_request_only(format!("Topic [{topic_name}] not found.")));
            };
            object.insert(
                "topicId".to_string(),
                JsonValue::String(topic.topic_id.to_string()),
            );
            topic_id_mapping.insert(topic_name.clone(), topic.topic_id.to_string());
            if let Some(factor_name) = factor_name {
                let factor_id = resolver
                    .factor_name_by_topic_name
                    .get(&topic_name)
                    .and_then(|factors| factors.get(&factor_name))
                    .cloned()
                    .ok_or_else(|| {
                        bad_request_only(format!("Factor [{topic_name}.{factor_name}] not found."))
                    })?;
                object.insert("factorId".to_string(), JsonValue::String(factor_id.clone()));
                factor_id_mapping.insert(format!("{topic_name}.{factor_name}"), factor_id);
            }
        }
    }
    if let Some(parameters) = object
        .get_mut("parameters")
        .and_then(JsonValue::as_array_mut)
    {
        for child in parameters {
            parameter_from_agent_view(child, resolver, topic_id_mapping, factor_id_mapping)?;
        }
    }
    if let Some(on) = object.get_mut("on") {
        joint_from_agent_view(on, resolver, topic_id_mapping, factor_id_mapping)?;
    }
    Ok(())
}

fn action_from_agent_view(
    action: &mut JsonValue,
    resolver: &AgentPipelineTopicResolver,
    topic_id_mapping: &mut BTreeMap<String, String>,
    factor_id_mapping: &mut BTreeMap<String, String>,
) -> Result<(), ApiError> {
    let Some(object) = action.as_object_mut() else {
        return Ok(());
    };
    let topic_name_value = object
        .remove("topicName")
        .and_then(|value| value.as_str().map(str::to_string));
    let factor_name_value = object
        .remove("factorName")
        .and_then(|value| value.as_str().map(str::to_string));
    let mut topic_name = topic_name_value;
    if let Some(name) = &topic_name {
        let Some(topic) = resolver.topic_by_name.get(name) else {
            return Err(bad_request_only(format!("Topic [{name}] not found.")));
        };
        object.insert(
            "topicId".to_string(),
            JsonValue::String(topic.topic_id.to_string()),
        );
        topic_id_mapping.insert(name.clone(), topic.topic_id.to_string());
    } else if let Some(topic_id) = object.get("topicId").and_then(JsonValue::as_str) {
        topic_name = resolver.topic_id_to_name(topic_id);
    }
    if let Some(factor_name) = factor_name_value {
        let Some(name) = &topic_name else {
            return Err(bad_request_only(
                "factorName provided without topicName in action.",
            ));
        };
        let factor_id = resolver
            .factor_name_by_topic_name
            .get(name)
            .and_then(|factors| factors.get(&factor_name))
            .cloned()
            .ok_or_else(|| bad_request_only(format!("Factor [{name}.{factor_name}] not found.")))?;
        object.insert("factorId".to_string(), JsonValue::String(factor_id.clone()));
        factor_id_mapping.insert(format!("{name}.{factor_name}"), factor_id);
    }
    if let Some(by) = object.get_mut("by") {
        joint_from_agent_view(by, resolver, topic_id_mapping, factor_id_mapping)?;
    }
    if let Some(source) = object.get_mut("source") {
        parameter_from_agent_view(source, resolver, topic_id_mapping, factor_id_mapping)?;
    }
    if let Some(mapping) = object.get_mut("mapping").and_then(JsonValue::as_array_mut) {
        for item in mapping {
            let Some(mapping_object) = item.as_object_mut() else {
                continue;
            };
            if let Some(factor_name) = mapping_object
                .remove("factorName")
                .and_then(|value| value.as_str().map(str::to_string))
            {
                let Some(name) = &topic_name else {
                    return Err(bad_request_only(
                        "mapping is provided without target topicId.",
                    ));
                };
                let factor_id = resolver
                    .factor_name_by_topic_name
                    .get(name)
                    .and_then(|factors| factors.get(&factor_name))
                    .cloned()
                    .ok_or_else(|| {
                        bad_request_only(format!("Factor [{name}.{factor_name}] not found."))
                    })?;
                mapping_object.insert("factorId".to_string(), JsonValue::String(factor_id.clone()));
                factor_id_mapping.insert(format!("{name}.{factor_name}"), factor_id);
            }
            if let Some(source) = mapping_object.get_mut("source") {
                parameter_from_agent_view(source, resolver, topic_id_mapping, factor_id_mapping)?;
            }
        }
    }
    if let Some(on) = object.get_mut("on") {
        joint_from_agent_view(on, resolver, topic_id_mapping, factor_id_mapping)?;
    }
    Ok(())
}

fn unit_from_agent_view(
    unit: &mut JsonValue,
    resolver: &AgentPipelineTopicResolver,
    topic_id_mapping: &mut BTreeMap<String, String>,
    factor_id_mapping: &mut BTreeMap<String, String>,
) -> Result<(), ApiError> {
    let Some(object) = unit.as_object_mut() else {
        return Ok(());
    };
    if let Some(on) = object.get_mut("on") {
        joint_from_agent_view(on, resolver, topic_id_mapping, factor_id_mapping)?;
    }
    if let Some(actions) = object.get_mut("do").and_then(JsonValue::as_array_mut) {
        for action in actions {
            action_from_agent_view(action, resolver, topic_id_mapping, factor_id_mapping)?;
        }
    }
    Ok(())
}

fn stage_from_agent_view(
    stage: &mut JsonValue,
    resolver: &AgentPipelineTopicResolver,
    topic_id_mapping: &mut BTreeMap<String, String>,
    factor_id_mapping: &mut BTreeMap<String, String>,
) -> Result<(), ApiError> {
    let Some(object) = stage.as_object_mut() else {
        return Ok(());
    };
    if let Some(on) = object.get_mut("on") {
        joint_from_agent_view(on, resolver, topic_id_mapping, factor_id_mapping)?;
    }
    if let Some(units) = object.get_mut("units").and_then(JsonValue::as_array_mut) {
        for unit in units {
            unit_from_agent_view(unit, resolver, topic_id_mapping, factor_id_mapping)?;
        }
    }
    Ok(())
}

fn validate_param_scope(
    parameter: &JsonValue,
    resolver: &AgentPipelineTopicResolver,
    allowed: &HashSet<String>,
    context: &str,
) -> Result<(), ApiError> {
    let Some(object) = parameter.as_object() else {
        return Ok(());
    };
    if object.get("kind").and_then(JsonValue::as_str) == Some("topic") {
        let topic_id = object
            .get("topicId")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| {
                bad_request_only(format!("{context}: topic parameter is missing topicId."))
            })?;
        let topic_name = resolver.topic_id_to_name(topic_id).ok_or_else(|| {
            bad_request_only(format!("{context}: topicId [{topic_id}] not found."))
        })?;
        if !allowed.contains(&topic_name) {
            return Err(bad_request_only(out_of_scope(
                context,
                &topic_name,
                allowed,
            )));
        }
        if let Some(factor_id) = object.get("factorId").and_then(JsonValue::as_str) {
            validate_factor_belongs_to_topic(factor_id, &topic_name, resolver, context)?;
        }
    }
    if let Some(parameters) = object.get("parameters").and_then(JsonValue::as_array) {
        for (index, child) in parameters.iter().enumerate() {
            validate_param_scope(
                child,
                resolver,
                allowed,
                &format!("{context}.parameters[{index}]"),
            )?;
        }
    }
    if let Some(on) = object.get("on") {
        validate_joint_scope(on, resolver, allowed, &format!("{context}.on"))?;
    }
    Ok(())
}

fn out_of_scope(context: &str, topic_name: &str, allowed: &HashSet<String>) -> String {
    let allowed = allowed.iter().cloned().collect::<Vec<_>>().join(", ");
    format!(
        "{context}: topic [{topic_name}] is out of scope. Allowed topic(s): [{allowed}]. \
         Use a previous read action to copy cross-topic value to memory, then reference it as a constant \
         like {{memory_variable.factor_name}}."
    )
}

fn validate_factor_belongs_to_topic(
    factor_id: &str,
    topic_name: &str,
    resolver: &AgentPipelineTopicResolver,
    context: &str,
) -> Result<(), ApiError> {
    let factor_topic_name = resolver
        .factor_id_to_topic_name_safe(factor_id)
        .ok_or_else(|| bad_request_only(format!("{context}: factorId [{factor_id}] not found.")))?;
    if factor_topic_name != topic_name {
        return Err(bad_request_only(format!(
            "{context}: factorId [{factor_id}] does not belong to topic [{topic_name}]."
        )));
    }
    Ok(())
}

fn validate_joint_scope(
    joint: &JsonValue,
    resolver: &AgentPipelineTopicResolver,
    allowed: &HashSet<String>,
    context: &str,
) -> Result<(), ApiError> {
    let filters = joint
        .get("filters")
        .and_then(JsonValue::as_array)
        .cloned()
        .unwrap_or_default();
    for (index, condition) in filters.iter().enumerate() {
        validate_condition_scope(
            condition,
            resolver,
            allowed,
            &format!("{context}.filters[{index}]"),
        )?;
    }
    Ok(())
}

fn validate_condition_scope(
    condition: &JsonValue,
    resolver: &AgentPipelineTopicResolver,
    allowed: &HashSet<String>,
    context: &str,
) -> Result<(), ApiError> {
    let Some(object) = condition.as_object() else {
        return Ok(());
    };
    if object.contains_key("jointType") {
        return validate_joint_scope(condition, resolver, allowed, context);
    }
    if let Some(left) = object.get("left") {
        validate_param_scope(left, resolver, allowed, &format!("{context}.left"))?;
    }
    if let Some(right) = object.get("right") {
        validate_param_scope(right, resolver, allowed, &format!("{context}.right"))?;
    }
    Ok(())
}

fn validate_action_scope(
    action: &JsonValue,
    resolver: &AgentPipelineTopicResolver,
    source_topic_name: &str,
    context: &str,
) -> Result<(), ApiError> {
    let Some(object) = action.as_object() else {
        return Ok(());
    };
    let target_topic_name = match object.get("topicId").and_then(JsonValue::as_str) {
        Some(topic_id) => Some(resolver.topic_id_to_name(topic_id).ok_or_else(|| {
            bad_request_only(format!("{context}.target: topicId [{topic_id}] not found."))
        })?),
        None => None,
    };
    if let Some(factor_id) = object.get("factorId").and_then(JsonValue::as_str) {
        let Some(target) = &target_topic_name else {
            return Err(bad_request_only(format!(
                "{context}: factorId is provided without topicId."
            )));
        };
        validate_factor_belongs_to_topic(
            factor_id,
            target,
            resolver,
            &format!("{context}.target"),
        )?;
    }
    let source_allowed = HashSet::from([source_topic_name.to_string()]);
    if let Some(source) = object.get("source") {
        validate_param_scope(
            source,
            resolver,
            &source_allowed,
            &format!("{context}.source"),
        )?;
    }
    if let Some(mapping) = object.get("mapping").and_then(JsonValue::as_array) {
        let Some(target) = &target_topic_name else {
            return Err(bad_request_only(format!(
                "{context}: mapping is provided without target topicId."
            )));
        };
        for (index, item) in mapping.iter().enumerate() {
            if let Some(factor_id) = item.get("factorId").and_then(JsonValue::as_str) {
                validate_factor_belongs_to_topic(
                    factor_id,
                    target,
                    resolver,
                    &format!("{context}.mapping[{index}]"),
                )?;
            }
            if let Some(source) = item.get("source") {
                validate_param_scope(
                    source,
                    resolver,
                    &source_allowed,
                    &format!("{context}.mapping[{index}].source"),
                )?;
            }
        }
    }
    if let Some(by) = object.get("by") {
        let mut allowed = source_allowed.clone();
        if let Some(target) = &target_topic_name {
            allowed.insert(target.clone());
        }
        validate_joint_scope(by, resolver, &allowed, &format!("{context}.by"))?;
    }
    if let Some(on) = object.get("on") {
        validate_joint_scope(on, resolver, &source_allowed, &format!("{context}.on"))?;
    }
    Ok(())
}

fn validate_pipeline_agent_scopes(
    pipeline: &JsonValue,
    resolver: &AgentPipelineTopicResolver,
    source_topic_name: &str,
) -> Result<(), ApiError> {
    let allowed = HashSet::from([source_topic_name.to_string()]);
    if let Some(on) = pipeline.get("on") {
        validate_joint_scope(on, resolver, &allowed, "pipeline.on")?;
    }
    let stages = pipeline
        .get("stages")
        .and_then(JsonValue::as_array)
        .cloned()
        .unwrap_or_default();
    for (stage_index, stage) in stages.iter().enumerate() {
        if let Some(on) = stage.get("on") {
            validate_joint_scope(on, resolver, &allowed, &format!("stages[{stage_index}].on"))?;
        }
        let units = stage
            .get("units")
            .and_then(JsonValue::as_array)
            .cloned()
            .unwrap_or_default();
        for (unit_index, unit) in units.iter().enumerate() {
            if let Some(on) = unit.get("on") {
                validate_joint_scope(
                    on,
                    resolver,
                    &allowed,
                    &format!("stages[{stage_index}].units[{unit_index}].on"),
                )?;
            }
            let actions = unit
                .get("do")
                .and_then(JsonValue::as_array)
                .cloned()
                .unwrap_or_default();
            for (action_index, action) in actions.iter().enumerate() {
                validate_action_scope(
                    action,
                    resolver,
                    source_topic_name,
                    &format!("stages[{stage_index}].units[{unit_index}].do[{action_index}]"),
                )?;
            }
        }
    }
    Ok(())
}

fn reuse_inner_ids(agent_stages: &mut [JsonValue], existing_stages: &[JsonValue]) {
    let existing_stage_by_name = existing_stages
        .iter()
        .filter_map(|stage| {
            let name = stage.get("name")?.as_str()?.to_string();
            Some((name, stage.clone()))
        })
        .collect::<HashMap<_, _>>();
    for agent_stage in agent_stages {
        let Some(stage_name) = agent_stage
            .get("name")
            .and_then(JsonValue::as_str)
            .map(str::to_string)
        else {
            continue;
        };
        let Some(existing_stage) = existing_stage_by_name.get(&stage_name) else {
            continue;
        };
        if let Some(stage_id) = existing_stage.get("stageId").cloned()
            && let Some(object) = agent_stage.as_object_mut()
        {
            object.insert("stageId".to_string(), stage_id);
        }
        let existing_units = existing_stage
            .get("units")
            .and_then(JsonValue::as_array)
            .cloned()
            .unwrap_or_default();
        let existing_unit_by_name = existing_units
            .iter()
            .filter_map(|unit| {
                let name = unit.get("name")?.as_str()?.to_string();
                Some((name, unit.clone()))
            })
            .collect::<HashMap<_, _>>();
        let Some(agent_units) = agent_stage
            .get_mut("units")
            .and_then(JsonValue::as_array_mut)
        else {
            continue;
        };
        for agent_unit in agent_units {
            let Some(unit_name) = agent_unit
                .get("name")
                .and_then(JsonValue::as_str)
                .map(str::to_string)
            else {
                continue;
            };
            let Some(existing_unit) = existing_unit_by_name.get(&unit_name) else {
                continue;
            };
            if let Some(unit_id) = existing_unit.get("unitId").cloned()
                && let Some(object) = agent_unit.as_object_mut()
            {
                object.insert("unitId".to_string(), unit_id);
            }
            let existing_actions = existing_unit
                .get("do")
                .and_then(JsonValue::as_array)
                .cloned()
                .unwrap_or_default();
            let existing_action_by_key = existing_actions
                .iter()
                .filter_map(|action| {
                    let key = format!(
                        "{}|{}|{}",
                        action.get("type").and_then(JsonValue::as_str).unwrap_or(""),
                        action
                            .get("topicId")
                            .and_then(JsonValue::as_str)
                            .unwrap_or(""),
                        action
                            .get("factorId")
                            .and_then(JsonValue::as_str)
                            .unwrap_or("")
                    );
                    Some((key, action.get("actionId")?.clone()))
                })
                .collect::<HashMap<_, _>>();
            let Some(agent_actions) = agent_unit.get_mut("do").and_then(JsonValue::as_array_mut)
            else {
                continue;
            };
            for agent_action in agent_actions {
                let key = format!(
                    "{}|{}|{}",
                    agent_action
                        .get("type")
                        .and_then(JsonValue::as_str)
                        .unwrap_or(""),
                    agent_action
                        .get("topicId")
                        .and_then(JsonValue::as_str)
                        .unwrap_or(""),
                    agent_action
                        .get("factorId")
                        .and_then(JsonValue::as_str)
                        .unwrap_or("")
                );
                if let Some(action_id) = existing_action_by_key.get(&key)
                    && let Some(object) = agent_action.as_object_mut()
                {
                    object.insert("actionId".to_string(), action_id.clone());
                }
            }
        }
    }
}

pub struct BuiltAgentPipeline {
    pub action_type: String,
    pub pipeline: Pipeline,
    pub resolver: AgentPipelineTopicResolver,
    pub topic_id_mapping: BTreeMap<String, String>,
    pub factor_id_mapping: BTreeMap<String, String>,
}

pub async fn build_pipeline_from_agent(
    agent_input: &AgentPipelineYaml,
    tenant_id: &TenantId,
    pipeline_service: &ng_data_kernel::PipelineService,
    topic_service: &TopicService,
) -> Result<BuiltAgentPipeline, ApiError> {
    if agent_input.name.trim().is_empty() {
        return Err(bad_request_only("Pipeline name is required."));
    }
    if agent_input.source_topic_name.trim().is_empty() {
        return Err(bad_request_only("sourceTopicName is required."));
    }
    let topics = topic_service.find_all(Some(tenant_id)).await?;
    let resolver = AgentPipelineTopicResolver::new(topics);
    let source_topic = resolver
        .topic_by_name
        .get(&agent_input.source_topic_name)
        .cloned()
        .ok_or_else(|| {
            bad_request_only(format!(
                "Source topic [{}] not found.",
                agent_input.source_topic_name
            ))
        })?;
    if source_topic.kind == TopicKind::System {
        return Err(bad_request_only(
            "Pipelines with system topic as source cannot be saved via agent-upsert.",
        ));
    }
    let existing = pipeline_service
        .find_by_name(&agent_input.name, tenant_id)
        .await?;
    let mut object = agent_input.to_json_map();
    object.remove("sourceTopicName");
    object.insert(
        "topicId".to_string(),
        JsonValue::String(source_topic.topic_id.to_string()),
    );
    let mut topic_id_mapping = BTreeMap::new();
    topic_id_mapping.insert(
        agent_input.source_topic_name.clone(),
        source_topic.topic_id.to_string(),
    );
    let mut factor_id_mapping = BTreeMap::new();
    if let Some(on) = object.get_mut("on") {
        joint_from_agent_view(on, &resolver, &mut topic_id_mapping, &mut factor_id_mapping)?;
    }
    if let Some(stages) = object.get_mut("stages").and_then(JsonValue::as_array_mut) {
        for stage in stages {
            stage_from_agent_view(
                stage,
                &resolver,
                &mut topic_id_mapping,
                &mut factor_id_mapping,
            )?;
        }
    }
    validate_pipeline_agent_scopes(
        &JsonValue::Object(object.clone()),
        &resolver,
        &agent_input.source_topic_name,
    )?;
    let action_type;
    if let Some(existing) = &existing {
        action_type = "update".to_string();
        object.insert(
            "pipelineId".to_string(),
            JsonValue::String(existing.pipeline_id.to_string()),
        );
        object.insert(
            "tenantId".to_string(),
            JsonValue::String(existing.tenant_id.to_string()),
        );
        object.insert("version".to_string(), JsonValue::from(existing.version));
        let existing_stages = serialize_json(&existing.stages)?;
        if let Some(stages) = object.get_mut("stages").and_then(JsonValue::as_array_mut) {
            let existing_stages = existing_stages.as_array().cloned().unwrap_or_default();
            reuse_inner_ids(stages, &existing_stages);
        }
    } else {
        action_type = "create".to_string();
        object.insert(
            "tenantId".to_string(),
            JsonValue::String(tenant_id.to_string()),
        );
    }
    let pipeline: Pipeline = serde_json::from_value(JsonValue::Object(object))
        .map_err(|error| bad_request_only(format!("Invalid pipeline agent YAML: {error}")))?;
    Ok(BuiltAgentPipeline {
        action_type,
        pipeline,
        resolver,
        topic_id_mapping,
        factor_id_mapping,
    })
}

fn filter_system_source_pipelines(pipelines: Vec<Pipeline>, topics: &[Topic]) -> Vec<Pipeline> {
    let system_topics = topics
        .iter()
        .filter(|topic| topic.kind == TopicKind::System)
        .map(|topic| topic.topic_id.clone())
        .collect::<HashSet<_>>();
    pipelines
        .into_iter()
        .filter(|pipeline| !system_topics.contains(&pipeline.topic_id))
        .collect()
}

async fn resolver_for(
    state: &Arc<PipelineSurface>,
    ctx: &DataContext,
) -> Result<AgentPipelineTopicResolver, ApiError> {
    let topics = state.topics.find_all(Some(ctx.tenant_id())).await?;
    Ok(AgentPipelineTopicResolver::new(topics))
}

pub async fn load_agent_view(
    State(state): State<Arc<PipelineSurface>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Response, ApiError> {
    let pipeline_id = query
        .get("pipelineId")
        .or_else(|| query.get("pipeline_id"))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| bad_request("Pipeline id is required."))?;
    let ctx = state.context_for(None);
    let pipeline = state
        .pipelines
        .find_by_id(&PipelineId::new(pipeline_id))
        .await?
        .ok_or_else(|| not_found("Pipeline not found."))?;
    if pipeline.tenant_id != *ctx.tenant_id() {
        return Err(not_found("Pipeline not found."));
    }
    if let Some(topic) = state.topics.find_by_id(&pipeline.topic_id).await?
        && topic.kind == TopicKind::System
    {
        return Err(not_found("Pipeline not found."));
    }
    let resolver = resolver_for(&state, &ctx).await?;
    let view = to_agent_pipeline_view(&pipeline, &resolver)?;
    let yaml = dump_agent_pipeline_view_yaml(&view)?;
    Ok(yaml_response(yaml))
}

pub async fn find_agent_view_by_name(
    State(state): State<Arc<PipelineSurface>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Response, ApiError> {
    let query_name = query
        .get("query_name")
        .or_else(|| query.get("queryName"))
        .or_else(|| query.get("name"))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| bad_request("Pipeline name is required."))?;
    let ctx = state.context_for(None);
    let pipeline = state
        .pipelines
        .find_by_name(query_name, ctx.tenant_id())
        .await?
        .ok_or_else(|| not_found("Pipeline not found."))?;
    if let Some(topic) = state.topics.find_by_id(&pipeline.topic_id).await?
        && topic.kind == TopicKind::System
    {
        return Err(not_found("Pipeline not found."));
    }
    let resolver = resolver_for(&state, &ctx).await?;
    let view = to_agent_pipeline_view(&pipeline, &resolver)?;
    let yaml = dump_agent_pipeline_view_yaml(&view)?;
    Ok(yaml_response(yaml))
}

pub async fn all_agent_views(
    State(state): State<Arc<PipelineSurface>>,
) -> Result<Response, ApiError> {
    let ctx = state.context_for(None);
    let topics = state.topics.find_all(Some(ctx.tenant_id())).await?;
    let pipelines = state.pipelines.find_all(Some(ctx.tenant_id())).await?;
    let pipelines = filter_system_source_pipelines(pipelines, &topics);
    let resolver = AgentPipelineTopicResolver::new(topics);
    let mut views = Vec::new();
    for pipeline in pipelines {
        views.push(to_agent_pipeline_view(&pipeline, &resolver)?.to_json_value());
    }
    let yaml = serialize_yaml(&JsonValue::Array(views))?;
    Ok(yaml_response(yaml))
}

fn yaml_response(yaml: String) -> Response {
    ([(header::CONTENT_TYPE, "application/x-yaml")], yaml).into_response()
}

pub async fn upsert_agent_yaml(
    State(state): State<Arc<PipelineSurface>>,
    Query(query): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response, ApiError> {
    if !state.design_environment {
        return Err(bad_request(
            "Current environment is runtime. YAML update is allowed only in design environment.",
        ));
    }
    let yaml_text = String::from_utf8(body.to_vec())
        .map_err(|error| bad_request(format!("Invalid YAML: {error}")))?;
    let yaml_value: serde_yaml::Value = serde_yaml::from_str(&yaml_text)
        .map_err(|error| bad_request(format!("Invalid YAML: {error}")))?;
    let agent_value = serde_json::to_value(yaml_value)
        .map_err(|error| bad_request(format!("Invalid YAML: {error}")))?;
    let agent_input: AgentPipelineYaml =
        parse_agent_pipeline_yaml(&agent_value).map_err(|error| bad_request(format!("Invalid YAML: {error}")))?;
    if agent_input.source_topic_name.trim().is_empty() {
        return Err(bad_request("sourceTopicName is required."));
    }
    if agent_input.name.trim().is_empty() {
        return Err(bad_request("Pipeline name is required."));
    }
    let dry_run = query
        .get("dry_run")
        .or_else(|| query.get("dryRun"))
        .map(|value| matches!(value.trim().to_ascii_lowercase().as_str(), "true" | "1"))
        .unwrap_or(false);
    let ctx = state.context_for(None);
    let built = build_pipeline_from_agent(
        &agent_input,
        ctx.tenant_id(),
        state.pipelines.as_ref(),
        state.topics.as_ref(),
    )
    .await?;
    let result = if dry_run {
        let view = to_agent_pipeline_view(&built.pipeline, &built.resolver)?;
        AgentPipelineUpsertResult {
            action: if built.action_type == "create" {
                "would_create".to_string()
            } else {
                "would_update".to_string()
            },
            dry_run: true,
            pipeline: Some(view.to_json_value()),
            topic_id_mapping: built.topic_id_mapping,
            factor_id_mapping: built.factor_id_mapping,
        }
    } else {
        let mut pipeline = built.pipeline.clone();
        let saved = if built.action_type == "create" {
            state.pipelines.create(&mut pipeline, &ctx).await?
        } else {
            state.pipelines.update(&mut pipeline, &ctx).await?
        };
        let view = to_agent_pipeline_view(&saved, &built.resolver)?;
        AgentPipelineUpsertResult {
            action: built.action_type,
            dry_run: false,
            pipeline: Some(view.to_json_value()),
            topic_id_mapping: built.topic_id_mapping,
            factor_id_mapping: built.factor_id_mapping,
        }
    };
    let value = serialize_json(&result)?;
    let yaml = serialize_yaml(&value)?;
    Ok(yaml_response(yaml))
}


#[cfg(test)]
mod tests {
    use super::*;
    use ng_model::TopicId;
    use serde_json::json;

    #[test]
    fn conversion_helpers_cover_optional_field_absence() {
        use ng_model::{Factor, TopicId};
        let resolver = AgentPipelineTopicResolver::new(vec![
            Topic {
                name: "blank-topic".into(),
                factors: vec![Factor::default()],
                ..Topic::default()
            },
            Topic {
                name: "real-topic".into(),
                topic_id: TopicId::new("topic-real"),
                factors: vec![Factor::new(
                    "factor-real",
                    "amount",
                    ng_model::FactorType::Text,
                )],
                ..Topic::default()
            },
        ]);
        assert_eq!(resolver.topic_id_to_name("topic-real").as_deref(), Some("real-topic"));
        assert!(resolver.topic_id_to_name(" ").is_none());
        assert_eq!(
            resolver.factor_id_to_name_safe("factor-real").as_deref(),
            Some("amount")
        );
        assert_eq!(
            resolver.factor_id_to_topic_name_safe("factor-real").as_deref(),
            Some("real-topic")
        );

        let mut joint = json!({
            "filters": [
                {"right": {"kind": "constant", "value": "1"}},
                {"left": {"kind": "constant", "value": "1"}}
            ]
        });
        joint_to_agent_view(&mut joint, &resolver);
        assert_eq!(joint["filters"][0]["right"]["value"], "1");
        assert_eq!(joint["filters"][1]["left"]["value"], "1");

        let mut action = json!({
            "mapping": [
                {"factorId": "missing-factor"},
                {"source": {"kind": "constant", "value": "1"}}
            ]
        });
        action_to_agent_view(&mut action, &resolver);
        assert!(action["mapping"][0].get("factorId").is_none());
        assert_eq!(action["mapping"][1]["source"]["value"], "1");

        let mut unit = json!({"do": []});
        unit_to_agent_view(&mut unit, &resolver);
        assert!(unit.get("unitId").is_none());

        let mut stage = json!({"units": []});
        stage_to_agent_view(&mut stage, &resolver);
        assert!(stage.get("stageId").is_none());
    }

    #[test]
    fn conversion_helpers_ignore_non_object_elements() {
        let resolver = AgentPipelineTopicResolver::default();

        let mut stage = json!("not-a-stage");
        stage_to_agent_view(&mut stage, &resolver);
        assert_eq!(stage, json!("not-a-stage"));

        let mut unit = json!(5);
        unit_to_agent_view(&mut unit, &resolver);
        assert_eq!(unit, 5);

        let mut action = json!(["not-an-action"]);
        action_to_agent_view(&mut action, &resolver);
        assert_eq!(action, json!(["not-an-action"]));

        let mut unit_object = json!({
            "on": {"filters": "not-an-array"},
            "do": "not-an-array"
        });
        unit_to_agent_view(&mut unit_object, &resolver);
        assert!(unit_object.get("unitId").is_none());
        assert_eq!(unit_object["do"], "not-an-array");

        let mut stage_object = json!({"units": "not-an-array"});
        stage_to_agent_view(&mut stage_object, &resolver);
        assert!(stage_object.get("stageId").is_none());
        assert_eq!(stage_object["units"], "not-an-array");

        let mut mapping_action = json!({
            "mapping": [
                "not-a-mapping",
                {"factorId": "missing", "source": "not-a-parameter"},
                {"source": {"kind": "constant", "value": "1"}}
            ]
        });
        action_to_agent_view(&mut mapping_action, &resolver);
        assert_eq!(mapping_action["mapping"][0], "not-a-mapping");
        assert!(mapping_action["mapping"][1].get("factorId").is_none());
        assert_eq!(mapping_action["mapping"][1]["source"], "not-a-parameter");
        assert_eq!(mapping_action["mapping"][2]["source"]["value"], "1");
    }
    #[test]
    fn reuse_inner_ids_covers_malformed_and_partial_entries() {
        let mut agent_stages = vec![
            json!({
                "name": "existing",
                "units": [
                    "not-a-unit",
                    {"name": 5},
                    {"name": "unit-missing-id"},
                    {"name": "unit", "do": [
                        "not-an-action",
                        {"type": "x"},
                        {"type": "x", "actionId": "from-old"}
                    ]}
                ]
            }),
            json!("not-a-stage"),
            json!({"name": "without-existing"}),
        ];
        let existing_stages = vec![
            json!("not-an-object"),
            json!({"name": 7}),
            json!({
                "name": "existing",
                "units": [
                    "not-a-unit",
                    {"name": 9},
                    {"name": "unit-missing-id"},
                    {"name": "unit", "unitId": "unit-id", "do": [
                        "not-an-action",
                        {"type": "x"},
                        {"type": "x", "actionId": "old-action"}
                    ]}
                ]
            }),
        ];
        reuse_inner_ids(&mut agent_stages, &existing_stages);
        assert!(agent_stages[0].get("stageId").is_none());
        assert!(agent_stages[0]["units"][2].get("unitId").is_none());
        assert_eq!(agent_stages[0]["units"][3]["unitId"], "unit-id");
        assert_eq!(
            agent_stages[0]["units"][3]["do"][2]["actionId"],
            "old-action"
        );
        assert_eq!(agent_stages[2], json!({"name": "without-existing"}));

        let mut with_stage_id = vec![json!({"name": "existing", "units": []})];
        let with_id_existing = vec![json!({
            "name": "existing",
            "stageId": "stage-1"
        })];
        reuse_inner_ids(&mut with_stage_id, &with_id_existing);
        assert_eq!(with_stage_id[0]["stageId"], "stage-1");

        let mut non_object_agent = vec![json!(3)];
        let object_existing = vec![json!({
            "name": "existing",
            "stageId": "stage-1"
        })];
        reuse_inner_ids(&mut non_object_agent, &object_existing);
        assert_eq!(non_object_agent[0], json!(3));
    }

    #[test]
    fn agent_structs_deserialize_and_serialize_cover_field_validation() {
        for invalid in [
            json!({"name": 1}),
            json!({"sourceTopicName": 1}),
            json!({"type": 1}),
            json!({"enabled": "yes"}),
            json!({"validated": 1}),
            json!({"conditional": "no"}),
        ] {
            assert!(parse_agent_pipeline_yaml(&invalid).is_err());
        }
        let yaml = AgentPipelineYaml {
            name: "p".into(),
            source_topic_name: "s".into(),
            trigger_type: Some("insert".into()),
            enabled: Some(true),
            validated: Some(false),
            conditional: Some(true),
            on: Some(json!({"filters": []})),
            stages: Some(vec![json!({"name": "stage"})]),
        };
        let encoded = yaml.to_json_value();
        assert_eq!(encoded["name"], "p");
        let result = AgentPipelineUpsertResult {
            action: "create".into(),
            dry_run: true,
            pipeline: Some(json!({})),
            topic_id_mapping: BTreeMap::new(),
            factor_id_mapping: BTreeMap::new(),
        };
        assert_eq!(serde_json::to_value(&result).unwrap()["action"], "create");
        let empty_result = AgentPipelineUpsertResult {
            action: "update".into(),
            dry_run: false,
            pipeline: None,
            topic_id_mapping: BTreeMap::new(),
            factor_id_mapping: BTreeMap::new(),
        };
        assert!(serde_json::to_value(&empty_result).unwrap().get("pipeline").is_none());

        for invalid in [
            json!({"name": 1}),
            json!({"name": null}),
            json!({"sourceTopicName": 1}),
            json!({"sourceTopicName": null}),
            json!({"type": 1}),
            json!({"enabled": "yes"}),
            json!({"validated": "yes"}),
            json!({"conditional": "yes"}),
            json!({"stages": "no"}),
            json!({"on": null, "name": "ok"}),
        ] {
            let result = parse_agent_pipeline_yaml(&invalid);
            if invalid.get("on") == Some(&serde_json::Value::Null) {
                assert!(result.is_ok());
            } else {
                assert!(result.is_err());
            }
        }
        let defaults = parse_agent_pipeline_yaml(&json!({})).unwrap();
        assert!(defaults.name.is_empty());
        assert!(defaults.trigger_type.is_none());
        let all = AgentPipelineYaml {
            name: "n".into(),
            source_topic_name: "s".into(),
            trigger_type: Some("insert".into()),
            enabled: Some(true),
            validated: Some(false),
            conditional: Some(true),
            on: Some(json!({})),
            stages: Some(vec![json!({})]),
        };
        assert!(parse_agent_pipeline_yaml(&all.to_json_value()).is_ok());
        assert!(parse_agent_pipeline_yaml(&json!("not-a-map")).is_err());
        assert!(parse_agent_pipeline_yaml(&json!({"type": null, "enabled": null})).is_ok());
        let parsed = parse_agent_pipeline_yaml(&all.to_json_value()).unwrap();
        assert_eq!(parsed.trigger_type.as_deref(), Some("insert"));
        let encoded = serde_json::to_value(&all).unwrap();
        let decoded: AgentPipelineYaml = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded.name, "n");
        assert!(serde_json::from_value::<AgentPipelineYaml>(json!({"name": null})).is_err());
        let decoded_result: AgentPipelineUpsertResult =
            serde_json::from_value(serde_json::to_value(&result).unwrap()).unwrap();
        assert_eq!(decoded_result.action, "create");
        assert!(serde_json::from_value::<AgentPipelineUpsertResult>(json!({
            "action": 1,
            "dryRun": true
        }))
        .is_err());
    }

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
    fn serialization_and_view_helpers_report_errors() {
        assert!(serialize_json(&FailingSerialize).is_err());
        assert!(serialize_yaml(&FailingSerialize).is_err());
        let error = json_object(json!(["not", "object"])).unwrap_err();
        assert!(error.message.contains("expected JSON object"));

        let resolver = AgentPipelineTopicResolver::new(vec![]);
        let view = to_agent_pipeline_view(&Pipeline::default(), &resolver);
        assert!(view.is_err());

        let pipeline = Pipeline {
            pipeline_id: PipelineId::new("p-1"),
            topic_id: TopicId::new("t-1"),
            name: "p".to_string(),
            ..Pipeline::default()
        };
        let topics = vec![Topic {
            name: "orders".into(),
            topic_id: TopicId::new("t-1"),
            factors: vec![ng_model::Factor::new(
                "f-1",
                "amount",
                ng_model::FactorType::Text,
            )],
            ..Topic::default()
        }];
        let resolver = AgentPipelineTopicResolver::new(topics);
        assert!(to_agent_pipeline_view(&pipeline, &resolver).is_ok());
        let invalid_object: Map<String, JsonValue> =
            [(std::string::String::from("name"), json!(1))].into_iter().collect();
        let error = agent_view_from_object(invalid_object, "s".to_string(), &resolver).unwrap_err();
        assert!(error.message.contains("deserialization failed"));
        let mut empty_object = Map::new();
        empty_object.insert("name".to_string(), json!("p"));
        let view = agent_view_from_object(empty_object, "s".to_string(), &resolver).unwrap();
        assert_eq!(view.source_topic_name, "s");

        let minimal = json!({"name": "p", "sourceTopicName": "s"});
        let parsed = parse_agent_pipeline_yaml(&minimal).unwrap();
        assert!(parsed.on.is_none());
        assert!(parsed.stages.is_none());
        assert!(dump_agent_pipeline_view_yaml(&parsed).unwrap().contains("name: p"));
    }

}
