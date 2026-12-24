use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde_json::Value as JsonValue;

use crate::data::storage_bridge::{FactorLookup, compile_prerequisite, prerequisite_defined_as};
use crate::data::{DataError, TopicSchema, TopicService};
use crate::kernel::config::KernelConfig;
use crate::kernel::error::KernelError;
use crate::kernel::writer::ExternalWriterRegistry;
use crate::model::{
    FactorId, Parameter, ParameterCondition, ParameterJoint, Pipeline, PipelineAction,
    PipelineStage, PipelineUnit, Topic, TopicId,
};

use super::action::{CompiledAction, compile_action};

#[derive(Clone)]
pub struct CompiledPipeline {
    pub pipeline: Pipeline,
    pub trigger_topic_id: TopicId,
    pub prerequisite: Option<crate::data::storage_bridge::CompiledCondition>,
    pub prerequisite_defined_as: JsonValue,
    pub stages: Vec<Arc<CompiledStage>>,
    pub topic_versions: Vec<(TopicId, i64)>,
}

#[derive(Clone)]
pub struct CompiledStage {
    pub stage_id: crate::model::PipelineStageId,
    pub name: String,
    pub prerequisite: Option<crate::data::storage_bridge::CompiledCondition>,
    pub prerequisite_defined_as: JsonValue,
    pub units: Vec<Arc<CompiledUnit>>,
}

#[derive(Clone)]
pub struct CompiledUnit {
    pub unit_id: crate::model::PipelineUnitId,
    pub name: String,
    pub loop_variable_name: Option<String>,
    pub prerequisite: Option<crate::data::storage_bridge::CompiledCondition>,
    pub prerequisite_defined_as: JsonValue,
    pub actions: Vec<Arc<CompiledAction>>,
}

pub struct CompileContext {
    pub topics: HashMap<TopicId, Arc<TopicSchema>>,
    pub topic_versions: Vec<(TopicId, i64)>,
    catalog: HashMap<(String, String), String>,
    pub writers: Arc<ExternalWriterRegistry>,
    pub config: KernelConfig,
}

impl CompileContext {
    pub fn schema(&self, topic_id: &TopicId) -> Result<Arc<TopicSchema>, KernelError> {
        self.topics
            .get(topic_id)
            .cloned()
            .ok_or_else(|| KernelError::Compile {
                message: format!("topic[{topic_id}] is not loaded for compilation"),
            })
    }
}

impl FactorLookup for CompileContext {
    fn factor_name(&self, topic_id: &TopicId, factor_id: &FactorId) -> Result<String, DataError> {
        self.catalog
            .get(&(topic_id.to_string(), factor_id.to_string()))
            .cloned()
            .ok_or_else(|| DataError::FactorNotFound {
                topic_id: topic_id.to_string(),
                factor_id: factor_id.to_string(),
            })
    }
}

fn collect_joint_refs(
    joint: &ParameterJoint,
    topic_ids: &mut HashSet<TopicId>,
    factor_refs: &mut HashSet<(TopicId, FactorId)>,
) {
    for condition in &joint.filters {
        collect_condition_refs(condition, topic_ids, factor_refs);
    }
}

fn collect_condition_refs(
    condition: &ParameterCondition,
    topic_ids: &mut HashSet<TopicId>,
    factor_refs: &mut HashSet<(TopicId, FactorId)>,
) {
    match condition {
        ParameterCondition::Joint(joint) => collect_joint_refs(joint, topic_ids, factor_refs),
        ParameterCondition::Expression(expression) => {
            if let Some(left) = &expression.left {
                collect_parameter_refs(left, topic_ids, factor_refs);
            }
            if let Some(right) = &expression.right {
                collect_parameter_refs(right, topic_ids, factor_refs);
            }
        }
    }
}

fn collect_parameter_refs(
    parameter: &Parameter,
    topic_ids: &mut HashSet<TopicId>,
    factor_refs: &mut HashSet<(TopicId, FactorId)>,
) {
    if let Some(joint) = parameter.on() {
        collect_joint_refs(joint, topic_ids, factor_refs);
    }
    match parameter {
        Parameter::Topic {
            topic_id,
            factor_id,
            ..
        } => {
            if !topic_id.is_blank() {
                topic_ids.insert(topic_id.clone());
            }
            if !topic_id.is_blank() && !factor_id.is_blank() {
                factor_refs.insert((topic_id.clone(), factor_id.clone()));
            }
        }
        Parameter::Computed { parameters, .. } => {
            for child in parameters {
                collect_parameter_refs(child, topic_ids, factor_refs);
            }
        }
        Parameter::Constant { .. } | Parameter::Variable { .. } => {}
    }
}

fn collect_action_refs(
    action: &PipelineAction,
    topic_ids: &mut HashSet<TopicId>,
    factor_refs: &mut HashSet<(TopicId, FactorId)>,
) {
    if let Some(topic_id) = action.topic_id()
        && !topic_id.is_blank()
    {
        topic_ids.insert(topic_id.clone());
    }
    if let Some(by) = action.by() {
        collect_joint_refs(by, topic_ids, factor_refs);
    }
    match action {
        PipelineAction::Alarm {
            conditional, on, ..
        } => {
            let _ = conditional;
            if let Some(on) = on {
                collect_joint_refs(on, topic_ids, factor_refs);
            }
        }
        PipelineAction::CopyToMemory {
            source: Some(source),
            ..
        } => collect_parameter_refs(source, topic_ids, factor_refs),
        PipelineAction::InsertRow { mapping, .. }
        | PipelineAction::InsertOrMergeRow { mapping, .. }
        | PipelineAction::MergeRow { mapping, .. } => {
            for factor in mapping {
                if let Some(source) = &factor.source {
                    collect_parameter_refs(source, topic_ids, factor_refs);
                }
            }
        }
        PipelineAction::WriteFactor {
            source: Some(source),
            ..
        } => collect_parameter_refs(source, topic_ids, factor_refs),
        _ => {}
    }
}

fn collect_pipeline_refs(
    pipeline: &Pipeline,
    topic_ids: &mut HashSet<TopicId>,
    factor_refs: &mut HashSet<(TopicId, FactorId)>,
) {
    if !pipeline.topic_id.is_blank() {
        topic_ids.insert(pipeline.topic_id.clone());
    }
    if let Some(on) = &pipeline.on {
        collect_joint_refs(on, topic_ids, factor_refs);
    }
    for stage in &pipeline.stages {
        if let Some(on) = &stage.on {
            collect_joint_refs(on, topic_ids, factor_refs);
        }
        for unit in &stage.units {
            if let Some(on) = &unit.on {
                collect_joint_refs(on, topic_ids, factor_refs);
            }
            for action in &unit.actions {
                collect_action_refs(action, topic_ids, factor_refs);
            }
        }
    }
}

pub async fn build_compile_context(
    pipeline: &Pipeline,
    topic_service: &TopicService,
    writers: Arc<ExternalWriterRegistry>,
    config: &KernelConfig,
) -> Result<CompileContext, KernelError> {
    let mut topic_ids = HashSet::new();
    let mut factor_refs = HashSet::new();
    collect_pipeline_refs(pipeline, &mut topic_ids, &mut factor_refs);
    let mut topics = HashMap::new();
    let mut topic_versions = Vec::new();
    let mut catalog = HashMap::new();
    for topic_id in topic_ids {
        let topic: Option<Topic> = topic_service.find_by_id(&topic_id).await?;
        let topic = topic.ok_or_else(|| KernelError::Compile {
            message: format!("topic[{topic_id}] not found"),
        })?;
        let version = topic.version;
        let schema = Arc::new(TopicSchema::new(topic.clone())?);
        for factor in &topic.factors {
            if !factor.factor_id.is_blank() && !factor.name.trim().is_empty() {
                catalog.insert(
                    (topic_id.to_string(), factor.factor_id.to_string()),
                    factor.name.trim().to_string(),
                );
            }
        }
        topic_versions.push((topic_id.clone(), version));
        topics.insert(topic_id, schema);
    }
    topic_versions.sort_by(|left, right| left.0.cmp(&right.0));
    for (topic_id, factor_id) in factor_refs {
        if !catalog.contains_key(&(topic_id.to_string(), factor_id.to_string())) {
            return Err(KernelError::Compile {
                message: format!("factor[id={factor_id}] not found in topic[id={topic_id}]"),
            });
        }
    }
    Ok(CompileContext {
        topics,
        topic_versions,
        catalog,
        writers,
        config: config.clone(),
    })
}

fn compile_stage(
    stage: &PipelineStage,
    ctx: &CompileContext,
) -> Result<CompiledStage, KernelError> {
    let prerequisite = compile_prerequisite(stage.conditional, stage.on.as_ref(), ctx)?;
    let prerequisite_defined_as = prerequisite_defined_as(stage.conditional, stage.on.as_ref());
    let units = stage
        .units
        .iter()
        .map(|unit| compile_unit(unit, ctx).map(Arc::new))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(CompiledStage {
        stage_id: stage.stage_id.clone(),
        name: stage.name.clone(),
        prerequisite,
        prerequisite_defined_as,
        units,
    })
}

fn compile_unit(unit: &PipelineUnit, ctx: &CompileContext) -> Result<CompiledUnit, KernelError> {
    let prerequisite = compile_prerequisite(unit.conditional, unit.on.as_ref(), ctx)?;
    let prerequisite_defined_as = prerequisite_defined_as(unit.conditional, unit.on.as_ref());
    let loop_variable_name = unit
        .loop_variable_name
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let actions = unit
        .actions
        .iter()
        .map(|action| compile_action(action, ctx).map(Arc::new))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(CompiledUnit {
        unit_id: unit.unit_id.clone(),
        name: unit.name.clone(),
        loop_variable_name,
        prerequisite,
        prerequisite_defined_as,
        actions,
    })
}

pub fn compile_pipeline_with_context(
    pipeline: &Pipeline,
    ctx: &CompileContext,
) -> Result<CompiledPipeline, KernelError> {
    if pipeline.topic_id.is_blank() {
        return Err(KernelError::Compile {
            message: "pipeline topicId is required".to_string(),
        });
    }
    let trigger_schema = ctx.schema(&pipeline.topic_id)?;
    let _ = trigger_schema;
    let prerequisite = compile_prerequisite(pipeline.conditional, pipeline.on.as_ref(), ctx)?;
    let prerequisite_defined_as =
        prerequisite_defined_as(pipeline.conditional, pipeline.on.as_ref());
    let stages = pipeline
        .stages
        .iter()
        .map(|stage| compile_stage(stage, ctx).map(Arc::new))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(CompiledPipeline {
        pipeline: pipeline.clone(),
        trigger_topic_id: pipeline.topic_id.clone(),
        prerequisite,
        prerequisite_defined_as,
        stages,
        topic_versions: ctx.topic_versions.clone(),
    })
}

pub async fn compile_pipeline(
    pipeline: &Pipeline,
    topic_service: &TopicService,
    writers: Arc<ExternalWriterRegistry>,
    config: &KernelConfig,
) -> Result<CompiledPipeline, KernelError> {
    let ctx = build_compile_context(pipeline, topic_service, writers, config).await?;
    compile_pipeline_with_context(pipeline, &ctx)
}
