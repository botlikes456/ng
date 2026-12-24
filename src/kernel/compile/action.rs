use std::sync::Arc;

use serde_json::Value as JsonValue;

use crate::data::storage_bridge::{
    CompiledCondition, CompiledMapping, CompiledParameter, StorageCondition, action_defined_as,
    compile_mapping, compile_prerequisite, compile_storage_joint, normalize_accumulate_mode,
};
use crate::data::{DataError, TopicSchema};
use crate::kernel::error::KernelError;
use crate::kernel::writer::ExternalWriter;
use crate::model::{
    AccumulateMode, ActionType, AggregateArithmetic, AlarmActionSeverity, ExternalWriterId, Factor,
    PipelineAction, PipelineActionId, TopicId,
};

use super::CompileContext;

#[derive(Clone)]
pub enum CompiledAction {
    Alarm {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        prerequisite: Option<CompiledCondition>,
        prerequisite_defined_as: JsonValue,
        severity: AlarmActionSeverity,
        message: CompiledParameter,
    },
    CopyToMemory {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        variable_name: String,
        source: CompiledParameter,
        source_constant: Option<String>,
    },
    WriteToExternal {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        event_code: Option<String>,
        writer: Arc<dyn ExternalWriter>,
        pat: Option<String>,
        url: Option<String>,
    },
    ReadRow {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        schema: Arc<TopicSchema>,
        variable_name: String,
        by: StorageCondition,
    },
    ReadRows {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        schema: Arc<TopicSchema>,
        variable_name: String,
        by: StorageCondition,
    },
    ReadFactor {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        schema: Arc<TopicSchema>,
        variable_name: String,
        factor: Factor,
        column_name: String,
        arithmetic: AggregateArithmetic,
        by: StorageCondition,
    },
    ReadFactors {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        schema: Arc<TopicSchema>,
        variable_name: String,
        factor: Factor,
        column_name: String,
        by: StorageCondition,
    },
    Exists {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        schema: Arc<TopicSchema>,
        variable_name: String,
        by: StorageCondition,
    },
    InsertRow {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        schema: Arc<TopicSchema>,
        mapping: CompiledMapping,
    },
    InsertOrMergeRow {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        schema: Arc<TopicSchema>,
        by: StorageCondition,
        mapping: CompiledMapping,
    },
    MergeRow {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        schema: Arc<TopicSchema>,
        by: StorageCondition,
        mapping: CompiledMapping,
    },
    WriteFactor {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        schema: Arc<TopicSchema>,
        by: StorageCondition,
        mapping: CompiledMapping,
    },
    DeleteRow {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        schema: Arc<TopicSchema>,
        by: StorageCondition,
    },
    DeleteRows {
        action_id: PipelineActionId,
        defined_as: JsonValue,
        schema: Arc<TopicSchema>,
        by: StorageCondition,
    },
}

impl CompiledAction {
    pub fn action_id(&self) -> &PipelineActionId {
        match self {
            Self::Alarm { action_id, .. }
            | Self::CopyToMemory { action_id, .. }
            | Self::WriteToExternal { action_id, .. }
            | Self::ReadRow { action_id, .. }
            | Self::ReadRows { action_id, .. }
            | Self::ReadFactor { action_id, .. }
            | Self::ReadFactors { action_id, .. }
            | Self::Exists { action_id, .. }
            | Self::InsertRow { action_id, .. }
            | Self::InsertOrMergeRow { action_id, .. }
            | Self::MergeRow { action_id, .. }
            | Self::WriteFactor { action_id, .. }
            | Self::DeleteRow { action_id, .. }
            | Self::DeleteRows { action_id, .. } => action_id,
        }
    }

    pub fn action_type(&self) -> ActionType {
        match self {
            Self::Alarm { .. } => ActionType::Alarm,
            Self::CopyToMemory { .. } => ActionType::CopyToMemory,
            Self::WriteToExternal { .. } => ActionType::WriteToExternal,
            Self::ReadRow { .. } => ActionType::ReadRow,
            Self::ReadRows { .. } => ActionType::ReadRows,
            Self::ReadFactor { .. } => ActionType::ReadFactor,
            Self::ReadFactors { .. } => ActionType::ReadFactors,
            Self::Exists { .. } => ActionType::Exists,
            Self::InsertRow { .. } => ActionType::InsertRow,
            Self::InsertOrMergeRow { .. } => ActionType::InsertOrMergeRow,
            Self::MergeRow { .. } => ActionType::MergeRow,
            Self::WriteFactor { .. } => ActionType::WriteFactor,
            Self::DeleteRow { .. } => ActionType::DeleteRow,
            Self::DeleteRows { .. } => ActionType::DeleteRows,
        }
    }

    pub fn defined_as(&self) -> &JsonValue {
        match self {
            Self::Alarm { defined_as, .. }
            | Self::CopyToMemory { defined_as, .. }
            | Self::WriteToExternal { defined_as, .. }
            | Self::ReadRow { defined_as, .. }
            | Self::ReadRows { defined_as, .. }
            | Self::ReadFactor { defined_as, .. }
            | Self::ReadFactors { defined_as, .. }
            | Self::Exists { defined_as, .. }
            | Self::InsertRow { defined_as, .. }
            | Self::InsertOrMergeRow { defined_as, .. }
            | Self::MergeRow { defined_as, .. }
            | Self::WriteFactor { defined_as, .. }
            | Self::DeleteRow { defined_as, .. }
            | Self::DeleteRows { defined_as, .. } => defined_as,
        }
    }
}

fn compile_error(message: impl Into<String>) -> KernelError {
    KernelError::Compile {
        message: message.into(),
    }
}

fn require_topic_id(topic_id: &TopicId) -> Result<&TopicId, KernelError> {
    if topic_id.is_blank() {
        Err(compile_error("action topic id is required"))
    } else {
        Ok(topic_id)
    }
}

fn require_by(
    by: &Option<crate::model::ParameterJoint>,
) -> Result<&crate::model::ParameterJoint, KernelError> {
    by.as_ref()
        .ok_or_else(|| compile_error("action find-by condition is required"))
}

fn compile_by(
    by: &Option<crate::model::ParameterJoint>,
    schema: &TopicSchema,
    ctx: &CompileContext,
) -> Result<StorageCondition, KernelError> {
    let by = require_by(by)?;
    compile_storage_joint(by, schema, ctx).map_err(KernelError::from)
}

fn compile_storage_condition(
    by: &Option<crate::model::ParameterJoint>,
    schema: &TopicSchema,
    ctx: &CompileContext,
) -> Result<StorageCondition, KernelError> {
    compile_by(by, schema, ctx)
}

fn find_column_factor(
    schema: &TopicSchema,
    factor_id: &crate::model::FactorId,
) -> Result<(Factor, String), KernelError> {
    if factor_id.is_blank() {
        return Err(compile_error("action factor id is required"));
    }
    let factor = schema.factor_by_id(factor_id.as_str()).ok_or_else(|| {
        compile_error(format!(
            "factor[id={factor_id}] not found in topic[{}]",
            schema.topic().name
        ))
    })?;
    let column_name = schema
        .column_for_factor(&factor.name)
        .ok_or_else(|| {
            compile_error(format!(
                "factor[name={}] is not a column factor in topic[{}]",
                factor.name,
                schema.topic().name
            ))
        })?
        .to_string();
    Ok((factor.clone(), column_name))
}

pub fn compile_action(
    action: &PipelineAction,
    ctx: &CompileContext,
) -> Result<CompiledAction, KernelError> {
    let action_id = action.action_id().clone();
    let defined_as = action_defined_as(action);
    match action {
        PipelineAction::Alarm {
            conditional,
            on,
            severity,
            message,
            ..
        } => {
            let prerequisite = compile_prerequisite(*conditional, on.as_ref(), ctx)?;
            let message_parameter = crate::model::Parameter::Constant {
                conditional: false,
                on: None,
                value: message.clone(),
            };
            let message = crate::data::storage_bridge::compile_parameter(&message_parameter, ctx)?;
            Ok(CompiledAction::Alarm {
                action_id,
                defined_as,
                prerequisite,
                prerequisite_defined_as: crate::data::storage_bridge::prerequisite_defined_as(
                    *conditional,
                    on.as_ref(),
                ),
                severity: *severity,
                message,
            })
        }
        PipelineAction::CopyToMemory {
            variable_name,
            source,
            ..
        } => {
            if variable_name.trim().is_empty() {
                return Err(compile_error(
                    "wave copy-to-memory variable name is required",
                ));
            }
            let source_constant = match source {
                Some(crate::model::Parameter::Constant { value, .. }) => value.clone(),
                _ => None,
            };
            let source = match source {
                Some(parameter) => crate::data::storage_bridge::compile_parameter(parameter, ctx)?,
                None => CompiledParameter {
                    kind: crate::data::storage_bridge::parameter::CompiledParameterKind::Null,
                    condition: None,
                },
            };
            Ok(CompiledAction::CopyToMemory {
                action_id,
                defined_as,
                variable_name: variable_name.trim().to_string(),
                source,
                source_constant,
            })
        }
        PipelineAction::WriteToExternal {
            external_writer_id,
            event_code,
            ..
        } => {
            if external_writer_id.is_blank() {
                return Err(compile_error("external writer id is required"));
            }
            let registered = ctx.writers.find_writer(external_writer_id).ok_or_else(|| {
                compile_error(format!(
                    "external writer[id={external_writer_id}] is not registered"
                ))
            })?;
            Ok(CompiledAction::WriteToExternal {
                action_id,
                defined_as,
                event_code: event_code.clone(),
                writer: registered.writer,
                pat: registered.pat,
                url: registered.url,
            })
        }
        PipelineAction::ReadRow {
            topic_id,
            variable_name,
            by,
            ..
        } => {
            let schema = ctx.schema(require_topic_id(topic_id)?)?;
            if variable_name.trim().is_empty() {
                return Err(compile_error("read-row variable name is required"));
            }
            let by = compile_storage_condition(by, &schema, ctx)?;
            Ok(CompiledAction::ReadRow {
                action_id,
                defined_as,
                schema,
                variable_name: variable_name.trim().to_string(),
                by,
            })
        }
        PipelineAction::ReadRows {
            topic_id,
            variable_name,
            by,
            ..
        } => {
            let schema = ctx.schema(require_topic_id(topic_id)?)?;
            if variable_name.trim().is_empty() {
                return Err(compile_error("read-rows variable name is required"));
            }
            let by = compile_storage_condition(by, &schema, ctx)?;
            Ok(CompiledAction::ReadRows {
                action_id,
                defined_as,
                schema,
                variable_name: variable_name.trim().to_string(),
                by,
            })
        }
        PipelineAction::ReadFactor {
            topic_id,
            variable_name,
            factor_id,
            arithmetic,
            by,
            ..
        } => {
            let schema = ctx.schema(require_topic_id(topic_id)?)?;
            if variable_name.trim().is_empty() {
                return Err(compile_error("read-factor variable name is required"));
            }
            let (factor, column_name) = find_column_factor(&schema, factor_id)?;
            let by = compile_storage_condition(by, &schema, ctx)?;
            Ok(CompiledAction::ReadFactor {
                action_id,
                defined_as,
                schema,
                variable_name: variable_name.trim().to_string(),
                factor: factor.clone(),
                column_name,
                arithmetic: arithmetic.unwrap_or(AggregateArithmetic::None),
                by,
            })
        }
        PipelineAction::ReadFactors {
            topic_id,
            variable_name,
            factor_id,
            by,
            ..
        } => {
            let schema = ctx.schema(require_topic_id(topic_id)?)?;
            if variable_name.trim().is_empty() {
                return Err(compile_error("read-factors variable name is required"));
            }
            let (factor, column_name) = find_column_factor(&schema, factor_id)?;
            let by = compile_storage_condition(by, &schema, ctx)?;
            Ok(CompiledAction::ReadFactors {
                action_id,
                defined_as,
                schema,
                variable_name: variable_name.trim().to_string(),
                factor: factor.clone(),
                column_name,
                by,
            })
        }
        PipelineAction::Exists {
            topic_id,
            variable_name,
            by,
            ..
        } => {
            let schema = ctx.schema(require_topic_id(topic_id)?)?;
            if variable_name.trim().is_empty() {
                return Err(compile_error("exists variable name is required"));
            }
            let by = compile_storage_condition(by, &schema, ctx)?;
            Ok(CompiledAction::Exists {
                action_id,
                defined_as,
                schema,
                variable_name: variable_name.trim().to_string(),
                by,
            })
        }
        PipelineAction::InsertRow {
            topic_id,
            mapping,
            accumulate_mode,
            ..
        } => {
            let schema = ctx.schema(require_topic_id(topic_id)?)?;
            let mode = normalize_accumulate_mode(ActionType::InsertRow, *accumulate_mode);
            let mapping = compile_mapping(&schema, mapping, mode, ctx)?;
            Ok(CompiledAction::InsertRow {
                action_id,
                defined_as,
                schema,
                mapping,
            })
        }
        PipelineAction::InsertOrMergeRow {
            topic_id,
            mapping,
            by,
            accumulate_mode,
            ..
        } => {
            let schema = ctx.schema(require_topic_id(topic_id)?)?;
            let by = compile_storage_condition(by, &schema, ctx)?;
            let mode = normalize_accumulate_mode(ActionType::InsertOrMergeRow, *accumulate_mode);
            let mapping = compile_mapping(&schema, mapping, mode, ctx)?;
            Ok(CompiledAction::InsertOrMergeRow {
                action_id,
                defined_as,
                schema,
                by,
                mapping,
            })
        }
        PipelineAction::MergeRow {
            topic_id,
            mapping,
            by,
            accumulate_mode,
            ..
        } => {
            let schema = ctx.schema(require_topic_id(topic_id)?)?;
            let by = compile_storage_condition(by, &schema, ctx)?;
            let mode = normalize_accumulate_mode(ActionType::MergeRow, *accumulate_mode);
            let mapping = compile_mapping(&schema, mapping, mode, ctx)?;
            Ok(CompiledAction::MergeRow {
                action_id,
                defined_as,
                schema,
                by,
                mapping,
            })
        }
        PipelineAction::WriteFactor {
            topic_id,
            factor_id,
            source,
            arithmetic,
            by,
            accumulate_mode,
            ..
        } => {
            let schema = ctx.schema(require_topic_id(topic_id)?)?;
            let by = compile_storage_condition(by, &schema, ctx)?;
            let mapping_factor = crate::model::MappingFactor {
                source: source.clone(),
                factor_id: factor_id.clone(),
                arithmetic: *arithmetic,
            };
            let mode = normalize_accumulate_mode(ActionType::WriteFactor, *accumulate_mode);
            let mapping = compile_mapping(&schema, &[mapping_factor], mode, ctx)?;
            Ok(CompiledAction::WriteFactor {
                action_id,
                defined_as,
                schema,
                by,
                mapping,
            })
        }
        PipelineAction::DeleteRow { topic_id, by, .. } => {
            let schema = ctx.schema(require_topic_id(topic_id)?)?;
            let by = compile_storage_condition(by, &schema, ctx)?;
            Ok(CompiledAction::DeleteRow {
                action_id,
                defined_as,
                schema,
                by,
            })
        }
        PipelineAction::DeleteRows { topic_id, by, .. } => {
            let schema = ctx.schema(require_topic_id(topic_id)?)?;
            let by = compile_storage_condition(by, &schema, ctx)?;
            Ok(CompiledAction::DeleteRows {
                action_id,
                defined_as,
                schema,
                by,
            })
        }
    }
}

#[allow(dead_code)]
fn _ensure_accumulate_mode(_: AccumulateMode, _: ExternalWriterId, _: DataError) {}
