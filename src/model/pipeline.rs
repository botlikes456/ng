use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};

use super::ids::{
    ExternalWriterId, FactorId, PipelineActionId, PipelineId, PipelineStageId, PipelineUnitId,
    TenantId, TopicId,
};
use super::parameter::{Parameter, ParameterJoint};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum AlarmActionSeverity {
    Low,
    #[default]
    Medium,
    High,
    Critical,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PipelineTriggerType {
    #[default]
    Insert,
    Merge,
    InsertOrMerge,
    Delete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum AggregateArithmetic {
    #[default]
    None,
    Count,
    Sum,
    Avg,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AccumulateMode {
    #[default]
    Standard,
    Reverse,
    Cumulate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ActionType {
    Alarm,
    CopyToMemory,
    WriteToExternal,
    ReadRow,
    ReadRows,
    ReadFactor,
    ReadFactors,
    Exists,
    InsertRow,
    InsertOrMergeRow,
    MergeRow,
    WriteFactor,
    DeleteRow,
    DeleteRows,
}

impl ActionType {
    pub fn is_read(self) -> bool {
        matches!(
            self,
            Self::ReadRow | Self::ReadRows | Self::ReadFactor | Self::ReadFactors | Self::Exists
        )
    }

    pub fn is_write(self) -> bool {
        matches!(
            self,
            Self::InsertRow | Self::InsertOrMergeRow | Self::MergeRow | Self::WriteFactor
        )
    }

    pub fn is_delete(self) -> bool {
        matches!(self, Self::DeleteRow | Self::DeleteRows)
    }

    pub fn is_system(self) -> bool {
        matches!(
            self,
            Self::Alarm | Self::CopyToMemory | Self::WriteToExternal
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MappingFactor {
    #[serde(default)]
    pub source: Option<Parameter>,
    #[serde(default)]
    pub factor_id: FactorId,
    #[serde(default)]
    pub arithmetic: Option<AggregateArithmetic>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "kebab-case",
    rename_all_fields = "camelCase"
)]
pub enum PipelineAction {
    Alarm {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        conditional: bool,
        #[serde(default)]
        on: Option<ParameterJoint>,
        #[serde(default)]
        severity: AlarmActionSeverity,
        #[serde(default)]
        message: Option<String>,
    },
    CopyToMemory {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        variable_name: String,
        #[serde(default)]
        source: Option<Parameter>,
    },
    WriteToExternal {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        external_writer_id: ExternalWriterId,
        #[serde(default)]
        event_code: Option<String>,
    },
    ReadRow {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        topic_id: TopicId,
        #[serde(default)]
        variable_name: String,
        #[serde(default)]
        by: Option<ParameterJoint>,
    },
    ReadRows {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        topic_id: TopicId,
        #[serde(default)]
        variable_name: String,
        #[serde(default)]
        by: Option<ParameterJoint>,
    },
    ReadFactor {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        topic_id: TopicId,
        #[serde(default)]
        variable_name: String,
        #[serde(default)]
        factor_id: FactorId,
        #[serde(default)]
        arithmetic: Option<AggregateArithmetic>,
        #[serde(default)]
        by: Option<ParameterJoint>,
    },
    ReadFactors {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        topic_id: TopicId,
        #[serde(default)]
        variable_name: String,
        #[serde(default)]
        factor_id: FactorId,
        #[serde(default)]
        by: Option<ParameterJoint>,
    },
    Exists {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        topic_id: TopicId,
        #[serde(default)]
        variable_name: String,
        #[serde(default)]
        by: Option<ParameterJoint>,
    },
    InsertRow {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        topic_id: TopicId,
        #[serde(default)]
        mapping: Vec<MappingFactor>,
        #[serde(default)]
        accumulate_mode: AccumulateMode,
    },
    InsertOrMergeRow {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        topic_id: TopicId,
        #[serde(default)]
        mapping: Vec<MappingFactor>,
        #[serde(default)]
        by: Option<ParameterJoint>,
        #[serde(default)]
        accumulate_mode: AccumulateMode,
    },
    MergeRow {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        topic_id: TopicId,
        #[serde(default)]
        mapping: Vec<MappingFactor>,
        #[serde(default)]
        by: Option<ParameterJoint>,
        #[serde(default)]
        accumulate_mode: AccumulateMode,
    },
    WriteFactor {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        topic_id: TopicId,
        #[serde(default)]
        factor_id: FactorId,
        #[serde(default)]
        source: Option<Parameter>,
        #[serde(default)]
        arithmetic: Option<AggregateArithmetic>,
        #[serde(default)]
        by: Option<ParameterJoint>,
        #[serde(default)]
        accumulate_mode: AccumulateMode,
    },
    DeleteRow {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        topic_id: TopicId,
        #[serde(default)]
        by: Option<ParameterJoint>,
    },
    DeleteRows {
        #[serde(default)]
        action_id: PipelineActionId,
        #[serde(default)]
        topic_id: TopicId,
        #[serde(default)]
        by: Option<ParameterJoint>,
    },
}

impl PipelineAction {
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

    pub fn topic_id(&self) -> Option<&TopicId> {
        match self {
            Self::ReadRow { topic_id, .. }
            | Self::ReadRows { topic_id, .. }
            | Self::ReadFactor { topic_id, .. }
            | Self::ReadFactors { topic_id, .. }
            | Self::Exists { topic_id, .. }
            | Self::InsertRow { topic_id, .. }
            | Self::InsertOrMergeRow { topic_id, .. }
            | Self::MergeRow { topic_id, .. }
            | Self::WriteFactor { topic_id, .. }
            | Self::DeleteRow { topic_id, .. }
            | Self::DeleteRows { topic_id, .. } => Some(topic_id),
            _ => None,
        }
    }

    pub fn set_action_id(&mut self, id: PipelineActionId) {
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
            | Self::DeleteRows { action_id, .. } => *action_id = id,
        }
    }

    pub fn by(&self) -> Option<&ParameterJoint> {
        match self {
            Self::ReadRow { by, .. }
            | Self::ReadRows { by, .. }
            | Self::ReadFactor { by, .. }
            | Self::ReadFactors { by, .. }
            | Self::Exists { by, .. }
            | Self::InsertOrMergeRow { by, .. }
            | Self::MergeRow { by, .. }
            | Self::WriteFactor { by, .. }
            | Self::DeleteRow { by, .. }
            | Self::DeleteRows { by, .. } => by.as_ref(),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineUnit {
    #[serde(default)]
    pub unit_id: PipelineUnitId,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub loop_variable_name: Option<String>,
    #[serde(default)]
    pub conditional: bool,
    #[serde(default)]
    pub on: Option<ParameterJoint>,
    #[serde(default, rename = "do")]
    pub actions: Vec<PipelineAction>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineStage {
    #[serde(default)]
    pub stage_id: PipelineStageId,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub conditional: bool,
    #[serde(default)]
    pub on: Option<ParameterJoint>,
    #[serde(default)]
    pub units: Vec<PipelineUnit>,
}

fn default_version() -> i64 {
    1
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pipeline {
    #[serde(default)]
    pub pipeline_id: PipelineId,
    #[serde(default)]
    pub topic_id: TopicId,
    #[serde(default)]
    pub name: String,
    #[serde(rename = "type", default)]
    pub trigger_type: Option<PipelineTriggerType>,
    #[serde(default)]
    pub conditional: bool,
    #[serde(default)]
    pub on: Option<ParameterJoint>,
    #[serde(default)]
    pub stages: Vec<PipelineStage>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub validated: Option<bool>,
    #[serde(default)]
    pub tenant_id: TenantId,
    #[serde(default)]
    pub created_at: Option<NaiveDateTime>,
    #[serde(default)]
    pub created_by: Option<String>,
    #[serde(default)]
    pub last_modified_at: Option<NaiveDateTime>,
    #[serde(default)]
    pub last_modified_by: Option<String>,
    #[serde(default = "default_version")]
    pub version: i64,
}

impl Default for Pipeline {
    fn default() -> Self {
        Self {
            pipeline_id: PipelineId::default(),
            topic_id: TopicId::default(),
            name: String::new(),
            trigger_type: None,
            conditional: false,
            on: None,
            stages: Vec::new(),
            enabled: None,
            validated: None,
            tenant_id: TenantId::default(),
            created_at: None,
            created_by: None,
            last_modified_at: None,
            last_modified_by: None,
            version: 1,
        }
    }
}

impl Pipeline {
    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(false)
    }

    pub fn should_run(&self, trigger_type: PipelineTriggerType) -> bool {
        if !self.is_enabled() {
            return false;
        }
        match trigger_type {
            PipelineTriggerType::Delete => self.trigger_type == Some(PipelineTriggerType::Delete),
            PipelineTriggerType::Insert => matches!(
                self.trigger_type,
                Some(PipelineTriggerType::Insert | PipelineTriggerType::InsertOrMerge)
            ),
            PipelineTriggerType::Merge => matches!(
                self.trigger_type,
                Some(PipelineTriggerType::Merge | PipelineTriggerType::InsertOrMerge)
            ),
            PipelineTriggerType::InsertOrMerge => {
                self.trigger_type == Some(PipelineTriggerType::InsertOrMerge)
            }
        }
    }
}
