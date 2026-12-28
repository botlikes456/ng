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

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;
    use serde_json::json;

    fn timestamp() -> NaiveDateTime {
        NaiveDate::from_ymd_opt(2026, 1, 2)
            .unwrap()
            .and_hms_opt(3, 4, 5)
            .unwrap()
    }

    #[test]
    fn pipeline_enums_round_trip_and_default() {
        assert_eq!(AlarmActionSeverity::default(), AlarmActionSeverity::Medium);
        for (value, name) in [
            (AlarmActionSeverity::Low, "low"),
            (AlarmActionSeverity::Medium, "medium"),
            (AlarmActionSeverity::High, "high"),
            (AlarmActionSeverity::Critical, "critical"),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), format!("\"{name}\""));
            let decoded: AlarmActionSeverity =
                serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(decoded, value);
        }
        assert_eq!(PipelineTriggerType::default(), PipelineTriggerType::Insert);
        for (value, name) in [
            (PipelineTriggerType::Insert, "insert"),
            (PipelineTriggerType::Merge, "merge"),
            (PipelineTriggerType::InsertOrMerge, "insert-or-merge"),
            (PipelineTriggerType::Delete, "delete"),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), format!("\"{name}\""));
            let decoded: PipelineTriggerType =
                serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(decoded, value);
        }
        assert_eq!(AggregateArithmetic::default(), AggregateArithmetic::None);
        for (value, name) in [
            (AggregateArithmetic::None, "none"),
            (AggregateArithmetic::Count, "count"),
            (AggregateArithmetic::Sum, "sum"),
            (AggregateArithmetic::Avg, "avg"),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), format!("\"{name}\""));
            let decoded: AggregateArithmetic =
                serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(decoded, value);
        }
        assert_eq!(AccumulateMode::default(), AccumulateMode::Standard);
        for (value, name) in [
            (AccumulateMode::Standard, "standard"),
            (AccumulateMode::Reverse, "reverse"),
            (AccumulateMode::Cumulate, "cumulate"),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), format!("\"{name}\""));
            let decoded: AccumulateMode =
                serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(decoded, value);
        }
        for (value, name) in [
            (ActionType::Alarm, "alarm"),
            (ActionType::CopyToMemory, "copy-to-memory"),
            (ActionType::WriteToExternal, "write-to-external"),
            (ActionType::ReadRow, "read-row"),
            (ActionType::ReadRows, "read-rows"),
            (ActionType::ReadFactor, "read-factor"),
            (ActionType::ReadFactors, "read-factors"),
            (ActionType::Exists, "exists"),
            (ActionType::InsertRow, "insert-row"),
            (ActionType::InsertOrMergeRow, "insert-or-merge-row"),
            (ActionType::MergeRow, "merge-row"),
            (ActionType::WriteFactor, "write-factor"),
            (ActionType::DeleteRow, "delete-row"),
            (ActionType::DeleteRows, "delete-rows"),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), format!("\"{name}\""));
            let decoded: ActionType = serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(decoded, value);
            assert_eq!(
                value.is_read(),
                matches!(
                    value,
                    ActionType::ReadRow
                        | ActionType::ReadRows
                        | ActionType::ReadFactor
                        | ActionType::ReadFactors
                        | ActionType::Exists
                )
            );
            assert_eq!(
                value.is_write(),
                matches!(
                    value,
                    ActionType::InsertRow
                        | ActionType::InsertOrMergeRow
                        | ActionType::MergeRow
                        | ActionType::WriteFactor
                )
            );
            assert_eq!(
                value.is_delete(),
                matches!(value, ActionType::DeleteRow | ActionType::DeleteRows)
            );
            assert_eq!(
                value.is_system(),
                matches!(
                    value,
                    ActionType::Alarm | ActionType::CopyToMemory | ActionType::WriteToExternal
                )
            );
        }
    }

    #[test]
    fn mapping_factor_and_action_helpers_cover_all_variants() {
        let default_mapping: MappingFactor = serde_json::from_value(json!({})).unwrap();
        assert_eq!(
            default_mapping,
            MappingFactor {
                source: None,
                factor_id: FactorId::default(),
                arithmetic: None,
            }
        );
        let mapping = MappingFactor {
            source: Some(Parameter::constant("1")),
            factor_id: FactorId::new("f-1"),
            arithmetic: Some(AggregateArithmetic::Sum),
        };
        let mapping_value = serde_json::to_value(&mapping).unwrap();
        assert_eq!(mapping_value["factorId"], json!("f-1"));
        assert_eq!(
            serde_json::from_value::<MappingFactor>(mapping_value).unwrap(),
            mapping
        );

        let joint = ParameterJoint::default();
        let action_id = |value: &str| PipelineActionId::new(value);
        let topic_id = TopicId::new("t-1");
        let actions = vec![
            (
                PipelineAction::Alarm {
                    action_id: action_id("a-1"),
                    conditional: true,
                    on: Some(joint.clone()),
                    severity: AlarmActionSeverity::High,
                    message: Some("alert".to_string()),
                },
                ActionType::Alarm,
                "alarm",
            ),
            (
                PipelineAction::CopyToMemory {
                    action_id: action_id("a-2"),
                    variable_name: "v".to_string(),
                    source: Some(Parameter::constant("x")),
                },
                ActionType::CopyToMemory,
                "copy-to-memory",
            ),
            (
                PipelineAction::WriteToExternal {
                    action_id: action_id("a-3"),
                    external_writer_id: ExternalWriterId::new("w-1"),
                    event_code: Some("e".to_string()),
                },
                ActionType::WriteToExternal,
                "write-to-external",
            ),
            (
                PipelineAction::ReadRow {
                    action_id: action_id("a-4"),
                    topic_id: topic_id.clone(),
                    variable_name: "r".to_string(),
                    by: Some(joint.clone()),
                },
                ActionType::ReadRow,
                "read-row",
            ),
            (
                PipelineAction::ReadRows {
                    action_id: action_id("a-5"),
                    topic_id: topic_id.clone(),
                    variable_name: "rs".to_string(),
                    by: Some(joint.clone()),
                },
                ActionType::ReadRows,
                "read-rows",
            ),
            (
                PipelineAction::ReadFactor {
                    action_id: action_id("a-6"),
                    topic_id: topic_id.clone(),
                    variable_name: "rf".to_string(),
                    factor_id: FactorId::new("f-1"),
                    arithmetic: Some(AggregateArithmetic::Avg),
                    by: Some(joint.clone()),
                },
                ActionType::ReadFactor,
                "read-factor",
            ),
            (
                PipelineAction::ReadFactors {
                    action_id: action_id("a-7"),
                    topic_id: topic_id.clone(),
                    variable_name: "rfs".to_string(),
                    factor_id: FactorId::new("f-1"),
                    by: Some(joint.clone()),
                },
                ActionType::ReadFactors,
                "read-factors",
            ),
            (
                PipelineAction::Exists {
                    action_id: action_id("a-8"),
                    topic_id: topic_id.clone(),
                    variable_name: "ex".to_string(),
                    by: Some(joint.clone()),
                },
                ActionType::Exists,
                "exists",
            ),
            (
                PipelineAction::InsertRow {
                    action_id: action_id("a-9"),
                    topic_id: topic_id.clone(),
                    mapping: vec![mapping.clone()],
                    accumulate_mode: AccumulateMode::Standard,
                },
                ActionType::InsertRow,
                "insert-row",
            ),
            (
                PipelineAction::InsertOrMergeRow {
                    action_id: action_id("a-10"),
                    topic_id: topic_id.clone(),
                    mapping: vec![mapping.clone()],
                    by: Some(joint.clone()),
                    accumulate_mode: AccumulateMode::Reverse,
                },
                ActionType::InsertOrMergeRow,
                "insert-or-merge-row",
            ),
            (
                PipelineAction::MergeRow {
                    action_id: action_id("a-11"),
                    topic_id: topic_id.clone(),
                    mapping: vec![mapping.clone()],
                    by: Some(joint.clone()),
                    accumulate_mode: AccumulateMode::Cumulate,
                },
                ActionType::MergeRow,
                "merge-row",
            ),
            (
                PipelineAction::WriteFactor {
                    action_id: action_id("a-12"),
                    topic_id: topic_id.clone(),
                    factor_id: FactorId::new("f-1"),
                    source: Some(Parameter::constant("1")),
                    arithmetic: Some(AggregateArithmetic::Count),
                    by: Some(joint.clone()),
                    accumulate_mode: AccumulateMode::Standard,
                },
                ActionType::WriteFactor,
                "write-factor",
            ),
            (
                PipelineAction::DeleteRow {
                    action_id: action_id("a-13"),
                    topic_id: topic_id.clone(),
                    by: Some(joint.clone()),
                },
                ActionType::DeleteRow,
                "delete-row",
            ),
            (
                PipelineAction::DeleteRows {
                    action_id: action_id("a-14"),
                    topic_id: topic_id.clone(),
                    by: Some(joint.clone()),
                },
                ActionType::DeleteRows,
                "delete-rows",
            ),
        ];

        for (mut action, expected_type, type_name) in actions {
            assert_eq!(action.action_type(), expected_type);
            let expected_id = action.action_id().clone();
            let value = serde_json::to_value(&action).unwrap();
            assert_eq!(value["type"], json!(type_name));
            assert_eq!(value["actionId"], json!(expected_id.as_str()));
            let decoded: PipelineAction = serde_json::from_value(value).unwrap();
            assert_eq!(decoded, action);
            assert_eq!(action.topic_id().is_some(), !expected_type.is_system());
            assert_eq!(
                action.by().is_some(),
                matches!(
                    expected_type,
                    ActionType::ReadRow
                        | ActionType::ReadRows
                        | ActionType::ReadFactor
                        | ActionType::ReadFactors
                        | ActionType::Exists
                        | ActionType::InsertOrMergeRow
                        | ActionType::MergeRow
                        | ActionType::WriteFactor
                        | ActionType::DeleteRow
                        | ActionType::DeleteRows
                )
            );
            let replacement = PipelineActionId::new(format!("new-{}", expected_id.as_str()));
            action.set_action_id(replacement.clone());
            assert_eq!(action.action_id(), &replacement);
        }

        let by_none = PipelineAction::ReadRow {
            action_id: PipelineActionId::new("a-none"),
            topic_id: TopicId::new("t-1"),
            variable_name: "v".to_string(),
            by: None,
        };
        assert!(by_none.by().is_none());
        assert_eq!(by_none.topic_id(), Some(&TopicId::new("t-1")));
        assert_eq!(by_none.action_type(), ActionType::ReadRow);
        let by_set = PipelineAction::DeleteRow {
            action_id: PipelineActionId::new("a-set"),
            topic_id: TopicId::new("t-1"),
            by: Some(joint.clone()),
        };
        assert_eq!(by_set.by(), Some(&joint));
        let alarm = PipelineAction::Alarm {
            action_id: PipelineActionId::new("a-alarm"),
            conditional: false,
            on: None,
            severity: AlarmActionSeverity::Low,
            message: None,
        };
        assert!(alarm.topic_id().is_none());
        assert!(alarm.by().is_none());
    }

    #[test]
    fn pipeline_stages_units_defaults_and_round_trip() {
        let unit_default: PipelineUnit = serde_json::from_value(json!({})).unwrap();
        assert_eq!(unit_default, PipelineUnit::default());
        let stage_default: PipelineStage = serde_json::from_value(json!({})).unwrap();
        assert_eq!(stage_default, PipelineStage::default());
        assert_eq!(PipelineStage::default().units.len(), 0);

        let action = PipelineAction::CopyToMemory {
            action_id: PipelineActionId::new("a-1"),
            variable_name: "v".to_string(),
            source: Some(Parameter::constant("x")),
        };
        let unit = PipelineUnit {
            unit_id: PipelineUnitId::new("u-1"),
            name: "unit".to_string(),
            loop_variable_name: Some("item".to_string()),
            conditional: true,
            on: Some(ParameterJoint::default()),
            actions: vec![action],
        };
        let unit_value = serde_json::to_value(&unit).unwrap();
        assert!(unit_value.get("actions").is_none());
        assert_eq!(unit_value["do"].as_array().unwrap().len(), 1);
        assert_eq!(unit_value["loopVariableName"], json!("item"));
        assert_eq!(
            serde_json::from_value::<PipelineUnit>(unit_value).unwrap(),
            unit
        );

        let stage = PipelineStage {
            stage_id: PipelineStageId::new("s-1"),
            name: "stage".to_string(),
            conditional: true,
            on: Some(ParameterJoint::default()),
            units: vec![unit],
        };
        let stage_value = serde_json::to_value(&stage).unwrap();
        assert_eq!(stage_value["stageId"], json!("s-1"));
        assert_eq!(
            serde_json::from_value::<PipelineStage>(stage_value).unwrap(),
            stage
        );
    }

    #[test]
    fn pipeline_defaults_and_trigger_matching_matrix() {
        let default_pipeline = Pipeline::default();
        assert_eq!(default_pipeline.version, 1);
        assert!(!default_pipeline.is_enabled());
        assert_eq!(default_pipeline.trigger_type, None);
        let parsed: Pipeline = serde_json::from_value(json!({})).unwrap();
        assert_eq!(parsed, default_pipeline);

        let stage = PipelineStage {
            stage_id: PipelineStageId::new("s-1"),
            name: "stage".to_string(),
            conditional: false,
            on: None,
            units: Vec::new(),
        };
        let pipeline = Pipeline {
            pipeline_id: PipelineId::new("p-1"),
            topic_id: TopicId::new("t-1"),
            name: "pipeline".to_string(),
            trigger_type: Some(PipelineTriggerType::InsertOrMerge),
            conditional: true,
            on: Some(ParameterJoint::default()),
            stages: vec![stage],
            enabled: Some(true),
            validated: Some(true),
            tenant_id: TenantId::new("tenant-1"),
            created_at: Some(timestamp()),
            created_by: Some("u-1".to_string()),
            last_modified_at: Some(timestamp()),
            last_modified_by: Some("u-2".to_string()),
            version: 2,
        };
        assert!(pipeline.is_enabled());
        let encoded = serde_json::to_value(&pipeline).unwrap();
        assert_eq!(encoded["pipelineId"], json!("p-1"));
        assert_eq!(encoded["tenantId"], json!("tenant-1"));
        assert_eq!(encoded["type"], json!("insert-or-merge"));
        let decoded: Pipeline = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, pipeline);

        let trigger_types = [
            PipelineTriggerType::Delete,
            PipelineTriggerType::Insert,
            PipelineTriggerType::Merge,
            PipelineTriggerType::InsertOrMerge,
        ];
        for enabled in [None, Some(false)] {
            let pipeline = Pipeline {
                enabled,
                trigger_type: Some(PipelineTriggerType::InsertOrMerge),
                ..Pipeline::default()
            };
            assert!(!pipeline.is_enabled());
            for trigger in trigger_types {
                assert!(!pipeline.should_run(trigger));
            }
        }
        for configured in [
            None,
            Some(PipelineTriggerType::Insert),
            Some(PipelineTriggerType::Merge),
            Some(PipelineTriggerType::InsertOrMerge),
            Some(PipelineTriggerType::Delete),
        ] {
            let pipeline = Pipeline {
                enabled: Some(true),
                trigger_type: configured,
                ..Pipeline::default()
            };
            for trigger in trigger_types {
                let expected = match trigger {
                    PipelineTriggerType::Delete => configured == Some(PipelineTriggerType::Delete),
                    PipelineTriggerType::Insert => matches!(
                        configured,
                        Some(PipelineTriggerType::Insert | PipelineTriggerType::InsertOrMerge)
                    ),
                    PipelineTriggerType::Merge => matches!(
                        configured,
                        Some(PipelineTriggerType::Merge | PipelineTriggerType::InsertOrMerge)
                    ),
                    PipelineTriggerType::InsertOrMerge => {
                        configured == Some(PipelineTriggerType::InsertOrMerge)
                    }
                };
                assert_eq!(pipeline.should_run(trigger), expected);
            }
        }
    }
}
