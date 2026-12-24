use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize};

use super::ids::{FactorId, TopicId};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ParameterKind {
    Topic,
    Constant,
    Computed,
    Variable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ParameterComputeType {
    None,
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulus,
    YearOf,
    HalfYearOf,
    QuarterOf,
    MonthOf,
    WeekOfYear,
    WeekOfMonth,
    DayOfMonth,
    DayOfWeek,
    CaseThen,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VariablePredefineFunctions {
    #[serde(rename = "&nextSeq")]
    NextSeq,
    #[serde(rename = "&count")]
    Count,
    #[serde(rename = "&length")]
    Length,
    #[serde(rename = "&sum")]
    Sum,
    #[serde(rename = "&join")]
    Join,
    #[serde(rename = "&max")]
    Max,
    #[serde(rename = "&min")]
    Min,
    #[serde(rename = "&old")]
    FromPreviousTriggerData,
    #[serde(rename = "&distinct")]
    Distinct,
    #[serde(rename = "&firstRow")]
    FirstRow,
    #[serde(rename = "&dayDiff")]
    DayDiff,
    #[serde(rename = "&monthDiff")]
    MonthDiff,
    #[serde(rename = "&yearDiff")]
    YearDiff,
    #[serde(rename = "&moveDate")]
    MoveDate,
    #[serde(rename = "&fmtDate")]
    DateFormat,
    #[serde(rename = "&now")]
    Now,
    #[serde(rename = "&combineDateTime")]
    CombineDateTime,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "lowercase",
    rename_all_fields = "camelCase"
)]
pub enum Parameter {
    Topic {
        #[serde(default)]
        conditional: bool,
        #[serde(default)]
        on: Option<ParameterJoint>,
        #[serde(default)]
        topic_id: TopicId,
        #[serde(default)]
        factor_id: FactorId,
    },
    Constant {
        #[serde(default)]
        conditional: bool,
        #[serde(default)]
        on: Option<ParameterJoint>,
        #[serde(default)]
        value: Option<String>,
    },
    Computed {
        #[serde(default)]
        conditional: bool,
        #[serde(default)]
        on: Option<ParameterJoint>,
        #[serde(rename = "type", default)]
        compute_type: Option<ParameterComputeType>,
        #[serde(default)]
        parameters: Vec<Parameter>,
    },
    Variable {
        #[serde(default)]
        conditional: bool,
        #[serde(default)]
        on: Option<ParameterJoint>,
        #[serde(default)]
        variable_name: Option<String>,
        #[serde(default)]
        factor_name: Option<String>,
    },
}

impl Parameter {
    pub fn kind(&self) -> ParameterKind {
        match self {
            Self::Topic { .. } => ParameterKind::Topic,
            Self::Constant { .. } => ParameterKind::Constant,
            Self::Computed { .. } => ParameterKind::Computed,
            Self::Variable { .. } => ParameterKind::Variable,
        }
    }

    pub fn conditional(&self) -> bool {
        match self {
            Self::Topic { conditional, .. }
            | Self::Constant { conditional, .. }
            | Self::Computed { conditional, .. }
            | Self::Variable { conditional, .. } => *conditional,
        }
    }

    pub fn on(&self) -> Option<&ParameterJoint> {
        match self {
            Self::Topic { on, .. }
            | Self::Constant { on, .. }
            | Self::Computed { on, .. }
            | Self::Variable { on, .. } => on.as_ref(),
        }
    }

    pub fn constant(value: impl Into<String>) -> Self {
        Self::Constant {
            conditional: false,
            on: None,
            value: Some(value.into()),
        }
    }

    pub fn variable(variable_name: impl Into<String>, factor_name: Option<String>) -> Self {
        Self::Variable {
            conditional: false,
            on: None,
            variable_name: Some(variable_name.into()),
            factor_name,
        }
    }

    pub fn topic_factor(topic_id: impl Into<TopicId>, factor_id: impl Into<FactorId>) -> Self {
        Self::Topic {
            conditional: false,
            on: None,
            topic_id: topic_id.into(),
            factor_id: factor_id.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ParameterJointType {
    #[default]
    And,
    Or,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParameterJoint {
    #[serde(default)]
    pub joint_type: ParameterJointType,
    #[serde(default)]
    pub filters: Vec<ParameterCondition>,
}

impl Default for ParameterJoint {
    fn default() -> Self {
        Self {
            joint_type: ParameterJointType::And,
            filters: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ParameterExpressionOperator {
    Empty,
    NotEmpty,
    Equals,
    NotEquals,
    Less,
    LessEquals,
    More,
    MoreEquals,
    In,
    NotIn,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParameterExpression {
    #[serde(default)]
    pub left: Option<Parameter>,
    #[serde(default)]
    pub operator: Option<ParameterExpressionOperator>,
    #[serde(default)]
    pub right: Option<Parameter>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ParameterCondition {
    Joint(ParameterJoint),
    Expression(ParameterExpression),
}

impl ParameterCondition {
    pub fn as_joint(&self) -> Option<&ParameterJoint> {
        match self {
            Self::Joint(joint) => Some(joint),
            Self::Expression(_) => None,
        }
    }

    pub fn as_expression(&self) -> Option<&ParameterExpression> {
        match self {
            Self::Joint(_) => None,
            Self::Expression(expression) => Some(expression),
        }
    }
}

impl Serialize for ParameterCondition {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Joint(joint) => joint.serialize(serializer),
            Self::Expression(expression) => expression.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for ParameterCondition {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        let is_joint = value
            .as_object()
            .map(|object| object.contains_key("jointType") || object.contains_key("filters"))
            .unwrap_or(false);
        if is_joint {
            ParameterJoint::deserialize(value)
                .map(Self::Joint)
                .map_err(D::Error::custom)
        } else {
            ParameterExpression::deserialize(value)
                .map(Self::Expression)
                .map_err(D::Error::custom)
        }
    }
}

impl From<ParameterJoint> for ParameterCondition {
    fn from(value: ParameterJoint) -> Self {
        Self::Joint(value)
    }
}

impl From<ParameterExpression> for ParameterCondition {
    fn from(value: ParameterExpression) -> Self {
        Self::Expression(value)
    }
}
