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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parameter_enums_round_trip_and_default() {
        for (value, name) in [
            (ParameterKind::Topic, "topic"),
            (ParameterKind::Constant, "constant"),
            (ParameterKind::Computed, "computed"),
            (ParameterKind::Variable, "variable"),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), format!("\"{name}\""));
            let decoded: ParameterKind = serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(decoded, value);
        }
        for (value, name) in [
            (ParameterComputeType::None, "none"),
            (ParameterComputeType::Add, "add"),
            (ParameterComputeType::Subtract, "subtract"),
            (ParameterComputeType::Multiply, "multiply"),
            (ParameterComputeType::Divide, "divide"),
            (ParameterComputeType::Modulus, "modulus"),
            (ParameterComputeType::YearOf, "year-of"),
            (ParameterComputeType::HalfYearOf, "half-year-of"),
            (ParameterComputeType::QuarterOf, "quarter-of"),
            (ParameterComputeType::MonthOf, "month-of"),
            (ParameterComputeType::WeekOfYear, "week-of-year"),
            (ParameterComputeType::WeekOfMonth, "week-of-month"),
            (ParameterComputeType::DayOfMonth, "day-of-month"),
            (ParameterComputeType::DayOfWeek, "day-of-week"),
            (ParameterComputeType::CaseThen, "case-then"),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), format!("\"{name}\""));
            let decoded: ParameterComputeType =
                serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(decoded, value);
        }
        for (value, name) in [
            (VariablePredefineFunctions::NextSeq, "&nextSeq"),
            (VariablePredefineFunctions::Count, "&count"),
            (VariablePredefineFunctions::Length, "&length"),
            (VariablePredefineFunctions::Sum, "&sum"),
            (VariablePredefineFunctions::Join, "&join"),
            (VariablePredefineFunctions::Max, "&max"),
            (VariablePredefineFunctions::Min, "&min"),
            (VariablePredefineFunctions::FromPreviousTriggerData, "&old"),
            (VariablePredefineFunctions::Distinct, "&distinct"),
            (VariablePredefineFunctions::FirstRow, "&firstRow"),
            (VariablePredefineFunctions::DayDiff, "&dayDiff"),
            (VariablePredefineFunctions::MonthDiff, "&monthDiff"),
            (VariablePredefineFunctions::YearDiff, "&yearDiff"),
            (VariablePredefineFunctions::MoveDate, "&moveDate"),
            (VariablePredefineFunctions::DateFormat, "&fmtDate"),
            (VariablePredefineFunctions::Now, "&now"),
            (VariablePredefineFunctions::CombineDateTime, "&combineDateTime"),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), format!("\"{name}\""));
            let decoded: VariablePredefineFunctions =
                serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(decoded, value);
        }
        assert_eq!(ParameterJointType::default(), ParameterJointType::And);
        for (value, name) in [
            (ParameterJointType::And, "and"),
            (ParameterJointType::Or, "or"),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), format!("\"{name}\""));
            let decoded: ParameterJointType =
                serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(decoded, value);
        }
        for (value, name) in [
            (ParameterExpressionOperator::Empty, "empty"),
            (ParameterExpressionOperator::NotEmpty, "not-empty"),
            (ParameterExpressionOperator::Equals, "equals"),
            (ParameterExpressionOperator::NotEquals, "not-equals"),
            (ParameterExpressionOperator::Less, "less"),
            (ParameterExpressionOperator::LessEquals, "less-equals"),
            (ParameterExpressionOperator::More, "more"),
            (ParameterExpressionOperator::MoreEquals, "more-equals"),
            (ParameterExpressionOperator::In, "in"),
            (ParameterExpressionOperator::NotIn, "not-in"),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), format!("\"{name}\""));
            let decoded: ParameterExpressionOperator =
                serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(decoded, value);
        }
    }

    #[test]
    fn parameter_variants_serialize_and_accessors_work() {
        let topic = Parameter::topic_factor("t-1", "f-1");
        let topic_value = serde_json::to_value(&topic).unwrap();
        assert_eq!(topic_value["kind"], json!("topic"));
        assert_eq!(topic_value["conditional"], json!(false));
        assert!(topic_value["on"].is_null());
        assert_eq!(topic_value["topicId"], json!("t-1"));
        assert_eq!(topic_value["factorId"], json!("f-1"));
        let decoded: Parameter = serde_json::from_value(topic_value).unwrap();
        assert_eq!(decoded, topic);

        let constant = Parameter::constant("value");
        let constant_value = serde_json::to_value(&constant).unwrap();
        assert_eq!(constant_value["kind"], json!("constant"));
        assert_eq!(constant_value["value"], json!("value"));
        assert_eq!(
            serde_json::from_value::<Parameter>(constant_value).unwrap(),
            constant
        );

        let variable = Parameter::variable("v", Some("factor".to_string()));
        let variable_value = serde_json::to_value(&variable).unwrap();
        assert_eq!(variable_value["kind"], json!("variable"));
        assert_eq!(variable_value["variableName"], json!("v"));
        assert_eq!(variable_value["factorName"], json!("factor"));
        assert_eq!(
            serde_json::from_value::<Parameter>(variable_value).unwrap(),
            variable
        );

        let computed = Parameter::Computed {
            conditional: false,
            on: None,
            compute_type: Some(ParameterComputeType::Add),
            parameters: vec![Parameter::constant("1"), Parameter::constant("2")],
        };
        let computed_value = serde_json::to_value(&computed).unwrap();
        assert_eq!(computed_value["kind"], json!("computed"));
        assert_eq!(computed_value["type"], json!("add"));
        assert_eq!(computed_value["parameters"].as_array().unwrap().len(), 2);
        assert_eq!(
            serde_json::from_value::<Parameter>(computed_value).unwrap(),
            computed
        );

        let default_constant: Parameter = serde_json::from_value(json!({"kind": "constant"})).unwrap();
        assert_eq!(default_constant, Parameter::Constant { conditional: false, on: None, value: None });
        let default_topic: Parameter = serde_json::from_value(json!({"kind": "topic"})).unwrap();
        assert_eq!(
            default_topic,
            Parameter::Topic {
                conditional: false,
                on: None,
                topic_id: TopicId::default(),
                factor_id: FactorId::default()
            }
        );
        let default_computed: Parameter =
            serde_json::from_value(json!({"kind": "computed"})).unwrap();
        assert_eq!(
            default_computed,
            Parameter::Computed {
                conditional: false,
                on: None,
                compute_type: None,
                parameters: Vec::new()
            }
        );
        let default_variable: Parameter =
            serde_json::from_value(json!({"kind": "variable"})).unwrap();
        assert_eq!(
            default_variable,
            Parameter::Variable {
                conditional: false,
                on: None,
                variable_name: None,
                factor_name: None
            }
        );
        let unnamed_variable = Parameter::variable("only", None);
        assert_eq!(unnamed_variable.kind(), ParameterKind::Variable);
        assert!(!unnamed_variable.conditional());
        assert!(unnamed_variable.on().is_none());

        let joint = ParameterJoint::default();
        let cases = vec![
            (
                Parameter::Topic {
                    conditional: true,
                    on: Some(joint.clone()),
                    topic_id: TopicId::new("t"),
                    factor_id: FactorId::new("f"),
                },
                ParameterKind::Topic,
            ),
            (
                Parameter::Constant {
                    conditional: true,
                    on: Some(joint.clone()),
                    value: None,
                },
                ParameterKind::Constant,
            ),
            (
                Parameter::Computed {
                    conditional: true,
                    on: Some(joint.clone()),
                    compute_type: None,
                    parameters: Vec::new(),
                },
                ParameterKind::Computed,
            ),
            (
                Parameter::Variable {
                    conditional: true,
                    on: Some(joint.clone()),
                    variable_name: None,
                    factor_name: None,
                },
                ParameterKind::Variable,
            ),
        ];
        for (parameter, kind) in cases {
            assert_eq!(parameter.kind(), kind);
            assert!(parameter.conditional());
            assert_eq!(parameter.on(), Some(&joint));
        }
        assert_eq!(Parameter::constant("c").kind(), ParameterKind::Constant);
    }

    #[test]
    fn parameter_with_conditions_round_trips() {
        let joint = ParameterJoint {
            joint_type: ParameterJointType::Or,
            filters: vec![
                ParameterCondition::Expression(ParameterExpression {
                    left: Some(Parameter::constant("a")),
                    operator: Some(ParameterExpressionOperator::Equals),
                    right: Some(Parameter::constant("b")),
                }),
                ParameterCondition::Joint(ParameterJoint::default()),
            ],
        };
        let parameter = Parameter::Computed {
            conditional: true,
            on: Some(joint.clone()),
            compute_type: Some(ParameterComputeType::Add),
            parameters: vec![Parameter::constant("1"), Parameter::constant("2")],
        };
        let encoded = serde_json::to_string(&parameter).unwrap();
        let decoded: Parameter = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, parameter);
        let encoded_value = serde_json::to_value(&parameter).unwrap();
        let decoded: Parameter = serde_json::from_value(encoded_value).unwrap();
        assert_eq!(decoded, parameter);
        assert_eq!(parameter.on(), Some(&joint));

        let condition = ParameterCondition::Joint(joint.clone());
        let condition_text = serde_json::to_string(&condition).unwrap();
        let decoded: ParameterCondition = serde_json::from_str(&condition_text).unwrap();
        assert_eq!(decoded, condition);
        let expression = ParameterCondition::Expression(ParameterExpression {
            left: Some(Parameter::constant("a")),
            operator: Some(ParameterExpressionOperator::Equals),
            right: Some(Parameter::constant("b")),
        });
        let expression_text = serde_json::to_string(&expression).unwrap();
        let decoded: ParameterCondition = serde_json::from_str(&expression_text).unwrap();
        assert_eq!(decoded, expression);
    }

    #[test]
    fn parameter_joint_expression_and_condition_round_trip() {
        let default_joint = ParameterJoint::default();
        assert_eq!(default_joint.joint_type, ParameterJointType::And);
        assert!(default_joint.filters.is_empty());
        let parsed_joint: ParameterJoint = serde_json::from_value(json!({})).unwrap();
        assert_eq!(parsed_joint, default_joint);

        let expression = ParameterExpression {
            left: Some(Parameter::constant("10")),
            operator: Some(ParameterExpressionOperator::LessEquals),
            right: Some(Parameter::topic_factor("t-1", "f-1")),
        };
        let empty_expression: ParameterExpression =
            serde_json::from_value(json!({})).unwrap();
        assert_eq!(
            empty_expression,
            ParameterExpression {
                left: None,
                operator: None,
                right: None
            }
        );
        let expression_value = serde_json::to_value(&expression).unwrap();
        assert_eq!(expression_value["operator"], json!("less-equals"));
        assert_eq!(
            serde_json::from_value::<ParameterExpression>(expression_value).unwrap(),
            expression
        );

        let nested_joint = ParameterJoint {
            joint_type: ParameterJointType::Or,
            filters: vec![
                ParameterCondition::Expression(expression.clone()),
                ParameterCondition::Joint(ParameterJoint::default()),
            ],
        };
        let joint_value = serde_json::to_value(&nested_joint).unwrap();
        assert_eq!(joint_value["jointType"], json!("or"));
        assert_eq!(joint_value["filters"].as_array().unwrap().len(), 2);
        let decoded_joint: ParameterJoint = serde_json::from_value(joint_value).unwrap();
        assert_eq!(decoded_joint, nested_joint);

        let joint_condition = ParameterCondition::from(nested_joint.clone());
        let expression_condition = ParameterCondition::from(expression.clone());
        assert!(joint_condition.as_joint().is_some());
        assert!(joint_condition.as_expression().is_none());
        assert!(expression_condition.as_expression().is_some());
        assert!(expression_condition.as_joint().is_none());
        assert_eq!(
            serde_json::to_value(&joint_condition).unwrap(),
            serde_json::to_value(&nested_joint).unwrap()
        );
        assert_eq!(
            serde_json::to_value(&expression_condition).unwrap(),
            serde_json::to_value(&expression).unwrap()
        );

        let decoded_expression: ParameterCondition =
            serde_json::from_value(json!({"operator": "equals", "left": {"kind": "constant", "value": "a"}}))
                .unwrap();
        assert!(decoded_expression.as_expression().is_some());
        assert_eq!(
            decoded_expression
                .as_expression()
                .unwrap()
                .operator,
            Some(ParameterExpressionOperator::Equals)
        );
        let by_joint_type: ParameterCondition =
            serde_json::from_value(json!({"jointType": "and"})).unwrap();
        assert!(by_joint_type.as_joint().is_some());
        let by_filters: ParameterCondition =
            serde_json::from_value(json!({"filters": []})).unwrap();
        assert!(by_filters.as_joint().is_some());
        let nested_condition: ParameterCondition = serde_json::from_value(json!({
            "jointType": "and",
            "filters": [
                {"operator": "equals"},
                {"jointType": "or", "filters": []}
            ]
        }))
        .unwrap();
        assert!(nested_condition.as_joint().is_some());
        assert!(serde_json::from_value::<ParameterCondition>(json!([1, 2])).is_err());
        assert!(serde_json::from_value::<ParameterCondition>(json!({"jointType": "bogus"})).is_err());
        assert!(serde_json::from_value::<ParameterCondition>(json!({"operator": "bogus"})).is_err());
        assert!(serde_json::from_str::<ParameterCondition>("not json").is_err());
    }
}
