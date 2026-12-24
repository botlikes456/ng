use std::cmp::Ordering;

use bigdecimal::BigDecimal;
use chrono::{NaiveDate, NaiveTime};

use crate::model::{
    Parameter, ParameterComputeType, ParameterCondition, ParameterExpressionOperator,
    ParameterJoint, ParameterJointType, Value,
};
use crate::storage::{
    ColumnRef, ComputedLiteral, ComputedOp, Condition, Criteria, CriteriaOp, Expr, Joint, JointOp,
    Literal,
};

use super::super::context::DataContext;
use super::super::error::DataError;
use super::parameter::{CompiledParameter, FactorLookup, compile_parameter};
use super::variables::{PipelineVariables, parse_value_as_date_time, parse_value_as_time};

#[derive(Clone, Debug)]
pub enum CompiledCondition {
    Joint {
        op: ParameterJointType,
        children: Vec<CompiledCondition>,
    },
    Expression {
        left: Box<CompiledParameter>,
        operator: ParameterExpressionOperator,
        right: Option<Box<CompiledParameter>>,
    },
}

pub fn compile_memory_joint(
    joint: &ParameterJoint,
    lookup: &dyn FactorLookup,
) -> Result<CompiledCondition, DataError> {
    let children = joint
        .filters
        .iter()
        .map(|child| compile_memory_condition(child, lookup))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(CompiledCondition::Joint {
        op: joint.joint_type,
        children,
    })
}

pub fn compile_prerequisite(
    conditional: bool,
    on: Option<&ParameterJoint>,
    lookup: &dyn FactorLookup,
) -> Result<Option<CompiledCondition>, DataError> {
    if !conditional {
        return Ok(None);
    }
    match on {
        Some(joint) if !joint.filters.is_empty() => Ok(Some(compile_memory_joint(joint, lookup)?)),
        _ => Ok(None),
    }
}

pub fn compile_memory_condition(
    condition: &ParameterCondition,
    lookup: &dyn FactorLookup,
) -> Result<CompiledCondition, DataError> {
    match condition {
        ParameterCondition::Joint(joint) => compile_memory_joint(joint, lookup),
        ParameterCondition::Expression(expression) => {
            let left = expression
                .left
                .as_ref()
                .ok_or_else(|| DataError::invalid_data("condition left parameter is required"))?;
            let operator = expression
                .operator
                .unwrap_or(ParameterExpressionOperator::Equals);
            let right = if matches!(
                operator,
                ParameterExpressionOperator::Empty | ParameterExpressionOperator::NotEmpty
            ) {
                None
            } else {
                let right = expression.right.as_ref().ok_or_else(|| {
                    DataError::invalid_data("condition right parameter is required")
                })?;
                Some(Box::new(compile_parameter(right, lookup)?))
            };
            Ok(CompiledCondition::Expression {
                left: Box::new(compile_parameter(left, lookup)?),
                operator,
                right,
            })
        }
    }
}

impl CompiledCondition {
    pub async fn evaluate(
        &self,
        variables: &PipelineVariables,
        ctx: &DataContext,
    ) -> Result<bool, DataError> {
        match self {
            Self::Joint { op, children } => match op {
                ParameterJointType::And => {
                    for child in children {
                        if !Box::pin(child.evaluate(variables, ctx)).await? {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                }
                ParameterJointType::Or => {
                    for child in children {
                        if Box::pin(child.evaluate(variables, ctx)).await? {
                            return Ok(true);
                        }
                    }
                    Ok(false)
                }
            },
            Self::Expression {
                left,
                operator,
                right,
            } => {
                let left_value = left.evaluate(variables, ctx).await?;
                if *operator == ParameterExpressionOperator::Empty {
                    return Ok(is_empty(&left_value));
                }
                if *operator == ParameterExpressionOperator::NotEmpty {
                    return Ok(!is_empty(&left_value));
                }
                let right_value = right
                    .as_ref()
                    .ok_or_else(|| {
                        DataError::invalid_data("condition right parameter is required")
                    })?
                    .evaluate(variables, ctx)
                    .await?;
                match operator {
                    ParameterExpressionOperator::Equals => {
                        Ok(value_equals(&left_value, &right_value))
                    }
                    ParameterExpressionOperator::NotEquals => {
                        Ok(!value_equals(&left_value, &right_value))
                    }
                    ParameterExpressionOperator::Less => {
                        compare_values(&left_value, &right_value, false, false)
                    }
                    ParameterExpressionOperator::LessEquals => {
                        compare_values(&left_value, &right_value, true, false)
                    }
                    ParameterExpressionOperator::More => {
                        compare_values(&left_value, &right_value, false, true)
                    }
                    ParameterExpressionOperator::MoreEquals => {
                        compare_values(&left_value, &right_value, true, true)
                    }
                    ParameterExpressionOperator::In => exists(&left_value, &right_value),
                    ParameterExpressionOperator::NotIn => Ok(!exists(&left_value, &right_value)?),
                    ParameterExpressionOperator::Empty | ParameterExpressionOperator::NotEmpty => {
                        unreachable!()
                    }
                }
            }
        }
    }
}

pub fn is_empty(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(text) => text.is_empty(),
        Value::Array(items) => items.is_empty(),
        Value::Object(map) => map.is_empty(),
        _ => false,
    }
}

fn parse_decimal(value: &Value) -> Option<BigDecimal> {
    match value {
        Value::Int(value) => Some(BigDecimal::from(*value)),
        Value::Decimal(value) => Some(value.clone()),
        Value::String(text) => text.trim().parse::<BigDecimal>().ok(),
        Value::Bool(value) => Some(BigDecimal::from(if *value { 1 } else { 0 })),
        _ => None,
    }
}

fn equals_bool(value: bool, other: &Value) -> bool {
    match other {
        Value::Bool(other) => value == *other,
        Value::Int(other) => (value && *other == 1) || (!value && *other == 0),
        Value::Decimal(other) => {
            (value && other == &BigDecimal::from(1)) || (!value && other == &BigDecimal::from(0))
        }
        Value::String(text) => {
            let text = text.trim().to_ascii_lowercase();
            if value {
                matches!(text.as_str(), "1" | "t" | "true" | "y" | "yes")
            } else {
                matches!(text.as_str(), "0" | "f" | "false" | "n" | "no")
            }
        }
        _ => false,
    }
}

fn equals_date(one: &Value, other: &Value) -> bool {
    let parse_date = |value: &Value| -> Option<NaiveDate> {
        match value {
            Value::Date(value) => Some(*value),
            Value::DateTime(value) => Some(value.date()),
            Value::String(text) => {
                super::super::date_time::parse_datetime_string(text).map(|value| value.date())
            }
            _ => None,
        }
    };
    match (parse_date(one), parse_date(other)) {
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

fn equals_time(one: &Value, other: &Value) -> bool {
    let parse_time = |value: &Value| -> Option<NaiveTime> { parse_value_as_time(value) };
    match (parse_time(one), parse_time(other)) {
        (Some(left), Some(right)) => left.with_nanosecond_zero() == right.with_nanosecond_zero(),
        _ => false,
    }
}

trait TimeWithoutMicros {
    fn with_nanosecond_zero(&self) -> NaiveTime;
}

impl TimeWithoutMicros for NaiveTime {
    fn with_nanosecond_zero(&self) -> NaiveTime {
        chrono::Timelike::with_nanosecond(self, 0).unwrap_or(*self)
    }
}

fn value_equals(one: &Value, other: &Value) -> bool {
    let one_empty =
        matches!(one, Value::Null) || matches!(one, Value::String(text) if text.is_empty());
    let other_empty =
        matches!(other, Value::Null) || matches!(other, Value::String(text) if text.is_empty());
    if one_empty {
        return other_empty;
    }
    if other_empty {
        return false;
    }
    if let Value::Bool(value) = one {
        return equals_bool(*value, other);
    }
    if let Value::Bool(value) = other {
        return equals_bool(*value, one);
    }
    if let (Some(left), Some(right)) = (parse_decimal(one), parse_decimal(other))
        && (!matches!(one, Value::String(_)) || !matches!(other, Value::String(_)))
    {
        return left == right;
    }
    match (one, other) {
        (Value::Time(_), _) | (_, Value::Time(_)) => equals_time(one, other),
        (Value::Date(_) | Value::DateTime(_), _) | (_, Value::Date(_) | Value::DateTime(_)) => {
            equals_date(one, other)
        }
        (Value::String(left), Value::String(right)) => left == right,
        (Value::String(left), Value::Int(right)) => left == &right.to_string(),
        (Value::Int(left), Value::String(right)) => &left.to_string() == right,
        (Value::Object(left), Value::Object(right)) => left == right,
        (Value::Array(left), Value::Array(right)) => left == right,
        _ => false,
    }
}

fn exists(one: &Value, other: &Value) -> Result<bool, DataError> {
    match other {
        Value::Null => Ok(false),
        Value::Array(items) => Ok(items.iter().any(|item| value_equals(one, item))),
        Value::String(text) => {
            if text.trim().is_empty() {
                Ok(false)
            } else {
                Ok(text
                    .split(',')
                    .map(str::trim)
                    .any(|part| value_equals(one, &Value::String(part.to_string()))))
            }
        }
        _ => Err(DataError::invalid_data(
            "in/not-in requires a list or comma-separated string",
        )),
    }
}

fn compare_values(
    one: &Value,
    other: &Value,
    allow_equals: bool,
    greater: bool,
) -> Result<bool, DataError> {
    if matches!(one, Value::Null) && matches!(other, Value::Null) {
        return Ok(allow_equals);
    }
    if matches!(one, Value::Null) {
        if is_comparable(other) {
            return Ok(!greater);
        }
        return Err(DataError::invalid_data("values are not comparable"));
    }
    if matches!(other, Value::Null) {
        if is_comparable(one) {
            return Ok(greater);
        }
        return Err(DataError::invalid_data("values are not comparable"));
    }
    let ordering = if let (Some(left), Some(right)) = (parse_decimal(one), parse_decimal(other)) {
        left.cmp(&right)
    } else if let (Some(left), Some(right)) = (parse_value_as_time(one), parse_value_as_time(other))
    {
        left.with_nanosecond_zero()
            .cmp(&right.with_nanosecond_zero())
    } else if let (Some(left), Some(right)) = (
        parse_value_as_date_time(one),
        parse_value_as_date_time(other),
    ) {
        left.date().cmp(&right.date())
    } else if let (Value::String(left), Value::String(right)) = (one, other) {
        left.cmp(right)
    } else {
        return Err(DataError::invalid_data(format!(
            "values[{one}] and[{other}] are not comparable"
        )));
    };
    Ok(if greater {
        if allow_equals {
            ordering != Ordering::Less
        } else {
            ordering == Ordering::Greater
        }
    } else if allow_equals {
        ordering != Ordering::Greater
    } else {
        ordering == Ordering::Less
    })
}

fn is_comparable(value: &Value) -> bool {
    matches!(
        value,
        Value::Int(_)
            | Value::Decimal(_)
            | Value::String(_)
            | Value::Date(_)
            | Value::Time(_)
            | Value::DateTime(_)
    )
}

// ---------------------------------------------------------------------------
// Storage condition compilation
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct StorageCondition {
    pub kind: StorageConditionKind,
}

#[derive(Clone, Debug)]
pub enum StorageConditionKind {
    Joint {
        op: JointOp,
        children: Vec<StorageCondition>,
    },
    Expression {
        left: StorageOperand,
        operator: ParameterExpressionOperator,
        right: Option<StorageOperand>,
    },
}

#[derive(Clone, Debug)]
pub enum StorageOperand {
    Column(ColumnRef),
    Value(Value),
    Memory(CompiledParameter),
    Computed {
        op: ComputedOp,
        args: Vec<StorageOperand>,
    },
    CaseThen {
        branches: Vec<(StorageCondition, StorageOperand)>,
        otherwise: Option<Box<StorageOperand>>,
    },
}

pub fn compile_storage_joint(
    joint: &ParameterJoint,
    target_schema: &super::super::topic_schema::TopicSchema,
    lookup: &dyn FactorLookup,
) -> Result<StorageCondition, DataError> {
    let children = joint
        .filters
        .iter()
        .map(|child| compile_storage_condition(child, target_schema, lookup))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(StorageCondition {
        kind: StorageConditionKind::Joint {
            op: match joint.joint_type {
                ParameterJointType::And => JointOp::And,
                ParameterJointType::Or => JointOp::Or,
            },
            children,
        },
    })
}

pub fn compile_storage_condition(
    condition: &ParameterCondition,
    target_schema: &super::super::topic_schema::TopicSchema,
    lookup: &dyn FactorLookup,
) -> Result<StorageCondition, DataError> {
    match condition {
        ParameterCondition::Joint(joint) => compile_storage_joint(joint, target_schema, lookup),
        ParameterCondition::Expression(expression) => {
            let left = expression
                .left
                .as_ref()
                .ok_or_else(|| DataError::invalid_data("condition left parameter is required"))?;
            let operator = expression
                .operator
                .unwrap_or(ParameterExpressionOperator::Equals);
            let right = if matches!(
                operator,
                ParameterExpressionOperator::Empty | ParameterExpressionOperator::NotEmpty
            ) {
                None
            } else {
                let right = expression.right.as_ref().ok_or_else(|| {
                    DataError::invalid_data("condition right parameter is required")
                })?;
                Some(compile_storage_operand(right, target_schema, lookup)?)
            };
            Ok(StorageCondition {
                kind: StorageConditionKind::Expression {
                    left: compile_storage_operand(left, target_schema, lookup)?,
                    operator,
                    right,
                },
            })
        }
    }
}

fn compile_storage_operand(
    parameter: &Parameter,
    target_schema: &super::super::topic_schema::TopicSchema,
    lookup: &dyn FactorLookup,
) -> Result<StorageOperand, DataError> {
    if let Parameter::Constant { value, .. } = parameter
        && let Some(value) = value
        && let Some(operand) = compile_storage_template(value, target_schema, lookup)?
    {
        return Ok(operand);
    }
    match parameter {
        Parameter::Topic {
            topic_id,
            factor_id,
            ..
        } => {
            if topic_id == &target_schema.topic().topic_id {
                let factor = target_schema
                    .factor_by_id(factor_id.as_str())
                    .ok_or_else(|| DataError::FactorNotFound {
                        topic_id: topic_id.to_string(),
                        factor_id: factor_id.to_string(),
                    })?;
                if target_schema.topic().is_raw() && !factor.flatten {
                    return Err(DataError::invalid_factor(format!(
                        "factor[name={}] on raw topic[{}] is not flatten and cannot be used on storage",
                        factor.name,
                        target_schema.topic().name
                    )));
                }
                let column = target_schema
                    .column_for_factor(&factor.name)
                    .ok_or_else(|| {
                        DataError::invalid_factor(format!(
                            "factor[name={}] is not a column factor on topic[{}]",
                            factor.name,
                            target_schema.topic().name
                        ))
                    })?;
                Ok(StorageOperand::Column(ColumnRef::new(column)))
            } else {
                Ok(StorageOperand::Memory(compile_parameter(
                    parameter, lookup,
                )?))
            }
        }
        Parameter::Computed {
            compute_type,
            parameters,
            ..
        } => {
            let Some(compute_type) = compute_type else {
                return Err(DataError::invalid_data(
                    "computed parameter type is required",
                ));
            };
            if *compute_type == ParameterComputeType::CaseThen {
                let mut branches = Vec::new();
                let mut otherwise: Option<Box<StorageOperand>> = None;
                for route in parameters {
                    let operand_route = parameter_without_condition(route);
                    let operand = compile_storage_operand(&operand_route, target_schema, lookup)?;
                    if route.conditional() {
                        if let Some(joint) = route.on() {
                            let condition = compile_storage_joint(joint, target_schema, lookup)?;
                            branches.push((condition, operand));
                        } else {
                            branches.push((
                                StorageCondition {
                                    kind: StorageConditionKind::Joint {
                                        op: JointOp::And,
                                        children: Vec::new(),
                                    },
                                },
                                operand,
                            ));
                        }
                    } else {
                        if otherwise.is_some() {
                            return Err(DataError::invalid_data(
                                "case-then supports at most one unconditional route",
                            ));
                        }
                        otherwise = Some(Box::new(operand));
                    }
                }
                return Ok(StorageOperand::CaseThen {
                    branches,
                    otherwise,
                });
            }
            let op = map_computed_op(*compute_type)?;
            let args = parameters
                .iter()
                .map(|child| compile_storage_operand(child, target_schema, lookup))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(StorageOperand::Computed { op, args })
        }
        _ => Ok(StorageOperand::Memory(compile_parameter(
            parameter, lookup,
        )?)),
    }
}

fn compile_storage_template(
    value: &str,
    target_schema: &super::super::topic_schema::TopicSchema,
    lookup: &dyn FactorLookup,
) -> Result<Option<StorageOperand>, DataError> {
    if !value.contains('{') || !value.contains('}') {
        return Ok(None);
    }
    let segments = super::parameter::parse_template(value);
    if segments.iter().all(|segment| segment.variable.is_none()) {
        return Ok(None);
    }
    let mut pieces: Vec<StorageOperand> = Vec::new();
    for segment in segments {
        if !segment.prefix.is_empty() {
            pieces.push(StorageOperand::Value(Value::String(segment.prefix)));
        }
        let Some(variable) = segment.variable else {
            continue;
        };
        let Some(operand) = compile_storage_variable(&variable, target_schema, lookup)? else {
            return Ok(None);
        };
        pieces.push(operand);
    }
    if pieces.is_empty() {
        return Ok(None);
    }
    if pieces.len() == 1 {
        Ok(pieces.pop())
    } else {
        Ok(Some(StorageOperand::Computed {
            op: ComputedOp::Concat,
            args: pieces,
        }))
    }
}

fn compile_storage_variable(
    variable: &str,
    target_schema: &super::super::topic_schema::TopicSchema,
    lookup: &dyn FactorLookup,
) -> Result<Option<StorageOperand>, DataError> {
    if variable == "&now" {
        let now_parameter = Parameter::constant("{&now}");
        return Ok(Some(StorageOperand::Memory(compile_parameter(
            &now_parameter,
            lookup,
        )?)));
    }
    for function_name in ["&yearDiff", "&monthDiff", "&dayDiff"] {
        if variable.starts_with(function_name) {
            let args = super::parameter::function_arguments(variable, function_name)
                .ok_or_else(|| DataError::invalid_data(format!("invalid {function_name} call")))?;
            if args.len() != 2 {
                return Err(DataError::invalid_data(format!(
                    "{function_name} requires 2 parameters"
                )));
            }
            let end = compile_storage_function_argument(&args[0], target_schema, lookup)?;
            let start = compile_storage_function_argument(&args[1], target_schema, lookup)?;
            let op = match function_name {
                "&yearDiff" => ComputedOp::YearDiff,
                "&monthDiff" => ComputedOp::MonthDiff,
                _ => ComputedOp::DayDiff,
            };
            return Ok(Some(StorageOperand::Computed {
                op,
                args: vec![end, start],
            }));
        }
    }
    if variable.starts_with("&moveDate") {
        let args = super::parameter::function_arguments(variable, "&moveDate")
            .ok_or_else(|| DataError::invalid_data("invalid &moveDate call"))?;
        if args.len() != 2 {
            return Err(DataError::invalid_data("&moveDate requires 2 parameters"));
        }
        let date = compile_storage_function_argument(&args[0], target_schema, lookup)?;
        return Ok(Some(StorageOperand::Computed {
            op: ComputedOp::MoveDate,
            args: vec![date, StorageOperand::Value(Value::String(args[1].clone()))],
        }));
    }
    if variable.starts_with("&fmtDate") {
        let args = super::parameter::function_arguments(variable, "&fmtDate")
            .ok_or_else(|| DataError::invalid_data("invalid &fmtDate call"))?;
        if args.len() != 2 {
            return Err(DataError::invalid_data("&fmtDate requires 2 parameters"));
        }
        let date = compile_storage_function_argument(&args[0], target_schema, lookup)?;
        return Ok(Some(StorageOperand::Computed {
            op: ComputedOp::FormatDate,
            args: vec![date, StorageOperand::Value(Value::String(args[1].clone()))],
        }));
    }
    if let Some(prefix) = variable.strip_suffix("&length") {
        let prefix = prefix.trim().trim_end_matches('.').trim();
        if prefix.is_empty() {
            return Err(DataError::invalid_data(
                "&length requires a variable or factor operand",
            ));
        }
        let operand = compile_storage_function_argument(prefix, target_schema, lookup)?;
        return Ok(Some(StorageOperand::Computed {
            op: ComputedOp::CharLength,
            args: vec![operand],
        }));
    }
    Ok(None)
}

fn compile_storage_function_argument(
    argument: &str,
    target_schema: &super::super::topic_schema::TopicSchema,
    lookup: &dyn FactorLookup,
) -> Result<StorageOperand, DataError> {
    if argument == "&now" {
        let now_parameter = Parameter::constant("{&now}");
        return Ok(StorageOperand::Memory(compile_parameter(
            &now_parameter,
            lookup,
        )?));
    }
    if let Some(name) = argument.strip_prefix('&') {
        let factor = target_schema.factor_by_name(name).ok_or_else(|| {
            DataError::invalid_factor(format!(
                "factor[name={name}] not found in topic[{}]",
                target_schema.topic().name
            ))
        })?;
        if target_schema.topic().is_raw() && !factor.flatten {
            return Err(DataError::invalid_factor(format!(
                "factor[name={}] on raw topic[{}] is not flatten and cannot be used on storage",
                factor.name,
                target_schema.topic().name
            )));
        }
        let column = target_schema
            .column_for_factor(&factor.name)
            .ok_or_else(|| {
                DataError::invalid_factor(format!(
                    "factor[name={}] is not a column factor on topic[{}]",
                    factor.name,
                    target_schema.topic().name
                ))
            })?;
        return Ok(StorageOperand::Column(ColumnRef::new(column)));
    }
    if let Some(date_time) = super::super::date_time::parse_datetime_string(argument) {
        return Ok(StorageOperand::Value(Value::DateTime(date_time)));
    }
    if let Some(date) = super::super::date_time::parse_date_string(argument) {
        return Ok(StorageOperand::Value(Value::Date(date)));
    }
    if let Some(time) = super::super::date_time::parse_time_string(argument) {
        return Ok(StorageOperand::Value(Value::Time(time)));
    }
    let variable_parameter = Parameter::variable(argument, None);
    Ok(StorageOperand::Memory(compile_parameter(
        &variable_parameter,
        lookup,
    )?))
}

fn parameter_without_condition(parameter: &Parameter) -> Parameter {
    match parameter {
        Parameter::Topic {
            topic_id,
            factor_id,
            ..
        } => Parameter::Topic {
            conditional: false,
            on: None,
            topic_id: topic_id.clone(),
            factor_id: factor_id.clone(),
        },
        Parameter::Constant { value, .. } => Parameter::Constant {
            conditional: false,
            on: None,
            value: value.clone(),
        },
        Parameter::Computed {
            compute_type,
            parameters,
            ..
        } => Parameter::Computed {
            conditional: false,
            on: None,
            compute_type: *compute_type,
            parameters: parameters.iter().map(parameter_without_condition).collect(),
        },
        Parameter::Variable {
            variable_name,
            factor_name,
            ..
        } => Parameter::Variable {
            conditional: false,
            on: None,
            variable_name: variable_name.clone(),
            factor_name: factor_name.clone(),
        },
    }
}

fn map_computed_op(compute_type: ParameterComputeType) -> Result<ComputedOp, DataError> {
    Ok(match compute_type {
        ParameterComputeType::Add => ComputedOp::Add,
        ParameterComputeType::Subtract => ComputedOp::Subtract,
        ParameterComputeType::Multiply => ComputedOp::Multiply,
        ParameterComputeType::Divide => ComputedOp::Divide,
        ParameterComputeType::Modulus => ComputedOp::Modulus,
        ParameterComputeType::YearOf => ComputedOp::YearOf,
        ParameterComputeType::HalfYearOf => ComputedOp::HalfYearOf,
        ParameterComputeType::QuarterOf => ComputedOp::QuarterOf,
        ParameterComputeType::MonthOf => ComputedOp::MonthOf,
        ParameterComputeType::WeekOfYear => ComputedOp::WeekOfYear,
        ParameterComputeType::WeekOfMonth => ComputedOp::WeekOfMonth,
        ParameterComputeType::DayOfMonth => ComputedOp::DayOfMonth,
        ParameterComputeType::DayOfWeek => ComputedOp::DayOfWeek,
        other => {
            return Err(DataError::invalid_data(format!(
                "computed parameter type[{other:?}] is not supported in storage conditions"
            )));
        }
    })
}

impl StorageCondition {
    pub async fn to_criteria(
        &self,
        variables: &PipelineVariables,
        ctx: &DataContext,
    ) -> Result<Criteria, DataError> {
        let condition = self.to_condition(variables, ctx).await?;
        Ok(Criteria::single(condition))
    }

    pub async fn to_condition(
        &self,
        variables: &PipelineVariables,
        ctx: &DataContext,
    ) -> Result<Condition, DataError> {
        match &self.kind {
            StorageConditionKind::Joint { op, children } => {
                let mut compiled_children = Vec::with_capacity(children.len());
                for child in children {
                    compiled_children.push(Box::pin(child.to_condition(variables, ctx)).await?);
                }
                Ok(Condition::Joint(Joint {
                    op: *op,
                    children: compiled_children,
                }))
            }
            StorageConditionKind::Expression {
                left,
                operator,
                right,
            } => {
                let left = left.to_literal(variables, ctx).await?;
                let (op, right) = match operator {
                    ParameterExpressionOperator::Empty => (CriteriaOp::IsEmpty, None),
                    ParameterExpressionOperator::NotEmpty => (CriteriaOp::IsNotEmpty, None),
                    ParameterExpressionOperator::Equals => (
                        CriteriaOp::Eq,
                        Some(
                            right
                                .as_ref()
                                .ok_or_else(|| {
                                    DataError::invalid_data("right operand is required")
                                })?
                                .to_literal(variables, ctx)
                                .await?,
                        ),
                    ),
                    ParameterExpressionOperator::NotEquals => (
                        CriteriaOp::Ne,
                        Some(
                            right
                                .as_ref()
                                .ok_or_else(|| {
                                    DataError::invalid_data("right operand is required")
                                })?
                                .to_literal(variables, ctx)
                                .await?,
                        ),
                    ),
                    ParameterExpressionOperator::Less => (
                        CriteriaOp::Lt,
                        Some(
                            right
                                .as_ref()
                                .ok_or_else(|| {
                                    DataError::invalid_data("right operand is required")
                                })?
                                .to_literal(variables, ctx)
                                .await?,
                        ),
                    ),
                    ParameterExpressionOperator::LessEquals => (
                        CriteriaOp::Le,
                        Some(
                            right
                                .as_ref()
                                .ok_or_else(|| {
                                    DataError::invalid_data("right operand is required")
                                })?
                                .to_literal(variables, ctx)
                                .await?,
                        ),
                    ),
                    ParameterExpressionOperator::More => (
                        CriteriaOp::Gt,
                        Some(
                            right
                                .as_ref()
                                .ok_or_else(|| {
                                    DataError::invalid_data("right operand is required")
                                })?
                                .to_literal(variables, ctx)
                                .await?,
                        ),
                    ),
                    ParameterExpressionOperator::MoreEquals => (
                        CriteriaOp::Ge,
                        Some(
                            right
                                .as_ref()
                                .ok_or_else(|| {
                                    DataError::invalid_data("right operand is required")
                                })?
                                .to_literal(variables, ctx)
                                .await?,
                        ),
                    ),
                    ParameterExpressionOperator::In => (
                        CriteriaOp::In,
                        Some(
                            right
                                .as_ref()
                                .ok_or_else(|| {
                                    DataError::invalid_data("right operand is required")
                                })?
                                .to_literal(variables, ctx)
                                .await?,
                        ),
                    ),
                    ParameterExpressionOperator::NotIn => (
                        CriteriaOp::NotIn,
                        Some(
                            right
                                .as_ref()
                                .ok_or_else(|| {
                                    DataError::invalid_data("right operand is required")
                                })?
                                .to_literal(variables, ctx)
                                .await?,
                        ),
                    ),
                };
                Ok(Condition::Expr(Expr { left, op, right }))
            }
        }
    }
}

impl StorageOperand {
    pub async fn to_literal(
        &self,
        variables: &PipelineVariables,
        ctx: &DataContext,
    ) -> Result<Literal, DataError> {
        match self {
            StorageOperand::Column(column) => Ok(Literal::Column(column.clone())),
            StorageOperand::Value(value) => Ok(Literal::Value(value.clone())),
            StorageOperand::Memory(parameter) => {
                let value = parameter.evaluate(variables, ctx).await?;
                Ok(value_to_literal(value))
            }
            StorageOperand::Computed { op, args } => {
                let mut compiled_args = Vec::with_capacity(args.len());
                for arg in args {
                    compiled_args.push(Box::pin(arg.to_literal(variables, ctx)).await?);
                }
                Ok(Literal::Computed(ComputedLiteral::function(
                    *op,
                    compiled_args,
                )))
            }
            StorageOperand::CaseThen {
                branches,
                otherwise,
            } => {
                let mut compiled_branches = Vec::with_capacity(branches.len());
                for (condition, operand) in branches {
                    let condition = Box::pin(condition.to_condition(variables, ctx)).await?;
                    let operand = Box::pin(operand.to_literal(variables, ctx)).await?;
                    compiled_branches.push((condition, operand));
                }
                let otherwise = match otherwise {
                    Some(operand) => Some(Box::new(
                        Box::pin(operand.to_literal(variables, ctx)).await?,
                    )),
                    None => None,
                };
                Ok(Literal::Computed(ComputedLiteral::CaseThen {
                    branches: compiled_branches,
                    otherwise,
                }))
            }
        }
    }
}

pub fn value_to_literal(value: Value) -> Literal {
    match value {
        Value::Array(items) => Literal::List(items.into_iter().map(Literal::Value).collect()),
        other => Literal::Value(other),
    }
}
