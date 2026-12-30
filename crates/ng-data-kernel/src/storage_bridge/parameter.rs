use bigdecimal::BigDecimal;
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};

use ng_model::{FactorId, Parameter, ParameterComputeType, TopicId, Value};

use super::super::context::DataContext;
use super::super::date_time::parse_datetime_string;
use super::super::error::DataError;
use super::condition::{CompiledCondition, compile_memory_condition};
use super::variables::{
    PipelineVariables, get_value_from, parse_value_as_date, parse_value_as_date_time,
    parse_value_as_time, split_variable_segments,
};

pub trait FactorLookup {
    fn factor_name(&self, topic_id: &TopicId, factor_id: &FactorId) -> Result<String, DataError>;
}

impl<F> FactorLookup for F
where
    F: Fn(&TopicId, &FactorId) -> Result<String, DataError>,
{
    fn factor_name(&self, topic_id: &TopicId, factor_id: &FactorId) -> Result<String, DataError> {
        self(topic_id, factor_id)
    }
}

#[derive(Clone, Debug)]
pub struct CompiledParameter {
    pub kind: CompiledParameterKind,
    pub condition: Option<CompiledCondition>,
}

#[derive(Clone, Debug)]
pub enum CompiledParameterKind {
    Null,
    Constant(String),
    Template(Vec<ConstantSegment>),
    Variable {
        path: Vec<String>,
    },
    TopicFactor {
        path: Vec<String>,
    },
    Computed {
        compute_type: ParameterComputeType,
        parameters: Vec<CompiledParameter>,
        case_routes: Vec<(CompiledCondition, CompiledParameter)>,
        otherwise: Option<Box<CompiledParameter>>,
    },
}

#[derive(Clone, Debug)]
pub struct ConstantSegment {
    pub prefix: String,
    pub variable: Option<String>,
}

pub fn compile_parameter(
    parameter: &Parameter,
    lookup: &dyn FactorLookup,
) -> Result<CompiledParameter, DataError> {
    let condition = if parameter.conditional() {
        match parameter.on() {
            Some(joint) => Some(compile_memory_condition(
                &ng_model::ParameterCondition::Joint(joint.clone()),
                lookup,
            )?),
            None => None,
        }
    } else {
        None
    };
    let kind = match parameter {
        Parameter::Constant { value, .. } => compile_constant(value.as_deref()),
        Parameter::Variable {
            variable_name,
            factor_name,
            ..
        } => {
            let variable_name = variable_name
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| DataError::invalid_data("variable name is required"))?;
            let full_name = match factor_name.as_deref().map(str::trim) {
                Some(factor_name) if !factor_name.is_empty() => {
                    format!("{variable_name}.{factor_name}")
                }
                _ => variable_name.to_string(),
            };
            CompiledParameterKind::Variable {
                path: split_variable_segments(&full_name),
            }
        }
        Parameter::Topic {
            topic_id,
            factor_id,
            ..
        } => {
            if topic_id.is_blank() || factor_id.is_blank() {
                return Err(DataError::invalid_data("topic and factor are required"));
            }
            let factor_name = lookup.factor_name(topic_id, factor_id)?;
            CompiledParameterKind::TopicFactor {
                path: split_variable_segments(&factor_name),
            }
        }
        Parameter::Computed {
            compute_type,
            parameters,
            ..
        } => compile_computed(compute_type, parameters, lookup)?,
    };
    Ok(CompiledParameter { kind, condition })
}

fn compile_constant(value: Option<&str>) -> CompiledParameterKind {
    let Some(value) = value else {
        return CompiledParameterKind::Null;
    };
    if value.is_empty() {
        return CompiledParameterKind::Null;
    }
    if !has_variable_braces(value) {
        return CompiledParameterKind::Constant(value.to_string());
    }
    CompiledParameterKind::Template(parse_template(value))
}

fn has_variable_braces(value: &str) -> bool {
    value.contains('{') && value.contains('}')
}

pub(crate) fn parse_template(value: &str) -> Vec<ConstantSegment> {
    let mut segments = Vec::new();
    let chars: Vec<char> = value.chars().collect();
    let mut index = 0usize;
    let mut prefix = String::new();
    while index < chars.len() {
        let ch = chars[index];
        if ch == '{'
            && let Some(close_offset) = chars[index + 1..].iter().position(|value| *value == '}')
        {
            let close = index + 1 + close_offset;
            let variable: String = chars[index + 1..close].iter().collect();
            segments.push(ConstantSegment {
                prefix: std::mem::take(&mut prefix),
                variable: Some(variable.trim().to_string()),
            });
            index = close + 1;
            continue;
        }
        prefix.push(ch);
        index += 1;
    }
    if !prefix.is_empty() || segments.is_empty() {
        segments.push(ConstantSegment {
            prefix,
            variable: None,
        });
    }
    segments
}

fn compile_computed(
    compute_type: &Option<ParameterComputeType>,
    parameters: &[Parameter],
    lookup: &dyn FactorLookup,
) -> Result<CompiledParameterKind, DataError> {
    let Some(compute_type) = compute_type else {
        return Err(DataError::invalid_data(
            "computed parameter type is required",
        ));
    };
    if *compute_type == ParameterComputeType::None {
        return Err(DataError::invalid_data(
            "computed parameter type cannot be none",
        ));
    }
    let compiled = parameters
        .iter()
        .map(|parameter| compile_parameter(parameter, lookup))
        .collect::<Result<Vec<_>, _>>()?;
    if *compute_type == ParameterComputeType::CaseThen {
        if compiled.is_empty() {
            return Err(DataError::invalid_data(
                "case-then requires at least one route",
            ));
        }
        let mut routes = Vec::new();
        let mut otherwise: Option<Box<CompiledParameter>> = None;
        for parameter in compiled {
            if parameter.condition.is_some() {
                let condition = parameter.condition.clone().expect("checked");
                routes.push((condition, parameter));
            } else {
                if otherwise.is_some() {
                    return Err(DataError::invalid_data(
                        "case-then supports at most one unconditional route",
                    ));
                }
                otherwise = Some(Box::new(parameter));
            }
        }
        return Ok(CompiledParameterKind::Computed {
            compute_type: *compute_type,
            parameters: Vec::new(),
            case_routes: routes,
            otherwise,
        });
    }
    validate_computed_arity(*compute_type, compiled.len())?;
    Ok(CompiledParameterKind::Computed {
        compute_type: *compute_type,
        parameters: compiled,
        case_routes: Vec::new(),
        otherwise: None,
    })
}

fn validate_computed_arity(
    compute_type: ParameterComputeType,
    count: usize,
) -> Result<(), DataError> {
    let numeric = matches!(
        compute_type,
        ParameterComputeType::Add
            | ParameterComputeType::Subtract
            | ParameterComputeType::Multiply
            | ParameterComputeType::Divide
            | ParameterComputeType::Modulus
    );
    if numeric && count < 2 {
        return Err(DataError::invalid_data(format!(
            "computation[{compute_type:?}] requires at least 2 parameters"
        )));
    }
    let date = matches!(
        compute_type,
        ParameterComputeType::YearOf
            | ParameterComputeType::HalfYearOf
            | ParameterComputeType::QuarterOf
            | ParameterComputeType::MonthOf
            | ParameterComputeType::WeekOfYear
            | ParameterComputeType::WeekOfMonth
            | ParameterComputeType::DayOfMonth
            | ParameterComputeType::DayOfWeek
    );
    if date && count != 1 {
        return Err(DataError::invalid_data(format!(
            "computation[{compute_type:?}] requires exactly 1 parameter"
        )));
    }
    Ok(())
}

impl CompiledParameter {
    pub async fn evaluate(
        &self,
        variables: &PipelineVariables,
        ctx: &DataContext,
    ) -> Result<Value, DataError> {
        match &self.kind {
            CompiledParameterKind::Null => Ok(Value::Null),
            CompiledParameterKind::Constant(value) => Ok(Value::String(value.clone())),
            CompiledParameterKind::Template(segments) => {
                if segments.len() == 1 {
                    let segment = &segments[0];
                    match &segment.variable {
                        None => Ok(Value::String(segment.prefix.clone())),
                        Some(variable) => {
                            evaluate_constant_segment(&segment.prefix, variable, variables, ctx)
                                .await
                        }
                    }
                } else {
                    let mut output = String::new();
                    for segment in segments {
                        let value = match &segment.variable {
                            None => Value::String(segment.prefix.clone()),
                            Some(variable) => {
                                evaluate_constant_segment(&segment.prefix, variable, variables, ctx)
                                    .await?
                            }
                        };
                        if !value.is_null() {
                            output.push_str(&value.to_string());
                        }
                    }
                    Ok(Value::String(output))
                }
            }
            CompiledParameterKind::Variable { path } => get_value_from(
                path,
                |name| {
                    if variables.has(name) {
                        variables.find(name).cloned()
                    } else {
                        variables.find_from_current_data(name).cloned()
                    }
                },
                |names| variables.is_list(names),
            ),
            CompiledParameterKind::TopicFactor { path } => get_value_from(
                path,
                |name| variables.find_from_current_data(name).cloned(),
                |names| variables.is_list_on_trigger(names),
            ),
            CompiledParameterKind::Computed {
                compute_type,
                parameters,
                case_routes,
                otherwise,
            } => {
                if *compute_type == ParameterComputeType::CaseThen {
                    for (condition, parameter) in case_routes {
                        if Box::pin(condition.evaluate(variables, ctx)).await? {
                            return Box::pin(parameter.evaluate(variables, ctx)).await;
                        }
                    }
                    return match otherwise {
                        Some(parameter) => Box::pin(parameter.evaluate(variables, ctx)).await,
                        None => Ok(Value::Null),
                    };
                }
                let mut values = Vec::with_capacity(parameters.len());
                for parameter in parameters {
                    values.push(Box::pin(parameter.evaluate(variables, ctx)).await?);
                }
                evaluate_computed_parameter(*compute_type, &values)
            }
        }
    }
}

async fn evaluate_constant_segment(
    prefix: &str,
    variable: &str,
    variables: &PipelineVariables,
    ctx: &DataContext,
) -> Result<Value, DataError> {
    if variable == "&nextSeq" {
        let value = Value::Int(ctx.ids.next_id().await?);
        return Ok(apply_string_prefix(prefix, value));
    }
    if variable == "&now" {
        let now = ctx.clock.now();
        if prefix.is_empty() {
            return Ok(Value::DateTime(now));
        }
        return Ok(Value::String(format!(
            "{prefix}{}",
            now.format("%Y-%m-%d %H:%M:%S")
        )));
    }
    if variable == "&old" {
        if !prefix.is_empty() {
            return Err(DataError::invalid_data(
                "previous trigger data cannot have a string prefix",
            ));
        }
        return Ok(variables
            .previous_data
            .as_ref()
            .map(|row| Value::Object(row.clone()))
            .unwrap_or(Value::Null));
    }
    if let Some(rest) = variable.strip_prefix("&old.") {
        let segments = split_variable_segments(rest);
        let value = match &variables.previous_data {
            Some(previous) => {
                let get_first = |name: &str| previous.get(name).cloned();
                let is_list = |names: &[String]| variables.is_list_on_trigger(names);
                get_value_from(&segments, get_first, is_list)?
            }
            None => Value::Null,
        };
        return Ok(apply_string_prefix(prefix, value));
    }
    if let Some(value) = try_evaluate_date_function(variable, variables, ctx)? {
        return Ok(apply_string_prefix(prefix, value));
    }
    let segments = split_variable_segments(variable);
    let value = get_value_from(
        &segments,
        |name| {
            if variables.has(name) {
                variables.find(name).cloned()
            } else {
                variables.find_from_current_data(name).cloned()
            }
        },
        |names| variables.is_list(names),
    )?;
    Ok(apply_string_prefix(prefix, value))
}

fn apply_string_prefix(prefix: &str, value: Value) -> Value {
    if prefix.is_empty() {
        value
    } else {
        Value::String(format!("{prefix}{}", value))
    }
}

pub(crate) fn function_arguments(variable: &str, function_name: &str) -> Option<Vec<String>> {
    let rest = variable.strip_prefix(function_name)?.trim();
    let rest = rest.strip_prefix('(')?.strip_suffix(')')?;
    Some(
        rest.split(',')
            .map(|part| part.trim().to_string())
            .collect(),
    )
}

fn resolve_date_argument(
    name: &str,
    variables: &PipelineVariables,
    ctx: &DataContext,
) -> Result<Option<NaiveDateTime>, DataError> {
    if name == "&now" {
        return Ok(Some(ctx.clock.now()));
    }
    if let Some(parsed) = parse_datetime_string(name) {
        return Ok(Some(parsed));
    }
    let segments = split_variable_segments(name);
    let get_first = |segment: &str| {
        if variables.has(segment) {
            variables.find(segment).cloned()
        } else {
            variables.find_from_current_data(segment).cloned()
        }
    };
    let is_list = |names: &[String]| variables.is_list(names);
    let value = get_value_from(&segments, get_first, is_list)?;
    Ok(parse_value_as_date_time(&value))
}

fn resolve_time_argument(
    name: &str,
    variables: &PipelineVariables,
) -> Result<Option<NaiveTime>, DataError> {
    if let Some(parsed) = super::super::date_time::parse_time_string(name) {
        return Ok(Some(parsed));
    }
    let segments = split_variable_segments(name);
    let get_first = |segment: &str| {
        if variables.has(segment) {
            variables.find(segment).cloned()
        } else {
            variables.find_from_current_data(segment).cloned()
        }
    };
    let is_list = |names: &[String]| variables.is_list(names);
    let value = get_value_from(&segments, get_first, is_list)?;
    Ok(parse_value_as_time(&value))
}

fn try_evaluate_date_function(
    variable: &str,
    variables: &PipelineVariables,
    ctx: &DataContext,
) -> Result<Option<Value>, DataError> {
    for function_name in ["&yearDiff", "&monthDiff", "&dayDiff"] {
        if variable.starts_with(function_name) {
            let args = function_arguments(variable, function_name)
                .ok_or_else(|| DataError::invalid_data(format!("invalid {function_name} call")))?;
            if args.len() != 2 {
                return Err(DataError::invalid_data(format!(
                    "{function_name} requires 2 parameters"
                )));
            }
            let end = resolve_date_argument(&args[0], variables, ctx)?
                .ok_or_else(|| DataError::invalid_data("cannot parse end date"))?;
            let start = resolve_date_argument(&args[1], variables, ctx)?
                .ok_or_else(|| DataError::invalid_data("cannot parse start date"))?;
            let value = if function_name == "&yearDiff" {
                year_diff(end, start)
            } else if function_name == "&monthDiff" {
                month_diff(end, start)
            } else {
                (end.date() - start.date()).num_days()
            };
            return Ok(Some(Value::Int(value)));
        }
    }
    if variable.starts_with("&moveDate") {
        let args = function_arguments(variable, "&moveDate")
            .ok_or_else(|| DataError::invalid_data("invalid &moveDate call"))?;
        if args.len() != 2 {
            return Err(DataError::invalid_data("&moveDate requires 2 parameters"));
        }
        let date = resolve_date_argument(&args[0], variables, ctx)?
            .ok_or_else(|| DataError::invalid_data("cannot parse moveDate operand"))?;
        let moved = apply_move_pattern(date, &args[1])?;
        return Ok(Some(Value::DateTime(moved)));
    }
    if variable.starts_with("&fmtDate") {
        let args = function_arguments(variable, "&fmtDate")
            .ok_or_else(|| DataError::invalid_data("invalid &fmtDate call"))?;
        if args.len() != 2 {
            return Err(DataError::invalid_data("&fmtDate requires 2 parameters"));
        }
        let date = resolve_date_argument(&args[0], variables, ctx)?
            .ok_or_else(|| DataError::invalid_data("cannot parse fmtDate operand"))?;
        let pattern = translate_date_format(&args[1]);
        return Ok(Some(Value::String(date.format(&pattern).to_string())));
    }
    if variable.starts_with("&combineDateTime") {
        let args = function_arguments(variable, "&combineDateTime")
            .ok_or_else(|| DataError::invalid_data("invalid &combineDateTime call"))?;
        if args.len() != 2 {
            return Err(DataError::invalid_data(
                "&combineDateTime requires 2 parameters",
            ));
        }
        let date = resolve_date_argument(&args[0], variables, ctx)?
            .ok_or_else(|| DataError::invalid_data("cannot parse combineDateTime date"))?;
        let time = resolve_time_argument(&args[1], variables)?
            .ok_or_else(|| DataError::invalid_data("cannot parse combineDateTime time"))?;
        let combined = date.date().and_time(time);
        return Ok(Some(Value::DateTime(
            combined.with_nanosecond(0).unwrap_or(combined),
        )));
    }
    Ok(None)
}

fn translate_date_format(format: &str) -> String {
    let mut result = String::new();
    for ch in format.chars() {
        match ch {
            'Y' => result.push_str("%Y"),
            'y' => result.push_str("%y"),
            'M' => result.push_str("%m"),
            'D' => result.push_str("%d"),
            'h' => result.push_str("%H"),
            'H' => result.push_str("%I"),
            'm' => result.push_str("%M"),
            's' => result.push_str("%S"),
            'W' => result.push_str("%A"),
            'w' => result.push_str("%a"),
            'B' => result.push_str("%B"),
            'b' => result.push_str("%b"),
            'p' => result.push_str("%p"),
            other => result.push(other),
        }
    }
    result
}

#[derive(Clone, Copy)]
enum MoveFlag {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
}

fn apply_move_pattern(date: NaiveDateTime, pattern: &str) -> Result<NaiveDateTime, DataError> {
    let pattern: String = pattern.chars().filter(|ch| !ch.is_whitespace()).collect();
    let chars: Vec<char> = pattern.chars().collect();
    let mut result = date;
    let mut index = 0usize;
    while index < chars.len() {
        let flag = match chars[index] {
            'Y' => MoveFlag::Year,
            'M' => MoveFlag::Month,
            'D' => MoveFlag::Day,
            'h' => MoveFlag::Hour,
            'm' => MoveFlag::Minute,
            's' => MoveFlag::Second,
            _ => {
                return Err(DataError::invalid_data(format!(
                    "invalid move date pattern[{pattern}]"
                )));
            }
        };
        index += 1;
        let operator = if index < chars.len() && (chars[index] == '+' || chars[index] == '-') {
            let op = chars[index];
            index += 1;
            op
        } else {
            ' '
        };
        let start = index;
        while index < chars.len() && chars[index].is_ascii_digit() {
            index += 1;
        }
        if start == index {
            return Err(DataError::invalid_data(format!(
                "invalid move date pattern[{pattern}]"
            )));
        }
        let number: i64 = chars[start..index]
            .iter()
            .collect::<String>()
            .parse()
            .map_err(|_| {
                DataError::invalid_data(format!("invalid move date pattern[{pattern}]"))
            })?;
        result = apply_move_component(result, flag, operator, number);
    }
    Ok(result)
}

fn try_to_move_date(date: NaiveDateTime, year: i32, month: u32, day: u32) -> NaiveDateTime {
    let month_clamped = month.clamp(1, 12);
    let last_day = days_in_month(year, month_clamped);
    let day = day.clamp(1, last_day);
    let moved = NaiveDate::from_ymd_opt(year, month_clamped, day).unwrap_or(date.date());
    NaiveDateTime::new(moved, date.time())
}

fn move_year(date: NaiveDateTime, op: char, value: i64) -> NaiveDateTime {
    let year = match op {
        '+' => date.year() as i64 + value,
        '-' => date.year() as i64 - value,
        _ => value,
    };
    try_to_move_date(date, year as i32, date.month(), date.day())
}

fn move_month(date: NaiveDateTime, op: char, value: i64) -> NaiveDateTime {
    match op {
        '+' => {
            let years = value / 12;
            let months = value % 12;
            let mut year = date.year() as i64 + years;
            let mut month = date.month() as i64 + months;
            if month > 12 {
                year += 1;
                month -= 12;
            }
            try_to_move_date(date, year as i32, month as u32, date.day())
        }
        '-' => {
            let years = value / 12;
            let months = value % 12;
            let mut year = date.year() as i64 - years;
            let mut month = date.month() as i64 - months;
            if month < 1 {
                year -= 1;
                month += 12;
            }
            try_to_move_date(date, year as i32, month as u32, date.day())
        }
        _ => {
            let month = value.clamp(1, 12) as u32;
            try_to_move_date(date, date.year(), month, date.day())
        }
    }
}

fn days_in_month(year: i32, month: u32) -> u32 {
    let next = if month == 12 {
        NaiveDate::from_ymd_opt(year + 1, 1, 1)
    } else {
        NaiveDate::from_ymd_opt(year, month + 1, 1)
    };
    next.and_then(|date| date.pred_opt())
        .map(|date| date.day())
        .unwrap_or(28)
}

fn apply_move_component(date: NaiveDateTime, flag: MoveFlag, op: char, value: i64) -> NaiveDateTime {
    match flag {
        MoveFlag::Year => move_year(date, op, value),
        MoveFlag::Month => move_month(date, op, value),
        MoveFlag::Day => {
            if value == 99 {
                let day = days_in_month(date.year(), date.month());
                NaiveDateTime::new(
                    NaiveDate::from_ymd_opt(date.year(), date.month(), day).unwrap_or(date.date()),
                    date.time(),
                )
            } else {
                match op {
                    '+' => date + chrono::Duration::days(value),
                    '-' => date - chrono::Duration::days(value),
                    _ => {
                        let day = value.max(1) as u32;
                        try_to_move_date(date, date.year(), date.month(), day)
                    }
                }
            }
        }
        MoveFlag::Hour => match op {
            '+' => date + chrono::Duration::hours(value),
            '-' => date - chrono::Duration::hours(value),
            _ => {
                let hour = value.clamp(0, 23) as u32;
                NaiveDateTime::new(
                    date.date(),
                    NaiveTime::from_hms_opt(hour, date.minute(), date.second())
                        .unwrap_or(date.time()),
                )
            }
        },
        MoveFlag::Minute => match op {
            '+' => date + chrono::Duration::minutes(value),
            '-' => date - chrono::Duration::minutes(value),
            _ => {
                let minute = value.clamp(0, 59) as u32;
                NaiveDateTime::new(
                    date.date(),
                    NaiveTime::from_hms_opt(date.hour(), minute, date.second())
                        .unwrap_or(date.time()),
                )
            }
        },
        MoveFlag::Second => match op {
            '+' => date + chrono::Duration::seconds(value),
            '-' => date - chrono::Duration::seconds(value),
            _ => {
                let second = value.clamp(0, 59) as u32;
                NaiveDateTime::new(
                    date.date(),
                    NaiveTime::from_hms_opt(date.hour(), date.minute(), second)
                        .unwrap_or(date.time()),
                )
            }
        },
    }
}

fn year_diff(end_date: NaiveDateTime, start_date: NaiveDateTime) -> i64 {
    let (end_year, end_month, end_day) = (end_date.year(), end_date.month(), end_date.day());
    let (start_year, start_month, start_day) =
        (start_date.year(), start_date.month(), start_date.day());
    if end_year == start_year {
        0
    } else if end_year > start_year {
        if end_month == start_month {
            if end_day >= start_day {
                (end_year - start_year) as i64
            } else if end_month == 2 {
                let last_day = days_in_month(end_year, end_month);
                if end_day == last_day && start_day >= end_day {
                    (end_year - start_year) as i64
                } else {
                    (end_year - start_year - 1) as i64
                }
            } else {
                (end_year - start_year - 1) as i64
            }
        } else if end_month > start_month {
            (end_year - start_year) as i64
        } else {
            (end_year - start_year - 1) as i64
        }
    } else if end_month == start_month {
        if end_day > start_day {
            if end_month == 2 {
                let last_day = days_in_month(start_year, start_month);
                if start_day == last_day {
                    (end_year - start_year) as i64
                } else {
                    (end_year - start_year + 1) as i64
                }
            } else {
                (end_year - start_year + 1) as i64
            }
        } else {
            (end_year - start_year) as i64
        }
    } else if end_month > start_month {
        (end_year - start_year + 1) as i64
    } else {
        (end_year - start_year) as i64
    }
}

fn month_diff(end_date: NaiveDateTime, start_date: NaiveDateTime) -> i64 {
    let (end_year, end_month, end_day) = (end_date.year(), end_date.month(), end_date.day());
    let (start_year, start_month, start_day) =
        (start_date.year(), start_date.month(), start_date.day());
    let end_month_i = end_month as i64;
    let start_month_i = start_month as i64;
    if end_year == start_year {
        if end_month == start_month {
            0
        } else if end_month > start_month {
            if end_day >= start_day {
                end_month_i - start_month_i
            } else {
                let last_day = days_in_month(end_year, end_month);
                if last_day == end_day && start_day >= end_day {
                    end_month_i - start_month_i
                } else {
                    end_month_i - start_month_i - 1
                }
            }
        } else if end_day > start_day {
            let last_day = days_in_month(start_year, start_month);
            if last_day == start_day && end_day >= start_day {
                end_month_i - start_month_i
            } else {
                end_month_i - start_month_i + 1
            }
        } else {
            end_month_i - start_month_i
        }
    } else if end_year > start_year {
        if end_day >= start_day {
            (end_year - start_year) as i64 * 12 + end_month_i - start_month_i
        } else {
            let last_day = days_in_month(end_year, end_month);
            if last_day == end_day && start_day >= end_day {
                (end_year - start_year) as i64 * 12 + end_month_i - start_month_i
            } else {
                (end_year - start_year) as i64 * 12 + end_month_i - start_month_i + 1
            }
        }
    } else if end_day > start_day {
        let last_day = days_in_month(start_year, start_month);
        if last_day == start_day && end_day >= start_day {
            (end_year - start_year + 1) as i64 * 12 + 12 - end_month_i + start_month_i
        } else {
            (end_year - start_year + 1) as i64 * 12 + 12 - end_month_i + start_month_i - 1
        }
    } else {
        (end_year - start_year + 1) as i64 * 12 + 12 - end_month_i + start_month_i
    }
}

#[derive(Clone, Copy)]
enum NumericOp {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulus,
}

#[derive(Clone, Copy)]
enum DatePart {
    YearOf,
    HalfYearOf,
    QuarterOf,
    MonthOf,
    WeekOfYear,
    WeekOfMonth,
    DayOfMonth,
    DayOfWeek,
}

fn evaluate_computed_parameter(
    compute_type: ParameterComputeType,
    values: &[Value],
) -> Result<Value, DataError> {
    match compute_type {
        ParameterComputeType::Add => evaluate_numeric_compute(NumericOp::Add, values),
        ParameterComputeType::Subtract => evaluate_numeric_compute(NumericOp::Subtract, values),
        ParameterComputeType::Multiply => evaluate_numeric_compute(NumericOp::Multiply, values),
        ParameterComputeType::Divide => evaluate_numeric_compute(NumericOp::Divide, values),
        ParameterComputeType::Modulus => evaluate_numeric_compute(NumericOp::Modulus, values),
        ParameterComputeType::YearOf => evaluate_date_compute(DatePart::YearOf, values),
        ParameterComputeType::HalfYearOf => evaluate_date_compute(DatePart::HalfYearOf, values),
        ParameterComputeType::QuarterOf => evaluate_date_compute(DatePart::QuarterOf, values),
        ParameterComputeType::MonthOf => evaluate_date_compute(DatePart::MonthOf, values),
        ParameterComputeType::WeekOfYear => evaluate_date_compute(DatePart::WeekOfYear, values),
        ParameterComputeType::WeekOfMonth => evaluate_date_compute(DatePart::WeekOfMonth, values),
        ParameterComputeType::DayOfMonth => evaluate_date_compute(DatePart::DayOfMonth, values),
        ParameterComputeType::DayOfWeek => evaluate_date_compute(DatePart::DayOfWeek, values),
        _ => Err(DataError::invalid_data(format!(
            "computed parameter type[{compute_type:?}] is not supported"
        ))),
    }
}

fn evaluate_numeric_compute(
    compute_type: NumericOp,
    values: &[Value],
) -> Result<Value, DataError> {
    if values.len() < 2 {
        return Err(DataError::invalid_data(
            "numeric computation requires at least two parameters",
        ));
    }
    let parse = |value: &Value| -> Result<BigDecimal, DataError> {
        match value {
            Value::Null => Ok(BigDecimal::from(0)),
            other => other
                .as_decimal()
                .ok_or_else(|| DataError::invalid_data(format!("value[{other}] is not numeric"))),
        }
    };
    let mut result = parse(&values[0])?;
    for value in &values[1..] {
        let operand = parse(value)?;
        result = match compute_type {
            NumericOp::Add => result + operand,
            NumericOp::Subtract => result - operand,
            NumericOp::Multiply => result * operand,
            NumericOp::Divide => {
                if operand == 0 {
                    return Err(DataError::invalid_data("division by zero"));
                }
                result / operand
            }
            NumericOp::Modulus => {
                if operand == 0 {
                    return Err(DataError::invalid_data("modulus by zero"));
                }
                result % operand
            }
        };
    }
    Ok(Value::Decimal(result))
}

fn evaluate_date_compute(
    compute_type: DatePart,
    values: &[Value],
) -> Result<Value, DataError> {
    let value = values
        .first()
        .ok_or_else(|| DataError::invalid_data("date computation requires a parameter"))?;
    if value.is_null() {
        return Ok(Value::Null);
    }
    let date_time = parse_value_as_date_time(value).ok_or_else(|| {
        DataError::invalid_data(format!("cannot parse value[{value}] to datetime"))
    })?;
    let result = match compute_type {
        DatePart::YearOf => date_time.year() as i64,
        DatePart::HalfYearOf => {
            if date_time.month() <= 6 {
                1
            } else {
                2
            }
        }
        DatePart::QuarterOf => ((date_time.month() - 1) / 3 + 1) as i64,
        DatePart::MonthOf => date_time.month() as i64,
        DatePart::WeekOfYear => week_of_year(date_time.date()),
        DatePart::WeekOfMonth => week_of_month(date_time.date()),
        DatePart::DayOfMonth => date_time.day() as i64,
        DatePart::DayOfWeek => date_time.weekday().num_days_from_sunday() as i64 + 1,
    };
    Ok(Value::Int(result))
}

fn week_of_year(date: NaiveDate) -> i64 {
    let jan_first = NaiveDate::from_ymd_opt(date.year(), 1, 1).unwrap_or(date);
    let jan_offset = jan_first.weekday().num_days_from_sunday() as i64;
    (date.ordinal0() as i64 + jan_offset) / 7
}

fn week_of_month(date: NaiveDate) -> i64 {
    let first = NaiveDate::from_ymd_opt(date.year(), date.month(), 1).unwrap_or(date);
    let first_week = week_of_year(first);
    let current_week = week_of_year(date);
    let first_day_of_week_sunday = first.weekday().num_days_from_sunday() == 0;
    if first_week == current_week {
        if first_day_of_week_sunday { 1 } else { 0 }
    } else if first_day_of_week_sunday {
        current_week - first_week + 1
    } else {
        current_week - first_week
    }
}

pub fn parse_date_parameter_value(value: &Value) -> Option<NaiveDate> {
    parse_value_as_date(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn function_arguments_cover_malformed_inputs() {
        assert_eq!(function_arguments("&yearDiff(2024,2023)", "&yearDiff"), Some(vec!["2024".to_string(), "2023".to_string()]));
        assert_eq!(function_arguments("&yearDiff", "&yearDiff"), None);
        assert_eq!(function_arguments("nope", "&yearDiff"), None);
        assert_eq!(function_arguments("&yearDiff 2024,2023", "&yearDiff"), None);
        assert_eq!(function_arguments("&yearDiff(2024,2023", "&yearDiff"), None);
    }

    #[test]
    fn apply_move_pattern_errors_cover_invalid_components() {
        let date = NaiveDate::from_ymd_opt(2024, 3, 21)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap();
        assert!(apply_move_pattern(date, "X+1").is_err());
        assert!(apply_move_pattern(date, "Y+999999999999999999999999").is_err());
        assert!(apply_move_pattern(date, "Y").is_err());
    }
}
