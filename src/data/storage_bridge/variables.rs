use std::collections::HashMap;

use bigdecimal::BigDecimal;
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use indexmap::IndexMap;

use crate::model::{FactorType, Row, Topic, Value};

use super::super::error::DataError;
use super::min_max::{compare_comparable, max_value, min_value, to_comparable_value};
use super::string_functions::{execute_string_operations, is_supported_segment};

#[derive(Clone, Debug, Default)]
pub struct PipelineVariables {
    pub previous_data: Option<Row>,
    pub current_data: Option<Row>,
    pub variables: IndexMap<String, Value>,
    pub variables_from: HashMap<String, String>,
    pub topic: Option<Topic>,
}

impl PipelineVariables {
    pub fn new(previous_data: Option<Row>, current_data: Option<Row>) -> Self {
        Self {
            previous_data,
            current_data,
            variables: IndexMap::new(),
            variables_from: HashMap::new(),
            topic: None,
        }
    }

    pub fn with_topic(mut self, topic: Topic) -> Self {
        self.topic = Some(topic);
        self
    }

    pub fn put(&mut self, name: impl Into<String>, value: Value) {
        let name = name.into();
        self.variables.insert(name.clone(), value);
        self.variables_from.remove(&name);
    }

    pub fn put_with_from(
        &mut self,
        name: impl Into<String>,
        value: Value,
        from: impl Into<String>,
    ) {
        let name = name.into();
        self.variables.insert(name.clone(), value);
        self.variables_from.insert(name, from.into());
    }

    pub fn trace_variable(&self, name: &str) -> (bool, Option<String>) {
        match self.variables_from.get(name) {
            Some(from) => (true, Some(from.clone())),
            None => (false, None),
        }
    }

    pub fn has(&self, name: &str) -> bool {
        self.variables.contains_key(name)
    }

    pub fn find(&self, name: &str) -> Option<&Value> {
        self.variables.get(name)
    }

    pub fn find_from_current_data(&self, name: &str) -> Option<&Value> {
        self.current_data.as_ref().and_then(|data| data.get(name))
    }

    pub fn has_previous_trigger_data(&self) -> bool {
        self.previous_data.is_some()
    }

    pub fn get_previous_trigger_data(&self) -> Option<&Row> {
        self.previous_data.as_ref()
    }

    pub fn shallow_clone(&self) -> Self {
        Self {
            previous_data: self.previous_data.clone(),
            current_data: self.current_data.clone(),
            variables: self.variables.clone(),
            variables_from: self.variables_from.clone(),
            topic: self.topic.clone(),
        }
    }

    pub fn clone_all(&self) -> Self {
        self.shallow_clone()
    }

    pub fn backward_to_previous(&self) -> Self {
        Self {
            previous_data: self.previous_data.clone(),
            current_data: self.previous_data.clone(),
            variables: self.variables.clone(),
            variables_from: self.variables_from.clone(),
            topic: self.topic.clone(),
        }
    }

    pub fn resolve_name(&self, name: &str) -> Result<Value, DataError> {
        let segments = split_variable_segments(name);
        self.resolve_segments(&segments)
    }

    pub fn resolve_segments(&self, segments: &[String]) -> Result<Value, DataError> {
        if segments.is_empty() {
            return Ok(Value::Null);
        }
        get_value_from(
            segments,
            |name| {
                if self.has(name) {
                    self.find(name).cloned()
                } else {
                    self.find_from_current_data(name).cloned()
                }
            },
            |names| self.is_list(names),
        )
    }

    pub fn is_list_on_trigger(&self, names: &[String]) -> bool {
        if names.is_empty() {
            return false;
        }
        let Some(topic) = &self.topic else {
            return false;
        };
        let factor_name = names.join(".");
        topic
            .factors
            .iter()
            .find(|factor| factor.name.trim() == factor_name.trim())
            .map(|factor| factor.factor_type == Some(FactorType::Array))
            .unwrap_or(false)
    }

    pub fn is_list_on_variables(&self, names: &[String]) -> bool {
        if names.is_empty() {
            return false;
        }
        let Some(topic) = &self.topic else {
            return false;
        };
        let Some(from) = self.variables_from.get(&names[0]) else {
            return false;
        };
        if from.trim().is_empty() {
            return false;
        }
        let factor_name = if names.len() > 1 {
            format!("{from}.{}", names[1..].join("."))
        } else {
            from.clone()
        };
        topic
            .factors
            .iter()
            .find(|factor| factor.name.trim() == factor_name.trim())
            .map(|factor| factor.factor_type == Some(FactorType::Array))
            .unwrap_or(false)
    }

    pub fn is_list(&self, names: &[String]) -> bool {
        if names.is_empty() {
            return false;
        }
        if self.has(&names[0]) {
            self.is_list_on_variables(names)
        } else {
            self.is_list_on_trigger(names)
        }
    }
}

pub fn split_variable_segments(name: &str) -> Vec<String> {
    let mut segments = Vec::new();
    let mut depth = 0usize;
    let mut current = String::new();
    for ch in name.trim().chars() {
        if ch == '.' && depth == 0 {
            segments.push(std::mem::take(&mut current));
        } else {
            if ch == '(' {
                depth += 1;
            } else if ch == ')' && depth > 0 {
                depth -= 1;
            }
            current.push(ch);
        }
    }
    segments.push(current);
    segments
}

pub fn get_value_from<F, L>(
    segments: &[String],
    get_first: F,
    is_list: L,
) -> Result<Value, DataError>
where
    F: Fn(&str) -> Option<Value>,
    L: Fn(&[String]) -> bool,
{
    let Some(first) = segments.first() else {
        return Ok(Value::Null);
    };
    let mut data = get_first(first);
    if data.is_none() {
        if is_list(&segments[..1]) {
            return Ok(Value::Array(Vec::new()));
        }
        return Ok(Value::Null);
    }
    let total = segments.len();
    for index in 1..total {
        let segment = &segments[index];
        let current = data.clone().unwrap_or(Value::Null);
        if segment == "&count" {
            data = Some(Value::Int(match &current {
                Value::Array(items) => items.len() as i64,
                Value::Object(map) => map.len() as i64,
                _ => {
                    return Err(DataError::invalid_data(format!(
                        "cannot retrieve &count from [{current}]"
                    )));
                }
            }));
        } else if segment == "&length" {
            data = Some(Value::Int(match &current {
                Value::String(text) => text.chars().count() as i64,
                Value::Int(_) | Value::Decimal(_) => current.to_string().chars().count() as i64,
                _ => {
                    return Err(DataError::invalid_data(format!(
                        "cannot retrieve &length from [{current}]"
                    )));
                }
            }));
        } else if segment == "&join" {
            data = Some(Value::String(match &current {
                Value::String(text) => text.clone(),
                Value::Array(items) => items
                    .iter()
                    .map(|item| match item {
                        Value::Null => String::new(),
                        other => other.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(","),
                _ => {
                    return Err(DataError::invalid_data(format!(
                        "cannot retrieve &join from [{current}]"
                    )));
                }
            }));
        } else if segment == "&distinct" {
            data = Some(match &current {
                Value::String(text) => Value::Array(vec![Value::String(text.clone())]),
                Value::Array(items) => {
                    let mut unique = Vec::new();
                    for item in items {
                        if !unique.contains(item) {
                            unique.push(item.clone());
                        }
                    }
                    Value::Array(unique)
                }
                _ => {
                    return Err(DataError::invalid_data(format!(
                        "cannot retrieve &distinct from [{current}]"
                    )));
                }
            });
        } else if segment == "&sum" {
            let Value::Array(items) = &current else {
                return Err(DataError::invalid_data(format!(
                    "cannot retrieve &sum from [{current}]"
                )));
            };
            let mut total = BigDecimal::from(0);
            for item in items {
                if item.is_null() {
                    continue;
                }
                let decimal = item.as_decimal().ok_or_else(|| {
                    DataError::invalid_data(format!("cannot retrieve &sum from [{current}]"))
                })?;
                total += decimal;
            }
            data = Some(Value::Decimal(total));
        } else if segment == "&min" || segment == "&max" {
            let name = segments.join(".");
            data = Some(if segment == "&min" {
                min_value(&name, segment, &current)?
            } else {
                max_value(&name, segment, &current)?
            });
        } else if segment == "&firstRow" || segment.starts_with("&firstRow(") {
            data = Some(first_row_value(segment, &current)?);
        } else if is_supported_segment(segment) {
            return match &current {
                Value::String(text) => execute_string_operations(text, segment),
                other => Err(DataError::invalid_data(format!(
                    "cannot execute string functions on [{other}]"
                ))),
            };
        } else {
            data = match &current {
                Value::Object(map) => map.get(segment).cloned(),
                Value::Array(items) => {
                    let mut flattened = Vec::new();
                    for item in items {
                        if let Value::Object(map) = item
                            && let Some(value) = map.get(segment)
                        {
                            match value {
                                Value::Array(inner) => flattened.extend(inner.clone()),
                                other => flattened.push(other.clone()),
                            }
                        }
                    }
                    Some(Value::Array(flattened))
                }
                _ => {
                    return Err(DataError::invalid_data(format!(
                        "cannot retrieve [{segment}] from [{current}]"
                    )));
                }
            };
        }
        if data.as_ref().is_none_or(Value::is_null) {
            if is_list(&segments[..=index]) {
                return Ok(Value::Array(Vec::new()));
            }
            return Ok(Value::Null);
        }
        if matches!(data, Some(Value::Array(ref items)) if items.is_empty()) {
            return Ok(Value::Array(Vec::new()));
        }
    }
    Ok(data.unwrap_or(Value::Null))
}

fn extract_nested<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    let mut current = value;
    for segment in path.trim().split('.') {
        if segment.is_empty() {
            continue;
        }
        match current {
            Value::Object(map) => current = map.get(segment)?,
            _ => return None,
        }
    }
    Some(current)
}

fn parse_first_row_keys(segment: &str) -> Result<Vec<(String, bool)>, DataError> {
    let prefix = "&firstRow(";
    if !segment.starts_with(prefix) || !segment.ends_with(')') {
        return Err(DataError::invalid_data(format!(
            "invalid firstRow function[{segment}]"
        )));
    }
    let inside = &segment[prefix.len()..segment.len() - 1];
    let mut keys = Vec::new();
    for part in inside.split(',') {
        let part = part.trim();
        if part.is_empty() {
            return Err(DataError::invalid_data(format!(
                "blank sort key in firstRow function[{segment}]"
            )));
        }
        let (path, direction) = match part.rsplit_once(':') {
            Some((path, direction)) => {
                let direction = direction.trim().to_ascii_lowercase();
                let desc = match direction.as_str() {
                    "asc" => false,
                    "desc" => true,
                    _ => {
                        return Err(DataError::invalid_data(format!(
                            "unsupported sort direction[{direction}] in firstRow"
                        )));
                    }
                };
                (path.trim(), desc)
            }
            None => (part.trim(), false),
        };
        if path.is_empty() {
            return Err(DataError::invalid_data(format!(
                "blank sort path in firstRow function[{segment}]"
            )));
        }
        keys.push((path.to_string(), direction));
    }
    Ok(keys)
}

fn first_row_value(segment: &str, value: &Value) -> Result<Value, DataError> {
    let Value::Array(items) = value else {
        return Ok(Value::Null);
    };
    if items.is_empty() || !items.iter().all(|item| matches!(item, Value::Object(_))) {
        return Ok(Value::Null);
    }
    let sort_keys = parse_first_row_keys(segment)?;
    let mut rows = items.clone();
    for (path, desc) in sort_keys.into_iter().rev() {
        let mut with_value: Vec<(Value, Value)> = Vec::new();
        let mut without_value: Vec<Value> = Vec::new();
        for row in rows {
            let value = match extract_nested(&row, &path) {
                Some(value) => to_comparable_value(value, "&firstRow", segment)?,
                None => None,
            };
            match value {
                Some(value) => with_value.push((value, row)),
                None => without_value.push(row),
            }
        }
        if let Some((first, _)) = with_value.first() {
            for (other, _) in &with_value[1..] {
                compare_comparable(first, other, "&firstRow", segment)?;
            }
        }
        with_value.sort_by(|(left, _), (right, _)| {
            let ordering = compare_comparable(left, right, "&firstRow", segment)
                .unwrap_or(std::cmp::Ordering::Equal);
            if desc { ordering.reverse() } else { ordering }
        });
        let mut sorted = with_value
            .into_iter()
            .map(|(_, row)| row)
            .collect::<Vec<_>>();
        sorted.extend(without_value);
        rows = sorted;
    }
    Ok(rows.into_iter().next().unwrap_or(Value::Null))
}

pub fn python_date_time_to_value(value: NaiveDateTime) -> Value {
    Value::DateTime(value)
}

pub fn combine_date_time(date: NaiveDate, time: NaiveTime) -> NaiveDateTime {
    date.and_time(time).with_nanosecond_zero()
}

trait WithNanosecondZero {
    fn with_nanosecond_zero(self) -> NaiveDateTime;
}

impl WithNanosecondZero for NaiveDateTime {
    fn with_nanosecond_zero(self) -> NaiveDateTime {
        self.with_nanosecond(0).unwrap_or(self)
    }
}

pub fn parse_value_as_date_time(value: &Value) -> Option<NaiveDateTime> {
    match value {
        Value::DateTime(value) => Some(*value),
        Value::Date(value) => value.and_hms_opt(0, 0, 0),
        Value::String(text) => super::super::date_time::parse_datetime_string(text),
        _ => None,
    }
}

pub fn parse_value_as_date(value: &Value) -> Option<NaiveDate> {
    match value {
        Value::Date(value) => Some(*value),
        Value::DateTime(value) => Some(value.date()),
        Value::String(text) => super::super::date_time::parse_date_string(text).or_else(|| {
            super::super::date_time::parse_datetime_string(text).map(|value| value.date())
        }),
        _ => None,
    }
}

pub fn parse_value_as_time(value: &Value) -> Option<NaiveTime> {
    match value {
        Value::Time(value) => Some(*value),
        Value::DateTime(value) => Some(value.time()),
        Value::String(text) => super::super::date_time::parse_time_string(text),
        _ => None,
    }
}

pub fn year_of(value: &NaiveDateTime) -> i64 {
    value.year() as i64
}
