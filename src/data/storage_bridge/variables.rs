use std::collections::HashMap;

use bigdecimal::BigDecimal;
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use indexmap::IndexMap;

use crate::model::{Row, Value};

use super::super::error::DataError;

#[derive(Clone, Debug, Default)]
pub struct PipelineVariables {
    pub previous_data: Option<Row>,
    pub current_data: Option<Row>,
    pub variables: IndexMap<String, Value>,
    pub variables_from: HashMap<String, String>,
}

impl PipelineVariables {
    pub fn new(previous_data: Option<Row>, current_data: Option<Row>) -> Self {
        Self {
            previous_data,
            current_data,
            variables: IndexMap::new(),
            variables_from: HashMap::new(),
        }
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
            |names| self.is_list_like(names),
        )
    }

    fn is_list_like(&self, names: &[String]) -> bool {
        if names.is_empty() {
            return false;
        }
        if let Some(from) = self.variables_from.get(&names[0]) {
            let _ = from;
        }
        false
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
            continue;
        }
        if segment == "&length" {
            data = Some(Value::Int(match &current {
                Value::String(text) => text.chars().count() as i64,
                Value::Int(_) | Value::Decimal(_) => current.to_string().chars().count() as i64,
                _ => {
                    return Err(DataError::invalid_data(format!(
                        "cannot retrieve &length from [{current}]"
                    )));
                }
            }));
            continue;
        }
        if segment == "&join" {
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
            continue;
        }
        if segment == "&distinct" {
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
            continue;
        }
        if segment == "&sum" {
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
            continue;
        }
        if segment == "&min" || segment == "&max" {
            let Value::Array(items) = &current else {
                return Err(DataError::invalid_data(format!(
                    "cannot retrieve {segment} from [{current}]"
                )));
            };
            let mut selected: Option<Value> = None;
            for item in items {
                if item.is_null() {
                    continue;
                }
                if let Some(current_selected) = &selected {
                    let ordering = crate::storage::compare_values(item, current_selected)
                        .map_err(|error| DataError::invalid_data(error.to_string()))?;
                    let replace = if segment == "&min" {
                        ordering == std::cmp::Ordering::Less
                    } else {
                        ordering == std::cmp::Ordering::Greater
                    };
                    if replace {
                        selected = Some(item.clone());
                    }
                } else {
                    selected = Some(item.clone());
                }
            }
            data = Some(selected.unwrap_or(Value::Null));
            continue;
        }
        if segment.starts_with("&firstRow(") {
            data = Some(first_row_value(segment, &current)?);
            continue;
        }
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
        if data.as_ref().is_some_and(Value::is_null) {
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

fn comparable_value(value: &Value) -> Option<Value> {
    match value {
        Value::Null => None,
        Value::String(text) if text.trim().is_empty() => None,
        Value::String(text) => {
            if let Ok(decimal) = text.trim().parse::<BigDecimal>() {
                Some(Value::Decimal(decimal))
            } else if let Some(date_time) = super::super::date_time::parse_datetime_string(text) {
                Some(Value::DateTime(date_time))
            } else {
                Some(Value::String(text.clone()))
            }
        }
        Value::Date(date) => date.and_hms_opt(0, 0, 0).map(Value::DateTime),
        other => Some(other.clone()),
    }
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
            let value = extract_nested(&row, &path).and_then(comparable_value);
            match value {
                Some(value) => with_value.push((value, row)),
                None => without_value.push(row),
            }
        }
        with_value.sort_by(|(left, _), (right, _)| {
            let ordering =
                crate::storage::compare_values(left, right).unwrap_or(std::cmp::Ordering::Equal);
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
