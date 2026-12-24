use chrono::NaiveDateTime;
use serde_json::Value as JsonValue;

use crate::model::{Row, Value};

use super::date_time::parse_datetime_string;

pub fn get_value<'a>(row: &'a Row, key: &str) -> Option<&'a Value> {
    row.get(key).filter(|value| !value.is_null())
}

pub fn get_string(row: &Row, key: &str) -> Option<String> {
    get_value(row, key).map(|value| match value {
        Value::String(text) => text.clone(),
        Value::Int(value) => value.to_string(),
        Value::Decimal(value) => value.to_string(),
        other => other.to_string(),
    })
}

pub fn get_required_string(row: &Row, key: &str) -> Option<String> {
    get_string(row, key)
}

pub fn get_i64(row: &Row, key: &str) -> Option<i64> {
    get_value(row, key).and_then(Value::as_i64)
}

pub fn get_bool(row: &Row, key: &str) -> Option<bool> {
    get_value(row, key).and_then(|value| match value {
        Value::Bool(value) => Some(*value),
        Value::Int(value) => Some(*value != 0),
        Value::String(text) => match text.trim().to_ascii_lowercase().as_str() {
            "true" | "t" | "1" | "yes" | "y" => Some(true),
            "false" | "f" | "0" | "no" | "n" => Some(false),
            _ => None,
        },
        _ => None,
    })
}

pub fn get_naive_datetime(row: &Row, key: &str) -> Option<NaiveDateTime> {
    match get_value(row, key)? {
        Value::DateTime(value) => Some(*value),
        Value::Date(value) => value.and_hms_opt(0, 0, 0),
        Value::String(text) => parse_datetime_string(text),
        _ => None,
    }
}

pub fn get_json(row: &Row, key: &str) -> Option<JsonValue> {
    get_value(row, key).map(|value| value.clone().into_json())
}

pub fn value_to_json(value: Option<&Value>) -> JsonValue {
    match value {
        Some(Value::Null) | None => JsonValue::Null,
        Some(value) => value.clone().into_json(),
    }
}
