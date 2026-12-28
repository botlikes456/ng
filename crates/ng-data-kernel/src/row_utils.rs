use chrono::NaiveDateTime;
use serde_json::Value as JsonValue;

use ng_model::{Row, Value};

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

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    use bigdecimal::BigDecimal;
    use chrono::{NaiveDate, NaiveTime};

    fn make_row(entries: Vec<(&str, Value)>) -> Row {
        let mut row = Row::new();
        for (key, value) in entries {
            row.insert(key.to_string(), value);
        }
        row
    }

    #[test]
    fn typed_getters_handle_each_value_kind() {
        let date = NaiveDate::from_ymd_opt(2026, 2, 15).unwrap();
        let time = NaiveTime::from_hms_opt(13, 45, 30).unwrap();
        let date_time = date.and_time(time);
        let row = make_row(vec![
            ("null", Value::Null),
            ("string", Value::String("text".into())),
            ("int", Value::Int(42)),
            ("decimal", Value::Decimal(BigDecimal::from_str("3.50").unwrap())),
            ("bool", Value::Bool(true)),
            ("date", Value::Date(date)),
            ("time", Value::Time(time)),
            ("datetime", Value::DateTime(date_time)),
            ("object", Value::Object(Default::default())),
            (
                "array",
                Value::Array(vec![Value::Int(1), Value::String("x".into())]),
            ),
        ]);

        assert_eq!(get_value(&row, "missing"), None);
        assert_eq!(get_value(&row, "null"), None);
        assert_eq!(get_string(&row, "missing"), None);
        assert_eq!(get_string(&row, "null"), None);
        assert_eq!(get_string(&row, "string").as_deref(), Some("text"));
        assert_eq!(get_string(&row, "int").as_deref(), Some("42"));
        assert_eq!(get_string(&row, "decimal").as_deref(), Some("3.50"));
        assert_eq!(get_string(&row, "bool").as_deref(), Some("true"));
        assert_eq!(get_string(&row, "date").as_deref(), Some("2026-02-15"));
        assert_eq!(get_string(&row, "time").as_deref(), Some("13:45:30"));
        assert_eq!(
            get_string(&row, "datetime").as_deref(),
            Some("2026-02-15 13:45:30")
        );
        assert_eq!(get_string(&row, "array").as_deref(), Some("[1,\"x\"]"));
        assert_eq!(get_required_string(&row, "string").as_deref(), Some("text"));

        assert_eq!(get_i64(&row, "int"), Some(42));
        assert_eq!(get_i64(&row, "string"), None);
        let decimal_i64 = make_row(vec![("int_decimal", Value::Decimal(BigDecimal::from(7)))]);
        assert_eq!(get_i64(&decimal_i64, "int_decimal"), Some(7));
        let decimal_fraction = make_row(vec![(
            "frac",
            Value::Decimal(BigDecimal::from_str("7.5").unwrap()),
        )]);
        assert_eq!(get_i64(&decimal_fraction, "frac"), None);

        let bools = make_row(vec![
            ("t", Value::Bool(true)),
            ("f", Value::Bool(false)),
            ("one", Value::Int(1)),
            ("zero", Value::Int(0)),
            ("yes", Value::String(" YES ".into())),
            ("n", Value::String("N".into())),
            ("true_word", Value::String("true".into())),
            ("false_word", Value::String("fALSE".into())),
            ("t_char", Value::String("t".into())),
            ("f_char", Value::String("f".into())),
            ("y_char", Value::String("y".into())),
            ("no_word", Value::String("no".into())),
            ("zero_str", Value::String("0".into())),
            ("one_str", Value::String("1".into())),
            ("invalid", Value::String("maybe".into())),
            ("other", Value::Int(2)),
        ]);
        assert_eq!(get_bool(&bools, "t"), Some(true));
        assert_eq!(get_bool(&bools, "f"), Some(false));
        assert_eq!(get_bool(&bools, "one"), Some(true));
        assert_eq!(get_bool(&bools, "zero"), Some(false));
        assert_eq!(get_bool(&bools, "yes"), Some(true));
        assert_eq!(get_bool(&bools, "n"), Some(false));
        assert_eq!(get_bool(&bools, "true_word"), Some(true));
        assert_eq!(get_bool(&bools, "false_word"), Some(false));
        assert_eq!(get_bool(&bools, "t_char"), Some(true));
        assert_eq!(get_bool(&bools, "f_char"), Some(false));
        assert_eq!(get_bool(&bools, "y_char"), Some(true));
        assert_eq!(get_bool(&bools, "no_word"), Some(false));
        assert_eq!(get_bool(&bools, "zero_str"), Some(false));
        assert_eq!(get_bool(&bools, "one_str"), Some(true));
        assert_eq!(get_bool(&bools, "invalid"), None);
        assert_eq!(get_bool(&bools, "other"), Some(true));
        assert_eq!(get_bool(&row, "date"), None);

        assert_eq!(get_naive_datetime(&row, "datetime"), Some(date_time));
        assert_eq!(
            get_naive_datetime(&row, "date"),
            Some(date.and_hms_opt(0, 0, 0).unwrap())
        );
        assert_eq!(get_naive_datetime(&row, "string"), None);
        let parsed = make_row(vec![(
            "datetime_text",
            Value::String("2026-02-15 13:45:30".into()),
        )]);
        assert_eq!(get_naive_datetime(&parsed, "datetime_text"), Some(date_time));
        assert_eq!(get_naive_datetime(&row, "int"), None);

        assert_eq!(get_json(&row, "missing"), None);
        assert_eq!(get_json(&row, "null"), None);
        assert_eq!(get_json(&row, "int"), Some(JsonValue::from(42)));
        assert_eq!(get_json(&row, "string"), Some(JsonValue::from("text")));

        assert_eq!(value_to_json(None), JsonValue::Null);
        assert_eq!(value_to_json(Some(&Value::Null)), JsonValue::Null);
        assert_eq!(
            value_to_json(Some(&Value::Int(9))),
            JsonValue::from(9)
        );
    }
}
