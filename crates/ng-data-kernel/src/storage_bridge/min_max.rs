use std::cmp::Ordering;
use std::str::FromStr;

use bigdecimal::BigDecimal;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};

use ng_model::Value;

use super::super::date_time::{parse_date_string, parse_datetime_string, parse_time_string};
use super::super::error::DataError;

#[derive(Default)]
struct ExtremumState {
    has_decimal: bool,
    extremum_decimal: Option<BigDecimal>,
    has_datetime: bool,
    extremum_datetime: Option<NaiveDateTime>,
    has_date: bool,
    extremum_date: Option<NaiveDate>,
    has_time: bool,
    extremum_time: Option<NaiveTime>,
}

impl ExtremumState {
    fn result(self) -> Value {
        if self.has_decimal {
            self.extremum_decimal
                .map(Value::Decimal)
                .unwrap_or(Value::Null)
        } else if self.has_date {
            self.extremum_date.map(Value::Date).unwrap_or(Value::Null)
        } else if self.has_datetime {
            self.extremum_datetime
                .map(Value::DateTime)
                .unwrap_or(Value::Null)
        } else if self.has_time {
            self.extremum_time.map(Value::Time).unwrap_or(Value::Null)
        } else {
            Value::Null
        }
    }
}

fn pick<T: Ord + Clone>(current: &Option<T>, value: T, is_min: bool) -> Option<T> {
    match current {
        None => Some(value),
        Some(existing) => {
            let replace = if is_min {
                value < *existing
            } else {
                value > *existing
            };
            if replace {
                Some(value)
            } else {
                Some(existing.clone())
            }
        }
    }
}

fn pick_min<T: Ord + Clone>(current: &Option<T>, value: T) -> Option<T> {
    pick(current, value, true)
}

fn pick_max<T: Ord + Clone>(current: &Option<T>, value: T) -> Option<T> {
    pick(current, value, false)
}

pub(crate) fn convert_str_to_decimal(value: &str) -> Option<BigDecimal> {
    BigDecimal::from_str(value.trim()).ok()
}

pub(crate) fn convert_str_to_datetime(value: &str) -> Option<NaiveDateTime> {
    let parsed = parse_datetime_string(value)?;
    if parsed.time() == NaiveTime::MIN {
        None
    } else {
        Some(parsed)
    }
}

pub(crate) fn convert_str_to_date(value: &str) -> Option<NaiveDate> {
    parse_date_string(value)
}

pub(crate) fn convert_str_to_time(value: &str) -> Option<NaiveTime> {
    parse_time_string(value)
}

fn exchange_decimal(
    state: &mut ExtremumState,
    value: BigDecimal,
    is_min: bool,
    name: &str,
    current: &str,
) -> Result<(), DataError> {
    if state.has_datetime || state.has_date || state.has_time {
        return Err(DataError::invalid_data(format!(
            "type mismatch in extremum function[key={name}, current={current}]"
        )));
    }
    state.has_decimal = true;
    state.extremum_decimal = if is_min {
        pick_min(&state.extremum_decimal, value)
    } else {
        pick_max(&state.extremum_decimal, value)
    };
    Ok(())
}

fn exchange_datetime(
    state: &mut ExtremumState,
    value: NaiveDateTime,
    is_min: bool,
    name: &str,
    current: &str,
) -> Result<(), DataError> {
    if state.has_decimal || state.has_time {
        return Err(DataError::invalid_data(format!(
            "type mismatch in extremum function[key={name}, current={current}]"
        )));
    }
    state.has_datetime = true;
    state.extremum_datetime = if is_min {
        pick_min(&state.extremum_datetime, value)
    } else {
        pick_max(&state.extremum_datetime, value)
    };
    let date = value.date();
    state.extremum_date = if is_min {
        pick_min(&state.extremum_date, date)
    } else {
        pick_max(&state.extremum_date, date)
    };
    Ok(())
}

fn exchange_date(
    state: &mut ExtremumState,
    value: NaiveDate,
    is_min: bool,
    name: &str,
    current: &str,
) -> Result<(), DataError> {
    if state.has_decimal || state.has_time {
        return Err(DataError::invalid_data(format!(
            "type mismatch in extremum function[key={name}, current={current}]"
        )));
    }
    state.has_date = true;
    state.extremum_date = if is_min {
        pick_min(&state.extremum_date, value)
    } else {
        pick_max(&state.extremum_date, value)
    };
    Ok(())
}

fn exchange_time(
    state: &mut ExtremumState,
    value: NaiveTime,
    is_min: bool,
    name: &str,
    current: &str,
) -> Result<(), DataError> {
    if state.has_decimal || state.has_datetime || state.has_date {
        return Err(DataError::invalid_data(format!(
            "type mismatch in extremum function[key={name}, current={current}]"
        )));
    }
    state.has_time = true;
    state.extremum_time = if is_min {
        pick_min(&state.extremum_time, value)
    } else {
        pick_max(&state.extremum_time, value)
    };
    Ok(())
}

fn exchange_string(
    state: &mut ExtremumState,
    text: &str,
    is_min: bool,
    name: &str,
    current: &str,
) -> Result<(), DataError> {
    if let Some(decimal) = convert_str_to_decimal(text) {
        return exchange_decimal(state, decimal, is_min, name, current);
    }
    if let Some(date_time) = convert_str_to_datetime(text) {
        return exchange_datetime(state, date_time, is_min, name, current);
    }
    if let Some(date) = convert_str_to_date(text) {
        return exchange_date(state, date, is_min, name, current);
    }
    if let Some(time) = convert_str_to_time(text) {
        return exchange_time(state, time, is_min, name, current);
    }
    Err(DataError::invalid_data(format!(
        "string[{text}] cannot be converted to any supported type in extremum function[key={name}, current={current}]"
    )))
}

fn exchange_value(
    state: &mut ExtremumState,
    value: &Value,
    is_min: bool,
    name: &str,
    current: &str,
) -> Result<Option<Value>, DataError> {
    match value {
        Value::Null => {
            if is_min {
                Ok(Some(Value::Null))
            } else {
                Ok(None)
            }
        }
        Value::Int(integer) => {
            exchange_decimal(state, BigDecimal::from(*integer), is_min, name, current)?;
            Ok(None)
        }
        Value::Decimal(decimal) => {
            exchange_decimal(state, decimal.clone(), is_min, name, current)?;
            Ok(None)
        }
        Value::Bool(boolean) => {
            exchange_decimal(
                state,
                BigDecimal::from(if *boolean { 1 } else { 0 }),
                is_min,
                name,
                current,
            )?;
            Ok(None)
        }
        Value::DateTime(date_time) => {
            exchange_datetime(state, *date_time, is_min, name, current)?;
            Ok(None)
        }
        Value::Date(date) => {
            exchange_date(state, *date, is_min, name, current)?;
            Ok(None)
        }
        Value::Time(time) => {
            exchange_time(state, *time, is_min, name, current)?;
            Ok(None)
        }
        Value::String(text) => {
            if text.is_empty() {
                return if is_min {
                    Ok(Some(Value::Null))
                } else {
                    Ok(None)
                };
            }
            if text.trim().is_empty() {
                return Err(DataError::invalid_data(format!(
                    "blank string value in extremum function[key={name}, current={current}]"
                )));
            }
            exchange_string(state, text, is_min, name, current)?;
            Ok(None)
        }
        other => Err(DataError::invalid_data(format!(
            "invalid value[{other}] in extremum function[key={name}, current={current}]"
        ))),
    }
}

fn calculate_extremum(
    name: &str,
    current_name: &str,
    data: &Value,
    is_min: bool,
) -> Result<Value, DataError> {
    let Value::Array(items) = data else {
        return Err(DataError::invalid_data(format!(
            "cannot retrieve[key={name}, current={current_name}] from [{data}]"
        )));
    };
    let mut state = ExtremumState::default();
    for item in items {
        if let Some(early) = exchange_value(&mut state, item, is_min, name, current_name)? {
            return Ok(early);
        }
    }
    Ok(state.result())
}

pub(crate) fn min_value(name: &str, current_name: &str, data: &Value) -> Result<Value, DataError> {
    calculate_extremum(name, current_name, data, true)
}

pub(crate) fn max_value(name: &str, current_name: &str, data: &Value) -> Result<Value, DataError> {
    calculate_extremum(name, current_name, data, false)
}

/// Conversion used by `&firstRow` sorting. Mirrors the Python implementation:
/// None/blank string -> None, numeric strings -> Decimal, datetimes/dates
/// normalized to DateTime, non-convertible strings stay strings, invalid types error.
pub(crate) fn to_comparable_value(
    value: &Value,
    name: &str,
    current_name: &str,
) -> Result<Option<Value>, DataError> {
    match value {
        Value::Null => Ok(None),
        Value::String(text) => {
            if text.trim().is_empty() {
                return Ok(None);
            }
            if let Some(decimal) = convert_str_to_decimal(text) {
                return Ok(Some(Value::Decimal(decimal)));
            }
            if let Some(date_time) = convert_str_to_datetime(text) {
                return Ok(Some(Value::DateTime(date_time)));
            }
            if let Some(date) = convert_str_to_date(text) {
                return Ok(Some(Value::DateTime(
                    date.and_hms_opt(0, 0, 0).unwrap_or_default(),
                )));
            }
            Ok(Some(Value::String(text.clone())))
        }
        Value::Int(integer) => Ok(Some(Value::Decimal(BigDecimal::from(*integer)))),
        Value::Decimal(decimal) => Ok(Some(Value::Decimal(decimal.clone()))),
        Value::DateTime(date_time) => Ok(Some(Value::DateTime(*date_time))),
        Value::Date(date) => Ok(Some(Value::DateTime(
            date.and_hms_opt(0, 0, 0).unwrap_or_default(),
        ))),
        Value::Time(time) => Ok(Some(Value::Time(*time))),
        other => Err(DataError::invalid_data(format!(
            "invalid value[{other}] for first row function[key={name}, current={current_name}]"
        ))),
    }
}

pub(crate) fn compare_comparable(
    left: &Value,
    right: &Value,
    name: &str,
    current_name: &str,
) -> Result<Ordering, DataError> {
    match (left, right) {
        (Value::Decimal(left), Value::Decimal(right)) => Ok(left.cmp(right)),
        (Value::DateTime(left), Value::DateTime(right)) => Ok(left.cmp(right)),
        (Value::Time(left), Value::Time(right)) => Ok(left.cmp(right)),
        (Value::String(left), Value::String(right)) => Ok(left.cmp(right)),
        _ => Err(DataError::invalid_data(format!(
            "type mismatch on first row function[key={name}, current={current_name}]"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exchange_value_propagates_type_mismatch_errors() {
        let mut state = ExtremumState {
            has_datetime: true,
            ..ExtremumState::default()
        };
        assert!(exchange_value(&mut state, &Value::Int(1), true, "k", "c").is_err());
        let mut state = ExtremumState {
            has_date: true,
            ..ExtremumState::default()
        };
        assert!(exchange_value(&mut state, &Value::Int(1), false, "k", "c").is_err());
        let mut state = ExtremumState {
            has_time: true,
            ..ExtremumState::default()
        };
        assert!(exchange_value(&mut state, &Value::Int(1), true, "k", "c").is_err());
    }
}
