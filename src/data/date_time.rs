use std::str::FromStr;

use bigdecimal::BigDecimal;
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};

use crate::model::{Factor, FactorType, Value};

use super::error::DataError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DateOrder {
    YearMonthDay,
    DayMonthYear,
    MonthDayYear,
}

#[derive(Clone, Debug)]
pub struct ParsedDateDigits {
    pub order: DateOrder,
    pub date_time: NaiveDateTime,
    pub total_digits: usize,
}

fn tidy_digits(value: &str) -> String {
    value.chars().filter(|ch| ch.is_ascii_digit()).collect()
}

fn parse_date_part(digits: &str, order: DateOrder) -> Option<NaiveDate> {
    let (year, month, day) = match order {
        DateOrder::YearMonthDay => (
            digits[0..4].parse::<i32>().ok()?,
            digits[4..6].parse::<u32>().ok()?,
            digits[6..8].parse::<u32>().ok()?,
        ),
        DateOrder::DayMonthYear => (
            digits[4..8].parse::<i32>().ok()?,
            digits[2..4].parse::<u32>().ok()?,
            digits[0..2].parse::<u32>().ok()?,
        ),
        DateOrder::MonthDayYear => (
            digits[4..8].parse::<i32>().ok()?,
            digits[0..2].parse::<u32>().ok()?,
            digits[2..4].parse::<u32>().ok()?,
        ),
    };
    NaiveDate::from_ymd_opt(year, month, day)
}

fn parse_fraction(digits: &str) -> Option<u32> {
    if digits.is_empty() {
        return Some(0);
    }
    if digits.len() > 6 {
        return None;
    }
    let mut padded = digits.to_string();
    while padded.len() < 6 {
        padded.push('0');
    }
    padded.parse::<u32>().ok()
}

fn parse_date_digits(value: &str) -> Option<(ParsedDateDigits, bool)> {
    let digits = tidy_digits(value);
    let count = digits.len();
    if count < 8 {
        return None;
    }
    if !matches!(count, 8 | 12 | 14) && count < 14 {
        return None;
    }
    let date_part = &digits[..8];
    let time_part = if count >= 12 {
        Some(&digits[8..])
    } else {
        None
    };
    for order in [
        DateOrder::YearMonthDay,
        DateOrder::DayMonthYear,
        DateOrder::MonthDayYear,
    ] {
        let Some(date) = parse_date_part(date_part, order) else {
            continue;
        };
        let (hour, minute, second, microsecond) = match time_part {
            None => (0, 0, 0, 0),
            Some(rest) => {
                if rest.len() < 4 {
                    return None;
                }
                let hour = rest[0..2].parse::<u32>().ok()?;
                let minute = rest[2..4].parse::<u32>().ok()?;
                if rest.len() == 4 {
                    (hour, minute, 0, 0)
                } else if rest.len() == 6 {
                    let second = rest[4..6].parse::<u32>().ok()?;
                    (hour, minute, second, 0)
                } else if rest.len() > 6 {
                    let second = rest[4..6].parse::<u32>().ok()?;
                    let microsecond = parse_fraction(&rest[6..])?;
                    (hour, minute, second, microsecond)
                } else {
                    return None;
                }
            }
        };
        let Some(date_time) = date.and_hms_micro_opt(hour, minute, second, microsecond) else {
            continue;
        };
        return Some((
            ParsedDateDigits {
                order,
                date_time,
                total_digits: count,
            },
            count >= 12,
        ));
    }
    None
}

pub fn parse_date_string(value: &str) -> Option<NaiveDate> {
    let digits = tidy_digits(value);
    if digits.len() != 8 {
        return None;
    }
    for order in [
        DateOrder::YearMonthDay,
        DateOrder::DayMonthYear,
        DateOrder::MonthDayYear,
    ] {
        if let Some(date) = parse_date_part(&digits, order) {
            return Some(date);
        }
    }
    None
}

pub fn parse_datetime_string(value: &str) -> Option<NaiveDateTime> {
    parse_date_digits(value).map(|(parsed, _)| parsed.date_time)
}

pub fn parse_time_string(value: &str) -> Option<NaiveTime> {
    let digits = tidy_digits(value);
    match digits.len() {
        4 => {
            let hour = digits[0..2].parse::<u32>().ok()?;
            let minute = digits[2..4].parse::<u32>().ok()?;
            NaiveTime::from_hms_opt(hour, minute, 0)
        }
        6 => {
            let hour = digits[0..2].parse::<u32>().ok()?;
            let minute = digits[2..4].parse::<u32>().ok()?;
            let second = digits[4..6].parse::<u32>().ok()?;
            NaiveTime::from_hms_opt(hour, minute, second)
        }
        _ => None,
    }
}

fn value_to_string(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::Bool(value) => {
            if *value {
                "True".to_string()
            } else {
                "False".to_string()
            }
        }
        Value::Int(value) => value.to_string(),
        Value::Decimal(value) => value.to_string(),
        Value::String(value) => value.clone(),
        Value::Date(value) => value.format("%Y-%m-%d").to_string(),
        Value::Time(value) => value.format("%H:%M:%S").to_string(),
        Value::DateTime(value) => value.format("%Y-%m-%d %H:%M:%S").to_string(),
        Value::Object(_) | Value::Array(_) => value.to_string(),
    }
}

fn parse_decimal_value(value: &Value) -> Option<BigDecimal> {
    match value {
        Value::Int(value) => Some(BigDecimal::from(*value)),
        Value::Decimal(value) => Some(value.clone()),
        Value::String(value) => BigDecimal::from_str(value.trim()).ok(),
        _ => None,
    }
}

/// Casts a value strictly against the factor type; used for default values and explicit writes.
pub fn cast_value_for_factor(value: &Value, factor: &Factor) -> Result<Value, DataError> {
    if value.is_null() {
        return Ok(Value::Null);
    }
    let factor_type = factor.factor_type.ok_or_else(|| {
        DataError::invalid_factor(format!(
            "factor[name={}, id={}] has no type",
            factor.name, factor.factor_id
        ))
    })?;
    let name = &factor.name;
    match factor_type {
        FactorType::Sequence
        | FactorType::Number
        | FactorType::Unsigned
        | FactorType::Floor
        | FactorType::ResidentialArea
        | FactorType::Age
        | FactorType::BizScale => parse_decimal_value(value)
            .map(Value::Decimal)
            .ok_or_else(|| {
                DataError::invalid_data(format!(
                    "value[{value}] is incompatible with factor[name={name}, type={factor_type:?}]"
                ))
            }),
        FactorType::Year
        | FactorType::HalfYear
        | FactorType::Quarter
        | FactorType::Month
        | FactorType::HalfMonth
        | FactorType::TenDays
        | FactorType::WeekOfYear
        | FactorType::WeekOfMonth
        | FactorType::HalfWeek
        | FactorType::DayOfMonth
        | FactorType::DayOfWeek
        | FactorType::DayKind
        | FactorType::Hour
        | FactorType::HourKind
        | FactorType::Minute
        | FactorType::Second
        | FactorType::Millisecond
        | FactorType::AmPm => parse_decimal_value(value)
            .map(Value::Decimal)
            .ok_or_else(|| {
                DataError::invalid_data(format!(
                    "value[{value}] is incompatible with factor[name={name}, type={factor_type:?}]"
                ))
            }),
        FactorType::Text => match value {
            Value::String(_) => Ok(value.clone()),
            Value::Int(_)
            | Value::Decimal(_)
            | Value::Bool(_)
            | Value::Date(_)
            | Value::Time(_)
            | Value::DateTime(_) => Ok(Value::String(value_to_string(value))),
            _ => Err(DataError::invalid_data(format!(
                "value[{value}] is incompatible with factor[name={name}, type=text]"
            ))),
        },
        FactorType::Address
        | FactorType::Road
        | FactorType::Community
        | FactorType::Email
        | FactorType::Phone
        | FactorType::Mobile
        | FactorType::Fax
        | FactorType::Occupation
        | FactorType::IdNo => match value {
            Value::String(_) => Ok(value.clone()),
            Value::Int(_) | Value::Decimal(_) => Ok(Value::String(value_to_string(value))),
            _ => Err(DataError::invalid_data(format!(
                "value[{value}] is incompatible with factor[name={name}, type={factor_type:?}]"
            ))),
        },
        FactorType::Continent
        | FactorType::Region
        | FactorType::Country
        | FactorType::Province
        | FactorType::City
        | FactorType::District
        | FactorType::ResidenceType
        | FactorType::Gender
        | FactorType::Religion
        | FactorType::Nationality
        | FactorType::BizTrade
        | FactorType::Enum => match value {
            Value::String(_) => Ok(value.clone()),
            Value::Int(_) | Value::Decimal(_) => Ok(Value::String(value_to_string(value))),
            _ => Err(DataError::invalid_data(format!(
                "value[{value}] is incompatible with factor[name={name}, type={factor_type:?}]"
            ))),
        },
        FactorType::FullDatetime | FactorType::Datetime => match value {
            Value::DateTime(_) => Ok(value.clone()),
            Value::Date(date) => Ok(Value::DateTime(date.and_hms_opt(0, 0, 0).unwrap_or_default())),
            Value::Time(_) => Err(DataError::invalid_data(format!(
                "value[{value}] is incompatible with factor[name={name}, type={factor_type:?}]"
            ))),
            Value::String(text) => parse_datetime_string(text)
                .map(Value::DateTime)
                .ok_or_else(|| {
                    DataError::invalid_data(format!(
                        "value[{value}] is incompatible with factor[name={name}, type={factor_type:?}]"
                    ))
                }),
            _ => Err(DataError::invalid_data(format!(
                "value[{value}] is incompatible with factor[name={name}, type={factor_type:?}]"
            ))),
        },
        FactorType::Date | FactorType::DateOfBirth => match value {
            Value::DateTime(date_time) => Ok(Value::Date(date_time.date())),
            Value::Date(_) => Ok(value.clone()),
            Value::Time(_) => Err(DataError::invalid_data(format!(
                "value[{value}] is incompatible with factor[name={name}, type={factor_type:?}]"
            ))),
            Value::String(text) => parse_date_string(text)
                .map(Value::Date)
                .ok_or_else(|| {
                    DataError::invalid_data(format!(
                        "value[{value}] is incompatible with factor[name={name}, type={factor_type:?}]"
                    ))
                }),
            _ => Err(DataError::invalid_data(format!(
                "value[{value}] is incompatible with factor[name={name}, type={factor_type:?}]"
            ))),
        },
        FactorType::Time => match value {
            Value::DateTime(date_time) => Ok(Value::Time(date_time.time())),
            Value::Time(_) => Ok(value.clone()),
            Value::Date(_) => Err(DataError::invalid_data(format!(
                "value[{value}] is incompatible with factor[name={name}, type=time]"
            ))),
            Value::String(text) => parse_time_string(text)
                .map(Value::Time)
                .ok_or_else(|| {
                    DataError::invalid_data(format!(
                        "value[{value}] is incompatible with factor[name={name}, type=time]"
                    ))
                }),
            _ => Err(DataError::invalid_data(format!(
                "value[{value}] is incompatible with factor[name={name}, type=time]"
            ))),
        },
        FactorType::Boolean => match value {
            Value::Bool(_) => Ok(value.clone()),
            Value::Int(value) => Ok(Value::Bool(*value != 0)),
            Value::Decimal(value) => Ok(Value::Bool(!value.to_string().parse::<f64>().unwrap_or(0.0).eq(&0.0))),
            Value::String(text) => match text.trim().to_ascii_lowercase().as_str() {
                "t" | "y" | "yes" | "true" => Ok(Value::Bool(true)),
                "f" | "n" | "no" | "false" => Ok(Value::Bool(false)),
                _ => Err(DataError::invalid_data(format!(
                    "value[{value}] is incompatible with factor[name={name}, type=boolean]"
                ))),
            },
            _ => Err(DataError::invalid_data(format!(
                "value[{value}] is incompatible with factor[name={name}, type=boolean]"
            ))),
        },
        FactorType::Object | FactorType::Array => Err(DataError::UnsupportedFactor {
            message: format!(
                "factor type[{factor_type:?}] is not supported by cast_value_for_factor"
            ),
        }),
    }
}

/// Lenient date/time conversion used while preparing trigger data.
pub fn translate_temporal_value(value: &Value, factor_type: FactorType) -> Value {
    match factor_type {
        FactorType::FullDatetime | FactorType::Datetime => match value {
            Value::String(text) => parse_datetime_string(text)
                .map(Value::DateTime)
                .unwrap_or_else(|| value.clone()),
            Value::Date(date) => Value::DateTime(date.and_hms_opt(0, 0, 0).unwrap_or_default()),
            _ => value.clone(),
        },
        FactorType::Date | FactorType::DateOfBirth => match value {
            Value::String(text) => parse_date_string(text)
                .map(Value::Date)
                .unwrap_or_else(|| value.clone()),
            Value::DateTime(value) => Value::Date(value.date()),
            _ => value.clone(),
        },
        FactorType::Time => match value {
            Value::String(text) => parse_time_string(text)
                .map(Value::Time)
                .unwrap_or_else(|| value.clone()),
            Value::DateTime(value) => Value::Time(value.time()),
            _ => value.clone(),
        },
        _ => value.clone(),
    }
}

/// Parses a date/time string and returns metadata required by date maskers.
pub fn parse_date_for_masking(value: &str) -> Option<ParsedDateDigits> {
    parse_date_digits(value).map(|(parsed, _)| parsed)
}

pub fn format_masked_date_like(
    original: &str,
    parsed: &ParsedDateDigits,
    masked: NaiveDateTime,
) -> String {
    let mut formatted = String::new();
    let (year, month, day) = match parsed.order {
        DateOrder::YearMonthDay => (
            format!("{:04}", masked.year()),
            format!("{:02}", masked.month()),
            format!("{:02}", masked.day()),
        ),
        DateOrder::DayMonthYear => (
            format!("{:04}", masked.year()),
            format!("{:02}", masked.month()),
            format!("{:02}", masked.day()),
        ),
        DateOrder::MonthDayYear => (
            format!("{:04}", masked.year()),
            format!("{:02}", masked.month()),
            format!("{:02}", masked.day()),
        ),
    };
    match parsed.order {
        DateOrder::YearMonthDay => {
            formatted.push_str(&year);
            formatted.push_str(&month);
            formatted.push_str(&day);
        }
        DateOrder::DayMonthYear => {
            formatted.push_str(&day);
            formatted.push_str(&month);
            formatted.push_str(&year);
        }
        DateOrder::MonthDayYear => {
            formatted.push_str(&month);
            formatted.push_str(&day);
            formatted.push_str(&year);
        }
    }
    if parsed.total_digits >= 12 {
        formatted.push_str(&format!("{:02}{:02}", masked.hour(), masked.minute()));
    }
    if parsed.total_digits >= 14 {
        formatted.push_str(&format!("{:02}", masked.second()));
    }
    if parsed.total_digits > 14 {
        formatted.push_str(&format!("{:06}", masked.nanosecond() / 1000));
    }
    let mut digits = formatted.chars();
    let mut result = String::with_capacity(original.len());
    for ch in original.chars() {
        if ch.is_ascii_digit() {
            if let Some(next) = digits.next() {
                result.push(next);
            }
        } else {
            result.push(ch);
        }
    }
    if result.is_empty() { formatted } else { result }
}
