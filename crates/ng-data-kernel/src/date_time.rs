use std::str::FromStr;

use bigdecimal::BigDecimal;
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};

use ng_model::{Factor, FactorType, Value};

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
                // Count validation above allows only 4, 6, or 7+ time digits.
                let hour = rest[0..2].parse::<u32>().ok()?;
                let minute = rest[2..4].parse::<u32>().ok()?;
                if rest.len() == 4 {
                    (hour, minute, 0, 0)
                } else if rest.len() == 6 {
                    let second = rest[4..6].parse::<u32>().ok()?;
                    (hour, minute, second, 0)
                } else {
                    let second = rest[4..6].parse::<u32>().ok()?;
                    let microsecond = parse_fraction(&rest[6..])?;
                    (hour, minute, second, microsecond)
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    use chrono::NaiveTime;
    use ng_model::{Factor, FactorType, Value};

    fn ymd(year: i32, month: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(year, month, day).unwrap()
    }

    fn dt(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> NaiveDateTime {
        ymd(year, month, day).and_hms_opt(hour, minute, second).unwrap()
    }

    fn factor(factor_type: Option<FactorType>) -> Factor {
        Factor {
            factor_id: "f-1".into(),
            name: "field".to_string(),
            factor_type,
            ..Factor::default()
        }
    }

    #[test]
    fn parse_date_string_accepts_supported_orders_and_rejects_others() {
        assert_eq!(parse_date_string("2026-02-15"), Some(ymd(2026, 2, 15)));
        assert_eq!(parse_date_string("2026/02/15"), Some(ymd(2026, 2, 15)));
        assert_eq!(parse_date_string("15022026"), Some(ymd(2026, 2, 15)));
        assert_eq!(parse_date_string("02152026"), Some(ymd(2026, 2, 15)));
        assert_eq!(parse_date_string(" 15-02-2026 "), Some(ymd(2026, 2, 15)));
        assert_eq!(parse_date_string("2026021"), None);
        assert_eq!(parse_date_string("202602150"), None);
        assert_eq!(parse_date_string("99999999"), None);
        assert_eq!(parse_date_string(""), None);
    }

    #[test]
    fn parse_time_string_supports_four_and_six_digits() {
        assert_eq!(
            parse_time_string("13:45"),
            Some(NaiveTime::from_hms_opt(13, 45, 0).unwrap())
        );
        assert_eq!(
            parse_time_string("134530"),
            Some(NaiveTime::from_hms_opt(13, 45, 30).unwrap())
        );
        assert_eq!(parse_time_string("123"), None);
        assert_eq!(parse_time_string("1234567"), None);
        assert_eq!(parse_time_string("2560"), None);
        assert_eq!(parse_time_string("126061"), None);
    }

    #[test]
    fn parse_datetime_string_handles_digits_lengths_and_time_parts() {
        assert_eq!(
            parse_datetime_string("20260215"),
            Some(dt(2026, 2, 15, 0, 0, 0))
        );
        assert_eq!(
            parse_datetime_string("15022026"),
            Some(dt(2026, 2, 15, 0, 0, 0))
        );
        assert_eq!(
            parse_datetime_string("02152026"),
            Some(dt(2026, 2, 15, 0, 0, 0))
        );
        assert_eq!(
            parse_datetime_string("202602151345"),
            Some(dt(2026, 2, 15, 13, 45, 0))
        );
        assert_eq!(
            parse_datetime_string("150220261345"),
            Some(dt(2026, 2, 15, 13, 45, 0))
        );
        assert_eq!(
            parse_datetime_string("021520261345"),
            Some(dt(2026, 2, 15, 13, 45, 0))
        );
        assert_eq!(
            parse_datetime_string("20260215134530"),
            Some(dt(2026, 2, 15, 13, 45, 30))
        );
        assert_eq!(
            parse_datetime_string("202602151345301"),
            Some(ymd(2026, 2, 15).and_hms_micro_opt(13, 45, 30, 100_000).unwrap())
        );
        assert_eq!(
            parse_datetime_string("2026021513453012"),
            Some(ymd(2026, 2, 15).and_hms_micro_opt(13, 45, 30, 120_000).unwrap())
        );
        assert_eq!(
            parse_datetime_string("202602151345301234"),
            Some(ymd(2026, 2, 15).and_hms_micro_opt(13, 45, 30, 123_400).unwrap())
        );
        assert_eq!(
            parse_datetime_string("20260215134530123456"),
            Some(ymd(2026, 2, 15).and_hms_micro_opt(13, 45, 30, 123_456).unwrap())
        );
        assert_eq!(parse_datetime_string("202602151345301234567"), None);
        assert_eq!(parse_datetime_string("202602151"), None);
        assert_eq!(parse_datetime_string("2026021512345"), None);
        assert_eq!(parse_datetime_string("20260215250000"), None);
        assert_eq!(parse_datetime_string("20260215136100"), None);
        assert_eq!(parse_datetime_string("20260215134561"), None);
        assert_eq!(parse_datetime_string("99999999"), None);
        assert_eq!(
            parse_datetime_string("2026-02-15 13:45:30.000001"),
            Some(ymd(2026, 2, 15).and_hms_micro_opt(13, 45, 30, 1).unwrap())
        );
    }

    #[test]
    fn parse_fraction_and_masking_metadata_helpers() {
        assert_eq!(parse_fraction(""), Some(0));
        assert_eq!(parse_fraction("1"), Some(100_000));
        assert_eq!(parse_fraction("123456"), Some(123_456));
        assert_eq!(parse_fraction("1234567"), None);

        let parsed = parse_date_for_masking("2026-02-15").unwrap();
        assert_eq!(parsed.order, DateOrder::YearMonthDay);
        assert_eq!(parsed.total_digits, 8);
        assert_eq!(parsed.date_time, dt(2026, 2, 15, 0, 0, 0));

        let parsed = parse_date_for_masking("15/02/2026").unwrap();
        assert_eq!(parsed.order, DateOrder::DayMonthYear);
        let parsed = parse_date_for_masking("02/15/2026").unwrap();
        assert_eq!(parsed.order, DateOrder::MonthDayYear);
        assert!(parse_date_for_masking("not-a-date").is_none());

        let (parsed, has_time) = parse_date_digits("202602151345").unwrap();
        assert!(has_time);
        assert_eq!(parsed.total_digits, 12);
        let (_, has_time) = parse_date_digits("20260215").unwrap();
        assert!(!has_time);
    }

    #[test]
    fn value_to_string_matches_python_string_conversion() {
        let date = ymd(2026, 2, 15);
        let time = NaiveTime::from_hms_opt(13, 45, 30).unwrap();
        assert_eq!(value_to_string(&Value::Null), "");
        assert_eq!(value_to_string(&Value::Bool(true)), "True");
        assert_eq!(value_to_string(&Value::Bool(false)), "False");
        assert_eq!(value_to_string(&Value::Int(42)), "42");
        assert_eq!(
            value_to_string(&Value::Decimal(BigDecimal::from_str("3.50").unwrap())),
            "3.50"
        );
        assert_eq!(value_to_string(&Value::String("text".into())), "text");
        assert_eq!(value_to_string(&Value::Date(date)), "2026-02-15");
        assert_eq!(value_to_string(&Value::Time(time)), "13:45:30");
        assert_eq!(
            value_to_string(&Value::DateTime(date.and_time(time))),
            "2026-02-15 13:45:30"
        );
        assert_eq!(
            value_to_string(&Value::Object(Default::default())),
            "{}"
        );
        assert_eq!(value_to_string(&Value::Array(vec![])), "[]");
    }

    #[test]
    fn cast_numeric_types_accept_numbers_and_reject_others() {
        let string = Value::String(" 12.5 ".into());
        let decimal = cast_value_for_factor(&string, &factor(Some(FactorType::Sequence))).unwrap();
        assert_eq!(decimal, Value::Decimal(BigDecimal::from_str("12.5").unwrap()));

        let int = cast_value_for_factor(
            &Value::Int(7),
            &factor(Some(FactorType::Number)),
        )
        .unwrap();
        assert_eq!(int, Value::Decimal(BigDecimal::from(7)));

        let existing_decimal =
            cast_value_for_factor(
                &Value::Decimal(BigDecimal::from_str("3.25").unwrap()),
                &factor(Some(FactorType::Unsigned)),
            )
            .unwrap();
        assert_eq!(
            existing_decimal,
            Value::Decimal(BigDecimal::from_str("3.25").unwrap())
        );

        let year = cast_value_for_factor(
            &Value::String("2026".into()),
            &factor(Some(FactorType::Year)),
        )
        .unwrap();
        assert_eq!(year, Value::Decimal(BigDecimal::from(2026)));

        assert!(matches!(
            cast_value_for_factor(&Value::Bool(true), &factor(Some(FactorType::Sequence))),
            Err(DataError::InvalidData { .. })
        ));
        assert!(matches!(
            cast_value_for_factor(
                &Value::String("abc".into()),
                &factor(Some(FactorType::Hour))
            ),
            Err(DataError::InvalidData { .. })
        ));
        assert!(matches!(
            cast_value_for_factor(&Value::Null, &factor(None)),
            Ok(Value::Null)
        ));
        let error = cast_value_for_factor(&Value::Int(1), &factor(None)).unwrap_err();
        assert!(error.to_string().contains("has no type"));
    }

    #[test]
    fn cast_text_and_string_like_types() {
        let text = factor(Some(FactorType::Text));
        let date = ymd(2026, 2, 15);
        let time = NaiveTime::from_hms_opt(13, 45, 30).unwrap();
        let date_time = date.and_time(time);

        assert_eq!(
            cast_value_for_factor(&Value::String("abc".into()), &text).unwrap(),
            Value::String("abc".into())
        );
        for (value, expected) in [
            (Value::Int(5), "5"),
            (
                Value::Decimal(BigDecimal::from_str("3.50").unwrap()),
                "3.50",
            ),
            (Value::Bool(true), "True"),
            (Value::Bool(false), "False"),
            (Value::Date(date), "2026-02-15"),
            (Value::Time(time), "13:45:30"),
            (Value::DateTime(date_time), "2026-02-15 13:45:30"),
        ] {
            assert_eq!(
                cast_value_for_factor(&value, &text).unwrap(),
                Value::String(expected.to_string())
            );
        }
        assert!(matches!(
            cast_value_for_factor(&Value::Array(vec![]), &text),
            Err(DataError::InvalidData { .. })
        ));

        let address = factor(Some(FactorType::Email));
        assert_eq!(
            cast_value_for_factor(&Value::String("a@b.c".into()), &address).unwrap(),
            Value::String("a@b.c".into())
        );
        assert_eq!(
            cast_value_for_factor(&Value::Int(9), &address).unwrap(),
            Value::String("9".into())
        );
        assert_eq!(
            cast_value_for_factor(&Value::Decimal(BigDecimal::from(2)), &address).unwrap(),
            Value::String("2".into())
        );
        assert!(matches!(
            cast_value_for_factor(&Value::Bool(true), &address),
            Err(DataError::InvalidData { .. })
        ));

        let enum_factor = factor(Some(FactorType::Enum));
        assert_eq!(
            cast_value_for_factor(&Value::String("v".into()), &enum_factor).unwrap(),
            Value::String("v".into())
        );
        assert_eq!(
            cast_value_for_factor(&Value::Int(1), &enum_factor).unwrap(),
            Value::String("1".into())
        );
        assert_eq!(
            cast_value_for_factor(&Value::Decimal(BigDecimal::from(2)), &enum_factor).unwrap(),
            Value::String("2".into())
        );
        assert!(matches!(
            cast_value_for_factor(&Value::Date(date), &enum_factor),
            Err(DataError::InvalidData { .. })
        ));
    }

    #[test]
    fn cast_datetime_types() {
        let date = ymd(2026, 2, 15);
        let time = NaiveTime::from_hms_opt(13, 45, 30).unwrap();
        let date_time = date.and_time(time);
        let midnight = dt(2026, 2, 15, 0, 0, 0);

        for factor_type in [FactorType::FullDatetime, FactorType::Datetime] {
            let f = factor(Some(factor_type));
            assert_eq!(
                cast_value_for_factor(&Value::DateTime(date_time), &f).unwrap(),
                Value::DateTime(date_time)
            );
            assert_eq!(
                cast_value_for_factor(&Value::Date(date), &f).unwrap(),
                Value::DateTime(midnight)
            );
            assert_eq!(
                cast_value_for_factor(&Value::String("2026-02-15 13:45:30".into()), &f).unwrap(),
                Value::DateTime(date_time)
            );
            assert_eq!(
                cast_value_for_factor(&Value::String("20260215".into()), &f).unwrap(),
                Value::DateTime(midnight)
            );
            assert!(matches!(
                cast_value_for_factor(&Value::Time(time), &f),
                Err(DataError::InvalidData { .. })
            ));
            assert!(matches!(
                cast_value_for_factor(&Value::String("bad".into()), &f),
                Err(DataError::InvalidData { .. })
            ));
            assert!(matches!(
                cast_value_for_factor(&Value::Int(1), &f),
                Err(DataError::InvalidData { .. })
            ));
        }
    }

    #[test]
    fn cast_date_and_time_types() {
        let date = ymd(2026, 2, 15);
        let time = NaiveTime::from_hms_opt(13, 45, 30).unwrap();
        let date_time = date.and_time(time);

        for factor_type in [FactorType::Date, FactorType::DateOfBirth] {
            let f = factor(Some(factor_type));
            assert_eq!(
                cast_value_for_factor(&Value::DateTime(date_time), &f).unwrap(),
                Value::Date(date)
            );
            assert_eq!(
                cast_value_for_factor(&Value::Date(date), &f).unwrap(),
                Value::Date(date)
            );
            assert_eq!(
                cast_value_for_factor(&Value::String("2026-02-15".into()), &f).unwrap(),
                Value::Date(date)
            );
            assert_eq!(
                cast_value_for_factor(&Value::String("15022026".into()), &f).unwrap(),
                Value::Date(date)
            );
            assert!(matches!(
                cast_value_for_factor(&Value::Time(time), &f),
                Err(DataError::InvalidData { .. })
            ));
            assert!(matches!(
                cast_value_for_factor(&Value::String("bad".into()), &f),
                Err(DataError::InvalidData { .. })
            ));
            assert!(matches!(
                cast_value_for_factor(&Value::Bool(true), &f),
                Err(DataError::InvalidData { .. })
            ));
        }

        let f = factor(Some(FactorType::Time));
        assert_eq!(
            cast_value_for_factor(&Value::DateTime(date_time), &f).unwrap(),
            Value::Time(time)
        );
        assert_eq!(
            cast_value_for_factor(&Value::Time(time), &f).unwrap(),
            Value::Time(time)
        );
        assert_eq!(
            cast_value_for_factor(&Value::String("13:45:30".into()), &f).unwrap(),
            Value::Time(time)
        );
        assert_eq!(
            cast_value_for_factor(&Value::String("1345".into()), &f).unwrap(),
            Value::Time(NaiveTime::from_hms_opt(13, 45, 0).unwrap())
        );
        assert!(matches!(
            cast_value_for_factor(&Value::Date(date), &f),
            Err(DataError::InvalidData { .. })
        ));
        assert!(matches!(
            cast_value_for_factor(&Value::String("bad".into()), &f),
            Err(DataError::InvalidData { .. })
        ));
        assert!(matches!(
            cast_value_for_factor(&Value::Int(1), &f),
            Err(DataError::InvalidData { .. })
        ));
    }

    #[test]
    fn cast_boolean_and_unsupported_types() {
        let f = factor(Some(FactorType::Boolean));
        assert_eq!(
            cast_value_for_factor(&Value::Bool(true), &f).unwrap(),
            Value::Bool(true)
        );
        assert_eq!(
            cast_value_for_factor(&Value::Int(0), &f).unwrap(),
            Value::Bool(false)
        );
        assert_eq!(
            cast_value_for_factor(&Value::Int(-1), &f).unwrap(),
            Value::Bool(true)
        );
        assert_eq!(
            cast_value_for_factor(&Value::Decimal(BigDecimal::from(0)), &f).unwrap(),
            Value::Bool(false)
        );
        assert_eq!(
            cast_value_for_factor(&Value::Decimal(BigDecimal::from(2)), &f).unwrap(),
            Value::Bool(true)
        );
        for text in ["t", "Y", "yes", "TRUE", " true "] {
            assert_eq!(
                cast_value_for_factor(&Value::String(text.into()), &f).unwrap(),
                Value::Bool(true)
            );
        }
        for text in ["f", "N", "no", "FALSE", "false"] {
            assert_eq!(
                cast_value_for_factor(&Value::String(text.into()), &f).unwrap(),
                Value::Bool(false)
            );
        }
        assert!(matches!(
            cast_value_for_factor(&Value::String("maybe".into()), &f),
            Err(DataError::InvalidData { .. })
        ));
        assert!(matches!(
            cast_value_for_factor(&Value::Date(ymd(2026, 2, 15)), &f),
            Err(DataError::InvalidData { .. })
        ));

        for factor_type in [FactorType::Object, FactorType::Array] {
            assert!(matches!(
                cast_value_for_factor(&Value::String("x".into()), &factor(Some(factor_type))),
                Err(DataError::UnsupportedFactor { .. })
            ));
        }
    }

    #[test]
    fn translate_temporal_value_converts_and_falls_back() {
        let date = ymd(2026, 2, 15);
        let time = NaiveTime::from_hms_opt(13, 45, 30).unwrap();
        let date_time = date.and_time(time);
        let midnight = dt(2026, 2, 15, 0, 0, 0);

        for factor_type in [FactorType::FullDatetime, FactorType::Datetime] {
            assert_eq!(
                translate_temporal_value(
                    &Value::String("2026-02-15 13:45:30".into()),
                    factor_type
                ),
                Value::DateTime(date_time)
            );
            assert_eq!(
                translate_temporal_value(&Value::String("bad".into()), factor_type),
                Value::String("bad".into())
            );
            assert_eq!(
                translate_temporal_value(&Value::Date(date), factor_type),
                Value::DateTime(midnight)
            );
            assert_eq!(
                translate_temporal_value(&Value::DateTime(date_time), factor_type),
                Value::DateTime(date_time)
            );
            assert_eq!(
                translate_temporal_value(&Value::Time(time), factor_type),
                Value::Time(time)
            );
        }

        for factor_type in [FactorType::Date, FactorType::DateOfBirth] {
            assert_eq!(
                translate_temporal_value(&Value::String("2026-02-15".into()), factor_type),
                Value::Date(date)
            );
            assert_eq!(
                translate_temporal_value(&Value::String("bad".into()), factor_type),
                Value::String("bad".into())
            );
            assert_eq!(
                translate_temporal_value(&Value::DateTime(date_time), factor_type),
                Value::Date(date)
            );
            assert_eq!(
                translate_temporal_value(&Value::Date(date), factor_type),
                Value::Date(date)
            );
            assert_eq!(
                translate_temporal_value(&Value::Time(time), factor_type),
                Value::Time(time)
            );
        }

        assert_eq!(
            translate_temporal_value(&Value::String("13:45:30".into()), FactorType::Time),
            Value::Time(time)
        );
        assert_eq!(
            translate_temporal_value(&Value::String("bad".into()), FactorType::Time),
            Value::String("bad".into())
        );
        assert_eq!(
            translate_temporal_value(&Value::DateTime(date_time), FactorType::Time),
            Value::Time(time)
        );
        assert_eq!(
            translate_temporal_value(&Value::Date(date), FactorType::Time),
            Value::Date(date)
        );
        assert_eq!(
            translate_temporal_value(&Value::Int(5), FactorType::Text),
            Value::Int(5)
        );
    }

    #[test]
    fn format_masked_date_like_preserves_order_and_separators() {
        let masked_date = dt(2026, 1, 1, 0, 0, 0);

        let parsed = parse_date_for_masking("2026-02-15").unwrap();
        assert_eq!(
            format_masked_date_like("2026-02-15", &parsed, masked_date),
            "2026-01-01"
        );
        let parsed = parse_date_for_masking("15/02/2026").unwrap();
        assert_eq!(
            format_masked_date_like("15/02/2026", &parsed, masked_date),
            "01/01/2026"
        );
        let parsed = parse_date_for_masking("02/15/2026").unwrap();
        assert_eq!(
            format_masked_date_like("02/15/2026", &parsed, masked_date),
            "01/01/2026"
        );

        let masked_datetime = ymd(2026, 1, 1)
            .and_hms_micro_opt(13, 45, 30, 123_000)
            .unwrap();
        let parsed = parse_date_for_masking("202602151345").unwrap();
        assert_eq!(
            format_masked_date_like("202602151345", &parsed, masked_datetime),
            "202601011345"
        );
        let parsed = parse_date_for_masking("20260215134530").unwrap();
        assert_eq!(
            format_masked_date_like("20260215134530", &parsed, masked_datetime),
            "20260101134530"
        );
        let parsed = parse_date_for_masking("20260215134530123").unwrap();
        assert_eq!(parsed.total_digits, 17);
        assert_eq!(
            format_masked_date_like("20260215134530123", &parsed, masked_datetime),
            "20260101134530123"
        );

        let parsed = ParsedDateDigits {
            order: DateOrder::YearMonthDay,
            date_time: dt(2026, 2, 15, 13, 45, 30),
            total_digits: 12,
        };
        assert_eq!(
            format_masked_date_like("", &parsed, masked_datetime),
            "202601011345"
        );
    }
}
