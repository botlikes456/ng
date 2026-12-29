use std::fmt::{Display, Formatter};

use bigdecimal::BigDecimal;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use indexmap::IndexMap;

use crate::datetime_helper::{
    get_day_of_month, get_day_of_week, get_half_year, get_month, get_quarter, get_week_of_month,
    get_week_of_year, get_year, is_date, is_time, truncate_datetime,
};
use crate::numeric_helper::{parse_decimal, to_decimal};

/// Dynamic runtime value used by value-expression helpers.
#[derive(Clone, Debug, PartialEq)]
pub enum ExpressionValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Decimal(BigDecimal),
    String(String),
    Date(NaiveDate),
    Time(NaiveTime),
    DateTime(NaiveDateTime),
    Array(Vec<ExpressionValue>),
    Object(IndexMap<String, ExpressionValue>),
}

impl ExpressionValue {
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
}

fn python_float_string(value: f64) -> String {
    if value.is_finite() && value.fract() == 0.0 {
        format!("{value:.1}")
    } else {
        value.to_string()
    }
}

impl Display for ExpressionValue {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Null => f.write_str("None"),
            Self::Bool(value) => f.write_str(if *value { "True" } else { "False" }),
            Self::Int(value) => write!(f, "{value}"),
            Self::Float(value) => f.write_str(&python_float_string(*value)),
            Self::Decimal(value) => write!(f, "{value}"),
            Self::String(value) => f.write_str(value),
            Self::Date(value) => write!(f, "{}", value.format("%Y-%m-%d")),
            Self::Time(value) => write!(f, "{}", value.format("%H:%M:%S%.f")),
            Self::DateTime(value) => write!(f, "{}", value.format("%Y-%m-%d %H:%M:%S%.f")),
            Self::Array(values) => {
                let mut output = String::from("[");
                for (index, value) in values.iter().enumerate() {
                    if index > 0 {
                        output.push_str(", ");
                    }
                    output.push_str(&value.to_string());
                }
                output.push(']');
                f.write_str(&output)
            }
            Self::Object(values) => {
                let mut output = String::from("{");
                for (index, (key, value)) in values.iter().enumerate() {
                    if index > 0 {
                        output.push_str(", ");
                    }
                    output.push_str(&format!("'{key}': {value}"));
                }
                output.push('}');
                f.write_str(&output)
            }
        }
    }
}

impl From<bool> for ExpressionValue {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<i32> for ExpressionValue {
    fn from(value: i32) -> Self {
        Self::Int(i64::from(value))
    }
}

impl From<i64> for ExpressionValue {
    fn from(value: i64) -> Self {
        Self::Int(value)
    }
}

impl From<f64> for ExpressionValue {
    fn from(value: f64) -> Self {
        Self::Float(value)
    }
}

impl From<BigDecimal> for ExpressionValue {
    fn from(value: BigDecimal) -> Self {
        Self::Decimal(value)
    }
}

impl From<String> for ExpressionValue {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<&str> for ExpressionValue {
    fn from(value: &str) -> Self {
        Self::String(value.to_string())
    }
}

impl From<NaiveDate> for ExpressionValue {
    fn from(value: NaiveDate) -> Self {
        Self::Date(value)
    }
}

impl From<NaiveTime> for ExpressionValue {
    fn from(value: NaiveTime) -> Self {
        Self::Time(value)
    }
}

impl From<NaiveDateTime> for ExpressionValue {
    fn from(value: NaiveDateTime) -> Self {
        Self::DateTime(value)
    }
}

impl From<Vec<ExpressionValue>> for ExpressionValue {
    fn from(value: Vec<ExpressionValue>) -> Self {
        Self::Array(value)
    }
}

impl From<IndexMap<String, ExpressionValue>> for ExpressionValue {
    fn from(value: IndexMap<String, ExpressionValue>) -> Self {
        Self::Object(value)
    }
}

/// Empty means null, empty string, empty array, or empty object.
pub fn is_empty(value: &ExpressionValue) -> bool {
    match value {
        ExpressionValue::Null => true,
        ExpressionValue::String(value) => value.is_empty(),
        ExpressionValue::Array(values) => values.is_empty(),
        ExpressionValue::Object(values) => values.is_empty(),
        _ => false,
    }
}

pub fn is_not_empty(value: &ExpressionValue) -> bool {
    !is_empty(value)
}

fn normalize_time(time: NaiveTime) -> NaiveTime {
    time.with_nanosecond(0).expect("zero nanosecond is valid")
}

pub fn equals_decimal(value: &ExpressionValue, another: &ExpressionValue) -> bool {
    let Some(left) = to_decimal(value) else {
        return false;
    };
    if let Some(right) = numeric_decimal(another) {
        return left == right;
    }
    match another {
        ExpressionValue::String(text) => parse_decimal(text)
            .map(|right| left == right)
            .unwrap_or(false),
        _ => false,
    }
}

fn numeric_decimal(value: &ExpressionValue) -> Option<BigDecimal> {
    match value {
        ExpressionValue::Bool(value) => Some(BigDecimal::from(i64::from(*value))),
        ExpressionValue::Int(value) => Some(BigDecimal::from(*value)),
        ExpressionValue::Float(value) => parse_decimal(&value.to_string()),
        ExpressionValue::Decimal(value) => Some(value.clone()),
        _ => None,
    }
}

pub fn equals_time(
    value: NaiveTime,
    another: &ExpressionValue,
    formats: &[String],
) -> bool {
    let left = normalize_time(value);
    match another {
        ExpressionValue::Time(right) => left == normalize_time(*right),
        ExpressionValue::String(text) => {
            let (parsed, right) = is_time(Some(text), formats);
            parsed && right.map(|r| left == normalize_time(r)).unwrap_or(false)
        }
        _ => false,
    }
}

pub fn equals_date(
    value: NaiveDate,
    another: &ExpressionValue,
    formats: &[String],
) -> bool {
    match another {
        ExpressionValue::Date(right) => value == *right,
        ExpressionValue::DateTime(right) => value == right.date(),
        ExpressionValue::String(text) => {
            let (parsed, right) = is_date(Some(text), formats);
            parsed
                && right
                    .map(|r| value == r.date())
                    .unwrap_or(false)
        }
        _ => false,
    }
}

pub fn equals_bool(value: bool, another: &ExpressionValue) -> bool {
    match another {
        ExpressionValue::Bool(right) => value == *right,
        ExpressionValue::Int(right) => {
            if value { *right == 1 } else { *right == 0 }
        }
        ExpressionValue::Float(right) => {
            if value { *right == 1.0 } else { *right == 0.0 }
        }
        ExpressionValue::Decimal(right) => {
            if value {
                right == &BigDecimal::from(1)
            } else {
                right == &BigDecimal::from(0)
            }
        }
        ExpressionValue::String(text) => {
            let lower = text.to_lowercase();
            if value {
                matches!(lower.as_str(), "1" | "t" | "true" | "y" | "yes")
            } else {
                matches!(lower.as_str(), "0" | "f" | "false" | "n" | "no")
            }
        }
        _ => false,
    }
}

fn is_none_or_empty_string(value: &ExpressionValue) -> bool {
    match value {
        ExpressionValue::Null => true,
        ExpressionValue::String(text) => text.is_empty(),
        _ => false,
    }
}

pub fn value_equals(
    one: &ExpressionValue,
    another: &ExpressionValue,
    time_formats: &[String],
    date_formats: &[String],
) -> bool {
    if is_none_or_empty_string(one) {
        return is_none_or_empty_string(another);
    }
    if is_none_or_empty_string(another) {
        return false;
    }
    match (one, another) {
        (ExpressionValue::Bool(value), _) => equals_bool(*value, another),
        (_, ExpressionValue::Bool(value)) => equals_bool(*value, one),
        (ExpressionValue::Int(_) | ExpressionValue::Float(_) | ExpressionValue::Decimal(_), _) => {
            equals_decimal(one, another)
        }
        (_, ExpressionValue::Int(_) | ExpressionValue::Float(_) | ExpressionValue::Decimal(_)) => {
            equals_decimal(another, one)
        }
        (ExpressionValue::Time(value), _) => equals_time(*value, another, time_formats),
        (_, ExpressionValue::Time(value)) => equals_time(*value, one, time_formats),
        (ExpressionValue::Date(value), _) => equals_date(*value, another, date_formats),
        (ExpressionValue::DateTime(value), _) => {
            equals_date(truncate_datetime(*value).date(), another, date_formats)
        }
        (_, ExpressionValue::Date(value)) => equals_date(*value, one, date_formats),
        (_, ExpressionValue::DateTime(value)) => {
            equals_date(truncate_datetime(*value).date(), one, date_formats)
        }
        (ExpressionValue::String(left), ExpressionValue::String(right)) => left == right,
        _ => false,
    }
}

pub fn value_not_equals(
    one: &ExpressionValue,
    another: &ExpressionValue,
    time_formats: &[String],
    date_formats: &[String],
) -> bool {
    !value_equals(one, another, time_formats, date_formats)
}

pub fn less_or_equals_decimal(
    value: &ExpressionValue,
    another: &ExpressionValue,
    allow_equals: bool,
) -> (bool, Option<bool>) {
    let Some(left) = to_decimal(value) else {
        return (false, None);
    };
    let right = match another {
        ExpressionValue::String(text) => parse_decimal(text),
        other => numeric_decimal(other),
    };
    match right {
        Some(right) => (true, Some(if allow_equals { left <= right } else { left < right })),
        None => (false, None),
    }
}

pub fn greater_or_equals_decimal(
    value: &ExpressionValue,
    another: &ExpressionValue,
    allow_equals: bool,
) -> (bool, Option<bool>) {
    let Some(left) = to_decimal(value) else {
        return (false, None);
    };
    let right = match another {
        ExpressionValue::String(text) => parse_decimal(text),
        other => numeric_decimal(other),
    };
    match right {
        Some(right) => (true, Some(if allow_equals { left >= right } else { left > right })),
        None => (false, None),
    }
}

pub fn less_or_equals_time(
    value: NaiveTime,
    another: &ExpressionValue,
    formats: &[String],
    allow_equals: bool,
) -> (bool, Option<bool>) {
    let left = normalize_time(value);
    let right = match another {
        ExpressionValue::Time(right) => Some(normalize_time(*right)),
        ExpressionValue::String(text) => {
            let (parsed, right) = is_time(Some(text), formats);
            if parsed { right.map(normalize_time) } else { None }
        }
        _ => None,
    };
    match right {
        Some(right) => (true, Some(if allow_equals { left <= right } else { left < right })),
        None => (false, None),
    }
}

pub fn greater_or_equals_time(
    value: NaiveTime,
    another: &ExpressionValue,
    formats: &[String],
    allow_equals: bool,
) -> (bool, Option<bool>) {
    let left = normalize_time(value);
    let right = match another {
        ExpressionValue::Time(right) => Some(normalize_time(*right)),
        ExpressionValue::String(text) => {
            let (parsed, right) = is_time(Some(text), formats);
            if parsed { right.map(normalize_time) } else { None }
        }
        _ => None,
    };
    match right {
        Some(right) => (true, Some(if allow_equals { left >= right } else { left > right })),
        None => (false, None),
    }
}

fn compare_date(
    another: &ExpressionValue,
    formats: &[String],
) -> Option<NaiveDate> {
    match another {
        ExpressionValue::Date(right) => Some(*right),
        ExpressionValue::DateTime(right) => Some(right.date()),
        ExpressionValue::String(text) => {
            let (parsed, right) = is_date(Some(text), formats);
            if parsed { right.map(|r| r.date()) } else { None }
        }
        _ => None,
    }
}

pub fn less_or_equals_date(
    value: NaiveDate,
    another: &ExpressionValue,
    formats: &[String],
    allow_equals: bool,
) -> (bool, Option<bool>) {
    match compare_date(another, formats) {
        Some(right) => (true, Some(if allow_equals { value <= right } else { value < right })),
        None => (false, None),
    }
}

pub fn greater_or_equals_date(
    value: NaiveDate,
    another: &ExpressionValue,
    formats: &[String],
    allow_equals: bool,
) -> (bool, Option<bool>) {
    match compare_date(another, formats) {
        Some(right) => (true, Some(if allow_equals { value >= right } else { value > right })),
        None => (false, None),
    }
}

/// Re-exported field getters keep the value-expression module self-contained for callers.
pub fn extract_year(value: &ExpressionValue) -> Option<i32> {
    match value {
        ExpressionValue::Date(date) => Some(get_year(*date)),
        ExpressionValue::DateTime(datetime) => Some(get_year(datetime.date())),
        _ => None,
    }
}

pub fn extract_month(value: &ExpressionValue) -> Option<i64> {
    match value {
        ExpressionValue::Date(date) => Some(get_month(*date)),
        ExpressionValue::DateTime(datetime) => Some(get_month(datetime.date())),
        _ => None,
    }
}

pub fn extract_quarter(value: &ExpressionValue) -> Option<i64> {
    match value {
        ExpressionValue::Date(date) => Some(get_quarter(*date)),
        ExpressionValue::DateTime(datetime) => Some(get_quarter(datetime.date())),
        _ => None,
    }
}

pub fn extract_half_year(value: &ExpressionValue) -> Option<i64> {
    match value {
        ExpressionValue::Date(date) => Some(get_half_year(*date)),
        ExpressionValue::DateTime(datetime) => Some(get_half_year(datetime.date())),
        _ => None,
    }
}

pub fn extract_week_of_year(value: &ExpressionValue) -> Option<i64> {
    match value {
        ExpressionValue::Date(date) => Some(get_week_of_year(*date)),
        ExpressionValue::DateTime(datetime) => Some(get_week_of_year(datetime.date())),
        _ => None,
    }
}

pub fn extract_week_of_month(value: &ExpressionValue) -> Option<i64> {
    match value {
        ExpressionValue::Date(date) => Some(get_week_of_month(*date)),
        ExpressionValue::DateTime(datetime) => Some(get_week_of_month(datetime.date())),
        _ => None,
    }
}

pub fn extract_day_of_month(value: &ExpressionValue) -> Option<u32> {
    match value {
        ExpressionValue::Date(date) => Some(get_day_of_month(*date)),
        ExpressionValue::DateTime(datetime) => Some(get_day_of_month(datetime.date())),
        _ => None,
    }
}

pub fn extract_day_of_week(value: &ExpressionValue) -> Option<i64> {
    match value {
        ExpressionValue::Date(date) => Some(get_day_of_week(*date)),
        ExpressionValue::DateTime(datetime) => Some(get_day_of_week(datetime.date())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
    use std::str::FromStr;

    fn d(year: i32, month: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(year, month, day).unwrap()
    }

    fn dt(year: i32, month: u32, day: u32, h: u32, m: u32, s: u32) -> NaiveDateTime {
        d(year, month, day).and_hms_opt(h, m, s).unwrap()
    }

    fn t(h: u32, m: u32, s: u32) -> NaiveTime {
        NaiveTime::from_hms_opt(h, m, s).unwrap()
    }

    fn dec(text: &str) -> ExpressionValue {
        ExpressionValue::Decimal(BigDecimal::from_str(text).unwrap())
    }

    fn tf() -> Vec<String> {
        vec!["%H%M%S".to_string(), "%H%M".to_string()]
    }

    fn df() -> Vec<String> {
        vec![
            "%Y%m%d%H%M%S".to_string(),
            "%Y%m%d".to_string(),
        ]
    }

    #[test]
    fn conversions_and_display_cover_variants() {
        assert!(ExpressionValue::Null.is_null());
        assert!(!ExpressionValue::from(1).is_null());
        assert_eq!(ExpressionValue::from(true), ExpressionValue::Bool(true));
        assert_eq!(ExpressionValue::from(2i32), ExpressionValue::Int(2));
        assert_eq!(ExpressionValue::from(2i64), ExpressionValue::Int(2));
        assert_eq!(ExpressionValue::from(1.5f64), ExpressionValue::Float(1.5));
        assert_eq!(
            ExpressionValue::from(BigDecimal::from_str("1.2").unwrap()),
            dec("1.2")
        );
        assert_eq!(ExpressionValue::from("x".to_string()), ExpressionValue::String("x".into()));
        assert_eq!(ExpressionValue::from("x"), ExpressionValue::String("x".into()));
        assert_eq!(ExpressionValue::from(d(2026, 1, 2)), ExpressionValue::Date(d(2026, 1, 2)));
        assert_eq!(ExpressionValue::from(t(1, 2, 3)), ExpressionValue::Time(t(1, 2, 3)));
        assert_eq!(ExpressionValue::from(dt(2026, 1, 2, 3, 4, 5)), ExpressionValue::DateTime(dt(2026, 1, 2, 3, 4, 5)));
        assert_eq!(
            ExpressionValue::from(vec![ExpressionValue::from(1)]),
            ExpressionValue::Array(vec![ExpressionValue::from(1)])
        );
        let mut map = IndexMap::new();
        map.insert("a".to_string(), ExpressionValue::from(1));
        assert_eq!(ExpressionValue::from(map.clone()), ExpressionValue::Object(map.clone()));

        assert_eq!(ExpressionValue::Null.to_string(), "None");
        assert_eq!(ExpressionValue::Bool(true).to_string(), "True");
        assert_eq!(ExpressionValue::Bool(false).to_string(), "False");
        assert_eq!(ExpressionValue::Int(1).to_string(), "1");
        assert_eq!(ExpressionValue::Float(1.0).to_string(), "1.0");
        assert_eq!(ExpressionValue::Float(1.5).to_string(), "1.5");
        assert_eq!(dec("1.2").to_string(), "1.2");
        assert_eq!(ExpressionValue::String("x".into()).to_string(), "x");
        assert_eq!(ExpressionValue::Date(d(2026, 1, 2)).to_string(), "2026-01-02");
        assert_eq!(ExpressionValue::Time(t(3, 4, 5)).to_string(), "03:04:05");
        assert_eq!(
            ExpressionValue::DateTime(dt(2026, 1, 2, 3, 4, 5)).to_string(),
            "2026-01-02 03:04:05"
        );
        assert_eq!(
            ExpressionValue::Array(vec![ExpressionValue::from(1), ExpressionValue::from("a")])
                .to_string(),
            "[1, a]"
        );
        let mut two = map.clone();
        two.insert("b".to_string(), ExpressionValue::from(2));
        assert_eq!(
            ExpressionValue::Object(two).to_string(),
            "{'a': 1, 'b': 2}"
        );
        assert_eq!(ExpressionValue::Object(map).to_string(), "{'a': 1}");
        assert_eq!(
            ExpressionValue::from(BigDecimal::from(3)),
            ExpressionValue::Decimal(BigDecimal::from(3))
        );
    }

    #[test]
    fn empty_checks_cover_all_container_types() {
        assert!(is_empty(&ExpressionValue::Null));
        assert!(is_empty(&ExpressionValue::String(String::new())));
        assert!(is_empty(&ExpressionValue::Array(vec![])));
        assert!(is_empty(&ExpressionValue::Object(IndexMap::new())));
        assert!(!is_empty(&ExpressionValue::String(" ".into())));
        assert!(!is_empty(&ExpressionValue::Int(0)));
        assert!(!is_empty(&ExpressionValue::Bool(false)));
        assert!(!is_empty(&ExpressionValue::Array(vec![ExpressionValue::Null])));
        let mut map = IndexMap::new();
        map.insert("a".to_string(), ExpressionValue::Null);
        assert!(!is_empty(&ExpressionValue::Object(map)));
        assert!(is_not_empty(&ExpressionValue::Int(0)));
        assert!(!is_not_empty(&ExpressionValue::Null));
    }

    #[test]
    fn equals_decimal_and_bool_cover_type_combinations() {
        assert!(equals_decimal(&ExpressionValue::Int(1), &ExpressionValue::Decimal(BigDecimal::from(1))));
        assert!(equals_decimal(&ExpressionValue::Float(1.5), &ExpressionValue::Float(1.5)));
        assert!(equals_decimal(&ExpressionValue::Int(1), &ExpressionValue::String("1.0".into())));
        assert!(equals_decimal(&ExpressionValue::Bool(true), &ExpressionValue::Int(1)));
        assert!(equals_decimal(&ExpressionValue::Int(1), &ExpressionValue::Bool(true)));
        assert!(!equals_decimal(&ExpressionValue::Int(1), &ExpressionValue::String("x".into())));
        assert!(!equals_decimal(&ExpressionValue::Int(1), &ExpressionValue::Null));
        assert!(!equals_decimal(&ExpressionValue::Null, &ExpressionValue::Int(1)));
        assert!(!equals_decimal(&ExpressionValue::Time(t(1, 0, 0)), &ExpressionValue::Int(1)));

        assert!(equals_bool(true, &ExpressionValue::Bool(true)));
        assert!(!equals_bool(true, &ExpressionValue::Bool(false)));
        assert!(equals_bool(true, &ExpressionValue::Int(1)));
        assert!(!equals_bool(false, &ExpressionValue::Int(1)));
        assert!(equals_bool(false, &ExpressionValue::Int(0)));
        assert!(equals_bool(true, &ExpressionValue::Float(1.0)));
        assert!(equals_bool(false, &ExpressionValue::Float(0.0)));
        assert!(!equals_bool(true, &ExpressionValue::Float(2.0)));
        assert!(equals_bool(true, &ExpressionValue::Decimal(BigDecimal::from(1))));
        assert!(!equals_bool(true, &ExpressionValue::Decimal(BigDecimal::from(2))));
        assert!(equals_bool(false, &ExpressionValue::Decimal(BigDecimal::from(0))));
        assert!(!equals_bool(false, &ExpressionValue::Decimal(BigDecimal::from(1))));
        for text in ["1", "t", "TRUE", "y", "Yes"] {
            assert!(equals_bool(true, &ExpressionValue::String(text.into())));
            assert!(!equals_bool(false, &ExpressionValue::String(text.into())));
        }
        for text in ["0", "f", "False", "n", "no"] {
            assert!(!equals_bool(true, &ExpressionValue::String(text.into())));
            assert!(equals_bool(false, &ExpressionValue::String(text.into())));
        }
        assert!(!equals_bool(true, &ExpressionValue::String("maybe".into())));
        assert!(!equals_bool(false, &ExpressionValue::String("maybe".into())));
        assert!(!equals_bool(true, &ExpressionValue::Null));
    }

    #[test]
    fn equals_time_and_date_cover_all_branches() {
        let with_nanos = NaiveTime::from_hms_nano_opt(10, 30, 45, 500).unwrap();
        assert!(equals_time(
            with_nanos,
            &ExpressionValue::Time(t(10, 30, 45)),
            &tf()
        ));
        assert!(equals_time(
            t(10, 30, 45),
            &ExpressionValue::String("103045".into()),
            &tf()
        ));
        assert!(!equals_time(
            t(10, 30, 45),
            &ExpressionValue::String("bad".into()),
            &tf()
        ));
        assert!(!equals_time(t(10, 30, 45), &ExpressionValue::Int(1), &tf()));

        assert!(equals_date(
            d(2026, 1, 2),
            &ExpressionValue::Date(d(2026, 1, 2)),
            &df()
        ));
        assert!(equals_date(
            d(2026, 1, 2),
            &ExpressionValue::DateTime(dt(2026, 1, 2, 5, 6, 7)),
            &df()
        ));
        assert!(equals_date(
            d(2026, 1, 2),
            &ExpressionValue::String("20260102050607".into()),
            &df()
        ));
        assert!(!equals_date(
            d(2026, 1, 2),
            &ExpressionValue::String("bad".into()),
            &df()
        ));
        assert!(!equals_date(d(2026, 1, 2), &ExpressionValue::Int(1), &df()));
        assert!(equals_date(
            d(2026, 1, 2),
            &ExpressionValue::String("20260102".into()),
            &["%Y%m%d".to_string()]
        ));
    }

    #[test]
    fn value_equals_matches_upstream_matrix() {
        let tformats = tf();
        let dformats = df();
        assert!(value_equals(&ExpressionValue::Null, &ExpressionValue::Null, &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::String(String::new()), &ExpressionValue::Null, &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::Null, &ExpressionValue::String(String::new()), &tformats, &dformats));
        assert!(!value_equals(&ExpressionValue::Null, &ExpressionValue::Int(0), &tformats, &dformats));
        assert!(!value_equals(&ExpressionValue::Int(0), &ExpressionValue::Null, &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::Bool(true), &ExpressionValue::String("yes".into()), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::String("1".into()), &ExpressionValue::Bool(true), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::Int(1), &ExpressionValue::String("1".into()), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::String("1.0".into()), &ExpressionValue::Int(1), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::String("1".into()), &ExpressionValue::Int(1), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::String("1".into()), &ExpressionValue::Decimal(BigDecimal::from(1)), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::String("1.0".into()), &ExpressionValue::Float(1.0), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::String("x".into()), &ExpressionValue::String("x".into()), &tformats, &dformats));
        assert!(!value_equals(&ExpressionValue::String("x".into()), &ExpressionValue::Bool(true), &tformats, &dformats));
        assert!(!value_equals(&ExpressionValue::String("x".into()), &ExpressionValue::Array(vec![]), &tformats, &dformats));
        assert!(!value_equals(&ExpressionValue::Array(vec![]), &ExpressionValue::Array(vec![]), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::Time(t(1, 2, 3)), &ExpressionValue::String("010203".into()), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::String("010203".into()), &ExpressionValue::Time(t(1, 2, 3)), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::Date(d(2026, 1, 2)), &ExpressionValue::String("20260102".into()), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::DateTime(dt(2026, 1, 2, 3, 4, 5)), &ExpressionValue::String("20260102".into()), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::String("20260102".into()), &ExpressionValue::Date(d(2026, 1, 2)), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::String("20260102".into()), &ExpressionValue::DateTime(dt(2026, 1, 2, 3, 4, 5)), &tformats, &dformats));
        assert!(value_equals(&ExpressionValue::String("x".into()), &ExpressionValue::String("x".into()), &tf(), &["%Q".to_string()]));
        assert!(!value_not_equals(&ExpressionValue::Int(1), &ExpressionValue::Int(1), &tformats, &dformats));
        assert!(value_not_equals(&ExpressionValue::Int(1), &ExpressionValue::Int(2), &tformats, &dformats));
    }

    #[test]
    fn ordering_helpers_cover_all_types_and_branches() {
        let one = ExpressionValue::Int(1);
        let two = ExpressionValue::Int(2);
        assert_eq!(less_or_equals_decimal(&one, &two, true), (true, Some(true)));
        assert_eq!(less_or_equals_decimal(&one, &two, false), (true, Some(true)));
        assert_eq!(less_or_equals_decimal(&two, &one, true), (true, Some(false)));
        assert_eq!(less_or_equals_decimal(&one, &ExpressionValue::String("2".into()), true), (true, Some(true)));
        assert_eq!(less_or_equals_decimal(&one, &ExpressionValue::String("bad".into()), true), (false, None));
        assert_eq!(less_or_equals_decimal(&one, &ExpressionValue::Null, true), (false, None));
        assert_eq!(less_or_equals_decimal(&ExpressionValue::Null, &one, true), (false, None));
        assert_eq!(greater_or_equals_decimal(&two, &one, true), (true, Some(true)));
        assert_eq!(greater_or_equals_decimal(&one, &two, false), (true, Some(false)));
        assert_eq!(greater_or_equals_decimal(&one, &ExpressionValue::String("1".into()), true), (true, Some(true)));
        assert_eq!(greater_or_equals_decimal(&one, &ExpressionValue::String("bad".into()), true), (false, None));
        assert_eq!(greater_or_equals_decimal(&one, &ExpressionValue::Null, true), (false, None));
        assert_eq!(greater_or_equals_decimal(&ExpressionValue::Null, &one, true), (false, None));
        assert_eq!(less_or_equals_decimal(&one, &ExpressionValue::Bool(true), true), (true, Some(true)));

        let tformats = tf();
        assert_eq!(less_or_equals_time(t(1, 0, 0), &ExpressionValue::Time(t(2, 0, 0)), &tformats, true), (true, Some(true)));
        assert_eq!(less_or_equals_time(t(1, 0, 0), &ExpressionValue::Time(t(1, 0, 0)), &tformats, false), (true, Some(false)));
        assert_eq!(less_or_equals_time(t(1, 0, 0), &ExpressionValue::String("020000".into()), &tformats, true), (true, Some(true)));
        assert_eq!(less_or_equals_time(t(1, 0, 0), &ExpressionValue::String("bad".into()), &tformats, true), (false, None));
        assert_eq!(less_or_equals_time(t(1, 0, 0), &ExpressionValue::Int(1), &tformats, true), (false, None));
        assert_eq!(greater_or_equals_time(t(2, 0, 0), &ExpressionValue::Time(t(1, 0, 0)), &tformats, true), (true, Some(true)));
        assert_eq!(greater_or_equals_time(t(1, 0, 0), &ExpressionValue::Time(t(1, 0, 0)), &tformats, false), (true, Some(false)));
        assert_eq!(greater_or_equals_time(t(1, 0, 0), &ExpressionValue::String("010000".into()), &tformats, true), (true, Some(true)));
        assert_eq!(greater_or_equals_time(t(1, 0, 0), &ExpressionValue::String("bad".into()), &tformats, true), (false, None));
        assert_eq!(greater_or_equals_time(t(1, 0, 0), &ExpressionValue::Int(1), &tformats, true), (false, None));

        let dformats = df();
        let date = ExpressionValue::Date(d(2026, 1, 2));
        let later = ExpressionValue::Date(d(2026, 1, 3));
        assert_eq!(less_or_equals_date(d(2026, 1, 2), &later, &dformats, true), (true, Some(true)));
        assert_eq!(less_or_equals_date(d(2026, 1, 2), &date, &dformats, false), (true, Some(false)));
        assert_eq!(less_or_equals_date(d(2026, 1, 2), &ExpressionValue::DateTime(dt(2026, 1, 3, 1, 1, 1)), &dformats, true), (true, Some(true)));
        assert_eq!(less_or_equals_date(d(2026, 1, 2), &ExpressionValue::String("20260103".into()), &dformats, true), (true, Some(true)));
        assert_eq!(less_or_equals_date(d(2026, 1, 2), &ExpressionValue::String("bad".into()), &dformats, true), (false, None));
        assert_eq!(less_or_equals_date(d(2026, 1, 2), &ExpressionValue::Int(1), &dformats, true), (false, None));
        assert_eq!(greater_or_equals_date(d(2026, 1, 3), &date, &dformats, true), (true, Some(true)));
        assert_eq!(greater_or_equals_date(d(2026, 1, 2), &date, &dformats, false), (true, Some(false)));
        assert_eq!(greater_or_equals_date(d(2026, 1, 3), &ExpressionValue::DateTime(dt(2026, 1, 2, 1, 1, 1)), &dformats, true), (true, Some(true)));
        assert_eq!(greater_or_equals_date(d(2026, 1, 3), &ExpressionValue::String("20260102".into()), &dformats, true), (true, Some(true)));
        assert_eq!(greater_or_equals_date(d(2026, 1, 2), &ExpressionValue::String("bad".into()), &dformats, true), (false, None));
        assert_eq!(greater_or_equals_date(d(2026, 1, 2), &ExpressionValue::Int(1), &dformats, true), (false, None));
    }

    #[test]
    fn date_extractors_cover_date_datetime_and_other() {
        let value = ExpressionValue::DateTime(dt(2026, 2, 15, 1, 2, 3));
        let date = ExpressionValue::Date(d(2026, 2, 15));
        assert_eq!(extract_year(&date), Some(2026));
        assert_eq!(extract_year(&value), Some(2026));
        assert_eq!(extract_year(&ExpressionValue::Null), None);
        assert_eq!(extract_month(&date), Some(2));
        assert_eq!(extract_month(&value), Some(2));
        assert_eq!(extract_month(&ExpressionValue::Null), None);
        assert_eq!(extract_quarter(&date), Some(1));
        assert_eq!(extract_quarter(&value), Some(1));
        assert_eq!(extract_quarter(&ExpressionValue::Null), None);
        assert_eq!(extract_half_year(&date), Some(1));
        assert_eq!(extract_half_year(&value), Some(1));
        assert_eq!(extract_half_year(&ExpressionValue::Null), None);
        assert_eq!(extract_week_of_year(&date), Some(7));
        assert_eq!(extract_week_of_year(&value), Some(7));
        assert_eq!(extract_week_of_year(&ExpressionValue::Null), None);
        assert_eq!(extract_week_of_month(&date), Some(3));
        assert_eq!(extract_week_of_month(&value), Some(3));
        assert_eq!(extract_week_of_month(&ExpressionValue::Null), None);
        assert_eq!(extract_day_of_month(&date), Some(15));
        assert_eq!(extract_day_of_month(&value), Some(15));
        assert_eq!(extract_day_of_month(&ExpressionValue::Null), None);
        assert_eq!(extract_day_of_week(&date), Some(1));
        assert_eq!(extract_day_of_week(&value), Some(1));
        assert_eq!(extract_day_of_week(&ExpressionValue::Null), None);
    }
}
