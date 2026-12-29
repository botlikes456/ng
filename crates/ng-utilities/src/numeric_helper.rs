use std::str::FromStr;

use bigdecimal::BigDecimal;

use crate::value_expression::ExpressionValue;

/// Parses decimal text, returning `None` for empty or non-finite/non-numeric text.
pub fn parse_decimal(text: &str) -> Option<BigDecimal> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    BigDecimal::from_str(trimmed).ok()
}

/// Converts a dynamic value to `BigDecimal` when it is numeric, boolean, or numeric text.
///
/// Float conversion intentionally goes through decimal text rather than the exact binary
/// expansion used by Python's `Decimal(float)`.
pub fn to_decimal(value: &ExpressionValue) -> Option<BigDecimal> {
    match value {
        ExpressionValue::Bool(value) => Some(BigDecimal::from(i64::from(*value))),
        ExpressionValue::Int(value) => Some(BigDecimal::from(*value)),
        ExpressionValue::Float(value) => parse_decimal(&value.to_string()),
        ExpressionValue::Decimal(value) => Some(value.clone()),
        ExpressionValue::String(text) => parse_decimal(text),
        _ => None,
    }
}

pub fn is_numeric_instance(value: &ExpressionValue) -> bool {
    matches!(
        value,
        ExpressionValue::Bool(_)
            | ExpressionValue::Int(_)
            | ExpressionValue::Float(_)
            | ExpressionValue::Decimal(_)
    )
}

/// Mirrors upstream `is_decimal`: None and unparsable values are not numeric.
pub fn is_decimal(value: &ExpressionValue) -> (bool, Option<BigDecimal>) {
    match value {
        ExpressionValue::Null => (false, None),
        _ => match to_decimal(value) {
            Some(decimal) => (true, Some(decimal)),
            None => (false, None),
        },
    }
}

/// Mirrors upstream `try_to_decimal`: parses numeric values and numeric text.
pub fn try_to_decimal(value: &ExpressionValue) -> Option<BigDecimal> {
    to_decimal(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(text: &str) -> BigDecimal {
        parse_decimal(text).unwrap()
    }

    #[test]
    fn parse_decimal_handles_text_and_rejects_invalid_values() {
        assert_eq!(parse_decimal(" 1.25 "), Some(dec("1.25")));
        assert_eq!(parse_decimal("1e3"), Some(dec("1000")));
        assert_eq!(parse_decimal(""), None);
        assert_eq!(parse_decimal("   "), None);
        assert_eq!(parse_decimal("abc"), None);
        assert_eq!(parse_decimal("NaN"), None);
        assert_eq!(parse_decimal("Infinity"), None);
    }

    #[test]
    fn numeric_instance_and_decimal_conversions_match_upstream_cases() {
        assert!(!is_numeric_instance(&ExpressionValue::Null));
        assert!(is_numeric_instance(&ExpressionValue::Bool(true)));
        assert!(is_numeric_instance(&ExpressionValue::Int(1)));
        assert!(is_numeric_instance(&ExpressionValue::Float(1.2)));
        assert!(is_numeric_instance(&ExpressionValue::Decimal(dec("1.2"))));
        assert!(!is_numeric_instance(&ExpressionValue::String("1.2".into())));
        assert!(!is_numeric_instance(&ExpressionValue::Array(vec![])));

        assert_eq!(is_decimal(&ExpressionValue::Null), (false, None));
        assert_eq!(
            is_decimal(&ExpressionValue::Bool(true)),
            (true, Some(BigDecimal::from(1)))
        );
        assert_eq!(
            is_decimal(&ExpressionValue::Int(7)),
            (true, Some(BigDecimal::from(7)))
        );
        assert_eq!(
            is_decimal(&ExpressionValue::Float(1.2)),
            (true, Some(dec("1.2")))
        );
        assert_eq!(
            is_decimal(&ExpressionValue::Float(f64::NAN)),
            (false, None)
        );
        assert_eq!(
            is_decimal(&ExpressionValue::Decimal(dec("1.2"))),
            (true, Some(dec("1.2")))
        );
        assert_eq!(
            is_decimal(&ExpressionValue::String(" 1.2 ".into())),
            (true, Some(dec("1.2")))
        );
        assert_eq!(
            is_decimal(&ExpressionValue::String("abc".into())),
            (false, None)
        );
        assert_eq!(is_decimal(&ExpressionValue::Time(chrono::NaiveTime::MIN)), (false, None));

        assert_eq!(try_to_decimal(&ExpressionValue::Null), None);
        assert_eq!(
            try_to_decimal(&ExpressionValue::Bool(false)),
            Some(BigDecimal::from(0))
        );
        assert_eq!(
            try_to_decimal(&ExpressionValue::Int(1)),
            Some(BigDecimal::from(1))
        );
        assert_eq!(
            try_to_decimal(&ExpressionValue::Float(1.2)),
            Some(dec("1.2"))
        );
        assert_eq!(try_to_decimal(&ExpressionValue::Float(f64::INFINITY)), None);
        assert_eq!(
            try_to_decimal(&ExpressionValue::Decimal(dec("2.5"))),
            Some(dec("2.5"))
        );
        assert_eq!(
            try_to_decimal(&ExpressionValue::String("3".into())),
            Some(dec("3"))
        );
        assert_eq!(try_to_decimal(&ExpressionValue::String("x".into())), None);
        assert_eq!(try_to_decimal(&ExpressionValue::Bool(true)), Some(BigDecimal::from(1)));
        assert_eq!(to_decimal(&ExpressionValue::Array(vec![])), None);
    }
}
