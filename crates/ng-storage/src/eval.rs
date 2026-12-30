use std::cmp::Ordering;
use std::str::FromStr;

use bigdecimal::BigDecimal;
use bigdecimal::num_traits::Zero;
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime};

use super::criteria::{
    ColumnRef, ComputedLiteral, ComputedOp, Condition, Criteria, CriteriaOp, Expr, Joint, JointOp,
    Literal,
};
use super::error::StorageError;
use ng_model::Value;

pub fn evaluate_criteria(
    criteria: &Criteria,
    row: &ng_model::Row,
) -> Result<bool, StorageError> {
    for condition in &criteria.0 {
        if !evaluate_condition(condition, row)? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub fn evaluate_condition(
    condition: &Condition,
    row: &ng_model::Row,
) -> Result<bool, StorageError> {
    match condition {
        Condition::Expr(expression) => evaluate_expr(expression, row),
        Condition::Joint(joint) => evaluate_joint(joint, row),
    }
}

fn evaluate_joint(joint: &Joint, row: &ng_model::Row) -> Result<bool, StorageError> {
    match joint.op {
        JointOp::And => {
            for child in &joint.children {
                if !evaluate_condition(child, row)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        JointOp::Or => {
            for child in &joint.children {
                if evaluate_condition(child, row)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
    }
}

fn evaluate_expr(expression: &Expr, row: &ng_model::Row) -> Result<bool, StorageError> {
    let left = evaluate_literal(&expression.left, row)?;
    match expression.op {
        CriteriaOp::IsEmpty => Ok(is_empty(&left)),
        CriteriaOp::IsNotEmpty => Ok(!is_empty(&left)),
        CriteriaOp::IsBlank => Ok(is_blank(&left)),
        CriteriaOp::IsNotBlank => Ok(!is_blank(&left)),
        CriteriaOp::In => evaluate_membership(expression, row, &left, false),
        CriteriaOp::NotIn => evaluate_membership(expression, row, &left, true),
        CriteriaOp::Eq => evaluate_comparison(expression, row, &left, |left, right| {
            compare_order(left, right) == Ordering::Equal
        }),
        CriteriaOp::Ne => evaluate_comparison(expression, row, &left, |left, right| {
            compare_order(left, right) != Ordering::Equal
        }),
        CriteriaOp::Lt => evaluate_comparison(expression, row, &left, |left, right| {
            compare_order(left, right) == Ordering::Less
        }),
        CriteriaOp::Le => evaluate_comparison(expression, row, &left, |left, right| {
            compare_order(left, right) != Ordering::Greater
        }),
        CriteriaOp::Gt => evaluate_comparison(expression, row, &left, |left, right| {
            compare_order(left, right) == Ordering::Greater
        }),
        CriteriaOp::Ge => evaluate_comparison(expression, row, &left, |left, right| {
            compare_order(left, right) != Ordering::Less
        }),
        CriteriaOp::Like => evaluate_comparison(expression, row, &left, |left, right| {
            like_contains(left, right)
        }),
        CriteriaOp::NotLike => evaluate_comparison(expression, row, &left, |left, right| {
            !like_contains(left, right)
        }),
    }
}

fn evaluate_membership(
    expression: &Expr,
    row: &ng_model::Row,
    left: &Value,
    inverted: bool,
) -> Result<bool, StorageError> {
    let right = expression.right.as_ref().ok_or_else(|| {
        StorageError::invalid_criteria("in operator requires right operand")
    })?;
    let candidates = evaluate_list(right, row)?;
    let contains = candidates
        .iter()
        .any(|candidate| compare_order(left, candidate) == Ordering::Equal);
    Ok(if inverted { !contains } else { contains })
}

fn evaluate_comparison<F>(
    expression: &Expr,
    row: &ng_model::Row,
    left: &Value,
    compare: F,
) -> Result<bool, StorageError>
where
    F: FnOnce(&Value, &Value) -> bool,
{
    let right = expression
        .right
        .as_ref()
        .ok_or_else(|| StorageError::invalid_criteria("operator requires right operand"))?;
    let right = evaluate_literal(right, row)?;
    Ok(compare(left, &right))
}

fn is_empty(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(text) => text.is_empty(),
        _ => false,
    }
}

fn is_blank(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(text) => text.trim().is_empty(),
        _ => false,
    }
}

fn like_contains(left: &Value, right: &Value) -> bool {
    let left = value_as_string(left);
    let right = value_as_string(right);
    left.to_lowercase().contains(&right.to_lowercase())
}

fn value_as_string(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn evaluate_list(literal: &Literal, row: &ng_model::Row) -> Result<Vec<Value>, StorageError> {
    match literal {
        Literal::List(items) => items
            .iter()
            .map(|item| evaluate_literal(item, row))
            .collect(),
        Literal::Value(Value::Array(items)) => Ok(items.clone()),
        Literal::Value(Value::String(text)) => Ok(text
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .map(|part| Value::String(part.to_string()))
            .collect()),
        other => Ok(vec![evaluate_literal(other, row)?]),
    }
}

pub fn evaluate_literal(literal: &Literal, row: &ng_model::Row) -> Result<Value, StorageError> {
    match literal {
        Literal::Value(value) => Ok(value.clone()),
        Literal::List(items) => Ok(Value::Array(
            items
                .iter()
                .map(|item| evaluate_literal(item, row))
                .collect::<Result<Vec<_>, StorageError>>()?,
        )),
        Literal::Column(column) => Ok(resolve_column(column, row)),
        Literal::Computed(computed) => evaluate_computed(computed, row),
    }
}

fn resolve_column(column: &ColumnRef, row: &ng_model::Row) -> Value {
    row.get(&column.name).cloned().unwrap_or(Value::Null)
}

fn evaluate_computed(
    computed: &ComputedLiteral,
    row: &ng_model::Row,
) -> Result<Value, StorageError> {
    match computed {
        ComputedLiteral::Function { op, args } => {
            let values = args
                .iter()
                .map(|arg| evaluate_literal(arg, row))
                .collect::<Result<Vec<_>, _>>()?;
            evaluate_function(*op, &values)
        }
        ComputedLiteral::CaseThen {
            branches,
            otherwise,
        } => {
            for (condition, literal) in branches {
                if evaluate_condition(condition, row)? {
                    return evaluate_literal(literal, row);
                }
            }
            match otherwise {
                Some(literal) => evaluate_literal(literal, row),
                None => Ok(Value::Null),
            }
        }
    }
}

fn evaluate_function(op: ComputedOp, values: &[Value]) -> Result<Value, StorageError> {
    match op {
        ComputedOp::Add => evaluate_binary(values, |left, right| left + right),
        ComputedOp::Subtract => evaluate_binary(values, |left, right| left - right),
        ComputedOp::Multiply => evaluate_binary(values, |left, right| left * right),
        ComputedOp::Divide => {
            evaluate_checked_binary(values, |left, right| {
                if right.is_zero() {
                    None
                } else {
                    Some(left / right)
                }
            })
        }
        ComputedOp::Modulus => {
            evaluate_checked_binary(values, |left, right| {
                if right.is_zero() {
                    None
                } else {
                    Some(left % right)
                }
            })
        }
        ComputedOp::YearOf => evaluate_date_extract(values, |value| value.year() as i64),
        ComputedOp::HalfYearOf => evaluate_date_extract(values, |value| {
            if value.month() <= 6 { 1 } else { 2 }
        }),
        ComputedOp::QuarterOf => evaluate_date_extract(values, |value| {
            ((value.month() - 1) / 3 + 1) as i64
        }),
        ComputedOp::MonthOf => evaluate_date_extract(values, |value| value.month() as i64),
        ComputedOp::WeekOfYear => evaluate_date_extract(values, |value| {
            let date = value.date();
            let jan_first = NaiveDate::from_ymd_opt(date.year(), 1, 1).unwrap_or(date);
            let jan_offset = jan_first.weekday().num_days_from_sunday() as i64;
            (date.ordinal0() as i64 + jan_offset) / 7
        }),
        ComputedOp::WeekOfMonth => evaluate_date_extract(values, |value| {
            let date = value.date();
            let first = NaiveDate::from_ymd_opt(date.year(), date.month(), 1).unwrap_or(date);
            let offset = first.weekday().num_days_from_sunday() as i64;
            (date.day0() as i64 + offset) / 7
        }),
        ComputedOp::DayOfMonth => evaluate_date_extract(values, |value| value.day() as i64),
        ComputedOp::DayOfWeek => evaluate_date_extract(values, |value| {
            value.weekday().num_days_from_sunday() as i64 + 1
        }),
        ComputedOp::Concat => Ok(Value::String(
            values
                .iter()
                .map(value_as_string)
                .collect::<Vec<_>>()
                .join(""),
        )),
        ComputedOp::YearDiff => evaluate_date_diff(values, |left, right| {
            (left.year() - right.year()) as i64
        }),
        ComputedOp::MonthDiff => evaluate_date_diff(values, |left, right| {
            let months =
                (left.year() - right.year()) * 12 + left.month() as i32 - right.month() as i32;
            months as i64
        }),
        ComputedOp::DayDiff => evaluate_date_diff(values, |left, right| {
            (left.date() - right.date()).num_days()
        }),
        ComputedOp::MoveDate => evaluate_move_date(values),
        ComputedOp::FormatDate => evaluate_format_date(values),
        ComputedOp::CharLength => {
            let value = values.first().cloned().unwrap_or(Value::Null);
            if value.is_null() {
                return Ok(Value::Int(0));
            }
            Ok(Value::Int(value_as_string(&value).chars().count() as i64))
        }
    }
}

fn evaluate_binary<F>(values: &[Value], op: F) -> Result<Value, StorageError>
where
    F: Fn(BigDecimal, BigDecimal) -> BigDecimal,
{
    let (first, operands) = parse_arithmetic_operands(values)?;
    let mut result = first;
    for operand in operands {
        result = op(result, operand);
    }
    Ok(Value::Decimal(result))
}

fn evaluate_checked_binary<F>(values: &[Value], op: F) -> Result<Value, StorageError>
where
    F: Fn(BigDecimal, BigDecimal) -> Option<BigDecimal>,
{
    let (first, operands) = parse_arithmetic_operands(values)?;
    let mut result = first;
    for operand in operands {
        result = op(result, operand)
            .ok_or_else(|| StorageError::invalid_criteria("division by zero"))?;
    }
    Ok(Value::Decimal(result))
}

fn parse_arithmetic_operands(values: &[Value]) -> Result<(BigDecimal, Vec<BigDecimal>), StorageError> {
    if values.len() < 2 {
        return Err(StorageError::invalid_criteria(
            "arithmetic computation requires at least two operands",
        ));
    }
    let first = values[0]
        .as_decimal()
        .ok_or_else(|| StorageError::invalid_criteria("operand is not numeric"))?;
    let mut operands = Vec::with_capacity(values.len() - 1);
    for value in &values[1..] {
        let operand = value
            .as_decimal()
            .ok_or_else(|| StorageError::invalid_criteria("operand is not numeric"))?;
        operands.push(operand);
    }
    Ok((first, operands))
}

fn to_naive_datetime(value: &Value) -> Option<NaiveDateTime> {
    match value {
        Value::DateTime(value) => Some(*value),
        Value::Date(value) => value.and_hms_opt(0, 0, 0),
        Value::String(text) => parse_datetime_string(text),
        _ => None,
    }
}

fn parse_datetime_string(text: &str) -> Option<NaiveDateTime> {
    let trimmed = text.trim();
    for format in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
    ] {
        if let Ok(value) = NaiveDateTime::parse_from_str(trimmed, format) {
            return Some(value);
        }
    }
    NaiveDate::parse_from_str(trimmed, "%Y-%m-%d")
        .ok()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
}

fn to_naive_date(value: &Value) -> Option<NaiveDate> {
    match value {
        Value::Date(value) => Some(*value),
        Value::DateTime(value) => Some(value.date()),
        Value::String(text) => parse_datetime_string(text).map(|value| value.date()),
        _ => None,
    }
}

fn evaluate_date_extract<F>(values: &[Value], extract: F) -> Result<Value, StorageError>
where
    F: FnOnce(NaiveDateTime) -> i64,
{
    let value = values.first().and_then(to_naive_datetime).ok_or_else(|| {
        StorageError::invalid_criteria("date/time computation requires a date value")
    })?;
    Ok(Value::Int(extract(value)))
}

fn evaluate_date_diff<F>(values: &[Value], diff: F) -> Result<Value, StorageError>
where
    F: FnOnce(NaiveDateTime, NaiveDateTime) -> i64,
{
    if values.len() < 2 {
        return Err(StorageError::invalid_criteria(
            "date diff requires two operands",
        ));
    }
    let left = to_naive_datetime(&values[0])
        .ok_or_else(|| StorageError::invalid_criteria("left operand is not a date"))?;
    let right = to_naive_datetime(&values[1])
        .ok_or_else(|| StorageError::invalid_criteria("right operand is not a date"))?;
    Ok(Value::Int(diff(left, right)))
}

fn evaluate_move_date(values: &[Value]) -> Result<Value, StorageError> {
    let original = values
        .first()
        .and_then(to_naive_date)
        .ok_or_else(|| StorageError::invalid_criteria("move-date requires a date"))?;
    let pattern = values.get(1).map(value_as_string).unwrap_or_default();
    let mut date = original;
    let mut number = String::new();
    let chars = pattern.chars().peekable();
    for ch in chars {
        if ch.is_ascii_digit() {
            number.push(ch);
            continue;
        }
        let amount = if number.is_empty() {
            1
        } else {
            number.parse::<i64>().unwrap_or(0)
        };
        number.clear();
        match ch {
            'y' | 'Y' => {
                date = add_months(date, amount * 12);
            }
            'm' | 'M' => {
                date = add_months(date, amount);
            }
            'd' | 'D' => {
                date += chrono::Duration::days(amount);
            }
            _ => {}
        }
    }
    if !number.is_empty() {
        let amount = number.parse::<i64>().unwrap_or(0);
        date += chrono::Duration::days(amount);
    }
    Ok(Value::Date(date))
}

fn add_months(date: NaiveDate, months: i64) -> NaiveDate {
    let total = date.year() as i64 * 12 + (date.month() as i64 - 1) + months;
    let year = total.div_euclid(12) as i32;
    let month = (total.rem_euclid(12) + 1) as u32;
    let day = date.day().min(days_in_month(year, month));
    NaiveDate::from_ymd_opt(year, month, day).unwrap_or(date)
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

fn evaluate_format_date(values: &[Value]) -> Result<Value, StorageError> {
    let value = values
        .first()
        .and_then(to_naive_datetime)
        .ok_or_else(|| StorageError::invalid_criteria("format-date requires a date"))?;
    let pattern = values.get(1).map(value_as_string).unwrap_or_default();
    let pattern = pattern
        .replace('Y', "%Y")
        .replace('M', "%m")
        .replace('D', "%d")
        .replace('h', "%H")
        .replace('H', "%I")
        .replace('m', "%M")
        .replace('s', "%S");
    Ok(Value::String(value.format(&pattern).to_string()))
}

pub fn compare_values(left: &Value, right: &Value) -> Result<Ordering, StorageError> {
    Ok(compare_ordering(left, right))
}

/// Compares two values without a fallible wrapper. Ordering is always total.
pub fn compare_ordering(left: &Value, right: &Value) -> Ordering {
    compare_order(left, right)
}

fn compare_order(left: &Value, right: &Value) -> Ordering {
    let left_decimal = match left {
        Value::Int(value) => Some(BigDecimal::from(*value)),
        Value::Decimal(value) => Some(value.clone()),
        _ => None,
    };
    let right_decimal = match right {
        Value::Int(value) => Some(BigDecimal::from(*value)),
        Value::Decimal(value) => Some(value.clone()),
        _ => None,
    };
    if let (Some(left_decimal), Some(right_decimal)) = (&left_decimal, &right_decimal) {
        return left_decimal.cmp(right_decimal);
    }
    // Mirror database implicit coercion when one side is a numeric column and the
    // other side is a constant parameter evaluated as a string.
    if let Some(left_decimal) = &left_decimal
        && let Value::String(text) = right
        && let Ok(right_decimal) = BigDecimal::from_str(text.trim())
    {
        return left_decimal.cmp(&right_decimal);
    }
    if let Some(right_decimal) = &right_decimal
        && let Value::String(text) = left
        && let Ok(left_decimal) = BigDecimal::from_str(text.trim())
    {
        return left_decimal.cmp(right_decimal);
    }
    match (left, right) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        (Value::Bool(left), Value::Bool(right)) => left.cmp(right),
        (Value::String(left), Value::String(right)) => left.cmp(right),
        (Value::Date(left), Value::Date(right)) => left.cmp(right),
        (Value::Time(left), Value::Time(right)) => left.cmp(right),
        (Value::DateTime(left), Value::DateTime(right)) => left.cmp(right),
        (Value::Date(left), Value::DateTime(right)) => {
            (*left).and_time(NaiveTime::MIN).cmp(right)
        }
        (Value::DateTime(left), Value::Date(right)) => {
            left.cmp(&(*right).and_time(NaiveTime::MIN))
        }
        (Value::Object(left), Value::Object(right)) => left
            .len()
            .cmp(&right.len())
            .then_with(|| left.keys().cmp(right.keys())),
        (Value::Array(left), Value::Array(right)) => left.len().cmp(&right.len()),
        _ => {
            // fall back to string comparison for loosely typed values
            let left_text = value_as_string(left);
            let right_text = value_as_string(right);
            left_text.cmp(&right_text)
        }
    }
}

pub fn parse_decimal_string(value: &str) -> Result<BigDecimal, StorageError> {
    BigDecimal::from_str(value.trim()).map_err(|error| StorageError::TypeConversion {
        column: None,
        message: error.to_string(),
    })
}

pub fn value_matches_like(value: &Value, pattern: &str) -> bool {
    let text = value_as_string(value).to_lowercase();
    text.contains(&pattern.to_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bigdecimal::BigDecimal;
    use chrono::{NaiveDate, NaiveTime, Timelike};
    use ng_model::Row;
    use std::cmp::Ordering;
    use std::str::FromStr;

    use crate::criteria::{
        ColumnRef, ComputedLiteral, ComputedOp, Condition, Criteria, CriteriaOp, Expr, Joint,
        Literal,
    };

    fn decimal(text: &str) -> BigDecimal {
        BigDecimal::from_str(text).unwrap()
    }

    fn date(year: i32, month: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(year, month, day).unwrap()
    }

    fn date_time(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> NaiveDateTime {
        date(year, month, day)
            .and_hms_opt(hour, minute, second)
            .unwrap()
    }

    fn sample_row() -> Row {
        let mut row = Row::new();
        row.insert("a".to_string(), Value::Int(2));
        row.insert("name".to_string(), Value::String(" abc ".to_string()));
        row.insert("trimmed".to_string(), Value::String("abc".to_string()));
        row.insert("empty".to_string(), Value::String(String::new()));
        row.insert("blank".to_string(), Value::String("   ".to_string()));
        row.insert("text".to_string(), Value::String("Hello World".to_string()));
        row.insert("int_text".to_string(), Value::Int(123));
        row
    }

    fn eval_expr(expression: Expr, row: &Row) -> Result<bool, StorageError> {
        evaluate_condition(&Condition::Expr(expression), row)
    }

    fn eval_function(op: ComputedOp, args: Vec<Literal>) -> Result<Value, StorageError> {
        evaluate_literal(&Literal::function(op, args), &Row::new())
    }

    fn assert_decimal(value: Value, expected: &str) {
        assert_eq!(value, Value::Decimal(decimal(expected)));
    }

    fn assert_invalid_criteria(error: StorageError, expected: &str) {
        assert_eq!(
            error,
            StorageError::InvalidCriteria {
                message: expected.to_string()
            }
        );
    }

    #[test]
    fn criteria_joints_short_circuit_and_propagate_errors() {
        let row = sample_row();
        assert!(evaluate_criteria(&Criteria::empty(), &row).unwrap());
        let true_condition = Condition::Expr(Expr::column_equals("a", 2i64));
        let false_condition = Condition::Expr(Expr::column_equals("a", 3i64));
        let error_condition = Condition::Expr(Expr {
            left: Literal::column("a"),
            op: CriteriaOp::Eq,
            right: None,
        });

        assert!(
            evaluate_criteria(
                &Criteria::new(vec![true_condition.clone(), true_condition.clone()]),
                &row
            )
            .unwrap()
        );
        assert!(
            !evaluate_criteria(
                &Criteria::new(vec![false_condition.clone(), error_condition.clone()]),
                &row
            )
            .unwrap()
        );
        let error = evaluate_criteria(
            &Criteria::new(vec![true_condition.clone(), error_condition.clone()]),
            &row,
        )
        .unwrap_err();
        assert_invalid_criteria(error, "operator requires right operand");

        assert!(evaluate_condition(&true_condition, &row).unwrap());
        assert!(!evaluate_condition(&false_condition, &row).unwrap());
        assert!(
            evaluate_condition(&Condition::Joint(Joint::and(Vec::new())), &row).unwrap()
        );
        assert!(
            !evaluate_condition(
                &Condition::Joint(Joint::and(vec![
                    true_condition.clone(),
                    false_condition.clone()
                ])),
                &row
            )
            .unwrap()
        );
        assert!(
            !evaluate_condition(
                &Condition::Joint(Joint::and(vec![
                    false_condition.clone(),
                    error_condition.clone()
                ])),
                &row
            )
            .unwrap()
        );
        assert!(
            evaluate_condition(
                &Condition::Joint(Joint::and(vec![
                    true_condition.clone(),
                    error_condition.clone()
                ])),
                &row
            )
            .is_err()
        );
        assert!(
            !evaluate_condition(&Condition::Joint(Joint::or(Vec::new())), &row).unwrap()
        );
        assert!(
            evaluate_condition(
                &Condition::Joint(Joint::or(vec![
                    false_condition.clone(),
                    true_condition.clone()
                ])),
                &row
            )
            .unwrap()
        );
        assert!(
            evaluate_condition(
                &Condition::Joint(Joint::or(vec![
                    true_condition.clone(),
                    error_condition.clone()
                ])),
                &row
            )
            .unwrap()
        );
        assert!(
            evaluate_condition(
                &Condition::Joint(Joint::or(vec![
                    false_condition.clone(),
                    error_condition.clone()
                ])),
                &row
            )
            .is_err()
        );
        assert_eq!(
            evaluate_condition(&Condition::Joint(Joint::and(Vec::new())), &row),
            Ok(true)
        );
    }

    #[test]
    fn unary_operators_handle_empty_and_blank_values() {
        let row = sample_row();
        for (column, expected_empty, expected_blank) in [
            ("empty", true, true),
            ("blank", false, true),
            ("name", false, false),
            ("missing", true, true),
            ("a", false, false),
        ] {
            let value = evaluate_literal(&Literal::column(column), &row).unwrap();
            assert_eq!(
                eval_expr(
                    Expr {
                        left: Literal::Value(value.clone()),
                        op: CriteriaOp::IsEmpty,
                        right: None
                    },
                    &row
                )
                .unwrap(),
                expected_empty
            );
            assert_eq!(
                eval_expr(
                    Expr {
                        left: Literal::Value(value.clone()),
                        op: CriteriaOp::IsNotEmpty,
                        right: None
                    },
                    &row
                )
                .unwrap(),
                !expected_empty
            );
            assert_eq!(
                eval_expr(
                    Expr {
                        left: Literal::Value(value.clone()),
                        op: CriteriaOp::IsBlank,
                        right: None
                    },
                    &row
                )
                .unwrap(),
                expected_blank
            );
            assert_eq!(
                eval_expr(
                    Expr {
                        left: Literal::Value(value),
                        op: CriteriaOp::IsNotBlank,
                        right: None
                    },
                    &row
                )
                .unwrap(),
                !expected_blank
            );
        }
    }

    #[test]
    fn membership_and_comparison_operators_cover_values_and_errors() {
        let row = sample_row();
        for op in [CriteriaOp::In, CriteriaOp::NotIn] {
            let error = eval_expr(
                Expr {
                    left: Literal::column("a"),
                    op,
                    right: None,
                },
                &row,
            )
            .unwrap_err();
            assert_invalid_criteria(error, "in operator requires right operand");
        }

        let in_list = Literal::List(vec![Literal::Value(Value::Int(2)), Literal::Value(Value::Int(3))]);
        assert!(
            eval_expr(
                Expr {
                    left: Literal::column("a"),
                    op: CriteriaOp::In,
                    right: Some(in_list.clone())
                },
                &row
            )
            .unwrap()
        );
        assert!(
            !eval_expr(
                Expr {
                    left: Literal::column("a"),
                    op: CriteriaOp::In,
                    right: Some(Literal::List(vec![Literal::Value(Value::Int(4))]))
                },
                &row
            )
            .unwrap()
        );
        assert!(
            !eval_expr(
                Expr {
                    left: Literal::column("a"),
                    op: CriteriaOp::NotIn,
                    right: Some(in_list.clone())
                },
                &row
            )
            .unwrap()
        );
        assert!(
            eval_expr(
                Expr {
                    left: Literal::column("a"),
                    op: CriteriaOp::NotIn,
                    right: Some(Literal::List(vec![Literal::Value(Value::Int(4))]))
                },
                &row
            )
            .unwrap()
        );

        assert!(
            eval_expr(
                Expr {
                    left: Literal::column("a"),
                    op: CriteriaOp::In,
                    right: Some(Literal::Value(Value::Array(vec![Value::Int(2)])))
                },
                &row
            )
            .unwrap()
        );
        assert!(
            eval_expr(
                Expr {
                    left: Literal::column("a"),
                    op: CriteriaOp::In,
                    right: Some(Literal::Value(Value::String("1, 2,, ".to_string())))
                },
                &row
            )
            .unwrap()
        );
        assert!(
            eval_expr(
                Expr {
                    left: Literal::column("trimmed"),
                    op: CriteriaOp::In,
                    right: Some(Literal::Value(Value::String("x, abc,,".to_string())))
                },
                &row
            )
            .unwrap()
        );
        assert!(
            eval_expr(
                Expr {
                    left: Literal::column("a"),
                    op: CriteriaOp::In,
                    right: Some(Literal::Value(Value::Int(2)))
                },
                &row
            )
            .unwrap()
        );
        let bad_computed = || Literal::function(ComputedOp::Add, vec![Literal::from(1i64)]);
        let error = eval_expr(
            Expr {
                left: Literal::column("a"),
                op: CriteriaOp::In,
                right: Some(Literal::List(vec![bad_computed()])),
            },
            &row,
        )
        .unwrap_err();
        assert_invalid_criteria(error, "arithmetic computation requires at least two operands");
        let error = eval_expr(
            Expr {
                left: Literal::column("a"),
                op: CriteriaOp::In,
                right: Some(bad_computed()),
            },
            &row,
        )
        .unwrap_err();
        assert_invalid_criteria(error, "arithmetic computation requires at least two operands");
        let error = eval_expr(
            Expr {
                left: Literal::column("a"),
                op: CriteriaOp::Eq,
                right: Some(bad_computed()),
            },
            &row,
        )
        .unwrap_err();
        assert_invalid_criteria(error, "arithmetic computation requires at least two operands");
        let error = eval_expr(
            Expr {
                left: bad_computed(),
                op: CriteriaOp::IsEmpty,
                right: None,
            },
            &row,
        )
        .unwrap_err();
        assert_invalid_criteria(error, "arithmetic computation requires at least two operands");

        let comparisons = [
            (2, CriteriaOp::Eq, true),
            (3, CriteriaOp::Eq, false),
            (3, CriteriaOp::Ne, true),
            (2, CriteriaOp::Ne, false),
            (3, CriteriaOp::Lt, true),
            (2, CriteriaOp::Lt, false),
            (2, CriteriaOp::Le, true),
            (1, CriteriaOp::Le, false),
            (1, CriteriaOp::Gt, true),
            (2, CriteriaOp::Gt, false),
            (2, CriteriaOp::Ge, true),
            (3, CriteriaOp::Ge, false),
        ];
        for (right, op, expected) in comparisons {
            assert_eq!(
                eval_expr(
                    Expr {
                        left: Literal::column("a"),
                        op,
                        right: Some(Literal::Value(Value::Int(right)))
                    },
                    &row
                )
                .unwrap(),
                expected
            );
        }
        for op in [
            CriteriaOp::Eq,
            CriteriaOp::Ne,
            CriteriaOp::Lt,
            CriteriaOp::Le,
            CriteriaOp::Gt,
            CriteriaOp::Ge,
            CriteriaOp::Like,
            CriteriaOp::NotLike,
        ] {
            let error = eval_expr(
                Expr {
                    left: Literal::column("a"),
                    op,
                    right: None,
                },
                &row,
            )
            .unwrap_err();
            assert_invalid_criteria(error, "operator requires right operand");
        }

        assert!(
            eval_expr(
                Expr {
                    left: Literal::column("text"),
                    op: CriteriaOp::Like,
                    right: Some(Literal::Value(Value::String("WORLD".to_string())))
                },
                &row
            )
            .unwrap()
        );
        assert!(
            !eval_expr(
                Expr {
                    left: Literal::column("text"),
                    op: CriteriaOp::NotLike,
                    right: Some(Literal::Value(Value::String("WORLD".to_string())))
                },
                &row
            )
            .unwrap()
        );
        assert!(
            eval_expr(
                Expr {
                    left: Literal::column("text"),
                    op: CriteriaOp::NotLike,
                    right: Some(Literal::Value(Value::String("zzz".to_string())))
                },
                &row
            )
            .unwrap()
        );
        assert!(
            eval_expr(
                Expr {
                    left: Literal::column("missing"),
                    op: CriteriaOp::Like,
                    right: Some(Literal::Value(Value::String(String::new())))
                },
                &row
            )
            .unwrap()
        );
        assert!(
            eval_expr(
                Expr {
                    left: Literal::column("int_text"),
                    op: CriteriaOp::Like,
                    right: Some(Literal::Value(Value::String("2".to_string())))
                },
                &row
            )
            .unwrap()
        );
    }

    #[test]
    fn literals_and_case_then_evaluate_conditions() {
        let row = sample_row();
        assert_eq!(
            evaluate_literal(&Literal::Value(Value::Int(1)), &row).unwrap(),
            Value::Int(1)
        );
        assert_eq!(
            evaluate_literal(
                &Literal::List(vec![
                    Literal::Value(Value::Int(1)),
                    Literal::List(vec![Literal::Value(Value::String("nested".to_string()))])
                ]),
                &row
            )
            .unwrap(),
            Value::Array(vec![
                Value::Int(1),
                Value::Array(vec![Value::String("nested".to_string())])
            ])
        );
        assert_eq!(
            evaluate_literal(&Literal::column("a"), &row).unwrap(),
            Value::Int(2)
        );
        assert_eq!(
            evaluate_literal(&Literal::column("missing"), &row).unwrap(),
            Value::Null
        );
        assert_eq!(
            evaluate_literal(&Literal::Column(ColumnRef::qualified("t", "a")), &row).unwrap(),
            Value::Int(2)
        );
        let bad_function = Literal::function(ComputedOp::Add, vec![Literal::from(1i64)]);
        let list_error =
            evaluate_literal(&Literal::List(vec![bad_function.clone()]), &row).unwrap_err();
        assert_invalid_criteria(
            list_error,
            "arithmetic computation requires at least two operands",
        );
        let nested_error = evaluate_literal(
            &Literal::function(ComputedOp::Add, vec![bad_function]),
            &row,
        )
        .unwrap_err();
        assert_invalid_criteria(
            nested_error,
            "arithmetic computation requires at least two operands",
        );

        let condition = |column: &str, value: i64| {
            Condition::Expr(Expr::column_equals(column, value))
        };
        let branch = |column: &str,
                      value: i64,
                      result: Literal,
                      otherwise: Option<Literal>| {
            evaluate_literal(
                &Literal::Computed(ComputedLiteral::CaseThen {
                    branches: vec![
                        (condition("a", 9), Literal::from("no")),
                        (condition(column, value), result),
                    ],
                    otherwise: otherwise.map(Box::new),
                }),
                &row,
            )
        };
        assert_eq!(
            branch("a", 2, Literal::from("yes"), None).unwrap(),
            Value::String("yes".to_string())
        );
        assert_eq!(
            branch("a", 99, Literal::from("unused"), Some(Literal::from("fallback"))).unwrap(),
            Value::String("fallback".to_string())
        );
        assert_eq!(
            branch("a", 99, Literal::from("unused"), None).unwrap(),
            Value::Null
        );

        let first_branch_matches = evaluate_literal(
            &Literal::Computed(ComputedLiteral::CaseThen {
                branches: vec![
                    (condition("a", 2), Literal::from("first")),
                    (condition("a", 2), Literal::from("second")),
                ],
                otherwise: None,
            }),
            &row,
        )
        .unwrap();
        assert_eq!(first_branch_matches, Value::String("first".to_string()));

        let condition_error = evaluate_literal(
            &Literal::Computed(ComputedLiteral::CaseThen {
                branches: vec![(
                    Condition::Expr(Expr {
                        left: Literal::column("a"),
                        op: CriteriaOp::Eq,
                        right: None,
                    }),
                    Literal::from("never"),
                )],
                otherwise: Some(Box::new(Literal::from("fallback"))),
            }),
            &row,
        )
        .unwrap_err();
        assert_invalid_criteria(condition_error, "operator requires right operand");

        let literal_error = evaluate_literal(
            &Literal::Computed(ComputedLiteral::CaseThen {
                branches: vec![(
                    condition("a", 2),
                    Literal::function(ComputedOp::Add, vec![Literal::from(1i64)]),
                )],
                otherwise: None,
            }),
            &row,
        )
        .unwrap_err();
        assert_invalid_criteria(literal_error, "arithmetic computation requires at least two operands");
    }

    #[test]
    fn arithmetic_functions_cover_operations_and_errors() {
        assert_decimal(
            eval_function(
                ComputedOp::Add,
                vec![Literal::from(1i64), Literal::from(" 2 ")],
            )
            .unwrap(),
            "3",
        );
        assert_decimal(
            eval_function(
                ComputedOp::Subtract,
                vec![
                    Literal::from(Value::Decimal(decimal("5"))),
                    Literal::from(Value::Decimal(decimal("2"))),
                ],
            )
            .unwrap(),
            "3",
        );
        assert_decimal(
            eval_function(
                ComputedOp::Multiply,
                vec![Literal::from(4i64), Literal::from(Value::Decimal(decimal("2.5")))],
            )
            .unwrap(),
            "10.0",
        );
        assert_decimal(
            eval_function(
                ComputedOp::Divide,
                vec![Literal::from(7i64), Literal::from(2i64)],
            )
            .unwrap(),
            "3.5",
        );
        assert_decimal(
            eval_function(
                ComputedOp::Modulus,
                vec![Literal::from(7i64), Literal::from(4i64)],
            )
            .unwrap(),
            "3",
        );
        assert_decimal(
            eval_function(
                ComputedOp::Add,
                vec![Literal::from(1i64), Literal::from(2i64), Literal::from(3i64)],
            )
            .unwrap(),
            "6",
        );

        for args in [Vec::new(), vec![Literal::from(1i64)]] {
            let error = eval_function(ComputedOp::Add, args).unwrap_err();
            assert_invalid_criteria(error, "arithmetic computation requires at least two operands");
        }
        let error = eval_function(
            ComputedOp::Add,
            vec![Literal::from("abc"), Literal::from(1i64)],
        )
        .unwrap_err();
        assert_invalid_criteria(error, "operand is not numeric");
        let error = eval_function(
            ComputedOp::Subtract,
            vec![Literal::from(1i64), Literal::from(Value::Bool(true))],
        )
        .unwrap_err();
        assert_invalid_criteria(error, "operand is not numeric");
        let error = eval_function(
            ComputedOp::Divide,
            vec![Literal::from(1i64), Literal::from(0i64)],
        )
        .unwrap_err();
        assert_invalid_criteria(error, "division by zero");
        let error = eval_function(
            ComputedOp::Modulus,
            vec![Literal::from(1i64), Literal::from(0i64)],
        )
        .unwrap_err();
        assert_invalid_criteria(error, "division by zero");
        for op in [
            ComputedOp::Add,
            ComputedOp::Subtract,
            ComputedOp::Multiply,
            ComputedOp::Divide,
            ComputedOp::Modulus,
        ] {
            let error = eval_function(
                op,
                vec![Literal::from("abc"), Literal::from(1i64)],
            )
            .unwrap_err();
            assert_invalid_criteria(error, "operand is not numeric");
            let error = eval_function(
                op,
                vec![Literal::from(1i64), Literal::from(Value::Bool(true))],
            )
            .unwrap_err();
            assert_invalid_criteria(error, "operand is not numeric");
        }
    }

    #[test]
    fn date_conversion_helpers_cover_formats() {
        assert_eq!(
            to_naive_datetime(&Value::DateTime(date_time(2024, 3, 5, 14, 7, 9))),
            Some(date_time(2024, 3, 5, 14, 7, 9))
        );
        assert_eq!(
            to_naive_datetime(&Value::Date(date(2024, 3, 5))),
            Some(date_time(2024, 3, 5, 0, 0, 0))
        );
        let with_fraction =
            to_naive_datetime(&Value::String("2024-03-05T14:07:09.123".to_string())).unwrap();
        assert_eq!(with_fraction.date(), date(2024, 3, 5));
        assert_eq!(with_fraction.time(), NaiveTime::from_hms_milli_opt(14, 7, 9, 123).unwrap());
        let space_fraction =
            to_naive_datetime(&Value::String("2024-03-05 14:07:09.5".to_string())).unwrap();
        assert_eq!(space_fraction.date(), date(2024, 3, 5));
        assert_eq!(space_fraction.time().second(), 9);
        let compact_t = to_naive_datetime(&Value::String("2024-03-05T14:07:09".to_string()));
        assert_eq!(compact_t, Some(date_time(2024, 3, 5, 14, 7, 9)));
        let compact_space = to_naive_datetime(&Value::String("2024-03-05 14:07:09".to_string()));
        assert_eq!(compact_space, Some(date_time(2024, 3, 5, 14, 7, 9)));
        let date_only = to_naive_datetime(&Value::String("2024-03-05".to_string()));
        assert_eq!(date_only, Some(date_time(2024, 3, 5, 0, 0, 0)));
        assert_eq!(
            to_naive_datetime(&Value::String("not-a-date".to_string())),
            None
        );
        assert_eq!(to_naive_datetime(&Value::Int(5)), None);

        assert_eq!(
            to_naive_date(&Value::Date(date(2024, 3, 5))),
            Some(date(2024, 3, 5))
        );
        assert_eq!(
            to_naive_date(&Value::DateTime(date_time(2024, 3, 5, 14, 7, 9))),
            Some(date(2024, 3, 5))
        );
        assert_eq!(
            to_naive_date(&Value::String("2024-03-05T14:07:09".to_string())),
            Some(date(2024, 3, 5))
        );
        assert_eq!(to_naive_date(&Value::Int(5)), None);
    }

    #[test]
    fn date_extract_and_diff_functions_cover_all_operations_and_errors() {
        let instant = Literal::from(Value::DateTime(date_time(2024, 3, 5, 14, 7, 9)));
        assert_eq!(
            eval_function(ComputedOp::YearOf, vec![instant.clone()]).unwrap(),
            Value::Int(2024)
        );
        assert_eq!(
            eval_function(ComputedOp::MonthOf, vec![instant.clone()]).unwrap(),
            Value::Int(3)
        );
        assert_eq!(
            eval_function(ComputedOp::DayOfMonth, vec![instant.clone()]).unwrap(),
            Value::Int(5)
        );
        assert_eq!(
            eval_function(ComputedOp::QuarterOf, vec![instant.clone()]).unwrap(),
            Value::Int(1)
        );
        assert_eq!(
            eval_function(
                ComputedOp::QuarterOf,
                vec![Literal::from(Value::String("2024-10-01".to_string()))]
            )
            .unwrap(),
            Value::Int(4)
        );
        assert_eq!(
            eval_function(
                ComputedOp::HalfYearOf,
                vec![Literal::from(Value::String("2024-06-30".to_string()))]
            )
            .unwrap(),
            Value::Int(1)
        );
        assert_eq!(
            eval_function(
                ComputedOp::HalfYearOf,
                vec![Literal::from(Value::String("2024-07-01".to_string()))]
            )
            .unwrap(),
            Value::Int(2)
        );
        assert_eq!(
            eval_function(
                ComputedOp::WeekOfYear,
                vec![Literal::from(Value::Date(date(2024, 1, 1)))]
            )
            .unwrap(),
            Value::Int(0)
        );
        assert_eq!(
            eval_function(
                ComputedOp::WeekOfYear,
                vec![Literal::from(Value::Date(date(2024, 1, 7)))]
            )
            .unwrap(),
            Value::Int(1)
        );
        assert_eq!(
            eval_function(
                ComputedOp::WeekOfMonth,
                vec![Literal::from(Value::Date(date(2024, 1, 1)))]
            )
            .unwrap(),
            Value::Int(0)
        );
        assert_eq!(
            eval_function(
                ComputedOp::WeekOfMonth,
                vec![Literal::from(Value::Date(date(2024, 1, 7)))]
            )
            .unwrap(),
            Value::Int(1)
        );
        assert_eq!(
            eval_function(
                ComputedOp::DayOfWeek,
                vec![Literal::from(Value::Date(date(2024, 1, 7)))]
            )
            .unwrap(),
            Value::Int(1)
        );
        assert_eq!(
            eval_function(
                ComputedOp::DayOfWeek,
                vec![Literal::from(Value::Date(date(2024, 1, 1)))]
            )
            .unwrap(),
            Value::Int(2)
        );
        for op in [
            ComputedOp::YearOf,
            ComputedOp::HalfYearOf,
            ComputedOp::QuarterOf,
            ComputedOp::MonthOf,
            ComputedOp::WeekOfYear,
            ComputedOp::WeekOfMonth,
            ComputedOp::DayOfMonth,
            ComputedOp::DayOfWeek,
        ] {
            let error = eval_function(op, Vec::new()).unwrap_err();
            assert_invalid_criteria(error, "date/time computation requires a date value");
            let error = eval_function(op, vec![Literal::from(Value::Int(1))]).unwrap_err();
            assert_invalid_criteria(error, "date/time computation requires a date value");
            let error =
                eval_function(op, vec![Literal::from(Value::String("bad".to_string()))])
                    .unwrap_err();
            assert_invalid_criteria(error, "date/time computation requires a date value");
        }

        let left = Literal::from(Value::DateTime(date_time(2024, 3, 15, 0, 0, 0)));
        let right = Literal::from(Value::DateTime(date_time(2023, 1, 20, 0, 0, 0)));
        assert_eq!(
            eval_function(ComputedOp::YearDiff, vec![left.clone(), right.clone()]).unwrap(),
            Value::Int(1)
        );
        assert_eq!(
            eval_function(ComputedOp::MonthDiff, vec![left.clone(), right.clone()]).unwrap(),
            Value::Int(14)
        );
        assert_eq!(
            eval_function(ComputedOp::DayDiff, vec![left.clone(), right.clone()]).unwrap(),
            Value::Int(420)
        );
        for op in [
            ComputedOp::YearDiff,
            ComputedOp::MonthDiff,
            ComputedOp::DayDiff,
        ] {
            for args in [
                Vec::new(),
                vec![left.clone()],
            ] {
                let error = eval_function(op, args).unwrap_err();
                assert_invalid_criteria(error, "date diff requires two operands");
            }
            let error = eval_function(
                op,
                vec![Literal::from(Value::Int(1)), right.clone()],
            )
            .unwrap_err();
            assert_invalid_criteria(error, "left operand is not a date");
            let error = eval_function(
                op,
                vec![left.clone(), Literal::from(Value::Int(1))],
            )
            .unwrap_err();
            assert_invalid_criteria(error, "right operand is not a date");
        }
    }

    #[test]
    fn move_date_and_format_date_functions_cover_patterns() {
        assert_eq!(
            eval_function(
                ComputedOp::MoveDate,
                vec![
                    Literal::from(Value::Date(date(2024, 1, 31))),
                    Literal::from("1m"),
                ],
            )
            .unwrap(),
            Value::Date(date(2024, 2, 29))
        );
        assert_eq!(
            eval_function(
                ComputedOp::MoveDate,
                vec![
                    Literal::from(Value::DateTime(date_time(2024, 12, 15, 1, 2, 3))),
                    Literal::from("1m"),
                ],
            )
            .unwrap(),
            Value::Date(date(2025, 1, 15))
        );
        assert_eq!(
            eval_function(
                ComputedOp::MoveDate,
                vec![
                    Literal::from(Value::String("2024-01-31".to_string())),
                    Literal::from("1y2m3d"),
                ],
            )
            .unwrap(),
            Value::Date(date(2025, 4, 3))
        );
        assert_eq!(
            eval_function(
                ComputedOp::MoveDate,
                vec![
                    Literal::from(Value::Date(date(2024, 1, 1))),
                    Literal::from("1Y1M1D"),
                ],
            )
            .unwrap(),
            Value::Date(date(2025, 2, 2))
        );
        assert_eq!(
            eval_function(
                ComputedOp::MoveDate,
                vec![
                    Literal::from(Value::Date(date(2024, 1, 31))),
                    Literal::from("m"),
                ],
            )
            .unwrap(),
            Value::Date(date(2024, 2, 29))
        );
        assert_eq!(
            eval_function(
                ComputedOp::MoveDate,
                vec![
                    Literal::from(Value::Date(date(2024, 1, 1))),
                    Literal::from("5"),
                ],
            )
            .unwrap(),
            Value::Date(date(2024, 1, 6))
        );
        assert_eq!(
            eval_function(
                ComputedOp::MoveDate,
                vec![
                    Literal::from(Value::Date(date(2024, 1, 1))),
                    Literal::from("2x"),
                ],
            )
            .unwrap(),
            Value::Date(date(2024, 1, 1))
        );
        assert_eq!(
            eval_function(
                ComputedOp::MoveDate,
                vec![
                    Literal::from(Value::Date(date(2024, 1, 1))),
                    Literal::from("999999999999999999999999d"),
                ],
            )
            .unwrap(),
            Value::Date(date(2024, 1, 1))
        );
        assert_eq!(
            eval_function(
                ComputedOp::MoveDate,
                vec![
                    Literal::from(Value::Date(date(2024, 1, 1))),
                    Literal::from("999999999999999999999999"),
                ],
            )
            .unwrap(),
            Value::Date(date(2024, 1, 1))
        );
        assert_eq!(
            eval_function(
                ComputedOp::MoveDate,
                vec![Literal::from(Value::Date(date(2024, 1, 1)))],
            )
            .unwrap(),
            Value::Date(date(2024, 1, 1))
        );
        for args in [
            Vec::new(),
            vec![Literal::from(Value::Int(1))],
            vec![Literal::from(Value::String("bad".to_string()))],
        ] {
            let error = eval_function(ComputedOp::MoveDate, args).unwrap_err();
            assert_invalid_criteria(error, "move-date requires a date");
        }

        let format_value = |pattern: &str| {
            eval_function(
                ComputedOp::FormatDate,
                vec![
                    Literal::from(Value::DateTime(date_time(2024, 3, 5, 14, 7, 9))),
                    Literal::from(pattern),
                ],
            )
            .unwrap()
        };
        assert_eq!(
            format_value("Y-D"),
            Value::String("2024-05".to_string())
        );
        assert_eq!(
            format_value("m:s"),
            Value::String("07:09".to_string())
        );
        assert_eq!(format_value("H"), Value::String("02".to_string()));
        assert_eq!(format_value("h"), Value::String("%I".to_string()));
        assert_eq!(format_value("M"), Value::String("%M".to_string()));
        assert_eq!(
            format_value("Y-M-D h:m:s"),
            Value::String("2024-%M-05 %I:07:09".to_string())
        );
        assert_eq!(
            eval_function(
                ComputedOp::FormatDate,
                vec![Literal::from(Value::Date(date(2024, 3, 5)))],
            )
            .unwrap(),
            Value::String(String::new())
        );
        assert_eq!(
            eval_function(
                ComputedOp::FormatDate,
                vec![
                    Literal::from(Value::String("2024-03-05".to_string())),
                    Literal::from("Y-M-D"),
                ],
            )
            .unwrap(),
            Value::String("2024-%M-05".to_string())
        );
        let error = eval_function(ComputedOp::FormatDate, Vec::new()).unwrap_err();
        assert_invalid_criteria(error, "format-date requires a date");
        let error = eval_function(
            ComputedOp::FormatDate,
            vec![Literal::from(Value::Int(1))],
        )
        .unwrap_err();
        assert_invalid_criteria(error, "format-date requires a date");

        assert_eq!(
            add_months(date(2024, 1, 31), 1),
            date(2024, 2, 29)
        );
        assert_eq!(
            add_months(date(2024, 1, 15), -1),
            date(2023, 12, 15)
        );
        assert_eq!(
            add_months(date(2024, 12, 15), 1),
            date(2025, 1, 15)
        );
        assert_eq!(days_in_month(2024, 2), 29);
        assert_eq!(days_in_month(2023, 2), 28);
        assert_eq!(days_in_month(2024, 12), 31);
        assert_eq!(days_in_month(262142, 12), 28);
        let max_date = date(262142, 12, 15);
        assert_eq!(add_months(max_date, 1), max_date);
    }

    #[test]
    fn concat_and_char_length_functions_cover_values() {
        assert_eq!(
            eval_function(
                ComputedOp::Concat,
                vec![
                    Literal::from("a"),
                    Literal::from(1i64),
                    Literal::from(Value::Null),
                    Literal::from(Value::Date(date(2024, 3, 5))),
                ],
            )
            .unwrap(),
            Value::String("a12024-03-05".to_string())
        );
        assert_eq!(
            eval_function(ComputedOp::Concat, Vec::new()).unwrap(),
            Value::String(String::new())
        );
        assert_eq!(
            eval_function(ComputedOp::CharLength, Vec::new()).unwrap(),
            Value::Int(0)
        );
        assert_eq!(
            eval_function(ComputedOp::CharLength, vec![Literal::from(Value::Null)]).unwrap(),
            Value::Int(0)
        );
        assert_eq!(
            eval_function(
                ComputedOp::CharLength,
                vec![Literal::from("héllo")]
            )
            .unwrap(),
            Value::Int(5)
        );
        assert_eq!(
            eval_function(
                ComputedOp::CharLength,
                vec![Literal::from(123i64)]
            )
            .unwrap(),
            Value::Int(3)
        );
    }

    #[test]
    fn compare_values_covers_all_type_combinations() {
        assert_eq!(
            compare_values(&Value::Int(1), &Value::Int(2)),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(&Value::Decimal(decimal("2")), &Value::Decimal(decimal("2"))),
            Ok(Ordering::Equal)
        );
        assert_eq!(
            compare_values(&Value::Int(2), &Value::Decimal(decimal("1.5"))),
            Ok(Ordering::Greater)
        );
        assert_eq!(
            compare_values(&Value::Decimal(decimal("1.5")), &Value::Int(2)),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(&Value::Int(10), &Value::String("10".to_string())),
            Ok(Ordering::Equal)
        );
        assert_eq!(
            compare_values(&Value::Int(10), &Value::String(" 20 ".to_string())),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(&Value::Int(10), &Value::String("abc".to_string())),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(&Value::String(" 10 ".to_string()), &Value::Int(10)),
            Ok(Ordering::Equal)
        );
        assert_eq!(
            compare_values(&Value::String("abc".to_string()), &Value::Int(2)),
            Ok(Ordering::Greater)
        );

        assert_eq!(
            compare_values(&Value::Null, &Value::Null),
            Ok(Ordering::Equal)
        );
        assert_eq!(
            compare_values(&Value::Null, &Value::Int(1)),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(&Value::Int(1), &Value::Null),
            Ok(Ordering::Greater)
        );
        assert_eq!(
            compare_values(&Value::Bool(false), &Value::Bool(true)),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(
                &Value::String("a".to_string()),
                &Value::String("b".to_string())
            ),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(&Value::Date(date(2024, 1, 1)), &Value::Date(date(2024, 1, 2))),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(
                &Value::Time(NaiveTime::from_hms_opt(1, 0, 0).unwrap()),
                &Value::Time(NaiveTime::from_hms_opt(2, 0, 0).unwrap())
            ),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(
                &Value::DateTime(date_time(2024, 1, 1, 0, 0, 0)),
                &Value::DateTime(date_time(2024, 1, 2, 0, 0, 0))
            ),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(
                &Value::Date(date(2024, 1, 1)),
                &Value::DateTime(date_time(2024, 1, 1, 0, 0, 0))
            ),
            Ok(Ordering::Equal)
        );
        assert_eq!(
            compare_values(
                &Value::Date(date(2024, 1, 1)),
                &Value::DateTime(date_time(2024, 1, 1, 12, 0, 0))
            ),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(
                &Value::DateTime(date_time(2024, 1, 1, 0, 0, 0)),
                &Value::Date(date(2024, 1, 1))
            ),
            Ok(Ordering::Equal)
        );
        assert_eq!(
            compare_values(
                &Value::DateTime(date_time(2024, 1, 1, 12, 0, 0)),
                &Value::Date(date(2024, 1, 1))
            ),
            Ok(Ordering::Greater)
        );

        let object_a = Value::from_json(serde_json::json!({"a": 1, "b": 2}));
        let object_b = Value::from_json(serde_json::json!({"a": 1, "b": 3}));
        let object_c = Value::from_json(serde_json::json!({"a": 1, "c": 2}));
        let smaller = Value::from_json(serde_json::json!({"a": 1}));
        assert_eq!(
            compare_values(&object_a, &object_b),
            Ok(Ordering::Equal)
        );
        assert_eq!(
            compare_values(&object_a, &object_c),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(&smaller, &object_a),
            Ok(Ordering::Less)
        );
        assert_eq!(
            compare_values(
                &Value::Array(vec![Value::Int(1)]),
                &Value::Array(vec![Value::String("x".to_string())])
            ),
            Ok(Ordering::Equal)
        );
        assert_eq!(
            compare_values(
                &Value::Array(vec![Value::Int(1)]),
                &Value::Array(vec![Value::Int(1), Value::Int(2)])
            ),
            Ok(Ordering::Less)
        );
        let fallback = compare_values(&Value::Int(5), &Value::Bool(true)).unwrap();
        assert_eq!(fallback, Ordering::Less);
    }

    #[test]
    fn decimal_parsing_and_like_helpers_cover_errors() {
        assert_eq!(parse_decimal_string(" 12.5 ").unwrap(), decimal("12.5"));
        let error = parse_decimal_string("not-a-number").unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("type conversion failed: ")
        );
        assert!(value_matches_like(
            &Value::String("Hello".to_string()),
            "ELL"
        ));
        assert!(!value_matches_like(
            &Value::String("Hello".to_string()),
            "zzz"
        ));
        assert!(value_matches_like(&Value::Null, ""));
        assert!(value_matches_like(&Value::Int(123), "2"));
        assert!(!value_matches_like(&Value::Int(123), "x"));
    }
}
