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
use crate::model::Value;

pub fn evaluate_criteria(
    criteria: &Criteria,
    row: &crate::model::Row,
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
    row: &crate::model::Row,
) -> Result<bool, StorageError> {
    match condition {
        Condition::Expr(expression) => evaluate_expr(expression, row),
        Condition::Joint(joint) => evaluate_joint(joint, row),
    }
}

fn evaluate_joint(joint: &Joint, row: &crate::model::Row) -> Result<bool, StorageError> {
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

fn evaluate_expr(expression: &Expr, row: &crate::model::Row) -> Result<bool, StorageError> {
    let left = evaluate_literal(&expression.left, row)?;
    match expression.op {
        CriteriaOp::IsEmpty => Ok(is_empty(&left)),
        CriteriaOp::IsNotEmpty => Ok(!is_empty(&left)),
        CriteriaOp::IsBlank => Ok(is_blank(&left)),
        CriteriaOp::IsNotBlank => Ok(!is_blank(&left)),
        CriteriaOp::In | CriteriaOp::NotIn => {
            let right = expression.right.as_ref().ok_or_else(|| {
                StorageError::invalid_criteria("in operator requires right operand")
            })?;
            let candidates = evaluate_list(right, row)?;
            let contains = candidates
                .iter()
                .any(|candidate| compare_values(&left, candidate) == Ok(Ordering::Equal));
            Ok(if expression.op == CriteriaOp::In {
                contains
            } else {
                !contains
            })
        }
        _ => {
            let right = expression
                .right
                .as_ref()
                .ok_or_else(|| StorageError::invalid_criteria("operator requires right operand"))?;
            let right = evaluate_literal(right, row)?;
            match expression.op {
                CriteriaOp::Eq => Ok(compare_values(&left, &right)? == Ordering::Equal),
                CriteriaOp::Ne => Ok(compare_values(&left, &right)? != Ordering::Equal),
                CriteriaOp::Lt => Ok(compare_values(&left, &right)? == Ordering::Less),
                CriteriaOp::Le => Ok(compare_values(&left, &right)? != Ordering::Greater),
                CriteriaOp::Gt => Ok(compare_values(&left, &right)? == Ordering::Greater),
                CriteriaOp::Ge => Ok(compare_values(&left, &right)? != Ordering::Less),
                CriteriaOp::Like => Ok(like_contains(&left, &right)),
                CriteriaOp::NotLike => Ok(!like_contains(&left, &right)),
                _ => unreachable!("handled above"),
            }
        }
    }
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

fn evaluate_list(literal: &Literal, row: &crate::model::Row) -> Result<Vec<Value>, StorageError> {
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

pub fn evaluate_literal(literal: &Literal, row: &crate::model::Row) -> Result<Value, StorageError> {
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

fn resolve_column(column: &ColumnRef, row: &crate::model::Row) -> Value {
    row.get(&column.name).cloned().unwrap_or(Value::Null)
}

fn evaluate_computed(
    computed: &ComputedLiteral,
    row: &crate::model::Row,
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
        ComputedOp::Add
        | ComputedOp::Subtract
        | ComputedOp::Multiply
        | ComputedOp::Divide
        | ComputedOp::Modulus => evaluate_arithmetic(op, values),
        ComputedOp::YearOf
        | ComputedOp::HalfYearOf
        | ComputedOp::QuarterOf
        | ComputedOp::MonthOf
        | ComputedOp::WeekOfYear
        | ComputedOp::WeekOfMonth
        | ComputedOp::DayOfMonth
        | ComputedOp::DayOfWeek => evaluate_date_extract(op, values),
        ComputedOp::Concat => Ok(Value::String(
            values
                .iter()
                .map(value_as_string)
                .collect::<Vec<_>>()
                .join(""),
        )),
        ComputedOp::YearDiff | ComputedOp::MonthDiff | ComputedOp::DayDiff => {
            evaluate_date_diff(op, values)
        }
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

fn evaluate_arithmetic(op: ComputedOp, values: &[Value]) -> Result<Value, StorageError> {
    if values.len() < 2 {
        return Err(StorageError::invalid_criteria(
            "arithmetic computation requires at least two operands",
        ));
    }
    let mut iterator = values.iter();
    let first = iterator
        .next()
        .and_then(Value::as_decimal)
        .ok_or_else(|| StorageError::invalid_criteria("operand is not numeric"))?;
    let mut result = first;
    for value in iterator {
        let operand = value
            .as_decimal()
            .ok_or_else(|| StorageError::invalid_criteria("operand is not numeric"))?;
        result = match op {
            ComputedOp::Add => result + operand,
            ComputedOp::Subtract => result - operand,
            ComputedOp::Multiply => result * operand,
            ComputedOp::Divide => {
                if operand.is_zero() {
                    return Err(StorageError::invalid_criteria("division by zero"));
                }
                result / operand
            }
            ComputedOp::Modulus => {
                if operand.is_zero() {
                    return Err(StorageError::invalid_criteria("division by zero"));
                }
                result % operand
            }
            _ => unreachable!(),
        };
    }
    Ok(Value::Decimal(result))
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

fn evaluate_date_extract(op: ComputedOp, values: &[Value]) -> Result<Value, StorageError> {
    let value = values.first().and_then(to_naive_datetime).ok_or_else(|| {
        StorageError::invalid_criteria("date/time computation requires a date value")
    })?;
    let result = match op {
        ComputedOp::YearOf => value.year() as i64,
        ComputedOp::HalfYearOf => {
            if value.month() <= 6 {
                1
            } else {
                2
            }
        }
        ComputedOp::QuarterOf => ((value.month() - 1) / 3 + 1) as i64,
        ComputedOp::MonthOf => value.month() as i64,
        ComputedOp::WeekOfYear => {
            let date = value.date();
            let jan_first = NaiveDate::from_ymd_opt(date.year(), 1, 1)
                .ok_or_else(|| StorageError::invalid_criteria("invalid date"))?;
            let jan_offset = jan_first.weekday().num_days_from_sunday() as i64;
            ((date.ordinal0() as i64 + jan_offset) / 7) as i64
        }
        ComputedOp::WeekOfMonth => {
            let first = NaiveDate::from_ymd_opt(value.year(), value.month(), 1)
                .ok_or_else(|| StorageError::invalid_criteria("invalid date"))?;
            let offset = first.weekday().num_days_from_sunday() as i64;
            ((value.day0() as i64 + offset) / 7) as i64
        }
        ComputedOp::DayOfMonth => value.day() as i64,
        ComputedOp::DayOfWeek => value.weekday().num_days_from_sunday() as i64 + 1,
        _ => unreachable!(),
    };
    Ok(Value::Int(result))
}

fn evaluate_date_diff(op: ComputedOp, values: &[Value]) -> Result<Value, StorageError> {
    if values.len() < 2 {
        return Err(StorageError::invalid_criteria(
            "date diff requires two operands",
        ));
    }
    let left = to_naive_datetime(&values[0])
        .ok_or_else(|| StorageError::invalid_criteria("left operand is not a date"))?;
    let right = to_naive_datetime(&values[1])
        .ok_or_else(|| StorageError::invalid_criteria("right operand is not a date"))?;
    let result = match op {
        ComputedOp::DayDiff => (left.date() - right.date()).num_days(),
        ComputedOp::MonthDiff => {
            let months =
                (left.year() - right.year()) * 12 + left.month() as i32 - right.month() as i32;
            months as i64
        }
        ComputedOp::YearDiff => (left.year() - right.year()) as i64,
        _ => unreachable!(),
    };
    Ok(Value::Int(result))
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
        return Ok(left_decimal.cmp(right_decimal));
    }
    // Mirror database implicit coercion when one side is a numeric column and the
    // other side is a constant parameter evaluated as a string.
    if let Some(left_decimal) = &left_decimal
        && let Value::String(text) = right
        && let Ok(right_decimal) = BigDecimal::from_str(text.trim())
    {
        return Ok(left_decimal.cmp(&right_decimal));
    }
    if let Some(right_decimal) = &right_decimal
        && let Value::String(text) = left
        && let Ok(left_decimal) = BigDecimal::from_str(text.trim())
    {
        return Ok(left_decimal.cmp(right_decimal));
    }
    match (left, right) {
        (Value::Null, Value::Null) => Ok(Ordering::Equal),
        (Value::Null, _) => Ok(Ordering::Less),
        (_, Value::Null) => Ok(Ordering::Greater),
        (Value::Bool(left), Value::Bool(right)) => Ok(left.cmp(right)),
        (Value::String(left), Value::String(right)) => Ok(left.cmp(right)),
        (Value::Date(left), Value::Date(right)) => Ok(left.cmp(right)),
        (Value::Time(left), Value::Time(right)) => Ok(left.cmp(right)),
        (Value::DateTime(left), Value::DateTime(right)) => Ok(left.cmp(right)),
        (Value::Date(left), Value::DateTime(right)) => {
            Ok((*left).and_time(NaiveTime::MIN).cmp(right))
        }
        (Value::DateTime(left), Value::Date(right)) => {
            Ok(left.cmp(&(*right).and_time(NaiveTime::MIN)))
        }
        (Value::Int(left), Value::Int(right)) => Ok(left.cmp(right)),
        (Value::Decimal(left), Value::Decimal(right)) => Ok(left.cmp(right)),
        (Value::Object(left), Value::Object(right)) => Ok(left
            .len()
            .cmp(&right.len())
            .then_with(|| left.keys().cmp(right.keys()))),
        (Value::Array(left), Value::Array(right)) => Ok(left.len().cmp(&right.len())),
        _ => {
            // fall back to string comparison for loosely typed values
            let left_text = value_as_string(left);
            let right_text = value_as_string(right);
            Ok(left_text.cmp(&right_text))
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
