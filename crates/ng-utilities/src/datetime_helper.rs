use bigdecimal::BigDecimal;
use bigdecimal::num_traits::ToPrimitive;
use chrono::{Datelike, Duration, Local, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use serde_json::{Number, Value as JsonValue};

use crate::numeric_helper::parse_decimal;
use crate::value_expression::ExpressionValue;

pub struct DateTimeConstants;

impl DateTimeConstants {
    pub const HALF_YEAR_FIRST: i64 = 1;
    pub const HALF_YEAR_SECOND: i64 = 2;
    pub const QUARTER_FIRST: i64 = 1;
    pub const QUARTER_SECOND: i64 = 2;
    pub const QUARTER_THIRD: i64 = 3;
    pub const QUARTER_FOURTH: i64 = 4;
    pub const WEEK_OF_YEAR_FIRST_SHORT: i64 = 0;
    pub const WEEK_OF_YEAR_FIRST: i64 = 1;
    pub const WEEK_OF_YEAR_LAST: i64 = 53;
    pub const WEEK_OF_MONTH_FIRST_SHORT: i64 = 0;
    pub const WEEK_OF_MONTH_FIRST: i64 = 1;
    pub const WEEK_OF_MONTH_LAST: i64 = 5;
    pub const SUNDAY: i64 = 1;
    pub const MONDAY: i64 = 2;
    pub const TUESDAY: i64 = 3;
    pub const WEDNESDAY: i64 = 4;
    pub const THURSDAY: i64 = 5;
    pub const FRIDAY: i64 = 6;
    pub const SATURDAY: i64 = 7;
    pub const AM: i64 = 1;
    pub const PM: i64 = 2;
}

const JSON_SAFE_DECIMAL_LIMIT: i64 = 999_999_999_999_999;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DateTimeError {
    #[error("Date move command type[{0}] is not supported.")]
    UnsupportedMoveType(String),
    #[error("Date move command[{0}] is not supported.")]
    UnsupportedMoveCommand(String),
    #[error("invalid date or time value")]
    InvalidDate,
}

fn format_move_error(location: &str, move_type: &str, value: &str) -> DateTimeError {
    DateTimeError::UnsupportedMoveCommand(format!("('{location}', '{move_type}', '{value}')"))
}

pub fn get_current_time_in_seconds() -> NaiveDateTime {
    let now = Local::now().naive_local();
    now.with_nanosecond(0).unwrap_or(now)
}

pub fn decimal_to_json_value(value: &BigDecimal) -> JsonValue {
    if value.is_integer()
        && let Some(integer) = value.to_i64()
    {
        if integer.abs() <= JSON_SAFE_DECIMAL_LIMIT {
            return JsonValue::Number(Number::from(integer));
        }
        return JsonValue::String(integer.to_string());
    }
    let float = value.to_f64().unwrap_or(f64::NAN);
    if float.abs() <= JSON_SAFE_DECIMAL_LIMIT as f64 {
        return JsonValue::Number(
            Number::from_f64(float).expect("finite decimal fits in f64"),
        );
    }
    JsonValue::String(value.to_string())
}

pub fn is_date_or_time_instance(value: &ExpressionValue) -> bool {
    matches!(
        value,
        ExpressionValue::Date(_) | ExpressionValue::DateTime(_) | ExpressionValue::Time(_)
    )
}

pub fn truncate_date(date: NaiveDate) -> NaiveDateTime {
    NaiveDateTime::new(date, NaiveTime::MIN)
}

pub fn truncate_datetime(datetime: NaiveDateTime) -> NaiveDateTime {
    truncate_date(datetime.date())
}

pub fn truncate_time(value: &ExpressionValue) -> Option<NaiveDateTime> {
    match value {
        ExpressionValue::Date(date) => Some(truncate_date(*date)),
        ExpressionValue::DateTime(datetime) => Some(truncate_datetime(*datetime)),
        _ => None,
    }
}

pub fn last_day_of_month(date: NaiveDate) -> u32 {
    let next_month_first = if date.month() == 12 {
        NaiveDate::from_ymd_opt(date.year() + 1, 1, 1)
    } else {
        NaiveDate::from_ymd_opt(date.year(), date.month() + 1, 1)
    };
    next_month_first
        .and_then(|first| first.pred_opt())
        .map(|last| last.day())
        .unwrap_or(31)
}

pub fn to_last_day_of_month(date: NaiveDate) -> NaiveDate {
    let day = last_day_of_month(date);
    NaiveDate::from_ymd_opt(date.year(), date.month(), day).unwrap_or(date)
}

fn date_parts(date: NaiveDate) -> (i64, i64, i64) {
    (
        i64::from(date.year()),
        i64::from(date.month()),
        i64::from(date.day()),
    )
}

pub fn year_diff(end_date: NaiveDate, start_date: NaiveDate) -> i64 {
    let (end_year, end_month, end_day) = date_parts(end_date);
    let (start_year, start_month, start_day) = date_parts(start_date);
    if end_year == start_year {
        0
    } else if end_year > start_year {
        if end_month == start_month {
            if end_day >= start_day {
                end_year - start_year
            } else if end_month == 2 {
                let last_day_of_end_month = i64::from(last_day_of_month(end_date));
                if end_day == last_day_of_end_month && start_day >= end_day {
                    end_year - start_year
                } else {
                    end_year - start_year - 1
                }
            } else {
                end_year - start_year - 1
            }
        } else if end_month > start_month {
            end_year - start_year
        } else {
            end_year - start_year - 1
        }
    } else if end_month == start_month {
        if end_day > start_day {
            if end_month == 2 {
                let last_day_of_start_month = i64::from(last_day_of_month(start_date));
                if start_day == last_day_of_start_month {
                    end_year - start_year
                } else {
                    end_year - start_year + 1
                }
            } else {
                end_year - start_year + 1
            }
        } else {
            end_year - start_year
        }
    } else if end_month > start_month {
        end_year - start_year + 1
    } else {
        end_year - start_year
    }
}

pub fn month_diff(end_date: NaiveDate, start_date: NaiveDate) -> i64 {
    let (end_year, end_month, end_day) = date_parts(end_date);
    let (start_year, start_month, start_day) = date_parts(start_date);
    if end_year == start_year {
        if end_month == start_month {
            0
        } else if end_month > start_month {
            if end_day >= start_day {
                end_month - start_month
            } else {
                let last_day_of_end_month = i64::from(last_day_of_month(end_date));
                if last_day_of_end_month == end_day && start_day >= end_day {
                    end_month - start_month
                } else {
                    end_month - start_month - 1
                }
            }
        } else if end_day > start_day {
            let last_day_of_start_month = i64::from(last_day_of_month(start_date));
            if last_day_of_start_month == start_day && end_day >= start_day {
                end_month - start_month
            } else {
                end_month - start_month + 1
            }
        } else {
            end_month - start_month
        }
    } else if end_year > start_year {
        if end_day >= start_day {
            (end_year - start_year) * 12 + end_month - start_month
        } else {
            let last_day_of_end_month = i64::from(last_day_of_month(end_date));
            if last_day_of_end_month == end_day && start_day >= end_day {
                (end_year - start_year) * 12 + end_month - start_month
            } else {
                (end_year - start_year) * 12 + end_month - start_month + 1
            }
        }
    } else if end_day > start_day {
        let last_day_of_start_month = i64::from(last_day_of_month(start_date));
        if last_day_of_start_month == start_day && end_day >= start_day {
            (end_year - start_year + 1) * 12 + 12 - end_month + start_month
        } else {
            (end_year - start_year + 1) * 12 + 12 - end_month + start_month - 1
        }
    } else {
        (end_year - start_year + 1) * 12 + 12 - end_month + start_month
    }
}

fn tidy_digits(value: &str) -> String {
    value
        .chars()
        .filter(|ch| ch.is_ascii_digit() || *ch == '+')
        .collect()
}

/// Mirrors upstream `is_suitable_format`, including `%Y`/`%z`/`%f` length adjustments.
pub fn is_suitable_format(value_length: usize, format: &str) -> bool {
    let plus_year = format.contains("%Y");
    let plus_timezone = format.contains("%z");
    let plus_digits = usize::from(plus_year) * 2 + usize::from(plus_timezone) * 3;
    let format_length = format.chars().count();
    if value_length > 14 && !plus_timezone {
        format.contains("%f")
    } else if value_length > 14 {
        if value_length > 19 {
            format.contains("%f")
        } else {
            value_length == format_length + plus_digits
        }
    } else {
        value_length == format_length + plus_digits
    }
}

struct ParsedPieces {
    year: Option<i32>,
    month: Option<u32>,
    day: Option<u32>,
    hour: Option<u32>,
    hour12: Option<u32>,
    minute: Option<u32>,
    second: Option<u32>,
    microsecond: u32,
}

fn char_digit(ch: char) -> Option<u32> {
    ch.to_digit(10)
}

fn take_digits(chars: &[char], pos: &mut usize, count: usize) -> Option<u32> {
    if *pos + count > chars.len() {
        return None;
    }
    let mut value = 0u32;
    for offset in 0..count {
        let digit = char_digit(chars[*pos + offset])?;
        value = value * 10 + digit;
    }
    *pos += count;
    Some(value)
}

fn parse_two_or_one(
    chars: &[char],
    pos: &mut usize,
    min: u32,
    max: u32,
) -> Option<u32> {
    if *pos >= chars.len() {
        return None;
    }
    if *pos + 1 < chars.len()
        && let (Some(first), Some(second)) = (
            char_digit(chars[*pos]),
            char_digit(chars[*pos + 1]),
        )
    {
        let two = first * 10 + second;
        if (min..=max).contains(&two) {
            *pos += 2;
            return Some(two);
        }
    }
    let single = char_digit(chars[*pos])?;
    if !(min..=max).contains(&single) {
        return None;
    }
    *pos += 1;
    Some(single)
}

fn parse_fraction(chars: &[char], pos: &mut usize) -> Option<u32> {
    let start = *pos;
    let mut value = 0u32;
    let mut count = 0usize;
    while *pos < chars.len() && count < 6 {
        let Some(digit) = char_digit(chars[*pos]) else {
            break;
        };
        value = value * 10 + digit;
        *pos += 1;
        count += 1;
    }
    if *pos == start {
        return None;
    }
    for _ in count..6 {
        value *= 10;
    }
    Some(value)
}

fn parse_format(input: &str, format: &str) -> Option<ParsedPieces> {
    let chars: Vec<char> = input.chars().collect();
    let mut pos = 0usize;
    let mut pieces = ParsedPieces {
        year: None,
        month: None,
        day: None,
        hour: None,
        hour12: None,
        minute: None,
        second: None,
        microsecond: 0,
    };
    let format_chars: Vec<char> = format.chars().collect();
    let mut index = 0usize;
    while index < format_chars.len() {
        let current = format_chars[index];
        if current != '%' {
            if pos >= chars.len() || chars[pos] != current {
                return None;
            }
            pos += 1;
            index += 1;
            continue;
        }
        index += 1;
        let directive = *format_chars.get(index)?;
        index += 1;
        match directive {
            'Y' => pieces.year = Some(take_digits(&chars, &mut pos, 4)? as i32),
            'y' => {
                let year = take_digits(&chars, &mut pos, 2)?;
                pieces.year = Some(if year <= 68 {
                    2000 + year as i32
                } else {
                    1900 + year as i32
                });
            }
            'm' => pieces.month = Some(parse_two_or_one(&chars, &mut pos, 1, 12)?),
            'd' => pieces.day = Some(parse_two_or_one(&chars, &mut pos, 1, 31)?),
            'H' => pieces.hour = Some(parse_two_or_one(&chars, &mut pos, 0, 23)?),
            'I' => pieces.hour12 = Some(parse_two_or_one(&chars, &mut pos, 1, 12)?),
            'M' => pieces.minute = Some(parse_two_or_one(&chars, &mut pos, 0, 59)?),
            'S' => pieces.second = Some(parse_two_or_one(&chars, &mut pos, 0, 59)?),
            'f' => pieces.microsecond = parse_fraction(&chars, &mut pos)?,
            'z' => {
                if pos >= chars.len() || chars[pos] != '+' {
                    return None;
                }
                pos += 1;
                take_digits(&chars, &mut pos, 4)?;
            }
            _ => return None,
        }
    }
    if pos != chars.len() {
        return None;
    }
    Some(pieces)
}

struct ParsedDateTime {
    date_time: NaiveDateTime,
}

fn build_parsed(pieces: ParsedPieces) -> Option<ParsedDateTime> {
    let date = NaiveDate::from_ymd_opt(
        pieces.year.unwrap_or(1900),
        pieces.month.unwrap_or(1),
        pieces.day.unwrap_or(1),
    )?;
    let hour = pieces.hour.or(pieces.hour12).unwrap_or(0);
    let time = NaiveTime::from_hms_micro_opt(
        hour,
        pieces.minute.unwrap_or(0),
        pieces.second.unwrap_or(0),
        pieces.microsecond,
    )?;
    Some(ParsedDateTime {
        date_time: NaiveDateTime::new(date, time),
    })
}

fn parse_date_time(input: &str, format: &str) -> Option<ParsedDateTime> {
    let pieces = parse_format(input, format)?;
    build_parsed(pieces)
}

fn parse_time(input: &str, format: &str) -> Option<NaiveTime> {
    let pieces = parse_format(input, format)?;
    let hour = pieces.hour.or(pieces.hour12).unwrap_or(0);
    NaiveTime::from_hms_micro_opt(
        hour,
        pieces.minute.unwrap_or(0),
        pieces.second.unwrap_or(0),
        pieces.microsecond,
    )
}

pub fn try_to_format_time(might_be_time: &str, time_format: &str) -> (bool, Option<NaiveTime>) {
    match parse_time(might_be_time, time_format) {
        Some(time) => (true, Some(time)),
        None => (false, None),
    }
}

pub fn is_time(value: Option<&str>, formats: &[String]) -> (bool, Option<NaiveTime>) {
    let Some(value) = value else {
        return (false, None);
    };
    let tidy = tidy_digits(value);
    let count = tidy.chars().count();
    for format in formats {
        if format.chars().count() != count {
            continue;
        }
        let (parsed, time) = try_to_format_time(&tidy, format);
        if parsed {
            return (true, time);
        }
    }
    (false, None)
}

pub fn try_to_time(value: &ExpressionValue, formats: &[String]) -> Option<NaiveTime> {
    match value {
        ExpressionValue::Time(time) => Some(*time),
        ExpressionValue::String(text) => {
            let (parsed, time) = is_time(Some(text), formats);
            if parsed { time } else { None }
        }
        _ => None,
    }
}

pub fn try_to_format_date(might_be_date: &str, date_format: &str) -> (bool, Option<NaiveDateTime>) {
    match parse_date_time(might_be_date, date_format) {
        Some(parsed) => (true, Some(parsed.date_time)),
        None => (false, None),
    }
}

pub fn is_date_plus_format(
    value: Option<&str>,
    formats: &[String],
) -> (bool, Option<NaiveDateTime>, Option<String>) {
    let Some(value) = value else {
        return (false, None, None);
    };
    let tidy = tidy_digits(value);
    let count = tidy.chars().count();
    for format in formats {
        if !is_suitable_format(count, format) {
            continue;
        }
        if let Some(parsed) = parse_date_time(&tidy, format) {
            return (true, Some(parsed.date_time), Some(format.clone()));
        }
    }
    (false, None, None)
}

pub fn is_date(value: Option<&str>, formats: &[String]) -> (bool, Option<NaiveDateTime>) {
    let (parsed, date, _) = is_date_plus_format(value, formats);
    (parsed, date)
}

pub fn is_datetime(value: Option<&str>, formats: &[String]) -> (bool, Option<NaiveDateTime>) {
    is_date(value, formats)
}

fn naive_local_from_timestamp_secs(secs: i64) -> Option<NaiveDateTime> {
    let utc = chrono::DateTime::from_timestamp(secs, 0)?;
    Some(utc.with_timezone(&Local).naive_local())
}

fn naive_local_from_timestamp_float(secs: f64) -> Option<NaiveDateTime> {
    let whole = secs.floor();
    let nanos = ((secs - whole) * 1_000_000.0).round() as u32;
    let utc = chrono::DateTime::from_timestamp(whole as i64, nanos * 1_000)?;
    Some(utc.with_timezone(&Local).naive_local())
}

pub fn try_to_date(
    value: &ExpressionValue,
    formats: &[String],
    allow_timestamp: bool,
) -> Option<NaiveDateTime> {
    match value {
        ExpressionValue::Null => None,
        ExpressionValue::Date(date) => Some(truncate_date(*date)),
        ExpressionValue::DateTime(datetime) => Some(*datetime),
        ExpressionValue::Int(secs) if allow_timestamp => {
            naive_local_from_timestamp_secs(*secs)
        }
        ExpressionValue::Float(secs) if allow_timestamp => {
            naive_local_from_timestamp_float(*secs)
        }
        ExpressionValue::Decimal(decimal) if allow_timestamp => {
            decimal.to_f64().and_then(naive_local_from_timestamp_float)
        }
        ExpressionValue::String(text) => {
            let (parsed, date) = is_date(Some(text), formats);
            if parsed { date } else { None }
        }
        _ => None,
    }
}

const DATE_FORMAT_MAPPING: &[(char, &str)] = &[
    ('Y', "%Y"),
    ('y', "%y"),
    ('M', "%m"),
    ('D', "%d"),
    ('h', "%H"),
    ('H', "%I"),
    ('m', "%M"),
    ('s', "%S"),
    ('W', "%A"),
    ('w', "%a"),
    ('B', "%B"),
    ('b', "%b"),
    ('p', "%p"),
];

pub fn translate_date_format_to_memory(date_format: &str) -> String {
    let mut result = String::with_capacity(date_format.len());
    for ch in date_format.chars() {
        match DATE_FORMAT_MAPPING.iter().find(|(key, _)| *key == ch) {
            Some((_, mapped)) => result.push_str(mapped),
            None => result.push(ch),
        }
    }
    result
}

pub fn get_year(date: NaiveDate) -> i32 {
    date.year()
}

pub fn get_month(date: NaiveDate) -> i64 {
    i64::from(date.month())
}

pub fn get_half_year(date: NaiveDate) -> i64 {
    if get_month(date) <= 6 {
        DateTimeConstants::HALF_YEAR_FIRST
    } else {
        DateTimeConstants::HALF_YEAR_SECOND
    }
}

pub fn get_quarter(date: NaiveDate) -> i64 {
    let month = get_month(date);
    if month <= 3 {
        DateTimeConstants::QUARTER_FIRST
    } else if month <= 6 {
        DateTimeConstants::QUARTER_SECOND
    } else if month <= 9 {
        DateTimeConstants::QUARTER_THIRD
    } else {
        DateTimeConstants::QUARTER_FOURTH
    }
}

pub fn get_day_of_month(date: NaiveDate) -> u32 {
    date.day()
}

pub fn get_day_of_week(date: NaiveDate) -> i64 {
    i64::from(date.weekday().number_from_monday() % 7 + 1)
}

pub fn get_week_of_year(date: NaiveDate) -> i64 {
    let first_day = NaiveDate::from_ymd_opt(date.year(), 1, 1).expect("valid year");
    let first_weekday = get_day_of_week(first_day);
    let days_to_first_sunday = (8 - first_weekday) % 7;
    let ordinal0 = i64::from(date.ordinal0());
    if ordinal0 < days_to_first_sunday {
        DateTimeConstants::WEEK_OF_YEAR_FIRST_SHORT
    } else {
        (ordinal0 - days_to_first_sunday) / 7 + 1
    }
}

pub fn get_week_of_month(date: NaiveDate) -> i64 {
    let first_day = NaiveDate::from_ymd_opt(date.year(), date.month(), 1).expect("valid month");
    let first_day_week = get_week_of_year(first_day);
    let week_of_year = get_week_of_year(date);
    if first_day_week == week_of_year {
        if get_day_of_week(first_day) == DateTimeConstants::SUNDAY {
            DateTimeConstants::WEEK_OF_MONTH_FIRST
        } else {
            DateTimeConstants::WEEK_OF_MONTH_FIRST_SHORT
        }
    } else if get_day_of_week(first_day) == DateTimeConstants::SUNDAY {
        week_of_year - first_day_week + 1
    } else {
        week_of_year - first_day_week
    }
}

pub fn to_yesterday(process_date: NaiveDate) -> NaiveDate {
    process_date
        .checked_sub_signed(Duration::days(1))
        .expect("date within supported range")
}

pub fn to_previous_week(process_date: NaiveDate) -> NaiveDate {
    let weekday = i64::from(process_date.weekday().number_from_monday());
    process_date
        .checked_sub_signed(Duration::days(weekday % 7 + 7))
        .expect("date within supported range")
}

pub fn to_previous_month(process_date: NaiveDate) -> NaiveDate {
    let first_day = NaiveDate::from_ymd_opt(process_date.year(), process_date.month(), 1)
        .expect("valid month");
    let previous_last = first_day
        .checked_sub_signed(Duration::days(1))
        .expect("date within supported range");
    NaiveDate::from_ymd_opt(previous_last.year(), previous_last.month(), 1)
        .expect("valid month")
}

fn try_to_move_date(
    to_year: i64,
    to_month: i64,
    to_day: i64,
) -> Result<NaiveDate, DateTimeError> {
    let year = i32::try_from(to_year).map_err(|_| DateTimeError::InvalidDate)?;
    let month = u32::try_from(to_month).map_err(|_| DateTimeError::InvalidDate)?;
    let first = NaiveDate::from_ymd_opt(year, month, 1).ok_or(DateTimeError::InvalidDate)?;
    let last = i64::from(last_day_of_month(first));
    let day = to_day.min(last);
    let day = u32::try_from(day).map_err(|_| DateTimeError::InvalidDate)?;
    NaiveDate::from_ymd_opt(year, month, day).ok_or(DateTimeError::InvalidDate)
}

fn unsupported_type(move_type: &str) -> DateTimeError {
    DateTimeError::UnsupportedMoveType(move_type.to_string())
}

pub fn move_year(date: NaiveDate, move_type: &str, value: i64) -> Result<NaiveDate, DateTimeError> {
    let current_year = i64::from(date.year());
    let target_year = match move_type {
        "" => value,
        "+" => current_year + value,
        "-" => current_year - value,
        _ => return Err(unsupported_type(move_type)),
    };
    try_to_move_date(
        target_year,
        i64::from(date.month()),
        i64::from(date.day()),
    )
}

pub fn move_month(
    date: NaiveDate,
    move_type: &str,
    value: i64,
) -> Result<NaiveDate, DateTimeError> {
    let current_year = i64::from(date.year());
    let current_month = i64::from(date.month());
    let day = i64::from(date.day());
    match move_type {
        "" => {
            let target_month = value.clamp(1, 12);
            try_to_move_date(current_year, target_month, day)
        }
        "+" => {
            let year_delta = value / 12;
            let month_delta = value.rem_euclid(12);
            if month_delta + current_month > 12 {
                try_to_move_date(
                    current_year + year_delta + 1,
                    current_month + month_delta - 12,
                    day,
                )
            } else {
                try_to_move_date(
                    current_year + year_delta,
                    current_month + month_delta,
                    day,
                )
            }
        }
        "-" => {
            let year_delta = value / 12;
            let month_delta = value.rem_euclid(12);
            if current_month - month_delta < 1 {
                try_to_move_date(
                    current_year - year_delta - 1,
                    current_month - month_delta + 12,
                    day,
                )
            } else {
                try_to_move_date(
                    current_year - year_delta,
                    current_month - month_delta,
                    day,
                )
            }
        }
        _ => Err(unsupported_type(move_type)),
    }
}

pub fn move_day_of_month(
    date: NaiveDate,
    move_type: &str,
    value: i64,
) -> Result<NaiveDate, DateTimeError> {
    if value == 99 {
        let month = date.month();
        if matches!(month, 1 | 3 | 5 | 7 | 8 | 10 | 12) {
            return NaiveDate::from_ymd_opt(date.year(), month, 31)
                .ok_or(DateTimeError::InvalidDate);
        }
        if matches!(month, 4 | 6 | 9 | 11) {
            return NaiveDate::from_ymd_opt(date.year(), month, 30)
                .ok_or(DateTimeError::InvalidDate);
        }
        return try_to_move_date(
            i64::from(date.year()),
            i64::from(month),
            29,
        );
    }
    match move_type {
        "" => {
            let target_day = value.max(1);
            try_to_move_date(
                i64::from(date.year()),
                i64::from(date.month()),
                target_day,
            )
        }
        "+" => {
            let delta = Duration::try_days(value).ok_or(DateTimeError::InvalidDate)?;
            date.checked_add_signed(delta).ok_or(DateTimeError::InvalidDate)
        }
        "-" => {
            let delta = Duration::try_days(value).ok_or(DateTimeError::InvalidDate)?;
            date.checked_sub_signed(delta).ok_or(DateTimeError::InvalidDate)
        }
        _ => Err(unsupported_type(move_type)),
    }
}

fn replace_time(
    base: NaiveTime,
    hour: u32,
    minute: u32,
    second: u32,
) -> Result<NaiveTime, DateTimeError> {
    if hour > 23 || minute > 59 || second > 59 {
        return Err(DateTimeError::InvalidDate);
    }
    NaiveTime::from_hms_nano_opt(hour, minute, second, base.nanosecond())
        .ok_or(DateTimeError::InvalidDate)
}

pub fn move_hour_time(
    time: NaiveTime,
    move_type: &str,
    value: i64,
) -> Result<NaiveTime, DateTimeError> {
    match move_type {
        "" => {
            let hour = value.clamp(0, 23) as u32;
            replace_time(time, hour, time.minute(), time.second())
        }
        "+" => {
            let hour = (i64::from(time.hour()) + value).rem_euclid(24) as u32;
            replace_time(time, hour, time.minute(), time.second())
        }
        "-" => {
            let hour = (i64::from(time.hour()) - value.rem_euclid(24) + 24).rem_euclid(24) as u32;
            replace_time(time, hour, time.minute(), time.second())
        }
        _ => Err(unsupported_type(move_type)),
    }
}

pub fn move_hour_datetime(
    datetime: NaiveDateTime,
    move_type: &str,
    value: i64,
) -> Result<NaiveDateTime, DateTimeError> {
    match move_type {
        "" => {
            let hour = value.clamp(0, 23) as u32;
            let new_time = replace_time(
                datetime.time(),
                hour,
                datetime.time().minute(),
                datetime.time().second(),
            )
            .expect("clamped hour is valid");
            Ok(NaiveDateTime::new(datetime.date(), new_time))
        }
        "+" => {
            let delta = Duration::try_hours(value).ok_or(DateTimeError::InvalidDate)?;
            datetime.checked_add_signed(delta).ok_or(DateTimeError::InvalidDate)
        }
        "-" => {
            let delta = Duration::try_hours(value).ok_or(DateTimeError::InvalidDate)?;
            datetime.checked_sub_signed(delta).ok_or(DateTimeError::InvalidDate)
        }
        _ => Err(unsupported_type(move_type)),
    }
}

fn python_div_rem(value: i64, divisor: i64) -> (i64, i64) {
    (value / divisor, value.rem_euclid(divisor))
}

pub fn move_minute_time(
    time: NaiveTime,
    move_type: &str,
    value: i64,
) -> Result<NaiveTime, DateTimeError> {
    match move_type {
        "" => {
            let minute = value.clamp(0, 59) as u32;
            replace_time(time, time.hour(), minute, time.second())
        }
        "+" => {
            let (hour, minute) = python_div_rem(value, 60);
            let total_minute = i64::from(time.minute()) + minute;
            if total_minute >= 60 {
                let new_hour = (i64::from(time.hour()) + hour + 1).rem_euclid(24) as u32;
                replace_time(time, new_hour, (total_minute - 60) as u32, time.second())
            } else {
                let new_hour = (i64::from(time.hour()) + hour).rem_euclid(24) as u32;
                replace_time(time, new_hour, total_minute as u32, time.second())
            }
        }
        "-" => {
            let (hour, minute) = python_div_rem(value, 60);
            let hour_mod = hour.rem_euclid(24);
            if i64::from(time.minute()) - minute < 0 {
                let new_hour =
                    (i64::from(time.hour()) - hour_mod - 1 + 24).rem_euclid(24) as u32;
                let new_minute = (i64::from(time.minute()) - minute + 60) as u32;
                replace_time(time, new_hour, new_minute, time.second())
            } else {
                let new_hour =
                    (i64::from(time.hour()) - hour_mod + 24).rem_euclid(24) as u32;
                let new_minute = (i64::from(time.minute()) - minute) as u32;
                replace_time(time, new_hour, new_minute, time.second())
            }
        }
        _ => Err(unsupported_type(move_type)),
    }
}

pub fn move_minute_datetime(
    datetime: NaiveDateTime,
    move_type: &str,
    value: i64,
) -> Result<NaiveDateTime, DateTimeError> {
    match move_type {
        "" => {
            let minute = value.clamp(0, 59) as u32;
            let new_time = replace_time(
                datetime.time(),
                datetime.time().hour(),
                minute,
                datetime.time().second(),
            )
            .expect("clamped minute is valid");
            Ok(NaiveDateTime::new(datetime.date(), new_time))
        }
        "+" => {
            let delta = Duration::try_minutes(value).ok_or(DateTimeError::InvalidDate)?;
            datetime.checked_add_signed(delta).ok_or(DateTimeError::InvalidDate)
        }
        "-" => {
            let delta = Duration::try_minutes(value).ok_or(DateTimeError::InvalidDate)?;
            datetime.checked_sub_signed(delta).ok_or(DateTimeError::InvalidDate)
        }
        _ => Err(unsupported_type(move_type)),
    }
}

pub fn move_second_time(
    time: NaiveTime,
    move_type: &str,
    value: i64,
) -> Result<NaiveTime, DateTimeError> {
    match move_type {
        "" => {
            let second = value.clamp(0, 59) as u32;
            replace_time(time, time.hour(), time.minute(), second)
        }
        "+" => {
            let (mut hour, remainder) = python_div_rem(value, 3600);
            let mut minute = remainder / 60;
            let mut second = value.rem_euclid(60);
            if i64::from(time.second()) + second >= 60 {
                second -= 60;
                minute += 1;
            }
            if i64::from(time.minute()) + minute >= 60 {
                minute -= 60;
                hour += 1;
            }
            let new_hour = (i64::from(time.hour()) + hour).rem_euclid(24) as u32;
            replace_time(
                time,
                new_hour,
                (i64::from(time.minute()) + minute) as u32,
                (i64::from(time.second()) + second) as u32,
            )
        }
        "-" => {
            let (mut hour, remainder) = python_div_rem(value, 3600);
            let mut minute = remainder / 60;
            let mut second = value.rem_euclid(60);
            if i64::from(time.second()) - second < 0 {
                second -= 60;
                minute += 1;
            }
            if i64::from(time.minute()) - minute < 0 {
                minute -= 60;
                hour += 1;
            }
            let new_hour = (i64::from(time.hour()) - hour + 24).rem_euclid(24) as u32;
            let new_minute = (i64::from(time.minute()) - minute) as u32;
            let new_second = (i64::from(time.second()) - second) as u32;
            replace_time(time, new_hour, new_minute, new_second)
        }
        _ => Err(unsupported_type(move_type)),
    }
}

pub fn move_second_datetime(
    datetime: NaiveDateTime,
    move_type: &str,
    value: i64,
) -> Result<NaiveDateTime, DateTimeError> {
    match move_type {
        "" => {
            let second = value.clamp(0, 59) as u32;
            let new_time = replace_time(
                datetime.time(),
                datetime.time().hour(),
                datetime.time().minute(),
                second,
            )
            .expect("clamped second is valid");
            Ok(NaiveDateTime::new(datetime.date(), new_time))
        }
        "+" => {
            let delta = Duration::try_seconds(value).ok_or(DateTimeError::InvalidDate)?;
            datetime.checked_add_signed(delta).ok_or(DateTimeError::InvalidDate)
        }
        "-" => {
            let delta = Duration::try_seconds(value).ok_or(DateTimeError::InvalidDate)?;
            datetime.checked_sub_signed(delta).ok_or(DateTimeError::InvalidDate)
        }
        _ => Err(unsupported_type(move_type)),
    }
}

fn parse_move_value(text: &str) -> Option<i64> {
    let decimal = parse_decimal(text)?;
    decimal.to_i64()
}

fn move_date_parts(
    date: NaiveDate,
    location: &str,
    move_type: &str,
    value: i64,
) -> Result<NaiveDate, DateTimeError> {
    match location {
        "Y" => move_year(date, move_type, value),
        "M" => move_month(date, move_type, value),
        "D" => move_day_of_month(date, move_type, value),
        "h" | "m" | "s" => Ok(date),
        _ => Err(DateTimeError::UnsupportedMoveCommand(format!(
            "('{location}', '{move_type}', '{value}')"
        ))),
    }
}

pub fn move_date_or_time(
    value: &ExpressionValue,
    movement: &(String, String, String),
) -> Result<ExpressionValue, DateTimeError> {
    let Some(amount) = parse_move_value(&movement.2) else {
        return Err(format_move_error(&movement.0, &movement.1, &movement.2));
    };
    let location = movement.0.as_str();
    let move_type = movement.1.as_str();
    match value {
        ExpressionValue::Date(date) => Ok(ExpressionValue::Date(move_date_parts(
            *date, location, move_type, amount,
        )?)),
        ExpressionValue::DateTime(datetime) => match location {
            "Y" | "M" | "D" => {
                let date = move_date_parts(datetime.date(), location, move_type, amount)?;
                Ok(ExpressionValue::DateTime(NaiveDateTime::new(
                    date,
                    datetime.time(),
                )))
            }
            "h" => Ok(ExpressionValue::DateTime(move_hour_datetime(
                *datetime, move_type, amount,
            )?)),
            "m" => Ok(ExpressionValue::DateTime(move_minute_datetime(
                *datetime, move_type, amount,
            )?)),
            "s" => Ok(ExpressionValue::DateTime(move_second_datetime(
                *datetime, move_type, amount,
            )?)),
            _ => Err(DateTimeError::UnsupportedMoveCommand(format!(
                "('{location}', '{move_type}', '{amount}')"
            ))),
        },
        ExpressionValue::Time(time) => match location {
            "h" => Ok(ExpressionValue::Time(move_hour_time(
                *time, move_type, amount,
            )?)),
            "m" => Ok(ExpressionValue::Time(move_minute_time(
                *time, move_type, amount,
            )?)),
            "s" => Ok(ExpressionValue::Time(move_second_time(
                *time, move_type, amount,
            )?)),
            "Y" | "M" | "D" => Ok(ExpressionValue::Time(*time)),
            _ => Err(DateTimeError::UnsupportedMoveCommand(format!(
                "('{location}', '{move_type}', '{amount}')"
            ))),
        },
        other => {
            if !matches!(location, "Y" | "M" | "D" | "h" | "m" | "s") {
                return Err(DateTimeError::UnsupportedMoveCommand(format!(
                    "('{location}', '{move_type}', '{amount}')"
                )));
            }
            Ok(other.clone())
        }
    }
}

pub fn move_date(
    date: NaiveDate,
    movements: &[(String, String, String)],
) -> Result<NaiveDate, DateTimeError> {
    let mut current = date;
    for movement in movements {
        let Some(amount) = parse_move_value(&movement.2) else {
            return Err(format_move_error(&movement.0, &movement.1, &movement.2));
        };
        current = move_date_parts(current, &movement.0, &movement.1, amount)?;
    }
    Ok(current)
}

pub fn date_might_with_prefix(prefix: &str, value: &ExpressionValue) -> ExpressionValue {
    if prefix.is_empty() {
        return value.clone();
    }
    match value {
        ExpressionValue::Date(date) => {
            ExpressionValue::String(format!("{prefix}{}", date.format("%Y-%m-%d")))
        }
        ExpressionValue::DateTime(datetime) => {
            ExpressionValue::String(format!("{prefix}{}", datetime.format("%Y-%m-%d %H:%M:%S")))
        }
        ExpressionValue::Time(time) => {
            ExpressionValue::String(format!("{prefix}{}", time.format("%H:%M:%S")))
        }
        other => ExpressionValue::String(format!("{prefix}{other}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bigdecimal::BigDecimal;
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

    fn formats(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    fn all_date_formats() -> Vec<String> {
        formats(&[
            "%Y%m%d%H%M%S%f",
            "%d%m%Y%H%M%S%f",
            "%m%d%Y%H%M%S%f",
            "%Y%m%d%H%M%S",
            "%d%m%Y%H%M%S",
            "%m%d%Y%H%M%S",
            "%Y%m%d%H%M",
            "%d%m%Y%H%M",
            "%m%d%Y%H%M",
            "%Y%m%d",
            "%d%m%Y",
            "%m%d%Y",
        ])
    }

    fn time_formats() -> Vec<String> {
        formats(&["%H%M%S", "%H%M"])
    }

    #[test]
    fn constants_and_current_time_cover_basics() {
        assert_eq!(DateTimeConstants::HALF_YEAR_FIRST, 1);
        assert_eq!(DateTimeConstants::HALF_YEAR_SECOND, 2);
        assert_eq!(DateTimeConstants::QUARTER_FOURTH, 4);
        assert_eq!(DateTimeConstants::WEEK_OF_YEAR_LAST, 53);
        assert_eq!(DateTimeConstants::WEEK_OF_MONTH_LAST, 5);
        assert_eq!(DateTimeConstants::SUNDAY, 1);
        assert_eq!(DateTimeConstants::SATURDAY, 7);
        assert_eq!(DateTimeConstants::AM, 1);
        assert_eq!(DateTimeConstants::PM, 2);
        let now = get_current_time_in_seconds();
        assert_eq!(now.nanosecond(), 0);
    }

    #[test]
    fn decimal_encoding_matches_datetime_encoder_rules() {
        assert_eq!(
            decimal_to_json_value(&BigDecimal::from_str("12").unwrap()),
            JsonValue::from(12)
        );
        assert_eq!(
            decimal_to_json_value(&BigDecimal::from_str("12.5").unwrap()),
            JsonValue::from(12.5)
        );
        assert_eq!(
            decimal_to_json_value(&BigDecimal::from_str("1000000000000000").unwrap()),
            JsonValue::String("1000000000000000".to_string())
        );
        assert_eq!(
            decimal_to_json_value(&BigDecimal::from_str("1000000000000000.5").unwrap()),
            JsonValue::String("1000000000000000.5".to_string())
        );
        assert_eq!(
            decimal_to_json_value(&BigDecimal::from_str("100000000000000000000").unwrap()),
            JsonValue::String("100000000000000000000".to_string())
        );
        assert_eq!(
            decimal_to_json_value(&BigDecimal::from_str("-999999999999999").unwrap()),
            JsonValue::from(-999999999999999i64)
        );
    }

    #[test]
    fn truncate_and_instance_checks_cover_values() {
        let date = d(2026, 2, 15);
        let datetime = dt(2026, 2, 15, 10, 20, 30);
        assert_eq!(truncate_date(date), dt(2026, 2, 15, 0, 0, 0));
        assert_eq!(truncate_datetime(datetime), dt(2026, 2, 15, 0, 0, 0));
        assert_eq!(
            truncate_time(&ExpressionValue::Date(date)),
            Some(dt(2026, 2, 15, 0, 0, 0))
        );
        assert_eq!(
            truncate_time(&ExpressionValue::DateTime(datetime)),
            Some(dt(2026, 2, 15, 0, 0, 0))
        );
        assert_eq!(truncate_time(&ExpressionValue::Time(t(1, 2, 3))), None);

        assert!(is_date_or_time_instance(&ExpressionValue::Date(date)));
        assert!(is_date_or_time_instance(&ExpressionValue::DateTime(datetime)));
        assert!(is_date_or_time_instance(&ExpressionValue::Time(t(1, 2, 3))));
        assert!(!is_date_or_time_instance(&ExpressionValue::String("x".into())));
        assert!(!is_date_or_time_instance(&ExpressionValue::Null));
    }

    #[test]
    fn last_day_and_to_last_day_cover_months_and_year_end() {
        assert_eq!(last_day_of_month(d(2026, 1, 15)), 31);
        assert_eq!(last_day_of_month(d(2024, 2, 1)), 29);
        assert_eq!(last_day_of_month(d(2025, 2, 1)), 28);
        assert_eq!(last_day_of_month(d(2026, 4, 30)), 30);
        assert_eq!(last_day_of_month(d(2026, 12, 1)), 31);
        assert_eq!(to_last_day_of_month(d(2026, 2, 3)), d(2026, 2, 28));
        assert_eq!(to_last_day_of_month(d(2024, 2, 3)), d(2024, 2, 29));
    }

    #[test]
    fn year_diff_matches_upstream_cases() {
        assert_eq!(year_diff(d(2026, 5, 1), d(2025, 1, 1)), 1);
        assert_eq!(year_diff(d(2026, 5, 1), d(2025, 5, 2)), 0);
        assert_eq!(year_diff(d(2026, 5, 2), d(2025, 5, 2)), 1);
        assert_eq!(year_diff(d(2025, 2, 28), d(2024, 2, 29)), 1);
        assert_eq!(year_diff(d(2024, 2, 29), d(2023, 2, 28)), 1);
        assert_eq!(year_diff(d(2026, 6, 1), d(2025, 5, 1)), 1);
        assert_eq!(year_diff(d(2026, 4, 1), d(2025, 5, 1)), 0);
        assert_eq!(year_diff(d(2025, 5, 2), d(2026, 5, 1)), 0);
        assert_eq!(year_diff(d(2025, 5, 1), d(2026, 5, 1)), -1);
        assert_eq!(year_diff(d(2025, 2, 28), d(2026, 2, 27)), 0);
        assert_eq!(year_diff(d(2025, 2, 20), d(2026, 2, 28)), -1);
        assert_eq!(year_diff(d(2025, 6, 1), d(2026, 5, 1)), 0);
        assert_eq!(year_diff(d(2025, 4, 1), d(2026, 5, 1)), -1);
        assert_eq!(year_diff(d(2024, 2, 29), d(2025, 2, 28)), -1);
        assert_eq!(year_diff(d(2025, 5, 1), d(2025, 1, 1)), 0);
    }

    #[test]
    fn month_diff_matches_upstream_cases() {
        assert_eq!(month_diff(d(2026, 5, 1), d(2026, 5, 2)), 0);
        assert_eq!(month_diff(d(2026, 5, 2), d(2026, 3, 2)), 2);
        assert_eq!(month_diff(d(2026, 5, 1), d(2026, 3, 2)), 1);
        assert_eq!(month_diff(d(2026, 2, 28), d(2026, 1, 30)), 1);
        assert_eq!(month_diff(d(2026, 2, 28), d(2026, 1, 28)), 1);
        assert_eq!(month_diff(d(2026, 2, 27), d(2026, 1, 28)), 0);
        assert_eq!(month_diff(d(2026, 2, 3), d(2026, 4, 1)), -1);
        assert_eq!(month_diff(d(2026, 4, 30), d(2026, 2, 28)), 2);
        assert_eq!(month_diff(d(2026, 4, 29), d(2026, 2, 28)), 2);
        assert_eq!(month_diff(d(2026, 1, 10), d(2026, 3, 10)), -2);
        assert_eq!(month_diff(d(2026, 1, 10), d(2026, 3, 20)), -2);

        assert_eq!(month_diff(d(2027, 2, 28), d(2026, 1, 30)), 13);
        assert_eq!(month_diff(d(2027, 2, 28), d(2026, 1, 28)), 13);
        assert_eq!(month_diff(d(2027, 2, 27), d(2026, 1, 28)), 14);
        assert_eq!(month_diff(d(2027, 1, 2), d(2026, 3, 1)), 10);
        assert_eq!(month_diff(d(2027, 1, 1), d(2026, 12, 2)), 2);

        assert_eq!(month_diff(d(2025, 2, 10), d(2026, 4, 9)), 13);
        assert_eq!(month_diff(d(2025, 2, 28), d(2026, 1, 28)), 11);
        assert_eq!(month_diff(d(2025, 2, 28), d(2026, 1, 30)), 11);
        assert_eq!(month_diff(d(2025, 1, 30), d(2026, 3, 30)), 14);
    }

    #[test]
    fn suitable_format_and_parsing_cover_length_rules() {
        assert!(is_suitable_format(14, "%Y%m%d%H%M%S"));
        assert!(!is_suitable_format(13, "%Y%m%d%H%M%S"));
        assert!(is_suitable_format(16, "%Y%m%d%H%M%S%f"));
        assert!(!is_suitable_format(16, "%Y%m%d%H%M%S"));
        assert!(is_suitable_format(12, "%Y%m%d%H%M"));
        assert!(!is_suitable_format(9, "%Y%m%d"));

        let date_formats = all_date_formats();
        assert_eq!(
            is_date(Some("20260102103045"), &date_formats),
            (true, Some(dt(2026, 1, 2, 10, 30, 45)))
        );
        assert_eq!(
            is_date(Some("2026-01-02 10:30:45"), &date_formats),
            (true, Some(dt(2026, 1, 2, 10, 30, 45)))
        );
        assert_eq!(
            is_date(Some("02012026103045"), &date_formats),
            (true, Some(dt(2026, 1, 2, 10, 30, 45)))
        );
        assert_eq!(
            is_date(Some("01022026103045"), &date_formats),
            (true, Some(dt(2026, 2, 1, 10, 30, 45)))
        );
        assert_eq!(
            is_date(Some("202601021030"), &date_formats),
            (true, Some(dt(2026, 1, 2, 10, 30, 0)))
        );
        assert_eq!(
            is_date(Some("20260102"), &date_formats),
            (true, Some(dt(2026, 1, 2, 0, 0, 0)))
        );
        assert_eq!(
            is_date(Some("20260102103045123"), &date_formats),
            (true, Some(d(2026, 1, 2).and_hms_micro_opt(10, 30, 45, 123000).unwrap()))
        );
        let (parsed, value, format) = is_date_plus_format(Some("20260102"), &date_formats);
        assert!(parsed);
        assert_eq!(value, Some(dt(2026, 1, 2, 0, 0, 0)));
        assert_eq!(format.as_deref(), Some("%Y%m%d"));
        assert_eq!(is_date(Some("bad"), &date_formats), (false, None));
        assert_eq!(is_datetime(Some("20260102"), &date_formats), (true, Some(dt(2026, 1, 2, 0, 0, 0))));
        assert_eq!(is_date(None, &date_formats), (false, None));
        assert_eq!(is_date_plus_format(None, &date_formats), (false, None, None));

        // Two-digit year pivot, single-digit fallback, failure paths and literals.
        let pivot_formats = formats(&["%y%m%d"]);
        assert_eq!(
            is_date(Some("680101"), &pivot_formats),
            (true, Some(dt(2068, 1, 1, 0, 0, 0)))
        );
        assert_eq!(
            is_date(Some("690101"), &pivot_formats),
            (true, Some(dt(1969, 1, 1, 0, 0, 0)))
        );
        let single_formats = formats(&["%Y%m%d"]);
        assert_eq!(is_date(Some("2026115"), &single_formats), (false, None));
        let literal_formats = formats(&["%Y-%m-%d"]);
        assert_eq!(is_date(Some("2026-01-02"), &literal_formats), (false, None));
        assert_eq!(is_date(Some("202601021030451234567"), &date_formats), (false, None));
        assert_eq!(is_date(Some("20261302"), &formats(&["%Y%m%d"])), (false, None));
        assert_eq!(is_date(Some("20260230"), &formats(&["%Y%m%d"])), (false, None));
        assert_eq!(is_date(Some("2026010"), &formats(&["%Y%m%d"])), (false, None));
        assert_eq!(is_date(Some("20260"), &formats(&["%Y%m%d"])), (false, None));
        assert_eq!(is_date(Some("2026010x"), &formats(&["%Y%m%d"])), (false, None));
        assert_eq!(
            is_date(Some("20260102x"), &formats(&["%Y%m%d"])),
            (true, Some(dt(2026, 1, 2, 0, 0, 0)))
        );
        let bad_format = formats(&["%Q%m%d"]);
        assert_eq!(is_date(Some("20260102"), &bad_format), (false, None));
        let trailing_format = formats(&["%Y%m%z"]);
        assert!(is_date(Some("202601+0800"), &trailing_format).0);
        assert!(!is_date(Some("2026010800"), &trailing_format).0);
        let fraction_zero = formats(&["%Y%m%d%H%M%S%f"]);
        assert!(!is_date(Some("20260102103045"), &fraction_zero).0);
        assert_eq!(
            is_date(Some("202601021030451"), &fraction_zero),
            (true, Some(d(2026, 1, 2).and_hms_micro_opt(10, 30, 45, 100000).unwrap()))
        );
        assert_eq!(
            is_date(Some("20260102103045123456"), &fraction_zero),
            (true, Some(d(2026, 1, 2).and_hms_micro_opt(10, 30, 45, 123456).unwrap()))
        );
        // Additional directive/default/literal coverage cases.
        assert_eq!(
            is_date(Some("2026"), &formats(&["%Y"])),
            (true, Some(dt(2026, 1, 1, 0, 0, 0)))
        );
        assert_eq!(
            is_date(Some("02"), &formats(&["%m"])),
            (true, Some(dt(1900, 2, 1, 0, 0, 0)))
        );
        assert_eq!(
            is_date(Some("02"), &formats(&["%d"])),
            (true, Some(dt(1900, 1, 2, 0, 0, 0)))
        );
        assert_eq!(
            is_date(Some("202026"), &formats(&["20%Y"])),
            (true, Some(dt(2026, 1, 1, 0, 0, 0)))
        );
        assert_eq!(is_date(Some("1"), &formats(&["%"])), (false, None));
        assert_eq!(is_date(Some("+123"), &formats(&["%Y"])), (false, None));
        assert_eq!(
            is_date(Some("0512"), &formats(&["%H%I"])),
            (true, Some(dt(1900, 1, 1, 5, 0, 0)))
        );
        assert_eq!(is_time(Some("90"), &formats(&["%M"])), (false, None));
        assert!(is_date(Some("123456"), &formats(&["%H%M%S"])).0);
    }

    #[test]
    fn time_parsing_and_try_helpers_cover_all_inputs() {
        let tf = time_formats();
        assert_eq!(is_time(Some("103045"), &tf), (true, Some(t(10, 30, 45))));
        assert_eq!(is_time(Some("10:30:45"), &tf), (true, Some(t(10, 30, 45))));
        assert_eq!(is_time(Some("1030"), &tf), (true, Some(t(10, 30, 0))));
        assert_eq!(is_time(Some("bad"), &tf), (false, None));
        assert_eq!(is_time(None, &tf), (false, None));
        assert_eq!(is_time(Some("999999"), &tf), (false, None));
        let (ok, parsed) = try_to_format_time("103045", "%H%M%S");
        assert!(ok);
        assert_eq!(parsed, Some(t(10, 30, 45)));
        assert_eq!(try_to_format_time("bad", "%H%M%S"), (false, None));

        assert_eq!(
            try_to_time(&ExpressionValue::Time(t(1, 2, 3)), &tf),
            Some(t(1, 2, 3))
        );
        assert_eq!(
            try_to_time(&ExpressionValue::String("1030".into()), &tf),
            Some(t(10, 30, 0))
        );
        assert_eq!(
            try_to_time(&ExpressionValue::String("bad".into()), &tf),
            None
        );
        assert_eq!(try_to_time(&ExpressionValue::Null, &tf), None);

        let df = all_date_formats();
        assert_eq!(try_to_date(&ExpressionValue::Null, &df, false), None);
        assert_eq!(
            try_to_date(&ExpressionValue::Date(d(2026, 1, 2)), &df, false),
            Some(dt(2026, 1, 2, 0, 0, 0))
        );
        assert_eq!(
            try_to_date(&ExpressionValue::DateTime(dt(2026, 1, 2, 3, 4, 5)), &df, false),
            Some(dt(2026, 1, 2, 3, 4, 5))
        );
        assert_eq!(
            try_to_date(&ExpressionValue::String("20260102".into()), &df, false),
            Some(dt(2026, 1, 2, 0, 0, 0))
        );
        assert_eq!(
            try_to_date(&ExpressionValue::String("bad".into()), &df, false),
            None
        );
        assert_eq!(try_to_date(&ExpressionValue::Int(0), &df, false), None);
        assert_eq!(try_to_date(&ExpressionValue::Float(0.0), &df, false), None);
        assert_eq!(
            try_to_date(&ExpressionValue::Decimal(BigDecimal::from(0)), &df, false),
            None
        );
        assert!(try_to_date(&ExpressionValue::Int(0), &df, true).is_some());
        assert!(try_to_date(&ExpressionValue::Float(0.5), &df, true).is_some());
        assert!(try_to_date(&ExpressionValue::Decimal(BigDecimal::from(1)), &df, true).is_some());
        assert_eq!(
            try_to_date(&ExpressionValue::Decimal(BigDecimal::from_str("1e400").unwrap()), &df, true),
            None
        );
        assert!(try_to_date(&ExpressionValue::Int(i64::MAX), &df, true).is_none());
        assert_eq!(try_to_date(&ExpressionValue::Bool(true), &df, true), None);
    }

    #[test]
    fn format_translation_and_field_getters() {
        assert_eq!(
            translate_date_format_to_memory("YMDhHms"),
            "%Y%m%d%H%I%M%S"
        );
        assert_eq!(
            translate_date_format_to_memory("WwBbp-"),
            "%A%a%B%b%p-"
        );
        assert_eq!(get_year(d(2026, 7, 1)), 2026);
        assert_eq!(get_month(d(2026, 7, 1)), 7);
        assert_eq!(get_half_year(d(2026, 6, 1)), 1);
        assert_eq!(get_half_year(d(2026, 7, 1)), 2);
        assert_eq!(get_quarter(d(2026, 1, 1)), 1);
        assert_eq!(get_quarter(d(2026, 4, 1)), 2);
        assert_eq!(get_quarter(d(2026, 7, 1)), 3);
        assert_eq!(get_quarter(d(2026, 10, 1)), 4);
        assert_eq!(get_day_of_month(d(2026, 1, 9)), 9);
        assert_eq!(get_day_of_week(d(2026, 1, 4)), 1); // Sunday
        assert_eq!(get_day_of_week(d(2026, 1, 5)), 2); // Monday
        assert_eq!(get_day_of_week(d(2026, 1, 10)), 7); // Saturday

        assert_eq!(get_week_of_year(d(2025, 12, 31)), 52);
        assert_eq!(get_week_of_year(d(2026, 1, 1)), 0);
        assert_eq!(get_week_of_year(d(2026, 1, 4)), 1);
        assert_eq!(get_week_of_year(d(2026, 1, 11)), 2);
        assert_eq!(get_week_of_month(d(2026, 1, 4)), 1);
        assert_eq!(get_week_of_month(d(2026, 1, 1)), 0);
        assert_eq!(get_week_of_month(d(2026, 2, 1)), 1);
        assert_eq!(get_week_of_month(d(2026, 2, 10)), 2);
        assert_eq!(get_week_of_month(d(2026, 3, 1)), 1);
        assert_eq!(get_week_of_month(d(2026, 3, 15)), 3);
        assert_eq!(get_week_of_month(d(2026, 6, 15)), 2);
        assert_eq!(get_week_of_month(d(2026, 6, 3)), 0);
    }

    #[test]
    fn yesterday_previous_week_and_month() {
        assert_eq!(to_yesterday(d(2026, 3, 1)), d(2026, 2, 28));
        assert_eq!(to_previous_week(d(2026, 1, 4)), d(2025, 12, 28));
        assert_eq!(to_previous_week(d(2026, 1, 5)), d(2025, 12, 28));
        assert_eq!(to_previous_month(d(2026, 1, 15)), d(2025, 12, 1));
        assert_eq!(to_previous_month(d(2026, 3, 31)), d(2026, 2, 1));
    }

    #[test]
    fn date_move_functions_cover_types_and_errors() {
        let base = d(2024, 2, 29);
        assert_eq!(move_year(base, "", 2026).unwrap(), d(2026, 2, 28));
        assert_eq!(move_year(base, "+", 1).unwrap(), d(2025, 2, 28));
        assert_eq!(move_year(base, "-", 1).unwrap(), d(2023, 2, 28));
        assert_eq!(
            move_year(base, "?", 1).unwrap_err(),
            DateTimeError::UnsupportedMoveType("?".to_string())
        );
        assert_eq!(move_year(base, "", i64::MAX).unwrap_err(), DateTimeError::InvalidDate);
        assert_eq!(move_year(base, "", i64::MAX / -1).unwrap_err(), DateTimeError::InvalidDate);

        assert_eq!(move_month(d(2026, 1, 31), "", 2).unwrap(), d(2026, 2, 28));
        assert_eq!(move_month(d(2026, 1, 31), "", 99).unwrap(), d(2026, 12, 31));
        assert_eq!(move_month(d(2026, 1, 31), "", 0).unwrap(), d(2026, 1, 31));
        assert_eq!(move_month(d(2026, 11, 30), "+", 3).unwrap(), d(2027, 2, 28));
        assert_eq!(move_month(d(2026, 10, 31), "+", 14).unwrap(), d(2027, 12, 31));
        assert_eq!(move_month(d(2026, 2, 28), "-", 3).unwrap(), d(2025, 11, 28));
        assert_eq!(move_month(d(2026, 2, 28), "-", 14).unwrap(), d(2024, 12, 28));
        assert_eq!(move_month(d(2026, 2, 28), "-", 15).unwrap(), d(2024, 11, 28));
        assert_eq!(
            move_month(base, "?", 1).unwrap_err(),
            DateTimeError::UnsupportedMoveType("?".to_string())
        );
        assert_eq!(move_month(base, "M", 1).unwrap_err(), DateTimeError::UnsupportedMoveType("M".to_string()));
        assert_eq!(move_month(base, "-", i64::MAX).unwrap_err(), DateTimeError::InvalidDate);

        assert_eq!(move_day_of_month(d(2026, 1, 5), "", 99).unwrap(), d(2026, 1, 31));
        assert_eq!(move_day_of_month(d(2026, 4, 5), "", 99).unwrap(), d(2026, 4, 30));
        assert_eq!(move_day_of_month(d(2024, 2, 5), "", 99).unwrap(), d(2024, 2, 29));
        assert_eq!(move_day_of_month(d(2025, 2, 5), "", 99).unwrap(), d(2025, 2, 28));
        assert_eq!(move_day_of_month(d(2026, 2, 5), "", 0).unwrap(), d(2026, 2, 1));
        assert_eq!(move_day_of_month(d(2026, 2, 5), "", 31).unwrap(), d(2026, 2, 28));
        assert_eq!(move_day_of_month(d(2026, 2, 5), "+", 25).unwrap(), d(2026, 3, 2));
        assert_eq!(move_day_of_month(d(2026, 3, 2), "-", 25).unwrap(), d(2026, 2, 5));
        assert_eq!(
            move_day_of_month(base, "?", 1).unwrap_err(),
            DateTimeError::UnsupportedMoveType("?".to_string())
        );
        assert_eq!(move_day_of_month(base, "+", i64::MAX).unwrap_err(), DateTimeError::InvalidDate);
        assert_eq!(move_day_of_month(base, "-", i64::MAX).unwrap_err(), DateTimeError::InvalidDate);
        assert_eq!(
            move_day_of_month(base, "+", i64::MAX / 1_000_000).unwrap_err(),
            DateTimeError::InvalidDate
        );
    }

    #[test]
    fn time_and_datetime_moves_cover_all_units() {
        let time = t(23, 50, 30);
        assert_eq!(move_hour_time(time, "", 5).unwrap(), t(5, 50, 30));
        assert_eq!(move_hour_time(time, "", -1).unwrap(), t(0, 50, 30));
        assert_eq!(move_hour_time(time, "+", 3).unwrap(), t(2, 50, 30));
        assert_eq!(move_hour_time(time, "-", 3).unwrap(), t(20, 50, 30));
        assert_eq!(
            move_hour_time(time, "?", 1).unwrap_err(),
            DateTimeError::UnsupportedMoveType("?".to_string())
        );
        let datetime = dt(2026, 1, 2, 23, 50, 30);
        assert_eq!(
            move_hour_datetime(datetime, "", 5).unwrap(),
            dt(2026, 1, 2, 5, 50, 30)
        );
        assert_eq!(
            move_hour_datetime(datetime, "+", 2).unwrap(),
            dt(2026, 1, 3, 1, 50, 30)
        );
        assert_eq!(
            move_hour_datetime(datetime, "-", 2).unwrap(),
            dt(2026, 1, 2, 21, 50, 30)
        );
        assert_eq!(
            move_hour_datetime(datetime, "?", 1).unwrap_err(),
            DateTimeError::UnsupportedMoveType("?".to_string())
        );
        assert_eq!(
            move_hour_datetime(datetime, "+", i64::MAX).unwrap_err(),
            DateTimeError::InvalidDate
        );
        assert_eq!(
            move_hour_datetime(datetime, "-", i64::MAX).unwrap_err(),
            DateTimeError::InvalidDate
        );

        assert_eq!(move_minute_time(time, "", -1).unwrap(), t(23, 0, 30));
        assert_eq!(move_minute_time(time, "", 90).unwrap(), t(23, 59, 30));
        assert_eq!(move_minute_time(time, "+", 20).unwrap(), t(0, 10, 30));
        assert_eq!(move_minute_time(time, "+", 5).unwrap(), t(23, 55, 30));
        assert_eq!(move_minute_time(t(10, 10, 30), "+", 5).unwrap(), t(10, 15, 30));
        assert_eq!(move_minute_time(t(10, 10, 30), "-", 20).unwrap(), t(9, 50, 30));
        assert_eq!(move_minute_time(t(10, 10, 30), "-", 5).unwrap(), t(10, 5, 30));
        assert_eq!(
            move_minute_time(time, "?", 1).unwrap_err(),
            DateTimeError::UnsupportedMoveType("?".to_string())
        );
        assert_eq!(
            move_minute_datetime(datetime, "", 5).unwrap(),
            dt(2026, 1, 2, 23, 5, 30)
        );
        assert_eq!(
            move_minute_datetime(datetime, "+", 20).unwrap(),
            dt(2026, 1, 3, 0, 10, 30)
        );
        assert_eq!(
            move_minute_datetime(datetime, "-", 60).unwrap(),
            dt(2026, 1, 2, 22, 50, 30)
        );
        assert_eq!(
            move_minute_datetime(datetime, "?", 1).unwrap_err(),
            DateTimeError::UnsupportedMoveType("?".to_string())
        );
        assert_eq!(
            move_minute_datetime(datetime, "+", i64::MAX).unwrap_err(),
            DateTimeError::InvalidDate
        );
        assert_eq!(
            move_minute_datetime(datetime, "-", i64::MAX).unwrap_err(),
            DateTimeError::InvalidDate
        );

        assert_eq!(move_second_time(time, "", -3).unwrap(), t(23, 50, 0));
        assert_eq!(move_second_time(time, "", 90).unwrap(), t(23, 50, 59));
        assert_eq!(move_second_time(t(10, 20, 50), "+", 20).unwrap(), t(10, 21, 10));
        assert_eq!(move_second_time(t(10, 20, 10), "+", 5).unwrap(), t(10, 20, 15));
        assert_eq!(move_second_time(t(10, 20, 10), "+", 65).unwrap(), t(10, 21, 15));
        assert_eq!(move_second_time(t(10, 20, 10), "-", 20).unwrap(), t(10, 19, 50));
        assert_eq!(move_second_time(t(10, 20, 10), "-", 5).unwrap(), t(10, 20, 5));
        assert_eq!(move_second_time(t(10, 20, 10), "-", 3690).unwrap(), t(9, 18, 40));
        assert_eq!(move_second_time(time, "-", 3690).unwrap(), t(22, 49, 0));
        assert_eq!(move_second_time(t(10, 20, 10), "-", 20).unwrap(), t(10, 19, 50));
        assert_eq!(
            move_second_time(time, "?", 1).unwrap_err(),
            DateTimeError::UnsupportedMoveType("?".to_string())
        );
        assert_eq!(
            move_second_datetime(datetime, "", 5).unwrap(),
            dt(2026, 1, 2, 23, 50, 5)
        );
        assert_eq!(
            move_second_datetime(datetime, "+", 10).unwrap(),
            dt(2026, 1, 2, 23, 50, 40)
        );
        assert_eq!(
            move_second_datetime(datetime, "-", 31).unwrap(),
            dt(2026, 1, 2, 23, 49, 59)
        );
        assert_eq!(
            move_second_datetime(datetime, "?", 1).unwrap_err(),
            DateTimeError::UnsupportedMoveType("?".to_string())
        );
        assert_eq!(
            move_second_datetime(datetime, "+", i64::MAX).unwrap_err(),
            DateTimeError::InvalidDate
        );
        assert_eq!(
            move_second_datetime(datetime, "-", i64::MAX).unwrap_err(),
            DateTimeError::InvalidDate
        );
    }

    #[test]
    fn move_date_or_time_and_move_date_cover_locations_and_types() {
        let date = ExpressionValue::Date(d(2026, 1, 15));
        let movement = |loc: &str, kind: &str, value: &str| {
            (loc.to_string(), kind.to_string(), value.to_string())
        };
        assert_eq!(
            move_date_or_time(&date, &movement("Y", "+", "1")).unwrap(),
            ExpressionValue::Date(d(2027, 1, 15))
        );
        assert_eq!(
            move_date_or_time(&date, &movement("M", "+", "1")).unwrap(),
            ExpressionValue::Date(d(2026, 2, 15))
        );
        assert_eq!(
            move_date_or_time(&date, &movement("D", "+", "1")).unwrap(),
            ExpressionValue::Date(d(2026, 1, 16))
        );
        assert_eq!(
            move_date_or_time(&date, &movement("h", "+", "1")).unwrap(),
            date
        );
        assert_eq!(
            move_date_or_time(&date, &movement("Y", "+", "bad")).unwrap_err(),
            format_move_error("Y", "+", "bad")
        );

        let datetime = ExpressionValue::DateTime(dt(2026, 1, 15, 10, 20, 30));
        assert_eq!(
            move_date_or_time(&datetime, &movement("Y", "+", "1")).unwrap(),
            ExpressionValue::DateTime(dt(2027, 1, 15, 10, 20, 30))
        );
        assert_eq!(
            move_date_or_time(&datetime, &movement("M", "+", "1")).unwrap(),
            ExpressionValue::DateTime(dt(2026, 2, 15, 10, 20, 30))
        );
        assert_eq!(
            move_date_or_time(&datetime, &movement("D", "+", "1")).unwrap(),
            ExpressionValue::DateTime(dt(2026, 1, 16, 10, 20, 30))
        );
        assert_eq!(
            move_date_or_time(&datetime, &movement("h", "+", "2")).unwrap(),
            ExpressionValue::DateTime(dt(2026, 1, 15, 12, 20, 30))
        );
        assert_eq!(
            move_date_or_time(&datetime, &movement("m", "+", "10")).unwrap(),
            ExpressionValue::DateTime(dt(2026, 1, 15, 10, 30, 30))
        );
        assert_eq!(
            move_date_or_time(&datetime, &movement("s", "+", "30")).unwrap(),
            ExpressionValue::DateTime(dt(2026, 1, 15, 10, 21, 0))
        );
        assert_eq!(
            move_date_or_time(&datetime, &movement("Q", "+", "1")).unwrap_err(),
            format_move_error("Q", "+", "1")
        );

        let time = ExpressionValue::Time(t(10, 20, 30));
        assert_eq!(
            move_date_or_time(&time, &movement("h", "+", "1")).unwrap(),
            ExpressionValue::Time(t(11, 20, 30))
        );
        assert_eq!(
            move_date_or_time(&time, &movement("m", "+", "10")).unwrap(),
            ExpressionValue::Time(t(10, 30, 30))
        );
        assert_eq!(
            move_date_or_time(&time, &movement("s", "+", "30")).unwrap(),
            ExpressionValue::Time(t(10, 21, 0))
        );
        assert_eq!(move_date_or_time(&time, &movement("Y", "+", "1")).unwrap(), time);
        assert_eq!(
            move_date_or_time(&time, &movement("Q", "+", "1")).unwrap_err(),
            format_move_error("Q", "+", "1")
        );

        let other = ExpressionValue::Int(7);
        assert_eq!(move_date_or_time(&other, &movement("Y", "+", "1")).unwrap(), other);
        assert_eq!(
            move_date_or_time(&other, &movement("Q", "+", "1")).unwrap_err(),
            format_move_error("Q", "+", "1")
        );

        assert_eq!(
            move_date(
                d(2026, 1, 15),
                &[
                    movement("Y", "+", "1"),
                    movement("M", "+", "1"),
                    movement("D", "+", "1"),
                    movement("h", "+", "5"),
                ]
            )
            .unwrap(),
            d(2027, 2, 16)
        );
        assert_eq!(move_date(d(2026, 1, 15), &[]).unwrap(), d(2026, 1, 15));
        assert_eq!(
            move_date(d(2026, 1, 15), &[movement("Y", "+", "bad")]).unwrap_err(),
            format_move_error("Y", "+", "bad")
        );
        assert_eq!(
            move_date(d(2026, 1, 15), &[movement("Q", "+", "1")]).unwrap_err(),
            DateTimeError::UnsupportedMoveCommand("('Q', '+', '1')".to_string())
        );
    }

    #[test]
    fn date_prefix_and_display_cover_variants() {
        let date = ExpressionValue::Date(d(2026, 1, 2));
        let datetime = ExpressionValue::DateTime(dt(2026, 1, 2, 3, 4, 5));
        let time = ExpressionValue::Time(t(3, 4, 5));
        assert_eq!(date_might_with_prefix("", &date), date);
        assert_eq!(
            date_might_with_prefix(">", &date),
            ExpressionValue::String(">2026-01-02".to_string())
        );
        assert_eq!(
            date_might_with_prefix(">", &datetime),
            ExpressionValue::String(">2026-01-02 03:04:05".to_string())
        );
        assert_eq!(
            date_might_with_prefix(">", &time),
            ExpressionValue::String(">03:04:05".to_string())
        );
        assert_eq!(
            date_might_with_prefix(">", &ExpressionValue::Int(5)),
            ExpressionValue::String(">5".to_string())
        );
    }
    #[test]
    fn additional_diff_month_move_and_private_parser_coverage() {
        assert_eq!(year_diff(d(2026, 2, 27), d(2025, 2, 28)), 0);
        assert_eq!(month_diff(d(2026, 1, 31), d(2026, 2, 28)), -1);
        assert_eq!(month_diff(d(2025, 3, 30), d(2026, 2, 28)), 11);
        assert_eq!(month_diff(d(2025, 3, 31), d(2026, 2, 28)), 11);
        assert_eq!(move_month(d(2026, 2, 28), "-", 1).unwrap(), d(2026, 1, 28));
        assert_eq!(move_second_time(t(10, 59, 50), "+", 20).unwrap(), t(11, 0, 10));
        assert_eq!(move_second_time(t(10, 0, 5), "-", 10).unwrap(), t(9, 59, 55));
        assert_eq!(move_second_time(t(23, 59, 59), "+", 1).unwrap(), t(0, 0, 0));

        assert_eq!(
            try_to_format_date("20260102", "%Y%m%d"),
            (true, Some(dt(2026, 1, 2, 0, 0, 0)))
        );
        assert_eq!(try_to_format_date("bad", "%Y%m%d"), (false, None));
        assert!(!is_suitable_format(20, "%Y%m%d%H%M%S%z"));
        assert!(is_suitable_format(20, "%Y%m%d%H%M%S%f%z"));
        assert!(is_suitable_format(19, "%Y%m%d%H%M%S%z"));
        assert!(!is_suitable_format(16, "%Y%m%d%H%M%S%z"));

        assert!(parse_format("12", "%Y").is_none());
        assert!(parse_format("1", "%y").is_none());
        assert!(parse_format("", "%m").is_none());
        assert!(parse_format("0", "%m").is_none());
        assert!(parse_format("0", "%d").is_none());
        assert!(parse_format("0", "%I").is_none());
        assert!(parse_format("x", "%M").is_none());
        assert!(parse_format("x", "%S").is_none());
        assert!(parse_format("+12", "%z").is_none());
        assert_eq!(
            try_to_move_date(2026, -1, 1).unwrap_err(),
            DateTimeError::InvalidDate
        );
        assert_eq!(
            try_to_move_date(2026, 0, 1).unwrap_err(),
            DateTimeError::InvalidDate
        );
        assert_eq!(
            try_to_move_date(2026, 1, -1).unwrap_err(),
            DateTimeError::InvalidDate
        );
        assert!(parse_format("12+2345", "%f%z").is_some());
        assert!(parse_format("", "%f").is_none());
        assert!(parse_format("2026010200", "%Y-%m-%d").is_none());
        assert!(parse_format("20260100800", "%Y%m%z").is_none());
        assert!(parse_format("20260102", "%Y%Q%d").is_none());
        assert!(parse_format("123456", "%Y").is_none());
        assert!(parse_format("05", "%I").is_some());
        assert!(parse_format("20260102", "%Y%m%d").is_some());
        assert_eq!(parse_fraction(&[], &mut 0), None);
        assert_eq!(replace_time(t(1, 0, 0), 24, 0, 0).unwrap_err(), DateTimeError::InvalidDate);

        let invalid_date = ParsedPieces {
            year: Some(2026),
            month: Some(13),
            day: Some(1),
            hour: None,
            hour12: None,
            minute: None,
            second: None,
            microsecond: 0,
        };
        assert!(build_parsed(invalid_date).is_none());
        let invalid_time = ParsedPieces {
            year: Some(2026),
            month: Some(1),
            day: Some(1),
            hour: Some(24),
            hour12: None,
            minute: None,
            second: None,
            microsecond: 0,
        };
        assert!(build_parsed(invalid_time).is_none());

        let date = ExpressionValue::Date(d(2026, 1, 15));
        let datetime = ExpressionValue::DateTime(dt(2026, 1, 15, 10, 20, 30));
        let time = ExpressionValue::Time(t(10, 20, 30));
        let movement = |loc: &str, kind: &str| (loc.to_string(), kind.to_string(), "1".to_string());
        assert_eq!(
            move_date_or_time(&date, &movement("Y", "Q")).unwrap_err(),
            DateTimeError::UnsupportedMoveType("Q".to_string())
        );
        assert_eq!(
            move_date_or_time(&datetime, &movement("Y", "Q")).unwrap_err(),
            DateTimeError::UnsupportedMoveType("Q".to_string())
        );
        assert_eq!(
            move_date_or_time(&datetime, &movement("h", "Q")).unwrap_err(),
            DateTimeError::UnsupportedMoveType("Q".to_string())
        );
        assert_eq!(
            move_date_or_time(&datetime, &movement("m", "Q")).unwrap_err(),
            DateTimeError::UnsupportedMoveType("Q".to_string())
        );
        assert_eq!(
            move_date_or_time(&datetime, &movement("s", "Q")).unwrap_err(),
            DateTimeError::UnsupportedMoveType("Q".to_string())
        );
        assert_eq!(
            move_date_or_time(&time, &movement("h", "Q")).unwrap_err(),
            DateTimeError::UnsupportedMoveType("Q".to_string())
        );
        assert_eq!(
            move_date_or_time(&time, &movement("m", "Q")).unwrap_err(),
            DateTimeError::UnsupportedMoveType("Q".to_string())
        );
        assert_eq!(
            move_date_or_time(&time, &movement("s", "Q")).unwrap_err(),
            DateTimeError::UnsupportedMoveType("Q".to_string())
        );
    }

}
