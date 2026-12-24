use chrono::{Datelike, NaiveDate, NaiveDateTime};

use crate::model::Value;

use super::super::date_time::{format_masked_date_like, parse_date_for_masking};
use super::super::error::DataError;
use super::encryptor::Encryptor;

pub struct DateMasker {
    mask_month: bool,
    mask_day: bool,
    method: &'static str,
}

impl DateMasker {
    pub fn new(mask_month: bool, mask_day: bool) -> Result<Self, DataError> {
        let method = match (mask_month, mask_day) {
            (true, true) => "MASK-MONTH-DAY",
            (true, false) => "MASK-MONTH",
            (false, true) => "MASK-DAY",
            (false, false) => {
                return Err(DataError::cipher(
                    "at least one of month or day must be masked",
                ));
            }
        };
        Ok(Self {
            mask_month,
            mask_day,
            method,
        })
    }

    fn mask_date(&self, date: NaiveDate) -> NaiveDate {
        let month = if self.mask_month { 1 } else { date.month() };
        let day = if self.mask_day { 1 } else { date.day() };
        NaiveDate::from_ymd_opt(date.year(), month, day).unwrap_or(date)
    }

    fn mask_datetime(&self, value: NaiveDateTime) -> NaiveDateTime {
        NaiveDateTime::new(self.mask_date(value.date()), value.time())
    }
}

impl Encryptor for DateMasker {
    fn accept(&self, method: &str) -> bool {
        method.eq_ignore_ascii_case(self.method)
    }

    fn is_encrypted(&self, _value: &Value) -> bool {
        false
    }

    fn do_encrypt(&self, value: &Value) -> Result<Value, DataError> {
        match value {
            Value::Date(date) => Ok(Value::Date(self.mask_date(*date))),
            Value::DateTime(date_time) => Ok(Value::DateTime(self.mask_datetime(*date_time))),
            Value::String(text) => {
                let parsed = parse_date_for_masking(text).ok_or_else(|| {
                    DataError::cipher(format!(
                        "value[{text}] cannot be parsed as date or datetime for masking"
                    ))
                })?;
                let masked = self.mask_datetime(parsed.date_time);
                let formatted = format_masked_date_like(text, &parsed, masked);
                Ok(Value::String(formatted))
            }
            other => Err(DataError::cipher(format!(
                "value[{other}] is not a string or date, cannot be masked"
            ))),
        }
    }

    fn do_decrypt(&self, value: &Value) -> Result<Value, DataError> {
        Ok(value.clone())
    }

    fn key_type(&self) -> &str {
        self.method
    }
}
