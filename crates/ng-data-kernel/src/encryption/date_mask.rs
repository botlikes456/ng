use chrono::{Datelike, NaiveDate, NaiveDateTime};

use ng_model::Value;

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

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;
    use ng_model::Value;

    #[test]
    fn constructor_maps_flags_to_methods_and_rejects_none() {
        let error = DateMasker::new(false, false).err().unwrap();
        assert!(
            error
                .to_string()
                .contains("at least one of month or day must be masked")
        );

        let masker = DateMasker::new(true, true).unwrap();
        assert_eq!(masker.key_type(), "MASK-MONTH-DAY");
        assert!(masker.accept("mask-month-day"));
        assert!(!masker.accept("MASK-MONTH"));
        assert!(!masker.is_encrypted(&Value::String("2026-01-01".into())));

        let masker = DateMasker::new(true, false).unwrap();
        assert_eq!(masker.key_type(), "MASK-MONTH");
        assert!(masker.accept("MASK-MONTH"));

        let masker = DateMasker::new(false, true).unwrap();
        assert_eq!(masker.key_type(), "MASK-DAY");
        assert!(masker.accept("mask-day"));
    }

    #[test]
    fn date_values_are_masked_per_flag_combination() {
        let date = NaiveDate::from_ymd_opt(2026, 2, 15).unwrap();
        let date_time = NaiveDate::from_ymd_opt(2026, 2, 15)
            .unwrap()
            .and_hms_opt(13, 45, 30)
            .unwrap();
        for (mask_month, mask_day, expected_date, expected_datetime) in [
            (
                true,
                true,
                NaiveDate::from_ymd_opt(2026, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2026, 1, 1)
                    .unwrap()
                    .and_hms_opt(13, 45, 30)
                    .unwrap(),
            ),
            (
                true,
                false,
                NaiveDate::from_ymd_opt(2026, 1, 15).unwrap(),
                NaiveDate::from_ymd_opt(2026, 1, 15)
                    .unwrap()
                    .and_hms_opt(13, 45, 30)
                    .unwrap(),
            ),
            (
                false,
                true,
                NaiveDate::from_ymd_opt(2026, 2, 1).unwrap(),
                NaiveDate::from_ymd_opt(2026, 2, 1)
                    .unwrap()
                    .and_hms_opt(13, 45, 30)
                    .unwrap(),
            ),
        ] {
            let masker = DateMasker::new(mask_month, mask_day).unwrap();
            assert_eq!(
                masker.encrypt(&Value::Date(date)).unwrap(),
                Value::Date(expected_date)
            );
            assert_eq!(
                masker.encrypt(&Value::DateTime(date_time)).unwrap(),
                Value::DateTime(expected_datetime)
            );
            assert_eq!(
                masker.do_decrypt(&Value::Date(date)).unwrap(),
                Value::Date(date)
            );
            assert_eq!(
                masker.decrypt(&Value::Date(date)).unwrap(),
                Value::Date(date)
            );
        }
    }

    #[test]
    fn string_values_are_parsed_and_reformatted_preserving_separators() {
        let month_day = DateMasker::new(true, true).unwrap();
        assert_eq!(
            month_day
                .encrypt(&Value::String("2026-02-15".into()))
                .unwrap(),
            Value::String("2026-01-01".into())
        );
        assert_eq!(
            month_day
                .encrypt(&Value::String("15/02/2026".into()))
                .unwrap(),
            Value::String("01/01/2026".into())
        );
        assert_eq!(
            month_day
                .encrypt(&Value::String("02/15/2026".into()))
                .unwrap(),
            Value::String("01/01/2026".into())
        );
        assert_eq!(
            month_day
                .encrypt(&Value::String("2026-02-15 13:45:30".into()))
                .unwrap(),
            Value::String("2026-01-01 13:45:30".into())
        );
        assert_eq!(
            month_day
                .encrypt(&Value::String("20260215134530".into()))
                .unwrap(),
            Value::String("20260101134530".into())
        );
        assert_eq!(
            month_day
                .encrypt(&Value::String("20260215134530123".into()))
                .unwrap(),
            Value::String("20260101134530123".into())
        );

        let month_only = DateMasker::new(true, false).unwrap();
        assert_eq!(
            month_only
                .encrypt(&Value::String("2026-02-15".into()))
                .unwrap(),
            Value::String("2026-01-15".into())
        );
        let day_only = DateMasker::new(false, true).unwrap();
        assert_eq!(
            day_only
                .encrypt(&Value::String("2026-02-15".into()))
                .unwrap(),
            Value::String("2026-02-01".into())
        );
    }

    #[test]
    fn invalid_inputs_are_rejected() {
        let masker = DateMasker::new(true, true).unwrap();
        let error = masker
            .encrypt(&Value::String("not-a-date".into()))
            .unwrap_err();
        assert!(error.to_string().contains("cannot be parsed as date"));
        let error = masker.encrypt(&Value::Int(5)).unwrap_err();
        assert!(error.to_string().contains("is not a string or date"));
    }
}
