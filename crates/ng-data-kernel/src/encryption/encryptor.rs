use ng_model::Value;

use super::super::error::DataError;

pub trait Encryptor: Send + Sync {
    fn accept(&self, method: &str) -> bool;

    fn is_encrypted(&self, value: &Value) -> bool;

    fn do_encrypt(&self, value: &Value) -> Result<Value, DataError>;

    fn do_decrypt(&self, value: &Value) -> Result<Value, DataError>;

    fn should_ask_params(&self) -> bool {
        false
    }

    fn key_type(&self) -> &str;

    fn create_particular(
        &self,
        _params: &serde_json::Value,
    ) -> Result<std::sync::Arc<dyn Encryptor>, DataError> {
        Err(DataError::cipher(format!(
            "create_particular is not implemented for key type[{}]",
            self.key_type()
        )))
    }

    fn encrypt(&self, value: &Value) -> Result<Value, DataError> {
        if value.is_null() {
            return Ok(value.clone());
        }
        if let Value::String(text) = value
            && text.is_empty()
        {
            return Ok(value.clone());
        }
        if self.is_encrypted(value) {
            Ok(value.clone())
        } else {
            self.do_encrypt(value)
        }
    }

    fn decrypt(&self, value: &Value) -> Result<Value, DataError> {
        if value.is_null() {
            return Ok(value.clone());
        }
        if let Value::String(text) = value
            && text.is_empty()
        {
            return Ok(value.clone());
        }
        if self.is_encrypted(value) {
            self.do_decrypt(value)
        } else {
            Ok(value.clone())
        }
    }
}

pub fn value_to_python_string(value: &Value) -> String {
    match value {
        Value::Null => "None".to_string(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::str::FromStr;

    use bigdecimal::BigDecimal;
    use chrono::NaiveDate;

    struct CountingEncryptor {
        encrypt_calls: AtomicUsize,
        decrypt_calls: AtomicUsize,
    }

    impl Encryptor for CountingEncryptor {
        fn accept(&self, method: &str) -> bool {
            method == "COUNT"
        }

        fn is_encrypted(&self, value: &Value) -> bool {
            matches!(value, Value::String(text) if text.starts_with("ENC:"))
        }

        fn do_encrypt(&self, value: &Value) -> Result<Value, DataError> {
            self.encrypt_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Value::String(format!(
                "ENC:{}",
                value_to_python_string(value)
            )))
        }

        fn do_decrypt(&self, value: &Value) -> Result<Value, DataError> {
            self.decrypt_calls.fetch_add(1, Ordering::SeqCst);
            match value {
                Value::String(text) => Ok(Value::String(text[4..].to_string())),
                other => Ok(other.clone()),
            }
        }

        fn key_type(&self) -> &str {
            "COUNT"
        }
    }

    #[test]
    fn wrapper_short_circuits_null_empty_and_already_encrypted_values() {
        let encryptor = CountingEncryptor {
            encrypt_calls: AtomicUsize::new(0),
            decrypt_calls: AtomicUsize::new(0),
        };
        assert!(!encryptor.should_ask_params());
        assert!(encryptor.accept("COUNT"));
        assert!(!encryptor.accept("OTHER"));
        assert_eq!(encryptor.key_type(), "COUNT");
        let error = encryptor
            .create_particular(&serde_json::json!({"key": "x"}))
            .err()
            .unwrap();
        assert!(error.to_string().contains("create_particular is not implemented"));
        assert!(error.to_string().contains("COUNT"));

        for guarded in [Value::Null, Value::String(String::new())] {
            assert_eq!(encryptor.encrypt(&guarded).unwrap(), guarded);
            assert_eq!(encryptor.decrypt(&guarded).unwrap(), guarded);
        }
        assert_eq!(
            encryptor
                .encrypt(&Value::String("ENC:already".to_string()))
                .unwrap(),
            Value::String("ENC:already".to_string())
        );
        assert_eq!(
            encryptor
                .decrypt(&Value::String("plain".to_string()))
                .unwrap(),
            Value::String("plain".to_string())
        );
        assert_eq!(encryptor.encrypt_calls.load(Ordering::SeqCst), 0);
        assert_eq!(encryptor.decrypt_calls.load(Ordering::SeqCst), 0);

        assert_eq!(
            encryptor.encrypt(&Value::Int(5)).unwrap(),
            Value::String("ENC:5".to_string())
        );
        assert_eq!(
            encryptor
                .decrypt(&Value::String("ENC:secret".to_string()))
                .unwrap(),
            Value::String("secret".to_string())
        );
        assert_eq!(encryptor.do_decrypt(&Value::Int(7)).unwrap(), Value::Int(7));
        assert_eq!(encryptor.encrypt_calls.load(Ordering::SeqCst), 1);
        assert_eq!(encryptor.decrypt_calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn value_to_python_string_matches_python_spelling() {
        let date = NaiveDate::from_ymd_opt(2026, 2, 15).unwrap();
        let time = chrono::NaiveTime::from_hms_opt(13, 45, 30).unwrap();
        assert_eq!(value_to_python_string(&Value::Null), "None");
        assert_eq!(value_to_python_string(&Value::Bool(true)), "True");
        assert_eq!(value_to_python_string(&Value::Bool(false)), "False");
        assert_eq!(value_to_python_string(&Value::Int(-7)), "-7");
        assert_eq!(
            value_to_python_string(&Value::Decimal(BigDecimal::from_str("3.50").unwrap())),
            "3.50"
        );
        assert_eq!(
            value_to_python_string(&Value::String("text".to_string())),
            "text"
        );
        assert_eq!(value_to_python_string(&Value::Date(date)), "2026-02-15");
        assert_eq!(value_to_python_string(&Value::Time(time)), "13:45:30");
        assert_eq!(
            value_to_python_string(&Value::DateTime(date.and_time(time))),
            "2026-02-15 13:45:30"
        );
        assert_eq!(
            value_to_python_string(&Value::Object(Default::default())),
            "{}"
        );
        assert_eq!(
            value_to_python_string(&Value::Array(vec![Value::Int(1), Value::String("a".into())])),
            "[1,\"a\"]"
        );
    }
}
