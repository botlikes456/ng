use crate::model::Value;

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
