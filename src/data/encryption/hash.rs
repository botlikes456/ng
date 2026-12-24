use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use sha2::{Digest, Sha256};

use crate::model::Value;

use super::super::error::DataError;
use super::encryptor::{Encryptor, value_to_python_string};

pub struct Md5Encryptor;

impl Encryptor for Md5Encryptor {
    fn accept(&self, method: &str) -> bool {
        method.eq_ignore_ascii_case("MD5")
    }

    fn is_encrypted(&self, value: &Value) -> bool {
        matches!(value, Value::String(text) if text.starts_with("{MD5}"))
    }

    fn do_encrypt(&self, value: &Value) -> Result<Value, DataError> {
        let text = value_to_python_string(value);
        let digest = md5::compute(text.as_bytes());
        Ok(Value::String(STANDARD.encode(digest.0)))
    }

    fn do_decrypt(&self, value: &Value) -> Result<Value, DataError> {
        match value {
            Value::String(text) if text.starts_with("{MD5}") => {
                Ok(Value::String(text[5..].to_string()))
            }
            other => Ok(other.clone()),
        }
    }

    fn key_type(&self) -> &str {
        "MD5"
    }
}

pub struct Sha256Encryptor;

impl Encryptor for Sha256Encryptor {
    fn accept(&self, method: &str) -> bool {
        method.eq_ignore_ascii_case("SHA256")
    }

    fn is_encrypted(&self, value: &Value) -> bool {
        matches!(value, Value::String(text) if text.starts_with("{SHA256}"))
    }

    fn do_encrypt(&self, value: &Value) -> Result<Value, DataError> {
        let text = value_to_python_string(value);
        let digest = Sha256::digest(text.as_bytes());
        let mut output = String::with_capacity(digest.len() * 2);
        for byte in digest {
            output.push_str(&format!("{byte:02x}"));
        }
        Ok(Value::String(output))
    }

    fn do_decrypt(&self, value: &Value) -> Result<Value, DataError> {
        match value {
            Value::String(text) if text.starts_with("{SHA256}") => {
                Ok(Value::String(text[8..].to_string()))
            }
            other => Ok(other.clone()),
        }
    }

    fn key_type(&self) -> &str {
        "SHA256"
    }
}
