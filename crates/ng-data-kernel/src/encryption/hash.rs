use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use sha2::{Digest, Sha256};

use ng_model::Value;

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn md5_encryptor_behaves_like_python_reference() {
        let encryptor = Md5Encryptor;
        assert!(encryptor.accept("md5"));
        assert!(!encryptor.accept("sha256"));
        assert_eq!(encryptor.key_type(), "MD5");
        assert!(encryptor.is_encrypted(&Value::String("{MD5}abc".into())));
        assert!(!encryptor.is_encrypted(&Value::String("abc".into())));
        assert!(!encryptor.is_encrypted(&Value::Int(5)));

        assert_eq!(
            encryptor.do_encrypt(&Value::String("hello".into())).unwrap(),
            Value::String("XUFAKrxLKna5cZ2REBfFkg==".into())
        );
        assert_eq!(
            encryptor.do_encrypt(&Value::Bool(true)).unwrap(),
            Value::String("+CfPRi9ihI3zfF4elKTadA==".into())
        );
        assert_eq!(
            encryptor.do_decrypt(&Value::String("{MD5}payload".into())).unwrap(),
            Value::String("payload".into())
        );
        assert_eq!(
            encryptor.do_decrypt(&Value::Int(7)).unwrap(),
            Value::Int(7)
        );
        assert_eq!(
            encryptor.do_decrypt(&Value::String("plain".into())).unwrap(),
            Value::String("plain".into())
        );

        let wrapped = encryptor
            .encrypt(&Value::String("hello".into()))
            .unwrap();
        assert_eq!(wrapped, Value::String("XUFAKrxLKna5cZ2REBfFkg==".into()));
        // MD5 hashes without a prefix are treated as plain values, not decrypted.
        assert_eq!(encryptor.decrypt(&wrapped).unwrap(), wrapped);
        assert_eq!(
            encryptor
                .decrypt(&Value::String("{MD5}hello".into()))
                .unwrap(),
            Value::String("hello".into())
        );
        assert_eq!(
            encryptor.encrypt(&Value::String("{MD5}hello".into())).unwrap(),
            Value::String("{MD5}hello".into())
        );
    }

    #[test]
    fn sha256_encryptor_behaves_like_python_reference() {
        let encryptor = Sha256Encryptor;
        assert!(encryptor.accept("sha256"));
        assert!(!encryptor.accept("md5"));
        assert_eq!(encryptor.key_type(), "SHA256");
        assert!(encryptor.is_encrypted(&Value::String("{SHA256}abc".into())));
        assert!(!encryptor.is_encrypted(&Value::String("abc".into())));
        assert!(!encryptor.is_encrypted(&Value::Bool(true)));

        assert_eq!(
            encryptor
                .do_encrypt(&Value::String("hello".into()))
                .unwrap(),
            Value::String(
                "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824".into()
            )
        );
        assert_eq!(
            encryptor.do_encrypt(&Value::Int(1)).unwrap(),
            Value::String(
                "6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b".into()
            )
        );
        assert_eq!(
            encryptor
                .do_decrypt(&Value::String("{SHA256}payload".into()))
                .unwrap(),
            Value::String("payload".into())
        );
        assert_eq!(
            encryptor.do_decrypt(&Value::Int(7)).unwrap(),
            Value::Int(7)
        );
        assert_eq!(
            encryptor.do_decrypt(&Value::String("plain".into())).unwrap(),
            Value::String("plain".into())
        );

        assert_eq!(
            encryptor
                .decrypt(&Value::String("{SHA256}hello".into()))
                .unwrap(),
            Value::String("hello".into())
        );
        assert_eq!(
            encryptor
                .decrypt(&Value::String("plain".into()))
                .unwrap(),
            Value::String("plain".into())
        );
        assert_eq!(
            encryptor
                .encrypt(&Value::String("{SHA256}hello".into()))
                .unwrap(),
            Value::String("{SHA256}hello".into())
        );
    }
}
