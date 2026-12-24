use aes::Aes256;
use aes::cipher::generic_array::GenericArray;
use aes::cipher::{BlockEncrypt, KeyInit};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;

use crate::model::Value;

use super::super::error::DataError;
use super::encryptor::{Encryptor, value_to_python_string};

const AES_PREFIX: &str = "{AES}";

pub struct AesEncryptor {
    key: [u8; 32],
    iv: [u8; 16],
}

impl AesEncryptor {
    pub fn new(key: &str, iv: &str) -> Result<Self, DataError> {
        if key.len() != 32 {
            return Err(DataError::cipher(format!(
                "AES key must be 32 bytes, got {}",
                key.len()
            )));
        }
        if iv.len() != 16 {
            return Err(DataError::cipher(format!(
                "AES iv must be 16 bytes, got {}",
                iv.len()
            )));
        }
        let mut key_bytes = [0u8; 32];
        key_bytes.copy_from_slice(key.as_bytes());
        let mut iv_bytes = [0u8; 16];
        iv_bytes.copy_from_slice(iv.as_bytes());
        Ok(Self {
            key: key_bytes,
            iv: iv_bytes,
        })
    }

    fn cipher(&self) -> Aes256 {
        Aes256::new_from_slice(&self.key).expect("AES-256 key is valid")
    }

    /// PyCryptodome `AES.MODE_CFB` defaults to an 8-bit segment size.
    fn cfb8_encrypt(&self, plaintext: &[u8]) -> Vec<u8> {
        let cipher = self.cipher();
        let mut shift = self.iv;
        let mut output = Vec::with_capacity(plaintext.len());
        for &byte in plaintext {
            let mut block = GenericArray::clone_from_slice(&shift);
            cipher.encrypt_block(&mut block);
            let encrypted_byte = byte ^ block[0];
            output.push(encrypted_byte);
            shift.copy_within(1..16, 0);
            shift[15] = encrypted_byte;
        }
        output
    }

    fn cfb8_decrypt(&self, ciphertext: &[u8]) -> Vec<u8> {
        let cipher = self.cipher();
        let mut shift = self.iv;
        let mut output = Vec::with_capacity(ciphertext.len());
        for &byte in ciphertext {
            let mut block = GenericArray::clone_from_slice(&shift);
            cipher.encrypt_block(&mut block);
            let plaintext_byte = byte ^ block[0];
            output.push(plaintext_byte);
            shift.copy_within(1..16, 0);
            shift[15] = byte;
        }
        output
    }
}

impl Encryptor for AesEncryptor {
    fn accept(&self, method: &str) -> bool {
        method.eq_ignore_ascii_case("AES256-PKCS5-PADDING")
    }

    fn is_encrypted(&self, value: &Value) -> bool {
        matches!(value, Value::String(text) if text.starts_with(AES_PREFIX))
    }

    fn do_encrypt(&self, value: &Value) -> Result<Value, DataError> {
        let text = value_to_python_string(value);
        if text.is_empty() {
            return Ok(Value::String(text));
        }
        let encrypted = self.cfb8_encrypt(text.as_bytes());
        Ok(Value::String(format!(
            "{AES_PREFIX}{}",
            STANDARD.encode(encrypted)
        )))
    }

    fn do_decrypt(&self, value: &Value) -> Result<Value, DataError> {
        let Value::String(text) = value else {
            return Ok(value.clone());
        };
        if !text.starts_with(AES_PREFIX) {
            return Ok(value.clone());
        }
        let payload = &text[AES_PREFIX.len()..];
        let bytes = STANDARD
            .decode(payload)
            .map_err(|error| DataError::cipher(format!("invalid AES payload: {error}")))?;
        let plaintext = self.cfb8_decrypt(&bytes);
        let text = String::from_utf8(plaintext)
            .map_err(|error| DataError::cipher(format!("invalid AES plaintext: {error}")))?;
        Ok(Value::String(text))
    }

    fn should_ask_params(&self) -> bool {
        true
    }

    fn key_type(&self) -> &str {
        "AES256-PKCS5-PADDING"
    }

    fn create_particular(
        &self,
        params: &serde_json::Value,
    ) -> Result<std::sync::Arc<dyn Encryptor>, DataError> {
        let key = params
            .get("key")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| DataError::cipher("AES parameter key is missing"))?;
        let iv = params
            .get("iv")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| DataError::cipher("AES parameter iv is missing"))?;
        AesEncryptor::new(key, iv).map(|encryptor| std::sync::Arc::new(encryptor) as _)
    }
}
