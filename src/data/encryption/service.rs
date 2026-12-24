use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;

use crate::model::{FactorEncryptMethod, KeyStore, TenantId, Value};

use super::super::context::Principal;
use super::super::error::DataError;
use super::aes::AesEncryptor;
use super::date_mask::DateMasker;
use super::encryptor::Encryptor;
use super::hash::{Md5Encryptor, Sha256Encryptor};
use super::mask::{CenterMasker, LastMasker, MailMasker};

pub const DEFAULT_AES_KEY: &str = "hWmZq4t7w9z$C&F)J@NcRfUjXn2r5u8x";
pub const DEFAULT_AES_IV: &str = "J@NcRfUjXn2r5u8x";

#[async_trait]
pub trait KeyStoreLookup: Send + Sync {
    async fn find_by_type(
        &self,
        key_type: &str,
        tenant_id: &TenantId,
    ) -> Result<Option<KeyStore>, DataError>;
}

pub struct EncryptionService {
    key_store: Option<Arc<dyn KeyStoreLookup>>,
    encryptors: HashMap<String, Arc<dyn Encryptor>>,
    resolved: RwLock<HashMap<String, Arc<dyn Encryptor>>>,
}

impl Default for EncryptionService {
    fn default() -> Self {
        Self::with_keys(None, DEFAULT_AES_KEY, DEFAULT_AES_IV)
    }
}

impl EncryptionService {
    pub fn with_keys(
        key_store: Option<Arc<dyn KeyStoreLookup>>,
        aes_key: &str,
        aes_iv: &str,
    ) -> Self {
        let mut encryptors: HashMap<String, Arc<dyn Encryptor>> = HashMap::new();
        let mut register = |method: &str, encryptor: Arc<dyn Encryptor>| {
            encryptors.insert(method.to_string(), encryptor);
        };
        if let Ok(aes) = AesEncryptor::new(aes_key, aes_iv) {
            register("AES256-PKCS5-PADDING", Arc::new(aes));
        }
        register("MD5", Arc::new(Md5Encryptor));
        register("SHA256", Arc::new(Sha256Encryptor));
        register("MASK-MAIL", Arc::new(MailMasker));
        if let Ok(masker) = CenterMasker::new(3) {
            register("MASK-CENTER-3", Arc::new(masker));
        }
        if let Ok(masker) = CenterMasker::new(5) {
            register("MASK-CENTER-5", Arc::new(masker));
        }
        if let Ok(masker) = LastMasker::new(3) {
            register("MASK-LAST-3", Arc::new(masker));
        }
        if let Ok(masker) = LastMasker::new(6) {
            register("MASK-LAST-6", Arc::new(masker));
        }
        if let Ok(masker) = DateMasker::new(true, true) {
            register("MASK-MONTH-DAY", Arc::new(masker));
        }
        if let Ok(masker) = DateMasker::new(true, false) {
            register("MASK-MONTH", Arc::new(masker));
        }
        if let Ok(masker) = DateMasker::new(false, true) {
            register("MASK-DAY", Arc::new(masker));
        }
        Self {
            key_store,
            encryptors,
            resolved: RwLock::new(HashMap::new()),
        }
    }

    pub fn register_encryptor(&mut self, method: impl Into<String>, encryptor: Arc<dyn Encryptor>) {
        self.encryptors.insert(method.into(), encryptor);
    }

    pub fn invalidate_tenant(&self, tenant_id: &TenantId) {
        let prefix = format!("{tenant_id}:");
        let mut resolved = self
            .resolved
            .write()
            .expect("encryption cache lock poisoned");
        resolved.retain(|key, _| !key.starts_with(&prefix));
    }

    pub async fn resolve(
        &self,
        method: FactorEncryptMethod,
        principal: &Principal,
    ) -> Result<Arc<dyn Encryptor>, DataError> {
        if method == FactorEncryptMethod::None {
            return Err(DataError::cipher(
                "cannot resolve encryptor for method none",
            ));
        }
        let cache_key = format!("{}:{}", principal.tenant_id, method.as_str());
        if let Some(found) = self
            .resolved
            .read()
            .expect("encryption cache lock poisoned")
            .get(&cache_key)
            .cloned()
        {
            return Ok(found);
        }
        let base = self
            .encryptors
            .get(method.as_str())
            .cloned()
            .ok_or_else(|| {
                DataError::cipher(format!("encryptor[{}] is not registered", method.as_str()))
            })?;
        let resolved = if base.should_ask_params() {
            let key_type = base.key_type().to_string();
            let key_store = match &self.key_store {
                Some(lookup) => lookup.find_by_type(&key_type, &principal.tenant_id).await?,
                None => None,
            };
            match key_store {
                Some(key_store) => match &key_store.params {
                    Some(params) => base.create_particular(params)?,
                    None => base,
                },
                None => base,
            }
        } else {
            base
        };
        self.resolved
            .write()
            .expect("encryption cache lock poisoned")
            .insert(cache_key, resolved.clone());
        Ok(resolved)
    }

    pub async fn resolve_methods(
        &self,
        methods: impl IntoIterator<Item = FactorEncryptMethod>,
        principal: &Principal,
    ) -> Result<HashMap<FactorEncryptMethod, Arc<dyn Encryptor>>, DataError> {
        let mut output = HashMap::new();
        for method in methods {
            if method == FactorEncryptMethod::None {
                continue;
            }
            if let std::collections::hash_map::Entry::Vacant(e) = output.entry(method) {
                let encryptor = self.resolve(method, principal).await?;
                e.insert(encryptor);
            }
        }
        Ok(output)
    }

    pub async fn encrypt_value(
        &self,
        method: FactorEncryptMethod,
        value: &Value,
        principal: &Principal,
    ) -> Result<Value, DataError> {
        if method == FactorEncryptMethod::None {
            return Ok(value.clone());
        }
        self.resolve(method, principal).await?.encrypt(value)
    }

    pub async fn decrypt_value(
        &self,
        method: FactorEncryptMethod,
        value: &Value,
        principal: &Principal,
    ) -> Result<Value, DataError> {
        if method == FactorEncryptMethod::None {
            return Ok(value.clone());
        }
        self.resolve(method, principal).await?.decrypt(value)
    }
}
