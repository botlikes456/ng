use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;

use ng_model::{FactorEncryptMethod, KeyStore, TenantId, Value};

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
        register(
            "MASK-CENTER-3",
            Arc::new(CenterMasker::new(3).expect("constant mask size is valid")),
        );
        register(
            "MASK-CENTER-5",
            Arc::new(CenterMasker::new(5).expect("constant mask size is valid")),
        );
        register(
            "MASK-LAST-3",
            Arc::new(LastMasker::new(3).expect("constant mask size is valid")),
        );
        register(
            "MASK-LAST-6",
            Arc::new(LastMasker::new(6).expect("constant mask size is valid")),
        );
        register(
            "MASK-MONTH-DAY",
            Arc::new(DateMasker::new(true, true).expect("constant masker is valid")),
        );
        register(
            "MASK-MONTH",
            Arc::new(DateMasker::new(true, false).expect("constant masker is valid")),
        );
        register(
            "MASK-DAY",
            Arc::new(DateMasker::new(false, true).expect("constant masker is valid")),
        );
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;

    use super::*;

    struct FakeKeyStore {
        response: RwLock<Result<Option<KeyStore>, DataError>>,
        calls: AtomicUsize,
        queries: RwLock<Vec<(String, String)>>,
    }

    impl FakeKeyStore {
        fn new(response: Result<Option<KeyStore>, DataError>) -> Self {
            Self {
                response: RwLock::new(response),
                calls: AtomicUsize::new(0),
                queries: RwLock::new(Vec::new()),
            }
        }

        fn set_response(&self, response: Result<Option<KeyStore>, DataError>) {
            *self.response.write().unwrap() = response;
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl KeyStoreLookup for FakeKeyStore {
        async fn find_by_type(
            &self,
            key_type: &str,
            tenant_id: &TenantId,
        ) -> Result<Option<KeyStore>, DataError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.queries
                .write()
                .unwrap()
                .push((key_type.to_string(), tenant_id.to_string()));
            self.response.read().unwrap().clone()
        }
    }

    fn aes_key_store(params: Option<serde_json::Value>) -> KeyStore {
        KeyStore {
            tenant_id: TenantId::new("tenant-1"),
            key_type: "AES256-PKCS5-PADDING".to_string(),
            params,
            created_at: None,
            created_by: None,
        }
    }

    #[tokio::test]
    async fn invalid_aes_keys_leave_method_unregistered() {
        let service = EncryptionService::with_keys(None, "short", DEFAULT_AES_IV);
        // Constructing with an invalid IV also skips AES registration.
        let service_invalid_iv =
            EncryptionService::with_keys(None, DEFAULT_AES_KEY, "short");
        for service in [&service, &service_invalid_iv] {
            assert!(service.encryptors.contains_key("MD5"));
            assert!(!service.encryptors.contains_key("AES256-PKCS5-PADDING"));
        }
        let error = service
            .resolve(
                FactorEncryptMethod::Aes256Pkcs5Padding,
                &Principal::new("tenant-1"),
            )
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("is not registered"));
    }

    #[tokio::test]
    async fn register_encryptor_overrides_registered_method() {
        let mut service = EncryptionService::default();
        service.register_encryptor("MD5", Arc::new(MailMasker));
        let result = service
            .encrypt_value(
                FactorEncryptMethod::Md5,
                &Value::String("alice@example.com".into()),
                &Principal::new("tenant-1"),
            )
            .await
            .unwrap();
        assert_eq!(result, Value::String("*****@example.com".into()));
    }

    #[tokio::test]
    async fn resolve_and_invalidate_tenant_cache_entries() {
        let fake = Arc::new(FakeKeyStore::new(Ok(Some(aes_key_store(Some(
            serde_json::json!({
                "key": "k".repeat(32),
                "iv": "i".repeat(16),
            }),
        ))))));
        let service = Arc::new(EncryptionService::with_keys(
            Some(fake.clone()),
            DEFAULT_AES_KEY,
            DEFAULT_AES_IV,
        ));
        let tenant_one = Principal::new("tenant-1");
        let tenant_two = Principal::new("tenant-2");

        let first = service
            .resolve(FactorEncryptMethod::Aes256Pkcs5Padding, &tenant_one)
            .await
            .unwrap();
        assert_eq!(fake.calls(), 1);
        let cached = service
            .resolve(FactorEncryptMethod::Aes256Pkcs5Padding, &tenant_one)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &cached));
        assert_eq!(fake.calls(), 1);

        let other_tenant = service
            .resolve(FactorEncryptMethod::Aes256Pkcs5Padding, &tenant_two)
            .await
            .unwrap();
        assert_eq!(fake.calls(), 2);
        assert!(!Arc::ptr_eq(&first, &other_tenant));

        let queries = fake.queries.read().unwrap().clone();
        assert_eq!(
            queries,
            vec![
                (
                    "AES256-PKCS5-PADDING".to_string(),
                    "tenant-1".to_string()
                ),
                (
                    "AES256-PKCS5-PADDING".to_string(),
                    "tenant-2".to_string()
                ),
            ]
        );

        service.invalidate_tenant(&TenantId::new("tenant-1"));
        let refreshed = service
            .resolve(FactorEncryptMethod::Aes256Pkcs5Padding, &tenant_one)
            .await
            .unwrap();
        assert_eq!(fake.calls(), 3);
        assert!(!Arc::ptr_eq(&first, &refreshed));
        // Tenant two's cache entry survives invalidating tenant one.
        let cached_other = service
            .resolve(FactorEncryptMethod::Aes256Pkcs5Padding, &tenant_two)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&other_tenant, &cached_other));
        assert_eq!(fake.calls(), 3);

        // Custom key performs real encryption and decryption.
        let encrypted = service
            .encrypt_value(
                FactorEncryptMethod::Aes256Pkcs5Padding,
                &Value::String("hello".into()),
                &tenant_one,
            )
            .await
            .unwrap();
        let decrypted = service
            .decrypt_value(
                FactorEncryptMethod::Aes256Pkcs5Padding,
                &encrypted,
                &tenant_one,
            )
            .await
            .unwrap();
        assert_eq!(decrypted, Value::String("hello".into()));
    }

    #[tokio::test]
    async fn resolve_without_key_store_or_params_uses_base_encryptor() {
        let principal = Principal::new("tenant-1");

        let service = EncryptionService::default();
        let base = service
            .resolve(FactorEncryptMethod::Aes256Pkcs5Padding, &principal)
            .await
            .unwrap();
        assert_eq!(base.key_type(), "AES256-PKCS5-PADDING");

        let fake = Arc::new(FakeKeyStore::new(Ok(None)));
        let service = EncryptionService::with_keys(
            Some(fake.clone()),
            DEFAULT_AES_KEY,
            DEFAULT_AES_IV,
        );
        let resolved = service
            .resolve(FactorEncryptMethod::Aes256Pkcs5Padding, &principal)
            .await
            .unwrap();
        assert_eq!(resolved.key_type(), "AES256-PKCS5-PADDING");
        assert_eq!(fake.calls(), 1);

        fake.set_response(Ok(Some(aes_key_store(None))));
        let service = EncryptionService::with_keys(
            Some(fake.clone()),
            DEFAULT_AES_KEY,
            DEFAULT_AES_IV,
        );
        let resolved = service
            .resolve(FactorEncryptMethod::Aes256Pkcs5Padding, &principal)
            .await
            .unwrap();
        assert_eq!(resolved.key_type(), "AES256-PKCS5-PADDING");
        assert_eq!(fake.calls(), 2);

        // Methods that do not ask for params never touch the key store.
        let resolved = service
            .resolve(FactorEncryptMethod::Md5, &principal)
            .await
            .unwrap();
        assert_eq!(resolved.key_type(), "MD5");
        assert_eq!(fake.calls(), 2);
    }

    #[tokio::test]
    async fn resolve_propagates_key_store_and_particular_errors() {
        let principal = Principal::new("tenant-1");

        let fake = Arc::new(FakeKeyStore::new(Err(DataError::cipher("lookup failed"))));
        let service = EncryptionService::with_keys(
            Some(fake.clone()),
            DEFAULT_AES_KEY,
            DEFAULT_AES_IV,
        );
        let error = service
            .resolve(FactorEncryptMethod::Aes256Pkcs5Padding, &principal)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("lookup failed"));

        fake.set_response(Ok(Some(aes_key_store(Some(
            serde_json::json!({"key": "bad"}),
        )))));
        let service = EncryptionService::with_keys(
            Some(fake.clone()),
            DEFAULT_AES_KEY,
            DEFAULT_AES_IV,
        );
        let error = service
            .resolve(FactorEncryptMethod::Aes256Pkcs5Padding, &principal)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("AES parameter iv is missing"));
    }

    #[tokio::test]
    async fn resolve_methods_skips_none_and_duplicates() {
        let service = EncryptionService::default();
        let principal = Principal::new("tenant-1");
        let resolved = service
            .resolve_methods(
                [
                    FactorEncryptMethod::None,
                    FactorEncryptMethod::Md5,
                    FactorEncryptMethod::Md5,
                    FactorEncryptMethod::Sha256,
                ],
                &principal,
            )
            .await
            .unwrap();
        assert_eq!(resolved.len(), 2);
        assert!(resolved.contains_key(&FactorEncryptMethod::Md5));
        assert!(resolved.contains_key(&FactorEncryptMethod::Sha256));
        assert!(!resolved.contains_key(&FactorEncryptMethod::None));
    }

    #[tokio::test]
    async fn resolve_rejects_none_and_value_methods_short_circuit() {
        let service = EncryptionService::default();
        let principal = Principal::new("tenant-1");

        let error = service
            .resolve(FactorEncryptMethod::None, &principal)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("cannot resolve encryptor for method none"));

        let value = Value::String("plain".into());
        assert_eq!(
            service
                .encrypt_value(FactorEncryptMethod::None, &value, &principal)
                .await
                .unwrap(),
            value
        );
        assert_eq!(
            service
                .decrypt_value(FactorEncryptMethod::None, &value, &principal)
                .await
                .unwrap(),
            value
        );
    }
    #[tokio::test]
    async fn resolve_methods_and_value_helpers_propagate_resolve_errors() {
        let service = EncryptionService::with_keys(None, "short", "short");
        let principal = Principal::new("t1");
        assert!(service
            .resolve_methods([FactorEncryptMethod::Aes256Pkcs5Padding], &principal)
            .await
            .is_err());
        assert!(service
            .encrypt_value(
                FactorEncryptMethod::Aes256Pkcs5Padding,
                &Value::String("x".into()),
                &principal
            )
            .await
            .is_err());
        assert!(service
            .decrypt_value(
                FactorEncryptMethod::Aes256Pkcs5Padding,
                &Value::String("x".into()),
                &principal
            )
            .await
            .is_err());
    }

}
