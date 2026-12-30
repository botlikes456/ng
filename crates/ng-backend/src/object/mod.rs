pub(crate) mod adls;
pub(crate) mod http;
pub(crate) mod layout;
pub(crate) mod oss;
pub(crate) mod s3;
pub(crate) mod storage;
pub(crate) mod store;
pub(crate) mod xml;

use std::sync::Arc;

use async_trait::async_trait;
use ng_storage::{BackendKind, Storage, StorageConfig, StorageError, StorageFactory};

use adls::AdlsObjectStore;
use http::{HttpTransport, ReqwestTransport};
use oss::OssObjectStore;
use s3::S3ObjectStore;
use storage::storage_from_parts;

fn transport() -> Result<Arc<dyn HttpTransport>, StorageError> {
    let transport = ReqwestTransport::new().map_err(|message| StorageError::Connection {
        backend: BackendKind::FileSystem,
        message,
        retryable: true,
    })?;
    Ok(Arc::new(transport))
}

pub struct S3StorageFactory;

#[async_trait]
impl StorageFactory for S3StorageFactory {
    fn backend(&self) -> BackendKind {
        BackendKind::S3
    }

    async fn create(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>, StorageError> {
        let store = Arc::new(S3ObjectStore::from_config(config, transport()?)?);
        Ok(Arc::new(storage_from_parts(store, config, BackendKind::S3)?))
    }
}

pub struct OssStorageFactory;

#[async_trait]
impl StorageFactory for OssStorageFactory {
    fn backend(&self) -> BackendKind {
        BackendKind::Oss
    }

    async fn create(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>, StorageError> {
        let store = Arc::new(OssObjectStore::from_config(config, transport()?)?);
        Ok(Arc::new(storage_from_parts(store, config, BackendKind::Oss)?))
    }
}

pub struct AdlsStorageFactory;

#[async_trait]
impl StorageFactory for AdlsStorageFactory {
    fn backend(&self) -> BackendKind {
        BackendKind::Adls
    }

    async fn create(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>, StorageError> {
        let store = Arc::new(AdlsObjectStore::from_config(config, transport()?)?);
        Ok(Arc::new(storage_from_parts(store, config, BackendKind::Adls)?))
    }
}
