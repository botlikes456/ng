use async_trait::async_trait;
use ng_storage::StorageError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ObjectMeta {
    pub key: String,
    pub size: u64,
    pub last_modified: Option<String>,
    pub etag: Option<String>,
    pub storage_class: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ListPage {
    pub objects: Vec<ObjectMeta>,
    pub continuation: Option<String>,
}

#[async_trait]
pub(crate) trait ObjectStore: Send + Sync {

    async fn put(&self, key: &str, bytes: Vec<u8>) -> Result<(), StorageError>;

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError>;

    async fn delete(&self, key: &str) -> Result<bool, StorageError>;

    async fn delete_prefix(&self, prefix: &str) -> Result<u64, StorageError>;

    async fn list(
        &self,
        prefix: &str,
        continuation: Option<String>,
        max_keys: Option<u32>,
    ) -> Result<ListPage, StorageError>;
}
