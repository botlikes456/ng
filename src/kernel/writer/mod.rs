pub mod builtin;

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;

use crate::model::{ExternalWriterId, Row, TenantId};

use super::error::KernelError;

#[derive(Clone, Debug, Default)]
pub struct ExternalWriterParams {
    pub pat: Option<String>,
    pub url: Option<String>,
    pub event_code: Option<String>,
    pub current_data: Option<Row>,
    pub previous_data: Option<Row>,
    pub variables: Option<Row>,
}

#[async_trait]
pub trait ExternalWriter: Send + Sync {
    async fn run(&self, params: ExternalWriterParams) -> Result<bool, KernelError>;
}

#[derive(Clone, Debug, Default)]
pub struct ExternalWriterConfig {
    pub writer_type: String,
    pub pat: Option<String>,
    pub url: Option<String>,
    pub options: Row,
}

#[derive(Clone, Debug, Default)]
pub struct ExternalWriterRecord {
    pub writer_id: ExternalWriterId,
    pub writer_code: String,
    pub writer_type: String,
    pub pat: Option<String>,
    pub url: Option<String>,
    pub tenant_id: Option<TenantId>,
    pub options: Row,
}

pub trait ExternalWriterFactory: Send + Sync {
    fn writer_type(&self) -> &'static str;

    fn create(&self, config: &ExternalWriterConfig)
    -> Result<Arc<dyn ExternalWriter>, KernelError>;
}

#[derive(Clone)]
pub struct RegisteredWriter {
    pub writer: Arc<dyn ExternalWriter>,
    pub pat: Option<String>,
    pub url: Option<String>,
}

pub struct ExternalWriterRegistry {
    factories: RwLock<HashMap<String, Arc<dyn ExternalWriterFactory>>>,
    writers: RwLock<HashMap<ExternalWriterId, RegisteredWriter>>,
}

impl Default for ExternalWriterRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ExternalWriterRegistry {
    pub fn new() -> Self {
        Self {
            factories: RwLock::new(HashMap::new()),
            writers: RwLock::new(HashMap::new()),
        }
    }

    pub fn register_factory(&self, factory: Arc<dyn ExternalWriterFactory>) {
        self.factories
            .write()
            .expect("writer registry lock poisoned")
            .insert(factory.writer_type().to_string(), factory);
    }

    pub fn create_writer(
        &self,
        writer_type: &str,
        config: &ExternalWriterConfig,
    ) -> Result<Arc<dyn ExternalWriter>, KernelError> {
        let factory = self
            .factories
            .read()
            .expect("writer registry lock poisoned")
            .get(writer_type)
            .cloned()
            .ok_or_else(|| {
                KernelError::writer(format!(
                    "external writer factory[type={writer_type}] is not registered"
                ))
            })?;
        factory.create(config)
    }

    pub fn register_writer(
        &self,
        writer_id: impl Into<ExternalWriterId>,
        writer: Arc<dyn ExternalWriter>,
    ) {
        self.writers
            .write()
            .expect("writer registry lock poisoned")
            .insert(
                writer_id.into(),
                RegisteredWriter {
                    writer,
                    pat: None,
                    url: None,
                },
            );
    }

    pub fn register_record(&self, record: &ExternalWriterRecord, writer: Arc<dyn ExternalWriter>) {
        self.writers
            .write()
            .expect("writer registry lock poisoned")
            .insert(
                record.writer_id.clone(),
                RegisteredWriter {
                    writer,
                    pat: record.pat.clone(),
                    url: record.url.clone(),
                },
            );
    }

    pub fn find_writer(&self, writer_id: &ExternalWriterId) -> Option<RegisteredWriter> {
        self.writers
            .read()
            .expect("writer registry lock poisoned")
            .get(writer_id)
            .cloned()
    }

    pub fn has_writer(&self, writer_id: &ExternalWriterId) -> bool {
        self.writers
            .read()
            .expect("writer registry lock poisoned")
            .contains_key(writer_id)
    }
}

pub use builtin::{
    ELASTIC_SEARCH_WRITER_TYPE, ElasticSearchExternalWriter, KAFKA_WRITER_TYPE,
    KafkaExternalWriter, STANDARD_WRITER_TYPE, StandardExternalWriter, register_prebuilt_writers,
    standard_writer_timeout_from_config,
};
