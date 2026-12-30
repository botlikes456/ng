use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use rskafka::BackoffConfig;
use rskafka::client::ClientBuilder;
use rskafka::client::partition::{Compression, UnknownTopicHandling};
use rskafka::record::Record;

use crate::error::KernelError;

use super::{
    ExternalWriter, ExternalWriterConfig, ExternalWriterFactory, ExternalWriterParams,
    ExternalWriterRegistry,
};

pub const STANDARD_WRITER_TYPE: &str = "standard-writer";
pub const KAFKA_WRITER_TYPE: &str = "kafka-writer";
pub const ELASTIC_SEARCH_WRITER_TYPE: &str = "elastic-search-writer";

fn writer_error(message: impl Into<String>) -> KernelError {
    KernelError::writer(message)
}

fn client_build_error(error: impl std::fmt::Display) -> KernelError {
    writer_error(format!("failed to build HTTP client: {error}"))
}

/// Built-in HTTP external writer. Sends the same payload shape as Python
/// `StandardExternalWriter`: `{code, data, triggerType}`.
pub struct StandardExternalWriter {
    timeout: Duration,
}

impl Default for StandardExternalWriter {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(60),
        }
    }
}

impl StandardExternalWriter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }
}

pub fn standard_writer_timeout_from_config(config: &ExternalWriterConfig) -> Duration {
    let timeout_secs = config
        .options
        .get("timeoutSecs")
        .or_else(|| config.options.get("timeout_secs"))
        .and_then(ng_model::Value::as_i64)
        .filter(|value| *value > 0)
        .map(|value| value as u64)
        .unwrap_or(60);
    Duration::from_secs(timeout_secs)
}

#[async_trait]
impl ExternalWriter for StandardExternalWriter {
    async fn run(&self, params: ExternalWriterParams) -> Result<bool, KernelError> {
        let Some(current_data) = params.current_data.clone() else {
            return Err(writer_error(
                "Fire standard external writer when previous and current are none is not supported.",
            ));
        };
        let Some(url) = params.url.clone().filter(|url| !url.trim().is_empty()) else {
            return Err(writer_error("standard external writer url is required"));
        };
        let payload = serde_json::json!({
            "code": params.event_code,
            "data": ng_model::row_to_json(&current_data),
            "triggerType": "insert",
        });
        let client = reqwest::Client::builder()
            .timeout(self.timeout)
            .build()
            .map_err(client_build_error)?;
        let mut request = client
            .post(url.trim())
            .header("Content-Type", "application/json")
            .json(&payload);
        if let Some(pat) = params
            .pat
            .as_deref()
            .map(str::trim)
            .filter(|pat| !pat.is_empty())
        {
            request = request.header("Authorization", format!("PAT {pat}"));
        }
        let response = request.send().await.map_err(|error| {
            writer_error(format!("standard external writer request failed: {error}"))
        })?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if status == reqwest::StatusCode::OK {
            tracing::info!(%body, "standard external writer delivered");
        } else {
            tracing::error!(%status, %body, "standard external writer returned non-success status");
        }
        Ok(true)
    }
}

#[derive(Default)]
pub struct StandardExternalWriterFactory;

impl ExternalWriterFactory for StandardExternalWriterFactory {
    fn writer_type(&self) -> &'static str {
        STANDARD_WRITER_TYPE
    }

    fn create(
        &self,
        config: &ExternalWriterConfig,
    ) -> Result<Arc<dyn ExternalWriter>, KernelError> {
        Ok(Arc::new(
            StandardExternalWriter::new().with_timeout(standard_writer_timeout_from_config(config)),
        ))
    }
}

/// Built-in Kafka external writer backed by `rskafka`.
pub struct KafkaExternalWriter;

impl Default for KafkaExternalWriter {
    fn default() -> Self {
        Self
    }
}

impl KafkaExternalWriter {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl ExternalWriter for KafkaExternalWriter {
    async fn run(&self, params: ExternalWriterParams) -> Result<bool, KernelError> {
        let Some(url) = params.url.as_deref() else {
            return Err(writer_error(
                "Invalid Kafka URL format: None. Use 'kafka://broker1:9092,broker2:9092'",
            ));
        };
        if !url.starts_with("kafka://") {
            return Err(writer_error(format!(
                "Invalid Kafka URL format: {url}. Use 'kafka://broker1:9092,broker2:9092'"
            )));
        }
        let brokers = url["kafka://".len()..].trim();
        if brokers.is_empty() {
            return Err(writer_error(
                "Invalid Kafka URL format: no brokers. Use 'kafka://broker1:9092,broker2:9092'",
            ));
        }
        let Some(current_data) = params.current_data.as_ref() else {
            return Err(writer_error(
                "Fire Kafka external writer when current data is none is not supported.",
            ));
        };
        let topic = params
            .pat
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                writer_error("Kafka topic name cannot be empty (check 'pat' parameter)")
            })?
            .to_string();
        let payload = ng_model::row_to_json(current_data)
            .to_string()
            .into_bytes();
        let broker_list = brokers
            .split(',')
            .map(str::trim)
            .filter(|broker| !broker.is_empty())
            .map(str::to_string)
            .collect::<Vec<_>>();
        let client = ClientBuilder::new(broker_list)
            .client_id("watchmen-pipeline")
            .backoff_config(BackoffConfig {
                deadline: Some(Duration::from_secs(30)),
                max_backoff: Duration::from_secs(5),
                ..BackoffConfig::default()
            })
            .build()
            .await
            .map_err(|error| {
                writer_error(format!("Kafka producer initialization failed: {error}"))
            })?;
        let partition = client
            .list_topics()
            .await
            .ok()
            .and_then(|topics| {
                topics
                    .into_iter()
                    .find(|candidate| candidate.name == topic)
                    .and_then(|candidate| candidate.partitions.first().copied())
            })
            .unwrap_or(0);
        let partition_client = client
            .partition_client(topic.clone(), partition, UnknownTopicHandling::Retry)
            .await
            .map_err(|error| writer_error(format!("Kafka partition lookup failed: {error}")))?;
        let record = Record {
            key: None,
            value: Some(payload),
            headers: BTreeMap::new(),
            timestamp: Utc::now(),
        };
        partition_client
            .produce(vec![record], Compression::NoCompression)
            .await
            .map_err(|error| writer_error(format!("Kafka message delivery failed: {error}")))?;
        Ok(true)
    }
}

#[derive(Default)]
pub struct KafkaExternalWriterFactory;

impl ExternalWriterFactory for KafkaExternalWriterFactory {
    fn writer_type(&self) -> &'static str {
        KAFKA_WRITER_TYPE
    }

    fn create(
        &self,
        _config: &ExternalWriterConfig,
    ) -> Result<Arc<dyn ExternalWriter>, KernelError> {
        Ok(Arc::new(KafkaExternalWriter::new()))
    }
}

/// Upstream Elasticsearch writer is a TODO no-op; keep the same behavior.
pub struct ElasticSearchExternalWriter;

#[async_trait]
impl ExternalWriter for ElasticSearchExternalWriter {
    async fn run(&self, _params: ExternalWriterParams) -> Result<bool, KernelError> {
        Ok(true)
    }
}

#[derive(Default)]
pub struct ElasticSearchExternalWriterFactory;

impl ExternalWriterFactory for ElasticSearchExternalWriterFactory {
    fn writer_type(&self) -> &'static str {
        ELASTIC_SEARCH_WRITER_TYPE
    }

    fn create(
        &self,
        _config: &ExternalWriterConfig,
    ) -> Result<Arc<dyn ExternalWriter>, KernelError> {
        Ok(Arc::new(ElasticSearchExternalWriter))
    }
}

/// Registers the built-in external writer factories.
pub fn register_prebuilt_writers(registry: &ExternalWriterRegistry) {
    registry.register_factory(Arc::new(StandardExternalWriterFactory));
    registry.register_factory(Arc::new(KafkaExternalWriterFactory));
    registry.register_factory(Arc::new(ElasticSearchExternalWriterFactory));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_build_error_maps_to_writer_error() {
        let error = client_build_error("boom");
        assert!(error.to_string().contains("failed to build HTTP client: boom"));
    }
}
