use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, ExchangeDeclareOptions, QueueBindOptions,
    QueueDeclareOptions,
};
use lapin::types::FieldTable;
use lapin::{Connection, ConnectionProperties, ExchangeKind};
use rskafka::BackoffConfig;
use rskafka::client::ClientBuilder;
use rskafka::client::consumer::{StartOffset, StreamConsumerBuilder};
use rskafka::client::partition::UnknownTopicHandling;
use serde::{Deserialize, Serialize};

use crate::kernel::surface::{ApiError, PipelineSurface};
use crate::model::{PipelineTriggerDataWithPat, PipelineTriggerResult};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KafkaSettings {
    #[serde(default)]
    pub bootstrap_servers: String,
    #[serde(default)]
    pub topics: Vec<String>,
}

impl KafkaSettings {
    pub fn brokers(&self) -> Vec<String> {
        self.bootstrap_servers
            .split(',')
            .map(str::trim)
            .filter(|broker| !broker.is_empty())
            .map(str::to_string)
            .collect()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RabbitmqSettings {
    #[serde(default)]
    pub host: String,
    #[serde(default)]
    pub port: u16,
    #[serde(default)]
    pub virtual_host: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default)]
    pub queue: String,
    #[serde(default)]
    pub durable: bool,
    #[serde(default)]
    pub auto_delete: bool,
}

impl RabbitmqSettings {
    pub fn connection_uri(&self) -> String {
        let virtual_host = if self.virtual_host.is_empty() {
            "%2f".to_string()
        } else {
            self.virtual_host.clone()
        };
        format!(
            "amqp://{}:{}@{}:{}/{}",
            self.username, self.password, self.host, self.port, virtual_host
        )
    }
}

pub fn decode_trigger_message(payload: &[u8]) -> Result<PipelineTriggerDataWithPat, ApiError> {
    serde_json::from_slice(payload)
        .map_err(|error| ApiError::bad_request(format!("invalid connector message: {error}")))
}

pub async fn handle_trigger_message(
    surface: &Arc<PipelineSurface>,
    payload: &[u8],
) -> Result<PipelineTriggerResult, ApiError> {
    let trigger_data = decode_trigger_message(payload)?;
    surface.handle_trigger_data_with_pat(trigger_data).await
}

pub struct KafkaConnector {
    surface: Arc<PipelineSurface>,
    settings: KafkaSettings,
}

impl KafkaConnector {
    pub fn new(surface: Arc<PipelineSurface>, settings: KafkaSettings) -> Self {
        Self { surface, settings }
    }

    pub async fn consume_once(&self) -> Result<(), ApiError> {
        consume_kafka_once(&self.surface, &self.settings, 100)
            .await
            .map(|_| ())
    }

    pub async fn run(self) {
        loop {
            if let Err(error) = self.consume_once().await {
                tracing::error!(%error, "Kafka connector failed, retrying");
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }
}

pub async fn consume_kafka_once(
    surface: &Arc<PipelineSurface>,
    settings: &KafkaSettings,
    max_messages: usize,
) -> Result<Vec<PipelineTriggerResult>, ApiError> {
    let brokers = settings.brokers();
    if brokers.is_empty() {
        return Err(ApiError::bad_request("Kafka bootstrapServers is required."));
    }
    if settings.topics.is_empty() {
        return Err(ApiError::bad_request("Kafka topics is required."));
    }
    let client = ClientBuilder::new(brokers)
        .client_id("watchmen-pipeline")
        .backoff_config(BackoffConfig {
            deadline: Some(Duration::from_secs(10)),
            max_backoff: Duration::from_secs(2),
            ..BackoffConfig::default()
        })
        .build()
        .await
        .map_err(|error| ApiError::internal(format!("Kafka connection failed: {error}")))?;
    let topics = client
        .list_topics()
        .await
        .map_err(|error| ApiError::internal(format!("Kafka metadata failed: {error}")))?;
    let mut results = Vec::new();
    'topics: for topic_name in &settings.topics {
        let partitions = topics
            .iter()
            .find(|topic| topic.name == *topic_name)
            .map(|topic| topic.partitions.clone())
            .unwrap_or_default();
        for partition in partitions {
            let partition_client = client
                .partition_client(topic_name.clone(), partition, UnknownTopicHandling::Retry)
                .await
                .map_err(|error| {
                    ApiError::internal(format!("Kafka partition client failed: {error}"))
                })?;
            let mut stream =
                StreamConsumerBuilder::new(Arc::new(partition_client), StartOffset::Earliest)
                    .with_max_wait_ms(100)
                    .build();
            while results.len() < max_messages {
                let Some(record) = stream.next().await else {
                    break;
                };
                let (record, _) = record.map_err(|error| {
                    ApiError::internal(format!("Kafka consume failed: {error}"))
                })?;
                let Some(value) = record.record.value else {
                    continue;
                };
                results.push(handle_trigger_message(surface, &value).await?);
                if results.len() >= max_messages {
                    break 'topics;
                }
            }
        }
    }
    Ok(results)
}

pub struct RabbitmqConnector {
    surface: Arc<PipelineSurface>,
    settings: RabbitmqSettings,
}

impl RabbitmqConnector {
    pub fn new(surface: Arc<PipelineSurface>, settings: RabbitmqSettings) -> Self {
        Self { surface, settings }
    }

    pub async fn run(self) {
        loop {
            if let Err(error) = self.run_once().await {
                tracing::error!(%error, "RabbitMQ connector failed, retrying");
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    pub async fn run_once(&self) -> Result<(), ApiError> {
        if self.settings.queue.trim().is_empty() {
            return Err(ApiError::bad_request("RabbitMQ queue is required."));
        }
        let connection = Connection::connect(
            &self.settings.connection_uri(),
            ConnectionProperties::default(),
        )
        .await
        .map_err(|error| ApiError::internal(format!("RabbitMQ connection failed: {error}")))?;
        let channel = connection
            .create_channel()
            .await
            .map_err(|error| ApiError::internal(format!("RabbitMQ channel failed: {error}")))?;
        let queue_name: lapin::types::ShortString = self.settings.queue.clone().into();
        let _queue = channel
            .queue_declare(
                queue_name.clone(),
                QueueDeclareOptions {
                    durable: self.settings.durable,
                    auto_delete: self.settings.auto_delete,
                    ..QueueDeclareOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(|error| {
                ApiError::internal(format!("RabbitMQ queue declare failed: {error}"))
            })?;
        channel
            .exchange_declare(
                queue_name.clone(),
                ExchangeKind::Direct,
                ExchangeDeclareOptions {
                    auto_delete: true,
                    ..ExchangeDeclareOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(|error| {
                ApiError::internal(format!("RabbitMQ exchange declare failed: {error}"))
            })?;
        channel
            .queue_bind(
                queue_name.clone(),
                queue_name.clone(),
                queue_name.clone(),
                QueueBindOptions::default(),
                FieldTable::default(),
            )
            .await
            .map_err(|error| ApiError::internal(format!("RabbitMQ queue bind failed: {error}")))?;
        let mut consumer = channel
            .basic_consume(
                queue_name.clone(),
                queue_name,
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await
            .map_err(|error| ApiError::internal(format!("RabbitMQ consume failed: {error}")))?;
        while let Some(delivery) = consumer.next().await {
            let delivery = delivery.map_err(|error| {
                ApiError::internal(format!("RabbitMQ delivery failed: {error}"))
            })?;
            let result = handle_trigger_message(&self.surface, &delivery.data).await;
            if result.is_ok() {
                delivery
                    .ack(BasicAckOptions::default())
                    .await
                    .map_err(|error| ApiError::internal(format!("RabbitMQ ack failed: {error}")))?;
            } else if let Err(error) = result {
                tracing::error!(%error, "RabbitMQ trigger message failed");
            }
        }
        Ok(())
    }
}
