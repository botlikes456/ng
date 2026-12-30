use std::collections::HashMap;
use std::sync::Arc;

use axum::http::StatusCode;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};

use crate::surface::{ApiError, PipelineSurface};

fn serialize_json_value<T: Serialize>(value: &T) -> Result<JsonValue, ApiError> {
    serde_json::to_value(value)
        .map_err(|error| ApiError::internal(format!("trigger result serialization failed: {error}")))
}
use ng_model::{PipelineTriggerData, PipelineTriggerDataWithPat, PipelineTriggerResult};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerlessResponse {
    pub status_code: u16,
    pub body: JsonValue,
}

impl ServerlessResponse {
    pub fn ok(body: JsonValue) -> Self {
        Self {
            status_code: StatusCode::OK.as_u16(),
            body,
        }
    }

    pub fn error(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status_code: status.as_u16(),
            body: json!({ "detail": message.into() }),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FunctionUrlEvent {
    #[serde(default)]
    pub raw_path: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub is_base64_encoded: bool,
}

impl FunctionUrlEvent {
    fn body_bytes(&self) -> Result<Vec<u8>, ApiError> {
        let Some(body) = &self.body else {
            return Err(ApiError::bad_request("request body is required"));
        };
        if self.is_base64_encoded {
            base64::engine::general_purpose::STANDARD
                .decode(body)
                .map_err(|error| ApiError::bad_request(format!("invalid base64 body: {error}")))
        } else {
            Ok(body.as_bytes().to_vec())
        }
    }

    fn authorization_token(&self) -> Result<String, ApiError> {
        let header = self
            .headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case("authorization"))
            .map(|(_, value)| value.as_str())
            .ok_or_else(|| ApiError::bad_request("PAT not found."))?;
        let token = header
            .split_whitespace()
            .nth(1)
            .ok_or_else(|| ApiError::bad_request("PAT not found."))?;
        Ok(token.to_string())
    }
}

pub async fn handle_function_url(
    surface: &Arc<PipelineSurface>,
    event: &FunctionUrlEvent,
) -> ServerlessResponse {
    match handle_function_url_inner(surface, event).await {
        Ok(response) => response,
        Err(error) => ServerlessResponse::error(error.status, error.message),
    }
}

async fn handle_function_url_inner(
    surface: &Arc<PipelineSurface>,
    event: &FunctionUrlEvent,
) -> Result<ServerlessResponse, ApiError> {
    match event.raw_path.as_str() {
        "/pipeline/data" => {
            let token = event.authorization_token()?;
            let bytes = event.body_bytes()?;
            let mut trigger: PipelineTriggerData = serde_json::from_slice(&bytes)
                .map_err(|error| ApiError::bad_request(format!("invalid trigger body: {error}")))?;
            if trigger.trace_id.is_none() {
                trigger.trace_id = None;
            }
            let result = surface
                .handle_trigger_data_with_pat(PipelineTriggerDataWithPat {
                    trigger,
                    pat: Some(token),
                })
                .await?;
            let body = serialize_json_value(&result)?;
            Ok(ServerlessResponse::ok(body))
        }
        "/collector/trigger/event"
        | "/collector/trigger/event/table"
        | "/collector/trigger/event/record"
        | "/collector/trigger/event/schedule"
        | "/collector/trigger/event/pipeline"
        | "/collector/trigger/online" => Err(ApiError::not_found(
            "collector trigger endpoints are not available in the core pipeline crate",
        )),
        other => Err(ApiError::not_found(format!("not supported path[{other}]"))),
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct S3Object {
    #[serde(default)]
    pub key: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct S3Bucket {
    #[serde(default)]
    pub name: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct S3EventRecordInner {
    #[serde(default)]
    pub bucket: S3Bucket,
    #[serde(default)]
    pub object: S3Object,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct S3EventRecord {
    #[serde(default)]
    pub s3: S3EventRecordInner,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct S3Event {
    #[serde(default)]
    pub records: Vec<S3EventRecord>,
}

pub fn extract_s3_tenant_id(key: &str) -> Option<String> {
    let parts = key.split('/').collect::<Vec<_>>();
    if parts.len() >= 3 && parts[0] == "monitor" {
        Some(parts[1].to_string())
    } else {
        None
    }
}

/// Parses and dispatches the JSON object loaded from an S3 object.
pub async fn handle_s3_object(
    surface: &Arc<PipelineSurface>,
    object_body: &[u8],
) -> Result<PipelineTriggerResult, ApiError> {
    let trigger: PipelineTriggerDataWithPat = serde_json::from_slice(object_body)
        .map_err(|error| ApiError::bad_request(format!("invalid S3 trigger payload: {error}")))?;
    surface.handle_trigger_data_with_pat(trigger).await
}

/// Handles the S3 event records by invoking `load_object` for each record key.
pub async fn handle_s3_event<F, Fut>(
    surface: &Arc<PipelineSurface>,
    event: &S3Event,
    load_object: F,
) -> Vec<Result<PipelineTriggerResult, ApiError>>
where
    F: Fn(String) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, ApiError>>,
{
    let mut results = Vec::new();
    for record in &event.records {
        let key = record.s3.object.key.clone();
        let outcome = match load_object(key).await {
            Ok(body) => handle_s3_object(surface, &body).await,
            Err(error) => Err(error),
        };
        results.push(outcome);
    }
    results
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SqsRecord {
    #[serde(default)]
    pub body: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SqsEvent {
    #[serde(default)]
    pub records: Vec<SqsRecord>,
}

pub async fn handle_sqs_message(
    surface: &Arc<PipelineSurface>,
    message_body: &[u8],
) -> Result<PipelineTriggerResult, ApiError> {
    let trigger: PipelineTriggerDataWithPat = serde_json::from_slice(message_body)
        .map_err(|error| ApiError::bad_request(format!("invalid SQS trigger payload: {error}")))?;
    surface.handle_trigger_data_with_pat(trigger).await
}

pub async fn handle_sqs_event(
    surface: &Arc<PipelineSurface>,
    event: &SqsEvent,
) -> Vec<Result<PipelineTriggerResult, ApiError>> {
    let mut results = Vec::new();
    for record in &event.records {
        results.push(handle_sqs_message(surface, record.body.as_bytes()).await);
    }
    results
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventBridgeEvent {
    #[serde(default)]
    pub tenant_id: String,
    #[serde(default)]
    pub listener: String,
}

/// Dispatches an EventBridge event to a collector listener callback.
pub async fn handle_event_bridge<F, Fut>(
    event: &EventBridgeEvent,
    listener: F,
) -> Result<(), ApiError>
where
    F: FnOnce(String, String) -> Fut,
    Fut: std::future::Future<Output = Result<(), ApiError>>,
{
    if event.tenant_id.trim().is_empty() {
        return Err(ApiError::bad_request("tenant_id is required"));
    }
    listener(event.tenant_id.clone(), event.listener.clone()).await
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FailingSerialize;

    impl Serialize for FailingSerialize {
        fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            Err(serde::ser::Error::custom("boom"))
        }
    }

    #[test]
    fn serialize_json_value_reports_errors() {
        let error = serialize_json_value(&FailingSerialize).unwrap_err();
        assert!(error.message.contains("serialization failed"));
    }
}
