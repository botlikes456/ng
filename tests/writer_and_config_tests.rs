use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value as JsonValue, json};
use tokio::net::TcpListener;

use ng::kernel::{
    ELASTIC_SEARCH_WRITER_TYPE, ElasticSearchExternalWriter, ExternalWriter, ExternalWriterConfig,
    ExternalWriterParams, ExternalWriterRegistry, KAFKA_WRITER_TYPE, KafkaExternalWriter,
    STANDARD_WRITER_TYPE, StandardExternalWriter, register_prebuilt_writers,
    standard_writer_timeout_from_config,
};
use ng::model::{Row, Value};

#[derive(Clone, Default)]
struct Capture {
    requests: Arc<Mutex<Vec<(HeaderMap, JsonValue)>>>,
}

async fn hook(
    State(capture): State<Capture>,
    headers: HeaderMap,
    Json(body): Json<JsonValue>,
) -> impl IntoResponse {
    capture.requests.lock().unwrap().push((headers, body));
    StatusCode::OK
}

async fn fail_hook() -> impl IntoResponse {
    (StatusCode::INTERNAL_SERVER_ERROR, "upstream failed")
}

async fn slow_hook() -> impl IntoResponse {
    tokio::time::sleep(Duration::from_millis(200)).await;
    StatusCode::OK
}

fn row() -> Row {
    let mut row = Row::new();
    row.insert("name".into(), Value::String("n1".into()));
    row
}

fn params(url: Option<String>, pat: Option<&str>) -> ExternalWriterParams {
    ExternalWriterParams {
        pat: pat.map(str::to_string),
        url,
        event_code: Some("evt".into()),
        current_data: Some(row()),
        previous_data: Some(Row::new()),
        variables: Some(Row::new()),
    }
}

#[tokio::test]
async fn standard_http_writer_payload_pat_status_timeout_and_factory() {
    let capture = Capture::default();
    let app = Router::new()
        .route("/hook", post(hook))
        .route("/fail", post(fail_hook))
        .route("/slow", post(slow_hook))
        .with_state(capture.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let writer = StandardExternalWriter::new();
    assert_eq!(writer.timeout(), Duration::from_secs(60));
    let writer = StandardExternalWriter::new().with_timeout(Duration::from_secs(5));
    assert_eq!(writer.timeout(), Duration::from_secs(5));
    let result = writer
        .run(params(
            Some(format!("http://{address}/hook")),
            Some("  token-xyz  "),
        ))
        .await
        .unwrap();
    assert!(result);
    let requests = capture.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 1);
    let (headers, body) = &requests[0];
    assert_eq!(
        headers.get("authorization").and_then(|v| v.to_str().ok()),
        Some("PAT token-xyz")
    );
    assert_eq!(
        headers.get("content-type").and_then(|v| v.to_str().ok()),
        Some("application/json")
    );
    assert_eq!(
        body,
        &json!({
            "code": "evt",
            "data": {"name": "n1"},
            "triggerType": "insert"
        })
    );

    // Non-200 still returns true, mirroring Python StandardExternalWriter.
    let result = writer
        .run(params(Some(format!("http://{address}/fail")), None))
        .await
        .unwrap();
    assert!(result);

    // Missing current data and missing URL are errors.
    let mut empty = params(Some(format!("http://{address}/hook")), None);
    empty.current_data = None;
    assert!(writer.run(empty).await.is_err());
    let mut no_url = params(None, None);
    no_url.previous_data = None;
    assert!(writer.run(no_url).await.is_err());
    assert!(
        writer
            .run(params(Some("http://127.0.0.1:1/hook".into()), None))
            .await
            .is_err()
    );

    // Timeout.
    let slow = StandardExternalWriter::new().with_timeout(Duration::from_millis(50));
    let started = Instant::now();
    let error = slow
        .run(params(Some(format!("http://{address}/slow")), None))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("request failed") || error.to_string().contains("timed out"),
        "{error}"
    );
    assert!(started.elapsed() < Duration::from_millis(180));

    // Factory timeout option parsing.
    let mut options = Row::new();
    options.insert("timeoutSecs".into(), Value::Int(7));
    let config = ExternalWriterConfig {
        writer_type: STANDARD_WRITER_TYPE.into(),
        options: options.clone(),
        ..ExternalWriterConfig::default()
    };
    assert_eq!(
        standard_writer_timeout_from_config(&config),
        Duration::from_secs(7)
    );
    let mut invalid_options = Row::new();
    invalid_options.insert("timeoutSecs".into(), Value::Int(0));
    let invalid_config = ExternalWriterConfig {
        writer_type: STANDARD_WRITER_TYPE.into(),
        options: invalid_options,
        ..ExternalWriterConfig::default()
    };
    assert_eq!(
        standard_writer_timeout_from_config(&invalid_config),
        Duration::from_secs(60)
    );

    // Prebuilt registry registration and factory creation.
    let registry = ExternalWriterRegistry::new();
    register_prebuilt_writers(&registry);
    let standard = registry
        .create_writer(STANDARD_WRITER_TYPE, &config)
        .unwrap();
    assert!(
        standard
            .run(params(Some(format!("http://{address}/hook")), None))
            .await
            .unwrap()
    );
    assert!(
        registry
            .create_writer(KAFKA_WRITER_TYPE, &ExternalWriterConfig::default())
            .is_ok()
    );
    assert!(
        registry
            .create_writer(ELASTIC_SEARCH_WRITER_TYPE, &ExternalWriterConfig::default())
            .is_ok()
    );
    assert!(
        registry
            .create_writer("missing-writer", &ExternalWriterConfig::default())
            .is_err()
    );
    server.abort();
}

#[tokio::test]
async fn kafka_and_elastic_writer_buildin_behaviors() {
    let writer = KafkaExternalWriter::new();
    let error = writer
        .run(ExternalWriterParams::default())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Invalid Kafka URL format"));
    let error = writer
        .run(ExternalWriterParams {
            url: Some("http://broker".into()),
            ..ExternalWriterParams::default()
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Invalid Kafka URL format"));
    let error = writer
        .run(ExternalWriterParams {
            url: Some("kafka://".into()),
            ..ExternalWriterParams::default()
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("no brokers"));
    let error = writer
        .run(ExternalWriterParams {
            url: Some("kafka://localhost:9092".into()),
            ..ExternalWriterParams::default()
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("current data is none"));
    let error = writer
        .run(ExternalWriterParams {
            url: Some("kafka://localhost:9092".into()),
            current_data: Some(row()),
            pat: Some("   ".into()),
            ..ExternalWriterParams::default()
        })
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Kafka topic name cannot be empty")
    );
    let elastic = ElasticSearchExternalWriter;
    assert!(elastic.run(ExternalWriterParams::default()).await.unwrap());
    assert!(
        elastic
            .run(ExternalWriterParams {
                event_code: Some("e".into()),
                current_data: Some(row()),
                ..ExternalWriterParams::default()
            })
            .await
            .unwrap()
    );
}
