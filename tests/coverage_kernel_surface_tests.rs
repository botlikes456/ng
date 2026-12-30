use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use chrono::{NaiveDate, NaiveDateTime};
use http_body_util::BodyExt;
use serde_json::{Value as JsonValue, json};
use tower::ServiceExt;

use ng::backend::memory::MemoryStorage;
use ng::data::{
    DataContext, DataError, FixedClock, PipelineService, Principal, SequenceIdGenerator,
    StaticStorageResolver, TopicService, metadata_schema,
};
use ng::kernel::monitor_log::{MonitorLogSink, TopicMonitorLogSink};
use ng::kernel::surface::agent::{
    AgentPipelineTopicResolver, AgentPipelineYaml, build_pipeline_from_agent,
    dump_agent_pipeline_view_yaml, joint_to_agent_view, parameter_to_agent_view,
    to_agent_pipeline_view,
};
use ng::kernel::surface::connectors::{
    KafkaConnector, KafkaSettings, RabbitmqConnector, RabbitmqSettings, consume_kafka_once,
    decode_trigger_message, handle_trigger_message,
};
use ng::kernel::surface::serverless::{
    EventBridgeEvent, FunctionUrlEvent, S3Event, S3EventRecord, S3EventRecordInner, S3Object,
    SqsEvent, SqsRecord, extract_s3_tenant_id, handle_event_bridge, handle_function_url,
    handle_s3_event, handle_s3_object, handle_sqs_event, handle_sqs_message,
};
use ng::kernel::topic_snapshot::{
    TopicSnapshotJobLockService, TopicSnapshotSchedulerService, as_snapshot_task_topic_name,
};
use ng::kernel::trigger::TriggerPortSlot;
use ng::kernel::{
    ApiError, ELASTIC_SEARCH_WRITER_TYPE, ElasticSearchExternalWriter, Engine, ExternalWriter,
    ExternalWriterConfig, ExternalWriterParams, ExternalWriterRecord, ExternalWriterRegistry,
    KAFKA_WRITER_TYPE, KafkaExternalWriter, KernelConfig, KernelError, KernelRuntime,
    NoopMonitorLogSink, PipelineMonitorLogDataService, PipelineSurface, STANDARD_WRITER_TYPE,
    StandardExternalWriter, TriggerOutcome, TriggerPort, TriggerRequest, build_router,
    register_prebuilt_writers, route_paths, standard_writer_timeout_from_config,
};
use ng::model::{
    AccumulateMode, AlarmActionSeverity, Factor, FactorType, MappingFactor, MonitorLogInsightCriteria,
    MonitorLogStatsCriteria, Parameter, ParameterCondition, ParameterExpression,
    ParameterExpressionOperator, ParameterJoint, ParameterJointType, Pipeline, PipelineAction,
    PipelineId, PipelineMonitorLogCriteria, PipelineStage, PipelineTriggerData,
    PipelineTriggerType, PipelineUnit, Row, TenantId, Topic, TopicId,
    TopicKind, TopicSnapshotScheduler, TopicType, Value,
};
use ng::storage::{SchemaChange, Storage};

struct Harness {
    data: Arc<dyn Storage>,
    context: DataContext,
    topics: Arc<TopicService>,
    pipelines: Arc<PipelineService>,
    resolver: Arc<StaticStorageResolver>,
    surface: Arc<PipelineSurface>,
    router: Router,
}

fn fixed_context(tenant: &str, id_base: i64) -> DataContext {
    DataContext::new(Principal::new(tenant).with_user("u-1", "user"))
        .with_ids(Arc::new(SequenceIdGenerator::new(id_base)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )))
}

async fn setup() -> Harness {
    let data = Arc::new(MemoryStorage::new());
    let metadata = Arc::new(MemoryStorage::new());
    for spec in metadata_schema::metadata_table_specs() {
        metadata
            .apply_schema(&SchemaChange::create_table(spec))
            .await
            .unwrap();
    }
    let resolver = Arc::new(StaticStorageResolver::new());
    resolver.insert("ds1", data.clone(), None);
    let context = fixed_context("tenant-1", 10_000);
    let topics = Arc::new(TopicService::new(metadata.clone(), resolver.clone()));
    let pipelines = Arc::new(PipelineService::new(metadata.clone()));
    let schedulers = Arc::new(TopicSnapshotSchedulerService::new(metadata.clone()));
    let locks = Arc::new(TopicSnapshotJobLockService::new(metadata.clone()));
    let writers = Arc::new(ExternalWriterRegistry::new());
    register_prebuilt_writers(&writers);
    let runtime = Arc::new(KernelRuntime::new(
        topics.clone(),
        pipelines.clone(),
        resolver.clone(),
        writers,
        KernelConfig::default(),
    ));
    let engine = Engine::new(runtime, context.clone());
    let surface = Arc::new(PipelineSurface::new(
        engine,
        topics.clone(),
        pipelines.clone(),
        schedulers,
        locks,
        resolver.clone(),
        context.clone(),
    ));
    let router = build_router(surface.clone()).await;
    Harness {
        data,
        context,
        topics,
        pipelines,
        resolver,
        surface,
        router,
    }
}

fn topic(name: &str, topic_type: TopicType, factors: Vec<Factor>) -> Topic {
    Topic {
        name: name.to_string(),
        topic_type,
        kind: TopicKind::Business,
        data_source_id: Some("ds1".into()),
        factors,
        ..Topic::default()
    }
}

fn factor(name: &str, factor_type: FactorType) -> Factor {
    Factor::new("", name, factor_type)
}

fn factor_id(topic: &Topic, name: &str) -> String {
    topic
        .factors
        .iter()
        .find(|f| f.name == name)
        .unwrap()
        .factor_id
        .to_string()
}

async fn create_topic(harness: &Harness, mut topic: Topic) -> Topic {
    harness
        .topics
        .create(&mut topic, &harness.context)
        .await
        .unwrap()
}

async fn create_pipeline(harness: &Harness, mut pipeline: Pipeline) -> Pipeline {
    harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap()
}

fn insert_row_pipeline(source: &Topic, target: &Topic, name: &str) -> Pipeline {
    Pipeline {
        topic_id: source.topic_id.clone(),
        name: name.to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".into(),
            units: vec![PipelineUnit {
                name: "u".into(),
                actions: vec![PipelineAction::InsertRow {
                    action_id: Default::default(),
                    topic_id: target.topic_id.clone(),
                    accumulate_mode: AccumulateMode::Standard,
                    mapping: vec![
                        MappingFactor {
                            source: Some(Parameter::topic_factor(
                                source.topic_id.clone(),
                                factor_id(source, "key"),
                            )),
                            factor_id: factor_id(target, "key").into(),
                            arithmetic: None,
                        },
                        MappingFactor {
                            source: Some(Parameter::topic_factor(
                                source.topic_id.clone(),
                                factor_id(source, "amount"),
                            )),
                            factor_id: factor_id(target, "amount").into(),
                            arithmetic: None,
                        },
                    ],
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    }
}

async fn create_monitor_topic(harness: &Harness) {
    let mut monitor = Topic {
        name: "raw_pipeline_monitor_log".into(),
        topic_type: TopicType::Raw,
        kind: TopicKind::System,
        data_source_id: Some("ds1".into()),
        ..Topic::default()
    };
    harness
        .topics
        .create(&mut monitor, &harness.context)
        .await
        .unwrap();
}

async fn send_json(
    router: &Router,
    method: Method,
    uri: &str,
    body: Option<JsonValue>,
) -> (StatusCode, JsonValue) {
    let mut builder = Request::builder().method(method).uri(uri);
    let request_body = match body {
        Some(body) => {
            builder = builder.header("content-type", "application/json");
            Body::from(serde_json::to_vec(&body).unwrap())
        }
        None => Body::empty(),
    };
    let response = router
        .clone()
        .oneshot(builder.body(request_body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let value = serde_json::from_slice::<JsonValue>(&bytes).unwrap_or(JsonValue::Null);
    (status, value)
}

async fn send_raw_bytes(
    router: &Router,
    method: Method,
    uri: &str,
    content_type: &str,
    body: Vec<u8>,
) -> (StatusCode, Vec<u8>) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", content_type)
        .body(Body::from(body))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, bytes.to_vec())
}

async fn send_raw(
    router: &Router,
    method: Method,
    uri: &str,
    content_type: &str,
    body: String,
) -> (StatusCode, String) {
    let (status, bytes) = send_raw_bytes(router, method, uri, content_type, body.into_bytes()).await;
    (status, String::from_utf8_lossy(&bytes).to_string())
}

fn dt(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> NaiveDateTime {
    NaiveDate::from_ymd_opt(year, month, day)
        .unwrap()
        .and_hms_opt(hour, minute, second)
        .unwrap()
}

fn status_of(error: &ApiError) -> StatusCode {
    error.status
}

fn unwrap_api_err<T>(result: Result<T, ApiError>) -> ApiError {
    match result {
        Ok(_) => panic!("expected an API error"),
        Err(error) => error,
    }
}

fn topic_condition(topic_name: &str, factor_name: &str) -> JsonValue {
    json!({
        "left": {
            "kind": "topic",
            "topicName": topic_name,
            "factorName": factor_name
        },
        "operator": "equals",
        "right": {"kind": "constant", "value": "k"}
    })
}

fn condition_joint(topic_name: &str, factor_name: &str) -> JsonValue {
    json!({
        "jointType": "and",
        "filters": [topic_condition(topic_name, factor_name)]
    })
}

#[test]
fn api_error_mapping_display_and_conversions() {
    let forbidden = ApiError::forbidden("no access");
    assert_eq!(status_of(&forbidden), StatusCode::FORBIDDEN);
    assert_eq!(forbidden.message, "no access");
    assert_eq!(forbidden.to_string(), "no access");
    let display_error: &dyn std::error::Error = &forbidden;
    assert_eq!(display_error.to_string(), "no access");

    let conflict = ApiError::conflict("duplicate");
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    let internal = ApiError::internal("boom");
    assert_eq!(internal.status, StatusCode::INTERNAL_SERVER_ERROR);

    let not_found = ApiError::from_data(DataError::NotFound {
        entity: "topic".into(),
    });
    assert_eq!(not_found.status, StatusCode::NOT_FOUND);
    let topic_not_found = ApiError::from_data(DataError::TopicNotFound {
        identifier: "topic".into(),
    });
    assert_eq!(topic_not_found.status, StatusCode::NOT_FOUND);
    let invalid = ApiError::from_data(DataError::InvalidData {
        message: "bad".into(),
    });
    assert_eq!(invalid.status, StatusCode::BAD_REQUEST);
    let too_many = ApiError::from_data(DataError::TooManyEntities {
        entity: "x".into(),
        found: 2,
    });
    assert_eq!(too_many.status, StatusCode::CONFLICT);
    let cipher = ApiError::from_data(DataError::cipher("secret"));
    assert_eq!(cipher.status, StatusCode::INTERNAL_SERVER_ERROR);

    let kernel_data = ApiError::from_kernel(KernelError::Data(DataError::InvalidTopic {
        message: "bad".into(),
    }));
    assert_eq!(kernel_data.status, StatusCode::BAD_REQUEST);
    let kernel_not_found = ApiError::from_kernel(KernelError::NotFound {
        entity: "pipeline".into(),
    });
    assert_eq!(kernel_not_found.status, StatusCode::NOT_FOUND);
    let kernel_running = ApiError::from_kernel(KernelError::runtime("run already in progress"));
    assert_eq!(kernel_running.status, StatusCode::CONFLICT);
    let kernel_runtime = ApiError::from_kernel(KernelError::runtime("other"));
    assert_eq!(kernel_runtime.status, StatusCode::INTERNAL_SERVER_ERROR);
    let kernel_compile = ApiError::from_kernel(KernelError::compile("bad"));
    assert_eq!(kernel_compile.status, StatusCode::INTERNAL_SERVER_ERROR);
    let kernel_writer = ApiError::from_kernel(KernelError::writer("bad"));
    assert_eq!(kernel_writer.status, StatusCode::INTERNAL_SERVER_ERROR);
    let kernel_recursion = ApiError::from_kernel(KernelError::RecursionLimit { limit: 3 });
    assert_eq!(kernel_recursion.status, StatusCode::INTERNAL_SERVER_ERROR);
    let kernel_config = ApiError::from_kernel(KernelError::Config {
        message: "bad".into(),
    });
    assert_eq!(kernel_config.status, StatusCode::INTERNAL_SERVER_ERROR);
    let kernel_action = ApiError::from_kernel(KernelError::action("a1", "bad"));
    assert_eq!(kernel_action.status, StatusCode::INTERNAL_SERVER_ERROR);
    let kernel_monitor = ApiError::from_kernel(KernelError::MonitorLog {
        message: "bad".into(),
    });
    assert_eq!(kernel_monitor.status, StatusCode::INTERNAL_SERVER_ERROR);

    let converted: ApiError = DataError::InvalidFactor {
        message: "bad".into(),
    }
    .into();
    assert_eq!(converted.status, StatusCode::BAD_REQUEST);
    let converted_kernel: ApiError = KernelError::NotFound {
        entity: "x".into(),
    }
    .into();
    assert_eq!(converted_kernel.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn surface_trigger_rerun_and_data_row_branches() {
    let harness = setup().await;

    // Missing data / missing or blank code in invoke_trigger_data.
    let error = harness
        .surface
        .invoke_trigger_data(PipelineTriggerData::default(), false)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    let mut trigger = PipelineTriggerData {
        code: None,
        data: Some(Row::new()),
        trigger_type: PipelineTriggerType::Insert,
        tenant_id: Some(TenantId::new("tenant-1")),
        trace_id: None,
    };
    let error = harness
        .surface
        .invoke_trigger_data(trigger.clone(), false)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    trigger.code = Some("   ".into());
    let error = harness
        .surface
        .invoke_trigger_data(trigger, false)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);

    let source = create_topic(
        &harness,
        topic(
            "orders_source",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let _raw_topic = create_topic(
        &harness,
        topic("raw_orders", TopicType::Raw, vec![]),
    )
    .await;
    let mut synonym = Topic {
        name: "synonym_orders".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Synonym,
        data_source_id: Some("ds1".into()),
        factors: vec![factor("key", FactorType::Text)],
        ..Topic::default()
    };
    harness
        .topics
        .create(&mut synonym, &harness.context)
        .await
        .unwrap();
    let no_source = Topic {
        name: "no_data_source".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        data_source_id: None,
        factors: vec![factor("key", FactorType::Text)],
        ..Topic::default()
    };
    let no_source = create_topic(&harness, no_source).await;

    // Insert a distinct row directly into storage.
    let source_schema = harness
        .topics
        .schema_by_name("orders_source", &TenantId::new("tenant-1"))
        .await
        .unwrap()
        .unwrap();
    let insert_time = dt(2026, 1, 2, 8, 0, 0);
    let mut row = Row::new();
    row.insert("id_".into(), Value::Int(501));
    row.insert("key".into(), Value::String("k1".into()));
    row.insert("amount".into(), Value::Int(12));
    row.insert("tenant_id_".into(), Value::String("tenant-1".into()));
    row.insert("insert_time_".into(), Value::DateTime(insert_time));
    row.insert("update_time_".into(), Value::DateTime(insert_time));
    harness
        .data
        .insert(&source_schema.table_ref(None), &row)
        .await
        .unwrap();

    // Insert raw rows (one with all fixed columns, one without update_time_).
    let raw_schema = harness
        .topics
        .schema_by_name("raw_orders", &TenantId::new("tenant-1"))
        .await
        .unwrap()
        .unwrap();
    let raw_data = Value::from_json(json!({"key": "raw-key", "amount": 42}));
    let mut raw_row = Row::new();
    raw_row.insert("id_".into(), Value::Int(601));
    raw_row.insert("data_".into(), raw_data.clone());
    raw_row.insert("tenant_id_".into(), Value::String("tenant-1".into()));
    raw_row.insert("insert_time_".into(), Value::String("ignored".into()));
    raw_row.insert("update_time_".into(), Value::DateTime(insert_time));
    harness
        .data
        .insert(&raw_schema.table_ref(None), &raw_row)
        .await
        .unwrap();
    let mut raw_row_sparse = Row::new();
    raw_row_sparse.insert("id_".into(), Value::Int(602));
    raw_row_sparse.insert("data_".into(), raw_data);
    harness
        .data
        .insert(&raw_schema.table_ref(None), &raw_row_sparse)
        .await
        .unwrap();
    let mut raw_row_non_object = Row::new();
    raw_row_non_object.insert("id_".into(), Value::Int(603));
    raw_row_non_object.insert("data_".into(), Value::String("not-object".into()));
    harness
        .data
        .insert(&raw_schema.table_ref(None), &raw_row_non_object)
        .await
        .unwrap();

    // find_topic_data_row via topic name and topic id.
    let (status, value) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/row?topicName=orders_source&dataId=501",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["key"], "k1");
    assert_eq!(value["amount"], 12);
    let (status, value) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/topic/data/row?topicId={}&dataId=501",
            source.topic_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["key"], "k1");

    // Raw topic unwrapping merges fixed columns and data_ object.
    let (status, value) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/row?topicName=raw_orders&dataId=601",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["key"], "raw-key");
    assert_eq!(value["amount"], 42);
    assert_eq!(value["id_"], 601);
    assert_eq!(value["tenant_id_"], "tenant-1");
    assert_eq!(value["insert_time_"], "ignored");
    assert!(value.get("update_time_").is_some());
    let (status, value) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/row?topicName=raw_orders&dataId=602",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["key"], "raw-key");
    // Missing fixed columns deserialize as null.
    assert!(value["insert_time_"].is_null());
    assert!(value["update_time_"].is_null());
    let (status, value) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/row?topicName=raw_orders&dataId=603",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["id_"], 603);
    assert!(value["key"].is_null());

    // Missing topic selector, synonym rejection, missing data source.
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/row",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/topic/data/row?topicId={}&dataId=1",
            synonym.topic_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/topic/data/row?topicName={}&dataId=1",
            no_source.name
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Tenant mismatch on schema_by_id.
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/topic/data/row?topicId={}&dataId=501&tenantId=tenant-2",
            source.topic_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // rerun_topic_data branches.
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/rerun",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/topic/data/rerun?topicId={}&dataId=1",
            synonym.topic_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/rerun?topicName=orders_source&dataId=501&pipelineId=missing",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Pipeline owned by tenant-2 cannot be targeted by tenant-1 rerun.
    let tenant2_ctx = fixed_context("tenant-2", 50_000);
    let tenant2_topic = Topic {
        name: "tenant2_topic".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        data_source_id: Some("ds1".into()),
        factors: vec![
            factor("key", FactorType::Text),
            factor("amount", FactorType::Number),
        ],
        ..Topic::default()
    };
    let mut tenant2_topic = tenant2_topic;
    harness
        .topics
        .create(&mut tenant2_topic, &tenant2_ctx)
        .await
        .unwrap();
    let mut tenant2_pipeline = insert_row_pipeline(&tenant2_topic, &tenant2_topic, "tenant2-pipeline");
    harness
        .pipelines
        .create(&mut tenant2_pipeline, &tenant2_ctx)
        .await
        .unwrap();
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/topic/data/rerun?topicName=orders_source&dataId=501&pipelineId={}",
            tenant2_pipeline.pipeline_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // rerun_topic_data by topic id success path (no pipeline matches).
    let (status, body) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/topic/data/rerun?topicId={}&dataId=501",
            source.topic_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["received"], true);
    assert_eq!(body["internalDataId"], "501");

    // Monitor log rerun edge cases constructed directly in storage.
    create_monitor_topic(&harness).await;
    let merge_topic = create_topic(
        &harness,
        topic(
            "merge_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let monitor_schema = harness
        .topics
        .schema_by_name("raw_pipeline_monitor_log", &TenantId::new("tenant-1"))
        .await
        .unwrap()
        .unwrap();
    let monitor_table = monitor_schema.table_ref(None);
    let insert_log = |uid: &str, content: JsonValue| {
        let mut log_row = Row::new();
        let id = uid.len() as i64 + 700;
        log_row.insert("id_".into(), Value::Int(id));
        log_row.insert("tenant_id_".into(), Value::String("tenant-1".into()));
        log_row.insert(
            "insert_time_".into(),
            Value::DateTime(dt(2026, 1, 2, 9, 0, 0)),
        );
        log_row.insert("data_".into(), Value::from_json(content));
        log_row
    };
    let no_topic_row = insert_log("log-no-topic", json!({"uid": "log-no-topic"}));
    harness
        .data
        .insert(&monitor_table, &no_topic_row)
        .await
        .unwrap();
    let merge_row = insert_log(
        "log-merge",
        json!({
            "uid": "log-merge",
            "topicId": merge_topic.topic_id.to_string(),
            "dataId": 77,
            "oldValue": {"key": "old"},
            "newValue": {"key": "new"},
            "status": "ERROR",
            "pipelineId": null
        }),
    );
    harness.data.insert(&monitor_table, &merge_row).await.unwrap();

    let error = harness
        .surface
        .rerun_monitor_log("log-no-topic")
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::NOT_FOUND);
    assert!(error.message.contains("topic is missing"));
    let result = harness
        .surface
        .rerun_monitor_log("log-merge")
        .await
        .unwrap();
    assert!(result.received);
    assert_eq!(result.log_id.as_deref(), Some("log-merge"));
    assert_eq!(result.internal_data_id, "77");
}

#[tokio::test]
async fn surface_snapshot_scheduler_validation_and_update_branches() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "snap_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    // Missing source topic.
    let mut scheduler = TopicSnapshotScheduler {
        topic_id: TopicId::new("missing-topic"),
        target_topic_name: "snap_target".into(),
        ..TopicSnapshotScheduler::default()
    };
    let error = harness
        .surface
        .save_snapshot_scheduler(&mut scheduler, &harness.context)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::NOT_FOUND);

    // Source topic belongs to a different tenant.
    let tenant2_ctx = fixed_context("tenant-2", 60_000);
    let mut tenant2_topic = Topic {
        name: "tenant2_source".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        data_source_id: Some("ds1".into()),
        factors: vec![
            factor("key", FactorType::Text),
            factor("amount", FactorType::Number),
        ],
        ..Topic::default()
    };
    harness
        .topics
        .create(&mut tenant2_topic, &tenant2_ctx)
        .await
        .unwrap();
    let mut scheduler = TopicSnapshotScheduler {
        topic_id: tenant2_topic.topic_id.clone(),
        target_topic_name: "snap_target".into(),
        ..TopicSnapshotScheduler::default()
    };
    let error = harness
        .surface
        .save_snapshot_scheduler(&mut scheduler, &harness.context)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::NOT_FOUND);

    // Existing target topic name on create.
    create_topic(
        &harness,
        topic(
            "snap_existing_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let mut scheduler = TopicSnapshotScheduler {
        topic_id: source.topic_id.clone(),
        target_topic_name: "snap_existing_target".into(),
        ..TopicSnapshotScheduler::default()
    };
    let error = harness
        .surface
        .save_snapshot_scheduler(&mut scheduler, &harness.context)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.message.contains("already exists"));

    // Existing snapshot task topic is reused on create.
    let task_name = as_snapshot_task_topic_name(&source);
    let mut existing_task = Topic {
        name: task_name,
        topic_type: TopicType::Raw,
        kind: TopicKind::System,
        data_source_id: Some("ds1".into()),
        ..Topic::default()
    };
    harness
        .topics
        .create(&mut existing_task, &harness.context)
        .await
        .unwrap();
    let mut scheduler = TopicSnapshotScheduler {
        topic_id: source.topic_id.clone(),
        target_topic_name: "snap_created".into(),
        enabled: true,
        ..TopicSnapshotScheduler::default()
    };
    let created = harness
        .surface
        .save_snapshot_scheduler(&mut scheduler, &harness.context)
        .await
        .unwrap();
    assert!(created.target_topic_id.is_some());
    assert!(created.pipeline_id.is_some());
    assert!(harness
        .surface
        .snapshot_jobs
        .get_job(&created.scheduler_id)
        .is_some());

    // Update branch validation matrix.
    let raw_target = create_topic(&harness, topic("snap_raw_target", TopicType::Raw, vec![])).await;
    let system_target = create_topic(
        &harness,
        Topic {
            name: "snap_system_target".into(),
            topic_type: TopicType::Distinct,
            kind: TopicKind::System,
            data_source_id: Some("ds1".into()),
            factors: vec![factor("key", FactorType::Text)],
            ..Topic::default()
        },
    )
    .await;
    let other_target = create_topic(
        &harness,
        topic(
            "snap_other_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let target_topic = harness
        .topics
        .find_by_id(created.target_topic_id.as_ref().unwrap())
        .await
        .unwrap()
        .unwrap();
    let pipeline = harness
        .pipelines
        .find_by_id(created.pipeline_id.as_ref().unwrap())
        .await
        .unwrap()
        .unwrap();

    let base_scheduler = TopicSnapshotScheduler {
        scheduler_id: created.scheduler_id.clone(),
        topic_id: source.topic_id.clone(),
        target_topic_id: Some(target_topic.topic_id.clone()),
        target_topic_name: target_topic.name.clone(),
        pipeline_id: Some(pipeline.pipeline_id.clone()),
        version: 1,
        enabled: true,
        ..TopicSnapshotScheduler::default()
    };

    // Missing/blank target topic id.
    let mut missing_target = base_scheduler.clone();
    missing_target.target_topic_id = None;
    let error = harness
        .surface
        .save_snapshot_scheduler(&mut missing_target, &harness.context)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.message.contains("TargetTopicId is required"));

    // Unknown target topic id.
    let mut unknown_target = base_scheduler.clone();
    unknown_target.target_topic_id = Some(TopicId::new("missing-target"));
    let error = harness
        .surface
        .save_snapshot_scheduler(&mut unknown_target, &harness.context)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.message.contains("not found"));

    // Target topic tenant mismatch.
    let mut other_tenant_target = base_scheduler.clone();
    other_tenant_target.target_topic_id = Some(tenant2_topic.topic_id.clone());
    let error = harness
        .surface
        .save_snapshot_scheduler(&mut other_tenant_target, &harness.context)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.message.contains("not found"));

    // Target raw topic.
    let mut raw_scheduler = base_scheduler.clone();
    raw_scheduler.target_topic_id = Some(raw_target.topic_id.clone());
    let error = harness
        .surface
        .save_snapshot_scheduler(&mut raw_scheduler, &harness.context)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.message.contains("raw topic"));

    // Target system topic.
    let mut system_scheduler = base_scheduler.clone();
    system_scheduler.target_topic_id = Some(system_target.topic_id.clone());
    let error = harness
        .surface
        .save_snapshot_scheduler(&mut system_scheduler, &harness.context)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.message.contains("system topic"));

    // Target name mismatch.
    let mut mismatch_name = base_scheduler.clone();
    mismatch_name.target_topic_id = Some(other_target.topic_id.clone());
    mismatch_name.target_topic_name = "snap_other_target_different".into();
    let error = harness
        .surface
        .save_snapshot_scheduler(&mut mismatch_name, &harness.context)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.message.contains("different name"));
    // Missing pipeline id.
    let mut missing_pipeline = base_scheduler.clone();
    missing_pipeline.pipeline_id = None;
    let error = harness
        .surface
        .save_snapshot_scheduler(&mut missing_pipeline, &harness.context)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.message.contains("PipelineId is required"));

    // Unknown pipeline id.
    let mut unknown_pipeline = base_scheduler.clone();
    unknown_pipeline.pipeline_id = Some(PipelineId::new("missing-pipeline"));
    let error = harness
        .surface
        .save_snapshot_scheduler(&mut unknown_pipeline, &harness.context)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.message.contains("not found"));

    // Pipeline from other tenant.
    let mut tenant2_pipeline =
        insert_row_pipeline(&tenant2_topic, &tenant2_topic, "tenant2-snapshot-pipeline");
    harness
        .pipelines
        .create(&mut tenant2_pipeline, &tenant2_ctx)
        .await
        .unwrap();
    let mut other_tenant_pipeline = base_scheduler.clone();
    other_tenant_pipeline.pipeline_id = Some(tenant2_pipeline.pipeline_id.clone());
    let error = harness
        .surface
        .save_snapshot_scheduler(&mut other_tenant_pipeline, &harness.context)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.message.contains("not found"));

    // Update success with disabled scheduler removes/does not register a job.
    let mut disabled = base_scheduler.clone();
    disabled.enabled = false;
    let updated = harness
        .surface
        .save_snapshot_scheduler(&mut disabled, &harness.context)
        .await
        .unwrap();
    assert!(!updated.enabled);
    assert_eq!(updated.version, 2);
    assert!(harness
        .surface
        .snapshot_jobs
        .get_job(&updated.scheduler_id)
        .is_none());

    // Update success with matching target name and enabled registers job again.
    let mut enabled = updated.clone();
    enabled.enabled = true;
    enabled.target_topic_id = Some(other_target.topic_id.clone());
    enabled.target_topic_name = other_target.name.clone();
    enabled.pipeline_id = Some(pipeline.pipeline_id.clone());
    let updated = harness
        .surface
        .save_snapshot_scheduler(&mut enabled, &harness.context)
        .await
        .unwrap();
    assert!(updated.enabled);
    assert_eq!(updated.version, 3);
    assert!(harness
        .surface
        .snapshot_jobs
        .get_job(&updated.scheduler_id)
        .is_some());
}

#[tokio::test]
async fn surface_admin_pipeline_and_route_paths_branches() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "admin_source",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let target = create_topic(
        &harness,
        topic(
            "admin_target",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let pipeline = create_pipeline(
        &harness,
        insert_row_pipeline(&source, &target, "admin-pipeline"),
    )
    .await;

    // Enabled query values.
    let (status, body) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/pipeline/enabled?pipeline_id={}&enabled=1",
            pipeline.pipeline_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["enabled"], true);
    let (status, body) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/pipeline/enabled?pipelineId={}&enabled=0",
            pipeline.pipeline_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["enabled"], false);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/pipeline/enabled?pipelineId={}&enabled=maybe",
            pipeline.pipeline_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Load pipeline from a different tenant -> not found.
    let tenant2_ctx = fixed_context("tenant-2", 70_000);
    let mut tenant2_source = Topic {
        name: "tenant2_admin_source".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        data_source_id: Some("ds1".into()),
        factors: vec![
            factor("key", FactorType::Text),
            factor("amount", FactorType::Number),
        ],
        ..Topic::default()
    };
    harness
        .topics
        .create(&mut tenant2_source, &tenant2_ctx)
        .await
        .unwrap();
    let mut tenant2_pipeline =
        insert_row_pipeline(&tenant2_source, &tenant2_source, "tenant2-admin-pipeline");
    harness
        .pipelines
        .create(&mut tenant2_pipeline, &tenant2_ctx)
        .await
        .unwrap();
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        &format!("/pipeline?pipelineId={}", tenant2_pipeline.pipeline_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Pipeline backed by a system topic is hidden from load and all listing.
    let mut system_topic = Topic {
        name: "admin_system_source".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::System,
        data_source_id: Some("ds1".into()),
        factors: vec![
            factor("key", FactorType::Text),
            factor("amount", FactorType::Number),
        ],
        ..Topic::default()
    };
    harness
        .topics
        .create(&mut system_topic, &harness.context)
        .await
        .unwrap();
    let system_pipeline = create_pipeline(
        &harness,
        insert_row_pipeline(&system_topic, &target, "system-admin-pipeline"),
    )
    .await;
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        &format!("/pipeline?pipelineId={}", system_pipeline.pipeline_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, all) = send_json(&harness.router, Method::GET, "/pipeline/all", None).await;
    assert_eq!(status, StatusCode::OK, "{all}");
    let names = all
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value["name"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    assert!(names.contains(&"admin-pipeline".to_string()));
    assert!(!names.contains(&"system-admin-pipeline".to_string()));

    // Updated pipelines: valid timestamp and invalid timestamp.
    let (status, updated) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/updated",
        Some(json!({"at": "2000-01-01 00:00:00"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert!(!updated.as_array().unwrap().is_empty());
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/updated",
        Some(json!({"at": "not-a-date"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // route_paths matches the registered surface routes.
    let paths = route_paths();
    let expected = vec![
        "/pipeline/data",
        "/pipeline/data/async",
        "/topic/data/rerun",
        "/topic/data/row",
        "/pipeline/log/rerun/uid",
        "/pipeline/log/rerun/error",
        "/pipeline/log",
        "/pipeline/log/stats",
        "/pipeline/log/insight",
        "/topic/snapshot/scheduler/adhoc",
        "/topic/snapshot/scheduler/list",
        "/topic/snapshot/scheduler",
        "/pipeline",
        "/pipeline/rename",
        "/pipeline/enabled",
        "/pipeline/all",
        "/pipeline/updated",
        "/pipeline/yaml/agent-view",
        "/pipeline/name/yaml/agent-view",
        "/pipeline/all/yaml/agent-view",
        "/pipeline/yaml/agent-upsert",
    ];
    assert_eq!(paths, expected);
    for path in &paths {
        let request = Request::builder()
            .method(Method::GET)
            .uri(*path)
            .body(Body::empty())
            .unwrap();
        let response = harness.router.clone().oneshot(request).await.unwrap();
        assert_ne!(response.status(), StatusCode::NOT_FOUND, "{path}");
    }
}

async fn insert_monitor_row(
    harness: &Harness,
    id: i64,
    tenant: Option<&str>,
    data: Option<Value>,
    insert_time: Option<Value>,
) {
    let schema = harness
        .topics
        .schema_by_name("raw_pipeline_monitor_log", &TenantId::new("tenant-1"))
        .await
        .unwrap()
        .unwrap();
    let mut row = Row::new();
    row.insert("id_".into(), Value::Int(id));
    if let Some(tenant) = tenant {
        row.insert("tenant_id_".into(), Value::String(tenant.into()));
    }
    if let Some(insert_time) = insert_time {
        row.insert("insert_time_".into(), insert_time);
    }
    if let Some(data) = data {
        row.insert("data_".into(), data);
    }
    harness
        .data
        .insert(&schema.table_ref(None), &row)
        .await
        .unwrap();
}

fn log_json(value: JsonValue) -> Value {
    Value::from_json(value)
}

#[tokio::test]
async fn monitor_log_service_branch_matrix() {
    let harness = setup().await;
    let service = PipelineMonitorLogDataService::new(
        harness.topics.clone(),
        harness.resolver.clone(),
        harness.context.clone(),
    );
    let source = create_topic(
        &harness,
        topic(
            "log_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;

    // Missing monitor log topic.
    let error = service
        .find_last(1, "t", "tenant-1")
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::NotFound { .. }));
    let error = service
        .page(&PipelineMonitorLogCriteria::default())
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::NotFound { .. }));
    let error = service
        .find_error_log_with_uid("missing-uid")
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::NotFound { .. }));
    let error = service
        .stats(&MonitorLogStatsCriteria::default())
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::NotFound { .. }));
    let error = service
        .insight(&MonitorLogInsightCriteria::default())
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::NotFound { .. }));

    create_monitor_topic(&harness).await;

    let log_one = json!({
        "uid": "u1",
        "traceId": "tr1",
        "pipelineId": "p1",
        "topicId": source.topic_id.to_string(),
        "dataId": 11,
        "status": "DONE",
        "startTime": "2026-01-02T10:00:00",
        "spentInMills": 100,
        "stages": [{
            "name": "s1",
            "units": [{
                "name": "u1",
                "actions": [{
                    "uid": "a1",
                    "insertCount": 2,
                    "updateCount": 1,
                    "deleteCount": 1
                }]
            }]
        }]
    });
    insert_monitor_row(
        &harness,
        1,
        Some("tenant-1"),
        Some(Value::String(log_one.to_string())),
        Some(Value::DateTime(dt(2026, 1, 2, 10, 0, 0))),
    )
    .await;

    let log_two = json!({
        "uid": "u2",
        "traceId": "tr2",
        "pipelineId": "p2",
        "topicId": source.topic_id.to_string(),
        "dataId": 12,
        "status": "ERROR",
        "spentInMills": 200
    });
    insert_monitor_row(
        &harness,
        2,
        Some("tenant-1"),
        Some(log_json(log_two)),
        Some(Value::DateTime(dt(2026, 1, 2, 11, 0, 0))),
    )
    .await;

    let log_three = json!({
        "uid": "u3",
        "traceId": "tr3",
        "pipelineId": "p1",
        "topicId": source.topic_id.to_string(),
        "dataId": 13,
        "status": "IGNORED",
        "startTime": "2026-01-01T09:00:00",
        "spentInMills": 0
    });
    insert_monitor_row(
        &harness,
        3,
        Some("tenant-1"),
        Some(log_json(log_three)),
        Some(Value::DateTime(dt(2026, 1, 1, 9, 0, 0))),
    )
    .await;

    let log_four = json!({
        "uid": "u4",
        "traceId": "tr4",
        "pipelineId": "p3",
        "topicId": source.topic_id.to_string(),
        "dataId": 14,
        "status": "DONE",
        "startTime": "2026-01-02T09:00:00",
        "spentInMills": 50
    });
    insert_monitor_row(
        &harness,
        4,
        Some("tenant-2"),
        Some(log_json(log_four)),
        Some(Value::DateTime(dt(2026, 1, 2, 9, 0, 0))),
    )
    .await;

    let log_five = json!({
        "uid": "u5",
        "pipelineId": "   ",
        "topicId": source.topic_id.to_string(),
        "dataId": 15,
        "status": "DONE",
        "startTime": "2026-01-05T12:00:00",
        "spentInMills": 30
    });
    insert_monitor_row(
        &harness,
        5,
        Some("tenant-1"),
        Some(Value::String(log_five.to_string())),
        Some(Value::DateTime(dt(2026, 1, 5, 12, 0, 0))),
    )
    .await;

    let log_six = json!({
        "uid": "u6",
        "topicId": source.topic_id.to_string(),
        "dataId": 16,
        "status": "DONE",
        "spentInMills": 40
    });
    insert_monitor_row(
        &harness,
        6,
        Some("tenant-1"),
        Some(log_json(log_six)),
        Some(Value::String("not-a-datetime".into())),
    )
    .await;

    // Invalid raw log representations are skipped.
    insert_monitor_row(
        &harness,
        7,
        Some("tenant-1"),
        Some(Value::String("not-json".into())),
        Some(Value::DateTime(dt(2026, 1, 2, 10, 0, 0))),
    )
    .await;
    insert_monitor_row(
        &harness,
        8,
        Some("tenant-1"),
        Some(log_json(json!({"status": 123}))),
        Some(Value::DateTime(dt(2026, 1, 2, 10, 0, 0))),
    )
    .await;
    insert_monitor_row(
        &harness,
        9,
        Some("tenant-1"),
        Some(Value::Int(5)),
        Some(Value::DateTime(dt(2026, 1, 2, 10, 0, 0))),
    )
    .await;
    insert_monitor_row(
        &harness,
        10,
        Some("tenant-1"),
        None,
        Some(Value::DateTime(dt(2026, 1, 2, 10, 0, 0))),
    )
    .await;

    // A second log with the same data id resolves to the latest start time.
    let log_one_later = json!({
        "uid": "u1b",
        "pipelineId": "p1",
        "topicId": source.topic_id.to_string(),
        "dataId": 11,
        "status": "DONE",
        "startTime": "2026-01-02T12:00:00",
        "spentInMills": 150
    });
    insert_monitor_row(
        &harness,
        11,
        Some("tenant-1"),
        Some(log_json(log_one_later)),
        Some(Value::DateTime(dt(2026, 1, 2, 12, 0, 0))),
    )
    .await;

    // A log with a very old start time exercises trend window exclusion.
    let log_old = json!({
        "uid": "u_old",
        "pipelineId": "p1",
        "topicId": source.topic_id.to_string(),
        "dataId": 17,
        "status": "DONE",
        "startTime": "2000-01-01T00:00:00",
        "spentInMills": 0
    });
    insert_monitor_row(
        &harness,
        13,
        Some("tenant-1"),
        Some(log_json(log_old)),
        Some(Value::DateTime(dt(2000, 1, 1, 0, 0, 0))),
    )
    .await;

    // A second pipeline with identical avg/max exercises sort tie-breaking.
    let log_p3 = json!({
        "uid": "u_p3",
        "pipelineId": "p3",
        "topicId": source.topic_id.to_string(),
        "dataId": 18,
        "status": "ERROR",
        "startTime": "2026-01-02T08:00:00",
        "spentInMills": 200
    });
    insert_monitor_row(
        &harness,
        14,
        Some("tenant-1"),
        Some(log_json(log_p3)),
        Some(Value::DateTime(dt(2026, 1, 2, 8, 0, 0))),
    )
    .await;

    // find_last picks the later log and filters by tenant/topic/data.
    let last = service
        .find_last(11, source.topic_id.as_str(), "tenant-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(last.uid.as_deref(), Some("u1b"));
    assert!(service
        .find_last(11, source.topic_id.as_str(), "tenant-2")
        .await
        .unwrap()
        .is_none());

    // Page filtering exercises tenant/status/date bounds and pagination.
    let page = service
        .page(&PipelineMonitorLogCriteria {
            tenant_id: Some(TenantId::new("tenant-1")),
            status: Some(ng::model::MonitorLogStatus::Error),
            start_date: Some("2026-01-01".into()),
            end_date: Some("2026-01-31".into()),
            page_number: 1,
            page_size: 2,
            ..PipelineMonitorLogCriteria::default()
        })
        .await
        .unwrap();
    assert_eq!(page.item_count, 2);
    assert_eq!(page.data.len(), 2);
    assert!(page
        .data
        .iter()
        .all(|log| log.status == Some(ng::model::MonitorLogStatus::Error)));
    let empty = service
        .page(&PipelineMonitorLogCriteria {
            tenant_id: Some(TenantId::new("tenant-1")),
            start_date: Some("2030-01-01".into()),
            ..PipelineMonitorLogCriteria::default()
        })
        .await
        .unwrap();
    assert_eq!(empty.item_count, 0);
    let empty_end = service
        .page(&PipelineMonitorLogCriteria {
            tenant_id: Some(TenantId::new("tenant-1")),
            end_date: Some("2025-01-01".into()),
            ..PipelineMonitorLogCriteria::default()
        })
        .await
        .unwrap();
    assert_eq!(empty_end.item_count, 2);

    let clamped_page = service
        .page(&PipelineMonitorLogCriteria {
            tenant_id: Some(TenantId::new("tenant-1")),
            page_number: 0,
            page_size: 0,
            ..PipelineMonitorLogCriteria::default()
        })
        .await
        .unwrap();
    assert_eq!(clamped_page.page_number, 1);
    assert_eq!(clamped_page.page_size, 10);
    assert_eq!(clamped_page.data.len(), 8);

    // find_error_log_with_uid finds by uid regardless of status.
    assert_eq!(
        service
            .find_error_log_with_uid("u1")
            .await
            .unwrap()
            .uid
            .as_deref(),
        Some("u1")
    );

    // Stats with populated samples computes percentile and duration average.
    let stats = service
        .stats(&MonitorLogStatsCriteria {
            tenant_id: Some(TenantId::new("tenant-1")),
            topic_id: Some(source.topic_id.clone()),
            sample_size: Some(100),
            ..MonitorLogStatsCriteria::default()
        })
        .await
        .unwrap();
    assert_eq!(stats["total"], 8);
    assert_eq!(stats["byStatus"]["DONE"], 5);
    assert_eq!(stats["byStatus"]["ERROR"], 2);
    assert_eq!(stats["byStatus"]["IGNORED"], 1);
    assert!(stats["avgDurationMs"].as_i64().unwrap() > 0);
    assert!(stats["p95DurationMs"].as_i64().unwrap() > 0);
    assert_eq!(stats["insertCount"], 2);
    assert_eq!(stats["updateCount"], 1);
    assert_eq!(stats["deleteCount"], 1);
    let empty_stats = service
        .stats(&MonitorLogStatsCriteria {
            tenant_id: Some(TenantId::new("tenant-1")),
            topic_id: Some(TopicId::new("missing")),
            ..MonitorLogStatsCriteria::default()
        })
        .await
        .unwrap();
    assert_eq!(empty_stats["total"], 0);
    assert_eq!(empty_stats["avgDurationMs"], 0);
    assert_eq!(empty_stats["p95DurationMs"], 0);

    // Insight with explicit window covers trend buckets and slow pipelines.
    let insight = service
        .insight(&MonitorLogInsightCriteria {
            tenant_id: Some(TenantId::new("tenant-1")),
            topic_id: Some(source.topic_id.clone()),
            start_date: Some("2026-01-01".into()),
            end_date: Some("2026-01-03".into()),
            sample_size: Some(100),
            slow_count: Some(5),
            ..MonitorLogInsightCriteria::default()
        })
        .await
        .unwrap();
    let trend = insight["trend"].as_array().unwrap();
    assert_eq!(trend.len(), 3);
    assert_eq!(trend[0]["date"], "2026-01-01");
    assert_eq!(trend[0]["total"], 1);
    assert_eq!(trend[0]["done"], 0);
    assert_eq!(trend[0]["error"], 0);
    assert_eq!(trend[1]["total"], 4);
    assert_eq!(trend[1]["done"], 2);
    assert_eq!(trend[1]["error"], 2);
    let slow = insight["slowPipelines"].as_array().unwrap();
    assert_eq!(slow.len(), 3);
    assert_eq!(slow[0]["pipelineId"], "p2");
    assert_eq!(slow[0]["runs"], 1);
    assert_eq!(slow[0]["errors"], 1);
    assert_eq!(slow[0]["avgDurationMs"], 200);
    assert_eq!(slow[0]["maxDurationMs"], 200);
    assert_eq!(slow[1]["pipelineId"], "p3");
    assert_eq!(slow[1]["runs"], 1);
    assert_eq!(slow[1]["avgDurationMs"], 200);
    assert_eq!(slow[1]["maxDurationMs"], 200);
    assert_eq!(slow[2]["pipelineId"], "p1");
    assert_eq!(slow[2]["runs"], 3);
    assert_eq!(slow[2]["errors"], 0);
    assert_eq!(slow[2]["avgDurationMs"], 125);
    assert_eq!(slow[2]["maxDurationMs"], 150);

    // Insight without dates uses default window and includes logs without
    // start_time and logs outside the window.
    let insight_default = service
        .insight(&MonitorLogInsightCriteria {
            tenant_id: Some(TenantId::new("tenant-1")),
            ..MonitorLogInsightCriteria::default()
        })
        .await
        .unwrap();
    let default_trend = insight_default["trend"].as_array().unwrap();
    assert_eq!(default_trend.len(), 14);
    assert_eq!(default_trend.last().unwrap()["date"], "2026-01-02");

    // Insight clamps long windows to 62 days.
    let clamped = service
        .insight(&MonitorLogInsightCriteria {
            tenant_id: Some(TenantId::new("tenant-1")),
            start_date: Some("2000-01-01".into()),
            end_date: Some("2026-01-02".into()),
            ..MonitorLogInsightCriteria::default()
        })
        .await
        .unwrap();
    let clamped_trend = clamped["trend"].as_array().unwrap();
    assert_eq!(clamped_trend.len(), 62);
    assert_eq!(clamped_trend.first().unwrap()["date"], "2025-11-02");
    assert_eq!(clamped_trend.last().unwrap()["date"], "2026-01-02");

    // Tenant fallback uses the service context tenant when criteria omits it.
    let fallback_stats = service
        .stats(&MonitorLogStatsCriteria::default())
        .await
        .unwrap();
    assert_eq!(fallback_stats["total"], 8);
    let fallback_insight = service
        .insight(&MonitorLogInsightCriteria::default())
        .await
        .unwrap();
    assert_eq!(fallback_insight["total"], 8);
}

#[tokio::test]
async fn monitor_log_service_data_source_errors() {
    // Monitor log topic without a data source.
    let harness = setup().await;
    let mut no_source = Topic {
        name: "raw_pipeline_monitor_log".into(),
        topic_type: TopicType::Raw,
        kind: TopicKind::System,
        data_source_id: None,
        ..Topic::default()
    };
    harness
        .topics
        .create(&mut no_source, &harness.context)
        .await
        .unwrap();
    let service = PipelineMonitorLogDataService::new(
        harness.topics.clone(),
        harness.resolver.clone(),
        harness.context.clone(),
    );
    let error = service.find_last(1, "t", "tenant-1").await.unwrap_err();
    assert!(error.to_string().contains("no data source"), "{error}");

    // Monitor log topic references a data source that cannot be resolved.
    let harness = setup().await;
    let mut unknown_source = Topic {
        name: "raw_pipeline_monitor_log".into(),
        topic_type: TopicType::Raw,
        kind: TopicKind::System,
        data_source_id: Some("missing-ds".into()),
        ..Topic::default()
    };
    // Topic creation inserts the row before failing to resolve the data source,
    // which leaves a persisted topic that references an unknown data source.
    let _ = harness
        .topics
        .create(&mut unknown_source, &harness.context)
        .await;
    let service = PipelineMonitorLogDataService::new(
        harness.topics.clone(),
        harness.resolver.clone(),
        harness.context.clone(),
    );
    let error = service.find_last(1, "t", "tenant-1").await.unwrap_err();
    assert!(error.to_string().contains("data_source[missing-ds]"), "{error}");
}

struct RecordingPort {
    requests: Mutex<Vec<TriggerRequest>>,
    outcome_id: i64,
}

#[async_trait]
impl TriggerPort for RecordingPort {
    async fn trigger(&self, request: TriggerRequest) -> Result<TriggerOutcome, KernelError> {
        self.requests.lock().unwrap().push(request);
        Ok(TriggerOutcome {
            internal_data_id: self.outcome_id,
            trace_id: "trace-port".into(),
        })
    }
}

#[tokio::test]
async fn monitor_log_sinks_and_trigger_port_slot_branches() {
    let harness = setup().await;
    let noop = NoopMonitorLogSink;
    noop.emit(Default::default(), &TenantId::new("tenant-1"))
        .await
        .unwrap();

    let slot = Arc::new(TriggerPortSlot::default());
    let request = TriggerRequest::insert_by_name(
        "orders".to_string(),
        Row::new(),
        TenantId::new("tenant-1"),
    );
    let error = slot.trigger(request.clone()).await.unwrap_err();
    assert!(error.to_string().contains("trigger port is not bound"));

    let port = Arc::new(RecordingPort {
        requests: Mutex::new(Vec::new()),
        outcome_id: 999,
    });
    slot.bind(port.clone());
    let outcome = slot.trigger(request).await.unwrap();
    assert_eq!(outcome.internal_data_id, 999);
    assert_eq!(port.requests.lock().unwrap().len(), 1);

    // TopicMonitorLogSink skips when configured error-only and log is not error.
    let config = KernelConfig {
        monitor_log_error_only: true,
        ..KernelConfig::default()
    };
    let sink = TopicMonitorLogSink::new(slot.clone(), harness.topics.clone(), config);
    sink.emit(Default::default(), &TenantId::new("tenant-1"))
        .await
        .unwrap();
    assert_eq!(port.requests.lock().unwrap().len(), 1);

    // Error log without topic id is skipped.
    let mut error_log = ng::model::PipelineMonitorLog {
        uid: Some("u".into()),
        status: Some(ng::model::MonitorLogStatus::Error),
        ..Default::default()
    };
    let config = KernelConfig {
        monitor_log_error_only: false,
        ..KernelConfig::default()
    };
    let sink = TopicMonitorLogSink::new(slot.clone(), harness.topics.clone(), config);
    sink.emit(error_log.clone(), &TenantId::new("tenant-1"))
        .await
        .unwrap();
    assert_eq!(port.requests.lock().unwrap().len(), 1);

    // Topic not found / system topic are skipped.
    error_log.topic_id = Some(TopicId::new("missing"));
    sink.emit(error_log.clone(), &TenantId::new("tenant-1"))
        .await
        .unwrap();
    let system_topic = create_topic(
        &harness,
        Topic {
            name: "mon_log_system".into(),
            topic_type: TopicType::Distinct,
            kind: TopicKind::System,
            data_source_id: Some("ds1".into()),
            factors: vec![factor("key", FactorType::Text)],
            ..Topic::default()
        },
    )
    .await;
    error_log.topic_id = Some(system_topic.topic_id.clone());
    sink.emit(error_log.clone(), &TenantId::new("tenant-1"))
        .await
        .unwrap();

    // Missing monitor schema is skipped.
    let business_topic = create_topic(
        &harness,
        topic(
            "mon_log_business",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    error_log.topic_id = Some(business_topic.topic_id.clone());
    sink.emit(error_log.clone(), &TenantId::new("tenant-1"))
        .await
        .unwrap();
    assert_eq!(port.requests.lock().unwrap().len(), 1);

    // With monitor topic present, log is dispatched to trigger port.
    create_monitor_topic(&harness).await;
    sink.emit(error_log.clone(), &TenantId::new("tenant-1"))
        .await
        .unwrap();
    let sent = port.requests.lock().unwrap().clone();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1].trace_id.as_deref(), None);
    assert_eq!(sent[1].tenant_id, TenantId::new("tenant-1"));
}

#[test]
fn agent_conversion_helpers_cover_all_branches() {
    let source = Topic {
        topic_id: TopicId::new("tp-source"),
        name: "orders".into(),
        factors: vec![
            Factor::new("f-key", "key", FactorType::Text),
            Factor::new("f-amount", "amount", FactorType::Number),
        ],
        ..Topic::default()
    };
    let target = Topic {
        topic_id: TopicId::new("tp-target"),
        name: "orders_out".into(),
        factors: vec![Factor::new("f-out-key", "key", FactorType::Text)],
        ..Topic::default()
    };
    let blank_factor_topic = Topic {
        topic_id: TopicId::new("tp-blank"),
        name: "blank".into(),
        factors: vec![Factor::new("", "blank-factor", FactorType::Text)],
        ..Topic::default()
    };
    let resolver = AgentPipelineTopicResolver::new(vec![
        source.clone(),
        target.clone(),
        blank_factor_topic,
    ]);
    assert_eq!(resolver.topic_id_to_name("tp-source").as_deref(), Some("orders"));
    assert_eq!(resolver.topic_id_to_name("missing"), None);
    assert_eq!(resolver.factor_id_to_name_safe("f-key").as_deref(), Some("key"));
    assert_eq!(resolver.factor_id_to_name_safe("missing"), None);
    assert_eq!(
        resolver.factor_id_to_topic_name_safe("f-key").as_deref(),
        Some("orders")
    );
    assert_eq!(resolver.factor_id_to_topic_name_safe("missing"), None);
    assert!(!resolver.factor_id_to_name.contains_key(""));
    assert!(resolver.factor_name_by_topic_name["blank"].is_empty());

    // joint_to_agent_view handles non-objects, nested joints, and parameters.
    let mut non_object = json!("not-an-object");
    joint_to_agent_view(&mut non_object, &resolver);
    assert_eq!(non_object, json!("not-an-object"));

    let mut joint = json!({
        "jointType": "and",
        "filters": [
            "not-a-condition",
            {
                "jointType": "or",
                "filters": [
                    {
                        "left": {"kind": "topic", "topicId": "tp-source", "factorId": "f-key"},
                        "right": {"kind": "topic", "topicId": "missing", "factorId": "missing"}
                    }
                ]
            },
            {
                "left": "scalar",
                "right": {
                    "kind": "topic",
                    "topicId": "tp-target",
                    "factorId": "f-out-key",
                    "parameters": [
                        {"kind": "topic", "topicId": "tp-source", "factorId": "f-amount"},
                        "scalar-child"
                    ],
                    "on": {
                        "jointType": "and",
                        "filters": [
                            {"left": {"kind": "topic", "topicId": "tp-source", "factorId": "f-key"}}
                        ]
                    }
                }
            },
            {
                "left": {
                    "kind": "topic",
                    "parameters": [
                        {"kind": "topic", "topicId": "tp-source", "factorId": "f-key"}
                    ]
                }
            }
        ]
    });
    joint_to_agent_view(&mut joint, &resolver);
    let filters = joint["filters"].as_array().unwrap();
    assert_eq!(filters[0], "not-a-condition");
    let inner = &filters[1]["filters"][0];
    assert_eq!(inner["left"]["topicName"], "orders");
    assert_eq!(inner["left"]["factorName"], "key");
    assert!(inner["left"].get("topicId").is_none());
    assert!(inner["left"].get("factorId").is_none());
    assert!(inner["right"].get("topicId").is_none());
    assert!(inner["right"].get("topicName").is_none());
    let right = &filters[2]["right"];
    assert_eq!(right["topicName"], "orders_out");
    assert_eq!(right["factorName"], "key");
    assert!(right.get("topicId").is_none());
    assert!(right.get("factorId").is_none());
    assert_eq!(right["parameters"][0]["topicName"], "orders");
    assert_eq!(right["parameters"][0]["factorName"], "amount");
    assert_eq!(right["parameters"][1], "scalar-child");
    assert_eq!(right["on"]["filters"][0]["left"]["topicName"], "orders");
    let trailing = &filters[3]["left"];
    assert_eq!(trailing["parameters"][0]["topicName"], "orders");
    assert_eq!(trailing["parameters"][0]["factorName"], "key");

    // Identifier key absent leaves parameter without names.
    let mut edge = json!({"kind": "topic", "parameters": "not-an-array", "on": "not-object"});
    joint_to_agent_view(&mut edge, &resolver);
    assert_eq!(edge["kind"], "topic");
    let mut non_topic = json!({"kind": "constant", "value": "1"});
    parameter_to_agent_view(&mut non_topic, &resolver);
    assert_eq!(non_topic["value"], "1");
    let mut non_object_param = json!(5);
    parameter_to_agent_view(&mut non_object_param, &resolver);
    assert_eq!(non_object_param, 5);

    // Build a pipeline covering action/parameter conversion branches.
    let pipeline = Pipeline {
        topic_id: source.topic_id.clone(),
        name: "agent-convert".into(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        validated: Some(false),
        conditional: true,
        on: Some(ParameterJoint {
            joint_type: ParameterJointType::And,
            filters: vec![ParameterCondition::Expression(ParameterExpression {
                left: Some(Parameter::topic_factor(
                    source.topic_id.clone(),
                    "f-key",
                )),
                operator: Some(ParameterExpressionOperator::Equals),
                right: Some(Parameter::constant("k")),
            })],
        }),
        stages: vec![PipelineStage {
            name: "s1".into(),
            on: Some(ParameterJoint {
                joint_type: ParameterJointType::And,
                filters: vec![ParameterCondition::Expression(ParameterExpression {
                    left: Some(Parameter::topic_factor(
                        source.topic_id.clone(),
                        "f-key",
                    )),
                    operator: Some(ParameterExpressionOperator::Equals),
                    right: Some(Parameter::constant("k")),
                })],
            }),
            units: vec![PipelineUnit {
                name: "u1".into(),
                on: Some(ParameterJoint {
                    joint_type: ParameterJointType::And,
                    filters: vec![ParameterCondition::Expression(ParameterExpression {
                        left: Some(Parameter::topic_factor(
                            source.topic_id.clone(),
                            "f-key",
                        )),
                        operator: Some(ParameterExpressionOperator::Equals),
                        right: Some(Parameter::constant("k")),
                    })],
                }),
                actions: vec![
                    PipelineAction::Alarm {
                        action_id: Default::default(),
                        conditional: false,
                        on: Some(ParameterJoint {
                            joint_type: ParameterJointType::And,
                            filters: vec![ParameterCondition::Expression(ParameterExpression {
                                left: Some(Parameter::topic_factor(
                                    source.topic_id.clone(),
                                    "f-key",
                                )),
                                operator: Some(ParameterExpressionOperator::Equals),
                                right: Some(Parameter::constant("k")),
                            })],
                        }),
                        severity: AlarmActionSeverity::Medium,
                        message: Some("ok".into()),
                    },
                    PipelineAction::CopyToMemory {
                        action_id: Default::default(),
                        variable_name: "v".into(),
                        source: Some(Parameter::Topic {
                            conditional: false,
                            on: Some(ParameterJoint {
                                joint_type: ParameterJointType::And,
                                filters: vec![ParameterCondition::Expression(
                                    ParameterExpression {
                                        left: Some(Parameter::topic_factor(
                                            source.topic_id.clone(),
                                            "f-key",
                                        )),
                                        operator: Some(ParameterExpressionOperator::Equals),
                                        right: Some(Parameter::constant("k")),
                                    },
                                )],
                            }),
                            topic_id: source.topic_id.clone(),
                            factor_id: "f-key".into(),
                        }),
                    },
                    PipelineAction::InsertRow {
                        action_id: Default::default(),
                        topic_id: target.topic_id.clone(),
                        accumulate_mode: AccumulateMode::Standard,
                        mapping: vec![
                            MappingFactor {
                                source: Some(Parameter::topic_factor(
                                    source.topic_id.clone(),
                                    "f-key",
                                )),
                                factor_id: "f-out-key".into(),
                                arithmetic: None,
                            },
                            MappingFactor {
                                source: Some(Parameter::constant("c")),
                                factor_id: "f-missing".into(),
                                arithmetic: None,
                            },
                        ],
                    },
                    PipelineAction::WriteFactor {
                        action_id: Default::default(),
                        topic_id: TopicId::new("missing-topic"),
                        factor_id: "f-key".into(),
                        source: Some(Parameter::constant("x")),
                        arithmetic: None,
                        by: None,
                        accumulate_mode: AccumulateMode::Standard,
                    },
                    PipelineAction::WriteFactor {
                        action_id: Default::default(),
                        topic_id: TopicId::new("missing-topic"),
                        factor_id: "f-missing".into(),
                        source: None,
                        arithmetic: None,
                        by: None,
                        accumulate_mode: AccumulateMode::Standard,
                    },
                    PipelineAction::ReadRow {
                        action_id: Default::default(),
                        topic_id: target.topic_id.clone(),
                        variable_name: "row".into(),
                        by: Some(ParameterJoint {
                            joint_type: ParameterJointType::And,
                            filters: vec![ParameterCondition::Expression(ParameterExpression {
                                left: Some(Parameter::topic_factor(
                                    target.topic_id.clone(),
                                    "f-out-key",
                                )),
                                operator: Some(ParameterExpressionOperator::Equals),
                                right: Some(Parameter::constant("k")),
                            })],
                        }),
                    },
                ],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    };
    let view = to_agent_pipeline_view(&pipeline, &resolver).unwrap();
    assert_eq!(view.source_topic_name, "orders");
    assert_eq!(view.conditional, Some(true));
    assert_eq!(view.validated, Some(false));
    assert!(view.on.is_some());
    let view_json = view.to_json_value();
    let text = view_json.to_string();
    for forbidden in [
        "pipelineId",
        "topicId",
        "factorId",
        "stageId",
        "unitId",
        "actionId",
        "tenantId",
        "version",
    ] {
        assert!(!text.contains(forbidden), "leaked {forbidden}: {text}");
    }
    let actions = &view_json["stages"][0]["units"][0]["do"];
    assert_eq!(actions[0]["on"]["filters"][0]["left"]["topicName"], "orders");
    assert_eq!(actions[1]["source"]["topicName"], "orders");
    assert_eq!(actions[1]["source"]["on"]["filters"][0]["left"]["topicName"], "orders");
    assert_eq!(actions[2]["topicName"], "orders_out");
    assert_eq!(actions[2]["mapping"][0]["factorName"], "key");
    assert_eq!(
        actions[2]["mapping"][0]["source"]["topicName"],
        "orders"
    );
    assert!(actions[2]["mapping"][1].get("factorName").is_none());
    assert_eq!(actions[2]["mapping"][1]["source"]["kind"], "constant");
    // WriteFactor has no resolvable topic id; it falls back to factor topic.
    assert_eq!(actions[3]["topicName"], "orders");
    assert_eq!(actions[3]["factorName"], "key");
    assert!(actions[4].get("factorName").is_none());
    assert!(actions[4].get("topicName").is_none());
    assert_eq!(actions[5]["by"]["filters"][0]["left"]["topicName"], "orders_out");

    let yaml = dump_agent_pipeline_view_yaml(&view).unwrap();
    assert!(yaml.contains("sourceTopicName: orders"));
    assert!(yaml.contains("on:"));

    // to_agent_pipeline_view errors when source topic is unknown.
    let mut missing_source = pipeline.clone();
    missing_source.topic_id = TopicId::new("missing");
    let error = to_agent_pipeline_view(&missing_source, &resolver).unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert!(error.message.contains("source topic is missing"));
}

#[tokio::test]
async fn agent_build_pipeline_branches_and_scopes() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "agent_orders",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let target = create_topic(
        &harness,
        topic(
            "agent_orders_out",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let _system_topic = create_topic(
        &harness,
        Topic {
            name: "agent_system_source".into(),
            topic_type: TopicType::Distinct,
            kind: TopicKind::System,
            data_source_id: Some("ds1".into()),
            factors: vec![factor("key", FactorType::Text)],
            ..Topic::default()
        },
    )
    .await;
    let tenant = TenantId::new("tenant-1");

    let build = |input: AgentPipelineYaml| {
        let tenant = tenant.clone();
        let pipelines = harness.pipelines.clone();
        let topics = harness.topics.clone();
        async move {
            build_pipeline_from_agent(
                &input,
                &tenant,
                pipelines.as_ref(),
                topics.as_ref(),
            )
            .await
        }
    };

    // Top-level validation errors.
    let input = AgentPipelineYaml {
        source_topic_name: "agent_orders".into(),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("Pipeline name is required"));
    let input = AgentPipelineYaml {
        name: "x".into(),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("sourceTopicName is required"));
    let input = AgentPipelineYaml {
        name: "x".into(),
        source_topic_name: "missing".into(),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("Source topic [missing] not found"));
    let input = AgentPipelineYaml {
        name: "x".into(),
        source_topic_name: "agent_system_source".into(),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("system topic"));

    let stage_with_action = |action: JsonValue| {
        json!([{
            "name": "s1",
            "units": [{
                "name": "u1",
                "do": [action]
            }]
        }])
        .as_array()
        .unwrap()
        .clone()
    };

    // Parameter conversion errors.
    let input = AgentPipelineYaml {
        name: "bad-param-topic".into(),
        source_topic_name: "agent_orders".into(),
        on: Some(json!({
            "jointType": "and",
            "filters": [{"left": {
                "kind": "topic",
                "topicName": "missing",
                "factorName": "key"
            }}]
        })),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("Topic [missing] not found"));
    let input = AgentPipelineYaml {
        name: "bad-param-factor".into(),
        source_topic_name: "agent_orders".into(),
        on: Some(json!({
            "jointType": "and",
            "filters": [{"left": {
                "kind": "topic",
                "topicName": "agent_orders",
                "factorName": "missing"
            }}]
        })),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("Factor [agent_orders.missing] not found"));

    // Action conversion errors.
    let input = AgentPipelineYaml {
        name: "bad-action-topic".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(
            json!([{"name": "s", "units": [{"name": "u", "do": [{"topicName": "missing"}]}]}])
                .as_array()
                .unwrap()
                .clone(),
        ),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("Topic [missing] not found"));

    let input = AgentPipelineYaml {
        name: "factor-without-topic".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(
            json!([{"name": "s", "units": [{"name": "u", "do": [{"factorName": "key"}]}]}])
                .as_array()
                .unwrap()
                .clone(),
        ),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error
        .message
        .contains("factorName provided without topicName in action"));

    let input = AgentPipelineYaml {
        name: "bad-action-factor".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(
            json!([{"name": "s", "units": [{"name": "u", "do": [{"topicName": "agent_orders", "factorName": "missing"}]}]}])
                .as_array()
                .unwrap()
                .clone(),
        ),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("Factor [agent_orders.missing] not found"));

    let input = AgentPipelineYaml {
        name: "mapping-without-topic".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(
            json!([{"name": "s", "units": [{"name": "u", "do": [{
                "mapping": [{"factorName": "key"}]
            }]}]}])
            .as_array()
            .unwrap()
            .clone(),
        ),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error
        .message
        .contains("mapping is provided without target topicId"));

    let input = AgentPipelineYaml {
        name: "bad-mapping-factor".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(
            json!([{"name": "s", "units": [{"name": "u", "do": [{
                "topicName": "agent_orders_out",
                "mapping": [{"factorName": "missing"}]
            }]}]}])
            .as_array()
            .unwrap()
            .clone(),
        ),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error
        .message
        .contains("Factor [agent_orders_out.missing] not found"));

    // Validation scope errors.
    let input = AgentPipelineYaml {
        name: "param-missing-topic-id".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "copy-to-memory",
            "source": {"kind": "topic"}
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error
        .message
        .contains("topic parameter is missing topicId"));

    let input = AgentPipelineYaml {
        name: "param-unknown-topic-id".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "copy-to-memory",
            "source": {"kind": "topic", "topicId": "missing"}
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("topicId [missing] not found"));

    let input = AgentPipelineYaml {
        name: "param-out-of-scope".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "copy-to-memory",
            "source": {
                "kind": "topic",
                "topicName": "agent_orders_out",
                "factorName": "key"
            }
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("out of scope"));

    let input = AgentPipelineYaml {
        name: "param-unknown-factor".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "copy-to-memory",
            "source": {
                "kind": "topic",
                "topicId": source.topic_id.to_string(),
                "factorId": "missing"
            }
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("factorId [missing] not found"));

    let input = AgentPipelineYaml {
        name: "param-factor-mismatch".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "copy-to-memory",
            "source": {
                "kind": "topic",
                "topicId": source.topic_id.to_string(),
                "factorId": factor_id(&target, "key")
            }
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("does not belong to topic [agent_orders]"));

    let input = AgentPipelineYaml {
        name: "action-target-unknown".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "write-factor",
            "topicId": "missing"
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains(".target: topicId [missing] not found"));

    let input = AgentPipelineYaml {
        name: "action-factor-no-topic".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "write-factor",
            "factorId": factor_id(&source, "key")
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error
        .message
        .contains("factorId is provided without topicId"));

    let input = AgentPipelineYaml {
        name: "action-factor-mismatch".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "write-factor",
            "topicId": target.topic_id.to_string(),
            "factorId": factor_id(&source, "key")
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("does not belong to topic [agent_orders_out]"));

    let input = AgentPipelineYaml {
        name: "action-mapping-no-target".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "insert-row",
            "mapping": [{"source": {"kind": "constant", "value": "1"}}]
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error
        .message
        .contains("mapping is provided without target topicId"));

    let input = AgentPipelineYaml {
        name: "action-mapping-factor-mismatch".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "insert-row",
            "topicId": target.topic_id.to_string(),
            "mapping": [{"factorId": factor_id(&source, "key")}]
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("does not belong to topic [agent_orders_out]"));

    let input = AgentPipelineYaml {
        name: "action-mapping-source-scope".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "insert-row",
            "topicName": "agent_orders_out",
            "mapping": [{
                "factorName": "key",
                "source": {
                    "kind": "topic",
                    "topicName": "agent_orders_out",
                    "factorName": "key"
                }
            }]
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("out of scope"));

    let input = AgentPipelineYaml {
        name: "action-on-scope".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "alarm",
            "on": condition_joint("agent_orders_out", "key")
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("out of scope"));

    let input = AgentPipelineYaml {
        name: "pipeline-on-scope".into(),
        source_topic_name: "agent_orders".into(),
        on: Some(condition_joint("agent_orders_out", "key")),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("pipeline.on"));

    let input = AgentPipelineYaml {
        name: "stage-on-scope".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(
            json!([{
                "name": "s",
                "on": condition_joint("agent_orders_out", "key"),
                "units": []
            }])
            .as_array()
            .unwrap()
            .clone(),
        ),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("stages[0].on"));

    let input = AgentPipelineYaml {
        name: "unit-on-scope".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(
            json!([{
                "name": "s",
                "units": [{
                    "name": "u",
                    "on": condition_joint("agent_orders_out", "key"),
                    "do": []
                }]
            }])
            .as_array()
            .unwrap()
            .clone(),
        ),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("units[0].on"));

    // Non-object elements are ignored by converters, then rejected by typed parse.
    let input = AgentPipelineYaml {
        name: "malformed-shapes".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(
            json!([
                "not-a-stage",
                {
                    "name": "s",
                    "on": {
                        "jointType": "and",
                        "filters": [
                            "not-a-condition",
                            {"jointType": "or", "filters": ["nested-not-condition"]}
                        ]
                    },
                    "units": [
                        "not-a-unit",
                        {
                            "name": "u",
                            "do": ["not-an-action"]
                        }
                    ]
                }
            ])
            .as_array()
            .unwrap()
            .clone(),
        ),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("Invalid pipeline agent YAML"));

    // Non-object parameter and mapping items exercise converter guards.
    let input = AgentPipelineYaml {
        name: "malformed-param".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "copy-to-memory",
            "source": "not-a-parameter"
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("Invalid pipeline agent YAML"));

    let input = AgentPipelineYaml {
        name: "malformed-mapping-item".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "insert-row",
            "topicName": "agent_orders_out",
            "mapping": [
                "not-a-mapping",
                {
                    "factorName": "key",
                    "source": {
                        "kind": "topic",
                        "topicName": "agent_orders",
                        "factorName": "key"
                    }
                }
            ]
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("Invalid pipeline agent YAML"));

    // Full successful conversion covering nested parameters, on, by, mapping.
    let complex_stages = json!([{
        "name": "s1",
        "on": {
            "jointType": "and",
            "filters": [
                {
                    "jointType": "or",
                    "filters": [{
                        "left": {
                            "kind": "topic",
                            "topicName": "agent_orders",
                            "factorName": "key"
                        },
                        "operator": "equals",
                        "right": {"kind": "constant", "value": "a"}
                    }]
                }
            ]
        },
        "units": [{
            "name": "u1",
            "on": condition_joint("agent_orders", "key"),
            "do": [
                {
                    "type": "copy-to-memory",
                    "variableName": "v",
                    "source": {
                        "kind": "topic",
                        "topicName": "agent_orders",
                        "factorName": "key",
                        "parameters": [
                            {"kind": "constant", "value": "x"},
                            "not-a-parameter",
                            {
                                "kind": "topic",
                                "topicName": "agent_orders",
                                "factorName": "amount"
                            },
                            {
                                "kind": "topic",
                                "topicName": "agent_orders"
                            }
                        ],
                        "on": condition_joint("agent_orders", "key")
                    }
                },
                {
                    "type": "insert-or-merge-row",
                    "topicName": "agent_orders_out",
                    "accumulateMode": "standard",
                    "by": condition_joint("agent_orders_out", "key"),
                    "on": condition_joint("agent_orders", "key"),
                    "mapping": [
                        {
                            "factorName": "key",
                            "source": {
                                "kind": "topic",
                                "topicName": "agent_orders",
                                "factorName": "key"
                            }
                        },
                        {
                            "factorName": "amount",
                            "source": {
                                "kind": "topic",
                                "topicName": "agent_orders",
                                "factorName": "amount"
                            }
                        }
                    ]
                },
                {
                    "type": "write-factor",
                    "topicId": target.topic_id.to_string(),
                    "factorName": "key"
                },
                {
                    "type": "alarm",
                    "severity": "medium",
                    "message": "ok",
                    "on": condition_joint("agent_orders", "key")
                }
            ]
        }]
    }]);
    let input = AgentPipelineYaml {
        name: "complex-agent".into(),
        source_topic_name: "agent_orders".into(),
        trigger_type: Some("insert".into()),
        enabled: Some(true),
        validated: Some(true),
        conditional: Some(false),
        on: Some(json!({
            "jointType": "and",
            "filters": [
                topic_condition("agent_orders", "key"),
                {
                    "left": {
                        "kind": "topic",
                        "topicName": "agent_orders",
                        "factorName": "key"
                    },
                    "operator": "equals"
                },
                {
                    "right": {"kind": "constant", "value": "k"},
                    "operator": "equals"
                }
            ]
        })),
        stages: Some(complex_stages.as_array().unwrap().clone()),
    };
    let built = build_pipeline_from_agent(
        &input,
        &tenant,
        harness.pipelines.as_ref(),
        harness.topics.as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(built.action_type, "create");
    assert_eq!(built.pipeline.name, "complex-agent");
    assert_eq!(built.pipeline.topic_id, source.topic_id);
    assert_eq!(
        built.topic_id_mapping.get("agent_orders").map(String::as_str),
        Some(source.topic_id.as_str())
    );
    assert_eq!(
        built
            .factor_id_mapping
            .get("agent_orders.key")
            .map(String::as_str),
        Some(factor_id(&source, "key").as_str())
    );
    assert_eq!(
        built
            .factor_id_mapping
            .get("agent_orders_out.key")
            .map(String::as_str),
        Some(factor_id(&target, "key").as_str())
    );
    assert!(built
        .factor_id_mapping
        .contains_key("agent_orders.amount"));

    // Validation error inside a nested parameters array.
    let input = AgentPipelineYaml {
        name: "param-child-out-of-scope".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(stage_with_action(json!({
            "type": "copy-to-memory",
            "source": {
                "kind": "topic",
                "topicName": "agent_orders",
                "parameters": [{
                    "kind": "topic",
                    "topicName": "agent_orders_out",
                    "factorName": "key"
                }]
            }
        }))),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(input).await);
    assert!(error.message.contains("parameters[0]"));
    assert!(error.message.contains("out of scope"));

    // A joint without filters is accepted.
    let input = AgentPipelineYaml {
        name: "empty-joint".into(),
        source_topic_name: "agent_orders".into(),
        on: Some(json!({"jointType": "and"})),
        ..AgentPipelineYaml::default()
    };
    let built = build(input).await.unwrap();
    assert_eq!(built.action_type, "create");
    assert!(built.pipeline.on.is_some());

    // Update path reuses inner ids for matching stages/units/actions.
    let mut existing_pipeline = insert_row_pipeline(&source, &target, "reuse-ids");
    existing_pipeline.stages[0].name = "s1".into();
    existing_pipeline.stages[0].units[0].name = "u1".into();
    let existing = create_pipeline(&harness, existing_pipeline).await;
    let existing_stage_id = existing.stages[0].stage_id.to_string();
    let existing_unit_id = existing.stages[0].units[0].unit_id.to_string();
    let existing_action_id = existing.stages[0].units[0].actions[0].action_id().to_string();
    let update_input = AgentPipelineYaml {
        name: "reuse-ids".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(
            json!([{
                "name": "s1",
                "units": [{
                    "name": "u1",
                    "do": [{
                        "type": "insert-row",
                        "topicName": "agent_orders_out",
                        "accumulateMode": "standard",
                        "mapping": [
                            {
                                "factorName": "key",
                                "source": {
                                    "kind": "topic",
                                    "topicName": "agent_orders",
                                    "factorName": "key"
                                }
                            },
                            {
                                "factorName": "amount",
                                "source": {
                                    "kind": "topic",
                                    "topicName": "agent_orders",
                                    "factorName": "amount"
                                }
                            }
                        ]
                    }]
                }]
            }])
            .as_array()
            .unwrap()
            .clone(),
        ),
        ..AgentPipelineYaml::default()
    };
    let built_update = build(update_input).await.unwrap();
    assert_eq!(built_update.action_type, "update");
    assert_eq!(
        built_update.pipeline.stages[0].stage_id.to_string(),
        existing_stage_id
    );
    assert_eq!(
        built_update.pipeline.stages[0].units[0].unit_id.to_string(),
        existing_unit_id
    );
    assert_eq!(
        built_update.pipeline.stages[0].units[0].actions[0]
            .action_id()
            .to_string(),
        existing_action_id
    );
    assert_eq!(built_update.pipeline.version, existing.version);

    // Update branch reuse_inner_ids guard branches, then parse failure.
    let weird_update = AgentPipelineYaml {
        name: "reuse-ids".into(),
        source_topic_name: "agent_orders".into(),
        stages: Some(
            json!([
                {"units": []},
                {"name": "missing-stage"},
                {
                    "name": "s1",
                    "units": [
                        {"do": []},
                        {"name": "new-unit"},
                        {"name": "u1"}
                    ]
                },
                {"name": "s1", "units": "not-an-array"}
            ])
            .as_array()
            .unwrap()
            .clone(),
        ),
        ..AgentPipelineYaml::default()
    };
    let error = unwrap_api_err(build(weird_update).await);
    assert!(error.message.contains("Invalid pipeline agent YAML"));
}

#[tokio::test]
async fn agent_router_branches_and_yaml_errors() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "router_orders",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let target = create_topic(
        &harness,
        topic(
            "router_orders_out",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let pipeline = create_pipeline(
        &harness,
        insert_row_pipeline(&source, &target, "router-pipeline"),
    )
    .await;

    // Query parameter variants and misses.
    let (status, yaml) = send_raw(
        &harness.router,
        Method::GET,
        &format!("/pipeline/yaml/agent-view?pipeline_id={}", pipeline.pipeline_id),
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{yaml}");
    let (status, _) = send_raw(
        &harness.router,
        Method::GET,
        "/pipeline/name/yaml/agent-view?queryName=router-pipeline",
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send_raw(
        &harness.router,
        Method::GET,
        "/pipeline/name/yaml/agent-view?name=missing",
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send_raw(
        &harness.router,
        Method::GET,
        "/pipeline/name/yaml/agent-view",
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Tenant mismatch on load view.
    let tenant2_ctx = fixed_context("tenant-2", 80_000);
    let mut tenant2_source = Topic {
        name: "router_tenant2_source".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        data_source_id: Some("ds1".into()),
        factors: vec![
            factor("key", FactorType::Text),
            factor("amount", FactorType::Number),
        ],
        ..Topic::default()
    };
    harness
        .topics
        .create(&mut tenant2_source, &tenant2_ctx)
        .await
        .unwrap();
    let mut tenant2_pipeline =
        insert_row_pipeline(&tenant2_source, &tenant2_source, "tenant2-router-pipeline");
    harness
        .pipelines
        .create(&mut tenant2_pipeline, &tenant2_ctx)
        .await
        .unwrap();
    let (status, _) = send_raw(
        &harness.router,
        Method::GET,
        &format!(
            "/pipeline/yaml/agent-view?pipelineId={}",
            tenant2_pipeline.pipeline_id
        ),
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // System topic pipeline hidden from agent view by name and id.
    let system_topic = create_topic(
        &harness,
        Topic {
            name: "router_system_source".into(),
            topic_type: TopicType::Distinct,
            kind: TopicKind::System,
            data_source_id: Some("ds1".into()),
            factors: vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
            ..Topic::default()
        },
    )
    .await;
    let system_pipeline = create_pipeline(
        &harness,
        insert_row_pipeline(&system_topic, &target, "router-system-pipeline"),
    )
    .await;
    let (status, _) = send_raw(
        &harness.router,
        Method::GET,
        "/pipeline/name/yaml/agent-view?query_name=router-system-pipeline",
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send_raw(
        &harness.router,
        Method::GET,
        &format!(
            "/pipeline/yaml/agent-view?pipelineId={}",
            system_pipeline.pipeline_id
        ),
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // A pipeline whose source topic no longer resolves makes all views fail.
    let mut orphan_pipeline = pipeline.clone();
    orphan_pipeline.pipeline_id = Default::default();
    orphan_pipeline.name = "orphan-pipeline".into();
    orphan_pipeline.topic_id = TopicId::new("missing-source");
    harness
        .pipelines
        .create(&mut orphan_pipeline, &harness.context)
        .await
        .unwrap();
    let (status, _) = send_raw(
        &harness.router,
        Method::GET,
        "/pipeline/all/yaml/agent-view",
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Invalid UTF-8 body.
    let (status, bytes) = send_raw_bytes(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        vec![0xff, 0xfe, 0xfd],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8_lossy(&bytes).contains("Invalid YAML"));

    // YAML that cannot convert to JSON (non-string mapping keys).
    let (status, body) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        "? [1, 2]\n: value\n".into(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // YAML that parses as YAML but not as AgentPipelineYaml.
    let (status, body) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        "name: [1, 2]\nsourceTopicName: router_orders\n".into(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // dryRun accepts 1/true variants.
    let yaml_body = "name: router-agent\nsourceTopicName: router_orders\ntype: insert\nstages:\n  - name: s\n    units:\n      - name: u\n        do:\n          - type: insert-row\n            topicName: router_orders_out\n            mapping:\n              - factorName: key\n                source:\n                  kind: topic\n                  topicName: router_orders\n                  factorName: key\n".to_string();
    let (status, body) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert?dryRun=1",
        "application/x-yaml",
        yaml_body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let value: JsonValue =
        serde_json::to_value(serde_yaml::from_str::<serde_yaml::Value>(&body).unwrap()).unwrap();
    assert_eq!(value["action"], "would_create");

    // Dry-run against an existing pipeline reports would_update.
    let (status, body) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert?dry_run=true",
        "application/x-yaml",
        "name: router-pipeline\nsourceTopicName: router_orders\ntype: insert\n".into(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let value: JsonValue =
        serde_json::to_value(serde_yaml::from_str::<serde_yaml::Value>(&body).unwrap()).unwrap();
    assert_eq!(value["action"], "would_update");
    assert_eq!(value["dryRun"], true);
}

#[tokio::test]
#[allow(clippy::default_constructed_unit_structs)]
async fn writer_registry_default_and_timeout_variants() {
    let registry = ExternalWriterRegistry::default();
    register_prebuilt_writers(&registry);
    let writer_id = ng::model::ExternalWriterId::new("writer-1");
    assert!(!registry.has_writer(&writer_id));
    assert!(registry.find_writer(&writer_id).is_none());
    let writer: Arc<dyn ExternalWriter> = Arc::new(ElasticSearchExternalWriter);
    registry.register_writer(writer_id.clone(), writer.clone());
    assert!(registry.has_writer(&writer_id));
    let registered = registry.find_writer(&writer_id).unwrap();
    assert!(registered.pat.is_none());
    assert!(registered.url.is_none());
    assert!(registered.writer.run(ExternalWriterParams::default()).await.unwrap());

    let record_id = ng::model::ExternalWriterId::new("writer-2");
    let record = ExternalWriterRecord {
        writer_id: record_id.clone(),
        writer_code: "w2".into(),
        writer_type: ELASTIC_SEARCH_WRITER_TYPE.into(),
        pat: Some("pat".into()),
        url: Some("http://example".into()),
        tenant_id: Some(TenantId::new("tenant-1")),
        options: Row::new(),
    };
    registry.register_record(&record, writer);
    let registered = registry.find_writer(&record_id).unwrap();
    assert_eq!(registered.pat.as_deref(), Some("pat"));
    assert_eq!(registered.url.as_deref(), Some("http://example"));

    let mut options = Row::new();
    options.insert("timeout_secs".into(), Value::Int(9));
    let config = ExternalWriterConfig {
        writer_type: STANDARD_WRITER_TYPE.into(),
        options: options.clone(),
        ..ExternalWriterConfig::default()
    };
    assert_eq!(
        standard_writer_timeout_from_config(&config),
        Duration::from_secs(9)
    );
    let kafka_error = KafkaExternalWriter::default()
        .run(ExternalWriterParams {
            url: Some("not-kafka".into()),
            ..ExternalWriterParams::default()
        })
        .await
        .unwrap_err();
    assert!(kafka_error.to_string().contains("Invalid Kafka URL format"));
    let kafka_no_brokers = registry
        .create_writer(KAFKA_WRITER_TYPE, &ExternalWriterConfig::default())
        .unwrap()
        .run(ExternalWriterParams {
            url: Some("kafka://".into()),
            ..ExternalWriterParams::default()
        })
        .await
        .unwrap_err();
    assert!(kafka_no_brokers.to_string().contains("no brokers"));
    let standard = StandardExternalWriter::default();
    assert_eq!(standard.timeout(), Duration::from_secs(60));
}

#[tokio::test(start_paused = true)]
#[allow(clippy::default_constructed_unit_structs)]
async fn kafka_writer_client_init_failure_with_paused_time() {
    let writer = KafkaExternalWriter::default();
    let mut row = Row::new();
    row.insert("key".into(), Value::String("value".into()));
    let params = ExternalWriterParams {
        pat: Some("topic".into()),
        url: Some("kafka://127.0.0.1:1,,127.0.0.1:2".into()),
        current_data: Some(row),
        ..ExternalWriterParams::default()
    };
    let error = writer.run(params).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Kafka producer initialization failed"),
        "{error}"
    );
}

#[tokio::test]
async fn connectors_error_paths_without_broker() {
    let harness = setup().await;
    let payload = serde_json::to_vec(&json!({
        "pat": "pat-1",
        "code": "orders",
        "triggerType": "insert",
        "tenantId": "tenant-1",
        "data": {"key": "k"}
    }))
    .unwrap();
    let decoded = decode_trigger_message(&payload).unwrap();
    assert_eq!(decoded.pat.as_deref(), Some("pat-1"));
    assert!(decode_trigger_message(b"not-json").is_err());
    assert!(handle_trigger_message(&harness.surface, &payload)
        .await
        .is_err());

    // Broker list parsing and empty topic validation.
    let settings = KafkaSettings {
        bootstrap_servers: " , 127.0.0.1:1 , ".into(),
        topics: vec![],
    };
    assert_eq!(settings.brokers(), vec!["127.0.0.1:1"]);
    let error = consume_kafka_once(&harness.surface, &settings, 1)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert!(error.message.contains("topics is required"));

    // RabbitMQ constructor and queue validation.
    let connector = RabbitmqConnector::new(
        harness.surface.clone(),
        RabbitmqSettings::default(),
    );
    let error = connector.run_once().await.unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert!(error.message.contains("RabbitMQ queue is required"));

    // Connection failure against an immediately closing local listener.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            drop(socket);
        }
    });
    let rabbit_settings = RabbitmqSettings {
        host: "127.0.0.1".into(),
        port,
        virtual_host: "vh".into(),
        username: "guest".into(),
        password: "guest".into(),
        queue: "q".into(),
        durable: false,
        auto_delete: false,
    };
    assert_eq!(
        rabbit_settings.connection_uri(),
        format!("amqp://guest:guest@127.0.0.1:{port}/vh")
    );
    let connector = RabbitmqConnector::new(harness.surface.clone(), rabbit_settings);
    let result = tokio::time::timeout(Duration::from_secs(5), connector.run_once())
        .await
        .expect("rabbit connection attempt should not hang");
    let error = result.unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.message.contains("RabbitMQ connection failed"), "{error}");
    server.abort();
}

#[tokio::test]
async fn connector_run_loops_retry_after_errors() {
    let harness = setup().await;
    let kafka = KafkaConnector::new(harness.surface.clone(), KafkaSettings::default());
    let handle = tokio::spawn(kafka.run());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!handle.is_finished());
    handle.abort();
    let _ = handle.await;

    let rabbit = RabbitmqConnector::new(harness.surface.clone(), RabbitmqSettings::default());
    let handle = tokio::spawn(rabbit.run());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!handle.is_finished());
    handle.abort();
    let _ = handle.await;
}

#[tokio::test(start_paused = true)]
async fn kafka_consume_connection_failure_with_paused_time() {
    let harness = setup().await;
    let settings = KafkaSettings {
        bootstrap_servers: "127.0.0.1:1,127.0.0.1:2".into(),
        topics: vec!["topic-1".into()],
    };
    let error = consume_kafka_once(&harness.surface, &settings, 1)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.message.contains("Kafka connection failed"), "{error}");
}

#[tokio::test]
async fn serverless_remaining_branches() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "serverless_orders",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let _ = source;
    let payload = serde_json::to_vec(&json!({
        "pat": "pat-1",
        "code": "serverless_orders",
        "triggerType": "insert",
        "tenantId": "tenant-1",
        "data": {"key": "k"}
    }))
    .unwrap();

    // Missing body for function URL.
    let event = FunctionUrlEvent {
        raw_path: "/pipeline/data".into(),
        headers: HashMap::from([("authorization".into(), "Bearer pat-1".into())]),
        body: None,
        is_base64_encoded: false,
    };
    let response = handle_function_url(&harness.surface, &event).await;
    assert_eq!(response.status_code, 400);
    assert_eq!(response.body["detail"], "request body is required");

    // Invalid base64 body.
    let event = FunctionUrlEvent {
        body: Some("not-base64!!!".into()),
        is_base64_encoded: true,
        ..event
    };
    let response = handle_function_url(&harness.surface, &event).await;
    assert_eq!(response.status_code, 400);
    assert!(response.body["detail"]
        .as_str()
        .unwrap()
        .contains("invalid base64"));

    // Authorization header without token and lowercase header name.
    let event = FunctionUrlEvent {
        raw_path: "/pipeline/data".into(),
        headers: HashMap::from([("authorization".into(), "Bearer".into())]),
        body: Some(String::from_utf8(payload.clone()).unwrap()),
        is_base64_encoded: false,
    };
    let response = handle_function_url(&harness.surface, &event).await;
    assert_eq!(response.status_code, 400);
    let event = FunctionUrlEvent {
        headers: HashMap::from([("AUTHORIZATION".into(), "Bearer pat-1".into())]),
        ..event
    };
    let response = handle_function_url(&harness.surface, &event).await;
    assert_eq!(response.status_code, 200, "{:?}", response.body);

    // Trigger payload that already carries a trace id keeps it unchanged.
    let traced_payload = serde_json::to_vec(&json!({
        "pat": "pat-1",
        "code": "serverless_orders",
        "triggerType": "insert",
        "tenantId": "tenant-1",
        "data": {"key": "k"},
        "traceId": "existing-trace"
    }))
    .unwrap();
    let event = FunctionUrlEvent {
        body: Some(String::from_utf8(traced_payload).unwrap()),
        ..event
    };
    let response = handle_function_url(&harness.surface, &event).await;
    assert_eq!(response.status_code, 200, "{:?}", response.body);
    assert_eq!(response.body["traceId"], "existing-trace");

    // Invalid trigger body and trigger error propagation.
    let event = FunctionUrlEvent {
        body: Some("not-json".into()),
        ..event
    };
    let response = handle_function_url(&harness.surface, &event).await;
    assert_eq!(response.status_code, 400);
    let event = FunctionUrlEvent {
        body: Some(
            String::from_utf8(
                serde_json::to_vec(&json!({
                    "pat": "pat-1",
                    "code": "missing",
                    "triggerType": "insert",
                    "tenantId": "tenant-1",
                    "data": {"key": "k"}
                }))
                .unwrap(),
            )
            .unwrap(),
        ),
        ..event
    };
    let response = handle_function_url(&harness.surface, &event).await;
    assert_eq!(response.status_code, 404);

    // S3 event load failure path.
    let s3_event = S3Event {
        records: vec![
            S3EventRecord {
                s3: S3EventRecordInner {
                    bucket: ng::kernel::surface::serverless::S3Bucket::default(),
                    object: S3Object {
                        key: "monitor/tenant-1/fail.json".into(),
                    },
                },
            },
            S3EventRecord {
                s3: S3EventRecordInner {
                    bucket: ng::kernel::surface::serverless::S3Bucket::default(),
                    object: S3Object {
                        key: "monitor/tenant-1/ok.json".into(),
                    },
                },
            },
        ],
    };
    let s3_loader = |key: String| async move {
        if key.contains("fail") {
            Err(ApiError::internal("load failed"))
        } else {
            Ok(b"invalid-payload".to_vec())
        }
    };
    let results = handle_s3_event(&harness.surface, &s3_event, s3_loader).await;
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].as_ref().unwrap_err().status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(results[1].as_ref().unwrap_err().status, StatusCode::BAD_REQUEST);
    let results = handle_s3_event(&harness.surface, &S3Event::default(), s3_loader).await;
    assert!(results.is_empty());
    assert_eq!(
        extract_s3_tenant_id("monitor/tenant-1/file.json").as_deref(),
        Some("tenant-1")
    );
    assert_eq!(extract_s3_tenant_id("monitor/file.json"), None);

    // SQS empty event and valid message.
    let results = handle_sqs_event(&harness.surface, &SqsEvent::default()).await;
    assert!(results.is_empty());
    let record = SqsRecord {
        body: String::from_utf8(payload.clone()).unwrap(),
    };
    let results = handle_sqs_event(
        &harness.surface,
        &SqsEvent {
            records: vec![record],
        },
    )
    .await;
    assert_eq!(results.len(), 1);
    assert!(results[0].is_ok());
    assert!(handle_sqs_message(&harness.surface, b"invalid").await.is_err());
    assert!(handle_s3_object(&harness.surface, b"invalid").await.is_err());

    // EventBridge validation and callback error propagation.
    let listener = |_tenant: String, name: String| async move {
        if name == "fail" {
            Err(ApiError::internal("listener failed"))
        } else {
            Ok(())
        }
    };
    let error = handle_event_bridge(
        &EventBridgeEvent {
            tenant_id: "  ".into(),
            listener: "l".into(),
        },
        listener,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    let error = handle_event_bridge(
        &EventBridgeEvent {
            tenant_id: "tenant-1".into(),
            listener: "fail".into(),
        },
        listener,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    handle_event_bridge(
        &EventBridgeEvent {
            tenant_id: "tenant-1".into(),
            listener: "ok".into(),
        },
        listener,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn surface_route_error_closure_branches() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "closure_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;

    // Missing topic id uses the schema_by_id not-found closure.
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/row?topicId=missing-topic&dataId=1",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Rerun on a missing data id reports not found from the data service.
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        &format!("/topic/data/rerun?topicId={}&dataId=9999", source.topic_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Adhoc snapshot requires both scheduler id and a valid process date.
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/topic/snapshot/scheduler/adhoc?schedulerId=missing",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/topic/snapshot/scheduler/adhoc?schedulerId=missing&process_date=bad-date",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Rerun-by-error requires a non-empty uid in every detail entry.
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/log/rerun/error",
        Some(json!({"errorDetails": [{}]})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/log/rerun/error",
        Some(json!({"errorDetails": [{"uid": "  "}]})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Delete pipeline validates required id and accepts snake_case alias.
    let (status, _) = send_json(&harness.router, Method::DELETE, "/pipeline", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_json(
        &harness.router,
        Method::DELETE,
        "/pipeline?pipeline_id=missing-pipeline",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Delete snapshot scheduler validates required id and accepts snake_case alias.
    let (status, _) = send_json(
        &harness.router,
        Method::DELETE,
        "/topic/snapshot/scheduler",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_json(
        &harness.router,
        Method::DELETE,
        "/topic/snapshot/scheduler?scheduler_id=missing-scheduler",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Syntactically invalid YAML reports the YAML parse error closure.
    let (status, body) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        "name: [unclosed\n".into(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("Invalid YAML"), "{body}");
}

#[tokio::test]
async fn agent_scope_by_without_target_and_reuse_new_action() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "agent_scope_source",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let target = create_topic(
        &harness,
        topic(
            "agent_scope_target",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    create_pipeline(
        &harness,
        insert_row_pipeline(&source, &target, "agent-scope-existing"),
    )
    .await;
    let input = AgentPipelineYaml {
        name: "agent-scope-existing".into(),
        source_topic_name: source.name.clone(),
        stages: Some(vec![json!({
            "name": "s",
            "units": [{
                "name": "u",
                "do": [
                    {
                        "type": "delete-row",
                        "topicName": target.name,
                        "by": {"jointType": "and", "filters": []}
                    },
                    {
                        "type": "read-row",
                        "variableName": "v",
                        "by": {"jointType": "and", "filters": []}
                    }
                ]
            }]
        })]),
        ..AgentPipelineYaml::default()
    };
    let built = build_pipeline_from_agent(
        &input,
        &TenantId::new("tenant-1"),
        &harness.pipelines,
        &harness.topics,
    )
    .await
    .unwrap();
    assert_eq!(built.action_type, "update");
    assert_eq!(built.pipeline.stages.len(), 1);
    assert!(built.factor_id_mapping.is_empty());
}

#[tokio::test]
async fn agent_validation_propagation_error_paths() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "agent_validation_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let target = create_topic(
        &harness,
        topic(
            "agent_validation_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let other = create_topic(
        &harness,
        topic(
            "agent_validation_other",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let tenant_id = TenantId::new("tenant-1");
    let missing_param = json!({
        "kind": "topic",
        "topicName": "missing-topic",
        "factorName": "key"
    });
    let source_param = json!({
        "kind": "topic",
        "topicName": source.name,
        "factorName": "key"
    });
    let condition_json = |left: JsonValue, right: JsonValue| {
        json!({
            "left": left,
            "operator": "equals",
            "right": right
        })
    };
    let joint_json = |condition: JsonValue| json!({"jointType": "and", "filters": [condition]});

    let stages_cases: Vec<(String, JsonValue)> = vec![
        (
            "right-parameter-error".into(),
            json!({"name": "s", "on": joint_json(condition_json(source_param.clone(), missing_param.clone()))}),
        ),
        (
            "nested-parameter-error".into(),
            json!({
                "name": "s",
                "units": [{
                    "name": "u",
                    "do": [{
                        "type": "copy-to-memory",
                        "variableName": "v",
                        "source": {
                            "kind": "computed",
                            "type": "add",
                            "parameters": [missing_param.clone(), {"kind": "constant", "value": "1"}]
                        }
                    }]
                }]
            }),
        ),
        (
            "parameter-on-error".into(),
            json!({
                "name": "s",
                "units": [{
                    "name": "u",
                    "do": [{
                        "type": "copy-to-memory",
                        "variableName": "v",
                        "source": {
                            "kind": "constant",
                            "value": "x",
                            "on": joint_json(condition_json(source_param.clone(), missing_param.clone()))
                        }
                    }]
                }]
            }),
        ),
        (
            "action-by-error".into(),
            json!({
                "name": "s",
                "units": [{
                    "name": "u",
                    "do": [{
                        "type": "delete-row",
                        "topicName": target.name,
                        "by": joint_json(condition_json(source_param.clone(), missing_param.clone()))
                    }]
                }]
            }),
        ),
        (
            "action-source-error".into(),
            json!({
                "name": "s",
                "units": [{
                    "name": "u",
                    "do": [{
                        "type": "write-factor",
                        "topicName": target.name,
                        "mapping": [],
                        "source": missing_param.clone()
                    }]
                }]
            }),
        ),
        (
            "mapping-source-error".into(),
            json!({
                "name": "s",
                "units": [{
                    "name": "u",
                    "do": [{
                        "type": "insert-row",
                        "topicName": target.name,
                        "mapping": [{
                            "factorName": "key",
                            "source": missing_param.clone()
                        }]
                    }]
                }]
            }),
        ),
        (
            "action-on-error".into(),
            json!({
                "name": "s",
                "units": [{
                    "name": "u",
                    "do": [{
                        "type": "alarm",
                        "message": "m",
                        "on": joint_json(condition_json(source_param.clone(), missing_param.clone()))
                    }]
                }]
            }),
        ),
        (
            "unit-on-error".into(),
            json!({
                "name": "s",
                "units": [{
                    "name": "u",
                    "on": joint_json(condition_json(source_param.clone(), missing_param.clone())),
                    "do": []
                }]
            }),
        ),
    ];

    for (name, stage) in stages_cases {
        let input = AgentPipelineYaml {
            name: format!("validation-{name}"),
            source_topic_name: source.name.clone(),
            stages: Some(vec![stage]),
            ..AgentPipelineYaml::default()
        };
        let result = build_pipeline_from_agent(
            &input,
            &tenant_id,
            &harness.pipelines,
            &harness.topics,
        )
        .await;
        let error = match result {
            Ok(_) => panic!("expected agent validation error for {name}"),
            Err(error) => error,
        };
        assert!(
            error.message.contains("missing-topic"),
            "{name}: {error}"
        );
    }

    // Out-of-scope validation error propagation paths.
    let scope_cases: Vec<(String, JsonValue)> = vec![
        (
            "parameter-on-scope".into(),
            json!({
                "name": "s",
                "units": [{
                    "name": "u",
                    "do": [{
                        "type": "copy-to-memory",
                        "variableName": "v",
                        "source": {
                            "kind": "topic",
                            "topicName": source.name,
                            "factorName": "key",
                            "on": joint_json(condition_json(
                                json!({"kind": "topic", "topicName": target.name, "factorName": "key"}),
                                json!({"kind": "constant", "value": "x"})
                            ))
                        }
                    }]
                }]
            }),
        ),
        (
            "condition-right-scope".into(),
            json!({
                "name": "s",
                "on": joint_json(condition_json(
                    source_param.clone(),
                    json!({"kind": "topic", "topicName": target.name, "factorName": "key"})
                ))
            }),
        ),
        (
            "action-by-scope".into(),
            json!({
                "name": "s",
                "units": [{
                    "name": "u",
                    "do": [{
                        "type": "delete-row",
                        "topicName": target.name,
                        "by": joint_json(condition_json(
                            json!({"kind": "topic", "topicName": other.name, "factorName": "key"}),
                            json!({"kind": "constant", "value": "x"})
                        ))
                    }]
                }]
            }),
        ),
    ];
    for (name, stage) in scope_cases {
        let input = AgentPipelineYaml {
            name: format!("scope-{name}"),
            source_topic_name: source.name.clone(),
            stages: Some(vec![stage]),
            ..AgentPipelineYaml::default()
        };
        let result = build_pipeline_from_agent(
            &input,
            &tenant_id,
            &harness.pipelines,
            &harness.topics,
        )
        .await;
        let error = match result {
            Ok(_) => panic!("expected agent scope error for {name}"),
            Err(error) => error,
        };
        assert!(
            error.message.contains("out of scope")
                || error.message.contains("not found")
                || error.message.contains("does not belong"),
            "{name}: {error}"
        );
    }
}
