use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use base64::Engine as _;
use chrono::NaiveDate;
use http_body_util::BodyExt;
use serde_json::{Value as JsonValue, json};
use tower::ServiceExt;

use ng::backend::memory::MemoryStorage;
use ng::data::{
    DataContext, FixedClock, PipelineService, Principal, SequenceIdGenerator,
    StaticStorageResolver, TopicDataService, TopicService, metadata_schema,
};
use ng::kernel::surface::connectors::{
    KafkaConnector, KafkaSettings, RabbitmqSettings, consume_kafka_once, decode_trigger_message,
    handle_trigger_message,
};
use ng::kernel::surface::serverless::{
    EventBridgeEvent, FunctionUrlEvent, S3Event, S3EventRecord, S3EventRecordInner, S3Object,
    SqsEvent, SqsRecord, extract_s3_tenant_id, handle_event_bridge, handle_function_url,
    handle_s3_event, handle_s3_object, handle_sqs_event, handle_sqs_message,
};
use ng::kernel::topic_snapshot::builders::create_snapshot_target_topic;
use ng::kernel::{
    Engine, ExternalWriterRegistry, KernelConfig, KernelRuntime, PipelineMonitorLogDataService,
    PipelineSurface, TriggerRequest, build_router, register_prebuilt_writers,
};
use ng::model::{
    AccumulateMode, AggregateArithmetic, AlarmActionSeverity, Factor, FactorType, MappingFactor,
    MonitorLogStatus, Parameter, ParameterCondition, ParameterExpression,
    ParameterExpressionOperator, ParameterJoint, ParameterJointType, Pipeline, PipelineAction,
    PipelineStage, PipelineTriggerDataWithPat, PipelineTriggerType, PipelineUnit, Row, TenantId,
    Topic, TopicKind, TopicSnapshotFrequency, TopicSnapshotScheduler, TopicType, Value,
};
use ng::storage::{Criteria, SchemaChange, Storage};

struct SurfaceHarness {
    data: Arc<dyn Storage>,
    context: DataContext,
    topics: Arc<TopicService>,
    pipelines: Arc<PipelineService>,
    resolver: Arc<StaticStorageResolver>,
    engine: Engine,
    surface: Arc<PipelineSurface>,
    router: Router,
}

async fn setup_with_config(config: KernelConfig) -> SurfaceHarness {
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
    let context = DataContext::new(Principal::new("tenant-1").with_user("u-1", "user"))
        .with_ids(Arc::new(SequenceIdGenerator::new(10_000)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));
    let topics = Arc::new(TopicService::new(metadata.clone(), resolver.clone()));
    let pipelines = Arc::new(PipelineService::new(metadata.clone()));
    let schedulers = Arc::new(ng::kernel::TopicSnapshotSchedulerService::new(
        metadata.clone(),
    ));
    let locks = Arc::new(ng::kernel::TopicSnapshotJobLockService::new(metadata));
    let writers = Arc::new(ExternalWriterRegistry::new());
    register_prebuilt_writers(&writers);
    let runtime = Arc::new(KernelRuntime::new(
        topics.clone(),
        pipelines.clone(),
        resolver.clone(),
        writers,
        config,
    ));
    let engine = Engine::new(runtime, context.clone());
    let surface = Arc::new(PipelineSurface::new(
        engine.clone(),
        topics.clone(),
        pipelines.clone(),
        schedulers,
        locks,
        resolver.clone(),
        context.clone(),
    ));
    let router = build_router(surface.clone()).await;
    SurfaceHarness {
        data,
        context,
        topics,
        pipelines,
        resolver,
        engine,
        surface,
        router,
    }
}

async fn setup() -> SurfaceHarness {
    setup_with_config(KernelConfig::default()).await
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

async fn create_topic(harness: &SurfaceHarness, mut topic: Topic) -> Topic {
    harness
        .topics
        .create(&mut topic, &harness.context)
        .await
        .unwrap()
}

async fn create_pipeline(harness: &SurfaceHarness, mut pipeline: Pipeline) -> Pipeline {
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

async fn create_monitor_topic(harness: &SurfaceHarness) -> Topic {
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
        .unwrap()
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

async fn send_raw(
    router: &Router,
    method: Method,
    uri: &str,
    content_type: &str,
    body: String,
) -> (StatusCode, String) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", content_type)
        .body(Body::from(body))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&bytes).to_string())
}

async fn wait_for_rows(harness: &SurfaceHarness, topic: &Topic, expected: usize) -> Vec<Row> {
    let schema = harness.topics.schema_of(topic).await.unwrap();
    let service = TopicDataService::new(
        schema,
        ng::data::ResolvedStorage {
            storage: harness.data.clone(),
            namespace: None,
        },
        harness.context.clone(),
    );
    for _ in 0..200 {
        let rows = service.find(&Criteria::empty()).await.unwrap();
        if rows.len() >= expected {
            return rows;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    service.find(&Criteria::empty()).await.unwrap()
}

async fn read_rows(harness: &SurfaceHarness, topic: &Topic) -> Vec<Row> {
    let schema = harness.topics.schema_of(topic).await.unwrap();
    let service = TopicDataService::new(
        schema,
        ng::data::ResolvedStorage {
            storage: harness.data.clone(),
            namespace: None,
        },
        harness.context.clone(),
    );
    service.find(&Criteria::empty()).await.unwrap()
}

#[tokio::test]
async fn rest_trigger_rerun_and_log_endpoints() {
    let harness = setup().await;
    let _monitor = create_monitor_topic(&harness).await;
    let source = create_topic(
        &harness,
        topic(
            "orders",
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
            "orders_out",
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
        insert_row_pipeline(&source, &target, "orders-pipeline"),
    )
    .await;

    let (status, body) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/data",
        Some(json!({
            "code": "orders",
            "triggerType": "insert",
            "tenantId": "tenant-1",
            "data": {"key": "a", "amount": 10}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["received"], true);
    let trace_a = body["traceId"].as_str().unwrap().to_string();
    let source_id_a = body["internalDataId"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    assert!(!trace_a.is_empty());
    assert_eq!(read_rows(&harness, &target).await.len(), 1);

    // Caller supplied trace id is preserved.
    let (status, body) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/data",
        Some(json!({
            "code": "orders",
            "triggerType": "insert",
            "tenantId": "tenant-1",
            "traceId": "my-trace",
            "data": {"key": "b", "amount": 20}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["traceId"], "my-trace");
    assert_eq!(read_rows(&harness, &target).await.len(), 2);

    let (status, body) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/data/async",
        Some(json!({
            "code": "orders",
            "triggerType": "insert",
            "tenantId": "tenant-1",
            "data": {"key": "c", "amount": 30}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["received"], true);
    let rows = wait_for_rows(&harness, &target, 3).await;
    assert_eq!(rows.len(), 3);

    // Invalid trigger payloads.
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/data",
        Some(json!({"code": "orders", "tenantId": "tenant-1"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/data",
        Some(json!({
            "code": "missing",
            "triggerType": "insert",
            "tenantId": "tenant-1",
            "data": {"key": "x"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // /topic/data/row returns the stored row or null.
    let (status, row_value) = send_json(
        &harness.router,
        Method::GET,
        &format!("/topic/data/row?topicName=orders&dataId={source_id_a}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{row_value}");
    assert_eq!(row_value["key"], "a");
    assert_eq!(row_value["amount"], 10);
    let (status, row_value) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/row?topicName=orders&dataId=999999",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(row_value.is_null());
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/row?topicName=orders",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // /topic/data/rerun dispatches again without creating a new source row.
    let source_before = read_rows(&harness, &source).await.len();
    let (status, body) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/topic/data/rerun?topicName=orders&dataId={source_id_a}&pipelineId={}",
            pipeline.pipeline_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["received"], true);
    assert_eq!(body["internalDataId"], source_id_a.to_string());
    assert_eq!(read_rows(&harness, &target).await.len(), 4);
    assert_eq!(read_rows(&harness, &source).await.len(), source_before);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/rerun?topicName=orders",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/rerun?topicName=unknown&dataId=1",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/topic/data/rerun?topicName=orders&dataId=999999",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Monitor log page accepts filters and translates dataId to string.
    let (status, page) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/log",
        Some(json!({
            "tenantId": "tenant-1",
            "topicId": source.topic_id.to_string(),
            "pipelineId": pipeline.pipeline_id.to_string(),
            "status": "DONE",
            "startDate": "2026-01-01 00:00:00",
            "endDate": "2026-01-03 00:00:00",
            "pageNumber": 1,
            "pageSize": 30
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    let data = page["data"].as_array().unwrap();
    assert!(data.len() >= 4);
    assert!(data.iter().all(|log| log["status"] == "DONE"));
    assert!(data.iter().all(|log| log["dataId"].is_string()));
    assert_eq!(page["pageNumber"], 1);
    let (status, empty_page) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/log",
        Some(json!({
            "tenantId": "tenant-1",
            "traceId": "my-trace",
            "pageNumber": 1,
            "pageSize": 10
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(empty_page["itemCount"], 1);
    assert_eq!(empty_page["data"][0]["traceId"], "my-trace");

    let (status, stats) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/log/stats",
        Some(json!({
            "tenantId": "tenant-1",
            "topicId": source.topic_id.to_string(),
            "sampleSize": 100
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stats}");
    assert!(stats["total"].as_u64().unwrap() >= 4);
    assert!(stats["byStatus"]["DONE"].as_u64().unwrap() >= 4);
    assert_eq!(stats["byStatus"]["ERROR"], 0);
    assert!(stats["insertCount"].as_i64().unwrap() >= 4);
    assert!(stats["sampleSize"].as_u64().unwrap() >= 4);

    let (status, insight) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/log/insight",
        Some(json!({
            "tenantId": "tenant-1",
            "topicId": source.topic_id.to_string(),
            "startDate": "2026-01-01",
            "endDate": "2026-01-03",
            "sampleSize": 100,
            "slowCount": 5
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{insight}");
    assert_eq!(insight["trend"].as_array().unwrap().len(), 3);
    assert!(insight["slowPipelines"].is_array());
    let (status, missing_stats) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/log/stats",
        Some(json!({"tenantId": "tenant-1", "topicId": "missing"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(missing_stats["total"], 0);

    // Monitor log data service methods directly.
    let service = PipelineMonitorLogDataService::new(
        harness.topics.clone(),
        harness.resolver.clone(),
        harness.context.clone(),
    );
    let last = service
        .find_last(source_id_a, source.topic_id.as_str(), "tenant-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        last.pipeline_id.as_ref().map(|id| id.to_string()),
        Some(pipeline.pipeline_id.to_string())
    );
    assert!(
        service
            .find_last(source_id_a, source.topic_id.as_str(), "other")
            .await
            .unwrap()
            .is_none()
    );
    let page = service
        .page(&ng::model::PipelineMonitorLogCriteria {
            tenant_id: Some(TenantId::new("tenant-1")),
            trace_id: Some("my-trace".into()),
            page_number: 1,
            page_size: 10,
            ..ng::model::PipelineMonitorLogCriteria::default()
        })
        .await
        .unwrap();
    assert_eq!(page.item_count, 1);
    assert!(service.find_error_log_with_uid("missing").await.is_err());

    // An error pipeline provides an error log for monitor rerun endpoints.
    let fail_source = create_topic(
        &harness,
        topic(
            "fail_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let error_pipeline = create_pipeline(
        &harness,
        Pipeline {
            topic_id: fail_source.topic_id.clone(),
            name: "fail-read".into(),
            trigger_type: Some(PipelineTriggerType::Insert),
            enabled: Some(true),
            stages: vec![PipelineStage {
                name: "s".into(),
                units: vec![PipelineUnit {
                    name: "u".into(),
                    actions: vec![PipelineAction::ReadRow {
                        action_id: Default::default(),
                        topic_id: target.topic_id.clone(),
                        variable_name: "v".into(),
                        by: Some(ParameterJoint {
                            joint_type: ParameterJointType::And,
                            filters: vec![ParameterCondition::Expression(ParameterExpression {
                                left: Some(Parameter::topic_factor(
                                    target.topic_id.clone(),
                                    factor_id(&target, "key"),
                                )),
                                operator: Some(ParameterExpressionOperator::Equals),
                                right: Some(Parameter::constant("does-not-exist")),
                            })],
                        }),
                    }],
                    ..PipelineUnit::default()
                }],
                ..PipelineStage::default()
            }],
            ..Pipeline::default()
        },
    )
    .await;
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/data",
        Some(json!({
            "code": "fail_source",
            "triggerType": "insert",
            "tenantId": "tenant-1",
            "data": {"key": "x"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (_, error_page) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/log",
        Some(json!({
            "tenantId": "tenant-1",
            "pipelineId": error_pipeline.pipeline_id.to_string(),
            "status": "ERROR",
            "pageNumber": 1,
            "pageSize": 10
        })),
    )
    .await;
    assert_eq!(error_page["itemCount"], 1);
    let uid = error_page["data"][0]["uid"].as_str().unwrap().to_string();
    let error_log = service.find_error_log_with_uid(&uid).await.unwrap();
    assert_eq!(error_log.status, Some(MonitorLogStatus::Error));

    let (status, rerun) = send_json(
        &harness.router,
        Method::GET,
        &format!("/pipeline/log/rerun/uid?uid={uid}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rerun}");
    assert_eq!(rerun["received"], true);
    assert_eq!(rerun["logId"], uid);
    let (status, reruns) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/log/rerun/error",
        Some(json!({"errorDetails": [{"uid": uid}, {"uid": uid}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reruns}");
    assert_eq!(reruns.as_array().unwrap().len(), 2);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/pipeline/log/rerun/uid?uid=missing",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let details = (0..2001).map(|_| json!({"uid": uid})).collect::<Vec<_>>();
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/log/rerun/error",
        Some(json!({"errorDetails": details})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn rest_admin_pipeline_and_snapshot_endpoints() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "orders",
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
            "orders_out",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let mut pipeline = insert_row_pipeline(&source, &target, "admin-pipeline");
    pipeline.enabled = Some(false);

    // POST /pipeline creates.
    let (status, created) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline",
        Some(serde_json::to_value(&pipeline).unwrap()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let pipeline_id = created["pipelineId"].as_str().unwrap().to_string();
    assert_eq!(created["version"], 1);
    assert_eq!(created["tenantId"], "tenant-1");
    assert_eq!(created["enabled"], false);

    // GET /pipeline and /pipeline/all.
    let (status, loaded) = send_json(
        &harness.router,
        Method::GET,
        &format!("/pipeline?pipelineId={pipeline_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{loaded}");
    assert_eq!(loaded["pipelineId"], pipeline_id);
    let (status, all) = send_json(&harness.router, Method::GET, "/pipeline/all", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(all.as_array().unwrap().len(), 1);
    let (status, _) = send_json(&harness.router, Method::GET, "/pipeline", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/pipeline?pipelineId=missing",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Rename and enablement do not bump version.
    let (status, renamed) = send_json(
        &harness.router,
        Method::GET,
        &format!("/pipeline/rename?pipelineId={pipeline_id}&name=renamed"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{renamed}");
    assert_eq!(renamed["name"], "renamed");
    assert_eq!(renamed["version"], 1);
    let (status, enabled) = send_json(
        &harness.router,
        Method::GET,
        &format!("/pipeline/enabled?pipelineId={pipeline_id}&enabled=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{enabled}");
    assert_eq!(enabled["enabled"], true);
    assert_eq!(enabled["version"], 1);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        &format!("/pipeline/enabled?pipelineId={pipeline_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // /pipeline/updated.
    let (status, updated_list) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/updated",
        Some(json!({"lastModified": {"at": "2000-01-01 00:00:00"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated_list}");
    assert_eq!(updated_list.as_array().unwrap().len(), 1);
    let (status, empty) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline/updated",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(empty.as_array().unwrap().is_empty());

    // POST /pipeline updates with optimistic lock.
    let mut update_value = enabled.clone();
    update_value["name"] = json!("renamed-2");
    let (status, updated) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline",
        Some(update_value),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["version"], 2);
    assert_eq!(updated["name"], "renamed-2");
    let mut stale = updated.clone();
    stale["version"] = json!(1);
    let (status, _) = send_json(&harness.router, Method::POST, "/pipeline", Some(stale)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // System source pipelines are rejected by admin and agent routes.
    let mut system_topic = Topic {
        name: "system_source".into(),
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
    let system_pipeline = insert_row_pipeline(&system_topic, &target, "system-pipeline");
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/pipeline",
        Some(serde_json::to_value(&system_pipeline).unwrap()),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // DELETE /pipeline.
    let (status, deleted) = send_json(
        &harness.router,
        Method::DELETE,
        &format!("/pipeline?pipelineId={pipeline_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["pipelineId"], pipeline_id);
    let (status, _) = send_json(
        &harness.router,
        Method::DELETE,
        &format!("/pipeline?pipelineId={pipeline_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Source data for snapshot tests.
    let mut row = Row::new();
    row.insert("key".into(), Value::String("a".into()));
    row.insert("amount".into(), Value::Int(15));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
        .await
        .unwrap();

    // POST /topic/snapshot/scheduler creates target topic, task topic, pipeline, scheduler.
    let scheduler_body = json!({
        "topicId": source.topic_id.to_string(),
        "targetTopicName": "orders_snapshot",
        "frequency": "daily",
        "hour": 1,
        "minute": 30,
        "enabled": true,
        "tenantId": "tenant-1"
    });
    let (status, created_snapshot) = send_json(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(scheduler_body),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created_snapshot}");
    let scheduler_id = created_snapshot["schedulerId"]
        .as_str()
        .unwrap()
        .to_string();
    let target_topic_id = created_snapshot["targetTopicId"]
        .as_str()
        .unwrap()
        .to_string();
    let snapshot_pipeline_id = created_snapshot["pipelineId"].as_str().unwrap().to_string();
    assert!(
        harness
            .surface
            .snapshot_jobs
            .get_job(&ng::model::TopicSnapshotSchedulerId::new(
                scheduler_id.clone()
            ))
            .is_some()
    );
    let target_topic = harness
        .topics
        .find_by_id(&ng::model::TopicId::new(target_topic_id.clone()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(target_topic.name, "orders_snapshot");
    assert!(target_topic.factors.iter().any(|f| f.name == "snapshottag"));
    let task_topic = harness
        .topics
        .find_by_name("ss_orders", &TenantId::new("tenant-1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task_topic.topic_type, TopicType::Raw);
    let snapshot_pipeline = harness
        .pipelines
        .find_by_id(&ng::model::PipelineId::new(snapshot_pipeline_id.clone()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        snapshot_pipeline.trigger_type,
        Some(PipelineTriggerType::InsertOrMerge)
    );
    assert_eq!(snapshot_pipeline.topic_id, task_topic.topic_id);

    // List snapshot schedulers with filters.
    let (status, list) = send_json(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler/list",
        Some(json!({
            "topicId": source.topic_id.to_string(),
            "frequency": ["daily"],
            "tenantId": "tenant-1",
            "pageNumber": 1,
            "pageSize": 10
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{list}");
    assert_eq!(list["itemCount"], 1);
    assert_eq!(list["data"][0]["schedulerId"], scheduler_id);

    // GET ad-hoc runs the snapshot for the process date.
    let (status, adhoc) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/topic/snapshot/scheduler/adhoc?scheduler_id={scheduler_id}&process_date=2026-01-01"
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{adhoc}");
    assert_eq!(adhoc["locked"], true);
    assert_eq!(adhoc["taskCount"], 1);
    assert_eq!(adhoc["processedCount"], 1);
    assert_eq!(adhoc["status"], "success");
    let snapshot_rows = read_rows(&harness, &target_topic).await;
    assert_eq!(snapshot_rows.len(), 1);
    assert_eq!(snapshot_rows[0]["key"], Value::String("a".into()));
    assert_eq!(
        snapshot_rows[0]["snapshottag"],
        Value::String("d20260101".into())
    );
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        &format!(
            "/topic/snapshot/scheduler/adhoc?scheduler_id={scheduler_id}&process_date=2026-01-01"
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = send_json(
        &harness.router,
        Method::GET,
        "/topic/snapshot/scheduler/adhoc?process_date=2026-01-01",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Update scheduler (optimistic version) and verify target/pipeline validation.
    let mut updated_snapshot = created_snapshot.clone();
    updated_snapshot["hour"] = json!(3);
    let (status, updated_snapshot) = send_json(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(updated_snapshot),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated_snapshot}");
    assert_eq!(updated_snapshot["version"], 2);
    assert_eq!(updated_snapshot["hour"], 3);
    let mut invalid_target = updated_snapshot.clone();
    invalid_target["targetTopicId"] = json!("missing-target");
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(invalid_target),
    )
    .await;
    assert!(status.is_client_error() || status.is_server_error());
    let mut invalid_pipeline = updated_snapshot.clone();
    invalid_pipeline["pipelineId"] = json!("missing-pipeline");
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(invalid_pipeline),
    )
    .await;
    assert!(status.is_client_error() || status.is_server_error());

    // Reject raw, system and synonym sources on create.
    let raw_topic = create_topic(
        &harness,
        topic(
            "raw_source",
            TopicType::Raw,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(json!({
            "topicId": raw_topic.topic_id.to_string(),
            "targetTopicName": "raw_snapshot",
            "frequency": "daily",
            "tenantId": "tenant-1"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(json!({
            "topicId": system_topic.topic_id.to_string(),
            "targetTopicName": "system_snapshot",
            "frequency": "daily",
            "tenantId": "tenant-1"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let mut synonym = Topic {
        name: "synonym_source".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Synonym,
        data_source_id: None,
        ..Topic::default()
    };
    harness
        .topics
        .create(&mut synonym, &harness.context)
        .await
        .unwrap();
    let (status, _) = send_json(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(json!({
            "topicId": synonym.topic_id.to_string(),
            "targetTopicName": "synonym_snapshot",
            "frequency": "daily",
            "tenantId": "tenant-1"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // DELETE snapshot scheduler removes job.
    let (status, _) = send_json(
        &harness.router,
        Method::DELETE,
        &format!("/topic/snapshot/scheduler?schedulerId={scheduler_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        harness
            .surface
            .snapshot_jobs
            .get_job(&ng::model::TopicSnapshotSchedulerId::new(
                scheduler_id.clone()
            ))
            .is_none()
    );
    let (status, _) = send_json(
        &harness.router,
        Method::DELETE,
        &format!("/topic/snapshot/scheduler?schedulerId={scheduler_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn agent_yaml_endpoints_roundtrip_scope_and_upsert() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "orders",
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
            "orders_out",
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
        insert_row_pipeline(&source, &target, "orders-pipeline"),
    )
    .await;

    // Download full -> agent view strips ids and converts to names.
    let (status, yaml) = send_raw(
        &harness.router,
        Method::GET,
        &format!(
            "/pipeline/yaml/agent-view?pipelineId={}",
            pipeline.pipeline_id
        ),
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{yaml}");
    let view_value: JsonValue =
        serde_json::to_value(serde_yaml::from_str::<serde_yaml::Value>(&yaml).unwrap()).unwrap();
    assert_eq!(view_value["name"], "orders-pipeline");
    assert_eq!(view_value["sourceTopicName"], "orders");
    assert_eq!(view_value["type"], "insert");
    let text = view_value.to_string();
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
        assert!(
            !text.contains(forbidden),
            "agent view leaked {forbidden}: {view_value}"
        );
    }
    let action = &view_value["stages"][0]["units"][0]["do"][0];
    assert_eq!(action["topicName"], "orders_out");
    assert_eq!(action["mapping"][0]["factorName"], "key");
    assert_eq!(action["mapping"][0]["source"]["topicName"], "orders");
    assert_eq!(action["mapping"][0]["source"]["factorName"], "key");

    // By name and all views.
    let (status, yaml_by_name) = send_raw(
        &harness.router,
        Method::GET,
        "/pipeline/name/yaml/agent-view?query_name=orders-pipeline",
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{yaml_by_name}");
    assert!(yaml_by_name.contains("sourceTopicName: orders"));
    let (status, all_yaml) = send_raw(
        &harness.router,
        Method::GET,
        "/pipeline/all/yaml/agent-view",
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{all_yaml}");
    let all_value: JsonValue =
        serde_json::to_value(serde_yaml::from_str::<serde_yaml::Value>(&all_yaml).unwrap())
            .unwrap();
    assert_eq!(all_value.as_array().unwrap().len(), 1);
    let (status, _) = send_raw(
        &harness.router,
        Method::GET,
        "/pipeline/yaml/agent-view",
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_raw(
        &harness.router,
        Method::GET,
        "/pipeline/yaml/agent-view?pipelineId=missing",
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Agent YAML upsert dry-run then create.
    let agent_yaml = r#"
name: agent-orders
sourceTopicName: orders
type: insert
enabled: true
validated: true
conditional: false
stages:
  - name: copy
    units:
      - name: copy-unit
        do:
          - type: insert-row
            topicName: orders_out
            accumulateMode: standard
            mapping:
              - factorName: key
                source:
                  kind: topic
                  topicName: orders
                  factorName: key
              - factorName: amount
                source:
                  kind: topic
                  topicName: orders
                  factorName: amount
"#;
    let (status, dry_yaml) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert?dry_run=true",
        "application/x-yaml",
        agent_yaml.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{dry_yaml}");
    let dry: JsonValue =
        serde_json::to_value(serde_yaml::from_str::<serde_yaml::Value>(&dry_yaml).unwrap())
            .unwrap();
    assert_eq!(dry["action"], "would_create");
    assert_eq!(dry["dryRun"], true);
    assert_eq!(dry["pipeline"]["sourceTopicName"], "orders");
    assert_eq!(dry["topicIdMapping"]["orders"], source.topic_id.to_string());
    assert!(dry["factorIdMapping"]["orders.key"].is_string());
    assert!(
        harness
            .pipelines
            .find_by_name("agent-orders", &TenantId::new("tenant-1"))
            .await
            .unwrap()
            .is_none()
    );

    let (status, create_yaml) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        agent_yaml.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{create_yaml}");
    let created: JsonValue =
        serde_json::to_value(serde_yaml::from_str::<serde_yaml::Value>(&create_yaml).unwrap())
            .unwrap();
    assert_eq!(created["action"], "create");
    assert_eq!(created["dryRun"], false);
    let saved = harness
        .pipelines
        .find_by_name("agent-orders", &TenantId::new("tenant-1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.version, 1);
    assert_eq!(saved.topic_id, source.topic_id);
    let stage_id = saved.stages[0].stage_id.to_string();
    let unit_id = saved.stages[0].units[0].unit_id.to_string();
    let action_id = saved.stages[0].units[0].actions[0].action_id().to_string();
    assert!(!stage_id.is_empty() && !unit_id.is_empty() && !action_id.is_empty());

    // Saved pipeline runs end-to-end.
    let mut row = Row::new();
    row.insert("key".into(), Value::String("k".into()));
    row.insert("amount".into(), Value::Int(7));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
        .await
        .unwrap();
    assert_eq!(read_rows(&harness, &target).await.len(), 2);

    // Upsert same name updates and reuses inner ids.
    let (status, update_yaml_result) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        agent_yaml.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{update_yaml_result}");
    let updated: JsonValue = serde_json::to_value(
        serde_yaml::from_str::<serde_yaml::Value>(&update_yaml_result).unwrap(),
    )
    .unwrap();
    assert_eq!(updated["action"], "update");
    let saved_update = harness
        .pipelines
        .find_by_name("agent-orders", &TenantId::new("tenant-1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved_update.version, 2);
    assert_eq!(saved_update.stages[0].stage_id.to_string(), stage_id);
    assert_eq!(saved_update.stages[0].units[0].unit_id.to_string(), unit_id);
    assert_eq!(
        saved_update.stages[0].units[0].actions[0]
            .action_id()
            .to_string(),
        action_id
    );

    // Invalid inputs.
    let (status, _) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        ":::: not yaml".into(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        "name: x\nsourceTopicName: orders\n".into(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        "name: missing-source\nsourceTopicName: unknown\n".into(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        "sourceTopicName: orders\n".into(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        "name: x\n".into(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Out-of-scope topic parameter.
    let out_of_scope = r#"
name: bad-scope
sourceTopicName: orders
type: insert
stages:
  - name: s
    units:
      - name: u
        do:
          - type: copy-to-memory
            variableName: v
            source:
              kind: topic
              topicName: orders_out
              factorName: key
"#;
    let (status, _) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        out_of_scope.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // System topic source rejected, and system source pipelines excluded from views.
    let mut system_topic = Topic {
        name: "system_source".into(),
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
    create_pipeline(
        &harness,
        insert_row_pipeline(&system_topic, &target, "system-pipeline"),
    )
    .await;
    let (status, _) = send_raw(
        &harness.router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        "name: sys\nsourceTopicName: system_source\n".into(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, all_yaml) = send_raw(
        &harness.router,
        Method::GET,
        "/pipeline/all/yaml/agent-view",
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(!all_yaml.contains("system-pipeline"));

    // Runtime environment rejects YAML updates.
    let runtime_state = Arc::new(
        PipelineSurface::new(
            harness.engine.clone(),
            harness.topics.clone(),
            harness.pipelines.clone(),
            Arc::new(ng::kernel::TopicSnapshotSchedulerService::new(
                harness.topics.storage().clone(),
            )),
            Arc::new(ng::kernel::TopicSnapshotJobLockService::new(
                harness.topics.storage().clone(),
            )),
            harness.resolver.clone(),
            harness.context.clone(),
        )
        .with_design_environment(false),
    );
    let runtime_router = build_router(runtime_state).await;
    let (status, _) = send_raw(
        &runtime_router,
        Method::POST,
        "/pipeline/yaml/agent-upsert",
        "application/x-yaml",
        agent_yaml.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Direct builder / conversion helpers are covered by the endpoints; ensure
    // to_agent_pipeline_view and build_pipeline_from_agent roundtrip.
    let resolver = ng::kernel::surface::agent::AgentPipelineTopicResolver::new(
        harness
            .topics
            .find_all(Some(&TenantId::new("tenant-1")))
            .await
            .unwrap(),
    );
    let view =
        ng::kernel::surface::agent::to_agent_pipeline_view(&saved_update, &resolver).unwrap();
    assert_eq!(view.source_topic_name, "orders");
    let built = ng::kernel::surface::agent::build_pipeline_from_agent(
        &view,
        &TenantId::new("tenant-1"),
        harness.pipelines.as_ref(),
        harness.topics.as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(built.action_type, "update");
    assert_eq!(built.pipeline.name, "agent-orders");
    assert!(built.factor_id_mapping.contains_key("orders_out.key"));
    let _ = target;
}

#[tokio::test]
async fn connectors_and_serverless_handlers() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "orders",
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
            "orders_out",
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
        insert_row_pipeline(&source, &target, "orders-pipeline"),
    )
    .await;

    let payload = serde_json::to_vec(&json!({
        "pat": "pat-1",
        "code": "orders",
        "triggerType": "insert",
        "tenantId": "tenant-1",
        "data": {"key": "k1", "amount": 5}
    }))
    .unwrap();
    let decoded = decode_trigger_message(&payload).unwrap();
    assert_eq!(decoded.pat.as_deref(), Some("pat-1"));
    assert_eq!(decoded.trigger.code.as_deref(), Some("orders"));
    assert!(decode_trigger_message(b"not-json").is_err());
    let result = handle_trigger_message(&harness.surface, &payload)
        .await
        .unwrap();
    assert!(result.received);
    assert_eq!(read_rows(&harness, &target).await.len(), 1);

    let kafka_settings: KafkaSettings =
        serde_json::from_value(json!({"bootstrapServers": "a:9092, b:9092", "topics": ["t1"]}))
            .unwrap();
    assert_eq!(kafka_settings.brokers(), vec!["a:9092", "b:9092"]);
    assert!(
        consume_kafka_once(&harness.surface, &KafkaSettings::default(), 1)
            .await
            .is_err()
    );
    let connector = KafkaConnector::new(harness.surface.clone(), KafkaSettings::default());
    assert!(connector.consume_once().await.is_err());
    let rabbit_settings = RabbitmqSettings {
        host: "localhost".into(),
        port: 5672,
        username: "guest".into(),
        password: "guest".into(),
        queue: "q".into(),
        ..RabbitmqSettings::default()
    };
    assert_eq!(
        rabbit_settings.connection_uri(),
        "amqp://guest:guest@localhost:5672/%2f"
    );
    let rabbit_settings = RabbitmqSettings {
        virtual_host: "vh".into(),
        ..rabbit_settings
    };
    assert_eq!(
        rabbit_settings.connection_uri(),
        "amqp://guest:guest@localhost:5672/vh"
    );

    // Function URL pipeline trigger.
    let event = FunctionUrlEvent {
        raw_path: "/pipeline/data".into(),
        headers: HashMap::from([("Authorization".to_string(), "Bearer pat-1".to_string())]),
        body: Some(String::from_utf8(payload.clone()).unwrap()),
        is_base64_encoded: false,
    };
    let response = handle_function_url(&harness.surface, &event).await;
    assert_eq!(response.status_code, 200, "{:?}", response.body);
    assert_eq!(response.body["received"], true);
    let encoded = base64::engine::general_purpose::STANDARD.encode(&payload);
    let encoded_event = FunctionUrlEvent {
        body: Some(encoded),
        is_base64_encoded: true,
        ..event.clone()
    };
    let response = handle_function_url(&harness.surface, &encoded_event).await;
    assert_eq!(response.status_code, 200);
    let missing_auth = FunctionUrlEvent {
        headers: HashMap::new(),
        ..event.clone()
    };
    let response = handle_function_url(&harness.surface, &missing_auth).await;
    assert_eq!(response.status_code, 400);
    let unsupported = FunctionUrlEvent {
        raw_path: "/unknown".into(),
        ..event.clone()
    };
    let response = handle_function_url(&harness.surface, &unsupported).await;
    assert_eq!(response.status_code, 404);
    let collector = FunctionUrlEvent {
        raw_path: "/collector/trigger/event".into(),
        ..event
    };
    let response = handle_function_url(&harness.surface, &collector).await;
    assert_eq!(response.status_code, 404);

    // S3 object trigger.
    let s3_result = handle_s3_object(&harness.surface, &payload).await.unwrap();
    assert!(s3_result.received);
    assert_eq!(
        extract_s3_tenant_id("monitor/tenant-1/file.json").as_deref(),
        Some("tenant-1")
    );
    assert_eq!(extract_s3_tenant_id("other/tenant-1/file.json"), None);
    let s3_event = S3Event {
        records: vec![S3EventRecord {
            s3: S3EventRecordInner {
                bucket: ng::kernel::surface::serverless::S3Bucket {
                    name: "bucket".into(),
                },
                object: S3Object {
                    key: "monitor/tenant-1/file.json".into(),
                },
            },
        }],
    };
    let s3_payload = payload.clone();
    let results = handle_s3_event(&harness.surface, &s3_event, |key| {
        let value = s3_payload.clone();
        async move {
            assert_eq!(key, "monitor/tenant-1/file.json");
            Ok(value)
        }
    })
    .await;
    assert_eq!(results.len(), 1);
    assert!(results[0].is_ok());

    // SQS record trigger.
    let message = handle_sqs_message(&harness.surface, &payload)
        .await
        .unwrap();
    assert!(message.received);
    let sqs_event = SqsEvent {
        records: vec![
            SqsRecord {
                body: String::from_utf8(payload.clone()).unwrap(),
            },
            SqsRecord {
                body: "not-json".into(),
            },
        ],
    };
    let results = handle_sqs_event(&harness.surface, &sqs_event).await;
    assert!(results[0].is_ok());
    assert!(results[1].is_err());

    // EventBridge callback and validation.
    let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured_clone = captured.clone();
    handle_event_bridge(
        &EventBridgeEvent {
            tenant_id: "tenant-1".into(),
            listener: "listener-1".into(),
        },
        move |tenant, listener| {
            let captured = captured_clone.clone();
            async move {
                captured.lock().unwrap().push((tenant, listener));
                Ok(())
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(
        captured.lock().unwrap().as_slice(),
        &[("tenant-1".to_string(), "listener-1".to_string())]
    );
    assert!(
        handle_event_bridge(&EventBridgeEvent::default(), |_, _| async { Ok(()) })
            .await
            .is_err()
    );

    // Surface PAT handler requires pat.
    let mut with_pat: PipelineTriggerDataWithPat = serde_json::from_value(json!({
        "code": "orders",
        "triggerType": "insert",
        "tenantId": "tenant-1",
        "data": {"key": "k2", "amount": 6}
    }))
    .unwrap();
    assert!(
        harness
            .surface
            .handle_trigger_data_with_pat(with_pat.clone())
            .await
            .is_err()
    );
    with_pat.pat = Some("pat".into());
    assert!(
        harness
            .surface
            .handle_trigger_data_with_pat(with_pat)
            .await
            .unwrap()
            .received
    );

    // Unused helper types stay referenced.
    let _ = create_snapshot_target_topic(
        &TopicSnapshotScheduler {
            target_topic_name: "x".into(),
            ..TopicSnapshotScheduler::default()
        },
        &source,
    );
    let _ = (
        AccumulateMode::Standard,
        AggregateArithmetic::None,
        AlarmActionSeverity::Medium,
        TopicSnapshotFrequency::Daily,
    );
}

#[allow(dead_code)]
fn _keep_imports(
    _: PipelineTriggerDataWithPat,
    _: ng::kernel::surface::serverless::ServerlessResponse,
    _: ng::model::TopicSnapshotScheduler,
) {
}
