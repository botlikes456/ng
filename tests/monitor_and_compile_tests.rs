use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{NaiveDate, NaiveDateTime};
use serde_json::json;

use ng::backend::memory::MemoryStorage;
use ng::data::storage_bridge::{PipelineVariables, compile_parameter};
use ng::data::{
    DataContext, DataError, FixedClock, IdGenerator, PipelineService, Principal,
    SequenceIdGenerator, StaticStorageResolver, TopicDataService, TopicService, metadata_schema,
};
use ng::kernel::action::{ActionExecution, create_action_log, create_action_log_without_uid};
use ng::kernel::compile::CompiledAction;
use ng::kernel::{
    Engine, ExternalWriterRegistry, KernelConfig, KernelError, KernelRuntime, MonitorLogSink,
    NoopMonitorLogSink, PipelineCompiler, TriggerRequest,
};
use ng::model::{
    ActionType, AggregateArithmetic, AlarmActionSeverity, Factor, FactorType, MappingFactor,
    MonitorLogAction, MonitorLogStatus, Parameter, ParameterComputeType, ParameterCondition,
    ParameterExpression, ParameterExpressionOperator, ParameterJoint, ParameterJointType, Pipeline,
    PipelineAction, PipelineStage, PipelineTriggerType, PipelineUnit, Row, TenantId, Topic,
    TopicId, TopicKind, TopicType, Value,
};
use ng::storage::{Criteria, SchemaChange, Storage};

struct RecordingSink {
    logs: Mutex<Vec<ng::model::PipelineMonitorLog>>,
    fail: bool,
}

impl RecordingSink {
    fn logs(&self) -> Vec<ng::model::PipelineMonitorLog> {
        self.logs.lock().unwrap().clone()
    }
}

#[async_trait]
impl MonitorLogSink for RecordingSink {
    async fn emit(
        &self,
        log: ng::model::PipelineMonitorLog,
        _tenant_id: &TenantId,
    ) -> Result<(), KernelError> {
        if self.fail {
            return Err(KernelError::MonitorLog {
                message: "sink failed".into(),
            });
        }
        self.logs.lock().unwrap().push(log);
        Ok(())
    }
}

struct Harness {
    data: Arc<dyn Storage>,
    metadata: Arc<dyn Storage>,
    context: DataContext,
    topics: Arc<TopicService>,
    pipelines: Arc<PipelineService>,
    resolver: Arc<StaticStorageResolver>,
    runtime: Arc<KernelRuntime>,
    engine: Engine,
}

async fn setup_with_engine(
    config: KernelConfig,
    custom_engine: bool,
) -> (Harness, Option<Arc<RecordingSink>>) {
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
        .with_ids(Arc::new(SequenceIdGenerator::new(20_000)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));
    let topics = Arc::new(TopicService::new(metadata.clone(), resolver.clone()));
    let pipelines = Arc::new(PipelineService::new(metadata.clone()));
    let writers = Arc::new(ExternalWriterRegistry::new());
    let runtime = Arc::new(KernelRuntime::new(
        topics.clone(),
        pipelines.clone(),
        resolver.clone(),
        writers,
        config,
    ));
    let sink = if custom_engine {
        Some(Arc::new(RecordingSink {
            logs: Mutex::new(Vec::new()),
            fail: false,
        }))
    } else {
        None
    };
    let engine = match &sink {
        Some(sink) => Engine::with_monitor_sink(runtime.clone(), context.clone(), sink.clone()),
        None => Engine::new(runtime.clone(), context.clone()),
    };
    (
        Harness {
            data,
            metadata,
            context,
            topics,
            pipelines,
            resolver,
            runtime,
            engine,
        },
        sink,
    )
}

async fn setup(config: KernelConfig) -> Harness {
    setup_with_engine(config, false).await.0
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
        .find(|factor| factor.name == name)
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

async fn create_monitor_topic(harness: &Harness, name: &str) -> Topic {
    let mut monitor = Topic {
        name: name.to_string(),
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

async fn read_topic_rows(harness: &Harness, topic: &Topic) -> Vec<Row> {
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

fn simple_alarm_pipeline(topic_id: &TopicId, name: &str) -> Pipeline {
    Pipeline {
        topic_id: topic_id.clone(),
        name: name.to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".into(),
            units: vec![PipelineUnit {
                name: "u".into(),
                actions: vec![PipelineAction::Alarm {
                    action_id: Default::default(),
                    conditional: false,
                    on: None,
                    severity: AlarmActionSeverity::Medium,
                    message: Some("done".into()),
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    }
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
                    accumulate_mode: Default::default(),
                    mapping: vec![MappingFactor {
                        source: Some(Parameter::topic_factor(
                            source.topic_id.clone(),
                            factor_id(source, "key"),
                        )),
                        factor_id: factor_id(target, "key").into(),
                        arithmetic: None,
                    }],
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    }
}

async fn wait_monitor_rows(harness: &Harness, topic: &Topic, expected: usize) -> Vec<Row> {
    for _ in 0..200 {
        let rows = read_topic_rows(harness, topic).await;
        if rows.len() >= expected {
            return rows;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    read_topic_rows(harness, topic).await
}

#[tokio::test]
async fn monitor_log_sink_config_error_only_system_custom_async_and_noop() {
    // Default sink writes monitor log with trace id propagation.
    let harness = setup(KernelConfig::default()).await;
    let monitor = create_monitor_topic(&harness, "raw_pipeline_monitor_log").await;
    let source = create_topic(
        &harness,
        topic(
            "orders",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let pipeline = create_pipeline(&harness, simple_alarm_pipeline(&source.topic_id, "p1")).await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("a".into()));
    let outcome = harness
        .engine
        .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
        .await
        .unwrap();
    let rows = read_topic_rows(&harness, &monitor).await;
    assert_eq!(rows.len(), 1);
    let payload = rows[0].get("data_").unwrap().as_object().unwrap();
    assert_eq!(
        payload["pipelineId"],
        Value::String(pipeline.pipeline_id.to_string())
    );
    assert_eq!(payload["status"], Value::String("DONE".into()));
    assert_eq!(payload["traceId"], Value::String(outcome.trace_id.clone()));
    assert_eq!(payload["dataId"], Value::Int(outcome.internal_data_id));
    assert!(
        payload["startTime"].is_null()
            || matches!(payload["startTime"], Value::DateTime(_) | Value::String(_))
    );

    // NoopMonitorLogSink accepts everything.
    let noop = NoopMonitorLogSink;
    noop.emit(Default::default(), &TenantId::new("tenant-1"))
        .await
        .unwrap();

    // Missing monitor topic is silently skipped and does not fail triggers.
    let missing_harness = setup(KernelConfig::default()).await;
    let missing_source = create_topic(
        &missing_harness,
        topic(
            "orders",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &missing_harness,
        simple_alarm_pipeline(&missing_source.topic_id, "p-missing"),
    )
    .await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("a".into()));
    assert!(
        missing_harness
            .engine
            .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
            .await
            .is_ok()
    );

    // Error-only sink filters DONE logs but persists ERROR logs.
    let error_only = setup(KernelConfig::default().with_monitor_log_error_only(true)).await;
    let monitor = create_monitor_topic(&error_only, "raw_pipeline_monitor_log").await;
    let source = create_topic(
        &error_only,
        topic(
            "orders",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &error_only,
        simple_alarm_pipeline(&source.topic_id, "ok-pipeline"),
    )
    .await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("a".into()));
    error_only
        .engine
        .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
        .await
        .unwrap();
    assert!(read_topic_rows(&error_only, &monitor).await.is_empty());

    let target = create_topic(
        &error_only,
        topic(
            "target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &error_only,
        Pipeline {
            topic_id: source.topic_id.clone(),
            name: "fail-pipeline".into(),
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
                                right: Some(Parameter::constant("missing")),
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
    let mut row = Row::new();
    row.insert("key".into(), Value::String("b".into()));
    error_only
        .engine
        .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
        .await
        .unwrap();
    let rows = read_topic_rows(&error_only, &monitor).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].get("data_").unwrap().as_object().unwrap()["status"],
        Value::String("ERROR".into())
    );
    let _ = (error_only.data, error_only.metadata, error_only.resolver);

    // System source topics are skipped by the default sink.
    let system = setup(KernelConfig::default()).await;
    let monitor = create_monitor_topic(&system, "raw_pipeline_monitor_log").await;
    let mut system_topic = Topic {
        name: "system_source".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::System,
        data_source_id: Some("ds1".into()),
        factors: vec![factor("key", FactorType::Text)],
        ..Topic::default()
    };
    system
        .topics
        .create(&mut system_topic, &system.context)
        .await
        .unwrap();
    create_pipeline(
        &system,
        simple_alarm_pipeline(&system_topic.topic_id, "sys"),
    )
    .await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("a".into()));
    system
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "system_source",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    assert!(read_topic_rows(&system, &monitor).await.is_empty());

    // Custom monitor log topic name.
    let custom = setup(KernelConfig {
        monitor_log_topic_name: "custom_monitor_log".into(),
        ..KernelConfig::default()
    })
    .await;
    let monitor = create_monitor_topic(&custom, "custom_monitor_log").await;
    let source = create_topic(
        &custom,
        topic(
            "orders",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(&custom, simple_alarm_pipeline(&source.topic_id, "custom")).await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("a".into()));
    custom
        .engine
        .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
        .await
        .unwrap();
    assert_eq!(read_topic_rows(&custom, &monitor).await.len(), 1);
    assert!(
        custom
            .topics
            .find_by_name("raw_pipeline_monitor_log", &TenantId::new("tenant-1"))
            .await
            .unwrap()
            .is_none()
    );

    // Async monitor log emission persists after trigger returns; sink errors do not fail trigger.
    let async_harness = setup(KernelConfig::default().with_monitor_log_async(true)).await;
    let monitor = create_monitor_topic(&async_harness, "raw_pipeline_monitor_log").await;
    let source = create_topic(
        &async_harness,
        topic(
            "orders",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &async_harness,
        simple_alarm_pipeline(&source.topic_id, "async"),
    )
    .await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("a".into()));
    async_harness
        .engine
        .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
        .await
        .unwrap();
    assert_eq!(
        wait_monitor_rows(&async_harness, &monitor, 1).await.len(),
        1
    );

    let failing = setup_with_engine(KernelConfig::default(), true).await.0;
    let sink = Arc::new(RecordingSink {
        logs: Mutex::new(Vec::new()),
        fail: true,
    });
    let failing_engine = Engine::with_monitor_sink(
        failing.runtime.clone(),
        failing.context.clone(),
        sink.clone(),
    );
    let source = create_topic(
        &failing,
        topic(
            "orders",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &failing,
        simple_alarm_pipeline(&source.topic_id, "failing-sink"),
    )
    .await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("a".into()));
    assert!(
        failing_engine
            .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
            .await
            .is_err()
    );
    let async_failing = KernelConfig {
        monitor_log_async: true,
        ..KernelConfig::default()
    };
    let async_fail_runtime = Arc::new(KernelRuntime::new(
        failing.topics.clone(),
        failing.pipelines.clone(),
        failing.resolver.clone(),
        Arc::new(ExternalWriterRegistry::new()),
        async_failing,
    ));
    let async_fail_engine =
        Engine::with_monitor_sink(async_fail_runtime, failing.context.clone(), sink.clone());
    let mut row = Row::new();
    row.insert("key".into(), Value::String("a".into()));
    assert!(
        async_fail_engine
            .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
            .await
            .is_ok()
    );
    // Merge trigger monitor payload carries oldValue/newValue.
    let merge_source = create_topic(
        &harness,
        topic(
            "merge_orders",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let mut merge_pipeline = simple_alarm_pipeline(&merge_source.topic_id, "merge-pipeline");
    merge_pipeline.trigger_type = Some(PipelineTriggerType::Merge);
    create_pipeline(&harness, merge_pipeline).await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("old".into()));
    let inserted = harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "merge_orders",
            row,
            "tenant-1",
        ))
        .await
        .unwrap()
        .internal_data_id;
    let mut row = Row::new();
    row.insert("id_".into(), Value::Int(inserted));
    row.insert("key".into(), Value::String("new".into()));
    harness
        .engine
        .trigger(TriggerRequest::by_id(
            merge_source.topic_id.clone(),
            PipelineTriggerType::Merge,
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let rows = read_topic_rows(&harness, &monitor).await;
    let payload = rows
        .last()
        .unwrap()
        .get("data_")
        .unwrap()
        .as_object()
        .unwrap();
    assert_eq!(
        payload["oldValue"].as_object().unwrap()["key"],
        Value::String("old".into())
    );
    assert_eq!(
        payload["newValue"].as_object().unwrap()["key"],
        Value::String("new".into())
    );
    let _ = Arc::new(AtomicUsize::new(0));
}

#[tokio::test]
async fn compile_cache_signature_topic_versions_and_validation_errors() {
    let harness = setup(KernelConfig::default()).await;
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
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let pipeline = create_pipeline(
        &harness,
        insert_row_pipeline(&source, &target, "cache-pipeline"),
    )
    .await;

    let first = harness
        .runtime
        .compiler
        .compile_cached(&pipeline)
        .await
        .unwrap();
    let second = harness
        .runtime
        .compiler
        .compile_cached(&pipeline)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(first.trigger_topic_id, source.topic_id);
    let defined_as = first.stages[0].units[0].actions[0].defined_as();
    assert_eq!(defined_as["type"], "insert-row");
    assert_eq!(defined_as["topicId"], target.topic_id.to_string());

    // Signature change invalidates cache.
    let mut renamed = pipeline.clone();
    renamed.name = "cache-pipeline-2".into();
    let third = harness
        .runtime
        .compiler
        .compile_cached(&renamed)
        .await
        .unwrap();
    assert!(!Arc::ptr_eq(&first, &third));
    assert_eq!(third.pipeline.name, "cache-pipeline-2");

    // Topic version change invalidates cache.
    let mut source_updated = source.clone();
    source_updated.description = Some("changed".into());
    let source_updated = harness
        .topics
        .update(&mut source_updated, &harness.context)
        .await
        .unwrap();
    assert_eq!(source_updated.version, 2);
    let after_topic = harness
        .runtime
        .compiler
        .compile_cached(&renamed)
        .await
        .unwrap();
    assert!(!Arc::ptr_eq(&third, &after_topic));
    assert!(
        after_topic
            .topic_versions
            .contains(&(source.topic_id.clone(), 2))
    );

    // Explicit invalidate and clear.
    harness
        .runtime
        .compiler
        .cache()
        .invalidate(&renamed.pipeline_id);
    let after_invalidate = harness
        .runtime
        .compiler
        .compile_cached(&renamed)
        .await
        .unwrap();
    assert!(!Arc::ptr_eq(&after_topic, &after_invalidate));
    harness.runtime.compiler.cache().clear();
    let after_clear = harness
        .runtime
        .compiler
        .compile_cached(&renamed)
        .await
        .unwrap();
    assert!(!Arc::ptr_eq(&after_invalidate, &after_clear));
    assert!(
        harness
            .runtime
            .compiler
            .compile_cached(&renamed)
            .await
            .unwrap()
            .pipeline
            .pipeline_id
            == renamed.pipeline_id
    );

    // Compile validation errors.
    let compiler: &PipelineCompiler = &harness.runtime.compiler;
    let mut blank_topic = renamed.clone();
    blank_topic.topic_id = Default::default();
    assert!(compiler.compile(&blank_topic).await.is_err());
    let mut missing_topic = renamed.clone();
    missing_topic.topic_id = "missing-topic".into();
    assert!(compiler.compile(&missing_topic).await.is_err());

    let mut missing_factor = renamed.clone();
    missing_factor.stages[0].units[0].actions[0] = PipelineAction::InsertRow {
        action_id: Default::default(),
        topic_id: target.topic_id.clone(),
        accumulate_mode: Default::default(),
        mapping: vec![MappingFactor {
            source: Some(Parameter::constant("x")),
            factor_id: "missing-factor".into(),
            arithmetic: None,
        }],
    };
    assert!(compiler.compile(&missing_factor).await.is_err());

    let mut missing_source_factor = renamed.clone();
    missing_source_factor.stages[0].units[0].actions[0] = PipelineAction::InsertRow {
        action_id: Default::default(),
        topic_id: target.topic_id.clone(),
        accumulate_mode: Default::default(),
        mapping: vec![MappingFactor {
            source: Some(Parameter::topic_factor(source.topic_id.clone(), "missing")),
            factor_id: factor_id(&target, "key").into(),
            arithmetic: None,
        }],
    };
    assert!(compiler.compile(&missing_source_factor).await.is_err());

    let pipeline_with_action = |action: PipelineAction| {
        let mut pipeline = simple_alarm_pipeline(&source.topic_id, "validation");
        pipeline.stages[0].units[0].actions = vec![action];
        pipeline
    };
    let by = Some(ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![ParameterCondition::Expression(ParameterExpression {
            left: Some(Parameter::topic_factor(
                target.topic_id.clone(),
                factor_id(&target, "key"),
            )),
            operator: Some(ParameterExpressionOperator::Equals),
            right: Some(Parameter::constant("x")),
        })],
    });
    let invalid_actions = vec![
        PipelineAction::WriteToExternal {
            action_id: Default::default(),
            external_writer_id: Default::default(),
            event_code: None,
        },
        PipelineAction::WriteToExternal {
            action_id: Default::default(),
            external_writer_id: "unregistered".into(),
            event_code: None,
        },
        PipelineAction::CopyToMemory {
            action_id: Default::default(),
            variable_name: " ".into(),
            source: Some(Parameter::constant("x")),
        },
        PipelineAction::ReadRow {
            action_id: Default::default(),
            topic_id: Default::default(),
            variable_name: "v".into(),
            by: by.clone(),
        },
        PipelineAction::ReadRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            variable_name: " ".into(),
            by: by.clone(),
        },
        PipelineAction::ReadRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            variable_name: "v".into(),
            by: None,
        },
        PipelineAction::ReadRows {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            variable_name: " ".into(),
            by: by.clone(),
        },
        PipelineAction::ReadRows {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            variable_name: "v".into(),
            by: None,
        },
        PipelineAction::ReadFactor {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            variable_name: " ".into(),
            factor_id: factor_id(&target, "key").into(),
            arithmetic: None,
            by: by.clone(),
        },
        PipelineAction::ReadFactor {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            variable_name: "v".into(),
            factor_id: Default::default(),
            arithmetic: None,
            by: by.clone(),
        },
        PipelineAction::ReadFactor {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            variable_name: "v".into(),
            factor_id: "missing".into(),
            arithmetic: None,
            by: by.clone(),
        },
        PipelineAction::ReadFactor {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            variable_name: "v".into(),
            factor_id: factor_id(&target, "key").into(),
            arithmetic: None,
            by: None,
        },
        PipelineAction::ReadFactors {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            variable_name: " ".into(),
            factor_id: factor_id(&target, "key").into(),
            by: by.clone(),
        },
        PipelineAction::ReadFactors {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            variable_name: "v".into(),
            factor_id: factor_id(&target, "key").into(),
            by: None,
        },
        PipelineAction::Exists {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            variable_name: " ".into(),
            by: by.clone(),
        },
        PipelineAction::Exists {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            variable_name: "v".into(),
            by: None,
        },
        PipelineAction::InsertRow {
            action_id: Default::default(),
            topic_id: Default::default(),
            mapping: vec![MappingFactor {
                source: Some(Parameter::constant("x")),
                factor_id: factor_id(&target, "key").into(),
                arithmetic: None,
            }],
            accumulate_mode: Default::default(),
        },
        PipelineAction::InsertRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            mapping: Vec::new(),
            accumulate_mode: Default::default(),
        },
        PipelineAction::InsertRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            mapping: vec![MappingFactor {
                source: Some(Parameter::constant("x")),
                factor_id: Default::default(),
                arithmetic: None,
            }],
            accumulate_mode: Default::default(),
        },
        PipelineAction::InsertRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            mapping: vec![MappingFactor {
                source: None,
                factor_id: factor_id(&target, "key").into(),
                arithmetic: None,
            }],
            accumulate_mode: Default::default(),
        },
        PipelineAction::InsertOrMergeRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            mapping: vec![MappingFactor {
                source: Some(Parameter::constant("x")),
                factor_id: factor_id(&target, "key").into(),
                arithmetic: None,
            }],
            by: None,
            accumulate_mode: Default::default(),
        },
        PipelineAction::MergeRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            mapping: vec![MappingFactor {
                source: Some(Parameter::constant("x")),
                factor_id: factor_id(&target, "key").into(),
                arithmetic: None,
            }],
            by: None,
            accumulate_mode: Default::default(),
        },
        PipelineAction::WriteFactor {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            factor_id: factor_id(&target, "key").into(),
            source: Some(Parameter::constant("x")),
            arithmetic: None,
            by: None,
            accumulate_mode: Default::default(),
        },
        PipelineAction::WriteFactor {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            factor_id: Default::default(),
            source: Some(Parameter::constant("x")),
            arithmetic: None,
            by: by.clone(),
            accumulate_mode: Default::default(),
        },
        PipelineAction::DeleteRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            by: None,
        },
        PipelineAction::DeleteRows {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            by: None,
        },
    ];
    for action in &invalid_actions {
        let invalid = pipeline_with_action(action.clone());
        assert!(
            compiler.compile(&invalid).await.is_err(),
            "expected compile error for {action:?}"
        );
    }

    // Non-column factor in read-factor compile.
    let mut nested_target = Topic {
        name: "nested_target".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        data_source_id: Some("ds1".into()),
        factors: vec![
            factor("key", FactorType::Text),
            factor("nested.value", FactorType::Text),
        ],
        ..Topic::default()
    };
    nested_target = harness
        .topics
        .create(&mut nested_target, &harness.context)
        .await
        .unwrap();
    let invalid_nested = pipeline_with_action(PipelineAction::ReadFactor {
        action_id: Default::default(),
        topic_id: nested_target.topic_id.clone(),
        variable_name: "v".into(),
        factor_id: factor_id(&nested_target, "nested.value").into(),
        arithmetic: None,
        by: Some(ParameterJoint {
            joint_type: ParameterJointType::And,
            filters: vec![],
        }),
    });
    assert!(compiler.compile(&invalid_nested).await.is_err());

    // Raw non-flatten factor cannot be used directly in a storage condition.
    let raw = create_topic(
        &harness,
        topic(
            "raw_source",
            TopicType::Raw,
            vec![factor("blob", FactorType::Text)],
        ),
    )
    .await;
    let raw_factor_id = factor_id(&raw, "blob");
    let by_raw = Some(ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![ParameterCondition::Expression(ParameterExpression {
            left: Some(Parameter::topic_factor(raw.topic_id.clone(), raw_factor_id)),
            operator: Some(ParameterExpressionOperator::Equals),
            right: Some(Parameter::constant("x")),
        })],
    });
    let invalid_raw = pipeline_with_action(PipelineAction::ReadRow {
        action_id: Default::default(),
        topic_id: raw.topic_id.clone(),
        variable_name: "v".into(),
        by: by_raw,
    });
    let error = match compiler.compile(&invalid_raw).await {
        Ok(_) => panic!("expected raw factor compile error"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("not flatten"), "{error}");
}

async fn run_copy_action(
    harness: &Harness,
    compiled: &CompiledAction,
    variables: &mut PipelineVariables,
) -> bool {
    let mut triggered = Vec::new();
    let mut log = create_action_log_without_uid(compiled);
    let mut exec = ActionExecution {
        runtime: harness.runtime.as_ref(),
        data_context: &harness.context,
        trace_id: "trace",
        variables,
        triggered: &mut triggered,
        log: &mut log,
        config: &harness.runtime.config,
    };
    ng::kernel::action::execute_action(compiled, &mut exec).await
}

#[tokio::test]
async fn model_defaults_action_helpers_alarm_copy_branches_and_metadata() {
    // Model defaults, should_run matrix and ActionType helpers.
    let default_pipeline = Pipeline::default();
    assert_eq!(default_pipeline.version, 1);
    assert!(!default_pipeline.is_enabled());
    let mut p = Pipeline {
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        ..Pipeline::default()
    };
    assert!(p.is_enabled());
    assert!(p.should_run(PipelineTriggerType::Insert));
    assert!(!p.should_run(PipelineTriggerType::Merge));
    assert!(!p.should_run(PipelineTriggerType::Delete));
    assert!(!p.should_run(PipelineTriggerType::InsertOrMerge));
    p.enabled = Some(false);
    assert!(!p.should_run(PipelineTriggerType::Insert));
    p.enabled = Some(true);
    p.trigger_type = Some(PipelineTriggerType::Merge);
    assert!(p.should_run(PipelineTriggerType::Merge));
    assert!(!p.should_run(PipelineTriggerType::Insert));
    p.trigger_type = Some(PipelineTriggerType::Delete);
    assert!(p.should_run(PipelineTriggerType::Delete));
    assert!(!p.should_run(PipelineTriggerType::Insert));
    p.trigger_type = Some(PipelineTriggerType::InsertOrMerge);
    assert!(p.should_run(PipelineTriggerType::Insert));
    assert!(p.should_run(PipelineTriggerType::Merge));
    assert!(p.should_run(PipelineTriggerType::InsertOrMerge));
    assert!(!p.should_run(PipelineTriggerType::Delete));

    assert!(ActionType::Alarm.is_system());
    assert!(ActionType::CopyToMemory.is_system());
    assert!(ActionType::WriteToExternal.is_system());
    assert!(!ActionType::Alarm.is_read());
    for action in [
        ActionType::ReadRow,
        ActionType::ReadRows,
        ActionType::ReadFactor,
        ActionType::ReadFactors,
        ActionType::Exists,
    ] {
        assert!(action.is_read());
        assert!(!action.is_write());
        assert!(!action.is_delete());
        assert!(!action.is_system());
    }
    for action in [
        ActionType::InsertRow,
        ActionType::InsertOrMergeRow,
        ActionType::MergeRow,
        ActionType::WriteFactor,
    ] {
        assert!(action.is_write());
        assert!(!action.is_read());
    }
    for action in [ActionType::DeleteRow, ActionType::DeleteRows] {
        assert!(action.is_delete());
        assert!(!action.is_write());
    }
    assert_eq!(
        serde_json::to_value(MonitorLogStatus::Ignored).unwrap(),
        json!("IGNORED")
    );
    assert_eq!(
        serde_json::from_value::<MonitorLogStatus>(json!("IGNORED")).unwrap(),
        MonitorLogStatus::Ignored
    );
    for severity in [
        AlarmActionSeverity::Low,
        AlarmActionSeverity::Medium,
        AlarmActionSeverity::High,
        AlarmActionSeverity::Critical,
    ] {
        let value = serde_json::to_value(severity).unwrap();
        assert_eq!(
            serde_json::from_value::<AlarmActionSeverity>(value).unwrap(),
            severity
        );
    }

    // PipelineVariables clone/backward behavior and list metadata.
    let mut previous = Row::new();
    previous.insert("old_key".into(), Value::String("old".into()));
    let mut current = Row::new();
    current.insert("key".into(), Value::String("cur".into()));
    let mut array_topic = topic(
        "memory_topic",
        TopicType::Distinct,
        vec![
            factor("key", FactorType::Text),
            factor("items", FactorType::Array),
        ],
    );
    array_topic.topic_id = "memory_topic_id".into();
    let mut variables = PipelineVariables::new(Some(previous.clone()), Some(current.clone()))
        .with_topic(array_topic);
    variables.put("plain", Value::String("v".into()));
    variables.put_with_from("from_items", Value::Array(vec![]), "items");
    assert_eq!(
        variables.clone_all().find("plain"),
        Some(&Value::String("v".into()))
    );
    assert_eq!(
        variables.shallow_clone().current_data,
        Some(current.clone())
    );
    assert!(
        variables
            .shallow_clone()
            .get_previous_trigger_data()
            .is_some()
    );
    let list_names = vec!["items".to_string()];
    assert!(variables.is_list_on_trigger(&list_names));
    assert!(variables.is_list_on_variables(&["from_items".to_string()]));
    assert!(variables.is_list(&["from_items".to_string()]));
    let backward = variables.backward_to_previous();
    assert_eq!(backward.current_data, Some(previous.clone()));
    assert_eq!(backward.previous_data, Some(previous));
    assert_eq!(backward.find("plain"), Some(&Value::String("v".into())));

    // Action runtime: Alarm conditional true/false/template/error and severities.
    let (harness, sink) = setup_with_engine(KernelConfig::default(), true).await;
    let sink = sink.unwrap();
    let source = create_topic(
        &harness,
        topic(
            "orders",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let condition_key_yes = Some(ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![ParameterCondition::Expression(ParameterExpression {
            left: Some(Parameter::topic_factor(
                source.topic_id.clone(),
                factor_id(&source, "key"),
            )),
            operator: Some(ParameterExpressionOperator::Equals),
            right: Some(Parameter::constant("yes")),
        })],
    });
    let pipeline = create_pipeline(
        &harness,
        Pipeline {
            topic_id: source.topic_id.clone(),
            name: "alarms".into(),
            trigger_type: Some(PipelineTriggerType::Insert),
            enabled: Some(true),
            stages: vec![PipelineStage {
                name: "s".into(),
                units: vec![PipelineUnit {
                    name: "u".into(),
                    actions: vec![
                        PipelineAction::Alarm {
                            action_id: Default::default(),
                            conditional: true,
                            on: condition_key_yes.clone(),
                            severity: AlarmActionSeverity::Low,
                            message: Some("alert-{key}".into()),
                        },
                        PipelineAction::Alarm {
                            action_id: Default::default(),
                            conditional: false,
                            on: None,
                            severity: AlarmActionSeverity::High,
                            message: Some("high".into()),
                        },
                        PipelineAction::Alarm {
                            action_id: Default::default(),
                            conditional: false,
                            on: None,
                            severity: AlarmActionSeverity::Critical,
                            message: Some("critical".into()),
                        },
                    ],
                    ..PipelineUnit::default()
                }],
                ..PipelineStage::default()
            }],
            ..Pipeline::default()
        },
    )
    .await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("yes".into()));
    let before = sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
        .await
        .unwrap();
    let log = sink.logs().into_iter().nth(before).unwrap();
    let actions = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions;
    assert_eq!(actions.len(), 3);
    assert_eq!(actions[0].prerequisite, Some(true));
    assert_eq!(actions[0].touched, Some(json!({"data": "alert-yes"})));
    assert_eq!(actions[1].touched, Some(json!({"data": "high"})));
    assert_eq!(actions[2].touched, Some(json!({"data": "critical"})));
    assert!(
        actions
            .iter()
            .all(|action| action.status == Some(MonitorLogStatus::Done))
    );
    assert!(actions.iter().all(|action| !action.uid.is_empty()));
    assert!(actions.iter().all(|action| !action.action_id.is_blank()));
    assert!(actions.iter().all(|action| action.start_time.is_some()));
    assert!(actions.iter().all(|action| action.defined_as.is_some()));
    assert!(actions.iter().all(|action| action.spent_in_mills >= 0));

    let mut row = Row::new();
    row.insert("key".into(), Value::String("no".into()));
    let before = sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
        .await
        .unwrap();
    let log = sink.logs().into_iter().nth(before).unwrap();
    let actions = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions;
    assert_eq!(actions[0].prerequisite, Some(false));
    assert_eq!(actions[0].status, Some(MonitorLogStatus::Done));
    assert!(actions[0].touched.is_none());
    assert_eq!(actions[1].status, Some(MonitorLogStatus::Done));
    assert_eq!(log.status, Some(MonitorLogStatus::Done));
    let _ = pipeline;

    // Alarm prerequisite evaluation error.
    let error_pipeline = create_pipeline(
        &harness,
        Pipeline {
            topic_id: source.topic_id.clone(),
            name: "alarm-error".into(),
            trigger_type: Some(PipelineTriggerType::Insert),
            enabled: Some(true),
            stages: vec![PipelineStage {
                name: "s".into(),
                units: vec![PipelineUnit {
                    name: "u".into(),
                    actions: vec![PipelineAction::Alarm {
                        action_id: Default::default(),
                        conditional: true,
                        on: Some(ParameterJoint {
                            joint_type: ParameterJointType::And,
                            filters: vec![ParameterCondition::Expression(ParameterExpression {
                                left: Some(Parameter::Computed {
                                    conditional: false,
                                    on: None,
                                    compute_type: Some(ParameterComputeType::Divide),
                                    parameters: vec![
                                        Parameter::constant("1"),
                                        Parameter::constant("0"),
                                    ],
                                }),
                                operator: Some(ParameterExpressionOperator::Equals),
                                right: Some(Parameter::constant("1")),
                            })],
                        }),
                        severity: AlarmActionSeverity::Medium,
                        message: Some("never".into()),
                    }],
                    ..PipelineUnit::default()
                }],
                ..PipelineStage::default()
            }],
            ..Pipeline::default()
        },
    )
    .await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("err".into()));
    let before = sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name("orders", row, "tenant-1"))
        .await
        .unwrap();
    let log = sink.logs().into_iter().nth(before + 1).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    assert!(
        log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0]
            .error
            .is_some()
    );
    let _ = error_pipeline;

    // CopyToMemory traceability branches (direct action execution).
    let lookup = |_: &TopicId, _: &ng::model::FactorId| -> Result<String, DataError> {
        Err(DataError::invalid_factor("unused"))
    };
    let template = |source: &str| compile_parameter(&Parameter::constant(source), &lookup).unwrap();
    let action = |variable: &str, source_text: &str, source_constant: Option<&str>| {
        CompiledAction::CopyToMemory {
            action_id: "act".into(),
            defined_as: json!(null),
            variable_name: variable.into(),
            source: template(source_text),
            source_constant: source_constant.map(str::to_string),
        }
    };
    let mut previous = Row::new();
    previous.insert("key".into(), Value::String("old".into()));
    let mut current = Row::new();
    current.insert("key".into(), Value::String("cur".into()));
    let mut variables = PipelineVariables::new(Some(previous.clone()), Some(current));
    variables.put_with_from("traceable", Value::String("x".into()), "orders.items");

    let old_action = action("from_old", "{&old.key}", Some("{&old.key}"));
    assert!(run_copy_action(&harness, &old_action, &mut variables).await);
    assert_eq!(
        variables.find("from_old"),
        Some(&Value::String("old".into()))
    );
    assert_eq!(
        variables.trace_variable("from_old"),
        (true, Some("key".to_string()))
    );

    let traced_action = action("traced", "{traceable}", Some("{traceable}"));
    assert!(run_copy_action(&harness, &traced_action, &mut variables).await);
    assert_eq!(
        variables.trace_variable("traced"),
        (true, Some("orders.items".to_string()))
    );

    let non_constant = action("plain_copy", "raw", None);
    assert!(run_copy_action(&harness, &non_constant, &mut variables).await);
    assert_eq!(
        variables.find("plain_copy"),
        Some(&Value::String("raw".into()))
    );
    assert_eq!(variables.trace_variable("plain_copy"), (false, None));

    let constant_copy = action("const_copy", "raw", Some("raw"));
    assert!(run_copy_action(&harness, &constant_copy, &mut variables).await);
    assert_eq!(
        variables.trace_variable("const_copy"),
        (true, Some("raw".to_string()))
    );

    // CopyToMemory source missing compiles to null.
    let mut null_source_pipeline = simple_alarm_pipeline(&source.topic_id, "copy-null");
    null_source_pipeline.stages[0].units[0].actions = vec![PipelineAction::CopyToMemory {
        action_id: Default::default(),
        variable_name: "v".into(),
        source: None,
    }];
    let compiled_null = harness
        .runtime
        .compiler
        .compile(&null_source_pipeline)
        .await
        .unwrap();
    assert!(matches!(
        *compiled_null.stages[0].units[0].actions[0],
        CompiledAction::CopyToMemory { .. }
    ));

    // create_action_log uses ids; without uid fallback leaves uid empty.
    let log_without = create_action_log_without_uid(&constant_copy);
    assert!(log_without.uid.is_empty());
    assert_eq!(log_without.action_type, Some(ActionType::CopyToMemory));
    assert!(log_without.defined_as.is_some());
    struct FailingIds;
    #[async_trait]
    impl IdGenerator for FailingIds {
        async fn next_id(&self) -> Result<i64, DataError> {
            Err(DataError::id_generation("boom"))
        }
    }
    let failing_ctx = harness.context.clone().with_ids(Arc::new(FailingIds));
    assert!(
        create_action_log(&constant_copy, &failing_ctx)
            .await
            .is_err()
    );
    let _ = (
        harness.metadata,
        harness.resolver,
        harness.data,
        MonitorLogAction::default(),
    );
}

#[allow(dead_code)]
fn _keep_imports(_: AggregateArithmetic, _: NaiveDateTime, _: MonitorLogStatus) {}

type CapturedEvents = Arc<Mutex<Vec<Vec<(String, String)>>>>;

struct AlarmTraceCapture {
    events: CapturedEvents,
}

struct AlarmFieldVisitor {
    fields: Vec<(String, String)>,
}

impl tracing::field::Visit for AlarmFieldVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.fields
            .push((field.name().to_string(), format!("{value:?}")));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.fields
            .push((field.name().to_string(), value.to_string()));
    }
}

impl tracing::Subscriber for AlarmTraceCapture {
    fn register_callsite(
        &self,
        _metadata: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = AlarmFieldVisitor { fields: Vec::new() };
        event.record(&mut visitor);
        self.events.lock().unwrap().push(visitor.fields);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

static ALARM_TRACE_EVENTS: std::sync::OnceLock<CapturedEvents> = std::sync::OnceLock::new();

#[tokio::test(flavor = "current_thread")]
async fn alarm_emits_tracing_event_with_severity_and_message() {
    let events = ALARM_TRACE_EVENTS.get_or_init(|| {
        let events: CapturedEvents = Arc::new(Mutex::new(Vec::new()));
        let _ = tracing::subscriber::set_global_default(AlarmTraceCapture {
            events: events.clone(),
        });
        tracing::callsite::rebuild_interest_cache();
        events
    });
    let before = events.lock().unwrap().len();
    let harness = setup(KernelConfig::default()).await;
    let source = create_topic(
        &harness,
        topic(
            "alarm_trace_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let mut pipeline = simple_alarm_pipeline(&source.topic_id, "trace-alarm");
    pipeline.stages[0].units[0].actions = vec![PipelineAction::Alarm {
        action_id: Default::default(),
        conditional: false,
        on: None,
        severity: AlarmActionSeverity::Critical,
        message: Some("trace-alarm-{key}".into()),
    }];
    create_pipeline(&harness, pipeline).await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("k".into()));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "alarm_trace_source",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let captured = events.lock().unwrap()[before..].to_vec();
    assert!(!captured.is_empty(), "no tracing events captured");
    let flattened = captured
        .iter()
        .map(|fields| {
            fields
                .iter()
                .map(|(name, value)| format!("{name}={value}"))
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect::<Vec<_>>()
        .join(" | ");
    assert!(
        flattened.contains("pipeline alarm") || flattened.contains("trace-alarm-k"),
        "captured events: {flattened}"
    );
    assert!(
        flattened.to_lowercase().contains("critical"),
        "captured events: {flattened}"
    );
}
