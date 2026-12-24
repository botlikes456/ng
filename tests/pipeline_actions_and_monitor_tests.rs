use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bigdecimal::BigDecimal;
use chrono::NaiveDate;
use ng::backend::memory::MemoryStorage;
use ng::data::encryption::EncryptionService;
use ng::data::{
    DataContext, FixedClock, PipelineService, Principal, SequenceIdGenerator,
    StaticStorageResolver, TopicDataService, TopicService, metadata_schema,
};
use ng::kernel::{
    Engine, ExternalWriter, ExternalWriterConfig, ExternalWriterFactory, ExternalWriterParams,
    ExternalWriterRecord, ExternalWriterRegistry, KernelConfig, KernelError, KernelRuntime,
    MonitorLogSink, TriggerRequest,
};
use ng::model::{
    AccumulateMode, AggregateArithmetic, Factor, FactorEncryptMethod, FactorIndexGroup, FactorType,
    MappingFactor, MonitorLogStatus, Parameter, ParameterExpressionOperator, ParameterJoint,
    ParameterJointType, Pipeline, PipelineAction, PipelineMonitorLog, PipelineStage,
    PipelineTriggerType, PipelineUnit, Row, TenantId, Topic, TopicId, TopicKind, TopicType, Value,
};
use ng::storage::{Criteria, SchemaChange, Storage};

struct TestSink {
    logs: Mutex<Vec<PipelineMonitorLog>>,
}

#[async_trait]
impl MonitorLogSink for TestSink {
    async fn emit(
        &self,
        log: PipelineMonitorLog,
        _tenant_id: &TenantId,
    ) -> Result<(), KernelError> {
        self.logs.lock().unwrap().push(log);
        Ok(())
    }
}

impl TestSink {
    fn new() -> Self {
        Self {
            logs: Mutex::new(Vec::new()),
        }
    }
    fn logs(&self) -> Vec<PipelineMonitorLog> {
        self.logs.lock().unwrap().clone()
    }
}

struct Harness {
    data: Arc<dyn Storage>,
    context: DataContext,
    topics: Arc<TopicService>,
    pipelines: Arc<PipelineService>,
    writers: Arc<ExternalWriterRegistry>,
    sink: Arc<TestSink>,
    engine: Engine,
}

async fn setup_with_config(config: KernelConfig) -> Harness {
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
        .with_encryption(Arc::new(EncryptionService::default()))
        .with_ids(Arc::new(SequenceIdGenerator::new(1000)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));
    let topics = Arc::new(TopicService::new(metadata.clone(), resolver.clone()));
    let pipelines = Arc::new(PipelineService::new(metadata));
    let writers = Arc::new(ExternalWriterRegistry::new());
    let runtime = Arc::new(KernelRuntime::new(
        topics.clone(),
        pipelines.clone(),
        resolver.clone(),
        writers.clone(),
        config,
    ));
    let sink = Arc::new(TestSink::new());
    let engine = Engine::with_monitor_sink(runtime.clone(), context.clone(), sink.clone());
    Harness {
        data,
        context,
        topics,
        pipelines,
        writers,
        sink,
        engine,
    }
}

async fn setup() -> Harness {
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

fn condition(
    left: Parameter,
    op: ParameterExpressionOperator,
    right: Option<Parameter>,
) -> ng::model::ParameterCondition {
    ng::model::ParameterCondition::Expression(ng::model::ParameterExpression {
        left: Some(left),
        operator: Some(op),
        right,
    })
}

fn joint(filters: Vec<ng::model::ParameterCondition>) -> ParameterJoint {
    ParameterJoint {
        joint_type: ParameterJointType::And,
        filters,
    }
}

fn var(name: &str) -> Parameter {
    Parameter::variable(name, None)
}

fn by_column_equals_trigger(
    target: &Topic,
    target_factor: &str,
    trigger: &Topic,
    trigger_factor: &str,
) -> ParameterJoint {
    joint(vec![condition(
        Parameter::topic_factor(target.topic_id.clone(), factor_id(target, target_factor)),
        ParameterExpressionOperator::Equals,
        Some(Parameter::topic_factor(
            trigger.topic_id.clone(),
            factor_id(trigger, trigger_factor),
        )),
    )])
}

async fn insert_via_engine(harness: &Harness, topic_name: &str, values: &[(&str, Value)]) -> i64 {
    let mut row = Row::new();
    for (key, value) in values {
        row.insert((*key).to_string(), value.clone());
    }
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(topic_name, row, "tenant-1"))
        .await
        .unwrap()
        .internal_data_id
}

async fn create_topic(harness: &Harness, topic: Topic) -> Topic {
    let mut topic = topic;
    harness
        .topics
        .create(&mut topic, &harness.context)
        .await
        .unwrap()
}

async fn create_pipeline(harness: &Harness, pipeline: Pipeline) -> Pipeline {
    let mut pipeline = pipeline;
    harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap()
}

fn pipeline_with_actions(topic_id: &TopicId, name: &str, actions: Vec<PipelineAction>) -> Pipeline {
    Pipeline {
        topic_id: topic_id.clone(),
        name: name.to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".into(),
            units: vec![PipelineUnit {
                name: "u".into(),
                actions,
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    }
}

fn action_id() -> ng::model::PipelineActionId {
    Default::default()
}

#[tokio::test]
async fn read_factor_read_factors_exists_and_action_errors() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "read_source",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    for amount in [10, 20, 30] {
        insert_via_engine(
            &harness,
            "read_source",
            &[
                ("key", Value::String("a".into())),
                ("amount", Value::Decimal(BigDecimal::from(amount))),
            ],
        )
        .await;
    }
    insert_via_engine(
        &harness,
        "read_source",
        &[
            ("key", Value::String("single".into())),
            ("amount", Value::Decimal(BigDecimal::from(99))),
        ],
    )
    .await;
    let request = create_topic(
        &harness,
        topic(
            "read_request",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let out = create_topic(
        &harness,
        topic(
            "read_out",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("count_value", FactorType::Number),
                factor("sum_value", FactorType::Number),
                factor("avg_value", FactorType::Number),
                factor("first_value", FactorType::Number),
                factor("exists_value", FactorType::Boolean),
            ],
        ),
    )
    .await;
    let by_key = by_column_equals_trigger(&source, "key", &request, "key");
    let single_by = joint(vec![condition(
        Parameter::topic_factor(source.topic_id.clone(), factor_id(&source, "key")),
        ParameterExpressionOperator::Equals,
        Some(Parameter::constant("single")),
    )]);
    let actions = vec![
        PipelineAction::ReadFactor {
            action_id: action_id(),
            topic_id: source.topic_id.clone(),
            variable_name: "count_val".into(),
            factor_id: factor_id(&source, "amount").into(),
            arithmetic: Some(AggregateArithmetic::Count),
            by: Some(by_key.clone()),
        },
        PipelineAction::ReadFactor {
            action_id: action_id(),
            topic_id: source.topic_id.clone(),
            variable_name: "sum_val".into(),
            factor_id: factor_id(&source, "amount").into(),
            arithmetic: Some(AggregateArithmetic::Sum),
            by: Some(by_key.clone()),
        },
        PipelineAction::ReadFactor {
            action_id: action_id(),
            topic_id: source.topic_id.clone(),
            variable_name: "avg_val".into(),
            factor_id: factor_id(&source, "amount").into(),
            arithmetic: Some(AggregateArithmetic::Avg),
            by: Some(by_key.clone()),
        },
        PipelineAction::ReadFactor {
            action_id: action_id(),
            topic_id: source.topic_id.clone(),
            variable_name: "first_val".into(),
            factor_id: factor_id(&source, "amount").into(),
            arithmetic: None,
            by: Some(single_by),
        },
        PipelineAction::ReadFactors {
            action_id: action_id(),
            topic_id: source.topic_id.clone(),
            variable_name: "factors_val".into(),
            factor_id: factor_id(&source, "amount").into(),
            by: Some(by_key.clone()),
        },
        PipelineAction::Exists {
            action_id: action_id(),
            topic_id: source.topic_id.clone(),
            variable_name: "exists_val".into(),
            by: Some(by_key.clone()),
        },
        PipelineAction::InsertRow {
            action_id: action_id(),
            topic_id: out.topic_id.clone(),
            accumulate_mode: AccumulateMode::Standard,
            mapping: vec![
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        request.topic_id.clone(),
                        factor_id(&request, "key"),
                    )),
                    factor_id: factor_id(&out, "key").into(),
                    arithmetic: None,
                },
                MappingFactor {
                    source: Some(var("count_val")),
                    factor_id: factor_id(&out, "count_value").into(),
                    arithmetic: None,
                },
                MappingFactor {
                    source: Some(var("sum_val")),
                    factor_id: factor_id(&out, "sum_value").into(),
                    arithmetic: None,
                },
                MappingFactor {
                    source: Some(var("avg_val")),
                    factor_id: factor_id(&out, "avg_value").into(),
                    arithmetic: None,
                },
                MappingFactor {
                    source: Some(var("first_val")),
                    factor_id: factor_id(&out, "first_value").into(),
                    arithmetic: None,
                },
                MappingFactor {
                    source: Some(var("exists_val")),
                    factor_id: factor_id(&out, "exists_value").into(),
                    arithmetic: None,
                },
            ],
        },
    ];
    let reads_pipeline = create_pipeline(
        &harness,
        pipeline_with_actions(&request.topic_id, "reads", actions),
    )
    .await;
    let mut row = Row::new();
    row.insert("key".to_string(), Value::String("a".into()));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "read_request",
            row.clone(),
            "tenant-1",
        ))
        .await
        .unwrap();
    let logs = harness.sink.logs();
    assert_eq!(logs.len(), 1);
    let log = &logs[0];
    assert_eq!(log.status, Some(MonitorLogStatus::Done), "{log:?}");
    let actions = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions;
    assert_eq!(actions[0].touched, Some(serde_json::json!({"data": 3})));
    assert_eq!(actions[1].touched, Some(serde_json::json!({"data": 60})));
    assert_eq!(actions[2].touched, Some(serde_json::json!({"data": 20})));
    assert_eq!(actions[3].touched, Some(serde_json::json!({"data": 99})));
    assert_eq!(actions[4].status, Some(MonitorLogStatus::Done));
    assert!(actions[4].find_by.is_some());
    let out_schema = harness
        .topics
        .schema_by_id(&out.topic_id)
        .await
        .unwrap()
        .unwrap();
    let out_service = TopicDataService::with_storage(
        out_schema,
        harness.data.clone(),
        None,
        harness.context.clone(),
    );
    let rows = out_service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].get("count_value"),
        Some(&Value::Decimal(BigDecimal::from(3)))
    );
    assert_eq!(
        rows[0].get("sum_value"),
        Some(&Value::Decimal(BigDecimal::from(60)))
    );
    assert_eq!(
        rows[0].get("avg_value"),
        Some(&Value::Decimal(BigDecimal::from(20)))
    );
    assert_eq!(
        rows[0].get("first_value"),
        Some(&Value::Decimal(BigDecimal::from(99)))
    );
    assert_eq!(rows[0].get("exists_value"), Some(&Value::Bool(true)));

    // Zero-row factor error.
    harness
        .pipelines
        .update_enablement(&reads_pipeline.pipeline_id, false, &harness.context)
        .await
        .unwrap();
    create_pipeline(
        &harness,
        pipeline_with_actions(
            &request.topic_id,
            "reads-zero",
            vec![PipelineAction::ReadFactor {
                action_id: action_id(),
                topic_id: source.topic_id.clone(),
                variable_name: "missing".into(),
                factor_id: factor_id(&source, "amount").into(),
                arithmetic: None,
                by: Some(by_key),
            }],
        ),
    )
    .await;
    let before = harness.sink.logs().len();
    let mut missing_row = Row::new();
    missing_row.insert("key".to_string(), Value::String("missing".into()));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "read_request",
            missing_row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));

    // Exists false path.
    let req2 = create_topic(
        &harness,
        topic(
            "read_req_missing",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let by_missing = by_column_equals_trigger(&source, "key", &req2, "key");
    let out2 = create_topic(
        &harness,
        topic(
            "exists_out",
            TopicType::Distinct,
            vec![factor("exists_value", FactorType::Boolean)],
        ),
    )
    .await;
    create_pipeline(
        &harness,
        pipeline_with_actions(
            &req2.topic_id,
            "exists-false",
            vec![
                PipelineAction::Exists {
                    action_id: action_id(),
                    topic_id: source.topic_id.clone(),
                    variable_name: "exists_val".into(),
                    by: Some(by_missing),
                },
                PipelineAction::InsertRow {
                    action_id: action_id(),
                    topic_id: out2.topic_id.clone(),
                    accumulate_mode: AccumulateMode::Standard,
                    mapping: vec![MappingFactor {
                        source: Some(var("exists_val")),
                        factor_id: factor_id(&out2, "exists_value").into(),
                        arithmetic: None,
                    }],
                },
            ],
        ),
    )
    .await;
    // By default missing assertion; trigger with nonexistent key.
    let mut nokey = Row::new();
    nokey.insert("key".to_string(), Value::String("nokey".into()));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "read_req_missing",
            nokey,
            "tenant-1",
        ))
        .await
        .unwrap();
    let out2_schema = harness
        .topics
        .schema_by_id(&out2.topic_id)
        .await
        .unwrap()
        .unwrap();
    let out2_service = TopicDataService::with_storage(
        out2_schema,
        harness.data.clone(),
        None,
        harness.context.clone(),
    );
    let rows = out2_service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(rows[0].get("exists_value"), Some(&Value::Bool(false)));
    let _ = (req2, out2);
}

#[tokio::test]
async fn merge_write_factor_delete_and_accumulate_modes() {
    let harness = setup().await;
    let target = create_topic(
        &harness,
        topic(
            "action_target",
            TopicType::Aggregate,
            vec![
                factor("key", FactorType::Text),
                factor("total", FactorType::Number),
                factor("count", FactorType::Number),
                factor("avg", FactorType::Number),
            ],
        ),
    )
    .await;
    for (key, total) in [("m", 10), ("w", 1), ("r", 100), ("d1", 1), ("d2", 2)] {
        insert_via_engine(
            &harness,
            "action_target",
            &[
                ("key", Value::String(key.into())),
                ("total", Value::Decimal(BigDecimal::from(total))),
            ],
        )
        .await;
    }
    let request = create_topic(
        &harness,
        topic(
            "action_request",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;

    // MergeRow updates existing row only.
    let merge_by = by_column_equals_trigger(&target, "key", &request, "key");
    let mut merge_pipeline = pipeline_with_actions(
        &request.topic_id,
        "merge",
        vec![PipelineAction::MergeRow {
            action_id: action_id(),
            topic_id: target.topic_id.clone(),
            by: Some(merge_by.clone()),
            accumulate_mode: AccumulateMode::Standard,
            mapping: vec![
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        request.topic_id.clone(),
                        factor_id(&request, "key"),
                    )),
                    factor_id: factor_id(&target, "key").into(),
                    arithmetic: None,
                },
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        request.topic_id.clone(),
                        factor_id(&request, "amount"),
                    )),
                    factor_id: factor_id(&target, "total").into(),
                    arithmetic: None,
                },
            ],
        }],
    );
    merge_pipeline.trigger_type = Some(PipelineTriggerType::Insert);
    let merge_pipeline = create_pipeline(&harness, merge_pipeline).await;
    let mut merge_row = Row::new();
    merge_row.insert("key".to_string(), Value::String("m".into()));
    merge_row.insert("amount".to_string(), Value::Decimal(BigDecimal::from(20)));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "action_request",
            merge_row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let schema = harness
        .topics
        .schema_by_id(&target.topic_id)
        .await
        .unwrap()
        .unwrap();
    let service =
        TopicDataService::with_storage(schema, harness.data.clone(), None, harness.context.clone());
    let rows = service.find(&Criteria::empty()).await.unwrap();
    let m_row = rows
        .iter()
        .find(|row| row.get("key") == Some(&Value::String("m".into())))
        .unwrap();
    assert_eq!(
        m_row.get("total"),
        Some(&Value::Decimal(BigDecimal::from(20)))
    );
    assert_eq!(m_row.get("version_"), Some(&Value::Int(2)));
    assert_eq!(
        harness.sink.logs().last().unwrap().stages.as_ref().unwrap()[0]
            .units
            .as_ref()
            .unwrap()[0]
            .actions[0]
            .update_count,
        1
    );

    // MergeRow zero-row update error.
    harness
        .pipelines
        .update_enablement(&merge_pipeline.pipeline_id, false, &harness.context)
        .await
        .unwrap();
    let mut merge_zero = pipeline_with_actions(
        &request.topic_id,
        "merge-zero",
        vec![PipelineAction::MergeRow {
            action_id: action_id(),
            topic_id: target.topic_id.clone(),
            by: Some(merge_by.clone()),
            accumulate_mode: AccumulateMode::Standard,
            mapping: vec![MappingFactor {
                source: Some(Parameter::topic_factor(
                    request.topic_id.clone(),
                    factor_id(&request, "amount"),
                )),
                factor_id: factor_id(&target, "total").into(),
                arithmetic: None,
            }],
        }],
    );
    merge_zero.trigger_type = Some(PipelineTriggerType::Insert);
    let merge_zero = create_pipeline(&harness, merge_zero).await;
    let before = harness.sink.logs().len();
    let mut absent = Row::new();
    absent.insert("key".to_string(), Value::String("absent".into()));
    absent.insert("amount".to_string(), Value::Decimal(BigDecimal::from(1)));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "action_request",
            absent,
            "tenant-1",
        ))
        .await
        .unwrap();
    assert_eq!(
        harness.sink.logs().into_iter().nth(before).unwrap().status,
        Some(MonitorLogStatus::Error)
    );
    harness
        .pipelines
        .update_enablement(&merge_zero.pipeline_id, false, &harness.context)
        .await
        .unwrap();

    // WriteFactor updates a single factor.
    let mut write_factor = pipeline_with_actions(
        &request.topic_id,
        "write-factor",
        vec![PipelineAction::WriteFactor {
            action_id: action_id(),
            topic_id: target.topic_id.clone(),
            factor_id: factor_id(&target, "total").into(),
            source: Some(Parameter::topic_factor(
                request.topic_id.clone(),
                factor_id(&request, "amount"),
            )),
            arithmetic: None,
            by: Some(merge_by.clone()),
            accumulate_mode: AccumulateMode::Standard,
        }],
    );
    write_factor.trigger_type = Some(PipelineTriggerType::Insert);
    let write_factor = create_pipeline(&harness, write_factor).await;
    let mut wf_row = Row::new();
    wf_row.insert("key".to_string(), Value::String("w".into()));
    wf_row.insert("amount".to_string(), Value::Decimal(BigDecimal::from(5)));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "action_request",
            wf_row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let rows = service.find(&Criteria::empty()).await.unwrap();
    let w_row = rows
        .iter()
        .find(|row| row.get("key") == Some(&Value::String("w".into())))
        .unwrap();
    assert_eq!(
        w_row.get("total"),
        Some(&Value::Decimal(BigDecimal::from(5)))
    );
    harness
        .pipelines
        .update_enablement(&write_factor.pipeline_id, false, &harness.context)
        .await
        .unwrap();

    // DeleteRow with single match and errors.
    let del_by_key = by_column_equals_trigger(&target, "key", &request, "key");
    let delete_row = create_pipeline(
        &harness,
        pipeline_with_actions(
            &request.topic_id,
            "delete-row",
            vec![PipelineAction::DeleteRow {
                action_id: action_id(),
                topic_id: target.topic_id.clone(),
                by: Some(del_by_key.clone()),
            }],
        ),
    )
    .await;
    let mut del_row = Row::new();
    del_row.insert("key".to_string(), Value::String("d1".into()));
    del_row.insert("amount".to_string(), Value::Decimal(BigDecimal::from(0)));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "action_request",
            del_row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let rows = service.find(&Criteria::empty()).await.unwrap();
    assert!(
        rows.iter()
            .all(|row| row.get("key") != Some(&Value::String("d1".into())))
    );
    let last_log = harness.sink.logs().last().cloned().unwrap();
    assert_eq!(
        last_log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0].delete_count,
        1
    );
    // DeleteRow zero match.
    let before = harness.sink.logs().len();
    let mut del_missing = Row::new();
    del_missing.insert("key".to_string(), Value::String("missing".into()));
    del_missing.insert("amount".to_string(), Value::Decimal(BigDecimal::from(0)));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "action_request",
            del_missing,
            "tenant-1",
        ))
        .await
        .unwrap();
    assert_eq!(
        harness.sink.logs().into_iter().nth(before).unwrap().status,
        Some(MonitorLogStatus::Error)
    );
    harness
        .pipelines
        .update_enablement(&delete_row.pipeline_id, false, &harness.context)
        .await
        .unwrap();

    // DeleteRows multiple matches and touched list.
    let target2 = create_topic(
        &harness,
        topic(
            "delete_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    for _ in 0..2 {
        insert_via_engine(
            &harness,
            "delete_target",
            &[("key", Value::String("e".into()))],
        )
        .await;
    }
    let delete_rows_by = by_column_equals_trigger(&target2, "key", &request, "key");
    let request2 = create_topic(
        &harness,
        topic(
            "delete_request",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let delete_rows = create_pipeline(
        &harness,
        pipeline_with_actions(
            &request2.topic_id,
            "delete-rows",
            vec![PipelineAction::DeleteRows {
                action_id: action_id(),
                topic_id: target2.topic_id.clone(),
                by: Some(delete_rows_by),
            }],
        ),
    )
    .await;
    let mut del_rows = Row::new();
    del_rows.insert("key".to_string(), Value::String("e".into()));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "delete_request",
            del_rows,
            "tenant-1",
        ))
        .await
        .unwrap();
    let schema2 = harness
        .topics
        .schema_by_id(&target2.topic_id)
        .await
        .unwrap()
        .unwrap();
    let service2 = TopicDataService::with_storage(
        schema2,
        harness.data.clone(),
        None,
        harness.context.clone(),
    );
    assert!(service2.find(&Criteria::empty()).await.unwrap().is_empty());
    let log = harness.sink.logs().last().cloned().unwrap();
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    assert_eq!(action.delete_count, 2);
    assert!(action.touched.is_some());
    harness
        .pipelines
        .update_enablement(&delete_rows.pipeline_id, false, &harness.context)
        .await
        .unwrap();

    // Accumulate modes: Cumulate with Sum/Count/Avg and Reverse with Merge.
    let acc = create_topic(
        &harness,
        topic(
            "acc_target",
            TopicType::Aggregate,
            vec![
                factor("key", FactorType::Text),
                factor("total", FactorType::Number),
                factor("count", FactorType::Number),
                factor("avg", FactorType::Number),
            ],
        ),
    )
    .await;
    let acc_req = create_topic(
        &harness,
        topic(
            "acc_request",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let acc_by = by_column_equals_trigger(&acc, "key", &acc_req, "key");
    let mut cumulate = pipeline_with_actions(
        &acc_req.topic_id,
        "cumulate",
        vec![PipelineAction::InsertOrMergeRow {
            action_id: action_id(),
            topic_id: acc.topic_id.clone(),
            by: Some(acc_by.clone()),
            accumulate_mode: AccumulateMode::Cumulate,
            mapping: vec![
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        acc_req.topic_id.clone(),
                        factor_id(&acc_req, "key"),
                    )),
                    factor_id: factor_id(&acc, "key").into(),
                    arithmetic: None,
                },
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        acc_req.topic_id.clone(),
                        factor_id(&acc_req, "amount"),
                    )),
                    factor_id: factor_id(&acc, "total").into(),
                    arithmetic: Some(AggregateArithmetic::Sum),
                },
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        acc_req.topic_id.clone(),
                        factor_id(&acc_req, "amount"),
                    )),
                    factor_id: factor_id(&acc, "count").into(),
                    arithmetic: Some(AggregateArithmetic::Count),
                },
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        acc_req.topic_id.clone(),
                        factor_id(&acc_req, "amount"),
                    )),
                    factor_id: factor_id(&acc, "avg").into(),
                    arithmetic: Some(AggregateArithmetic::Avg),
                },
            ],
        }],
    );
    cumulate.trigger_type = Some(PipelineTriggerType::Insert);
    let cumulate = create_pipeline(&harness, cumulate).await;
    for amount in [10, 20, 30] {
        let mut row = Row::new();
        row.insert("key".to_string(), Value::String("k".into()));
        row.insert(
            "amount".to_string(),
            Value::Decimal(BigDecimal::from(amount)),
        );
        harness
            .engine
            .trigger(TriggerRequest::insert_by_name(
                "acc_request",
                row,
                "tenant-1",
            ))
            .await
            .unwrap();
    }
    let acc_schema = harness
        .topics
        .schema_by_id(&acc.topic_id)
        .await
        .unwrap()
        .unwrap();
    let acc_service = TopicDataService::with_storage(
        acc_schema,
        harness.data.clone(),
        None,
        harness.context.clone(),
    );
    let rows = acc_service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(
        rows[0].get("total"),
        Some(&Value::Decimal(BigDecimal::from(60)))
    );
    assert_eq!(rows[0].get("count"), Some(&Value::Int(3)));
    assert_eq!(
        rows[0].get("avg"),
        Some(&Value::Decimal(BigDecimal::from(20)))
    );
    harness
        .pipelines
        .update_enablement(&cumulate.pipeline_id, false, &harness.context)
        .await
        .unwrap();

    // Reverse accumulate with previous trigger data via Merge trigger.
    let reverse_src = create_topic(
        &harness,
        topic(
            "reverse_source",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let reverse_target = create_topic(
        &harness,
        topic(
            "reverse_target",
            TopicType::Aggregate,
            vec![
                factor("key", FactorType::Text),
                factor("total", FactorType::Number),
            ],
        ),
    )
    .await;
    insert_via_engine(
        &harness,
        "reverse_target",
        &[
            ("key", Value::String("r".into())),
            ("total", Value::Decimal(BigDecimal::from(100))),
        ],
    )
    .await;
    let reverse_by = by_column_equals_trigger(&reverse_target, "key", &reverse_src, "key");
    let mut reverse = pipeline_with_actions(
        &reverse_src.topic_id,
        "reverse",
        vec![PipelineAction::MergeRow {
            action_id: action_id(),
            topic_id: reverse_target.topic_id.clone(),
            by: Some(reverse_by),
            accumulate_mode: AccumulateMode::Reverse,
            mapping: vec![
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        reverse_src.topic_id.clone(),
                        factor_id(&reverse_src, "key"),
                    )),
                    factor_id: factor_id(&reverse_target, "key").into(),
                    arithmetic: None,
                },
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        reverse_src.topic_id.clone(),
                        factor_id(&reverse_src, "amount"),
                    )),
                    factor_id: factor_id(&reverse_target, "total").into(),
                    arithmetic: Some(AggregateArithmetic::Sum),
                },
            ],
        }],
    );
    reverse.trigger_type = Some(PipelineTriggerType::Merge);
    create_pipeline(&harness, reverse).await;
    let reverse_id = insert_via_engine(
        &harness,
        "reverse_source",
        &[
            ("key", Value::String("r".into())),
            ("amount", Value::Decimal(BigDecimal::from(10))),
        ],
    )
    .await;
    let mut reverse_merge = Row::new();
    reverse_merge.insert("id_".to_string(), Value::Int(reverse_id));
    reverse_merge.insert("key".to_string(), Value::String("r".into()));
    reverse_merge.insert("amount".to_string(), Value::Decimal(BigDecimal::from(10)));
    harness
        .engine
        .trigger(TriggerRequest::by_id(
            reverse_src.topic_id.clone(),
            PipelineTriggerType::Merge,
            reverse_merge,
            "tenant-1",
        ))
        .await
        .unwrap();
    let reverse_schema = harness
        .topics
        .schema_by_id(&reverse_target.topic_id)
        .await
        .unwrap()
        .unwrap();
    let reverse_service = TopicDataService::with_storage(
        reverse_schema,
        harness.data.clone(),
        None,
        harness.context.clone(),
    );
    let rows = reverse_service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(
        rows[0].get("total"),
        Some(&Value::Decimal(BigDecimal::from(90)))
    );
}

#[tokio::test]
async fn unique_conflicts_and_decrypt_config() {
    let harness = setup().await;
    let mut unique_target = create_topic(
        &harness,
        topic(
            "unique_target",
            TopicType::Aggregate,
            vec![
                factor("key", FactorType::Text),
                {
                    let mut code = factor("code", FactorType::Text);
                    code.index_group = Some(FactorIndexGroup::UniqueIndex1);
                    code
                },
                factor("total", FactorType::Number),
            ],
        ),
    )
    .await;
    insert_via_engine(
        &harness,
        "unique_target",
        &[
            ("key", Value::String("k1".into())),
            ("code", Value::String("dup".into())),
            ("total", Value::Decimal(BigDecimal::from(1))),
        ],
    )
    .await;
    let req = create_topic(
        &harness,
        topic(
            "unique_req",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("code", FactorType::Text),
            ],
        ),
    )
    .await;
    let mut insert_dup = pipeline_with_actions(
        &req.topic_id,
        "insert-dup",
        vec![PipelineAction::InsertRow {
            action_id: action_id(),
            topic_id: unique_target.topic_id.clone(),
            accumulate_mode: AccumulateMode::Standard,
            mapping: vec![
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        req.topic_id.clone(),
                        factor_id(&req, "key"),
                    )),
                    factor_id: factor_id(&unique_target, "key").into(),
                    arithmetic: None,
                },
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        req.topic_id.clone(),
                        factor_id(&req, "code"),
                    )),
                    factor_id: factor_id(&unique_target, "code").into(),
                    arithmetic: None,
                },
            ],
        }],
    );
    insert_dup.trigger_type = Some(PipelineTriggerType::Insert);
    create_pipeline(&harness, insert_dup).await;
    let mut row = Row::new();
    row.insert("key".to_string(), Value::String("k2".into()));
    row.insert("code".to_string(), Value::String("dup".into()));
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "unique_req",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error), "{log:?}");
    assert!(
        log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0]
            .error
            .is_some()
    );

    // InsertOrMergeRow unique conflict retries with insert disabled.
    let iom_req = create_topic(
        &harness,
        topic(
            "unique_iom_req",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("code", FactorType::Text),
            ],
        ),
    )
    .await;
    let by = by_column_equals_trigger(&unique_target, "key", &iom_req, "key");
    let mut iom_dup = pipeline_with_actions(
        &iom_req.topic_id,
        "iom-dup",
        vec![PipelineAction::InsertOrMergeRow {
            action_id: action_id(),
            topic_id: unique_target.topic_id.clone(),
            by: Some(by),
            accumulate_mode: AccumulateMode::Standard,
            mapping: vec![
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        iom_req.topic_id.clone(),
                        factor_id(&iom_req, "key"),
                    )),
                    factor_id: factor_id(&unique_target, "key").into(),
                    arithmetic: None,
                },
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        iom_req.topic_id.clone(),
                        factor_id(&iom_req, "code"),
                    )),
                    factor_id: factor_id(&unique_target, "code").into(),
                    arithmetic: None,
                },
            ],
        }],
    );
    iom_dup.trigger_type = Some(PipelineTriggerType::InsertOrMerge);
    let iom_dup = create_pipeline(&harness, iom_dup).await;
    let mut row = Row::new();
    row.insert("key".to_string(), Value::String("k-new".into()));
    row.insert("code".to_string(), Value::String("dup".into()));
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "unique_iom_req",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    assert!(
        log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0]
            .error
            .is_some()
    );
    let _ = (&mut unique_target, iom_dup);

    // Decrypt config on ReadRow/ReadRows/ReadFactor/ReadFactors.
    let decrypt_harness =
        setup_with_config(KernelConfig::default().with_decrypt_factor_value(true)).await;
    let mut secret_factor = factor("secret", FactorType::Text);
    secret_factor.encrypt = Some(FactorEncryptMethod::Aes256Pkcs5Padding);
    let mut secret_topic = create_topic(
        &decrypt_harness,
        topic(
            "secret_topic",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text), secret_factor],
        ),
    )
    .await;
    insert_via_engine(
        &decrypt_harness,
        "secret_topic",
        &[
            ("key", Value::String("s1".into())),
            ("secret", Value::String("top-secret".into())),
        ],
    )
    .await;
    let raw_schema = decrypt_harness
        .topics
        .schema_by_id(&secret_topic.topic_id)
        .await
        .unwrap()
        .unwrap();
    let raw_service = TopicDataService::with_storage(
        raw_schema.clone(),
        decrypt_harness.data.clone(),
        None,
        decrypt_harness.context.clone(),
    );
    let raw_rows = raw_service.find(&Criteria::empty()).await.unwrap();
    let stored_secret = raw_rows[0].get("secret").unwrap().as_str().unwrap();
    assert!(stored_secret.starts_with("{AES}"), "stored={stored_secret}");

    let mut req_topic = create_topic(
        &decrypt_harness,
        topic(
            "secret_req",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let mut audit = create_topic(
        &decrypt_harness,
        topic(
            "secret_audit",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("secret", FactorType::Text),
                factor("exists_values", FactorType::Boolean),
            ],
        ),
    )
    .await;
    let by = by_column_equals_trigger(&secret_topic, "key", &req_topic, "key");
    let pipeline = pipeline_with_actions(
        &req_topic.topic_id,
        "decrypt",
        vec![
            PipelineAction::ReadRow {
                action_id: action_id(),
                topic_id: secret_topic.topic_id.clone(),
                variable_name: "row_val".into(),
                by: Some(by.clone()),
            },
            PipelineAction::ReadRows {
                action_id: action_id(),
                topic_id: secret_topic.topic_id.clone(),
                variable_name: "rows_val".into(),
                by: Some(by.clone()),
            },
            PipelineAction::ReadFactor {
                action_id: action_id(),
                topic_id: secret_topic.topic_id.clone(),
                variable_name: "factor_val".into(),
                factor_id: factor_id(&secret_topic, "secret").into(),
                arithmetic: None,
                by: Some(by.clone()),
            },
            PipelineAction::ReadFactors {
                action_id: action_id(),
                topic_id: secret_topic.topic_id.clone(),
                variable_name: "factors_val".into(),
                factor_id: factor_id(&secret_topic, "secret").into(),
                by: Some(by.clone()),
            },
            PipelineAction::Exists {
                action_id: action_id(),
                topic_id: secret_topic.topic_id.clone(),
                variable_name: "exists_val".into(),
                by: Some(by),
            },
            PipelineAction::InsertRow {
                action_id: action_id(),
                topic_id: audit.topic_id.clone(),
                accumulate_mode: AccumulateMode::Standard,
                mapping: vec![
                    MappingFactor {
                        source: Some(Parameter::topic_factor(
                            req_topic.topic_id.clone(),
                            factor_id(&req_topic, "key"),
                        )),
                        factor_id: factor_id(&audit, "key").into(),
                        arithmetic: None,
                    },
                    MappingFactor {
                        source: Some(Parameter::Variable {
                            conditional: false,
                            on: None,
                            variable_name: Some("row_val".into()),
                            factor_name: Some("secret".into()),
                        }),
                        factor_id: factor_id(&audit, "secret").into(),
                        arithmetic: None,
                    },
                    MappingFactor {
                        source: Some(var("exists_val")),
                        factor_id: factor_id(&audit, "exists_values").into(),
                        arithmetic: None,
                    },
                ],
            },
        ],
    );
    create_pipeline(&decrypt_harness, pipeline).await;
    let mut row = Row::new();
    row.insert("key".to_string(), Value::String("s1".into()));
    decrypt_harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "secret_req",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = decrypt_harness.sink.logs().last().cloned().unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Done), "{log:?}");
    let actions = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions;
    assert_eq!(
        actions[0].touched.as_ref().unwrap()["data"][0]["secret"],
        "top-secret"
    );
    assert_eq!(
        actions[1].touched.as_ref().unwrap()["data"][0]["secret"],
        "top-secret"
    );
    assert_eq!(actions[2].touched.as_ref().unwrap()["data"], "top-secret");
    assert_eq!(
        actions[3].touched.as_ref().unwrap()["data"][0],
        "top-secret"
    );
    let audit_schema = decrypt_harness
        .topics
        .schema_by_id(&audit.topic_id)
        .await
        .unwrap()
        .unwrap();
    let audit_service = TopicDataService::with_storage(
        audit_schema,
        decrypt_harness.data.clone(),
        None,
        decrypt_harness.context.clone(),
    );
    let rows = audit_service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(
        rows[0].get("secret"),
        Some(&Value::String("top-secret".into()))
    );
    assert_eq!(rows[0].get("exists_values"), Some(&Value::Bool(true)));
    let _ = (&mut secret_topic, &mut req_topic, &mut audit);

    // Decrypt disabled leaves encrypted value visible in touched.
    let plain_harness = setup().await;
    let secret_topic_plain = create_topic(
        &plain_harness,
        topic(
            "secret_plain",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text), {
                let mut f = factor("secret", FactorType::Text);
                f.encrypt = Some(FactorEncryptMethod::Aes256Pkcs5Padding);
                f
            }],
        ),
    )
    .await;
    insert_via_engine(
        &plain_harness,
        "secret_plain",
        &[
            ("key", Value::String("s1".into())),
            ("secret", Value::String("top-secret".into())),
        ],
    )
    .await;
    let req_plain = create_topic(
        &plain_harness,
        topic(
            "secret_plain_req",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let by_plain = by_column_equals_trigger(&secret_topic_plain, "key", &req_plain, "key");
    create_pipeline(
        &plain_harness,
        pipeline_with_actions(
            &req_plain.topic_id,
            "plain-read",
            vec![PipelineAction::ReadFactor {
                action_id: action_id(),
                topic_id: secret_topic_plain.topic_id.clone(),
                variable_name: "v".into(),
                factor_id: factor_id(&secret_topic_plain, "secret").into(),
                arithmetic: None,
                by: Some(by_plain),
            }],
        ),
    )
    .await;
    let mut row = Row::new();
    row.insert("key".to_string(), Value::String("s1".into()));
    plain_harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "secret_plain_req",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = plain_harness.sink.logs().last().cloned().unwrap();
    let touched = log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0]
        .touched
        .as_ref()
        .unwrap()["data"]
        .as_str()
        .unwrap();
    assert!(touched.starts_with("{AES}"));
}

struct CaptureWriter {
    calls: Mutex<Vec<ExternalWriterParams>>,
}

impl CaptureWriter {
    fn new() -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl ExternalWriter for CaptureWriter {
    async fn run(&self, params: ExternalWriterParams) -> Result<bool, KernelError> {
        self.calls.lock().unwrap().push(params);
        Ok(true)
    }
}

struct SlowWriter;

#[async_trait]
impl ExternalWriter for SlowWriter {
    async fn run(&self, _params: ExternalWriterParams) -> Result<bool, KernelError> {
        tokio::time::sleep(Duration::from_secs(2)).await;
        Ok(true)
    }
}

struct FailingWriter;

#[async_trait]
impl ExternalWriter for FailingWriter {
    async fn run(&self, _params: ExternalWriterParams) -> Result<bool, KernelError> {
        Err(KernelError::writer("boom"))
    }
}

struct TestWriterFactory {
    created: Mutex<Vec<Arc<CaptureWriter>>>,
}

impl TestWriterFactory {
    fn new() -> Self {
        Self {
            created: Mutex::new(Vec::new()),
        }
    }
}

impl ExternalWriterFactory for TestWriterFactory {
    fn writer_type(&self) -> &'static str {
        "capture"
    }
    fn create(
        &self,
        _config: &ExternalWriterConfig,
    ) -> Result<Arc<dyn ExternalWriter>, KernelError> {
        let writer = Arc::new(CaptureWriter::new());
        self.created.lock().unwrap().push(writer.clone());
        Ok(writer)
    }
}

#[tokio::test]
async fn external_writer_registry_params_failures_and_timeout() {
    let harness = setup().await;
    let factory = Arc::new(TestWriterFactory::new());
    harness.writers.register_factory(factory.clone());
    let config = ExternalWriterConfig {
        writer_type: "capture".into(),
        ..ExternalWriterConfig::default()
    };
    let created = harness.writers.create_writer("capture", &config).unwrap();
    assert!(factory.created.lock().unwrap().len() == 1);
    assert!(harness.writers.create_writer("missing", &config).is_err());
    let params = ExternalWriterParams {
        event_code: Some("direct".into()),
        current_data: Some(Row::new()),
        ..ExternalWriterParams::default()
    };
    created.run(params).await.unwrap();
    assert_eq!(
        factory.created.lock().unwrap()[0]
            .calls
            .lock()
            .unwrap()
            .len(),
        1
    );

    let writer = Arc::new(CaptureWriter::new());
    let record = ExternalWriterRecord {
        writer_id: "writer-rec".into(),
        writer_code: "capture".into(),
        writer_type: "capture".into(),
        pat: Some("pat-1".into()),
        url: Some("http://example".into()),
        tenant_id: None,
        options: Row::new(),
    };
    assert!(!harness.writers.has_writer(&"writer-rec".into()));
    harness.writers.register_record(&record, writer.clone());
    assert!(harness.writers.has_writer(&"writer-rec".into()));
    let registered = harness.writers.find_writer(&"writer-rec".into()).unwrap();
    assert_eq!(registered.pat.as_deref(), Some("pat-1"));
    assert_eq!(registered.url.as_deref(), Some("http://example"));

    let source = create_topic(
        &harness,
        topic(
            "writer_source",
            TopicType::Distinct,
            vec![factor("name", FactorType::Text)],
        ),
    )
    .await;
    let pipeline = pipeline_with_actions(
        &source.topic_id,
        "external",
        vec![PipelineAction::WriteToExternal {
            action_id: action_id(),
            external_writer_id: "writer-rec".into(),
            event_code: Some("evt".into()),
        }],
    );
    create_pipeline(&harness, pipeline).await;
    let mut row = Row::new();
    row.insert("name".to_string(), Value::String("n".into()));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "writer_source",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let call = writer.calls.lock().unwrap()[0].clone();
    assert_eq!(call.event_code.as_deref(), Some("evt"));
    assert_eq!(call.pat.as_deref(), Some("pat-1"));
    assert_eq!(call.url.as_deref(), Some("http://example"));
    assert!(call.current_data.is_some());
    assert!(call.previous_data.is_none());
    assert!(call.variables.is_some());

    // Merge trigger passes previous_data.
    let merge_source = create_topic(
        &harness,
        topic(
            "writer_merge",
            TopicType::Distinct,
            vec![factor("name", FactorType::Text)],
        ),
    )
    .await;
    let mut merge_pipeline = pipeline_with_actions(
        &merge_source.topic_id,
        "external-merge",
        vec![PipelineAction::WriteToExternal {
            action_id: action_id(),
            external_writer_id: "writer-rec".into(),
            event_code: Some("merge-evt".into()),
        }],
    );
    merge_pipeline.trigger_type = Some(PipelineTriggerType::Merge);
    create_pipeline(&harness, merge_pipeline).await;
    let id = insert_via_engine(
        &harness,
        "writer_merge",
        &[("name", Value::String("a".into()))],
    )
    .await;
    let mut merge_row = Row::new();
    merge_row.insert("id_".to_string(), Value::Int(id));
    merge_row.insert("name".to_string(), Value::String("b".into()));
    harness
        .engine
        .trigger(TriggerRequest::by_id(
            merge_source.topic_id.clone(),
            PipelineTriggerType::Merge,
            merge_row,
            "tenant-1",
        ))
        .await
        .unwrap();
    {
        let calls = writer.calls.lock().unwrap();
        let merge_call = calls.last().unwrap();
        assert!(merge_call.previous_data.is_some());
        assert!(merge_call.current_data.is_some());
    }

    // Writer errors surface as action log error.
    harness
        .writers
        .register_writer("failing", Arc::new(FailingWriter));
    let fail_source = create_topic(
        &harness,
        topic(
            "writer_fail_source",
            TopicType::Distinct,
            vec![factor("name", FactorType::Text)],
        ),
    )
    .await;
    let mut failing_pipeline = pipeline_with_actions(
        &fail_source.topic_id,
        "failing-writer",
        vec![PipelineAction::WriteToExternal {
            action_id: action_id(),
            external_writer_id: "failing".into(),
            event_code: None,
        }],
    );
    failing_pipeline.trigger_type = Some(PipelineTriggerType::Insert);
    create_pipeline(&harness, failing_pipeline).await;
    let before = harness.sink.logs().len();
    let mut row = Row::new();
    row.insert("name".to_string(), Value::String("f".into()));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "writer_fail_source",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    assert_eq!(
        harness.sink.logs().into_iter().nth(before).unwrap().status,
        Some(MonitorLogStatus::Error)
    );

    // Timeout.
    let timeout_harness = setup_with_config(KernelConfig {
        standard_writer_timeout_secs: 1,
        ..KernelConfig::default()
    })
    .await;
    timeout_harness
        .writers
        .register_writer("slow", Arc::new(SlowWriter));
    let timeout_source = create_topic(
        &timeout_harness,
        topic(
            "timeout_source",
            TopicType::Distinct,
            vec![factor("name", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &timeout_harness,
        pipeline_with_actions(
            &timeout_source.topic_id,
            "timeout",
            vec![PipelineAction::WriteToExternal {
                action_id: action_id(),
                external_writer_id: "slow".into(),
                event_code: None,
            }],
        ),
    )
    .await;
    let mut row = Row::new();
    row.insert("name".to_string(), Value::String("t".into()));
    let started = std::time::Instant::now();
    timeout_harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "timeout_source",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = timeout_harness.sink.logs().last().cloned().unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let error = log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0]
        .error
        .as_ref()
        .unwrap();
    assert!(error.contains("timed out"), "{error}");
    assert!(started.elapsed() < Duration::from_millis(1900));
}

#[tokio::test]
async fn read_errors_find_by_touched_and_children_trigger_details() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "read_target",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    for (key, amount) in [("dup", 10), ("dup", 20), ("dup", 10), ("single", 5)] {
        insert_via_engine(
            &harness,
            "read_target",
            &[
                ("key", Value::String(key.into())),
                ("amount", Value::Decimal(BigDecimal::from(amount))),
            ],
        )
        .await;
    }
    let request = create_topic(
        &harness,
        topic(
            "read_req",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let by = by_column_equals_trigger(&source, "key", &request, "key");
    let read_row = create_pipeline(
        &harness,
        pipeline_with_actions(
            &request.topic_id,
            "read-row",
            vec![PipelineAction::ReadRow {
                action_id: action_id(),
                topic_id: source.topic_id.clone(),
                variable_name: "row".into(),
                by: Some(by.clone()),
            }],
        ),
    )
    .await;
    // Missing row error.
    let mut row = Row::new();
    row.insert("key".into(), Value::String("missing".into()));
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name("read_req", row, "tenant-1"))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    assert!(action.error.as_deref().unwrap().contains("Data not found"));
    assert!(action.find_by.is_some());
    assert!(action.touched.is_none());

    // Multiple rows error.
    let mut row = Row::new();
    row.insert("key".into(), Value::String("dup".into()));
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "read_req",
            row.clone(),
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    assert!(action.error.as_deref().unwrap().contains("Too many data"));
    assert!(action.find_by.is_some());

    // Single row touched/findBy.
    let single_by = joint(vec![condition(
        Parameter::topic_factor(source.topic_id.clone(), factor_id(&source, "key")),
        ParameterExpressionOperator::Equals,
        Some(Parameter::constant("single")),
    )]);
    let read_single = create_pipeline(
        &harness,
        pipeline_with_actions(
            &request.topic_id,
            "read-single",
            vec![PipelineAction::ReadRow {
                action_id: action_id(),
                topic_id: source.topic_id.clone(),
                variable_name: "row".into(),
                by: Some(single_by),
            }],
        ),
    )
    .await;
    harness
        .pipelines
        .update_enablement(&read_row.pipeline_id, false, &harness.context)
        .await
        .unwrap();
    let mut row = Row::new();
    row.insert("key".into(), Value::String("single".into()));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name("read_req", row, "tenant-1"))
        .await
        .unwrap();
    let log = harness
        .sink
        .logs()
        .iter()
        .rev()
        .find(|log| log.pipeline_id.as_ref() == Some(&read_single.pipeline_id))
        .unwrap()
        .clone();
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    assert_eq!(action.status, Some(MonitorLogStatus::Done));
    assert_eq!(
        action.touched.as_ref().unwrap()["data"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(action.touched.as_ref().unwrap()["data"][0]["amount"], 5);
    assert!(action.find_by.is_some());
    harness
        .pipelines
        .update_enablement(&read_single.pipeline_id, false, &harness.context)
        .await
        .unwrap();

    // ReadFactors touched/findBy with all rows (non-distinct flag).
    let factors_pipeline = create_pipeline(
        &harness,
        pipeline_with_actions(
            &request.topic_id,
            "read-factors",
            vec![PipelineAction::ReadFactors {
                action_id: action_id(),
                topic_id: source.topic_id.clone(),
                variable_name: "amounts".into(),
                factor_id: factor_id(&source, "amount").into(),
                by: Some(by),
            }],
        ),
    )
    .await;
    let before = harness.sink.logs().len();
    let mut row = Row::new();
    row.insert("key".into(), Value::String("dup".into()));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name("read_req", row, "tenant-1"))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    assert_eq!(action.status, Some(MonitorLogStatus::Done));
    assert_eq!(
        action.touched.as_ref().unwrap(),
        &serde_json::json!({"data": [10, 20, 10]})
    );
    assert!(action.find_by.is_some());
    harness
        .pipelines
        .update_enablement(&factors_pipeline.pipeline_id, false, &harness.context)
        .await
        .unwrap();

    // Cascade trigger details: Insert/Merge/Delete child pipelines on target topic.
    let target = create_topic(
        &harness,
        topic(
            "cascade_target",
            TopicType::Aggregate,
            vec![
                factor("key", FactorType::Text),
                factor("total", FactorType::Number),
            ],
        ),
    )
    .await;
    let child_out = create_topic(
        &harness,
        topic(
            "cascade_child_out",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("action_type", FactorType::Text),
            ],
        ),
    )
    .await;
    let child_insert = create_pipeline(
        &harness,
        Pipeline {
            topic_id: target.topic_id.clone(),
            name: "child-insert".into(),
            trigger_type: Some(PipelineTriggerType::Insert),
            enabled: Some(true),
            stages: vec![PipelineStage {
                name: "s".into(),
                units: vec![PipelineUnit {
                    name: "u".into(),
                    actions: vec![PipelineAction::InsertRow {
                        action_id: action_id(),
                        topic_id: child_out.topic_id.clone(),
                        accumulate_mode: AccumulateMode::Standard,
                        mapping: vec![
                            MappingFactor {
                                source: Some(Parameter::topic_factor(
                                    target.topic_id.clone(),
                                    factor_id(&target, "key"),
                                )),
                                factor_id: factor_id(&child_out, "key").into(),
                                arithmetic: None,
                            },
                            MappingFactor {
                                source: Some(Parameter::constant("insert")),
                                factor_id: factor_id(&child_out, "action_type").into(),
                                arithmetic: None,
                            },
                        ],
                    }],
                    ..PipelineUnit::default()
                }],
                ..PipelineStage::default()
            }],
            ..Pipeline::default()
        },
    )
    .await;
    let child_merge = create_pipeline(
        &harness,
        Pipeline {
            topic_id: target.topic_id.clone(),
            name: "child-merge".into(),
            trigger_type: Some(PipelineTriggerType::Merge),
            enabled: Some(true),
            stages: vec![PipelineStage {
                name: "s".into(),
                units: vec![PipelineUnit {
                    name: "u".into(),
                    actions: vec![PipelineAction::InsertRow {
                        action_id: action_id(),
                        topic_id: child_out.topic_id.clone(),
                        accumulate_mode: AccumulateMode::Standard,
                        mapping: vec![
                            MappingFactor {
                                source: Some(Parameter::topic_factor(
                                    target.topic_id.clone(),
                                    factor_id(&target, "key"),
                                )),
                                factor_id: factor_id(&child_out, "key").into(),
                                arithmetic: None,
                            },
                            MappingFactor {
                                source: Some(Parameter::constant("merge")),
                                factor_id: factor_id(&child_out, "action_type").into(),
                                arithmetic: None,
                            },
                        ],
                    }],
                    ..PipelineUnit::default()
                }],
                ..PipelineStage::default()
            }],
            ..Pipeline::default()
        },
    )
    .await;
    let child_delete = create_pipeline(
        &harness,
        Pipeline {
            topic_id: target.topic_id.clone(),
            name: "child-delete".into(),
            trigger_type: Some(PipelineTriggerType::Delete),
            enabled: Some(true),
            stages: vec![PipelineStage {
                name: "s".into(),
                units: vec![PipelineUnit {
                    name: "u".into(),
                    actions: vec![PipelineAction::InsertRow {
                        action_id: action_id(),
                        topic_id: child_out.topic_id.clone(),
                        accumulate_mode: AccumulateMode::Standard,
                        mapping: vec![
                            MappingFactor {
                                source: Some(Parameter::constant("{&old.key}")),
                                factor_id: factor_id(&child_out, "key").into(),
                                arithmetic: None,
                            },
                            MappingFactor {
                                source: Some(Parameter::constant("delete")),
                                factor_id: factor_id(&child_out, "action_type").into(),
                                arithmetic: None,
                            },
                        ],
                    }],
                    ..PipelineUnit::default()
                }],
                ..PipelineStage::default()
            }],
            ..Pipeline::default()
        },
    )
    .await;

    let cascade_req = create_topic(
        &harness,
        topic(
            "cascade_req",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let cascade_by = by_column_equals_trigger(&target, "key", &cascade_req, "key");
    let mut iom_pipeline = pipeline_with_actions(
        &cascade_req.topic_id,
        "cascade-iom",
        vec![PipelineAction::InsertOrMergeRow {
            action_id: action_id(),
            topic_id: target.topic_id.clone(),
            by: Some(cascade_by.clone()),
            accumulate_mode: AccumulateMode::Standard,
            mapping: vec![
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        cascade_req.topic_id.clone(),
                        factor_id(&cascade_req, "key"),
                    )),
                    factor_id: factor_id(&target, "key").into(),
                    arithmetic: None,
                },
                MappingFactor {
                    source: Some(Parameter::topic_factor(
                        cascade_req.topic_id.clone(),
                        factor_id(&cascade_req, "amount"),
                    )),
                    factor_id: factor_id(&target, "total").into(),
                    arithmetic: Some(AggregateArithmetic::Sum),
                },
            ],
        }],
    );
    iom_pipeline.trigger_type = Some(PipelineTriggerType::Insert);
    let iom_pipeline = create_pipeline(&harness, iom_pipeline).await;

    let mut row = Row::new();
    row.insert("key".into(), Value::String("c".into()));
    row.insert("amount".into(), Value::Decimal(BigDecimal::from(10)));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "cascade_req",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let parent_log = harness
        .sink
        .logs()
        .into_iter()
        .rev()
        .find(|log| log.pipeline_id.as_ref() == Some(&iom_pipeline.pipeline_id))
        .unwrap();
    assert_eq!(parent_log.status, Some(MonitorLogStatus::Done));
    let action = &parent_log.stages.as_ref().unwrap()[0]
        .units
        .as_ref()
        .unwrap()[0]
        .actions[0];
    assert_eq!(action.insert_count, 1);
    assert!(action.find_by.is_some());
    assert!(action.touched.is_some());
    let rows = read_topic_rows(&harness, &child_out).await;
    assert!(
        rows.iter()
            .any(|row| row.get("key") == Some(&Value::String("c".into()))
                && row.get("action_type") == Some(&Value::String("insert".into())))
    );

    // Second trigger updates -> merge child.
    let mut row = Row::new();
    row.insert("key".into(), Value::String("c".into()));
    row.insert("amount".into(), Value::Decimal(BigDecimal::from(5)));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "cascade_req",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let parent_log = harness
        .sink
        .logs()
        .into_iter()
        .rev()
        .find(|log| log.pipeline_id.as_ref() == Some(&iom_pipeline.pipeline_id))
        .unwrap();
    let action = &parent_log.stages.as_ref().unwrap()[0]
        .units
        .as_ref()
        .unwrap()[0]
        .actions[0];
    assert_eq!(action.update_count, 1);
    assert!(action.touched.is_some());
    let rows = read_topic_rows(&harness, &child_out).await;
    assert!(
        rows.iter()
            .any(|row| row.get("action_type") == Some(&Value::String("merge".into())))
    );

    // MergeRow and WriteFactor also emit merge child triggers and log touched/findBy.
    harness
        .pipelines
        .update_enablement(&iom_pipeline.pipeline_id, false, &harness.context)
        .await
        .unwrap();
    let merge_row_pipeline = create_pipeline(
        &harness,
        pipeline_with_actions(
            &cascade_req.topic_id,
            "cascade-merge-row",
            vec![PipelineAction::MergeRow {
                action_id: action_id(),
                topic_id: target.topic_id.clone(),
                by: Some(cascade_by.clone()),
                accumulate_mode: AccumulateMode::Standard,
                mapping: vec![MappingFactor {
                    source: Some(Parameter::constant("99")),
                    factor_id: factor_id(&target, "total").into(),
                    arithmetic: None,
                }],
            }],
        ),
    )
    .await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("c".into()));
    row.insert("amount".into(), Value::Decimal(BigDecimal::from(1)));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "cascade_req",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let parent_log = harness
        .sink
        .logs()
        .into_iter()
        .rev()
        .find(|log| log.pipeline_id.as_ref() == Some(&merge_row_pipeline.pipeline_id))
        .unwrap();
    let action = &parent_log.stages.as_ref().unwrap()[0]
        .units
        .as_ref()
        .unwrap()[0]
        .actions[0];
    assert_eq!(action.update_count, 1);
    assert!(action.find_by.is_some());
    assert!(action.touched.is_some());
    harness
        .pipelines
        .update_enablement(&merge_row_pipeline.pipeline_id, false, &harness.context)
        .await
        .unwrap();

    let write_factor_pipeline = create_pipeline(
        &harness,
        pipeline_with_actions(
            &cascade_req.topic_id,
            "cascade-write-factor",
            vec![PipelineAction::WriteFactor {
                action_id: action_id(),
                topic_id: target.topic_id.clone(),
                factor_id: factor_id(&target, "total").into(),
                source: Some(Parameter::constant("77")),
                arithmetic: None,
                by: Some(cascade_by.clone()),
                accumulate_mode: AccumulateMode::Standard,
            }],
        ),
    )
    .await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("c".into()));
    row.insert("amount".into(), Value::Decimal(BigDecimal::from(1)));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "cascade_req",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let parent_log = harness
        .sink
        .logs()
        .into_iter()
        .rev()
        .find(|log| log.pipeline_id.as_ref() == Some(&write_factor_pipeline.pipeline_id))
        .unwrap();
    let action = &parent_log.stages.as_ref().unwrap()[0]
        .units
        .as_ref()
        .unwrap()[0]
        .actions[0];
    assert_eq!(action.update_count, 1);
    assert!(action.find_by.is_some());
    assert!(action.touched.is_some());
    harness
        .pipelines
        .update_enablement(&write_factor_pipeline.pipeline_id, false, &harness.context)
        .await
        .unwrap();

    // DeleteRow emits delete trigger and logs touched/findBy/delete_count.
    let delete_pipeline = create_pipeline(
        &harness,
        pipeline_with_actions(
            &cascade_req.topic_id,
            "cascade-delete-row",
            vec![PipelineAction::DeleteRow {
                action_id: action_id(),
                topic_id: target.topic_id.clone(),
                by: Some(cascade_by.clone()),
            }],
        ),
    )
    .await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("c".into()));
    row.insert("amount".into(), Value::Decimal(BigDecimal::from(1)));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "cascade_req",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let parent_log = harness
        .sink
        .logs()
        .into_iter()
        .rev()
        .find(|log| log.pipeline_id.as_ref() == Some(&delete_pipeline.pipeline_id))
        .unwrap();
    let action = &parent_log.stages.as_ref().unwrap()[0]
        .units
        .as_ref()
        .unwrap()[0]
        .actions[0];
    assert_eq!(action.delete_count, 1);
    assert!(action.find_by.is_some());
    assert!(action.touched.is_some());
    let rows = read_topic_rows(&harness, &child_out).await;
    assert!(
        rows.iter()
            .any(|row| row.get("key") == Some(&Value::String("c".into()))
                && row.get("action_type") == Some(&Value::String("delete".into())))
    );
    let _ = (child_insert, child_merge, child_delete);
}

async fn read_topic_rows(harness: &Harness, topic: &Topic) -> Vec<Row> {
    let schema = harness
        .topics
        .schema_by_id(&topic.topic_id)
        .await
        .unwrap()
        .unwrap();
    let service =
        TopicDataService::with_storage(schema, harness.data.clone(), None, harness.context.clone());
    service.find(&Criteria::empty()).await.unwrap()
}

#[tokio::test]
async fn delete_rows_emit_delete_trigger_details() {
    let harness = setup().await;
    let target = create_topic(
        &harness,
        topic(
            "delete_rows_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    for _ in 0..2 {
        insert_via_engine(
            &harness,
            "delete_rows_target",
            &[("key", Value::String("e".into()))],
        )
        .await;
    }
    let request = create_topic(
        &harness,
        topic(
            "delete_rows_req",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let audit = create_topic(
        &harness,
        topic(
            "delete_rows_audit",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("action_type", FactorType::Text),
            ],
        ),
    )
    .await;
    let child = create_pipeline(
        &harness,
        Pipeline {
            topic_id: target.topic_id.clone(),
            name: "delete-child".into(),
            trigger_type: Some(PipelineTriggerType::Delete),
            enabled: Some(true),
            stages: vec![PipelineStage {
                name: "s".into(),
                units: vec![PipelineUnit {
                    name: "u".into(),
                    actions: vec![PipelineAction::InsertRow {
                        action_id: action_id(),
                        topic_id: audit.topic_id.clone(),
                        accumulate_mode: AccumulateMode::Standard,
                        mapping: vec![
                            MappingFactor {
                                source: Some(Parameter::constant("{&old.key}")),
                                factor_id: factor_id(&audit, "key").into(),
                                arithmetic: None,
                            },
                            MappingFactor {
                                source: Some(Parameter::constant("delete")),
                                factor_id: factor_id(&audit, "action_type").into(),
                                arithmetic: None,
                            },
                        ],
                    }],
                    ..PipelineUnit::default()
                }],
                ..PipelineStage::default()
            }],
            ..Pipeline::default()
        },
    )
    .await;
    let parent = create_pipeline(
        &harness,
        pipeline_with_actions(
            &request.topic_id,
            "delete-rows-parent",
            vec![PipelineAction::DeleteRows {
                action_id: action_id(),
                topic_id: target.topic_id.clone(),
                by: Some(by_column_equals_trigger(&target, "key", &request, "key")),
            }],
        ),
    )
    .await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("e".into()));
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "delete_rows_req",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let logs = harness.sink.logs();
    let parent_log = logs
        .iter()
        .rev()
        .find(|log| log.pipeline_id.as_ref() == Some(&parent.pipeline_id))
        .unwrap();
    let action = &parent_log.stages.as_ref().unwrap()[0]
        .units
        .as_ref()
        .unwrap()[0]
        .actions[0];
    assert_eq!(action.delete_count, 2);
    assert_eq!(
        action.touched.as_ref().unwrap()["data"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(action.find_by.is_some());
    let audit_rows = read_topic_rows(&harness, &audit).await;
    assert_eq!(audit_rows.len(), 2);
    assert!(
        audit_rows
            .iter()
            .all(|row| row.get("key") == Some(&Value::String("e".into()))
                && row.get("action_type") == Some(&Value::String("delete".into())))
    );
    let child_logs = logs
        .iter()
        .filter(|log| log.pipeline_id.as_ref() == Some(&child.pipeline_id))
        .count();
    assert_eq!(child_logs, 2);
    assert!(logs.len() >= before + 3);
}

#[tokio::test]
async fn insert_or_merge_and_merge_row_error_on_multiple_matches() {
    let harness = setup().await;
    let target = create_topic(
        &harness,
        topic(
            "multi_target",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("total", FactorType::Number),
            ],
        ),
    )
    .await;
    for total in [1, 2] {
        insert_via_engine(
            &harness,
            "multi_target",
            &[
                ("key", Value::String("dup".into())),
                ("total", Value::Decimal(BigDecimal::from(total))),
            ],
        )
        .await;
    }
    let request = create_topic(
        &harness,
        topic(
            "multi_req",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let by = by_column_equals_trigger(&target, "key", &request, "key");
    let iom = create_pipeline(
        &harness,
        pipeline_with_actions(
            &request.topic_id,
            "iom-multi",
            vec![PipelineAction::InsertOrMergeRow {
                action_id: action_id(),
                topic_id: target.topic_id.clone(),
                by: Some(by.clone()),
                accumulate_mode: AccumulateMode::Standard,
                mapping: vec![MappingFactor {
                    source: Some(Parameter::constant("3")),
                    factor_id: factor_id(&target, "total").into(),
                    arithmetic: None,
                }],
            }],
        ),
    )
    .await;
    let mut row = Row::new();
    row.insert("key".into(), Value::String("dup".into()));
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "multi_req",
            row.clone(),
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    assert_eq!(action.status, Some(MonitorLogStatus::Error));
    assert!(action.error.as_deref().unwrap().contains("Too many data"));
    harness
        .pipelines
        .update_enablement(&iom.pipeline_id, false, &harness.context)
        .await
        .unwrap();

    let merge = create_pipeline(
        &harness,
        pipeline_with_actions(
            &request.topic_id,
            "merge-multi",
            vec![PipelineAction::MergeRow {
                action_id: action_id(),
                topic_id: target.topic_id.clone(),
                by: Some(by),
                accumulate_mode: AccumulateMode::Standard,
                mapping: vec![MappingFactor {
                    source: Some(Parameter::constant("4")),
                    factor_id: factor_id(&target, "total").into(),
                    arithmetic: None,
                }],
            }],
        ),
    )
    .await;
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name("multi_req", row, "tenant-1"))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    assert_eq!(action.status, Some(MonitorLogStatus::Error));
    assert!(action.error.as_deref().unwrap().contains("Too many data"));
    let _ = merge;
}
