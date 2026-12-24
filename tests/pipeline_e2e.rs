use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bigdecimal::BigDecimal;
use chrono::NaiveDate;
use serde_json::Value as JsonValue;
use std::str::FromStr;

use ng::backend::memory::MemoryStorage;
use ng::data::{
    DataContext, FixedClock, IdGenerator, PipelineService, Principal, SequenceIdGenerator,
    StaticStorageResolver, TopicService, metadata_schema,
};
use ng::kernel::{
    Engine, ExternalWriter, ExternalWriterParams, ExternalWriterRegistry, KernelConfig,
    KernelError, KernelRuntime, MonitorLogSink, TriggerRequest,
};
use ng::model::{
    AccumulateMode, Factor, FactorType, MappingFactor, MonitorLogStatus, Page, Parameter, Pipeline,
    PipelineAction, PipelineMonitorLog, PipelineStage, PipelineTriggerType, PipelineUnit, Row,
    TenantId, Topic, TopicKind, TopicType, Value, row_to_json,
};
use ng::storage::{
    Criteria, PageRequest, SchemaChange, Storage, StorageCapabilities, StorageError, StorageOps,
    StorageSession,
};

struct RecordingSink {
    logs: Mutex<Vec<PipelineMonitorLog>>,
}

impl RecordingSink {
    fn new() -> Self {
        Self {
            logs: Mutex::new(Vec::new()),
        }
    }

    fn logs(&self) -> Vec<PipelineMonitorLog> {
        self.logs.lock().unwrap().clone()
    }
}

#[async_trait]
impl MonitorLogSink for RecordingSink {
    async fn emit(
        &self,
        log: PipelineMonitorLog,
        _tenant_id: &TenantId,
    ) -> Result<(), KernelError> {
        self.logs.lock().unwrap().push(log);
        Ok(())
    }
}

struct Harness {
    data_storage: Arc<dyn Storage>,
    context: DataContext,
    topics: Arc<TopicService>,
    pipelines: Arc<PipelineService>,
    runtime: Arc<KernelRuntime>,
    writers: Arc<ExternalWriterRegistry>,
    sink: Arc<RecordingSink>,
    engine: Engine,
}

async fn setup() -> Harness {
    setup_with_config(KernelConfig::default()).await
}

async fn setup_with_config(config: KernelConfig) -> Harness {
    setup_with_storage(Arc::new(MemoryStorage::new()), config).await
}

async fn setup_with_storage(data_storage: Arc<dyn Storage>, config: KernelConfig) -> Harness {
    let metadata = Arc::new(MemoryStorage::new());
    for spec in metadata_schema::metadata_table_specs() {
        metadata
            .apply_schema(&SchemaChange::create_table(spec))
            .await
            .unwrap();
    }
    let resolver = Arc::new(StaticStorageResolver::new());
    resolver.insert("ds1", data_storage.clone(), None);
    let context = DataContext::new(Principal::new("tenant-1"))
        .with_ids(Arc::new(SequenceIdGenerator::new(1000)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));
    let topic_service = Arc::new(TopicService::new(metadata.clone(), resolver.clone()));
    let pipeline_service = Arc::new(PipelineService::new(metadata.clone()));
    let writers = Arc::new(ExternalWriterRegistry::new());
    let runtime = Arc::new(KernelRuntime::new(
        topic_service.clone(),
        pipeline_service.clone(),
        resolver.clone(),
        writers.clone(),
        config,
    ));
    let sink = Arc::new(RecordingSink::new());
    let engine = Engine::with_monitor_sink(runtime.clone(), context.clone(), sink.clone());
    Harness {
        data_storage,
        context,
        topics: topic_service,
        pipelines: pipeline_service,
        runtime,
        writers,
        sink,
        engine,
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

#[tokio::test]
async fn trigger_insert_runs_pipeline_and_inserts_target_row() {
    let harness = setup().await;
    let mut orders = topic(
        "orders",
        TopicType::Distinct,
        vec![
            factor("order_no", FactorType::Text),
            factor("amount", FactorType::Number),
            factor("status", FactorType::Text),
        ],
    );
    orders = harness
        .topics
        .create(&mut orders, &harness.context)
        .await
        .unwrap();
    let mut summary = topic(
        "order_summary",
        TopicType::Distinct,
        vec![
            factor("order_no", FactorType::Text),
            factor("total", FactorType::Number),
        ],
    );
    summary = harness
        .topics
        .create(&mut summary, &harness.context)
        .await
        .unwrap();

    let mut pipeline = Pipeline {
        topic_id: orders.topic_id.clone(),
        name: "orders-to-summary".to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "main".to_string(),
            units: vec![PipelineUnit {
                name: "copy-row".to_string(),
                actions: vec![PipelineAction::InsertRow {
                    action_id: Default::default(),
                    topic_id: summary.topic_id.clone(),
                    accumulate_mode: AccumulateMode::Standard,
                    mapping: vec![
                        MappingFactor {
                            source: Some(Parameter::topic_factor(
                                orders.topic_id.clone(),
                                factor_id(&orders, "order_no"),
                            )),
                            factor_id: factor_id(&summary, "order_no").into(),
                            arithmetic: None,
                        },
                        MappingFactor {
                            source: Some(Parameter::topic_factor(
                                orders.topic_id.clone(),
                                factor_id(&orders, "amount"),
                            )),
                            factor_id: factor_id(&summary, "total").into(),
                            arithmetic: None,
                        },
                    ],
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    };
    harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap();

    let mut trigger_row = Row::new();
    trigger_row.insert("order_no".to_string(), Value::String("A-1".to_string()));
    trigger_row.insert(
        "amount".to_string(),
        Value::Decimal(BigDecimal::from_str("10.50").unwrap()),
    );
    trigger_row.insert("status".to_string(), Value::String("paid".to_string()));

    let outcome = harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "orders",
            trigger_row.clone(),
            "tenant-1",
        ))
        .await
        .unwrap();
    assert!(outcome.internal_data_id > 0);
    assert!(!outcome.trace_id.is_empty());

    let logs = harness.sink.logs();
    assert_eq!(logs.len(), 1);
    let log = &logs[0];
    assert_eq!(log.status, Some(MonitorLogStatus::Done));
    assert_eq!(log.prerequisite, Some(true));
    let stages = log.stages.as_ref().unwrap();
    assert_eq!(stages.len(), 1);
    let units = stages[0].units.as_ref().unwrap();
    assert_eq!(units.len(), 1);
    let actions = &units[0].actions;
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0].insert_count, 1);
    assert_eq!(actions[0].status, Some(MonitorLogStatus::Done));
    assert_eq!(
        actions[0].touched,
        Some(serde_json::json!({
            "data": {
                "order_no": "A-1",
                "total": 10.5,
                "id_": actions[0].touched.as_ref().unwrap()["data"]["id_"],
                "tenant_id_": "tenant-1",
                "insert_time_": "2026-01-02T03:04:05",
                "update_time_": "2026-01-02T03:04:05",
            }
        }))
    );

    let summary_schema = harness
        .topics
        .schema_by_id(&summary.topic_id)
        .await
        .unwrap()
        .unwrap();
    let service = ng::data::TopicDataService::with_storage(
        summary_schema.clone(),
        harness.data_storage.clone(),
        None,
        harness.context.clone(),
    );
    let rows = service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].get("order_no"),
        Some(&Value::String("A-1".to_string()))
    );
    assert_eq!(
        rows[0].get("total"),
        Some(&Value::Decimal(BigDecimal::from_str("10.5").unwrap()))
    );
    assert_eq!(
        row_to_json(&rows[0])
            .get("tenant_id_")
            .and_then(JsonValue::as_str),
        Some("tenant-1")
    );

    let order_schema = harness
        .topics
        .schema_by_id(&orders.topic_id)
        .await
        .unwrap()
        .unwrap();
    let order_service = ng::data::TopicDataService::with_storage(
        order_schema,
        harness.data_storage.clone(),
        None,
        harness.context.clone(),
    );
    let order_rows = order_service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(order_rows.len(), 1);
    assert_eq!(
        order_rows[0].get("id_"),
        Some(&Value::Int(outcome.internal_data_id))
    );
}

#[tokio::test]
async fn topic_update_uses_optimistic_lock_and_alters_table() {
    let harness = setup().await;
    let mut topic = topic(
        "items",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    topic = harness
        .topics
        .create(&mut topic, &harness.context)
        .await
        .unwrap();
    let old_version = topic.version;
    topic.factors.push(factor("price", FactorType::Number));
    let updated = harness
        .topics
        .update(&mut topic, &harness.context)
        .await
        .unwrap();
    assert_eq!(updated.version, old_version + 1);
    let spec = harness
        .data_storage
        .describe_table(&ng::storage::TableRef::new("topic_items"))
        .await
        .unwrap()
        .unwrap();
    assert!(spec.column("price").is_some());

    let mut stale = updated.clone();
    stale.name = "renamed".to_string();
    stale.version = old_version;
    let error = harness
        .topics
        .update(&mut stale, &harness.context)
        .await
        .unwrap_err();
    assert!(matches!(error, ng::data::DataError::OptimisticLock { .. }));
}

#[tokio::test]
async fn deleting_topic_keeps_data_table() {
    let harness = setup().await;
    let mut topic = topic(
        "keepme",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    topic = harness
        .topics
        .create(&mut topic, &harness.context)
        .await
        .unwrap();
    let deleted = harness
        .topics
        .delete(&topic.topic_id, &harness.context)
        .await
        .unwrap();
    assert!(deleted.is_some());
    let spec = harness
        .data_storage
        .describe_table(&ng::storage::TableRef::new("topic_keepme"))
        .await
        .unwrap();
    assert!(spec.is_some());
}

#[allow(dead_code)]
fn _ensure_id_generator_trait(_: &dyn IdGenerator) {}

fn joint_and(filters: Vec<ng::model::ParameterCondition>) -> ng::model::ParameterJoint {
    ng::model::ParameterJoint {
        joint_type: ng::model::ParameterJointType::And,
        filters,
    }
}

fn expression(
    left: Parameter,
    operator: ng::model::ParameterExpressionOperator,
    right: Option<Parameter>,
) -> ng::model::ParameterCondition {
    ng::model::ParameterCondition::Expression(ng::model::ParameterExpression {
        left: Some(left),
        operator: Some(operator),
        right,
    })
}

async fn insert_topic_row(harness: &Harness, topic: &Topic, values: &[(&str, Value)]) {
    let schema = harness
        .topics
        .schema_by_id(&topic.topic_id)
        .await
        .unwrap()
        .unwrap();
    let service = ng::data::TopicDataService::with_storage(
        schema,
        harness.data_storage.clone(),
        None,
        harness.context.clone(),
    );
    let mut row = Row::new();
    for (key, value) in values {
        row.insert((*key).to_string(), value.clone());
    }
    service.insert(&mut row).await.unwrap();
}

#[tokio::test]
async fn loop_unit_runs_sequentially_and_in_parallel_with_input_order() {
    for parallel in [false, true] {
        let config = if parallel {
            KernelConfig::default().with_loop_parallel(2)
        } else {
            KernelConfig::default()
        };
        let harness = setup_with_config(config).await;
        let mut items = topic(
            "items",
            TopicType::Distinct,
            vec![
                factor("group", FactorType::Text),
                factor("value", FactorType::Text),
            ],
        );
        items = harness
            .topics
            .create(&mut items, &harness.context)
            .await
            .unwrap();
        for value in ["v1", "v2", "v3"] {
            insert_topic_row(
                &harness,
                &items,
                &[
                    ("group", Value::String("g".to_string())),
                    ("value", Value::String(value.to_string())),
                ],
            )
            .await;
        }
        let mut trigger_topic = topic(
            "loop_trigger",
            TopicType::Distinct,
            vec![factor("seed", FactorType::Text)],
        );
        trigger_topic = harness
            .topics
            .create(&mut trigger_topic, &harness.context)
            .await
            .unwrap();
        let by = joint_and(vec![expression(
            Parameter::topic_factor(items.topic_id.clone(), factor_id(&items, "group")),
            ng::model::ParameterExpressionOperator::Equals,
            Some(Parameter::constant("g")),
        )]);
        let mut pipeline = Pipeline {
            topic_id: trigger_topic.topic_id.clone(),
            name: "loop-pipeline".to_string(),
            trigger_type: Some(PipelineTriggerType::Insert),
            enabled: Some(true),
            stages: vec![PipelineStage {
                name: "s".to_string(),
                units: vec![
                    PipelineUnit {
                        name: "read".to_string(),
                        actions: vec![PipelineAction::ReadRows {
                            action_id: Default::default(),
                            topic_id: items.topic_id.clone(),
                            variable_name: "rows".to_string(),
                            by: Some(by),
                        }],
                        ..PipelineUnit::default()
                    },
                    PipelineUnit {
                        name: "loop".to_string(),
                        loop_variable_name: Some("rows".to_string()),
                        actions: Vec::new(),
                        ..PipelineUnit::default()
                    },
                ],
                ..PipelineStage::default()
            }],
            ..Pipeline::default()
        };
        harness
            .pipelines
            .create(&mut pipeline, &harness.context)
            .await
            .unwrap();
        let mut row = Row::new();
        row.insert("seed".to_string(), Value::String("x".to_string()));
        harness
            .engine
            .trigger(TriggerRequest::insert_by_name(
                "loop_trigger",
                row,
                "tenant-1",
            ))
            .await
            .unwrap();
        let logs = harness.sink.logs();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].status, Some(MonitorLogStatus::Done));
        let units = logs[0].stages.as_ref().unwrap()[0].units.as_ref().unwrap();
        assert_eq!(units.len(), 4, "parallel={parallel}");
        assert_eq!(units[1].loop_variable_name.as_deref(), Some("rows"));
        let values: Vec<String> = units[1..]
            .iter()
            .map(|unit| {
                unit.loop_variable_value
                    .as_ref()
                    .unwrap()
                    .get("value")
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(values, vec!["v1", "v2", "v3"], "parallel={parallel}");
        assert!(
            units[1..]
                .iter()
                .all(|unit| unit.status == Some(MonitorLogStatus::Done))
        );
    }
}

#[tokio::test]
async fn insert_or_merge_accumulates_sum_and_count() {
    let harness = setup().await;
    let mut events = topic(
        "events",
        TopicType::Distinct,
        vec![
            factor("key", FactorType::Text),
            factor("amount", FactorType::Number),
        ],
    );
    events = harness
        .topics
        .create(&mut events, &harness.context)
        .await
        .unwrap();
    let mut agg = topic(
        "agg",
        TopicType::Aggregate,
        vec![
            factor("key", FactorType::Text),
            factor("total", FactorType::Number),
            factor("count", FactorType::Number),
        ],
    );
    agg = harness
        .topics
        .create(&mut agg, &harness.context)
        .await
        .unwrap();
    let by = joint_and(vec![expression(
        Parameter::topic_factor(agg.topic_id.clone(), factor_id(&agg, "key")),
        ng::model::ParameterExpressionOperator::Equals,
        Some(Parameter::topic_factor(
            events.topic_id.clone(),
            factor_id(&events, "key"),
        )),
    )]);
    let mut pipeline = Pipeline {
        topic_id: events.topic_id.clone(),
        name: "aggregate".to_string(),
        trigger_type: Some(PipelineTriggerType::InsertOrMerge),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".to_string(),
            units: vec![PipelineUnit {
                name: "u".to_string(),
                actions: vec![PipelineAction::InsertOrMergeRow {
                    action_id: Default::default(),
                    topic_id: agg.topic_id.clone(),
                    accumulate_mode: AccumulateMode::Standard,
                    by: Some(by),
                    mapping: vec![
                        MappingFactor {
                            source: Some(Parameter::topic_factor(
                                events.topic_id.clone(),
                                factor_id(&events, "key"),
                            )),
                            factor_id: factor_id(&agg, "key").into(),
                            arithmetic: None,
                        },
                        MappingFactor {
                            source: Some(Parameter::topic_factor(
                                events.topic_id.clone(),
                                factor_id(&events, "amount"),
                            )),
                            factor_id: factor_id(&agg, "total").into(),
                            arithmetic: Some(ng::model::AggregateArithmetic::Sum),
                        },
                        MappingFactor {
                            source: Some(Parameter::topic_factor(
                                events.topic_id.clone(),
                                factor_id(&events, "amount"),
                            )),
                            factor_id: factor_id(&agg, "count").into(),
                            arithmetic: Some(ng::model::AggregateArithmetic::Count),
                        },
                    ],
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    };
    harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap();
    for amount in ["10", "5"] {
        let mut row = Row::new();
        row.insert("key".to_string(), Value::String("k1".to_string()));
        row.insert(
            "amount".to_string(),
            Value::Decimal(BigDecimal::from_str(amount).unwrap()),
        );
        harness
            .engine
            .trigger(TriggerRequest::insert_by_name("events", row, "tenant-1"))
            .await
            .unwrap();
    }
    let logs = harness.sink.logs();
    assert_eq!(logs.len(), 2);
    assert_eq!(logs[0].status, Some(MonitorLogStatus::Done));
    assert_eq!(logs[1].status, Some(MonitorLogStatus::Done));
    assert_eq!(
        logs[0].stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0].insert_count,
        1
    );
    assert_eq!(
        logs[1].stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0].update_count,
        1
    );
    let schema = harness
        .topics
        .schema_by_id(&agg.topic_id)
        .await
        .unwrap()
        .unwrap();
    let service = ng::data::TopicDataService::with_storage(
        schema,
        harness.data_storage.clone(),
        None,
        harness.context.clone(),
    );
    let rows = service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("key"), Some(&Value::String("k1".into())));
    assert_eq!(
        rows[0].get("total"),
        Some(&Value::Decimal(BigDecimal::from_str("15").unwrap()))
    );
    assert_eq!(rows[0].get("count"), Some(&Value::Int(2)));
    assert_eq!(rows[0].get("version_"), Some(&Value::Int(2)));
}

#[tokio::test]
async fn read_copy_alarm_and_variable_mapping_actions() {
    let harness = setup().await;
    let mut accounts = topic(
        "accounts",
        TopicType::Distinct,
        vec![
            factor("account_no", FactorType::Text),
            factor("balance", FactorType::Number),
        ],
    );
    accounts = harness
        .topics
        .create(&mut accounts, &harness.context)
        .await
        .unwrap();
    insert_topic_row(
        &harness,
        &accounts,
        &[
            ("account_no", Value::String("R1".into())),
            (
                "balance",
                Value::Decimal(BigDecimal::from_str("88.5").unwrap()),
            ),
        ],
    )
    .await;
    let mut requests = topic(
        "requests",
        TopicType::Distinct,
        vec![factor("account_no", FactorType::Text)],
    );
    requests = harness
        .topics
        .create(&mut requests, &harness.context)
        .await
        .unwrap();
    let mut audit = topic(
        "audit",
        TopicType::Distinct,
        vec![
            factor("account_no", FactorType::Text),
            factor("balance", FactorType::Number),
            factor("note", FactorType::Text),
        ],
    );
    audit = harness
        .topics
        .create(&mut audit, &harness.context)
        .await
        .unwrap();
    let read_by = joint_and(vec![expression(
        Parameter::topic_factor(
            accounts.topic_id.clone(),
            factor_id(&accounts, "account_no"),
        ),
        ng::model::ParameterExpressionOperator::Equals,
        Some(Parameter::topic_factor(
            requests.topic_id.clone(),
            factor_id(&requests, "account_no"),
        )),
    )]);
    let mut pipeline = Pipeline {
        topic_id: requests.topic_id.clone(),
        name: "read-and-audit".to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".to_string(),
            units: vec![PipelineUnit {
                name: "u".to_string(),
                actions: vec![
                    PipelineAction::ReadRow {
                        action_id: Default::default(),
                        topic_id: accounts.topic_id.clone(),
                        variable_name: "acc".to_string(),
                        by: Some(read_by),
                    },
                    PipelineAction::CopyToMemory {
                        action_id: Default::default(),
                        variable_name: "memo".to_string(),
                        source: Some(Parameter::Constant {
                            conditional: false,
                            on: None,
                            value: Some("checked-{account_no}".to_string()),
                        }),
                    },
                    PipelineAction::Alarm {
                        action_id: Default::default(),
                        conditional: false,
                        on: None,
                        severity: ng::model::AlarmActionSeverity::Medium,
                        message: Some("audit done".to_string()),
                    },
                    PipelineAction::InsertRow {
                        action_id: Default::default(),
                        topic_id: audit.topic_id.clone(),
                        accumulate_mode: AccumulateMode::Standard,
                        mapping: vec![
                            MappingFactor {
                                source: Some(Parameter::topic_factor(
                                    requests.topic_id.clone(),
                                    factor_id(&requests, "account_no"),
                                )),
                                factor_id: factor_id(&audit, "account_no").into(),
                                arithmetic: None,
                            },
                            MappingFactor {
                                source: Some(Parameter::Variable {
                                    conditional: false,
                                    on: None,
                                    variable_name: Some("acc".to_string()),
                                    factor_name: Some("balance".to_string()),
                                }),
                                factor_id: factor_id(&audit, "balance").into(),
                                arithmetic: None,
                            },
                            MappingFactor {
                                source: Some(Parameter::variable("memo", None)),
                                factor_id: factor_id(&audit, "note").into(),
                                arithmetic: None,
                            },
                        ],
                    },
                ],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    };
    harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap();
    let mut row = Row::new();
    row.insert("account_no".to_string(), Value::String("R1".into()));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name("requests", row, "tenant-1"))
        .await
        .unwrap();
    let logs = harness.sink.logs();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].status, Some(MonitorLogStatus::Done));
    let actions = &logs[0].stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions;
    assert_eq!(actions.len(), 4);
    assert_eq!(
        actions[0].touched.as_ref().unwrap()["data"][0]["balance"],
        serde_json::json!(88.5)
    );
    assert_eq!(
        actions[1].touched.as_ref().unwrap()["data"],
        serde_json::json!("checked-R1")
    );
    assert_eq!(
        actions[2].touched.as_ref().unwrap()["data"],
        serde_json::json!("audit done")
    );
    assert_eq!(actions[3].insert_count, 1);

    let schema = harness
        .topics
        .schema_by_id(&audit.topic_id)
        .await
        .unwrap()
        .unwrap();
    let service = ng::data::TopicDataService::with_storage(
        schema,
        harness.data_storage.clone(),
        None,
        harness.context.clone(),
    );
    let rows = service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("account_no"), Some(&Value::String("R1".into())));
    assert_eq!(
        rows[0].get("balance"),
        Some(&Value::Decimal(BigDecimal::from_str("88.5").unwrap()))
    );
    assert_eq!(
        rows[0].get("note"),
        Some(&Value::String("checked-R1".into()))
    );
}

#[tokio::test]
async fn delete_rows_action_deletes_matches_and_triggers_delete() {
    let harness = setup().await;
    let mut accounts = topic(
        "accounts",
        TopicType::Distinct,
        vec![factor("account_no", FactorType::Text)],
    );
    accounts = harness
        .topics
        .create(&mut accounts, &harness.context)
        .await
        .unwrap();
    for account_no in ["R1", "R2"] {
        insert_topic_row(
            &harness,
            &accounts,
            &[("account_no", Value::String(account_no.into()))],
        )
        .await;
    }
    let mut delete_requests = topic(
        "delete_requests",
        TopicType::Distinct,
        vec![factor("account_no", FactorType::Text)],
    );
    delete_requests = harness
        .topics
        .create(&mut delete_requests, &harness.context)
        .await
        .unwrap();
    let by = joint_and(vec![expression(
        Parameter::topic_factor(
            accounts.topic_id.clone(),
            factor_id(&accounts, "account_no"),
        ),
        ng::model::ParameterExpressionOperator::Equals,
        Some(Parameter::topic_factor(
            delete_requests.topic_id.clone(),
            factor_id(&delete_requests, "account_no"),
        )),
    )]);
    let mut pipeline = Pipeline {
        topic_id: delete_requests.topic_id.clone(),
        name: "delete-account".to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".to_string(),
            units: vec![PipelineUnit {
                name: "u".to_string(),
                actions: vec![PipelineAction::DeleteRows {
                    action_id: Default::default(),
                    topic_id: accounts.topic_id.clone(),
                    by: Some(by),
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    };
    harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap();
    let mut row = Row::new();
    row.insert("account_no".to_string(), Value::String("R1".into()));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "delete_requests",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let logs = harness.sink.logs();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].status, Some(MonitorLogStatus::Done));
    let actions = &logs[0].stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions;
    assert_eq!(actions[0].delete_count, 1);
    let schema = harness
        .topics
        .schema_by_id(&accounts.topic_id)
        .await
        .unwrap()
        .unwrap();
    let service = ng::data::TopicDataService::with_storage(
        schema,
        harness.data_storage.clone(),
        None,
        harness.context.clone(),
    );
    let rows = service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("account_no"), Some(&Value::String("R2".into())));
}

struct RecordingWriter {
    calls: Mutex<Vec<ExternalWriterParams>>,
}

#[async_trait]
impl ExternalWriter for RecordingWriter {
    async fn run(&self, params: ExternalWriterParams) -> Result<bool, KernelError> {
        self.calls.lock().unwrap().push(params);
        Ok(true)
    }
}

#[tokio::test]
async fn write_to_external_uses_registered_writer() {
    let harness = setup().await;
    let writer = Arc::new(RecordingWriter {
        calls: Mutex::new(Vec::new()),
    });
    harness.writers.register_writer("writer-1", writer.clone());
    let mut source = topic(
        "external_source",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    source = harness
        .topics
        .create(&mut source, &harness.context)
        .await
        .unwrap();
    let mut pipeline = Pipeline {
        topic_id: source.topic_id.clone(),
        name: "external".to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".to_string(),
            units: vec![PipelineUnit {
                name: "u".to_string(),
                actions: vec![PipelineAction::WriteToExternal {
                    action_id: Default::default(),
                    external_writer_id: "writer-1".into(),
                    event_code: Some("evt".to_string()),
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    };
    harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap();
    let mut row = Row::new();
    row.insert("name".to_string(), Value::String("n".into()));
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "external_source",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let calls = writer.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].event_code.as_deref(), Some("evt"));
    assert_eq!(
        calls[0].current_data.as_ref().unwrap().get("name"),
        Some(&Value::String("n".into()))
    );
}

#[tokio::test]
async fn golden_pipeline_insert_matches_fixture() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("golden/pipeline_insert.json")).unwrap();
    let harness = setup().await;
    let mut topics_by_name = std::collections::HashMap::new();
    for topic_json in fixture["topics"].as_array().unwrap() {
        let mut topic: Topic = serde_json::from_value(topic_json.clone()).unwrap();
        let created = harness
            .topics
            .create(&mut topic, &harness.context)
            .await
            .unwrap();
        topics_by_name.insert(created.name.clone(), created);
    }
    let mut pipeline: Pipeline = serde_json::from_value(fixture["pipeline"].clone()).unwrap();
    harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap();
    let trigger = &fixture["trigger"];
    let data = ng::model::row_from_json(&trigger["data"]).unwrap();
    let tenant_id = trigger["tenant_id"].as_str().unwrap().to_string();
    let topic_name = trigger["topic_name"].as_str().unwrap().to_string();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(topic_name, data, tenant_id))
        .await
        .unwrap();
    let logs = harness.sink.logs();
    let expected = &fixture["expected"];
    assert_eq!(logs.len(), 1);
    let log = &logs[0];
    assert_eq!(
        serde_json::to_value(log.status.unwrap()).unwrap(),
        expected["monitor_log_status"]
    );
    let stages = log.stages.as_ref().unwrap();
    assert_eq!(
        stages.len(),
        expected["stage_count"].as_u64().unwrap() as usize
    );
    let units = stages[0].units.as_ref().unwrap();
    assert_eq!(
        units.len(),
        expected["unit_count"].as_u64().unwrap() as usize
    );
    let actions = &units[0].actions;
    assert_eq!(
        actions.len(),
        expected["action_count"].as_u64().unwrap() as usize
    );
    assert_eq!(
        serde_json::to_value(actions[0].action_type.unwrap()).unwrap(),
        expected["action_type"]
    );
    assert_eq!(
        actions[0].insert_count,
        expected["insert_count"].as_i64().unwrap()
    );

    let target = topics_by_name
        .get(expected["target_topic_name"].as_str().unwrap())
        .unwrap();
    let schema = harness
        .topics
        .schema_by_id(&target.topic_id)
        .await
        .unwrap()
        .unwrap();
    let service = ng::data::TopicDataService::with_storage(
        schema,
        harness.data_storage.clone(),
        None,
        harness.context.clone(),
    );
    let rows = service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(rows.len(), 1);
    let expected_values = expected["target_factor_values"].as_object().unwrap();
    for (factor_name, expected_value) in expected_values {
        let actual = rows[0].get(factor_name).unwrap();
        let actual_json = actual.clone().into_json();
        assert_eq!(&actual_json, expected_value, "factor {factor_name}");
    }
}

#[tokio::test]
async fn default_monitor_log_sink_writes_raw_monitor_topic() {
    let harness = setup().await;
    let mut monitor_topic = Topic {
        name: "raw_pipeline_monitor_log".to_string(),
        topic_type: TopicType::Raw,
        kind: TopicKind::System,
        data_source_id: Some("ds1".into()),
        ..Topic::default()
    };
    monitor_topic = harness
        .topics
        .create(&mut monitor_topic, &harness.context)
        .await
        .unwrap();
    let mut source = topic(
        "monitor_source",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    source = harness
        .topics
        .create(&mut source, &harness.context)
        .await
        .unwrap();
    let mut pipeline = Pipeline {
        topic_id: source.topic_id.clone(),
        name: "monitor-pipeline".to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: Vec::new(),
        ..Pipeline::default()
    };
    harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap();
    let engine = Engine::new(harness.runtime.clone(), harness.context.clone());
    let mut row = Row::new();
    row.insert("name".to_string(), Value::String("n".into()));
    let outcome = engine
        .trigger(TriggerRequest::insert_by_name(
            "monitor_source",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    assert!(outcome.internal_data_id > 0);

    let schema = harness
        .topics
        .schema_by_id(&monitor_topic.topic_id)
        .await
        .unwrap()
        .unwrap();
    let service = ng::data::TopicDataService::with_storage(
        schema,
        harness.data_storage.clone(),
        None,
        harness.context.clone(),
    );
    let rows = service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(rows.len(), 1);
    let payload = rows[0].get("data_").unwrap().as_object().unwrap();
    assert_eq!(
        payload.get("pipelineId"),
        Some(&Value::String(pipeline.pipeline_id.to_string()))
    );
    assert_eq!(
        payload.get("status"),
        Some(&Value::String("DONE".to_string()))
    );
    assert_eq!(
        payload.get("topicId"),
        Some(&Value::String(source.topic_id.to_string()))
    );
}

struct FlakyStorage {
    inner: Arc<MemoryStorage>,
    fail_updates: AtomicUsize,
    delete_calls: AtomicUsize,
    fail_delete_from: AtomicUsize,
}

impl FlakyStorage {
    fn new(inner: MemoryStorage) -> Self {
        Self {
            inner: Arc::new(inner),
            fail_updates: AtomicUsize::new(0),
            delete_calls: AtomicUsize::new(0),
            fail_delete_from: AtomicUsize::new(usize::MAX),
        }
    }

    fn fail_delete_after(&self, allowed: usize) {
        self.fail_delete_from
            .store(allowed.saturating_add(1), Ordering::SeqCst);
    }
}

#[async_trait]
impl StorageOps for FlakyStorage {
    async fn find(&self, request: &ng::storage::FindRequest) -> Result<Vec<Row>, StorageError> {
        self.inner.find(request).await
    }

    async fn find_one(
        &self,
        request: &ng::storage::FindRequest,
    ) -> Result<Option<Row>, StorageError> {
        self.inner.find_one(request).await
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        self.inner.page(request).await
    }

    async fn count(&self, request: &ng::storage::CountRequest) -> Result<u64, StorageError> {
        self.inner.count(request).await
    }

    async fn exists(
        &self,
        table: &ng::storage::TableRef,
        criteria: &Criteria,
    ) -> Result<bool, StorageError> {
        self.inner.exists(table, criteria).await
    }

    async fn insert(&self, table: &ng::storage::TableRef, row: &Row) -> Result<(), StorageError> {
        self.inner.insert(table, row).await
    }

    async fn insert_many(
        &self,
        table: &ng::storage::TableRef,
        rows: &[Row],
    ) -> Result<u64, StorageError> {
        self.inner.insert_many(table, rows).await
    }

    async fn update(&self, request: &ng::storage::UpdateRequest) -> Result<u64, StorageError> {
        if self
            .fail_updates
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                if value > 0 { Some(value - 1) } else { None }
            })
            .is_ok()
        {
            return Ok(0);
        }
        self.inner.update(request).await
    }

    async fn delete(&self, request: &ng::storage::DeleteRequest) -> Result<u64, StorageError> {
        let call = self.delete_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call >= self.fail_delete_from.load(Ordering::SeqCst) {
            return Ok(0);
        }
        self.inner.delete(request).await
    }
}

struct FlakySession(Box<dyn StorageSession>);

#[async_trait]
impl StorageOps for FlakySession {
    async fn find(&self, request: &ng::storage::FindRequest) -> Result<Vec<Row>, StorageError> {
        self.0.find(request).await
    }

    async fn find_one(
        &self,
        request: &ng::storage::FindRequest,
    ) -> Result<Option<Row>, StorageError> {
        self.0.find_one(request).await
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        self.0.page(request).await
    }

    async fn count(&self, request: &ng::storage::CountRequest) -> Result<u64, StorageError> {
        self.0.count(request).await
    }

    async fn exists(
        &self,
        table: &ng::storage::TableRef,
        criteria: &Criteria,
    ) -> Result<bool, StorageError> {
        self.0.exists(table, criteria).await
    }

    async fn insert(&self, table: &ng::storage::TableRef, row: &Row) -> Result<(), StorageError> {
        self.0.insert(table, row).await
    }

    async fn insert_many(
        &self,
        table: &ng::storage::TableRef,
        rows: &[Row],
    ) -> Result<u64, StorageError> {
        self.0.insert_many(table, rows).await
    }

    async fn update(&self, request: &ng::storage::UpdateRequest) -> Result<u64, StorageError> {
        self.0.update(request).await
    }

    async fn delete(&self, request: &ng::storage::DeleteRequest) -> Result<u64, StorageError> {
        self.0.delete(request).await
    }
}

#[async_trait]
impl StorageSession for FlakySession {
    async fn commit(&mut self) -> Result<(), StorageError> {
        self.0.commit().await
    }

    async fn rollback(&mut self) -> Result<(), StorageError> {
        self.0.rollback().await
    }
}

#[async_trait]
impl Storage for FlakyStorage {
    fn capabilities(&self) -> StorageCapabilities {
        self.inner.capabilities()
    }

    async fn begin(&self) -> Result<Box<dyn StorageSession>, StorageError> {
        Ok(Box::new(FlakySession(self.inner.begin().await?)))
    }

    async fn apply_schema(&self, change: &SchemaChange) -> Result<(), StorageError> {
        self.inner.apply_schema(change).await
    }

    async fn describe_table(
        &self,
        table: &ng::storage::TableRef,
    ) -> Result<Option<ng::storage::TableSpec>, StorageError> {
        self.inner.describe_table(table).await
    }

    async fn truncate(&self, table: &ng::storage::TableRef) -> Result<(), StorageError> {
        self.inner.truncate(table).await
    }

    async fn health_check(&self) -> Result<(), StorageError> {
        self.inner.health_check().await
    }
}

#[tokio::test]
async fn insert_or_merge_retries_optimistic_conflict_and_force_locks() {
    for (retry_times, force) in [(0u32, true), (1u32, false)] {
        let mut config = KernelConfig::default();
        config.retry.enabled = true;
        config.retry.times = retry_times;
        config.retry.force_after_retries = force;
        config.retry.base_interval_ms = 1;
        config.retry.minimum_interval_ms = 1;
        config.retry.jitter_ratio = 0.0;
        let flaky = Arc::new(FlakyStorage::new(MemoryStorage::new()));
        let harness = setup_with_storage(flaky.clone(), config).await;
        let mut events = topic(
            "events",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        );
        events = harness
            .topics
            .create(&mut events, &harness.context)
            .await
            .unwrap();
        let mut agg = topic(
            "agg",
            TopicType::Aggregate,
            vec![
                factor("key", FactorType::Text),
                factor("total", FactorType::Number),
            ],
        );
        agg = harness
            .topics
            .create(&mut agg, &harness.context)
            .await
            .unwrap();
        let by = joint_and(vec![expression(
            Parameter::topic_factor(agg.topic_id.clone(), factor_id(&agg, "key")),
            ng::model::ParameterExpressionOperator::Equals,
            Some(Parameter::topic_factor(
                events.topic_id.clone(),
                factor_id(&events, "key"),
            )),
        )]);
        let mut pipeline = Pipeline {
            topic_id: events.topic_id.clone(),
            name: "retry".to_string(),
            trigger_type: Some(PipelineTriggerType::InsertOrMerge),
            enabled: Some(true),
            stages: vec![PipelineStage {
                name: "s".to_string(),
                units: vec![PipelineUnit {
                    name: "u".to_string(),
                    actions: vec![PipelineAction::InsertOrMergeRow {
                        action_id: Default::default(),
                        topic_id: agg.topic_id.clone(),
                        accumulate_mode: AccumulateMode::Standard,
                        by: Some(by),
                        mapping: vec![
                            MappingFactor {
                                source: Some(Parameter::topic_factor(
                                    events.topic_id.clone(),
                                    factor_id(&events, "key"),
                                )),
                                factor_id: factor_id(&agg, "key").into(),
                                arithmetic: None,
                            },
                            MappingFactor {
                                source: Some(Parameter::topic_factor(
                                    events.topic_id.clone(),
                                    factor_id(&events, "amount"),
                                )),
                                factor_id: factor_id(&agg, "total").into(),
                                arithmetic: Some(ng::model::AggregateArithmetic::Sum),
                            },
                        ],
                    }],
                    ..PipelineUnit::default()
                }],
                ..PipelineStage::default()
            }],
            ..Pipeline::default()
        };
        harness
            .pipelines
            .create(&mut pipeline, &harness.context)
            .await
            .unwrap();
        for (index, amount) in ["10", "5"].into_iter().enumerate() {
            if index == 1 {
                flaky.fail_updates.store(1, Ordering::SeqCst);
            }
            let mut row = Row::new();
            row.insert("key".to_string(), Value::String("k1".into()));
            row.insert(
                "amount".to_string(),
                Value::Decimal(BigDecimal::from_str(amount).unwrap()),
            );
            harness
                .engine
                .trigger(TriggerRequest::insert_by_name("events", row, "tenant-1"))
                .await
                .unwrap();
        }
        let logs = harness.sink.logs();
        assert_eq!(logs.len(), 2, "retry_times={retry_times}");
        assert_eq!(
            logs[1].status,
            Some(MonitorLogStatus::Done),
            "retry_times={retry_times}"
        );
        assert_eq!(
            logs[1].stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0].update_count,
            1,
            "retry_times={retry_times}"
        );
        let schema = harness
            .topics
            .schema_by_id(&agg.topic_id)
            .await
            .unwrap()
            .unwrap();
        let service = ng::data::TopicDataService::with_storage(
            schema,
            harness.data_storage.clone(),
            None,
            harness.context.clone(),
        );
        let rows = service.find(&Criteria::empty()).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].get("total"),
            Some(&Value::Decimal(BigDecimal::from_str("15").unwrap())),
            "retry_times={retry_times}"
        );
        assert_eq!(rows[0].get("version_"), Some(&Value::Int(2)));
    }
}

#[tokio::test]
async fn non_versioned_update_failure_returns_action_error_without_retry() {
    let mut config = KernelConfig::default();
    config.retry.enabled = true;
    config.retry.times = 3;
    config.retry.base_interval_ms = 1;
    config.retry.minimum_interval_ms = 1;
    config.retry.jitter_ratio = 0.0;
    let flaky = Arc::new(FlakyStorage::new(MemoryStorage::new()));
    flaky.fail_updates.store(1, Ordering::SeqCst);
    let harness = setup_with_storage(flaky.clone(), config).await;
    let mut events = topic(
        "events",
        TopicType::Distinct,
        vec![
            factor("key", FactorType::Text),
            factor("amount", FactorType::Number),
        ],
    );
    events = harness
        .topics
        .create(&mut events, &harness.context)
        .await
        .unwrap();
    let mut target = topic(
        "non_versioned_target",
        TopicType::Distinct,
        vec![
            factor("key", FactorType::Text),
            factor("total", FactorType::Number),
        ],
    );
    target = harness
        .topics
        .create(&mut target, &harness.context)
        .await
        .unwrap();
    let mut seed = Row::new();
    seed.insert("key".to_string(), Value::String("k".into()));
    seed.insert("total".to_string(), Value::Decimal(BigDecimal::from(1)));
    harness
        .runtime
        .topic_data_service(
            &harness
                .topics
                .schema_by_id(&target.topic_id)
                .await
                .unwrap()
                .unwrap(),
            &harness.context,
        )
        .await
        .unwrap()
        .insert(&mut seed)
        .await
        .unwrap();
    let by = joint_and(vec![expression(
        Parameter::topic_factor(target.topic_id.clone(), factor_id(&target, "key")),
        ng::model::ParameterExpressionOperator::Equals,
        Some(Parameter::topic_factor(
            events.topic_id.clone(),
            factor_id(&events, "key"),
        )),
    )]);
    let mut pipeline = Pipeline {
        topic_id: events.topic_id.clone(),
        name: "non-versioned-update".into(),
        trigger_type: Some(PipelineTriggerType::InsertOrMerge),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".into(),
            units: vec![PipelineUnit {
                name: "u".into(),
                actions: vec![PipelineAction::InsertOrMergeRow {
                    action_id: Default::default(),
                    topic_id: target.topic_id.clone(),
                    by: Some(by),
                    accumulate_mode: AccumulateMode::Standard,
                    mapping: vec![MappingFactor {
                        source: Some(Parameter::topic_factor(
                            events.topic_id.clone(),
                            factor_id(&events, "amount"),
                        )),
                        factor_id: factor_id(&target, "total").into(),
                        arithmetic: Some(ng::model::AggregateArithmetic::Sum),
                    }],
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    };
    harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap();
    let mut row = Row::new();
    row.insert("key".to_string(), Value::String("k".into()));
    row.insert("amount".to_string(), Value::Decimal(BigDecimal::from(5)));
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name("events", row, "tenant-1"))
        .await
        .unwrap();
    let logs = harness.sink.logs();
    let log = logs.into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    assert!(
        action
            .error
            .as_deref()
            .unwrap()
            .contains("Data not found on do update"),
        "{:?}",
        action.error
    );
    // Update was attempted only once; non-versioned updates are not retried.
    let schema = harness
        .topics
        .schema_by_id(&target.topic_id)
        .await
        .unwrap()
        .unwrap();
    let service = ng::data::TopicDataService::with_storage(
        schema,
        harness.data_storage.clone(),
        None,
        harness.context.clone(),
    );
    let rows = service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(
        rows[0].get("total"),
        Some(&Value::Decimal(BigDecimal::from(1)))
    );
}

#[tokio::test]
async fn delete_rows_stops_on_first_failed_optimistic_delete() {
    let flaky = Arc::new(FlakyStorage::new(MemoryStorage::new()));
    flaky.fail_delete_after(1);
    let harness = setup_with_storage(flaky.clone(), KernelConfig::default()).await;
    let mut target = topic(
        "delete_target",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    target = harness
        .topics
        .create(&mut target, &harness.context)
        .await
        .unwrap();
    let target_schema = harness
        .topics
        .schema_by_id(&target.topic_id)
        .await
        .unwrap()
        .unwrap();
    let target_service = ng::data::TopicDataService::with_storage(
        target_schema,
        harness.data_storage.clone(),
        None,
        harness.context.clone(),
    );
    for _ in 0..2 {
        let mut row = Row::new();
        row.insert("key".to_string(), Value::String("e".into()));
        target_service.insert(&mut row).await.unwrap();
    }
    let mut request = topic(
        "delete_request",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    request = harness
        .topics
        .create(&mut request, &harness.context)
        .await
        .unwrap();
    let by = joint_and(vec![expression(
        Parameter::topic_factor(target.topic_id.clone(), factor_id(&target, "key")),
        ng::model::ParameterExpressionOperator::Equals,
        Some(Parameter::topic_factor(
            request.topic_id.clone(),
            factor_id(&request, "key"),
        )),
    )]);
    let mut pipeline = Pipeline {
        topic_id: request.topic_id.clone(),
        name: "bulk-delete-fail".into(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".into(),
            units: vec![PipelineUnit {
                name: "u".into(),
                actions: vec![PipelineAction::DeleteRows {
                    action_id: Default::default(),
                    topic_id: target.topic_id.clone(),
                    by: Some(by),
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    };
    harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap();
    let mut row = Row::new();
    row.insert("key".to_string(), Value::String("e".into()));
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "delete_request",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    assert_eq!(action.delete_count, 1);
    assert_eq!(
        action.touched.as_ref().unwrap()["data"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(
        action
            .error
            .as_deref()
            .unwrap()
            .contains("bulk deletion stopped"),
        "{:?}",
        action.error
    );
    // One row was deleted, one remains.
    let remaining = target_service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(remaining.len(), 1);
    let _ = flaky;
}
