use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::NaiveDate;
use ng::backend::memory::MemoryStorage;
use ng::data::pipeline_cache::PipelineCacheListener;
use ng::data::pipeline_service::serialize_pipeline;
use ng::data::{
    DataContext, FixedClock, PipelineService, Principal, SequenceIdGenerator,
    StaticStorageResolver, TopicService, metadata_schema,
};
use ng::kernel::{
    Engine, ExternalWriterRegistry, KernelConfig, KernelError, KernelRuntime, MonitorLogSink,
    TriggerRequest,
};
use ng::model::{
    AccumulateMode, AlarmActionSeverity, Factor, FactorType, MappingFactor, MonitorLogStatus,
    Parameter, Pipeline, PipelineAction, PipelineMonitorLog, PipelineStage, PipelineTriggerType,
    PipelineUnit, Row, TenantId, Topic, TopicId, TopicKind, TopicType, Value,
};
use ng::storage::{Criteria, SchemaChange, Storage, StorageOps, TableRef};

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
    runtime: Arc<KernelRuntime>,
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
        .with_ids(Arc::new(SequenceIdGenerator::new(1000)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));
    let topics = Arc::new(TopicService::new(metadata.clone(), resolver.clone()));
    let pipelines = Arc::new(PipelineService::new(metadata));
    let runtime = Arc::new(KernelRuntime::new(
        topics.clone(),
        pipelines.clone(),
        resolver.clone(),
        Arc::new(ExternalWriterRegistry::new()),
        config,
    ));
    let sink = Arc::new(TestSink::new());
    let engine = Engine::with_monitor_sink(runtime.clone(), context.clone(), sink.clone());
    Harness {
        data,
        context,
        topics,
        pipelines,
        runtime,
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
        .find(|factor| factor.name == name)
        .unwrap()
        .factor_id
        .to_string()
}

fn simple_pipeline(topic_id: &TopicId, name: &str) -> Pipeline {
    Pipeline {
        topic_id: topic_id.clone(),
        name: name.to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".to_string(),
            units: vec![PipelineUnit {
                name: "u".to_string(),
                actions: vec![PipelineAction::Alarm {
                    action_id: Default::default(),
                    conditional: false,
                    on: None,
                    severity: AlarmActionSeverity::Medium,
                    message: Some("ok".to_string()),
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    }
}

fn condition(
    left: Parameter,
    op: ng::model::ParameterExpressionOperator,
    right: Option<Parameter>,
) -> ng::model::ParameterCondition {
    ng::model::ParameterCondition::Expression(ng::model::ParameterExpression {
        left: Some(left),
        operator: Some(op),
        right,
    })
}

fn joint(filters: Vec<ng::model::ParameterCondition>) -> ng::model::ParameterJoint {
    ng::model::ParameterJoint {
        joint_type: ng::model::ParameterJointType::And,
        filters,
    }
}

#[derive(Default)]
struct RecordingListener {
    events: Mutex<Vec<String>>,
}

impl PipelineCacheListener for RecordingListener {
    fn on_pipeline_added(&self, pipeline: &Pipeline) {
        self.events
            .lock()
            .unwrap()
            .push(format!("added:{}", pipeline.pipeline_id));
    }
    fn on_pipeline_removed(&self, pipeline: &Pipeline) {
        self.events
            .lock()
            .unwrap()
            .push(format!("removed:{}", pipeline.pipeline_id));
    }
    fn on_cache_cleared(&self) {
        self.events.lock().unwrap().push("cleared".to_string());
    }
}

#[tokio::test]
async fn pipeline_service_crud_cache_and_maintenance_methods() {
    let storage = Arc::new(MemoryStorage::new());
    let service = PipelineService::new(storage.clone());
    let context = DataContext::new(Principal::new("tenant-1").with_user("u-1", "user"))
        .with_ids(Arc::new(SequenceIdGenerator::new(10)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));
    let listener = Arc::new(RecordingListener::default());
    service.cache().add_cache_listener(listener.clone());

    let mut invalid = Pipeline::default();
    assert!(service.create(&mut invalid, &context).await.is_err());
    invalid.topic_id = "topic-1".into();
    assert!(service.create(&mut invalid, &context).await.is_err());

    let mut pipeline = Pipeline {
        topic_id: "topic-1".into(),
        name: "p1".to_string(),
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
                    message: Some("m".into()),
                }],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    };
    let created = service.create(&mut pipeline, &context).await.unwrap();
    assert!(!created.pipeline_id.is_blank());
    assert!(!created.stages[0].stage_id.is_blank());
    assert!(!created.stages[0].units[0].unit_id.is_blank());
    assert!(!created.stages[0].units[0].actions[0].action_id().is_blank());
    assert_eq!(created.version, 1);
    assert_eq!(created.tenant_id.as_str(), "tenant-1");
    assert_eq!(created.created_by.as_deref(), Some("u-1"));
    assert!(created.created_at.is_some());
    assert!(created.last_modified_at.is_some());
    assert_eq!(created.last_modified_by.as_deref(), Some("u-1"));

    // Cache population and lookups.
    let cached = service
        .find_by_id(&created.pipeline_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cached.name, "p1");
    let by_topic = service
        .find_by_topic_id(&created.topic_id, context.tenant_id())
        .await
        .unwrap();
    assert_eq!(by_topic.len(), 1);
    assert_eq!(
        service
            .cache()
            .by_topic()
            .get(&created.topic_id)
            .unwrap()
            .len(),
        1
    );
    assert!(
        service
            .cache()
            .by_topic()
            .keys()
            .contains(&created.topic_id)
    );
    assert_eq!(
        service
            .find_by_name("p1", context.tenant_id())
            .await
            .unwrap()
            .unwrap()
            .pipeline_id,
        created.pipeline_id
    );
    assert_eq!(
        service
            .find_all(Some(context.tenant_id()))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(service.find_all(None).await.unwrap().len(), 1);
    assert_eq!(
        service
            .find_pipelines_by_topic_id(&created.topic_id)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        service
            .find_modified_after(
                NaiveDate::from_ymd_opt(2026, 1, 2)
                    .unwrap()
                    .and_hms_opt(3, 4, 5)
                    .unwrap(),
                Some(context.tenant_id()),
            )
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        service
            .find_modified_after(
                NaiveDate::from_ymd_opt(2026, 1, 3)
                    .unwrap()
                    .and_hms_opt(0, 0, 0)
                    .unwrap(),
                None,
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        listener
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == &format!("added:{}", created.pipeline_id))
    );

    // Cached lookup hides direct storage mutation until invalidation.
    storage
        .update(&ng::storage::UpdateRequest::new(
            TableRef::new("pipelines"),
            Criteria::single(ng::storage::Condition::Expr(
                ng::storage::Expr::column_equals(
                    "pipeline_id",
                    Value::String(created.pipeline_id.to_string()),
                ),
            )),
            {
                let mut values = Row::new();
                values.insert("name".to_string(), Value::String("direct".into()));
                values
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        service
            .find_by_id(&created.pipeline_id)
            .await
            .unwrap()
            .unwrap()
            .name,
        "p1"
    );
    service.cache().remove(&created.pipeline_id);
    assert_eq!(
        service
            .find_by_id(&created.pipeline_id)
            .await
            .unwrap()
            .unwrap()
            .name,
        "direct"
    );
    // Restore name for subsequent assertions.
    let mut refreshed = service
        .find_by_id(&created.pipeline_id)
        .await
        .unwrap()
        .unwrap();
    refreshed.name = "p1".to_string();
    refreshed.version = 1;
    let updated = service.update(&mut refreshed, &context).await.unwrap();
    assert_eq!(updated.version, 2);
    assert_eq!(updated.created_by.as_deref(), Some("u-1"));

    // Update validations.
    let mut blank = updated.clone();
    blank.pipeline_id = Default::default();
    assert!(service.update(&mut blank, &context).await.is_err());
    let mut missing = updated.clone();
    missing.pipeline_id = "missing".into();
    assert!(service.update(&mut missing, &context).await.is_err());
    let mut stale = updated.clone();
    stale.version = 1;
    assert!(service.update(&mut stale, &context).await.is_err());
    let tenant2_context = DataContext::new(Principal::new("tenant-2"));
    assert!(
        service
            .update(&mut updated.clone(), &tenant2_context)
            .await
            .is_err()
    );

    // Maintenance updates do not bump version and invalidate cache.
    let renamed = service
        .update_name(&created.pipeline_id, "p2", &context)
        .await
        .unwrap();
    assert_eq!(renamed.name, "p2");
    assert_eq!(renamed.version, 2);
    assert!(
        service
            .update_name(
                &created.pipeline_id,
                "x",
                &DataContext::new(Principal::new("tenant-2"))
            )
            .await
            .is_err()
    );
    assert!(
        service
            .update_name(&"missing".into(), "x", &context)
            .await
            .is_err()
    );
    let disabled = service
        .update_enablement(&created.pipeline_id, false, &context)
        .await
        .unwrap();
    assert_eq!(disabled.enabled, Some(false));
    assert_eq!(disabled.version, 2);
    assert!(!disabled.should_run(PipelineTriggerType::Insert));
    assert!(
        service
            .update_enablement(
                &created.pipeline_id,
                true,
                &DataContext::new(Principal::new("tenant-2"))
            )
            .await
            .is_err()
    );
    assert!(
        service
            .update_enablement(&"missing".into(), true, &context)
            .await
            .is_err()
    );

    // Update multiple rows error.
    let mut dup = Pipeline {
        topic_id: "topic-dup".into(),
        name: "dup".to_string(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        ..Pipeline::default()
    };
    let dup_created = service.create(&mut dup, &context).await.unwrap();
    let dup_row = serialize_pipeline(&dup_created).unwrap();
    storage
        .insert(&TableRef::new("pipelines"), &dup_row)
        .await
        .unwrap();
    let mut dup_update = dup_created.clone();
    assert!(matches!(
        service.update(&mut dup_update, &context).await,
        Err(ng::data::DataError::TooManyEntities { .. })
    ));

    // Delete paths.
    assert!(
        service
            .delete(
                &created.pipeline_id,
                &DataContext::new(Principal::new("tenant-2"))
            )
            .await
            .is_err()
    );
    assert!(
        service
            .delete(&"missing".into(), &context)
            .await
            .unwrap()
            .is_none()
    );
    let deleted = service
        .delete(&created.pipeline_id, &context)
        .await
        .unwrap();
    assert!(deleted.is_some());
    assert!(
        service
            .find_by_id(&created.pipeline_id)
            .await
            .unwrap()
            .is_none()
    );

    // Cache helpers and listeners.
    let listener2 = Arc::new(RecordingListener::default());
    service.cache().add_cache_listener(listener2.clone());
    service.cache().add_cache_listener(listener2.clone());
    service.cache().put(pipeline.clone());
    assert!(service.cache().get(&pipeline.pipeline_id).is_some());
    assert!(
        service
            .cache()
            .all()
            .iter()
            .any(|item| item.pipeline_id == pipeline.pipeline_id)
    );
    assert!(service.cache().remove(&pipeline.pipeline_id).is_some());
    service
        .cache()
        .by_topic()
        .declare_no_pipelines(&"topic-x".into());
    assert_eq!(
        service
            .cache()
            .by_topic()
            .get(&"topic-x".into())
            .unwrap()
            .len(),
        0
    );
    service
        .cache()
        .by_topic()
        .put("topic-y".into(), vec![pipeline.clone()]);
    assert_eq!(service.cache().by_topic().keys().len(), 2);
    service.cache().by_topic().remove(&"topic-x".into());
    service.cache().by_topic().clear();
    assert!(service.cache().by_topic().keys().is_empty());
    service.cache().clear();
    assert!(
        listener2
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == "cleared")
    );
    let listener_trait: Arc<dyn PipelineCacheListener> = listener2.clone();
    service.cache().remove_cache_listener(&listener_trait);
    let _ = condition;
    let _ = joint;
}

#[allow(dead_code)]
fn name_pipeline(
    topic_id: &TopicId,
    name: &str,
    trigger_type: PipelineTriggerType,
    target_topic_id: &TopicId,
    source_factor: &str,
    target_factor: &TopicId,
) -> Pipeline {
    // helper unused; keep file compiling without extra topic lookup
    let _ = (
        topic_id,
        name,
        trigger_type,
        target_topic_id,
        source_factor,
        target_factor,
    );
    Pipeline::default()
}

async fn insert_row(harness: &Harness, topic: &Topic, values: &[(&str, Value)]) -> i64 {
    let mut row = Row::new();
    for (key, value) in values {
        row.insert((*key).to_string(), value.clone());
    }
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            topic.name.clone(),
            row,
            "tenant-1",
        ))
        .await
        .unwrap()
        .internal_data_id
}

#[allow(clippy::too_many_arguments)]
fn print_pipeline(
    topic_id: &TopicId,
    target_topic_id: &TopicId,
    source_topic_id: &TopicId,
    source_factor: &str,
    target_factor: &str,
    trigger_type: PipelineTriggerType,
    name: &str,
    enabled: bool,
) -> Pipeline {
    Pipeline {
        topic_id: topic_id.clone(),
        name: name.to_string(),
        trigger_type: Some(trigger_type),
        enabled: Some(enabled),
        stages: vec![PipelineStage {
            name: "s".to_string(),
            units: vec![PipelineUnit {
                name: "u".to_string(),
                actions: vec![PipelineAction::InsertRow {
                    action_id: Default::default(),
                    topic_id: target_topic_id.clone(),
                    accumulate_mode: AccumulateMode::Standard,
                    mapping: vec![MappingFactor {
                        source: Some(Parameter::topic_factor(
                            source_topic_id.clone(),
                            source_factor.to_string(),
                        )),
                        factor_id: target_factor.to_string().into(),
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

#[tokio::test]
async fn trigger_dispatch_cascade_target_and_error_paths() {
    let harness = setup().await;
    let mut source = topic(
        "source",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    source = harness
        .topics
        .create(&mut source, &harness.context)
        .await
        .unwrap();
    let mut mid = topic(
        "mid",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    mid = harness
        .topics
        .create(&mut mid, &harness.context)
        .await
        .unwrap();
    let mut final_topic = topic(
        "final",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    final_topic = harness
        .topics
        .create(&mut final_topic, &harness.context)
        .await
        .unwrap();
    let source_name_factor = factor_id(&source, "name");
    let mid_name_factor = factor_id(&mid, "name");
    let final_name_factor = factor_id(&final_topic, "name");

    let mut disabled = print_pipeline(
        &source.topic_id,
        &final_topic.topic_id,
        &source.topic_id,
        &source_name_factor,
        &final_name_factor,
        PipelineTriggerType::Insert,
        "disabled",
        false,
    );
    harness
        .pipelines
        .create(&mut disabled, &harness.context)
        .await
        .unwrap();
    let mut first = print_pipeline(
        &source.topic_id,
        &mid.topic_id,
        &source.topic_id,
        &source_name_factor,
        &mid_name_factor,
        PipelineTriggerType::Insert,
        "first",
        true,
    );
    harness
        .pipelines
        .create(&mut first, &harness.context)
        .await
        .unwrap();
    let mut second = print_pipeline(
        &mid.topic_id,
        &final_topic.topic_id,
        &mid.topic_id,
        &mid_name_factor,
        &final_name_factor,
        PipelineTriggerType::Insert,
        "second",
        true,
    );
    harness
        .pipelines
        .create(&mut second, &harness.context)
        .await
        .unwrap();

    let request = TriggerRequest {
        trace_id: Some("custom-trace".into()),
        ..TriggerRequest::insert_by_name(
            "source",
            vars_single("name", Value::String("v1".into())),
            "tenant-1",
        )
    };
    let outcome = harness.engine.trigger(request.clone()).await.unwrap();
    assert!(outcome.internal_data_id > 0);
    assert_eq!(outcome.trace_id, "custom-trace");
    let logs = harness.sink.logs();
    assert_eq!(logs.len(), 2);
    assert!(
        logs.iter()
            .all(|log| log.trace_id.as_deref() == Some("custom-trace"))
    );
    assert!(
        logs.iter()
            .all(|log| log.status == Some(MonitorLogStatus::Done))
    );
    assert_eq!(
        logs.iter()
            .filter(|log| log.topic_id.as_ref() == Some(&source.topic_id))
            .count(),
        1
    );
    let final_service = harness
        .runtime
        .topic_data_service(
            &harness
                .topics
                .schema_by_id(&final_topic.topic_id)
                .await
                .unwrap()
                .unwrap(),
            &harness.context,
        )
        .await
        .unwrap();
    let rows = final_service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("name"), Some(&Value::String("v1".into())));

    // spawn_trigger
    let join = harness.engine.spawn_trigger(TriggerRequest::insert_by_name(
        "source",
        vars_single("name", Value::String("v2".into())),
        "tenant-1",
    ));
    let spawned = join.await.unwrap().unwrap();
    assert!(spawned.internal_data_id > 0);

    // by_id trigger
    let by_id = harness
        .engine
        .trigger(TriggerRequest::by_id(
            source.topic_id.clone(),
            PipelineTriggerType::Insert,
            vars_single("name", Value::String("v3".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    assert!(by_id.internal_data_id > 0);

    // target pipeline selection, not found, mismatch
    let target = harness
        .engine
        .trigger(TriggerRequest {
            target_pipeline_id: Some(first.pipeline_id.clone()),
            ..TriggerRequest::insert_by_name(
                "source",
                vars_single("name", Value::String("v4".into())),
                "tenant-1",
            )
        })
        .await
        .unwrap();
    assert!(target.internal_data_id > 0);
    let missing = harness
        .engine
        .trigger(TriggerRequest {
            target_pipeline_id: Some("missing".into()),
            ..TriggerRequest::insert_by_name(
                "source",
                vars_single("name", Value::String("v5".into())),
                "tenant-1",
            )
        })
        .await;
    assert!(missing.is_err());
    let mismatch = harness
        .engine
        .trigger(TriggerRequest {
            target_pipeline_id: Some(disabled.pipeline_id.clone()),
            ..TriggerRequest::insert_by_name(
                "source",
                vars_single("name", Value::String("v6".into())),
                "tenant-1",
            )
        })
        .await;
    assert!(mismatch.is_err());

    // no matching pipeline
    let mut lone = topic(
        "lone",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    let _ = harness
        .topics
        .create(&mut lone, &harness.context)
        .await
        .unwrap();
    let before = harness.sink.logs().len();
    let lone_outcome = harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "lone",
            vars_single("name", Value::String("n".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    assert!(lone_outcome.internal_data_id > 0);
    assert_eq!(harness.sink.logs().len(), before);

    // Tenant mismatch and missing data source.
    let tenant_mismatch = harness
        .engine
        .trigger(TriggerRequest::by_id(
            source.topic_id.clone(),
            PipelineTriggerType::Insert,
            vars_single("name", Value::String("x".into())),
            "tenant-2",
        ))
        .await;
    assert!(tenant_mismatch.is_err());
    let mut no_ds = Topic {
        name: "no_ds".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        factors: vec![factor("name", FactorType::Text)],
        ..Topic::default()
    };
    let _ = harness
        .topics
        .create(&mut no_ds, &harness.context)
        .await
        .unwrap();
    assert!(
        harness
            .engine
            .trigger(TriggerRequest::insert_by_name(
                "no_ds",
                vars_single("name", Value::String("x".into())),
                "tenant-1",
            ))
            .await
            .is_err()
    );

    // Synonym insert allowed with internal id -1; non-insert rejected.
    let mut synonym = Topic {
        name: "synonym_source".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Synonym,
        factors: vec![factor("name", FactorType::Text)],
        ..Topic::default()
    };
    synonym = harness
        .topics
        .create(&mut synonym, &harness.context)
        .await
        .unwrap();
    let mut syn_pipeline = print_pipeline(
        &synonym.topic_id,
        &final_topic.topic_id,
        &synonym.topic_id,
        synonym.factors[0].factor_id.as_ref(),
        &final_name_factor,
        PipelineTriggerType::Insert,
        "syn",
        true,
    );
    harness
        .pipelines
        .create(&mut syn_pipeline, &harness.context)
        .await
        .unwrap();
    let syn_outcome = harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "synonym_source",
            vars_single("name", Value::String("syn".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    assert_eq!(syn_outcome.internal_data_id, -1);
    assert!(
        harness
            .engine
            .trigger(TriggerRequest::by_id(
                synonym.topic_id.clone(),
                PipelineTriggerType::Merge,
                vars_single("id_", Value::Int(1)),
                "tenant-1",
            ))
            .await
            .is_err()
    );

    // Merge trigger path.
    let mut merge_source = topic(
        "merge_source",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    merge_source = harness
        .topics
        .create(&mut merge_source, &harness.context)
        .await
        .unwrap();
    let merge_source_factor = factor_id(&merge_source, "name");
    let mut merge_target = topic(
        "merge_target",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    merge_target = harness
        .topics
        .create(&mut merge_target, &harness.context)
        .await
        .unwrap();
    let mut merge_pipeline = print_pipeline(
        &merge_source.topic_id,
        &merge_target.topic_id,
        &merge_source.topic_id,
        &merge_source_factor,
        &factor_id(&merge_target, "name"),
        PipelineTriggerType::Merge,
        "merge",
        true,
    );
    harness
        .pipelines
        .create(&mut merge_pipeline, &harness.context)
        .await
        .unwrap();
    let merge_id = insert_row(
        &harness,
        &merge_source,
        &[("name", Value::String("m1".into()))],
    )
    .await;
    let mut merge_row = vars_single("name", Value::String("m2".into()));
    merge_row.insert("id_".to_string(), Value::Int(merge_id));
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
    let merge_schema = harness
        .topics
        .schema_by_id(&merge_target.topic_id)
        .await
        .unwrap()
        .unwrap();
    let merge_service = ng::data::TopicDataService::with_storage(
        merge_schema,
        harness.data.clone(),
        None,
        harness.context.clone(),
    );
    assert_eq!(
        merge_service.find(&Criteria::empty()).await.unwrap()[0].get("name"),
        Some(&Value::String("m2".into()))
    );
    let last_log = harness.sink.logs().last().cloned().unwrap();
    assert_eq!(
        last_log.old_value.as_ref().unwrap().get("name"),
        Some(&Value::String("m1".into()))
    );
    assert_eq!(
        last_log.new_value.as_ref().unwrap().get("name"),
        Some(&Value::String("m2".into()))
    );

    // Delete trigger path.
    let mut delete_source = topic(
        "delete_source",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    delete_source = harness
        .topics
        .create(&mut delete_source, &harness.context)
        .await
        .unwrap();
    let mut delete_pipeline = simple_pipeline(&delete_source.topic_id, "delete");
    delete_pipeline.trigger_type = Some(PipelineTriggerType::Delete);
    delete_pipeline.stages[0].units[0].actions = vec![PipelineAction::CopyToMemory {
        action_id: Default::default(),
        variable_name: "deleted".into(),
        source: Some(Parameter::constant("del")),
    }];
    harness
        .pipelines
        .create(&mut delete_pipeline, &harness.context)
        .await
        .unwrap();
    let delete_id = insert_row(
        &harness,
        &delete_source,
        &[("name", Value::String("d1".into()))],
    )
    .await;
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::by_id(
            delete_source.topic_id.clone(),
            PipelineTriggerType::Delete,
            vars_single("id_", Value::Int(delete_id)),
            "tenant-1",
        ))
        .await
        .unwrap();
    assert_eq!(harness.sink.logs().len(), before + 1);
    let delete_schema = harness
        .topics
        .schema_by_id(&delete_source.topic_id)
        .await
        .unwrap()
        .unwrap();
    let delete_service = ng::data::TopicDataService::with_storage(
        delete_schema,
        harness.data.clone(),
        None,
        harness.context.clone(),
    );
    assert!(
        delete_service
            .find(&Criteria::empty())
            .await
            .unwrap()
            .is_empty()
    );

    // InsertOrMerge trigger path.
    let mut iom_source = topic(
        "iom_source",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    iom_source = harness
        .topics
        .create(&mut iom_source, &harness.context)
        .await
        .unwrap();
    let mut iom_pipeline = simple_pipeline(&iom_source.topic_id, "iom");
    iom_pipeline.trigger_type = Some(PipelineTriggerType::InsertOrMerge);
    harness
        .pipelines
        .create(&mut iom_pipeline, &harness.context)
        .await
        .unwrap();
    let before = harness.sink.logs().len();
    let iom_outcome = harness
        .engine
        .trigger(TriggerRequest::by_id(
            iom_source.topic_id.clone(),
            PipelineTriggerType::InsertOrMerge,
            vars_single("name", Value::String("iom".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    assert!(iom_outcome.internal_data_id > 0);
    assert_eq!(harness.sink.logs().len(), before + 1);

    // Multiple matching pipelines all execute.
    let mut multi = topic(
        "multi",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    multi = harness
        .topics
        .create(&mut multi, &harness.context)
        .await
        .unwrap();
    for name in ["multi-1", "multi-2"] {
        let mut pipeline = simple_pipeline(&multi.topic_id, name);
        harness
            .pipelines
            .create(&mut pipeline, &harness.context)
            .await
            .unwrap();
    }
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "multi",
            vars_single("name", Value::String("m".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    assert_eq!(harness.sink.logs().len(), before + 2);

    // Recursion limit on self-cascade.
    let limited = setup_with_config(KernelConfig::default().with_recursion_limit(1)).await;
    let mut self_topic = topic(
        "self_cascade",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    self_topic = limited
        .topics
        .create(&mut self_topic, &limited.context)
        .await
        .unwrap();
    let self_factor = factor_id(&self_topic, "name");
    let mut self_pipeline = print_pipeline(
        &self_topic.topic_id,
        &self_topic.topic_id,
        &self_topic.topic_id,
        &self_factor,
        &self_factor,
        PipelineTriggerType::Insert,
        "self",
        true,
    );
    limited
        .pipelines
        .create(&mut self_pipeline, &limited.context)
        .await
        .unwrap();
    let result = limited
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "self_cascade",
            vars_single("name", Value::String("x".into())),
            "tenant-1",
        ))
        .await;
    assert!(matches!(result, Err(KernelError::RecursionLimit { .. })));
    // First context ran and emitted its log; the self-cascade child at depth 1
    // was enqueued, then handled-count exceeded the limit of 1.
    assert_eq!(limited.sink.logs().len(), 1);
}

fn vars_single(key: &str, value: Value) -> Row {
    let mut row = Row::new();
    row.insert(key.to_string(), value);
    row
}

#[tokio::test]
async fn prerequisites_loop_edges_and_action_failure() {
    let harness = setup().await;
    let mut topic_schema = topic(
        "dep_src",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    topic_schema = harness
        .topics
        .create(&mut topic_schema, &harness.context)
        .await
        .unwrap();
    let mut target = topic(
        "dep_target",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    target = harness
        .topics
        .create(&mut target, &harness.context)
        .await
        .unwrap();
    let source_factor = factor_id(&topic_schema, "name");
    let target_factor = factor_id(&target, "name");

    // Pipeline prerequisite false.
    let mut p_false = print_pipeline(
        &topic_schema.topic_id,
        &target.topic_id,
        &topic_schema.topic_id,
        &source_factor,
        &target_factor,
        PipelineTriggerType::Insert,
        "p-false",
        true,
    );
    p_false.conditional = true;
    p_false.on = Some(joint(vec![condition(
        Parameter::constant("1"),
        ng::model::ParameterExpressionOperator::Equals,
        Some(Parameter::constant("2")),
    )]));
    harness
        .pipelines
        .create(&mut p_false, &harness.context)
        .await
        .unwrap();
    let row = vars_single("name", Value::String("x".into()));
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "dep_src",
            row.clone(),
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Done));
    assert_eq!(log.prerequisite, Some(false));

    // Existing pipeline p-false never inserts; add pipeline for other tests after remove? Use new topic.
    let mut prereq = topic(
        "prereq_src",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    prereq = harness
        .topics
        .create(&mut prereq, &harness.context)
        .await
        .unwrap();
    let prereq_factor = factor_id(&prereq, "name");
    let mut stage_false = print_pipeline(
        &prereq.topic_id,
        &target.topic_id,
        &prereq.topic_id,
        &prereq_factor,
        &target_factor,
        PipelineTriggerType::Insert,
        "stage-false",
        true,
    );
    stage_false.stages[0].conditional = true;
    stage_false.stages[0].on = Some(joint(vec![condition(
        Parameter::constant("1"),
        ng::model::ParameterExpressionOperator::Equals,
        Some(Parameter::constant("2")),
    )]));
    harness
        .pipelines
        .create(&mut stage_false, &harness.context)
        .await
        .unwrap();
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "prereq_src",
            vars_single("name", Value::String("x".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Done));
    let stage = &log.stages.as_ref().unwrap()[0];
    assert_eq!(stage.prerequisite, Some(false));
    assert!(stage.units.as_ref().unwrap().is_empty());

    // Unit prerequisite false.
    let mut unit_false_topic = topic(
        "unit_src",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    unit_false_topic = harness
        .topics
        .create(&mut unit_false_topic, &harness.context)
        .await
        .unwrap();
    let mut unit_false = print_pipeline(
        &unit_false_topic.topic_id,
        &target.topic_id,
        &unit_false_topic.topic_id,
        &factor_id(&unit_false_topic, "name"),
        &target_factor,
        PipelineTriggerType::Insert,
        "unit-false",
        true,
    );
    unit_false.stages[0].units[0].conditional = true;
    unit_false.stages[0].units[0].on = Some(joint(vec![condition(
        Parameter::constant("1"),
        ng::model::ParameterExpressionOperator::Equals,
        Some(Parameter::constant("2")),
    )]));
    harness
        .pipelines
        .create(&mut unit_false, &harness.context)
        .await
        .unwrap();
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "unit_src",
            vars_single("name", Value::String("x".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    let unit = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0];
    assert_eq!(unit.prerequisite, Some(false));
    assert!(unit.actions.is_empty());

    // Prerequisite evaluation error -> pipeline error log.
    let mut err_topic = topic(
        "err_src",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    err_topic = harness
        .topics
        .create(&mut err_topic, &harness.context)
        .await
        .unwrap();
    let mut err_pipeline = print_pipeline(
        &err_topic.topic_id,
        &target.topic_id,
        &err_topic.topic_id,
        &factor_id(&err_topic, "name"),
        &target_factor,
        PipelineTriggerType::Insert,
        "err",
        true,
    );
    err_pipeline.conditional = true;
    err_pipeline.on = Some(joint(vec![condition(
        Parameter::Computed {
            conditional: false,
            on: None,
            compute_type: Some(ng::model::ParameterComputeType::Add),
            parameters: vec![Parameter::constant("0"), Parameter::constant("1")],
        },
        ng::model::ParameterExpressionOperator::Less,
        Some(Parameter::constant("abc")),
    )]));
    harness
        .pipelines
        .create(&mut err_pipeline, &harness.context)
        .await
        .unwrap();
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "err_src",
            vars_single("name", Value::String("x".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    assert!(log.error.is_some());

    // Action failure stops subsequent actions.
    let mut fail_topic = topic(
        "fail_src",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    fail_topic = harness
        .topics
        .create(&mut fail_topic, &harness.context)
        .await
        .unwrap();
    let fail_by = joint(vec![condition(
        Parameter::topic_factor(target.topic_id.clone(), target_factor.clone()),
        ng::model::ParameterExpressionOperator::Equals,
        Some(Parameter::constant("no-match")),
    )]);
    let mut failing = Pipeline {
        topic_id: fail_topic.topic_id.clone(),
        name: "failing".into(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".into(),
            units: vec![PipelineUnit {
                name: "u".into(),
                actions: vec![
                    PipelineAction::ReadRow {
                        action_id: Default::default(),
                        topic_id: target.topic_id.clone(),
                        variable_name: "missing".into(),
                        by: Some(fail_by),
                    },
                    PipelineAction::Alarm {
                        action_id: Default::default(),
                        conditional: false,
                        on: None,
                        severity: AlarmActionSeverity::Medium,
                        message: Some("should-not-run".into()),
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
        .create(&mut failing, &harness.context)
        .await
        .unwrap();
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "fail_src",
            vars_single("name", Value::String("x".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let actions = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions;
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0].status, Some(MonitorLogStatus::Error));
    assert!(actions[0].error.is_some());

    // Loop missing variable, null variable, non-list variable.
    for (name, setter) in [
        ("loop_missing", None),
        ("loop_null", Some("")),
        ("loop_scalar", Some("not-a-list")),
    ] {
        let mut loop_topic = topic(
            name,
            TopicType::Distinct,
            vec![factor("seed", FactorType::Text)],
        );
        loop_topic = harness
            .topics
            .create(&mut loop_topic, &harness.context)
            .await
            .unwrap();
        let mut units = Vec::new();
        if let Some(value) = setter {
            units.push(PipelineUnit {
                name: "set".into(),
                actions: vec![PipelineAction::CopyToMemory {
                    action_id: Default::default(),
                    variable_name: "loop".into(),
                    source: Some(Parameter::constant(value)),
                }],
                ..PipelineUnit::default()
            });
        }
        units.push(PipelineUnit {
            name: "loop".into(),
            loop_variable_name: Some("loop".into()),
            actions: vec![PipelineAction::Alarm {
                action_id: Default::default(),
                conditional: false,
                on: None,
                severity: AlarmActionSeverity::Medium,
                message: Some("loop".into()),
            }],
            ..PipelineUnit::default()
        });
        let mut pipeline = Pipeline {
            topic_id: loop_topic.topic_id.clone(),
            name: name.into(),
            trigger_type: Some(PipelineTriggerType::Insert),
            enabled: Some(true),
            stages: vec![PipelineStage {
                name: "s".into(),
                units,
                ..PipelineStage::default()
            }],
            ..Pipeline::default()
        };
        harness
            .pipelines
            .create(&mut pipeline, &harness.context)
            .await
            .unwrap();
        let before = harness.sink.logs().len();
        harness
            .engine
            .trigger(TriggerRequest::insert_by_name(name, Row::new(), "tenant-1"))
            .await
            .unwrap();
        let log = harness.sink.logs().into_iter().nth(before).unwrap();
        if name == "loop_scalar" {
            assert_eq!(log.status, Some(MonitorLogStatus::Error));
            assert_eq!(
                log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[1].status,
                Some(MonitorLogStatus::Error)
            );
        } else {
            assert_eq!(log.status, Some(MonitorLogStatus::Done));
            let index = if setter.is_some() { 1 } else { 0 };
            let unit = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[index];
            assert!(unit.actions.is_empty());
        }
    }

    // Loop variable injected into action and parallel execution.
    for parallel in [false, true] {
        let config = if parallel {
            KernelConfig::default().with_loop_parallel(2)
        } else {
            KernelConfig::default()
        };
        let harness = setup_with_config(config).await;
        let mut items = topic(
            "loop_items",
            TopicType::Distinct,
            vec![factor("value", FactorType::Text)],
        );
        items = harness
            .topics
            .create(&mut items, &harness.context)
            .await
            .unwrap();
        let items_value_factor = factor_id(&items, "value");
        let items_schema = harness
            .topics
            .schema_by_id(&items.topic_id)
            .await
            .unwrap()
            .unwrap();
        let items_service = ng::data::TopicDataService::with_storage(
            items_schema,
            harness.data.clone(),
            None,
            harness.context.clone(),
        );
        for value in ["v1", "v2", "v3"] {
            let mut data = vars_single("value", Value::String(value.into()));
            items_service.insert(&mut data).await.unwrap();
        }
        let mut target = topic(
            "loop_out",
            TopicType::Distinct,
            vec![factor("value", FactorType::Text)],
        );
        target = harness
            .topics
            .create(&mut target, &harness.context)
            .await
            .unwrap();
        let mut trigger = topic(
            "loop_src",
            TopicType::Distinct,
            vec![factor("seed", FactorType::Text)],
        );
        trigger = harness
            .topics
            .create(&mut trigger, &harness.context)
            .await
            .unwrap();
        let mut pipeline = Pipeline {
            topic_id: trigger.topic_id.clone(),
            name: "loop".into(),
            trigger_type: Some(PipelineTriggerType::Insert),
            enabled: Some(true),
            stages: vec![PipelineStage {
                name: "s".into(),
                units: vec![
                    PipelineUnit {
                        name: "read".into(),
                        actions: vec![PipelineAction::ReadRows {
                            action_id: Default::default(),
                            topic_id: items.topic_id.clone(),
                            variable_name: "rows".into(),
                            by: Some(joint(vec![condition(
                                Parameter::topic_factor(
                                    items.topic_id.clone(),
                                    items_value_factor.clone(),
                                ),
                                ng::model::ParameterExpressionOperator::NotEmpty,
                                None,
                            )])),
                        }],
                        ..PipelineUnit::default()
                    },
                    PipelineUnit {
                        name: "write".into(),
                        loop_variable_name: Some("rows".into()),
                        actions: vec![PipelineAction::InsertRow {
                            action_id: Default::default(),
                            topic_id: target.topic_id.clone(),
                            accumulate_mode: AccumulateMode::Standard,
                            mapping: vec![MappingFactor {
                                source: Some(Parameter::Variable {
                                    conditional: false,
                                    on: None,
                                    variable_name: Some("rows".into()),
                                    factor_name: Some("value".into()),
                                }),
                                factor_id: factor_id(&target, "value").into(),
                                arithmetic: None,
                            }],
                        }],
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
        harness
            .engine
            .trigger(TriggerRequest::insert_by_name(
                "loop_src",
                vars_single("seed", Value::String("x".into())),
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
        let service = ng::data::TopicDataService::with_storage(
            schema,
            harness.data.clone(),
            None,
            harness.context.clone(),
        );
        let rows = service.find(&Criteria::empty()).await.unwrap();
        assert_eq!(rows.len(), 3, "parallel={parallel}");
        let mut values = rows
            .iter()
            .map(|row| row.get("value").unwrap().as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        values.sort();
        assert_eq!(values, vec!["v1", "v2", "v3"]);
        let logs = harness.sink.logs();
        let log = logs
            .iter()
            .rev()
            .find(|log| log.pipeline_id.as_ref() == Some(&pipeline.pipeline_id))
            .unwrap();
        let units = log.stages.as_ref().unwrap()[0].units.as_ref().unwrap();
        let loop_values = units
            .iter()
            .filter_map(|unit| unit.loop_variable_value.as_ref())
            .map(|value| value["value"].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        assert_eq!(loop_values, vec!["v1", "v2", "v3"], "parallel={parallel}");
    }
}

#[tokio::test]
async fn stage_unit_prerequisites_failure_short_circuit_and_dispatch_queue() {
    let harness = setup().await;
    let mut source = topic(
        "prereq_edges",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    source = harness
        .topics
        .create(&mut source, &harness.context)
        .await
        .unwrap();
    let mut out1 = topic(
        "out1",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    out1 = harness
        .topics
        .create(&mut out1, &harness.context)
        .await
        .unwrap();
    let mut out2 = topic(
        "out2",
        TopicType::Distinct,
        vec![factor("name", FactorType::Text)],
    );
    out2 = harness
        .topics
        .create(&mut out2, &harness.context)
        .await
        .unwrap();
    let source_factor = factor_id(&source, "name");
    let out1_factor = factor_id(&out1, "name");
    let out2_factor = factor_id(&out2, "name");

    let insert_action = |target: &TopicId, target_factor: &str| PipelineAction::InsertRow {
        action_id: Default::default(),
        topic_id: target.clone(),
        accumulate_mode: AccumulateMode::Standard,
        mapping: vec![MappingFactor {
            source: Some(Parameter::topic_factor(
                source.topic_id.clone(),
                source_factor.clone(),
            )),
            factor_id: target_factor.into(),
            arithmetic: None,
        }],
    };

    // Stage/unit conditional true executes; false skips units.
    let mut true_false = Pipeline {
        topic_id: source.topic_id.clone(),
        name: "stage-unit-conditions".into(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![
            PipelineStage {
                stage_id: Default::default(),
                name: "stage-true".into(),
                conditional: true,
                on: Some(joint(vec![condition(
                    Parameter::constant("1"),
                    ng::model::ParameterExpressionOperator::Equals,
                    Some(Parameter::constant("1")),
                )])),
                units: vec![
                    PipelineUnit {
                        name: "unit-true".into(),
                        conditional: true,
                        on: Some(joint(vec![condition(
                            Parameter::constant("1"),
                            ng::model::ParameterExpressionOperator::Equals,
                            Some(Parameter::constant("1")),
                        )])),
                        actions: vec![insert_action(&out1.topic_id, &out1_factor)],
                        ..PipelineUnit::default()
                    },
                    PipelineUnit {
                        name: "unit-false".into(),
                        conditional: true,
                        on: Some(joint(vec![condition(
                            Parameter::constant("1"),
                            ng::model::ParameterExpressionOperator::Equals,
                            Some(Parameter::constant("2")),
                        )])),
                        actions: vec![insert_action(&out2.topic_id, &out2_factor)],
                        ..PipelineUnit::default()
                    },
                ],
            },
            PipelineStage {
                stage_id: Default::default(),
                name: "stage-false".into(),
                conditional: true,
                on: Some(joint(vec![condition(
                    Parameter::constant("1"),
                    ng::model::ParameterExpressionOperator::Equals,
                    Some(Parameter::constant("2")),
                )])),
                units: vec![PipelineUnit {
                    name: "skipped".into(),
                    actions: vec![insert_action(&out1.topic_id, &out1_factor)],
                    ..PipelineUnit::default()
                }],
            },
        ],
        ..Pipeline::default()
    };
    harness
        .pipelines
        .create(&mut true_false, &harness.context)
        .await
        .unwrap();
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "prereq_edges",
            vars_single("name", Value::String("v".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Done));
    let stages = log.stages.as_ref().unwrap();
    assert_eq!(stages.len(), 2);
    assert_eq!(stages[0].prerequisite, Some(true));
    assert!(stages[0].start_time.is_some());
    assert!(stages[0].spent_in_mills >= 0);
    let units = stages[0].units.as_ref().unwrap();
    assert_eq!(units.len(), 2);
    assert_eq!(units[0].prerequisite, Some(true));
    assert_eq!(units[0].status, Some(MonitorLogStatus::Done));
    assert_eq!(units[0].actions.len(), 1);
    assert!(units[0].start_time.is_some());
    assert_eq!(units[1].prerequisite, Some(false));
    assert_eq!(units[1].status, Some(MonitorLogStatus::Done));
    assert!(units[1].actions.is_empty());
    assert_eq!(stages[1].prerequisite, Some(false));
    assert!(stages[1].units.as_ref().unwrap().is_empty());

    // Stage prerequisite error.
    let mut stage_error = Pipeline {
        topic_id: source.topic_id.clone(),
        name: "stage-error".into(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "bad-stage".into(),
            conditional: true,
            on: Some(joint(vec![condition(
                Parameter::Computed {
                    conditional: false,
                    on: None,
                    compute_type: Some(ng::model::ParameterComputeType::Add),
                    parameters: vec![Parameter::constant("0"), Parameter::constant("1")],
                },
                ng::model::ParameterExpressionOperator::Less,
                Some(Parameter::constant("abc")),
            )])),
            units: vec![PipelineUnit {
                name: "u".into(),
                actions: vec![insert_action(&out1.topic_id, &out1_factor)],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    };
    harness
        .pipelines
        .create(&mut stage_error, &harness.context)
        .await
        .unwrap();
    harness
        .pipelines
        .update_enablement(&true_false.pipeline_id, false, &harness.context)
        .await
        .unwrap();
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "prereq_edges",
            vars_single("name", Value::String("v".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let stage = &log.stages.as_ref().unwrap()[0];
    assert_eq!(stage.status, Some(MonitorLogStatus::Error));
    assert!(stage.error.is_some());

    // Unit prerequisite error.
    let mut unit_error = Pipeline {
        topic_id: source.topic_id.clone(),
        name: "unit-error".into(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".into(),
            units: vec![PipelineUnit {
                name: "bad-unit".into(),
                conditional: true,
                on: Some(joint(vec![condition(
                    Parameter::Computed {
                        conditional: false,
                        on: None,
                        compute_type: Some(ng::model::ParameterComputeType::Divide),
                        parameters: vec![Parameter::constant("1"), Parameter::constant("0")],
                    },
                    ng::model::ParameterExpressionOperator::Equals,
                    Some(Parameter::constant("1")),
                )])),
                actions: vec![insert_action(&out1.topic_id, &out1_factor)],
                ..PipelineUnit::default()
            }],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    };
    harness
        .pipelines
        .create(&mut unit_error, &harness.context)
        .await
        .unwrap();
    harness
        .pipelines
        .update_enablement(&stage_error.pipeline_id, false, &harness.context)
        .await
        .unwrap();
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "prereq_edges",
            vars_single("name", Value::String("v".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let unit = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0];
    assert_eq!(unit.status, Some(MonitorLogStatus::Error));
    assert!(unit.error.is_some());

    // Failure stops following units and stages.
    let mut short_circuit = Pipeline {
        topic_id: source.topic_id.clone(),
        name: "short-circuit".into(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![
            PipelineStage {
                name: "s1".into(),
                units: vec![
                    PipelineUnit {
                        name: "failing".into(),
                        actions: vec![PipelineAction::ReadRow {
                            action_id: Default::default(),
                            topic_id: out2.topic_id.clone(),
                            variable_name: "v".into(),
                            by: Some(joint(vec![condition(
                                Parameter::topic_factor(out2.topic_id.clone(), out2_factor.clone()),
                                ng::model::ParameterExpressionOperator::Equals,
                                Some(Parameter::constant("missing")),
                            )])),
                        }],
                        ..PipelineUnit::default()
                    },
                    PipelineUnit {
                        name: "never-unit".into(),
                        actions: vec![insert_action(&out1.topic_id, &out1_factor)],
                        ..PipelineUnit::default()
                    },
                ],
                ..PipelineStage::default()
            },
            PipelineStage {
                name: "never-stage".into(),
                units: vec![PipelineUnit {
                    name: "never".into(),
                    actions: vec![insert_action(&out1.topic_id, &out1_factor)],
                    ..PipelineUnit::default()
                }],
                ..PipelineStage::default()
            },
        ],
        ..Pipeline::default()
    };
    harness
        .pipelines
        .create(&mut short_circuit, &harness.context)
        .await
        .unwrap();
    harness
        .pipelines
        .update_enablement(&unit_error.pipeline_id, false, &harness.context)
        .await
        .unwrap();
    let before = harness.sink.logs().len();
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "prereq_edges",
            vars_single("name", Value::String("v".into())),
            "tenant-1",
        ))
        .await
        .unwrap();
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let stages = log.stages.as_ref().unwrap();
    assert_eq!(stages.len(), 1);
    let units = stages[0].units.as_ref().unwrap();
    assert_eq!(units.len(), 1);
    assert_eq!(units[0].status, Some(MonitorLogStatus::Error));
    let out1_schema = harness
        .topics
        .schema_by_id(&out1.topic_id)
        .await
        .unwrap()
        .unwrap();
    let out1_service = ng::data::TopicDataService::with_storage(
        out1_schema,
        harness.data.clone(),
        None,
        harness.context.clone(),
    );
    assert_eq!(
        out1_service.find(&Criteria::empty()).await.unwrap().len(),
        1
    );

    // DispatchQueue helpers and depth rejection.
    let mut queue = ng::kernel::scheduler::DispatchQueue::new(1);
    assert!(queue.is_empty());
    assert_eq!(queue.len(), 0);
    let base_context = ng::kernel::runtime::context::PipelineRunContext {
        pipeline: short_circuit.clone(),
        trigger_topic_id: source.topic_id.clone(),
        trigger_topic_schema: harness
            .topics
            .schema_by_id(&source.topic_id)
            .await
            .unwrap()
            .unwrap(),
        previous_data: None,
        current_data: Some(Row::new()),
        data_context: harness.context.clone(),
        trace_id: "trace".into(),
        data_id: 1,
        depth: 0,
    };
    queue.push(base_context.clone()).unwrap();
    assert!(!queue.is_empty());
    assert_eq!(queue.len(), 1);
    let mut too_deep = base_context.clone();
    too_deep.depth = 2;
    assert!(matches!(
        queue.push(too_deep),
        Err(KernelError::RecursionLimit { limit: 1 })
    ));
    let popped = queue.pop().unwrap();
    assert_eq!(popped.depth, 0);
    assert!(queue.pop().is_none());
    assert!(queue.is_empty());
}
