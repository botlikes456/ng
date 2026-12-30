use std::sync::Arc;

use chrono::{NaiveDate, NaiveDateTime};
use ng::backend::memory::MemoryStorage;
use ng::data::{
    DataContext, FixedClock, PipelineService, Principal, SequenceIdGenerator,
    StaticStorageResolver, TopicDataService, TopicService, metadata_schema,
};
use ng::kernel::topic_snapshot::{
    as_snapshot_task_topic_name, build_snapshot_tag, build_target_topic_factors,
    build_task_topic_factors, build_variables, create_snapshot_pipeline,
    create_snapshot_target_topic, create_snapshot_task_topic, rebuild_snapshot_pipeline,
    rebuild_snapshot_target_topic, rebuild_snapshot_task_topic,
};
use ng::kernel::{
    Engine, ExternalWriterRegistry, KernelConfig, KernelRuntime, TopicSnapshotJobLockService,
    TopicSnapshotJobs, TopicSnapshotRunner, TopicSnapshotSchedulerRuntime,
    TopicSnapshotSchedulerService, create_job, previous_process_date,
};
use ng::model::{
    Factor, FactorType, Parameter, ParameterCondition, ParameterExpression,
    ParameterExpressionOperator, ParameterJoint, ParameterJointType, PipelineTriggerType, Row,
    TenantId, Topic, TopicKind, TopicSnapshotFrequency, TopicSnapshotJobLock,
    TopicSnapshotJobLockStatus, TopicSnapshotScheduler, TopicSnapshotSchedulerCriteria, TopicType,
    Value,
};
use ng::storage::{Criteria, Pageable, SchemaChange, Storage};
use std::time::Duration;

struct SnapshotHarness {
    data: Arc<dyn Storage>,
    context: DataContext,
    topics: Arc<TopicService>,
    pipelines: Arc<PipelineService>,
    schedulers: Arc<TopicSnapshotSchedulerService>,
    locks: Arc<TopicSnapshotJobLockService>,
    engine: Engine,
}

async fn setup() -> SnapshotHarness {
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
    let schedulers = Arc::new(TopicSnapshotSchedulerService::new(metadata.clone()));
    let locks = Arc::new(TopicSnapshotJobLockService::new(metadata));
    let runtime = Arc::new(KernelRuntime::new(
        topics.clone(),
        pipelines.clone(),
        resolver,
        Arc::new(ExternalWriterRegistry::new()),
        KernelConfig::default(),
    ));
    let engine = Engine::new(runtime, context.clone());
    SnapshotHarness {
        data,
        context,
        topics,
        pipelines,
        schedulers,
        locks,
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

fn filter_amount_more_than(source: &Topic, amount: i64) -> ParameterJoint {
    ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![ParameterCondition::Expression(ParameterExpression {
            left: Some(Parameter::topic_factor(
                source.topic_id.clone(),
                factor_id(source, "amount"),
            )),
            operator: Some(ParameterExpressionOperator::More),
            right: Some(Parameter::constant(amount.to_string())),
        })],
    }
}

async fn insert_row(harness: &SnapshotHarness, topic_name: &str, values: &[(&str, Value)]) -> i64 {
    let mut row = Row::new();
    for (key, value) in values {
        row.insert((*key).to_string(), value.clone());
    }
    harness
        .engine
        .trigger(ng::kernel::TriggerRequest::insert_by_name(
            topic_name, row, "tenant-1",
        ))
        .await
        .unwrap()
        .internal_data_id
}

async fn prepare_snapshot(
    harness: &SnapshotHarness,
) -> (Topic, Topic, Topic, TopicSnapshotScheduler) {
    let mut source = topic(
        "orders",
        TopicType::Distinct,
        vec![
            factor("key", FactorType::Text),
            factor("amount", FactorType::Number),
        ],
    );
    harness
        .topics
        .create(&mut source, &harness.context)
        .await
        .unwrap();

    let mut scheduler = TopicSnapshotScheduler {
        topic_id: source.topic_id.clone(),
        target_topic_name: "orders_snapshot".into(),
        frequency: TopicSnapshotFrequency::Weekly,
        filter: Some(filter_amount_more_than(&source, 10)),
        weekday: Some("sun".into()),
        hour: Some(2),
        minute: Some(30),
        ..TopicSnapshotScheduler::default()
    };
    let target_template = create_snapshot_target_topic(&scheduler, &source);
    let mut target = target_template;
    harness
        .topics
        .create(&mut target, &harness.context)
        .await
        .unwrap();
    let mut task = create_snapshot_task_topic(&source);
    harness
        .topics
        .create(&mut task, &harness.context)
        .await
        .unwrap();
    let mut pipeline = create_snapshot_pipeline(&task, &target);
    harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap();
    scheduler.target_topic_id = Some(target.topic_id.clone());
    scheduler.pipeline_id = Some(pipeline.pipeline_id.clone());
    harness
        .schedulers
        .create(&mut scheduler, &harness.context)
        .await
        .unwrap();
    (source, target, task, scheduler)
}

fn snapshot_runner(harness: &SnapshotHarness) -> TopicSnapshotRunner {
    TopicSnapshotRunner::new(
        harness.engine.clone(),
        harness.context.clone(),
        harness.topics.clone(),
        harness.schedulers.clone(),
        harness.locks.clone(),
    )
}

async fn read_rows(harness: &SnapshotHarness, topic: &Topic) -> Vec<Row> {
    let schema = harness.topics.schema_of(topic).await.unwrap();
    let resolved = ng::data::ResolvedStorage {
        storage: harness.data.clone(),
        namespace: None,
    };
    let service = TopicDataService::new(schema, resolved, harness.context.clone());
    service.find(&Criteria::empty()).await.unwrap()
}

#[tokio::test]
async fn snapshot_builders_match_watchmen_structure() {
    let source = topic(
        "orders",
        TopicType::Distinct,
        vec![
            factor("key", FactorType::Text),
            factor("amount", FactorType::Number),
            {
                let mut f = factor("city", FactorType::Text);
                f.index_group = Some(ng::model::FactorIndexGroup::Index1);
                f.flatten = true;
                f
            },
        ],
    );
    let scheduler = TopicSnapshotScheduler {
        target_topic_name: "orders_snapshot".into(),
        ..TopicSnapshotScheduler::default()
    };
    let target = create_snapshot_target_topic(&scheduler, &source);
    assert_eq!(target.name, "orders_snapshot");
    assert_eq!(target.topic_type, source.topic_type);
    assert_eq!(target.kind, source.kind);
    assert_eq!(target.data_source_id, source.data_source_id);
    assert_eq!(
        target.description.as_deref(),
        Some("Snapshot of [orders], never change me manually.")
    );
    let target_factors = build_target_topic_factors(&source);
    assert_eq!(target_factors[0].factor_id.as_str(), "ss-1");
    assert_eq!(target_factors[1].factor_id.as_str(), "ss-2");
    assert_eq!(target_factors[2].factor_id.as_str(), "ss-3");
    assert!(
        target_factors
            .iter()
            .all(|factor| factor.index_group.is_none() || factor.name == "snapshottag")
    );
    let tag = target_factors.last().unwrap();
    assert_eq!(tag.name, "snapshottag");
    assert_eq!(tag.factor_type, Some(FactorType::Text));
    assert_eq!(tag.index_group, Some(ng::model::FactorIndexGroup::Index1));
    assert_eq!(tag.precision.as_deref(), Some("10"));

    let mut target_rebuilt = target.clone();
    target_rebuilt.factors.clear();
    let rebuilt = rebuild_snapshot_target_topic(&mut target_rebuilt, &source);
    assert_eq!(rebuilt.factors.len(), 4);

    let task = create_snapshot_task_topic(&source);
    assert_eq!(task.name, "ss_orders");
    assert_eq!(task.name, as_snapshot_task_topic_name(&source));
    assert_eq!(task.topic_type, TopicType::Raw);
    assert_eq!(task.data_source_id, source.data_source_id);
    assert_eq!(
        task.description.as_deref(),
        Some("Snapshot task of [orders], never change me manually.")
    );
    let task_factors = build_task_topic_factors(&source);
    assert_eq!(task_factors.len(), source.factors.len() + 6);
    assert_eq!(task_factors[0].factor_id.as_str(), "ss-0");
    assert_eq!(task_factors[0].name, "originaldataid");
    assert!(task_factors[0].flatten);
    let extras = task_factors
        .iter()
        .map(|factor| factor.name.as_str())
        .collect::<Vec<_>>();
    for expected in [
        "originaldataid",
        "key",
        "amount",
        "city",
        "status",
        "snapshottag",
        "targettopicname",
        "jobid",
        "schedulerid",
    ] {
        assert!(extras.contains(&expected), "missing {expected}");
    }
    let status = task_factors.iter().find(|f| f.name == "status").unwrap();
    assert_eq!(status.factor_id.as_str(), "ss-4");
    assert_eq!(
        status.index_group,
        Some(ng::model::FactorIndexGroup::Index1)
    );
    let scheduler_id_factor = task_factors
        .iter()
        .find(|f| f.name == "schedulerid")
        .unwrap();
    assert_eq!(scheduler_id_factor.factor_id.as_str(), "ss-8");
    assert_eq!(
        scheduler_id_factor.index_group,
        Some(ng::model::FactorIndexGroup::Index5)
    );
    let mut task_rebuilt = task.clone();
    task_rebuilt.factors.clear();
    let rebuilt_task = rebuild_snapshot_task_topic(&mut task_rebuilt, &source);
    assert_eq!(rebuilt_task.factors.len(), task_factors.len());

    let mut saved_source = source.clone();
    saved_source.topic_id = "topic-source".into();
    let mut saved_target = target.clone();
    saved_target.topic_id = "topic-target".into();
    let mut saved_task = task.clone();
    saved_task.topic_id = "topic-task".into();
    let pipeline = create_snapshot_pipeline(&saved_task, &saved_target);
    assert_eq!(pipeline.topic_id.as_str(), "topic-task");
    assert_eq!(pipeline.name, "Snapshot catcher, never change me manually");
    assert_eq!(
        pipeline.trigger_type,
        Some(PipelineTriggerType::InsertOrMerge)
    );
    assert!(pipeline.conditional);
    assert_eq!(pipeline.enabled, Some(true));
    assert_eq!(pipeline.validated, Some(true));
    let prerequisite = pipeline.on.as_ref().unwrap();
    assert_eq!(prerequisite.joint_type, ParameterJointType::And);
    assert_eq!(prerequisite.filters.len(), 1);
    let stage = &pipeline.stages[0];
    assert_eq!(stage.stage_id.as_str(), "ss-s-1");
    assert_eq!(stage.name, "Copy data to target topic");
    let unit = &stage.units[0];
    assert_eq!(unit.unit_id.as_str(), "ss-u-1");
    assert_eq!(unit.actions.len(), 1);
    assert_eq!(unit.actions[0].action_id().as_str(), "ss-a-1");
    assert_eq!(unit.actions[0].topic_id(), Some(&saved_target.topic_id));
    let mut rebuilt_pipeline = pipeline.clone();
    rebuilt_pipeline.stages.clear();
    rebuilt_pipeline.on = None;
    let rebuilt_pipeline =
        rebuild_snapshot_pipeline(&mut rebuilt_pipeline, &saved_task, &saved_target);
    assert_eq!(rebuilt_pipeline.stages.len(), 1);
    assert!(rebuilt_pipeline.on.is_some());

    assert_eq!(
        build_snapshot_tag(
            NaiveDate::from_ymd_opt(2026, 1, 2).unwrap(),
            TopicSnapshotFrequency::Daily
        ),
        "d20260102"
    );
    assert_eq!(
        build_snapshot_tag(
            NaiveDate::from_ymd_opt(2026, 1, 2).unwrap(),
            TopicSnapshotFrequency::Weekly
        ),
        "w202600"
    );
    assert_eq!(
        build_snapshot_tag(
            NaiveDate::from_ymd_opt(2026, 1, 2).unwrap(),
            TopicSnapshotFrequency::Monthly
        ),
        "m202601"
    );

    let daily = build_variables(
        NaiveDate::from_ymd_opt(2026, 1, 31).unwrap(),
        TopicSnapshotFrequency::Daily,
    );
    assert_eq!(daily.find("processStartYear"), Some(&Value::Int(2026)));
    assert_eq!(daily.find("processStartMonth"), Some(&Value::Int(1)));
    assert_eq!(daily.find("processStartDay"), Some(&Value::Int(31)));
    assert_eq!(
        daily.find("processStartDate"),
        Some(&Value::Date(NaiveDate::from_ymd_opt(2026, 1, 31).unwrap()))
    );
    assert_eq!(
        daily.find("processEndDate"),
        Some(&Value::Date(NaiveDate::from_ymd_opt(2026, 1, 31).unwrap()))
    );
    let weekly = build_variables(
        NaiveDate::from_ymd_opt(2026, 1, 31).unwrap(),
        TopicSnapshotFrequency::Weekly,
    );
    assert_eq!(
        weekly.find("processEndDate"),
        Some(&Value::Date(NaiveDate::from_ymd_opt(2026, 2, 6).unwrap()))
    );
    let monthly = build_variables(
        NaiveDate::from_ymd_opt(2026, 2, 10).unwrap(),
        TopicSnapshotFrequency::Monthly,
    );
    assert_eq!(
        monthly.find("processEndDate"),
        Some(&Value::Date(NaiveDate::from_ymd_opt(2026, 2, 28).unwrap()))
    );
    assert_eq!(monthly.find("processEndDay"), Some(&Value::Int(28)));
    let thirty_day_month = build_variables(
        NaiveDate::from_ymd_opt(2026, 4, 10).unwrap(),
        TopicSnapshotFrequency::Monthly,
    );
    assert_eq!(
        thirty_day_month.find("processEndDate"),
        Some(&Value::Date(NaiveDate::from_ymd_opt(2026, 4, 30).unwrap()))
    );
    let leap_february = build_variables(
        NaiveDate::from_ymd_opt(2024, 2, 10).unwrap(),
        TopicSnapshotFrequency::Monthly,
    );
    assert_eq!(
        leap_february.find("processEndDate"),
        Some(&Value::Date(NaiveDate::from_ymd_opt(2024, 2, 29).unwrap()))
    );
    let december = build_variables(
        NaiveDate::from_ymd_opt(2026, 12, 10).unwrap(),
        TopicSnapshotFrequency::Monthly,
    );
    assert_eq!(
        december.find("processEndDate"),
        Some(&Value::Date(NaiveDate::from_ymd_opt(2026, 12, 31).unwrap()))
    );
}

#[tokio::test]
async fn snapshot_scheduler_services_and_runtime() {
    let harness = setup().await;
    let (source, _target, _task, mut scheduler) = prepare_snapshot(&harness).await;
    let mut second = TopicSnapshotScheduler {
        topic_id: source.topic_id.clone(),
        target_topic_name: "orders_snapshot_2".into(),
        frequency: TopicSnapshotFrequency::Daily,
        enabled: false,
        ..TopicSnapshotScheduler::default()
    };
    let created_second = harness
        .schedulers
        .create(&mut second, &harness.context)
        .await
        .unwrap();
    assert!(!created_second.enabled);
    assert_eq!(created_second.version, 1);
    assert_eq!(created_second.tenant_id, TenantId::new("tenant-1"));
    assert_eq!(created_second.created_by.as_deref(), Some("u-1"));
    assert!(created_second.created_at.is_some());
    assert!(created_second.last_modified_at.is_some());

    let found = harness
        .schedulers
        .find_by_id(&scheduler.scheduler_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.scheduler_id, scheduler.scheduler_id);
    assert_eq!(found.frequency, TopicSnapshotFrequency::Weekly);
    assert_eq!(found.weekday.as_deref(), Some("sun"));
    assert_eq!(found.hour, Some(2));
    assert_eq!(found.minute, Some(30));
    assert_eq!(found.filter.as_ref().unwrap().filters.len(), 1);

    let by_topic = harness
        .schedulers
        .find_by_topic(&source.topic_id)
        .await
        .unwrap();
    assert_eq!(by_topic.len(), 2);
    let all = harness
        .schedulers
        .find_all(Some(&TenantId::new("tenant-1")))
        .await
        .unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(
        harness
            .schedulers
            .find_all(Some(&TenantId::new("other")))
            .await
            .unwrap()
            .len(),
        0
    );
    let enabled = harness.schedulers.find_all_enabled().await.unwrap();
    assert_eq!(enabled.len(), 1);
    assert_eq!(enabled[0].scheduler_id, scheduler.scheduler_id);

    let page = harness
        .schedulers
        .find_page_by_topic_and_frequency(&TopicSnapshotSchedulerCriteria {
            topic_id: Some(source.topic_id.clone()),
            frequency: Some(vec![TopicSnapshotFrequency::Weekly]),
            tenant_id: Some(TenantId::new("tenant-1")),
            page_number: 1,
            page_size: 10,
        })
        .await
        .unwrap();
    assert_eq!(page.item_count, 1);
    assert_eq!(page.data[0].scheduler_id, scheduler.scheduler_id);
    let page_daily = harness
        .schedulers
        .find_page_by_topic_and_frequency(&TopicSnapshotSchedulerCriteria {
            topic_id: Some(source.topic_id.clone()),
            frequency: Some(vec![
                TopicSnapshotFrequency::Daily,
                TopicSnapshotFrequency::Monthly,
            ]),
            tenant_id: Some(TenantId::new("tenant-1")),
            page_number: 1,
            page_size: 10,
        })
        .await
        .unwrap();
    assert_eq!(page_daily.item_count, 1);
    assert_eq!(page_daily.data[0].scheduler_id, created_second.scheduler_id);

    // Optimistic lock version conflict on update.
    let mut stale = found.clone();
    stale.version = 0;
    assert!(
        harness
            .schedulers
            .update(&mut stale, &harness.context)
            .await
            .is_err()
    );
    let mut update = found.clone();
    update.target_topic_name = "orders_snapshot_renamed".into();
    update.hour = Some(4);
    let updated = harness
        .schedulers
        .update(&mut update, &harness.context)
        .await
        .unwrap();
    assert_eq!(updated.version, 2);
    assert_eq!(updated.target_topic_name, "orders_snapshot_renamed");
    assert_eq!(updated.created_at, found.created_at);
    assert_eq!(updated.hour, Some(4));
    scheduler = updated.clone();

    // Tenant mismatch on delete.
    let mut delete_me = updated.clone();
    delete_me.scheduler_id = Default::default();
    delete_me.target_topic_name = "delete_me".into();
    let delete_me = harness
        .schedulers
        .create(&mut delete_me, &harness.context)
        .await
        .unwrap();
    let mut other_ctx = harness.context.clone();
    other_ctx.principal.tenant_id = TenantId::new("other");
    assert!(
        harness
            .schedulers
            .delete(&delete_me.scheduler_id, &other_ctx)
            .await
            .is_err()
    );
    let deleted = harness
        .schedulers
        .delete(&delete_me.scheduler_id, &harness.context)
        .await
        .unwrap();
    assert!(deleted.is_some());
    assert!(
        harness
            .schedulers
            .find_by_id(&delete_me.scheduler_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        harness
            .schedulers
            .delete(&delete_me.scheduler_id, &harness.context)
            .await
            .unwrap()
            .is_none()
    );

    // Job lock create/find/update and duplicate detection.
    let process_date = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    let mut lock = TopicSnapshotJobLock {
        scheduler_id: created_second.scheduler_id.clone(),
        frequency: TopicSnapshotFrequency::Daily,
        process_date: Some(process_date),
        status: TopicSnapshotJobLockStatus::Ready,
        ..TopicSnapshotJobLock::default()
    };
    let lock = harness
        .locks
        .create(&mut lock, &harness.context)
        .await
        .unwrap();
    assert!(!lock.lock_id.is_blank());
    assert_eq!(lock.row_count, 0);
    assert_eq!(lock.created_at, Some(harness.context.clock.now()));
    let found_lock = harness
        .locks
        .find_by_id(&lock.lock_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found_lock.process_date, Some(process_date));
    assert_eq!(found_lock.status, TopicSnapshotJobLockStatus::Ready);
    let same = harness
        .locks
        .find_by_scheduler_and_process_date(
            &created_second.scheduler_id,
            TopicSnapshotFrequency::Daily,
            process_date,
        )
        .await
        .unwrap();
    assert_eq!(same.unwrap().lock_id, lock.lock_id);
    let mut duplicate = TopicSnapshotJobLock {
        scheduler_id: created_second.scheduler_id.clone(),
        frequency: TopicSnapshotFrequency::Daily,
        process_date: Some(process_date),
        ..TopicSnapshotJobLock::default()
    };
    assert!(
        harness
            .locks
            .create(&mut duplicate, &harness.context)
            .await
            .is_err()
    );
    let mut updating = found_lock.clone();
    updating.row_count = 5;
    updating.status = TopicSnapshotJobLockStatus::Success;
    let updated_lock = harness
        .locks
        .update(&mut updating, &harness.context)
        .await
        .unwrap();
    assert_eq!(updated_lock.row_count, 5);
    assert_eq!(updated_lock.status, TopicSnapshotJobLockStatus::Success);
    assert!(
        harness
            .locks
            .find_by_id(&Default::default())
            .await
            .unwrap()
            .is_none()
    );

    // Scheduler jobs registrar and scan runtime.
    assert_eq!(
        previous_process_date(
            NaiveDate::from_ymd_opt(2026, 1, 2).unwrap(),
            TopicSnapshotFrequency::Daily
        ),
        NaiveDate::from_ymd_opt(2026, 1, 1).unwrap()
    );
    assert_eq!(
        previous_process_date(
            NaiveDate::from_ymd_opt(2026, 1, 7).unwrap(),
            TopicSnapshotFrequency::Weekly
        ),
        NaiveDate::from_ymd_opt(2025, 12, 28).unwrap()
    );
    assert_eq!(
        previous_process_date(
            NaiveDate::from_ymd_opt(2026, 3, 15).unwrap(),
            TopicSnapshotFrequency::Monthly
        ),
        NaiveDate::from_ymd_opt(2026, 2, 1).unwrap()
    );
    let job = create_job(&scheduler).unwrap().unwrap();
    assert_eq!(job.frequency, TopicSnapshotFrequency::Weekly);
    assert_eq!(job.version, scheduler.version);
    let mut missing_topic = scheduler.clone();
    missing_topic.topic_id = Default::default();
    assert!(create_job(&missing_topic).unwrap().is_none());

    let jobs = Arc::new(TopicSnapshotJobs::new());
    let runtime = Arc::new(TopicSnapshotSchedulerRuntime::new(
        harness.schedulers.clone(),
        jobs.clone(),
    ));
    let scheduled = runtime
        .register_scheduler(&scheduler)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(scheduled.scheduler_id, scheduler.scheduler_id);
    assert!(jobs.get_job(&scheduler.scheduler_id).is_some());
    assert!(!jobs.should_put_job(&scheduler.scheduler_id, scheduler.version));
    assert!(jobs.should_put_job(&scheduler.scheduler_id, scheduler.version + 1));
    // Scan only registers enabled schedulers, removes disabled ones from registrar.
    let registered = runtime.scan().await.unwrap();
    assert!(
        registered
            .iter()
            .all(|job| job.scheduler_id != created_second.scheduler_id)
    );
    assert_eq!(
        jobs.get_job(&scheduler.scheduler_id).unwrap().scheduler_id,
        scheduler.scheduler_id
    );
    jobs.remove_jobs_but(&[scheduler.scheduler_id.clone()]);
    assert!(jobs.get_job(&scheduler.scheduler_id).is_some());
    let disabled_job = create_job(&created_second).unwrap().unwrap();
    jobs.put_job(disabled_job.clone());
    jobs.remove_jobs_but(&[scheduler.scheduler_id.clone()]);
    assert!(jobs.get_job(&created_second.scheduler_id).is_none());
    assert!(
        runtime
            .register_scheduler(&created_second)
            .await
            .unwrap()
            .is_none()
    );
    jobs.clear_jobs();
    assert!(jobs.all().is_empty());
    let mut disabled_updated = created_second.clone();
    disabled_updated.version = 1;
    let mut disabled_updated = harness
        .schedulers
        .update(&mut disabled_updated, &harness.context)
        .await
        .unwrap();
    disabled_updated.enabled = true;
    disabled_updated.version = 1;
    let registered_second = runtime
        .register_scheduler(&disabled_updated)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(registered_second.scheduler_id, created_second.scheduler_id);
    let handle = runtime.clone().spawn_interval(Duration::from_millis(5));
    tokio::time::sleep(Duration::from_millis(30)).await;
    handle.abort();
    assert!(
        jobs.get_job(&scheduler.scheduler_id).is_some()
            || jobs.get_job(&created_second.scheduler_id).is_some()
    );
}

#[tokio::test]
async fn snapshot_runner_creates_tasks_and_catches_pipeline_output() {
    let harness = setup().await;
    let (source, target, task, scheduler) = prepare_snapshot(&harness).await;
    insert_row(
        &harness,
        "orders",
        &[
            ("key", Value::String("a".into())),
            ("amount", Value::Int(5)),
        ],
    )
    .await;
    insert_row(
        &harness,
        "orders",
        &[
            ("key", Value::String("b".into())),
            ("amount", Value::Int(15)),
        ],
    )
    .await;
    insert_row(
        &harness,
        "orders",
        &[
            ("key", Value::String("c".into())),
            ("amount", Value::Int(25)),
        ],
    )
    .await;

    let runner = snapshot_runner(&harness);
    let process_date = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    let result = runner
        .run_job(&scheduler.scheduler_id, process_date)
        .await
        .unwrap();
    assert!(result.locked);
    assert_eq!(result.task_count, 2);
    assert_eq!(result.processed_count, 2);
    assert_eq!(result.status, Some(TopicSnapshotJobLockStatus::Success));
    assert!(result.lock_id.is_some());

    let target_rows = read_rows(&harness, &target).await;
    assert_eq!(target_rows.len(), 2);
    let keys = target_rows
        .iter()
        .filter_map(|row| row.get("key").and_then(Value::as_str))
        .collect::<Vec<_>>();
    assert!(keys.contains(&"b"));
    assert!(keys.contains(&"c"));
    for row in &target_rows {
        assert_eq!(
            row.get("snapshottag").and_then(Value::as_str),
            Some("w202600")
        );
        assert!(row.contains_key("id_"));
        assert!(row.contains_key("tenant_id_"));
    }
    let task_rows = read_rows(&harness, &task).await;
    assert_eq!(task_rows.len(), 2, "task={task_rows:?}");
    for row in &task_rows {
        assert_eq!(row.get("status").and_then(Value::as_str), Some("processed"));
        assert_eq!(
            row.get("schedulerid").and_then(Value::as_str),
            Some(scheduler.scheduler_id.as_str())
        );
        assert_eq!(
            row.get("jobid").and_then(Value::as_str),
            result.lock_id.as_deref()
        );
        assert!(row.get("originaldataid").and_then(Value::as_i64).is_some());
    }
    let lock = harness
        .locks
        .find_by_id(&ng::model::TopicSnapshotJobLockId::new(
            result.lock_id.clone().unwrap(),
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lock.row_count, 2);
    assert_eq!(lock.status, TopicSnapshotJobLockStatus::Success);

    // Same scheduler/process date is deduplicated by lock.
    let duplicate = runner
        .run_job(&scheduler.scheduler_id, process_date)
        .await
        .unwrap();
    assert!(!duplicate.locked);
    assert_eq!(duplicate.task_count, 0);
    assert_eq!(duplicate.processed_count, 0);
    assert_eq!(duplicate.status, Some(TopicSnapshotJobLockStatus::Success));

    // Ad-hoc rerun for another day works; same day is rejected.
    let other_date = NaiveDate::from_ymd_opt(2026, 1, 8).unwrap();
    let adhoc = runner
        .adhoc(&scheduler.scheduler_id, other_date)
        .await
        .unwrap();
    assert_eq!(adhoc.status, Some(TopicSnapshotJobLockStatus::Success));
    assert!(
        runner
            .adhoc(&scheduler.scheduler_id, other_date)
            .await
            .is_err()
    );
    let _ = (&source, &harness.data);

    // Scheduler with no matching rows completes without running the task scan.
    let empty_scheduler = {
        let mut scheduler = scheduler.clone();
        scheduler.scheduler_id = Default::default();
        scheduler.filter = Some(filter_amount_more_than(&source, 1000));
        scheduler.frequency = TopicSnapshotFrequency::Daily;
        harness
            .schedulers
            .create(&mut scheduler, &harness.context)
            .await
            .unwrap()
    };
    let empty = runner
        .run_job(
            &empty_scheduler.scheduler_id,
            NaiveDate::from_ymd_opt(2026, 2, 1).unwrap(),
        )
        .await
        .unwrap();
    assert!(empty.locked);
    assert_eq!(empty.task_count, 0);
    assert_eq!(empty.processed_count, 0);
    assert_eq!(empty.status, Some(TopicSnapshotJobLockStatus::Success));
    assert!(read_rows(&harness, &target).await.len() >= 2);
}

#[tokio::test]
async fn snapshot_runner_marks_lock_failed_when_pipeline_missing() {
    let harness = setup().await;
    let (source, _target, _task, mut scheduler) = prepare_snapshot(&harness).await;
    insert_row(
        &harness,
        "orders",
        &[
            ("key", Value::String("a".into())),
            ("amount", Value::Int(15)),
        ],
    )
    .await;
    scheduler.scheduler_id = Default::default();
    scheduler.pipeline_id = None;
    scheduler.frequency = TopicSnapshotFrequency::Daily;
    let broken = harness
        .schedulers
        .create(&mut scheduler, &harness.context)
        .await
        .unwrap();
    let runner = snapshot_runner(&harness);
    let process_date = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    assert!(
        runner
            .run_job(&broken.scheduler_id, process_date)
            .await
            .is_err()
    );
    let lock = harness
        .locks
        .find_by_scheduler_and_process_date(&broken.scheduler_id, broken.frequency, process_date)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lock.status, TopicSnapshotJobLockStatus::Fail);
    let _ = source;
}

#[allow(dead_code)]
fn _keep_imports(_: Criteria, _: Pageable, _: NaiveDateTime) {}
