use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;
use bigdecimal::BigDecimal;
use chrono::NaiveDate;
use serde_json::json;

use ng::backend::memory::MemoryStorage;
use ng::data::metadata_schema;
use ng::data::storage_bridge::parameter::CompiledParameterKind;
use ng::data::storage_bridge::{CompiledParameter, PipelineVariables};
use ng::data::{
    DataContext, DataError, FixedClock, IdGenerator, PipelineService, Principal,
    SequenceIdGenerator, StaticStorageResolver, TopicDataService, TopicSchema, TopicService,
};
use ng::kernel::action::delete::run_delete_action;
use ng::kernel::action::read::run_read_action;
use ng::kernel::action::system::run_system_action;
use ng::kernel::action::write::run_write_action;
use ng::kernel::action::{ActionExecution, create_action_log_without_uid};
use ng::kernel::compile::{
    CompiledAction, build_compile_context, compile_pipeline_with_context,
};
use ng::kernel::compile::action::compile_action;
use ng::kernel::topic_snapshot::scheduler::build_page_criteria;
use ng::kernel::topic_snapshot::{
    TopicSnapshotRunResult, as_snapshot_task_topic_name, build_snapshot_tag,
    build_task_topic_factors, build_target_topic_factors, build_variables,
    create_snapshot_pipeline, create_snapshot_target_topic, create_snapshot_task_topic, create_job,
    deserialize_job_lock, deserialize_scheduler, previous_process_date, serialize_job_lock,
    serialize_scheduler,
};
use ng::kernel::{
    Engine, ExternalWriter, ExternalWriterParams, ExternalWriterRegistry, KernelConfig,
    KernelError, KernelRuntime, MonitorLogSink, PipelineMonitorLogDataService, PipelineSurface,
    SnapshotJob, TopicSnapshotJobLockService, TopicSnapshotJobs, TopicSnapshotRunner,
    TopicSnapshotSchedulerRuntime, TopicSnapshotSchedulerService, TriggerRequest, build_router,
};
use ng::kernel::surface::agent::{
    AgentPipelineYaml, build_pipeline_from_agent, find_agent_view_by_name, load_agent_view,
};
use ng::model::{
    AccumulateMode, AggregateArithmetic, AlarmActionSeverity, Factor, FactorId, FactorType,
    MappingFactor,
    MonitorLogAction, MonitorLogStatus, Page, Parameter, ParameterCondition,
    PipelineId,
    ParameterExpression, ParameterExpressionOperator, ParameterJoint, ParameterJointType,
    Pipeline, PipelineAction, PipelineMonitorLog, PipelineStage, PipelineTriggerType, PipelineUnit,
    Row, TenantId, Topic, TopicId, TopicKind, TopicSnapshotFrequency, TopicSnapshotJobLock,
    TopicSnapshotJobLockStatus, TopicSnapshotScheduler, TopicSnapshotSchedulerCriteria,
    TopicSnapshotSchedulerId, TopicType, UserId, Value,
};
use ng::storage::{
    BackendKind, Condition, ConstraintKind, Criteria, DeleteRequest, Expr, FindRequest, PageRequest,
    SchemaChange, Storage, StorageCapabilities, StorageError, StorageOps, StorageSession, TableRef,
    UpdateRequest,
};

// ---------------------------------------------------------------------------
// Tracing capture for asynchronous error logging paths.
// ---------------------------------------------------------------------------

static TRACE_EVENTS: OnceLock<Arc<Mutex<Vec<String>>>> = OnceLock::new();

struct CaptureVisitor {
    fields: Vec<String>,
}

impl tracing::field::Visit for CaptureVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.fields
            .push(format!("{}={value:?}", field.name()));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.fields.push(format!("{}={value}", field.name()));
    }
}

struct CaptureSubscriber {
    events: Arc<Mutex<Vec<String>>>,
}

impl tracing::Subscriber for CaptureSubscriber {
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
        let mut visitor = CaptureVisitor { fields: Vec::new() };
        event.record(&mut visitor);
        self.events.lock().unwrap().push(visitor.fields.join(" "));
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

fn install_tracing() -> Arc<Mutex<Vec<String>>> {
    TRACE_EVENTS
        .get_or_init(|| {
            let events = Arc::new(Mutex::new(Vec::new()));
            let _ = tracing::subscriber::set_global_default(CaptureSubscriber {
                events: events.clone(),
            });
            tracing::callsite::rebuild_interest_cache();
            events
        })
        .clone()
}

async fn wait_for_trace_event(substring: &str) {
    let events = install_tracing();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.contains(substring))
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for tracing event containing {substring:?}; events={:?}",
            *events.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

// ---------------------------------------------------------------------------
// Shared harness
// ---------------------------------------------------------------------------

struct RecordingSink {
    logs: Mutex<Vec<PipelineMonitorLog>>,
    failure: Option<String>,
}

impl RecordingSink {
    fn ok() -> Arc<Self> {
        Arc::new(Self {
            logs: Mutex::new(Vec::new()),
            failure: None,
        })
    }

    fn failing(message: &str) -> Arc<Self> {
        Arc::new(Self {
            logs: Mutex::new(Vec::new()),
            failure: Some(message.to_string()),
        })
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
        if let Some(message) = &self.failure {
            return Err(KernelError::MonitorLog {
                message: message.clone(),
            });
        }
        self.logs.lock().unwrap().push(log);
        Ok(())
    }
}

struct Harness {
    data: Arc<dyn Storage>,
    metadata: Arc<MemoryStorage>,
    context: DataContext,
    topics: Arc<TopicService>,
    pipelines: Arc<PipelineService>,
    schedulers: Arc<TopicSnapshotSchedulerService>,
    locks: Arc<TopicSnapshotJobLockService>,
    writers: Arc<ExternalWriterRegistry>,
    runtime: Arc<KernelRuntime>,
    sink: Arc<RecordingSink>,
    engine: Engine,
    config: KernelConfig,
}

async fn setup_with_storages(
    data: Arc<dyn Storage>,
    metadata: Arc<MemoryStorage>,
    config: KernelConfig,
) -> Harness {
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
    let metadata_storage: Arc<dyn Storage> = metadata.clone();
    let topics = Arc::new(TopicService::new(metadata_storage.clone(), resolver.clone()));
    let pipelines = Arc::new(PipelineService::new(metadata_storage.clone()));
    let schedulers = Arc::new(TopicSnapshotSchedulerService::new(metadata_storage.clone()));
    let locks = Arc::new(TopicSnapshotJobLockService::new(metadata_storage));
    let writers = Arc::new(ExternalWriterRegistry::new());
    let runtime = Arc::new(KernelRuntime::new(
        topics.clone(),
        pipelines.clone(),
        resolver,
        writers.clone(),
        config.clone(),
    ));
    let sink = RecordingSink::ok();
    let engine = Engine::with_monitor_sink(runtime.clone(), context.clone(), sink.clone());
    Harness {
        data,
        metadata,
        context,
        topics,
        pipelines,
        schedulers,
        locks,
        writers,
        runtime,
        sink,
        engine,
        config,
    }
}

async fn setup_with_config(config: KernelConfig) -> Harness {
    let data = Arc::new(MemoryStorage::new());
    let metadata = Arc::new(MemoryStorage::new());
    setup_with_storages(data, metadata, config).await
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

fn condition(
    left: Parameter,
    operator: ParameterExpressionOperator,
    right: Option<Parameter>,
) -> ParameterCondition {
    ParameterCondition::Expression(ParameterExpression {
        left: Some(left),
        operator: Some(operator),
        right,
    })
}

fn joint(filters: Vec<ParameterCondition>) -> ParameterJoint {
    ParameterJoint {
        joint_type: ParameterJointType::And,
        filters,
    }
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

async fn insert_row(harness: &Harness, topic_name: &str, values: &[(&str, Value)]) -> i64 {
    let mut row = Row::new();
    for (key, value) in values {
        row.insert((*key).to_string(), value.clone());
    }
    harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            topic_name, row, "tenant-1",
        ))
        .await
        .unwrap()
        .internal_data_id
}

async fn read_rows(harness: &Harness, topic: &Topic) -> Vec<Row> {
    let schema = harness
        .topics
        .schema_by_id(&topic.topic_id)
        .await
        .unwrap()
        .unwrap();
    TopicDataService::with_storage(schema, harness.data.clone(), None, harness.context.clone())
        .find(&Criteria::empty())
        .await
        .unwrap()
}

// ---------------------------------------------------------------------------
// Scripted storage wrapper used to exercise conflict/race/error branches.
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum SessionFindMode {
    #[default]
    Normal,
    HideRows,
    DuplicateRows,
    Error,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InsertErrorKind {
    Constraint,
    Backend,
}

struct ScriptedState {
    update_zero: AtomicUsize,
    update_apply_zero: AtomicUsize,
    delete_zero: AtomicUsize,
    update_override: Mutex<Option<u64>>,
    delete_override: Mutex<Option<u64>>,
    session_find_mode: Mutex<SessionFindMode>,
    session_find_one_none: AtomicBool,
    session_update_zero: AtomicBool,
    session_commit_error: AtomicBool,
    find_error_message: Mutex<Option<String>>,
    find_error_after: AtomicUsize,
    find_table_error: Mutex<Option<(String, String)>>,
    find_one_error_message: Mutex<Option<String>>,
    find_one_table_error: Mutex<Option<(String, String)>>,
    find_one_table_error_after: Mutex<Option<(String, String, usize)>>,
    page_error_message: Mutex<Option<String>>,
    exists_error_message: Mutex<Option<String>>,
    update_error_message: Mutex<Option<String>>,
    delete_error_message: Mutex<Option<String>>,
    begin_error_message: Mutex<Option<String>>,
    session_find_one_error_message: Mutex<Option<String>>,
    session_insert_error_message: Mutex<Option<String>>,
    session_update_error_message: Mutex<Option<String>>,
    find_one_none_table: Mutex<Option<String>>,
    insert_error: Mutex<Option<(String, InsertErrorKind)>>,
    insert_error_after: Mutex<Option<(String, usize)>>,
    projection_key_override: Mutex<Option<String>>,
    op_index: AtomicUsize,
    fail_at_op: AtomicUsize,
}

impl ScriptedState {
    fn check_fail(&self) -> Result<(), StorageError> {
        let index = self.op_index.fetch_add(1, Ordering::SeqCst);
        if index == self.fail_at_op.load(Ordering::SeqCst) {
            return Err(StorageError::backend(
                BackendKind::Memory,
                "scripted-op-boom",
                false,
            ));
        }
        Ok(())
    }
}

impl Default for ScriptedState {
    fn default() -> Self {
        Self {
            update_zero: AtomicUsize::new(0),
            update_apply_zero: AtomicUsize::new(0),
            delete_zero: AtomicUsize::new(0),
            update_override: Mutex::new(None),
            delete_override: Mutex::new(None),
            session_find_mode: Mutex::new(SessionFindMode::Normal),
            session_find_one_none: AtomicBool::new(false),
            session_update_zero: AtomicBool::new(false),
            session_commit_error: AtomicBool::new(false),
            find_error_message: Mutex::new(None),
            find_error_after: AtomicUsize::new(0),
            find_table_error: Mutex::new(None),
            find_one_error_message: Mutex::new(None),
            find_one_table_error: Mutex::new(None),
            find_one_table_error_after: Mutex::new(None),
            page_error_message: Mutex::new(None),
            exists_error_message: Mutex::new(None),
            update_error_message: Mutex::new(None),
            delete_error_message: Mutex::new(None),
            begin_error_message: Mutex::new(None),
            session_find_one_error_message: Mutex::new(None),
            session_insert_error_message: Mutex::new(None),
            session_update_error_message: Mutex::new(None),
            find_one_none_table: Mutex::new(None),
            insert_error: Mutex::new(None),
            insert_error_after: Mutex::new(None),
            projection_key_override: Mutex::new(None),
            op_index: AtomicUsize::new(0),
            fail_at_op: AtomicUsize::new(usize::MAX),
        }
    }
}

struct ScriptedStorage {
    inner: Arc<MemoryStorage>,
    state: Arc<ScriptedState>,
}

impl ScriptedStorage {
    fn new(inner: Arc<MemoryStorage>) -> Self {
        Self {
            inner,
            state: Arc::new(ScriptedState::default()),
        }
    }

    fn state(&self) -> &ScriptedState {
        &self.state
    }

    fn set_fail_at_op(&self, index: Option<usize>) {
        self.state.op_index.store(0, Ordering::SeqCst);
        self.state
            .fail_at_op
            .store(index.unwrap_or(usize::MAX), Ordering::SeqCst);
    }
}

struct ScriptedSession {
    inner: Box<dyn StorageSession>,
    state: Arc<ScriptedState>,
}

#[async_trait]
impl StorageOps for ScriptedStorage {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        self.state.check_fail()?;
        if let Some((table, message)) = self.state.find_table_error.lock().unwrap().clone()
            && request.table.name == table
        {
            return Err(StorageError::backend(BackendKind::Memory, message, false));
        }
        let message = self.state.find_error_message.lock().unwrap().clone();
        if let Some(message) = message {
            return Err(StorageError::backend(BackendKind::Memory, message, false));
        }
        let after = self.state.find_error_after.load(Ordering::SeqCst);
        if after > 0 {
            let previous = self.state.find_error_after.fetch_sub(1, Ordering::SeqCst);
            if previous == 1 {
                return Err(StorageError::backend(
                    BackendKind::Memory,
                    "find-after-boom",
                    false,
                ));
            }
        }
        let projection_key = self.state.projection_key_override.lock().unwrap().clone();
        if let Some(key) = projection_key
            && matches!(request.selection, ng::storage::Selection::Columns(_))
        {
            let rows = self.inner.find(request).await?;
            return Ok(rows
                .into_iter()
                .map(|row| {
                    let value = row.values().next().cloned().unwrap_or(Value::Null);
                    let mut output = Row::new();
                    output.insert(key.clone(), value);
                    output
                })
                .collect());
        }
        self.inner.find(request).await
    }

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError> {
        self.state.check_fail()?;
        {
            let mut guard = self.state.find_one_table_error_after.lock().unwrap();
            if let Some((table, message, remaining)) = guard.as_mut()
                && request.table.name == *table
            {
                *remaining = remaining.saturating_sub(1);
                if *remaining == 0 {
                    let message = message.clone();
                    drop(guard);
                    return Err(StorageError::backend(BackendKind::Memory, message, false));
                }
            }
        }
        if let Some((table, message)) = self.state.find_one_table_error.lock().unwrap().clone()
            && request.table.name == table
        {
            return Err(StorageError::backend(BackendKind::Memory, message, false));
        }
        let message = self
            .state
            .find_one_error_message
            .lock()
            .unwrap()
            .clone();
        if let Some(message) = message {
            return Err(StorageError::backend(BackendKind::Memory, message, false));
        }
        let suppress = {
            let guard = self.state.find_one_none_table.lock().unwrap();
            match guard.as_ref() {
                Some(table) => *table == request.table.name,
                None => false,
            }
        };
        if suppress {
            return Ok(None);
        }
        self.inner.find_one(request).await
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        self.state.check_fail()?;
        if let Some(message) = self.state.page_error_message.lock().unwrap().clone() {
            return Err(StorageError::backend(BackendKind::Memory, message, false));
        }
        self.inner.page(request).await
    }

    async fn count(&self, request: &ng::storage::CountRequest) -> Result<u64, StorageError> {
        self.state.check_fail()?;
        self.inner.count(request).await
    }

    async fn exists(
        &self,
        table: &TableRef,
        criteria: &Criteria,
    ) -> Result<bool, StorageError> {
        self.state.check_fail()?;
        if let Some(message) = self.state.exists_error_message.lock().unwrap().clone() {
            return Err(StorageError::backend(BackendKind::Memory, message, false));
        }
        self.inner.exists(table, criteria).await
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        self.state.check_fail()?;
        {
            let mut guard = self.state.insert_error_after.lock().unwrap();
            if let Some((name, remaining)) = guard.as_mut()
                && *name == table.name
            {
                *remaining = remaining.saturating_sub(1);
                if *remaining == 0 {
                    *guard = None;
                    return Err(StorageError::backend(
                        BackendKind::Memory,
                        "insert-after-boom",
                        false,
                    ));
                }
            }
        }
        let error_kind = {
            let guard = self.state.insert_error.lock().unwrap();
            match guard.as_ref() {
                Some((name, kind)) if *name == table.name => Some(*kind),
                _ => None,
            }
        };
        if let Some(kind) = error_kind {
            return Err(match kind {
                InsertErrorKind::Constraint => StorageError::Constraint {
                    kind: ConstraintKind::Unique,
                    constraint: None,
                    message: "unique conflict".into(),
                },
                InsertErrorKind::Backend => {
                    StorageError::backend(BackendKind::Memory, "insert boom", false)
                }
            });
        }
        self.inner.insert(table, row).await
    }

    async fn insert_many(
        &self,
        table: &TableRef,
        rows: &[Row],
    ) -> Result<u64, StorageError> {
        self.state.check_fail()?;
        self.inner.insert_many(table, rows).await
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        self.state.check_fail()?;
        if let Some(message) = self.state.update_error_message.lock().unwrap().clone() {
            return Err(StorageError::backend(BackendKind::Memory, message, false));
        }
        if let Some(count) = *self.state.update_override.lock().unwrap() {
            return Ok(count);
        }
        if self
            .state
            .update_zero
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                if value > 0 { Some(value - 1) } else { None }
            })
            .is_ok()
        {
            return Ok(0);
        }
        if self
            .state
            .update_apply_zero
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                if value > 0 { Some(value - 1) } else { None }
            })
            .is_ok()
        {
            self.inner.update(request).await?;
            return Ok(0);
        }
        self.inner.update(request).await
    }

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError> {
        self.state.check_fail()?;
        if let Some(message) = self.state.delete_error_message.lock().unwrap().clone() {
            return Err(StorageError::backend(BackendKind::Memory, message, false));
        }
        if let Some(count) = *self.state.delete_override.lock().unwrap() {
            return Ok(count);
        }
        if self
            .state
            .delete_zero
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                if value > 0 { Some(value - 1) } else { None }
            })
            .is_ok()
        {
            return Ok(0);
        }
        self.inner.delete(request).await
    }
}

#[async_trait]
impl Storage for ScriptedStorage {
    fn capabilities(&self) -> StorageCapabilities {
        self.inner.capabilities()
    }

    async fn begin(&self) -> Result<Box<dyn StorageSession>, StorageError> {
        self.state.check_fail()?;
        if let Some(message) = self.state.begin_error_message.lock().unwrap().clone() {
            return Err(StorageError::backend(BackendKind::Memory, message, false));
        }
        Ok(Box::new(ScriptedSession {
            inner: self.inner.begin().await?,
            state: self.state.clone(),
        }))
    }

    async fn apply_schema(&self, change: &SchemaChange) -> Result<(), StorageError> {
        self.state.check_fail()?;
        self.inner.apply_schema(change).await
    }

    async fn describe_table(
        &self,
        table: &TableRef,
    ) -> Result<Option<ng::storage::TableSpec>, StorageError> {
        self.state.check_fail()?;
        self.inner.describe_table(table).await
    }

    async fn truncate(&self, table: &TableRef) -> Result<(), StorageError> {
        self.state.check_fail()?;
        self.inner.truncate(table).await
    }

    async fn health_check(&self) -> Result<(), StorageError> {
        self.state.check_fail()?;
        self.inner.health_check().await
    }
}

#[async_trait]
impl StorageOps for ScriptedSession {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        self.state.check_fail()?;
        let mode = *self.state.session_find_mode.lock().unwrap();
        match mode {
            SessionFindMode::Normal => self.inner.find(request).await,
            SessionFindMode::HideRows => Ok(Vec::new()),
            SessionFindMode::DuplicateRows => {
                let rows = self.inner.find(request).await?;
                if let Some(first) = rows.first().cloned() {
                    Ok(vec![first.clone(), first])
                } else {
                    Ok(Vec::new())
                }
            }
            SessionFindMode::Error => Err(StorageError::backend(
                BackendKind::Memory,
                "session find failed",
                false,
            )),
        }
    }

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError> {
        self.state.check_fail()?;
        if let Some(message) = self
            .state
            .session_find_one_error_message
            .lock()
            .unwrap()
            .clone()
        {
            return Err(StorageError::backend(BackendKind::Memory, message, false));
        }
        if self.state.session_find_one_none.load(Ordering::SeqCst) {
            return Ok(None);
        }
        self.inner.find_one(request).await
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        self.state.check_fail()?;
        self.inner.page(request).await
    }

    async fn count(&self, request: &ng::storage::CountRequest) -> Result<u64, StorageError> {
        self.state.check_fail()?;
        self.inner.count(request).await
    }

    async fn exists(
        &self,
        table: &TableRef,
        criteria: &Criteria,
    ) -> Result<bool, StorageError> {
        self.state.check_fail()?;
        self.inner.exists(table, criteria).await
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        self.state.check_fail()?;
        if let Some(message) = self
            .state
            .session_insert_error_message
            .lock()
            .unwrap()
            .clone()
        {
            return Err(StorageError::backend(BackendKind::Memory, message, false));
        }
        self.inner.insert(table, row).await
    }

    async fn insert_many(
        &self,
        table: &TableRef,
        rows: &[Row],
    ) -> Result<u64, StorageError> {
        self.state.check_fail()?;
        self.inner.insert_many(table, rows).await
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        self.state.check_fail()?;
        if let Some(message) = self
            .state
            .session_update_error_message
            .lock()
            .unwrap()
            .clone()
        {
            return Err(StorageError::backend(BackendKind::Memory, message, false));
        }
        if self.state.session_update_zero.load(Ordering::SeqCst) {
            return Ok(0);
        }
        self.inner.update(request).await
    }

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError> {
        self.state.check_fail()?;
        self.inner.delete(request).await
    }
}

#[async_trait]
impl StorageSession for ScriptedSession {
    async fn commit(&mut self) -> Result<(), StorageError> {
        self.state.check_fail()?;
        if self.state.session_commit_error.load(Ordering::SeqCst) {
            return Err(StorageError::backend(BackendKind::Memory, "commit failed", false));
        }
        self.inner.commit().await
    }

    async fn rollback(&mut self) -> Result<(), StorageError> {
        self.state.check_fail()?;
        self.inner.rollback().await
    }
}

// ---------------------------------------------------------------------------
// Error, runtime, compile and action helper coverage
// ---------------------------------------------------------------------------

#[tokio::test]
async fn kernel_error_runtime_service_and_action_fallback_paths() {
    let harness = setup().await;

    // KernelError constructors and storage-error conversion.
    assert_eq!(
        KernelError::compile("bad"),
        KernelError::Compile {
            message: "bad".into()
        }
    );
    assert_eq!(
        KernelError::runtime("boom"),
        KernelError::Runtime {
            message: "boom".into()
        }
    );
    assert_eq!(
        KernelError::action("a1", "boom"),
        KernelError::Action {
            action_id: "a1".into(),
            message: "boom".into()
        }
    );
    assert_eq!(
        KernelError::writer("boom"),
        KernelError::Writer {
            message: "boom".into()
        }
    );
    let storage_error = StorageError::invalid_criteria("bad criteria");
    let converted: KernelError = storage_error.clone().into();
    assert_eq!(
        converted,
        KernelError::Data(DataError::Storage(storage_error))
    );

    // Compiler config accessor and storage service getters.
    assert_eq!(harness.runtime.compiler.config(), &harness.runtime.config);
    harness.schedulers.storage().health_check().await.unwrap();
    harness.locks.storage().health_check().await.unwrap();

    // topic_data_service errors for missing data source and resolver failure.
    let no_source = Topic {
        name: "no_source".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        factors: vec![factor("key", FactorType::Text)],
        ..Topic::default()
    };
    let no_source_schema = Arc::new(TopicSchema::new(no_source).unwrap());
    let error = harness
        .runtime
        .topic_data_service(&no_source_schema, &harness.context)
        .await
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("Data source is not defined"),
        "{error}"
    );
    let mut missing_source = topic(
        "missing_source",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    missing_source.data_source_id = Some("missing-ds".into());
    let missing_schema = Arc::new(TopicSchema::new(missing_source).unwrap());
    let error = harness
        .runtime
        .topic_data_service(&missing_schema, &harness.context)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, KernelError::Data(_)), "{error}");

    // Build a system action (CopyToMemory) and a write action (InsertRow).
    let source = create_topic(
        &harness,
        topic(
            "fallback_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let target = create_topic(
        &harness,
        topic(
            "fallback_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let system_pipeline = pipeline_with_actions(
        &source.topic_id,
        "system-only",
        vec![PipelineAction::CopyToMemory {
            action_id: Default::default(),
            variable_name: "copied".into(),
            source: Some(Parameter::constant("x")),
        }],
    );
    let compiled_system = harness
        .runtime
        .compiler
        .compile(&system_pipeline)
        .await
        .unwrap();
    let system_action = compiled_system.stages[0].units[0].actions[0].clone();
    let write_pipeline = pipeline_with_actions(
        &source.topic_id,
        "write-only",
        vec![PipelineAction::InsertRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            accumulate_mode: AccumulateMode::Standard,
            mapping: vec![MappingFactor {
                source: Some(Parameter::constant("k")),
                factor_id: factor_id(&target, "key").into(),
                arithmetic: None,
            }],
        }],
    );
    let compiled_write = harness
        .runtime
        .compiler
        .compile(&write_pipeline)
        .await
        .unwrap();
    let write_action = compiled_write.stages[0].units[0].actions[0].clone();

    let mut variables = PipelineVariables::new(None, None);
    let mut triggered = Vec::new();
    let mut log = create_action_log_without_uid(&system_action);
    let mut exec = ActionExecution {
        runtime: harness.runtime.as_ref(),
        data_context: &harness.context,
        trace_id: "trace",
        variables: &mut variables,
        triggered: &mut triggered,
        log: &mut log,
        config: &harness.config,
    };
    let error = run_read_action(&system_action, &mut exec).await.unwrap_err();
    assert!(error.to_string().contains("not a read action"), "{error}");
    let error = run_write_action(&system_action, &mut exec).await.unwrap_err();
    assert!(error.to_string().contains("not a write action"), "{error}");
    let error = run_delete_action(&system_action, &mut exec).await.unwrap_err();
    assert!(error.to_string().contains("not a delete action"), "{error}");
    let error = run_system_action(&write_action, &mut exec).await.unwrap_err();
    assert!(
        error.to_string().contains("not a system action"),
        "{error}"
    );
}

fn copy_action(variable_name: &str, source_constant: &str) -> CompiledAction {
    CompiledAction::CopyToMemory {
        action_id: "copy".into(),
        defined_as: json!(null),
        variable_name: variable_name.into(),
        source: CompiledParameter {
            kind: CompiledParameterKind::Constant("value".into()),
            condition: None,
        },
        source_constant: Some(source_constant.into()),
    }
}

struct CaptureWriter {
    calls: Mutex<Vec<ExternalWriterParams>>,
}

impl CaptureWriter {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl ExternalWriter for CaptureWriter {
    async fn run(&self, params: ExternalWriterParams) -> Result<bool, KernelError> {
        self.calls.lock().unwrap().push(params);
        Ok(true)
    }
}

#[tokio::test]
async fn copy_to_memory_plain_trace_and_zero_timeout_writer_paths() {
    let harness = setup().await;
    let mut variables = PipelineVariables::new(None, None);
    variables.put("plain_src", Value::String("v".into()));
    variables.put_with_from("trace_src", Value::String("src".into()), "orders.items");

    let mut triggered = Vec::new();
    let mut log = MonitorLogAction::default();
    let action = copy_action("dest_plain", "{plain_src}");
    {
        let mut exec = ActionExecution {
            runtime: harness.runtime.as_ref(),
            data_context: &harness.context,
            trace_id: "trace",
            variables: &mut variables,
            triggered: &mut triggered,
            log: &mut log,
            config: &harness.config,
        };
        run_system_action(&action, &mut exec).await.unwrap();
    }
    assert_eq!(
        variables.find("dest_plain"),
        Some(&Value::String("value".into()))
    );
    assert_eq!(variables.trace_variable("dest_plain"), (false, None));

    let action = copy_action("dest_traced", "{trace_src.key}");
    {
        let mut exec = ActionExecution {
            runtime: harness.runtime.as_ref(),
            data_context: &harness.context,
            trace_id: "trace",
            variables: &mut variables,
            triggered: &mut triggered,
            log: &mut log,
            config: &harness.config,
        };
        run_system_action(&action, &mut exec).await.unwrap();
    }
    assert_eq!(
        variables.trace_variable("dest_traced"),
        (true, Some("orders.items.key".to_string()))
    );

    let writer = CaptureWriter::new();
    let external_action = CompiledAction::WriteToExternal {
        action_id: "external".into(),
        defined_as: json!(null),
        event_code: Some("evt".into()),
        writer: writer.clone(),
        pat: Some("pat".into()),
        url: Some("url".into()),
    };
    let config = KernelConfig {
        standard_writer_timeout_secs: 0,
        ..KernelConfig::default()
    };
    let mut exec = ActionExecution {
        runtime: harness.runtime.as_ref(),
        data_context: &harness.context,
        trace_id: "trace",
        variables: &mut variables,
        triggered: &mut triggered,
        log: &mut log,
        config: &config,
    };
    run_system_action(&external_action, &mut exec).await.unwrap();
    let calls = writer.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].event_code.as_deref(), Some("evt"));
    assert_eq!(calls[0].pat.as_deref(), Some("pat"));
    assert_eq!(calls[0].url.as_deref(), Some("url"));
}

#[tokio::test]
async fn compile_context_errors_and_reference_walker_branches() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "compile_source",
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
            "compile_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;

    let base_pipeline = Pipeline {
        topic_id: source.topic_id.clone(),
        name: "base".into(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: Vec::new(),
        ..Pipeline::default()
    };
    let base_context = build_compile_context(
        &base_pipeline,
        &harness.topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .unwrap();

    // Trigger topic not loaded in the provided compile context.
    let missing_topic_pipeline = Pipeline {
        topic_id: target.topic_id.clone(),
        name: "missing-topic".into(),
        ..base_pipeline.clone()
    };
    let error = match compile_pipeline_with_context(&missing_topic_pipeline, &base_context) {
        Ok(_) => panic!("expected compile error"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("is not loaded for compilation"),
        "{error}"
    );

    // Factor catalog miss through the FactorLookup implementation.
    let mut ghost_pipeline = base_pipeline.clone();
    ghost_pipeline.stages = vec![PipelineStage {
        name: "s".into(),
        units: vec![PipelineUnit {
            name: "u".into(),
            actions: vec![PipelineAction::CopyToMemory {
                action_id: Default::default(),
                variable_name: "ghost".into(),
                source: Some(Parameter::topic_factor(
                    source.topic_id.clone(),
                    FactorId::new("ghost-factor"),
                )),
            }],
            ..PipelineUnit::default()
        }],
        ..PipelineStage::default()
    }];
    let error = match compile_pipeline_with_context(&ghost_pipeline, &base_context) {
        Ok(_) => panic!("expected compile error"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("ghost-factor"), "{error}");

    // Nested joint conditions and parameters with `on` conditions are walked.
    let nested = pipeline_with_actions(
        &source.topic_id,
        "nested-refs",
        vec![PipelineAction::CopyToMemory {
            action_id: Default::default(),
            variable_name: "copied".into(),
            source: Some(Parameter::Topic {
                conditional: true,
                on: Some(joint(vec![condition(
                    Parameter::topic_factor(
                        source.topic_id.clone(),
                        factor_id(&source, "amount"),
                    ),
                    ParameterExpressionOperator::NotEmpty,
                    None,
                )])),
                topic_id: source.topic_id.clone(),
                factor_id: factor_id(&source, "amount").into(),
            }),
        }],
    );
    let mut nested = nested;
    nested.stages[0].on = Some(joint(vec![ParameterCondition::Joint(joint(vec![
        condition(
            Parameter::topic_factor(source.topic_id.clone(), factor_id(&source, "key")),
            ParameterExpressionOperator::NotEmpty,
            None,
        ),
    ]))]));
    let nested_context = build_compile_context(
        &nested,
        &harness.topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .unwrap();
    let compiled = compile_pipeline_with_context(&nested, &nested_context).unwrap();
    assert_eq!(compiled.stages.len(), 1);
    assert_eq!(compiled.topic_versions.len(), 1);
    assert_eq!(compiled.topic_versions[0].0, source.topic_id);
}

#[tokio::test]
async fn delete_row_action_error_paths() {
    let harness = setup().await;
    let target = create_topic(
        &harness,
        topic(
            "delete_error_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    for _ in 0..2 {
        insert_row(
            &harness,
            "delete_error_target",
            &[("key", Value::String("dup".into()))],
        )
        .await;
    }
    let request = create_topic(
        &harness,
        topic(
            "delete_error_request",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let by = joint(vec![condition(
        Parameter::topic_factor(target.topic_id.clone(), factor_id(&target, "key")),
        ParameterExpressionOperator::Equals,
        Some(Parameter::topic_factor(
            request.topic_id.clone(),
            factor_id(&request, "key"),
        )),
    )]);
    create_pipeline(
        &harness,
        pipeline_with_actions(
            &request.topic_id,
            "delete-many",
            vec![PipelineAction::DeleteRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                by: Some(by),
            }],
        ),
    )
    .await;
    let before = harness.sink.logs().len();
    insert_row(
        &harness,
        "delete_error_request",
        &[("key", Value::String("dup".into()))],
    )
    .await;
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    assert!(
        action
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("Too many data"),
        "{:?}",
        action.error
    );
    assert_eq!(read_rows(&harness, &target).await.len(), 2);

    // Deleted count 0 after a successful find.
    let data = Arc::new(MemoryStorage::new());
    let scripted = Arc::new(ScriptedStorage::new(data));
    let metadata = Arc::new(MemoryStorage::new());
    let harness = setup_with_storages(
        scripted.clone(),
        metadata,
        KernelConfig::default(),
    )
    .await;
    let target = create_topic(
        &harness,
        topic(
            "delete_zero_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    insert_row(
        &harness,
        "delete_zero_target",
        &[("key", Value::String("k".into()))],
    )
    .await;
    let request = create_topic(
        &harness,
        topic(
            "delete_zero_request",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let by = joint(vec![condition(
        Parameter::topic_factor(target.topic_id.clone(), factor_id(&target, "key")),
        ParameterExpressionOperator::Equals,
        Some(Parameter::topic_factor(
            request.topic_id.clone(),
            factor_id(&request, "key"),
        )),
    )]);
    create_pipeline(
        &harness,
        pipeline_with_actions(
            &request.topic_id,
            "delete-zero",
            vec![PipelineAction::DeleteRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                by: Some(by),
            }],
        ),
    )
    .await;
    scripted.state().delete_zero.store(1, Ordering::SeqCst);
    let before = harness.sink.logs().len();
    insert_row(
        &harness,
        "delete_zero_request",
        &[("key", Value::String("k".into()))],
    )
    .await;
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    assert!(
        action
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("Data not found on do deletion"),
        "{:?}",
        action.error
    );
    assert_eq!(read_rows(&harness, &target).await.len(), 1);
}

struct RetryScenario {
    harness: Harness,
    scripted: Arc<ScriptedStorage>,
    target: Topic,
}

async fn setup_retry_scenario(
    insert_or_merge: bool,
    retry_enabled: bool,
    force_after_retries: bool,
    retry_times: u32,
) -> RetryScenario {
    let mut config = KernelConfig::default();
    config.retry.enabled = retry_enabled;
    config.retry.times = retry_times;
    config.retry.force_after_retries = force_after_retries;
    config.retry.base_interval_ms = 1;
    config.retry.minimum_interval_ms = 1;
    config.retry.jitter_ratio = 0.0;
    let data = Arc::new(MemoryStorage::new());
    let scripted = Arc::new(ScriptedStorage::new(data));
    let metadata = Arc::new(MemoryStorage::new());
    let harness = setup_with_storages(scripted.clone(), metadata, config).await;
    let target = create_topic(
        &harness,
        topic(
            "retry_target",
            TopicType::Aggregate,
            vec![
                factor("key", FactorType::Text),
                factor("total", FactorType::Number),
            ],
        ),
    )
    .await;
    insert_row(
        &harness,
        "retry_target",
        &[
            ("key", Value::String("k".into())),
            ("total", Value::Decimal(BigDecimal::from(0))),
        ],
    )
    .await;
    let request = create_topic(
        &harness,
        topic(
            "retry_request",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let by = joint(vec![condition(
        Parameter::topic_factor(target.topic_id.clone(), factor_id(&target, "key")),
        ParameterExpressionOperator::Equals,
        Some(Parameter::topic_factor(
            request.topic_id.clone(),
            factor_id(&request, "key"),
        )),
    )]);
    let mapping = vec![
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
            arithmetic: Some(AggregateArithmetic::Sum),
        },
    ];
    let action = if insert_or_merge {
        PipelineAction::InsertOrMergeRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            by: Some(by),
            mapping,
            accumulate_mode: AccumulateMode::Standard,
        }
    } else {
        PipelineAction::MergeRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            by: Some(by),
            mapping,
            accumulate_mode: AccumulateMode::Standard,
        }
    };
    let mut pipeline = pipeline_with_actions(&request.topic_id, "retry-pipeline", vec![action]);
    pipeline.trigger_type = Some(PipelineTriggerType::Insert);
    create_pipeline(&harness, pipeline).await;
    RetryScenario {
        harness,
        scripted,
        target,
    }
}

async fn run_retry_scenario(
    scenario: &RetryScenario,
    action_log: &mut MonitorLogAction,
) {
    let before = scenario.harness.sink.logs().len();
    insert_row(
        &scenario.harness,
        "retry_request",
        &[
            ("key", Value::String("k".into())),
            ("amount", Value::Decimal(BigDecimal::from(5))),
        ],
    )
    .await;
    let log = scenario
        .harness
        .sink
        .logs()
        .into_iter()
        .nth(before)
        .unwrap();
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    *action_log = action.clone();
}

#[tokio::test]
async fn insert_or_merge_retry_and_last_try_branches() {
    // Versioned update failure with retry disabled returns the action error directly.
    let scenario = setup_retry_scenario(false, false, false, 0).await;
    scenario.scripted.state().update_zero.store(1, Ordering::SeqCst);
    let mut action_log = MonitorLogAction::default();
    run_retry_scenario(&scenario, &mut action_log).await;
    assert!(
        action_log
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("Data not found on do update"),
        "{:?}",
        action_log.error
    );

    // Last try with no rows and insert not allowed.
    let scenario = setup_retry_scenario(false, true, true, 0).await;
    scenario.scripted.state().update_zero.store(1, Ordering::SeqCst);
    *scenario.scripted.state().session_find_mode.lock().unwrap() = SessionFindMode::HideRows;
    let mut action_log = MonitorLogAction::default();
    run_retry_scenario(&scenario, &mut action_log).await;
    assert!(
        action_log
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("Data not found on last try to update"),
        "{:?}",
        action_log.error
    );
    assert_eq!(action_log.insert_count, 0);

    // Last try with no rows and insert allowed.
    let scenario = setup_retry_scenario(true, true, true, 0).await;
    scenario.scripted.state().update_zero.store(1, Ordering::SeqCst);
    *scenario.scripted.state().session_find_mode.lock().unwrap() = SessionFindMode::HideRows;
    let mut action_log = MonitorLogAction::default();
    run_retry_scenario(&scenario, &mut action_log).await;
    assert_eq!(action_log.status, Some(MonitorLogStatus::Done), "{:?}", action_log.error);
    assert_eq!(action_log.insert_count, 1);
    assert_eq!(read_rows(&scenario.harness, &scenario.target).await.len(), 2);

    // Last try locked row disappeared between find and lock.
    let scenario = setup_retry_scenario(false, true, true, 0).await;
    scenario.scripted.state().update_zero.store(1, Ordering::SeqCst);
    scenario
        .scripted
        .state()
        .session_find_one_none
        .store(true, Ordering::SeqCst);
    let mut action_log = MonitorLogAction::default();
    run_retry_scenario(&scenario, &mut action_log).await;
    assert!(
        action_log
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("Data not found on doing last try to update"),
        "{:?}",
        action_log.error
    );

    // Last try locked update affected zero rows.
    let scenario = setup_retry_scenario(false, true, true, 0).await;
    scenario.scripted.state().update_zero.store(1, Ordering::SeqCst);
    scenario
        .scripted
        .state()
        .session_update_zero
        .store(true, Ordering::SeqCst);
    let mut action_log = MonitorLogAction::default();
    run_retry_scenario(&scenario, &mut action_log).await;
    assert!(
        action_log
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("Data not found on doing last try to update"),
        "{:?}",
        action_log.error
    );

    // Last try found multiple rows under the lock.
    let scenario = setup_retry_scenario(false, true, true, 0).await;
    scenario.scripted.state().update_zero.store(1, Ordering::SeqCst);
    *scenario.scripted.state().session_find_mode.lock().unwrap() = SessionFindMode::DuplicateRows;
    let mut action_log = MonitorLogAction::default();
    run_retry_scenario(&scenario, &mut action_log).await;
    assert!(
        action_log
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("Too many data[count=2] found on last try"),
        "{:?}",
        action_log.error
    );

    // Last try session query failure propagates the non-action error.
    let scenario = setup_retry_scenario(false, true, true, 0).await;
    scenario.scripted.state().update_zero.store(1, Ordering::SeqCst);
    *scenario.scripted.state().session_find_mode.lock().unwrap() = SessionFindMode::Error;
    let mut action_log = MonitorLogAction::default();
    run_retry_scenario(&scenario, &mut action_log).await;
    assert!(
        action_log
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("session find failed"),
        "{:?}",
        action_log.error
    );

    // Last try commit failure propagates from the transaction.
    let scenario = setup_retry_scenario(false, true, true, 0).await;
    scenario.scripted.state().update_zero.store(1, Ordering::SeqCst);
    scenario
        .scripted
        .state()
        .session_commit_error
        .store(true, Ordering::SeqCst);
    let mut action_log = MonitorLogAction::default();
    run_retry_scenario(&scenario, &mut action_log).await;
    assert!(
        action_log
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("commit failed"),
        "{:?}",
        action_log.error
    );
}

fn alarm_action() -> PipelineAction {
    PipelineAction::Alarm {
        action_id: Default::default(),
        conditional: false,
        on: None,
        severity: AlarmActionSeverity::Medium,
        message: Some("alarm".into()),
    }
}

struct PanicWriter;

#[async_trait]
impl ExternalWriter for PanicWriter {
    async fn run(&self, _params: ExternalWriterParams) -> Result<bool, KernelError> {
        panic!("panic writer invoked");
    }
}

struct LimitedIds {
    remaining: AtomicUsize,
    next: AtomicUsize,
}

impl LimitedIds {
    fn new(remaining: usize) -> Self {
        Self {
            remaining: AtomicUsize::new(remaining),
            next: AtomicUsize::new(1),
        }
    }
}

#[async_trait]
impl IdGenerator for LimitedIds {
    async fn next_id(&self) -> Result<i64, DataError> {
        let allowed = self
            .remaining
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                if value > 0 { Some(value - 1) } else { None }
            })
            .is_ok();
        if allowed {
            Ok(self.next.fetch_add(1, Ordering::SeqCst) as i64)
        } else {
            Err(DataError::id_generation("boom"))
        }
    }
}

struct FailingIds;

#[async_trait]
impl IdGenerator for FailingIds {
    async fn next_id(&self) -> Result<i64, DataError> {
        Err(DataError::id_generation("fail-ids"))
    }
}

async fn setup_loop_topics(harness: &Harness) -> (Topic, Topic) {
    let source = create_topic(
        harness,
        topic(
            "loop_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    for key in ["a", "b"] {
        insert_row(
            harness,
            "loop_source",
            &[("key", Value::String(key.into()))],
        )
        .await;
    }
    let request = create_topic(
        harness,
        topic(
            "loop_request",
            TopicType::Distinct,
            vec![factor("seed", FactorType::Text)],
        ),
    )
    .await;
    (source, request)
}

fn loop_pipeline(request: &Topic, source: &Topic, loop_action: PipelineAction) -> Pipeline {
    let read_by = joint(vec![condition(
        Parameter::topic_factor(source.topic_id.clone(), factor_id(source, "key")),
        ParameterExpressionOperator::NotEmpty,
        None,
    )]);
    Pipeline {
        topic_id: request.topic_id.clone(),
        name: "loop-pipeline".into(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        stages: vec![PipelineStage {
            name: "s".into(),
            units: vec![
                PipelineUnit {
                    name: "read".into(),
                    actions: vec![PipelineAction::ReadRows {
                        action_id: Default::default(),
                        topic_id: source.topic_id.clone(),
                        variable_name: "rows".into(),
                        by: Some(read_by),
                    }],
                    ..PipelineUnit::default()
                },
                PipelineUnit {
                    name: "loop".into(),
                    loop_variable_name: Some("rows".into()),
                    actions: vec![loop_action],
                    ..PipelineUnit::default()
                },
            ],
            ..PipelineStage::default()
        }],
        ..Pipeline::default()
    }
}

fn missing_row_action(source: &Topic) -> PipelineAction {
    PipelineAction::ReadRow {
        action_id: Default::default(),
        topic_id: source.topic_id.clone(),
        variable_name: "found".into(),
        by: Some(joint(vec![condition(
            Parameter::topic_factor(source.topic_id.clone(), factor_id(source, "key")),
            ParameterExpressionOperator::Equals,
            Some(Parameter::constant("missing")),
        )])),
    }
}

#[tokio::test]
async fn loop_sequential_and_parallel_failure_paths() {
    // Sequential loop stops at the first failed iteration.
    let harness = setup().await;
    let (source, request) = setup_loop_topics(&harness).await;
    create_pipeline(
        &harness,
        loop_pipeline(&request, &source, missing_row_action(&source)),
    )
    .await;
    let before = harness.sink.logs().len();
    insert_row(
        &harness,
        "loop_request",
        &[("seed", Value::String("x".into()))],
    )
    .await;
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let units = log.stages.as_ref().unwrap()[0]
        .units
        .as_ref()
        .unwrap();
    assert_eq!(units.len(), 2);
    assert_eq!(units[1].status, Some(MonitorLogStatus::Error));
    assert_eq!(units[1].actions[0].status, Some(MonitorLogStatus::Error));

    // Parallel loop reports failure from failing iterations.
    let harness = setup_with_config(KernelConfig::default().with_loop_parallel(2)).await;
    let (source, request) = setup_loop_topics(&harness).await;
    create_pipeline(
        &harness,
        loop_pipeline(&request, &source, missing_row_action(&source)),
    )
    .await;
    let before = harness.sink.logs().len();
    insert_row(
        &harness,
        "loop_request",
        &[("seed", Value::String("x".into()))],
    )
    .await;
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let units = log.stages.as_ref().unwrap()[0]
        .units
        .as_ref()
        .unwrap();
    assert_eq!(units.len(), 3);
    assert!(
        units[1..]
            .iter()
            .all(|unit| unit.status == Some(MonitorLogStatus::Error))
    );

    // A panicking task in the parallel loop is reported as a join error.
    let harness = setup_with_config(KernelConfig::default().with_loop_parallel(2)).await;
    harness
        .writers
        .register_writer("panic-writer", Arc::new(PanicWriter));
    let (source, request) = setup_loop_topics(&harness).await;
    let panic_action = PipelineAction::WriteToExternal {
        action_id: Default::default(),
        external_writer_id: "panic-writer".into(),
        event_code: None,
    };
    create_pipeline(
        &harness,
        loop_pipeline(&request, &source, panic_action),
    )
    .await;
    let before = harness.sink.logs().len();
    insert_row(
        &harness,
        "loop_request",
        &[("seed", Value::String("x".into()))],
    )
    .await;
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Error));
    let units = log.stages.as_ref().unwrap()[0]
        .units
        .as_ref()
        .unwrap();
    assert_eq!(units.len(), 3);
    assert!(
        units[1..].iter().all(|unit| unit
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("parallel loop task failed"))
    );
}

#[tokio::test]
async fn run_pipeline_action_log_creation_failure() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "log_fail_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let pipeline = pipeline_with_actions(&source.topic_id, "log-fail", vec![alarm_action()]);
    let compiled = harness.runtime.compiler.compile(&pipeline).await.unwrap();
    let schema = harness.topics.schema_of(&source).await.unwrap();
    let context = ng::kernel::runtime::PipelineRunContext {
        pipeline,
        trigger_topic_id: source.topic_id.clone(),
        trigger_topic_schema: schema,
        previous_data: None,
        current_data: Some(Row::new()),
        data_context: harness.context.clone().with_ids(Arc::new(LimitedIds::new(1))),
        trace_id: "trace".into(),
        data_id: 1,
        depth: 0,
    };
    let output =
        ng::kernel::runtime::run_pipeline(harness.runtime.clone(), compiled, &context)
            .await
            .unwrap();
    assert_eq!(output.monitor_log.status, Some(MonitorLogStatus::Error));
    let action = &output.monitor_log.stages.as_ref().unwrap()[0]
        .units
        .as_ref()
        .unwrap()[0]
        .actions[0];
    assert_eq!(action.status, Some(MonitorLogStatus::Error));
    assert!(action.uid.is_empty());
    assert!(
        action
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("boom"),
        "{:?}",
        action.error
    );
}

async fn wait_for_log_count(sink: &RecordingSink, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if sink.logs().len() >= expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {expected} monitor logs, got {}",
            sink.logs().len()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test]
async fn engine_trigger_resolution_errors_and_async_success() {
    let harness = setup().await;
    let error = harness
        .engine
        .trigger(TriggerRequest::by_id(
            TopicId::new("missing-topic"),
            PipelineTriggerType::Insert,
            Row::new(),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(matches!(error, KernelError::NotFound { .. }), "{error}");
    let error = harness
        .engine
        .trigger(TriggerRequest::insert_by_name(
            "missing-topic-name",
            Row::new(),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(matches!(error, KernelError::NotFound { .. }), "{error}");

    let source = create_topic(
        &harness,
        topic(
            "async_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &harness,
        pipeline_with_actions(&source.topic_id, "async-pipeline", vec![alarm_action()]),
    )
    .await;
    let request = TriggerRequest {
        trace_id: Some("async-trace".into()),
        ..TriggerRequest::insert_by_name(
            "async_source",
            {
                let mut row = Row::new();
                row.insert("key".into(), Value::String("a".into()));
                row
            },
            "tenant-1",
        )
    };
    let outcome = harness.engine.trigger_async(request).await.unwrap();
    assert_eq!(outcome.trace_id, "async-trace");
    wait_for_log_count(&harness.sink, 1).await;
    assert_eq!(
        harness.sink.logs()[0].trace_id.as_deref(),
        Some("async-trace")
    );

    let request = TriggerRequest::insert_by_name(
        "async_source",
        {
            let mut row = Row::new();
            row.insert("key".into(), Value::String("b".into()));
            row
        },
        "tenant-1",
    );
    let outcome = harness.engine.trigger_async(request).await.unwrap();
    wait_for_log_count(&harness.sink, 2).await;
    assert_eq!(
        harness.sink.logs()[1].trace_id.as_deref(),
        Some(outcome.trace_id.as_str())
    );
    assert_eq!(read_rows(&harness, &source).await.len(), 2);

    // dispatch_prepared fails when a generated trace id cannot be produced.
    let mut synonym_topic = Topic {
        name: "synonym_async".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Synonym,
        factors: vec![factor("key", FactorType::Text)],
        ..Topic::default()
    };
    synonym_topic = create_topic(&harness, synonym_topic).await;
    let failing_context = harness
        .context
        .clone()
        .with_ids(Arc::new(FailingIds));
    let failing_engine = Engine::new(harness.runtime.clone(), failing_context);
    let error = failing_engine
        .trigger(TriggerRequest::by_id(
            synonym_topic.topic_id.clone(),
            PipelineTriggerType::Insert,
            Row::new(),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(matches!(error, KernelError::Data(_)), "{error}");
    assert!(error.to_string().contains("fail-ids"), "{error}");
}

#[tokio::test]
async fn engine_async_failure_paths_are_logged() {
    // Failed dispatch in the background task from trigger_async.
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "trigger_async_fail_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &harness,
        pipeline_with_actions(
            &source.topic_id,
            "trigger-async-fail",
            vec![alarm_action()],
        ),
    )
    .await;
    let engine = Engine::with_monitor_sink(
        harness.runtime.clone(),
        harness.context.clone(),
        RecordingSink::failing("trigger-async-boom"),
    );
    let mut row = Row::new();
    row.insert("key".into(), Value::String("a".into()));
    engine
        .trigger_async(TriggerRequest::insert_by_name(
            "trigger_async_fail_source",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    wait_for_trace_event("trigger-async-boom").await;

    // Failed async monitor log emission from emit_monitor_log.
    let async_harness = setup_with_config(KernelConfig {
        monitor_log_async: true,
        ..KernelConfig::default()
    })
    .await;
    let source = create_topic(
        &async_harness,
        topic(
            "async_monitor_fail_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &async_harness,
        pipeline_with_actions(&source.topic_id, "async-monitor-fail", vec![alarm_action()]),
    )
    .await;
    let engine = Engine::with_monitor_sink(
        async_harness.runtime.clone(),
        async_harness.context.clone(),
        RecordingSink::failing("async-monitor-boom"),
    );
    let mut row = Row::new();
    row.insert("key".into(), Value::String("a".into()));
    engine
        .trigger(TriggerRequest::insert_by_name(
            "async_monitor_fail_source",
            row,
            "tenant-1",
        ))
        .await
        .unwrap();
    wait_for_trace_event("async-monitor-boom").await;
}

async fn setup_metadata() -> Arc<MemoryStorage> {
    let metadata = Arc::new(MemoryStorage::new());
    for spec in metadata_schema::metadata_table_specs() {
        metadata
            .apply_schema(&SchemaChange::create_table(spec))
            .await
            .unwrap();
    }
    metadata
}

#[tokio::test]
async fn snapshot_serialization_roundtrips_and_invalid_values() {
    let now = NaiveDate::from_ymd_opt(2026, 1, 2)
        .unwrap()
        .and_hms_opt(3, 4, 5)
        .unwrap();
    let scheduler = TopicSnapshotScheduler {
        scheduler_id: "sch-1".into(),
        topic_id: "topic-1".into(),
        target_topic_name: "snap".into(),
        target_topic_id: Some(TopicId::new("target-1")),
        pipeline_id: Some("pipe-1".into()),
        frequency: TopicSnapshotFrequency::Weekly,
        filter: Some(joint(vec![condition(
            Parameter::constant("1"),
            ParameterExpressionOperator::Equals,
            Some(Parameter::constant("1")),
        )])),
        weekday: Some("mon".into()),
        day: Some("1".into()),
        hour: Some(2),
        minute: Some(3),
        enabled: false,
        tenant_id: TenantId::new("tenant-1"),
        created_at: Some(now),
        created_by: Some("u-1".into()),
        last_modified_at: Some(now),
        last_modified_by: Some("u-1".into()),
        version: 2,
    };
    let row = serialize_scheduler(&scheduler).unwrap();
    let decoded = deserialize_scheduler(&row).unwrap();
    assert_eq!(decoded, scheduler);

    let mut empty_scheduler = scheduler.clone();
    empty_scheduler.target_topic_id = None;
    empty_scheduler.pipeline_id = None;
    empty_scheduler.filter = None;
    empty_scheduler.weekday = None;
    empty_scheduler.day = None;
    empty_scheduler.hour = None;
    empty_scheduler.minute = None;
    empty_scheduler.created_at = None;
    empty_scheduler.created_by = None;
    empty_scheduler.last_modified_at = None;
    empty_scheduler.last_modified_by = None;
    let row = serialize_scheduler(&empty_scheduler).unwrap();
    assert_eq!(deserialize_scheduler(&row).unwrap(), empty_scheduler);

    let defaults = deserialize_scheduler(&Row::new()).unwrap();
    assert_eq!(defaults.frequency, TopicSnapshotFrequency::Daily);
    assert!(defaults.enabled);
    assert_eq!(defaults.version, 1);
    let mut invalid_frequency = Row::new();
    invalid_frequency.insert("frequency".into(), Value::String("hourly".into()));
    let error = deserialize_scheduler(&invalid_frequency).unwrap_err();
    assert!(error.to_string().contains("invalid snapshot frequency"));
    let mut invalid_filter = Row::new();
    invalid_filter.insert("filter".into(), Value::String("not-a-joint".into()));
    assert!(deserialize_scheduler(&invalid_filter).is_err());

    let lock = TopicSnapshotJobLock {
        lock_id: "lock-1".into(),
        scheduler_id: "sch-1".into(),
        tenant_id: TenantId::new("tenant-1"),
        frequency: TopicSnapshotFrequency::Monthly,
        process_date: Some(NaiveDate::from_ymd_opt(2026, 1, 2).unwrap()),
        row_count: 3,
        status: TopicSnapshotJobLockStatus::Fail,
        user_id: Some(UserId::new("u-1")),
        created_at: Some(now),
    };
    let row = serialize_job_lock(&lock).unwrap();
    assert_eq!(deserialize_job_lock(&row).unwrap(), lock);
    let mut date_variants = row.clone();
    date_variants.insert("process_date".into(), Value::DateTime(now));
    assert_eq!(
        deserialize_job_lock(&date_variants).unwrap().process_date,
        Some(now.date())
    );
    date_variants.insert(
        "process_date".into(),
        Value::String("2026-01-02".into()),
    );
    assert_eq!(
        deserialize_job_lock(&date_variants).unwrap().process_date,
        Some(NaiveDate::from_ymd_opt(2026, 1, 2).unwrap())
    );
    date_variants.insert("process_date".into(), Value::String("bad-date".into()));
    assert_eq!(
        deserialize_job_lock(&date_variants).unwrap().process_date,
        None
    );
    date_variants.insert("process_date".into(), Value::Int(5));
    assert_eq!(
        deserialize_job_lock(&date_variants).unwrap().process_date,
        None
    );

    let defaults = deserialize_job_lock(&Row::new()).unwrap();
    assert_eq!(defaults.frequency, TopicSnapshotFrequency::Daily);
    assert_eq!(defaults.status, TopicSnapshotJobLockStatus::Ready);
    assert_eq!(defaults.row_count, 0);
    let mut invalid_frequency = Row::new();
    invalid_frequency.insert("frequency".into(), Value::String("hourly".into()));
    assert!(
        deserialize_job_lock(&invalid_frequency)
            .unwrap_err()
            .to_string()
            .contains("invalid snapshot frequency")
    );
    let mut invalid_status = Row::new();
    invalid_status.insert("status".into(), Value::String("paused".into()));
    assert!(
        deserialize_job_lock(&invalid_status)
            .unwrap_err()
            .to_string()
            .contains("invalid snapshot job lock status")
    );
}

#[tokio::test]
async fn snapshot_scheduler_service_validation_and_storage_overrides() {
    let metadata = setup_metadata().await;
    let service = TopicSnapshotSchedulerService::new(metadata.clone());
    let context = DataContext::new(Principal::new("tenant-1").with_user("u-1", "user"))
        .with_ids(Arc::new(SequenceIdGenerator::new(100)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));

    let mut missing_topic = TopicSnapshotScheduler {
        target_topic_name: "snap".into(),
        ..TopicSnapshotScheduler::default()
    };
    assert!(
        service
            .create(&mut missing_topic, &context)
            .await
            .unwrap_err()
            .to_string()
            .contains("topicId is required")
    );
    let mut missing_target = TopicSnapshotScheduler {
        topic_id: TopicId::new("topic-1"),
        target_topic_name: " ".into(),
        ..TopicSnapshotScheduler::default()
    };
    assert!(
        service
            .create(&mut missing_target, &context)
            .await
            .unwrap_err()
            .to_string()
            .contains("targetTopicName is required")
    );
    let mut scheduler = TopicSnapshotScheduler {
        topic_id: TopicId::new("topic-1"),
        target_topic_name: "snap".into(),
        ..TopicSnapshotScheduler::default()
    };
    let created = service.create(&mut scheduler, &context).await.unwrap();
    assert!(!created.scheduler_id.is_blank());

    let mut provided_id = TopicSnapshotScheduler {
        scheduler_id: TopicSnapshotSchedulerId::new("provided-scheduler"),
        topic_id: TopicId::new("topic-1"),
        target_topic_name: "snap-provided".into(),
        ..TopicSnapshotScheduler::default()
    };
    let created_with_id = service.create(&mut provided_id, &context).await.unwrap();
    assert_eq!(
        created_with_id.scheduler_id,
        TopicSnapshotSchedulerId::new("provided-scheduler")
    );

    let no_user_context = context
        .clone()
        .with_principal(Principal::new("tenant-1"));
    let mut second = TopicSnapshotScheduler {
        topic_id: TopicId::new("topic-1"),
        target_topic_name: "snap-2".into(),
        frequency: TopicSnapshotFrequency::Monthly,
        ..TopicSnapshotScheduler::default()
    };
    let created_second = service.create(&mut second, &no_user_context).await.unwrap();
    assert!(created_second.created_by.is_none());
    assert!(created_second.last_modified_by.is_none());

    let mut blank_update = created.clone();
    blank_update.scheduler_id = TopicSnapshotSchedulerId::default();
    assert!(
        service
            .update(&mut blank_update, &context)
            .await
            .unwrap_err()
            .to_string()
            .contains("scheduler id is required for update")
    );
    let mut missing_update = created.clone();
    missing_update.scheduler_id = TopicSnapshotSchedulerId::new("missing");
    assert!(matches!(
        service.update(&mut missing_update, &context).await,
        Err(DataError::NotFound { .. })
    ));
    let mut other_context = context.clone();
    other_context.principal.tenant_id = TenantId::new("tenant-2");
    let mut tenant_update = created.clone();
    tenant_update.target_topic_name = "renamed".into();
    assert!(
        service
            .update(&mut tenant_update, &other_context)
            .await
            .unwrap_err()
            .to_string()
            .contains("does not belong to tenant")
    );
    let mut update = created.clone();
    update.target_topic_name = "renamed".into();
    let updated = service.update(&mut update, &context).await.unwrap();
    assert_eq!(updated.version, 2);
    assert_eq!(updated.target_topic_name, "renamed");

    assert_eq!(service.find_by_topic(&TopicId::new("topic-1")).await.unwrap().len(), 3);
    assert_eq!(service.find_all(None).await.unwrap().len(), 3);
    let page_default = service
        .find_page_by_topic_and_frequency(&TopicSnapshotSchedulerCriteria {
            topic_id: Some(TopicId::default()),
            frequency: Some(Vec::new()),
            tenant_id: Some(TenantId::default()),
            page_number: 0,
            page_size: 0,
        })
        .await
        .unwrap();
    assert_eq!(page_default.item_count, 3);
    let page_filtered = service
        .find_page_by_topic_and_frequency(&TopicSnapshotSchedulerCriteria {
            topic_id: Some(TopicId::new("topic-1")),
            frequency: Some(vec![TopicSnapshotFrequency::Daily]),
            tenant_id: Some(TenantId::new("tenant-1")),
            page_number: 1,
            page_size: 10,
        })
        .await
        .unwrap();
    assert_eq!(page_filtered.item_count, 2);
    let page_none = service
        .find_page_by_topic_and_frequency(&TopicSnapshotSchedulerCriteria {
            topic_id: None,
            frequency: None,
            tenant_id: None,
            page_number: 1,
            page_size: 10,
        })
        .await
        .unwrap();
    assert_eq!(page_none.item_count, 3);

    // Failing id generator on blank scheduler id.
    let failing_context = context.clone().with_ids(Arc::new(FailingIds));
    let mut failing_scheduler = TopicSnapshotScheduler {
        topic_id: TopicId::new("topic-1"),
        target_topic_name: "failing".into(),
        ..TopicSnapshotScheduler::default()
    };
    assert!(service.create(&mut failing_scheduler, &failing_context).await.is_err());

    // Update count overrides and delete override.
    let override_metadata = setup_metadata().await;
    let scripted = Arc::new(ScriptedStorage::new(override_metadata));
    let overridden = TopicSnapshotSchedulerService::new(scripted.clone());
    let mut scheduler = TopicSnapshotScheduler {
        topic_id: TopicId::new("topic-1"),
        target_topic_name: "snap".into(),
        ..TopicSnapshotScheduler::default()
    };
    let created = overridden.create(&mut scheduler, &context).await.unwrap();
    *scripted.state().update_override.lock().unwrap() = Some(0);
    let mut update = created.clone();
    update.target_topic_name = "x".into();
    let error = overridden.update(&mut update, &context).await.unwrap_err();
    assert!(matches!(error, DataError::OptimisticLock { .. }));
    assert_eq!(update.version, created.version);
    *scripted.state().update_override.lock().unwrap() = Some(2);
    let mut update = created.clone();
    update.target_topic_name = "x".into();
    assert!(matches!(
        overridden.update(&mut update, &context).await,
        Err(DataError::TooManyEntities { .. })
    ));
    *scripted.state().update_override.lock().unwrap() = None;
    *scripted.state().delete_override.lock().unwrap() = Some(0);
    assert!(
        overridden
            .delete(&created.scheduler_id, &context)
            .await
            .unwrap()
            .is_none()
    );
    *scripted.state().delete_override.lock().unwrap() = None;
    assert!(
        overridden
            .delete(&created.scheduler_id, &context)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn snapshot_job_lock_service_validation_and_errors() {
    let metadata = setup_metadata().await;
    let locks = TopicSnapshotJobLockService::new(metadata);
    let context = DataContext::new(Principal::new("tenant-1").with_user("u-1", "user"))
        .with_ids(Arc::new(SequenceIdGenerator::new(200)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));
    let process_date = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();

    let mut missing_date = TopicSnapshotJobLock {
        scheduler_id: TopicSnapshotSchedulerId::new("sch-1"),
        ..TopicSnapshotJobLock::default()
    };
    assert!(
        locks
            .create(&mut missing_date, &context)
            .await
            .unwrap_err()
            .to_string()
            .contains("snapshot process date is required")
    );
    let mut missing_scheduler = TopicSnapshotJobLock {
        process_date: Some(process_date),
        ..TopicSnapshotJobLock::default()
    };
    assert!(
        locks
            .create(&mut missing_scheduler, &context)
            .await
            .unwrap_err()
            .to_string()
            .contains("snapshot scheduler id is required")
    );
    let mut lock = TopicSnapshotJobLock {
        scheduler_id: TopicSnapshotSchedulerId::new("sch-1"),
        frequency: TopicSnapshotFrequency::Weekly,
        process_date: Some(process_date),
        ..TopicSnapshotJobLock::default()
    };
    let created = locks.create(&mut lock, &context).await.unwrap();
    assert!(!created.lock_id.is_blank());

    let mut provided_lock = TopicSnapshotJobLock {
        lock_id: ng::model::TopicSnapshotJobLockId::new("provided-lock"),
        scheduler_id: TopicSnapshotSchedulerId::new("sch-provided"),
        frequency: TopicSnapshotFrequency::Daily,
        process_date: Some(process_date),
        ..TopicSnapshotJobLock::default()
    };
    let provided_lock = locks.create(&mut provided_lock, &context).await.unwrap();
    assert_eq!(
        provided_lock.lock_id,
        ng::model::TopicSnapshotJobLockId::new("provided-lock")
    );

    let failing_context = context.clone().with_ids(Arc::new(FailingIds));
    let mut failing_lock = TopicSnapshotJobLock {
        scheduler_id: TopicSnapshotSchedulerId::new("sch-1"),
        process_date: Some(process_date),
        ..TopicSnapshotJobLock::default()
    };
    assert!(locks.create(&mut failing_lock, &failing_context).await.is_err());

    let mut blank_update = created.clone();
    blank_update.lock_id = Default::default();
    assert!(
        locks
            .update(&mut blank_update, &context)
            .await
            .unwrap_err()
            .to_string()
            .contains("snapshot lock id is required")
    );
    let mut missing_update = created.clone();
    missing_update.lock_id = ng::model::TopicSnapshotJobLockId::new("missing");
    assert!(matches!(
        locks.update(&mut missing_update, &context).await,
        Err(DataError::NotFound { .. })
    ));
    let mut update = created.clone();
    update.row_count = 4;
    update.status = TopicSnapshotJobLockStatus::Success;
    let updated = locks.update(&mut update, &context).await.unwrap();
    assert_eq!(updated.row_count, 4);
    assert_eq!(updated.status, TopicSnapshotJobLockStatus::Success);
    assert!(
        locks
            .find_by_scheduler_and_process_date(
                &TopicSnapshotSchedulerId::new("sch-1"),
                TopicSnapshotFrequency::Daily,
                process_date,
            )
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn snapshot_scheduler_runtime_jobs_and_scan_error() {
    let harness = setup().await;
    let jobs = Arc::new(TopicSnapshotJobs::new());
    let runtime = Arc::new(TopicSnapshotSchedulerRuntime::new(
        harness.schedulers.clone(),
        jobs.clone(),
    ));
    assert!(Arc::ptr_eq(runtime.jobs(), &jobs));
    let blank_topic = TopicSnapshotScheduler {
        scheduler_id: TopicSnapshotSchedulerId::new("blank-topic-scheduler"),
        topic_id: TopicId::default(),
        target_topic_name: "snap".into(),
        enabled: true,
        ..TopicSnapshotScheduler::default()
    };
    assert!(runtime.register_scheduler(&blank_topic).await.unwrap().is_none());

    // Enabled scheduler with a blank id fails on registration.
    let mut blank_id = blank_topic.clone();
    blank_id.scheduler_id = TopicSnapshotSchedulerId::default();
    assert!(runtime.register_scheduler(&blank_id).await.is_err());

    // Enabled scheduler with a blank topic id is skipped during scan.
    let table = TableRef::new("topic_snapshot_schedulers");
    let blank_topic_row = serialize_scheduler(&blank_topic).unwrap();
    harness
        .metadata
        .insert(&table, &blank_topic_row)
        .await
        .unwrap();
    assert!(runtime.scan().await.unwrap().is_empty());

    // Enabled scheduler with a blank scheduler id fails the whole scan.
    let blank_id_row = serialize_scheduler(&blank_id).unwrap();
    harness
        .metadata
        .insert(&table, &blank_id_row)
        .await
        .unwrap();
    assert!(runtime.scan().await.is_err());

    let failing_metadata = setup_metadata().await;
    let scripted = Arc::new(ScriptedStorage::new(failing_metadata));
    *scripted.state().find_error_message.lock().unwrap() = Some("scan-boom".into());
    let service = Arc::new(TopicSnapshotSchedulerService::new(scripted));
    let failing_jobs = Arc::new(TopicSnapshotJobs::new());
    let failing_runtime = Arc::new(TopicSnapshotSchedulerRuntime::new(service, failing_jobs));
    let handle = failing_runtime
        .clone()
        .spawn_interval(Duration::from_millis(1));
    wait_for_trace_event("scan-boom").await;
    handle.abort();
}

#[test]
fn snapshot_scheduler_dates_jobs_and_page_criteria() {
    let job = SnapshotJob {
        scheduler_id: TopicSnapshotSchedulerId::new("sch-1"),
        version: 1,
        frequency: TopicSnapshotFrequency::Monthly,
        hour: Some(1),
        minute: Some(2),
        weekday: None,
        day: None,
    };
    assert_eq!(
        job.process_date_for(
            NaiveDate::from_ymd_opt(2026, 3, 15)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        ),
        NaiveDate::from_ymd_opt(2026, 2, 1).unwrap()
    );
    assert_eq!(
        previous_process_date(
            NaiveDate::from_ymd_opt(2026, 1, 15).unwrap(),
            TopicSnapshotFrequency::Monthly
        ),
        NaiveDate::from_ymd_opt(2025, 12, 1).unwrap()
    );
    let mut blank = TopicSnapshotScheduler {
        topic_id: TopicId::new("topic-1"),
        ..TopicSnapshotScheduler::default()
    };
    assert!(create_job(&blank).is_err());
    blank.scheduler_id = TopicSnapshotSchedulerId::new("sch-1");
    let created = create_job(&blank).unwrap().unwrap();
    assert_eq!(created.scheduler_id, blank.scheduler_id);
    let criteria = build_page_criteria(
        Some(TopicId::new("topic-1")),
        Some(vec![TopicSnapshotFrequency::Daily]),
        Some(TenantId::new("tenant-1")),
        2,
        20,
    );
    assert_eq!(criteria.topic_id, Some(TopicId::new("topic-1")));
    assert_eq!(criteria.frequency, Some(vec![TopicSnapshotFrequency::Daily]));
    assert_eq!(criteria.tenant_id, Some(TenantId::new("tenant-1")));
    assert_eq!(criteria.page_number, 2);
    assert_eq!(criteria.page_size, 20);
}

#[test]
fn snapshot_builders_synonym_sources_and_december_month_end() {
    let source = Topic {
        name: "orders".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Synonym,
        data_source_id: Some("ds1".into()),
        factors: vec![factor("key", FactorType::Text)],
        ..Topic::default()
    };
    let scheduler = TopicSnapshotScheduler {
        target_topic_name: "orders_snapshot".into(),
        ..TopicSnapshotScheduler::default()
    };
    let target = create_snapshot_target_topic(&scheduler, &source);
    assert_eq!(target.kind, TopicKind::Synonym);
    assert!(target.data_source_id.is_none());
    assert!(!build_target_topic_factors(&source).is_empty());
    let task = create_snapshot_task_topic(&source);
    assert_eq!(task.name, as_snapshot_task_topic_name(&source));
    assert_eq!(task.kind, TopicKind::Synonym);
    assert!(task.data_source_id.is_none());
    assert!(!build_task_topic_factors(&source).is_empty());
    assert_eq!(
        build_snapshot_tag(
            NaiveDate::from_ymd_opt(2026, 12, 31).unwrap(),
            TopicSnapshotFrequency::Monthly
        ),
        "m202612"
    );
    let variables = build_variables(
        NaiveDate::from_ymd_opt(2026, 12, 15).unwrap(),
        TopicSnapshotFrequency::Monthly,
    );
    assert_eq!(
        variables.find("processEndDate"),
        Some(&Value::Date(NaiveDate::from_ymd_opt(2026, 12, 31).unwrap()))
    );
    assert_eq!(variables.find("processEndYear"), Some(&Value::Int(2026)));
    assert_eq!(variables.find("processEndMonth"), Some(&Value::Int(12)));
    assert_eq!(variables.find("processEndDay"), Some(&Value::Int(31)));
    let mut target = target;
    let rebuilt = ng::kernel::topic_snapshot::rebuild_snapshot_target_topic(&mut target, &source);
    assert!(!rebuilt.factors.is_empty());
    let task_topic_id = TopicId::new("task-1");
    let target_topic_id = TopicId::new("target-1");
    let mut task = task;
    task.topic_id = task_topic_id.clone();
    let mut target = rebuilt;
    target.topic_id = target_topic_id.clone();
    let pipeline = create_snapshot_pipeline(&task, &target);
    assert_eq!(pipeline.topic_id, task_topic_id);
    assert!(pipeline.on.is_some());
    assert_eq!(pipeline.stages.len(), 1);
}

async fn prepare_snapshot_base(harness: &Harness) -> (Topic, Topic, Topic, Pipeline) {
    let mut key_factor = factor("key", FactorType::Text);
    key_factor.flatten = true;
    let mut amount_factor = factor("amount", FactorType::Number);
    amount_factor.flatten = true;
    let source = create_topic(
        harness,
        topic(
            "orders",
            TopicType::Distinct,
            vec![key_factor, amount_factor],
        ),
    )
    .await;
    let template = TopicSnapshotScheduler {
        target_topic_name: "orders_snapshot".into(),
        ..TopicSnapshotScheduler::default()
    };
    let target = create_topic(harness, create_snapshot_target_topic(&template, &source)).await;
    let task = create_topic(harness, create_snapshot_task_topic(&source)).await;
    let pipeline = create_pipeline(harness, create_snapshot_pipeline(&task, &target)).await;
    (source, target, task, pipeline)
}

async fn create_snapshot_scheduler_for(
    harness: &Harness,
    source: &Topic,
    target: &Topic,
    pipeline: &Pipeline,
    filter: Option<ParameterJoint>,
    frequency: TopicSnapshotFrequency,
) -> TopicSnapshotScheduler {
    let mut scheduler = TopicSnapshotScheduler {
        topic_id: source.topic_id.clone(),
        target_topic_name: target.name.clone(),
        target_topic_id: Some(target.topic_id.clone()),
        pipeline_id: Some(pipeline.pipeline_id.clone()),
        frequency,
        filter,
        weekday: Some("sun".into()),
        hour: Some(2),
        minute: Some(30),
        ..TopicSnapshotScheduler::default()
    };
    harness
        .schedulers
        .create(&mut scheduler, &harness.context)
        .await
        .unwrap()
}

fn snapshot_runner(harness: &Harness) -> TopicSnapshotRunner {
    TopicSnapshotRunner::new(
        harness.engine.clone(),
        harness.context.clone(),
        harness.topics.clone(),
        harness.schedulers.clone(),
        harness.locks.clone(),
    )
}

async fn insert_source_row(harness: &Harness, source: &Topic, key: &str, amount: i64) {
    insert_row(
        harness,
        &source.name,
        &[
            ("key", Value::String(key.into())),
            ("amount", Value::Decimal(BigDecimal::from(amount))),
        ],
    )
    .await;
}

#[tokio::test]
async fn snapshot_runner_source_schema_errors() {
    let harness = setup().await;
    let runner = snapshot_runner(&harness);
    let date = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();

    let mut missing_topic = TopicSnapshotScheduler {
        topic_id: TopicId::new("missing-topic"),
        target_topic_name: "snap".into(),
        ..TopicSnapshotScheduler::default()
    };
    let missing_topic = harness
        .schedulers
        .create(&mut missing_topic, &harness.context)
        .await
        .unwrap();
    let error = runner
        .run_job(&missing_topic.scheduler_id, date)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("not found"), "{error}");

    let mut other_ctx = harness.context.clone();
    other_ctx.principal.tenant_id = TenantId::new("tenant-2");
    let mut other_topic = topic(
        "other_orders",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    let other_topic = harness
        .topics
        .create(&mut other_topic, &other_ctx)
        .await
        .unwrap();
    let mut tenant_mismatch = TopicSnapshotScheduler {
        topic_id: other_topic.topic_id.clone(),
        target_topic_name: "snap".into(),
        ..TopicSnapshotScheduler::default()
    };
    let tenant_mismatch = harness
        .schedulers
        .create(&mut tenant_mismatch, &harness.context)
        .await
        .unwrap();
    let error = runner
        .run_job(&tenant_mismatch.scheduler_id, date)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("does not belong to tenant"),
        "{error}"
    );

    let synonym_topic = Topic {
        name: "synonym_orders".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Synonym,
        factors: vec![factor("key", FactorType::Text)],
        ..Topic::default()
    };
    let synonym_topic = create_topic(&harness, synonym_topic).await;
    let mut synonym_scheduler = TopicSnapshotScheduler {
        topic_id: synonym_topic.topic_id.clone(),
        target_topic_name: "snap".into(),
        ..TopicSnapshotScheduler::default()
    };
    let synonym_scheduler = harness
        .schedulers
        .create(&mut synonym_scheduler, &harness.context)
        .await
        .unwrap();
    let error = runner
        .run_job(&synonym_scheduler.scheduler_id, date)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("cannot apply to synonym"),
        "{error}"
    );
}

#[tokio::test]
async fn snapshot_runner_task_schema_and_pipeline_errors() {
    let harness = setup().await;
    let (source, _target, _task, _pipeline) = prepare_snapshot_base(&harness).await;
    let runner = snapshot_runner(&harness);
    let date = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();

    let mut missing_pipeline = TopicSnapshotScheduler {
        topic_id: source.topic_id.clone(),
        target_topic_name: "snap-missing".into(),
        pipeline_id: Some(PipelineId::new("missing-pipe")),
        ..TopicSnapshotScheduler::default()
    };
    let missing_pipeline = harness
        .schedulers
        .create(&mut missing_pipeline, &harness.context)
        .await
        .unwrap();
    let error = runner
        .run_job(&missing_pipeline.scheduler_id, date)
        .await
        .unwrap_err();
    assert!(matches!(error, KernelError::NotFound { .. }), "{error}");
    let lock = harness
        .locks
        .find_by_scheduler_and_process_date(
            &missing_pipeline.scheduler_id,
            missing_pipeline.frequency,
            date,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lock.status, TopicSnapshotJobLockStatus::Fail);

    let mut tenant_ctx = harness.context.clone();
    tenant_ctx.principal.tenant_id = TenantId::new("tenant-2");
    let mut tenant_pipeline = Pipeline {
        topic_id: source.topic_id.clone(),
        name: "tenant-pipeline".into(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        ..Pipeline::default()
    };
    let tenant_pipeline = harness
        .pipelines
        .create(&mut tenant_pipeline, &tenant_ctx)
        .await
        .unwrap();
    let mut tenant_scheduler = TopicSnapshotScheduler {
        topic_id: source.topic_id.clone(),
        target_topic_name: "snap-tenant".into(),
        pipeline_id: Some(tenant_pipeline.pipeline_id.clone()),
        ..TopicSnapshotScheduler::default()
    };
    let tenant_scheduler = harness
        .schedulers
        .create(&mut tenant_scheduler, &harness.context)
        .await
        .unwrap();
    let error = runner
        .run_job(&tenant_scheduler.scheduler_id, date)
        .await
        .unwrap_err();
    assert!(matches!(error, KernelError::NotFound { .. }), "{error}");

    let dangling_topic = topic(
        "dangling_topic",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    let dangling_topic = create_topic(&harness, dangling_topic).await;
    let dangling_pipeline = Pipeline {
        topic_id: dangling_topic.topic_id.clone(),
        name: "dangling-pipeline".into(),
        trigger_type: Some(PipelineTriggerType::Insert),
        enabled: Some(true),
        ..Pipeline::default()
    };
    let dangling_pipeline = create_pipeline(&harness, dangling_pipeline).await;
    harness
        .topics
        .delete(&dangling_topic.topic_id, &harness.context)
        .await
        .unwrap();
    let mut missing_topic_scheduler = TopicSnapshotScheduler {
        topic_id: source.topic_id.clone(),
        target_topic_name: "snap-dangling".into(),
        pipeline_id: Some(dangling_pipeline.pipeline_id.clone()),
        ..TopicSnapshotScheduler::default()
    };
    let missing_topic_scheduler = harness
        .schedulers
        .create(&mut missing_topic_scheduler, &harness.context)
        .await
        .unwrap();
    let error = runner
        .run_job(&missing_topic_scheduler.scheduler_id, date)
        .await
        .unwrap_err();
    assert!(matches!(error, KernelError::NotFound { .. }), "{error}");
}

#[tokio::test]
async fn snapshot_runner_filter_lookup_branches() {
    // Successful lookup through the filter's conditional parameter.
    let harness = setup().await;
    let (source, target, _task, pipeline) = prepare_snapshot_base(&harness).await;
    let inner = joint(vec![condition(
        Parameter::topic_factor(source.topic_id.clone(), factor_id(&source, "amount")),
        ParameterExpressionOperator::NotEmpty,
        None,
    )]);
    let filter = joint(vec![condition(
        Parameter::Variable {
            conditional: true,
            on: Some(inner),
            variable_name: Some("processStartYear".into()),
            factor_name: None,
        },
        ParameterExpressionOperator::Equals,
        Some(Parameter::Variable {
            conditional: false,
            on: None,
            variable_name: Some("processStartYear".into()),
            factor_name: None,
        }),
    )]);
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        Some(filter),
        TopicSnapshotFrequency::Daily,
    )
    .await;
    insert_source_row(&harness, &source, "a", 15).await;
    let runner = snapshot_runner(&harness);
    let date = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    let result = runner
        .run_job(&scheduler.scheduler_id, date)
        .await
        .unwrap();
    assert_eq!(result.task_count, 1);
    assert_eq!(result.processed_count, 1);

    // Missing factor in a filter resolves through the lookup error path.
    let harness = setup().await;
    let (source, target, _task, pipeline) = prepare_snapshot_base(&harness).await;
    let inner = joint(vec![condition(
        Parameter::topic_factor(source.topic_id.clone(), FactorId::new("missing-factor")),
        ParameterExpressionOperator::NotEmpty,
        None,
    )]);
    let filter = joint(vec![condition(
        Parameter::Variable {
            conditional: true,
            on: Some(inner),
            variable_name: Some("processStartYear".into()),
            factor_name: None,
        },
        ParameterExpressionOperator::Equals,
        Some(Parameter::Variable {
            conditional: false,
            on: None,
            variable_name: Some("processStartYear".into()),
            factor_name: None,
        }),
    )]);
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        Some(filter),
        TopicSnapshotFrequency::Daily,
    )
    .await;
    let runner = snapshot_runner(&harness);
    let error = runner
        .run_job(&scheduler.scheduler_id, date)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("missing-factor"), "{error}");

    // Factor reference from another topic resolves through the lookup error path.
    let harness = setup().await;
    let (source, target, _task, pipeline) = prepare_snapshot_base(&harness).await;
    let inner = joint(vec![condition(
        Parameter::topic_factor(TopicId::new("other-topic"), FactorId::new("other-factor")),
        ParameterExpressionOperator::NotEmpty,
        None,
    )]);
    let filter = joint(vec![condition(
        Parameter::Variable {
            conditional: true,
            on: Some(inner),
            variable_name: Some("processStartYear".into()),
            factor_name: None,
        },
        ParameterExpressionOperator::Equals,
        Some(Parameter::Variable {
            conditional: false,
            on: None,
            variable_name: Some("processStartYear".into()),
            factor_name: None,
        }),
    )]);
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        Some(filter),
        TopicSnapshotFrequency::Daily,
    )
    .await;
    let runner = snapshot_runner(&harness);
    let error = runner
        .run_job(&scheduler.scheduler_id, date)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("other-topic"), "{error}");

    // Empty filter joint is treated as no filter.
    let harness = setup().await;
    let (source, target, _task, pipeline) = prepare_snapshot_base(&harness).await;
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        Some(ParameterJoint::default()),
        TopicSnapshotFrequency::Daily,
    )
    .await;
    insert_source_row(&harness, &source, "a", 15).await;
    let runner = snapshot_runner(&harness);
    let result = runner
        .run_job(&scheduler.scheduler_id, date)
        .await
        .unwrap();
    assert_eq!(result.task_count, 1);
    assert_eq!(result.processed_count, 1);
}

#[tokio::test]
async fn snapshot_runner_raw_task_rows_and_skipped_update() {
    let data_memory = Arc::new(MemoryStorage::new());
    let metadata = Arc::new(MemoryStorage::new());
    let harness = setup_with_storages(data_memory.clone(), metadata, KernelConfig::default()).await;
    let (source, target, task, pipeline) = prepare_snapshot_base(&harness).await;
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        None,
        TopicSnapshotFrequency::Daily,
    )
    .await;
    let date = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    let now = harness.context.clock.now();
    let task_schema = harness.topics.schema_of(&task).await.unwrap();
    let table = task_schema.table_ref(None);

    let mut lock = TopicSnapshotJobLock {
        scheduler_id: scheduler.scheduler_id.clone(),
        frequency: scheduler.frequency,
        process_date: Some(date),
        ..TopicSnapshotJobLock::default()
    };
    let lock = harness
        .locks
        .create(&mut lock, &harness.context)
        .await
        .unwrap();
    let mut raw = Row::new();
    raw.insert("id_".into(), Value::Int(9001));
    raw.insert("tenant_id_".into(), Value::String("tenant-1".into()));
    raw.insert("insert_time_".into(), Value::DateTime(now));
    raw.insert("update_time_".into(), Value::DateTime(now));
    raw.insert("data_".into(), Value::Null);
    let factor_values = vec![
        ("originaldataid", Value::Int(1)),
        ("key", Value::String("a".into())),
        ("amount", Value::Decimal(BigDecimal::from(15))),
        (
            "status",
            Value::String("ready".into()),
        ),
        (
            "snapshottag",
            Value::String(build_snapshot_tag(date, TopicSnapshotFrequency::Daily)),
        ),
        (
            "targettopicname",
            Value::String(target.name.clone()),
        ),
        ("jobid", Value::String(lock.lock_id.to_string())),
        (
            "schedulerid",
            Value::String(scheduler.scheduler_id.to_string()),
        ),
    ];
    for (name, value) in factor_values {
        let column = task_schema.column_for_factor(name).unwrap().to_string();
        raw.insert(column, value);
    }
    data_memory.insert(&table, &raw).await.unwrap();

    let runner = snapshot_runner(&harness);
    let result = runner
        .run_job(&scheduler.scheduler_id, date)
        .await
        .unwrap();
    assert_eq!(result.task_count, 0);
    assert_eq!(result.processed_count, 1);
    assert_eq!(result.status, Some(TopicSnapshotJobLockStatus::Success));
    let target_rows = read_rows(&harness, &target).await;
    assert_eq!(target_rows.len(), 1);
    assert_eq!(target_rows[0].get("key"), Some(&Value::String("a".into())));
    assert_eq!(
        target_rows[0].get("amount"),
        Some(&Value::Decimal(BigDecimal::from(15)))
    );

    // Raw task row missing id_ reports an error.
    let date2 = NaiveDate::from_ymd_opt(2026, 1, 2).unwrap();
    let mut lock2 = TopicSnapshotJobLock {
        scheduler_id: scheduler.scheduler_id.clone(),
        frequency: scheduler.frequency,
        process_date: Some(date2),
        ..TopicSnapshotJobLock::default()
    };
    let lock2 = harness
        .locks
        .create(&mut lock2, &harness.context)
        .await
        .unwrap();
    let mut missing_id = Row::new();
    missing_id.insert("data_".into(), Value::Null);
    for (name, value) in [
        ("status", Value::String("ready".into())),
        ("jobid", Value::String(lock2.lock_id.to_string())),
        (
            "schedulerid",
            Value::String(scheduler.scheduler_id.to_string()),
        ),
        ("targettopicname", Value::String(target.name.clone())),
    ] {
        let column = task_schema.column_for_factor(name).unwrap().to_string();
        missing_id.insert(column, value);
    }
    data_memory.insert(&table, &missing_id).await.unwrap();
    let error = runner
        .run_job(&scheduler.scheduler_id, date2)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("task row id is missing"),
        "{error}"
    );

    // Update that affects zero rows (race) skips the row and finishes.
    let data_memory = Arc::new(MemoryStorage::new());
    let scripted = Arc::new(ScriptedStorage::new(data_memory));
    let metadata = Arc::new(MemoryStorage::new());
    let harness = setup_with_storages(scripted.clone(), metadata, KernelConfig::default()).await;
    let (source, target, task, pipeline) = prepare_snapshot_base(&harness).await;
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        None,
        TopicSnapshotFrequency::Daily,
    )
    .await;
    insert_source_row(&harness, &source, "a", 15).await;
    scripted.state().update_apply_zero.store(1, Ordering::SeqCst);
    let runner = snapshot_runner(&harness);
    let result = runner
        .run_job(&scheduler.scheduler_id, date)
        .await
        .unwrap();
    assert!(result.locked);
    assert_eq!(result.task_count, 1);
    assert_eq!(result.processed_count, 0);
    assert_eq!(result.status, Some(TopicSnapshotJobLockStatus::Success));
    let task_rows = read_rows(&harness, &task).await;
    assert_eq!(task_rows.len(), 1);
    assert_eq!(
        task_rows[0].get("status"),
        Some(&Value::String("processed".into()))
    );
    assert!(read_rows(&harness, &target).await.is_empty());
}

#[tokio::test]
async fn snapshot_runner_try_to_lock_errors_adhoc_and_run_scheduler() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "lock_orders",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let mut scheduler = TopicSnapshotScheduler {
        topic_id: source.topic_id.clone(),
        target_topic_name: "snap".into(),
        frequency: TopicSnapshotFrequency::Daily,
        ..TopicSnapshotScheduler::default()
    };
    let scheduler = harness
        .schedulers
        .create(&mut scheduler, &harness.context)
        .await
        .unwrap();
    let date = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();

    let scripted = Arc::new(ScriptedStorage::new(harness.metadata.clone()));
    *scripted.state().find_one_none_table.lock().unwrap() =
        Some("topic_snapshot_job_locks".into());
    *scripted.state().insert_error.lock().unwrap() = Some((
        "topic_snapshot_job_locks".into(),
        InsertErrorKind::Constraint,
    ));
    let locks = Arc::new(TopicSnapshotJobLockService::new(scripted.clone()));
    let runner = TopicSnapshotRunner::new(
        harness.engine.clone(),
        harness.context.clone(),
        harness.topics.clone(),
        harness.schedulers.clone(),
        locks,
    );
    let result = runner
        .run_job(&scheduler.scheduler_id, date)
        .await
        .unwrap();
    assert_eq!(
        result,
        TopicSnapshotRunResult {
            lock_id: None,
            locked: false,
            task_count: 0,
            processed_count: 0,
            status: None,
        }
    );

    *scripted.state().insert_error.lock().unwrap() = Some((
        "topic_snapshot_job_locks".into(),
        InsertErrorKind::Backend,
    ));
    let error = runner
        .run_job(&scheduler.scheduler_id, date)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("insert boom"), "{error}");
    *scripted.state().insert_error.lock().unwrap() = None;
    *scripted.state().find_one_none_table.lock().unwrap() = None;

    // Runner with a prepared snapshot pipeline.
    let harness = setup().await;
    let (source, target, _task, pipeline) = prepare_snapshot_base(&harness).await;
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        None,
        TopicSnapshotFrequency::Daily,
    )
    .await;
    let runner = snapshot_runner(&harness);
    let error = runner
        .run_job(&TopicSnapshotSchedulerId::new("missing-scheduler"), date)
        .await
        .unwrap_err();
    assert!(matches!(error, KernelError::NotFound { .. }), "{error}");
    let error = runner
        .adhoc(&TopicSnapshotSchedulerId::new("missing-scheduler"), date)
        .await
        .unwrap_err();
    assert!(matches!(error, KernelError::NotFound { .. }), "{error}");

    let mut other_context = harness.context.clone();
    other_context.principal.tenant_id = TenantId::new("tenant-2");
    let other_runner = TopicSnapshotRunner::new(
        harness.engine.clone(),
        other_context,
        harness.topics.clone(),
        harness.schedulers.clone(),
        harness.locks.clone(),
    );
    let error = other_runner
        .adhoc(&scheduler.scheduler_id, date)
        .await
        .unwrap_err();
    assert!(matches!(error, KernelError::NotFound { .. }), "{error}");

    let result = runner
        .run_scheduler(&scheduler.scheduler_id, date)
        .await
        .unwrap();
    assert!(result.locked);
    assert_eq!(result.task_count, 0);
    assert_eq!(result.processed_count, 0);
    assert_eq!(result.status, Some(TopicSnapshotJobLockStatus::Success));
}

#[tokio::test]
async fn read_factor_falls_back_to_first_projected_column() {
    let data = Arc::new(MemoryStorage::new());
    let scripted = Arc::new(ScriptedStorage::new(data));
    let metadata = Arc::new(MemoryStorage::new());
    let harness = setup_with_storages(scripted.clone(), metadata, KernelConfig::default()).await;
    let source = create_topic(
        &harness,
        topic(
            "projection_source",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    insert_row(
        &harness,
        "projection_source",
        &[
            ("key", Value::String("a".into())),
            ("amount", Value::Decimal(BigDecimal::from(99))),
        ],
    )
    .await;
    let request = create_topic(
        &harness,
        topic(
            "projection_request",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let by = joint(vec![condition(
        Parameter::topic_factor(source.topic_id.clone(), factor_id(&source, "key")),
        ParameterExpressionOperator::Equals,
        Some(Parameter::topic_factor(
            request.topic_id.clone(),
            factor_id(&request, "key"),
        )),
    )]);
    create_pipeline(
        &harness,
        pipeline_with_actions(
            &request.topic_id,
            "projection-read",
            vec![PipelineAction::ReadFactor {
                action_id: Default::default(),
                topic_id: source.topic_id.clone(),
                variable_name: "amount_value".into(),
                factor_id: factor_id(&source, "amount").into(),
                arithmetic: None,
                by: Some(by),
            }],
        ),
    )
    .await;
    *scripted.state().projection_key_override.lock().unwrap() = Some("other_name".into());
    let before = harness.sink.logs().len();
    insert_row(
        &harness,
        "projection_request",
        &[("key", Value::String("a".into()))],
    )
    .await;
    let log = harness.sink.logs().into_iter().nth(before).unwrap();
    assert_eq!(log.status, Some(MonitorLogStatus::Done), "{log:?}");
    let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
    assert_eq!(action.status, Some(MonitorLogStatus::Done));
    assert_eq!(action.touched, Some(json!({"data": 99})));
}

#[tokio::test]
async fn monitor_log_service_storage_error_paths() {
    // Metadata lookup failure while resolving the monitor log topic schema.
    let metadata_inner = setup_metadata().await;
    let metadata = Arc::new(ScriptedStorage::new(metadata_inner));
    let data = Arc::new(ScriptedStorage::new(Arc::new(MemoryStorage::new())));
    let resolver = Arc::new(StaticStorageResolver::new());
    resolver.insert("ds1", data.clone(), None);
    let context = DataContext::new(Principal::new("tenant-1").with_user("u-1", "user"))
        .with_ids(Arc::new(SequenceIdGenerator::new(300)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));
    let topics = Arc::new(TopicService::new(metadata.clone(), resolver.clone()));
    let mut monitor = Topic {
        name: "raw_pipeline_monitor_log".into(),
        topic_type: TopicType::Raw,
        kind: TopicKind::System,
        data_source_id: Some("ds1".into()),
        ..Topic::default()
    };
    topics.create(&mut monitor, &context).await.unwrap();
    let service = PipelineMonitorLogDataService::new(
        topics.clone(),
        resolver.clone(),
        context.clone(),
    );

    *metadata.state().find_one_error_message.lock().unwrap() = Some("metadata-boom".into());
    let error = service.find_last(1, "t", "tenant-1").await.unwrap_err();
    assert!(error.to_string().contains("metadata-boom"), "{error}");
    *metadata.state().find_one_error_message.lock().unwrap() = None;

    *data.state().find_error_message.lock().unwrap() = Some("data-boom".into());
    let error = service.find_last(1, "t", "tenant-1").await.unwrap_err();
    assert!(error.to_string().contains("data-boom"), "{error}");
    let error = service
        .find_error_log_with_uid("uid")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("data-boom"), "{error}");
    let error = service
        .stats(&ng::model::MonitorLogStatsCriteria::default())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("data-boom"), "{error}");
    let error = service
        .insight(&ng::model::MonitorLogInsightCriteria::default())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("data-boom"), "{error}");
}

#[tokio::test]
async fn snapshot_scheduler_service_storage_error_paths() {
    let metadata_inner = setup_metadata().await;
    let scripted = Arc::new(ScriptedStorage::new(metadata_inner));
    let service = TopicSnapshotSchedulerService::new(scripted.clone());
    let context = DataContext::new(Principal::new("tenant-1").with_user("u-1", "user"))
        .with_ids(Arc::new(SequenceIdGenerator::new(400)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));
    let mut scheduler = TopicSnapshotScheduler {
        topic_id: TopicId::new("topic-1"),
        target_topic_name: "snap".into(),
        ..TopicSnapshotScheduler::default()
    };
    let created = service.create(&mut scheduler, &context).await.unwrap();

    *scripted.state().find_one_error_message.lock().unwrap() = Some("find-one-boom".into());
    let mut update = created.clone();
    update.target_topic_name = "renamed".into();
    let error = service.update(&mut update, &context).await.unwrap_err();
    assert!(error.to_string().contains("find-one-boom"), "{error}");
    let error = service
        .find_by_id(&created.scheduler_id)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("find-one-boom"), "{error}");
    *scripted.state().find_one_error_message.lock().unwrap() = None;

    *scripted.state().update_error_message.lock().unwrap() = Some("update-boom".into());
    let mut update = created.clone();
    update.target_topic_name = "renamed".into();
    let error = service.update(&mut update, &context).await.unwrap_err();
    assert!(error.to_string().contains("update-boom"), "{error}");
    *scripted.state().update_error_message.lock().unwrap() = None;

    *scripted.state().delete_error_message.lock().unwrap() = Some("delete-boom".into());
    let error = service
        .delete(&created.scheduler_id, &context)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("delete-boom"), "{error}");
    *scripted.state().delete_error_message.lock().unwrap() = None;

    *scripted.state().find_error_message.lock().unwrap() = Some("find-list-boom".into());
    let error = service
        .find_by_topic(&TopicId::new("topic-1"))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("find-list-boom"), "{error}");
    let error = service.find_all(None).await.unwrap_err();
    assert!(error.to_string().contains("find-list-boom"), "{error}");
    let error = service.find_all(Some(&context.tenant_id().clone())).await.unwrap_err();
    assert!(error.to_string().contains("find-list-boom"), "{error}");
    let error = service.find_all_enabled().await.unwrap_err();
    assert!(error.to_string().contains("find-list-boom"), "{error}");
    *scripted.state().find_error_message.lock().unwrap() = None;

    *scripted.state().page_error_message.lock().unwrap() = Some("page-boom".into());
    let error = service
        .find_page_by_topic_and_frequency(&TopicSnapshotSchedulerCriteria {
            topic_id: Some(TopicId::new("topic-1")),
            frequency: Some(vec![
                TopicSnapshotFrequency::Daily,
                TopicSnapshotFrequency::Weekly,
            ]),
            tenant_id: Some(context.tenant_id().clone()),
            page_number: 1,
            page_size: 10,
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("page-boom"), "{error}");
    *scripted.state().page_error_message.lock().unwrap() = None;

    // Insert failure while creating a scheduler.
    *scripted.state().insert_error.lock().unwrap() = Some((
        "topic_snapshot_schedulers".into(),
        InsertErrorKind::Backend,
    ));
    let mut failing_create = TopicSnapshotScheduler {
        topic_id: TopicId::new("topic-1"),
        target_topic_name: "fail-create".into(),
        ..TopicSnapshotScheduler::default()
    };
    let error = service
        .create(&mut failing_create, &context)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("insert boom"), "{error}");
    *scripted.state().insert_error.lock().unwrap() = None;

    // Job lock service storage failures.
    let locks = TopicSnapshotJobLockService::new(scripted.clone());
    let process_date = NaiveDate::from_ymd_opt(2026, 1, 2).unwrap();
    *scripted.state().insert_error.lock().unwrap() = Some((
        "topic_snapshot_job_locks".into(),
        InsertErrorKind::Backend,
    ));
    let mut failing_lock = TopicSnapshotJobLock {
        lock_id: ng::model::TopicSnapshotJobLockId::new("lock-fail"),
        scheduler_id: TopicSnapshotSchedulerId::new("sch-1"),
        process_date: Some(process_date),
        ..TopicSnapshotJobLock::default()
    };
    let error = locks.create(&mut failing_lock, &context).await.unwrap_err();
    assert!(error.to_string().contains("insert boom"), "{error}");
    *scripted.state().insert_error.lock().unwrap() = None;

    let mut lock = TopicSnapshotJobLock {
        lock_id: ng::model::TopicSnapshotJobLockId::new("lock-1"),
        scheduler_id: TopicSnapshotSchedulerId::new("sch-1"),
        process_date: Some(process_date),
        ..TopicSnapshotJobLock::default()
    };
    let created_lock = locks.create(&mut lock, &context).await.unwrap();
    *scripted.state().update_error_message.lock().unwrap() = Some("lock-update-boom".into());
    let mut updated_lock = created_lock.clone();
    updated_lock.row_count = 3;
    let error = locks.update(&mut updated_lock, &context).await.unwrap_err();
    assert!(error.to_string().contains("lock-update-boom"), "{error}");
    *scripted.state().update_error_message.lock().unwrap() = None;

    *scripted.state().find_one_table_error.lock().unwrap() = Some((
        "topic_snapshot_job_locks".into(),
        "lock-lookup-boom".into(),
    ));
    let error = locks.find_by_id(&created_lock.lock_id).await.unwrap_err();
    assert!(error.to_string().contains("lock-lookup-boom"), "{error}");
    let error = locks
        .find_by_scheduler_and_process_date(
            &TopicSnapshotSchedulerId::new("sch-1"),
            TopicSnapshotFrequency::Daily,
            process_date,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("lock-lookup-boom"), "{error}");
    *scripted.state().find_one_table_error.lock().unwrap() = None;
}

#[tokio::test]
async fn agent_storage_error_paths() {
    let metadata_inner = setup_metadata().await;
    let metadata = Arc::new(ScriptedStorage::new(metadata_inner));
    let resolver = Arc::new(StaticStorageResolver::new());
    resolver.insert("ds1", Arc::new(MemoryStorage::new()) as Arc<dyn Storage>, None);
    let context = DataContext::new(Principal::new("tenant-1").with_user("u-1", "user"))
        .with_ids(Arc::new(SequenceIdGenerator::new(500)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));
    let topics = Arc::new(TopicService::new(metadata.clone(), resolver.clone()));
    let pipelines = Arc::new(PipelineService::new(metadata.clone()));
    let schedulers = Arc::new(TopicSnapshotSchedulerService::new(metadata.clone()));
    let locks = Arc::new(TopicSnapshotJobLockService::new(metadata.clone()));
    let mut source = Topic {
        name: "agent_error_source".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        data_source_id: Some("ds1".into()),
        factors: vec![factor("key", FactorType::Text)],
        ..Topic::default()
    };
    topics.create(&mut source, &context).await.unwrap();
    let runtime = Arc::new(KernelRuntime::new(
        topics.clone(),
        pipelines.clone(),
        resolver.clone(),
        Arc::new(ExternalWriterRegistry::new()),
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

    *metadata.state().find_one_error_message.lock().unwrap() = Some("pipeline-find-boom".into());
    let input = AgentPipelineYaml {
        name: "agent-error-pipeline".into(),
        source_topic_name: "agent_error_source".into(),
        ..AgentPipelineYaml::default()
    };
    let error = match build_pipeline_from_agent(
        &input,
        &TenantId::new("tenant-1"),
        &pipelines,
        &topics,
    )
    .await
    {
        Ok(_) => panic!("expected build agent pipeline error"),
        Err(error) => error,
    };
    assert!(error.message.contains("pipeline-find-boom"), "{error}");

    let result = load_agent_view(
        State(surface.clone()),
        Query(HashMap::from([("pipelineId".to_string(), "p-1".to_string())])),
    )
    .await;
    let error = match result {
        Ok(_) => panic!("expected load agent view error"),
        Err(error) => error,
    };
    assert!(error.message.contains("pipeline-find-boom"), "{error}");

    let result = find_agent_view_by_name(
        State(surface),
        Query(HashMap::from([("query_name".to_string(), "agent-error-pipeline".to_string())])),
    )
    .await;
    let error = match result {
        Ok(_) => panic!("expected find agent view error"),
        Err(error) => error,
    };
    assert!(error.message.contains("pipeline-find-boom"), "{error}");
}

fn divide_by_zero_by() -> ParameterJoint {
    joint(vec![condition(
        Parameter::constant("x{&old}"),
        ParameterExpressionOperator::Equals,
        Some(Parameter::constant("1")),
    )])
}

fn valid_key_by(request: &Topic, target: &Topic) -> ParameterJoint {
    joint(vec![condition(
        Parameter::topic_factor(request.topic_id.clone(), factor_id(request, "key")),
        ParameterExpressionOperator::Equals,
        Some(Parameter::topic_factor(
            target.topic_id.clone(),
            factor_id(target, "key"),
        )),
    )])
}

fn key_mapping(_request: &Topic, target: &Topic, source: Parameter) -> Vec<MappingFactor> {
    vec![MappingFactor {
        source: Some(source),
        factor_id: factor_id(target, "key").into(),
        arithmetic: None,
    }]
}

#[tokio::test]
async fn action_by_and_parameter_error_matrix() {
    let harness = setup().await;
    let request = create_topic(
        &harness,
        topic(
            "matrix_request",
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
            "matrix_target",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    // Seed a target row for update-path actions.
    insert_row(
        &harness,
        "matrix_target",
        &[("key", Value::String("k".into()))],
    )
    .await;

    let request_key = || Parameter::topic_factor(request.topic_id.clone(), factor_id(&request, "key"));
    let bad_by = divide_by_zero_by();
    let bad_constant = || Parameter::constant("x{&old}");
    let actions: Vec<(&str, PipelineAction)> = vec![
        (
            "by-read-row",
            PipelineAction::ReadRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                variable_name: "v".into(),
                by: Some(bad_by.clone()),
            },
        ),
        (
            "by-read-rows",
            PipelineAction::ReadRows {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                variable_name: "v".into(),
                by: Some(bad_by.clone()),
            },
        ),
        (
            "by-read-factor",
            PipelineAction::ReadFactor {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                variable_name: "v".into(),
                factor_id: factor_id(&target, "key").into(),
                arithmetic: None,
                by: Some(bad_by.clone()),
            },
        ),
        (
            "by-read-factors",
            PipelineAction::ReadFactors {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                variable_name: "v".into(),
                factor_id: factor_id(&target, "key").into(),
                by: Some(bad_by.clone()),
            },
        ),
        (
            "by-exists",
            PipelineAction::Exists {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                variable_name: "v".into(),
                by: Some(bad_by.clone()),
            },
        ),
        (
            "by-delete-row",
            PipelineAction::DeleteRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                by: Some(bad_by.clone()),
            },
        ),
        (
            "by-delete-rows",
            PipelineAction::DeleteRows {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                by: Some(bad_by.clone()),
            },
        ),
        (
            "by-insert-or-merge",
            PipelineAction::InsertOrMergeRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                mapping: key_mapping(&request, &target, request_key()),
                by: Some(bad_by.clone()),
                accumulate_mode: AccumulateMode::Standard,
            },
        ),
        (
            "by-merge",
            PipelineAction::MergeRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                mapping: key_mapping(&request, &target, request_key()),
                by: Some(bad_by.clone()),
                accumulate_mode: AccumulateMode::Standard,
            },
        ),
        (
            "by-write-factor",
            PipelineAction::WriteFactor {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                factor_id: factor_id(&target, "key").into(),
                source: Some(request_key()),
                arithmetic: None,
                by: Some(bad_by.clone()),
                accumulate_mode: AccumulateMode::Standard,
            },
        ),
        (
            "alarm-message-error",
            PipelineAction::Alarm {
                action_id: Default::default(),
                conditional: false,
                on: None,
                severity: AlarmActionSeverity::Medium,
                message: Some("x{&old}".into()),
            },
        ),
        (
            "alarm-success",
            PipelineAction::Alarm {
                action_id: Default::default(),
                conditional: false,
                on: None,
                severity: AlarmActionSeverity::Medium,
                message: Some("alarm".into()),
            },
        ),
        (
            "copy-source-error",
            PipelineAction::CopyToMemory {
                action_id: Default::default(),
                variable_name: "copy_bad".into(),
                source: Some(bad_constant()),
            },
        ),
        (
            "insert-mapping-error",
            PipelineAction::InsertRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                mapping: key_mapping(&request, &target, bad_constant()),
                accumulate_mode: AccumulateMode::Standard,
            },
        ),
        (
            "merge-mapping-error",
            PipelineAction::MergeRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                mapping: key_mapping(&request, &target, bad_constant()),
                by: Some(valid_key_by(&request, &target)),
                accumulate_mode: AccumulateMode::Standard,
            },
        ),
    ];
    for (name, action) in actions {
        create_pipeline(
            &harness,
            pipeline_with_actions(&request.topic_id, name, vec![action]),
        )
        .await;
    }
    let before = harness.sink.logs().len();
    insert_row(
        &harness,
        "matrix_request",
        &[("key", Value::String("k".into()))],
    )
    .await;
    let logs = harness.sink.logs();
    let new_logs = &logs[before..];
    assert_eq!(new_logs.len(), 15);
    let done: Vec<_> = new_logs
        .iter()
        .filter(|log| log.status == Some(MonitorLogStatus::Done))
        .collect();
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0].action_type, Some(ng::model::ActionType::Alarm));
    for log in new_logs.iter().filter(|log| log.status == Some(MonitorLogStatus::Error)) {
        let action = &log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0];
        assert!(action.error.as_deref().unwrap_or_default().contains("division by zero")
            || action.error.as_deref().unwrap_or_default().contains("previous trigger data")
            || action.error.as_deref().unwrap_or_default().contains("prefix"),
            "{:?}", action.error);
    }
}

#[tokio::test]
async fn action_storage_error_matrix() {
    let data = Arc::new(MemoryStorage::new());
    let scripted = Arc::new(ScriptedStorage::new(data));
    let metadata = Arc::new(MemoryStorage::new());
    let harness = setup_with_storages(scripted.clone(), metadata, KernelConfig::default()).await;
    let request = create_topic(
        &harness,
        topic(
            "storage_request",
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
            "storage_target",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    insert_row(
        &harness,
        "storage_target",
        &[("key", Value::String("k".into()))],
    )
    .await;
    let target_table = harness
        .topics
        .schema_of(&target)
        .await
        .unwrap()
        .table_ref(None)
        .name
        .clone();

    let request_key = || Parameter::topic_factor(request.topic_id.clone(), factor_id(&request, "key"));
    let by = valid_key_by(&request, &target);
    let mapping = key_mapping(&request, &target, request_key());
    let read_actions: Vec<(&str, PipelineAction)> = vec![
        (
            "find-read-row",
            PipelineAction::ReadRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                variable_name: "v".into(),
                by: Some(by.clone()),
            },
        ),
        (
            "find-read-rows",
            PipelineAction::ReadRows {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                variable_name: "v".into(),
                by: Some(by.clone()),
            },
        ),
        (
            "find-read-factor",
            PipelineAction::ReadFactor {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                variable_name: "v".into(),
                factor_id: factor_id(&target, "key").into(),
                arithmetic: None,
                by: Some(by.clone()),
            },
        ),
        (
            "find-read-factors",
            PipelineAction::ReadFactors {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                variable_name: "v".into(),
                factor_id: factor_id(&target, "key").into(),
                by: Some(by.clone()),
            },
        ),
        (
            "exists-error",
            PipelineAction::Exists {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                variable_name: "v".into(),
                by: Some(by.clone()),
            },
        ),
        (
            "find-delete-row",
            PipelineAction::DeleteRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                by: Some(by.clone()),
            },
        ),
        (
            "find-delete-rows",
            PipelineAction::DeleteRows {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                by: Some(by.clone()),
            },
        ),
        (
            "find-insert-or-merge",
            PipelineAction::InsertOrMergeRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                mapping: mapping.clone(),
                by: Some(by.clone()),
                accumulate_mode: AccumulateMode::Standard,
            },
        ),
        (
            "find-merge",
            PipelineAction::MergeRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                mapping: mapping.clone(),
                by: Some(by.clone()),
                accumulate_mode: AccumulateMode::Standard,
            },
        ),
        (
            "find-write-factor",
            PipelineAction::WriteFactor {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                factor_id: factor_id(&target, "key").into(),
                source: Some(request_key()),
                arithmetic: None,
                by: Some(by.clone()),
                accumulate_mode: AccumulateMode::Standard,
            },
        ),
        (
            "insert-storage-error",
            PipelineAction::InsertRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                mapping: mapping.clone(),
                accumulate_mode: AccumulateMode::Standard,
            },
        ),
    ];
    for (name, action) in read_actions {
        create_pipeline(
            &harness,
            pipeline_with_actions(&request.topic_id, name, vec![action]),
        )
        .await;
    }

    // find errors cover read/delete/retry find paths.
    *scripted.state().find_error_message.lock().unwrap() = Some("find-boom".into());
    *scripted.state().exists_error_message.lock().unwrap() = Some("exists-boom".into());
    *scripted.state().insert_error.lock().unwrap() = Some((
        target_table.clone(),
        InsertErrorKind::Backend,
    ));
    let before = harness.sink.logs().len();
    insert_row(
        &harness,
        "storage_request",
        &[("key", Value::String("k".into()))],
    )
    .await;
    let logs = harness.sink.logs();
    assert_eq!(logs.len() - before, 11);
    assert!(logs[before..].iter().all(|log| {
        let error = log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0]
            .error
            .clone()
            .unwrap_or_default();
        error.contains("find-boom") || error.contains("exists-boom") || error.contains("insert boom")
    }));

    // Clear find/exists/insert errors; update/delete errors cover mutation paths.
    *scripted.state().find_error_message.lock().unwrap() = None;
    *scripted.state().exists_error_message.lock().unwrap() = None;
    *scripted.state().insert_error.lock().unwrap() = None;
    *scripted.state().update_error_message.lock().unwrap() = Some("update-boom".into());
    *scripted.state().delete_error_message.lock().unwrap() = Some("delete-boom".into());
    let before = harness.sink.logs().len();
    insert_row(
        &harness,
        "storage_request",
        &[("key", Value::String("k".into()))],
    )
    .await;
    let logs = harness.sink.logs();
    assert_eq!(logs.len() - before, 11);
    let errors: Vec<String> = logs[before..]
        .iter()
        .map(|log| {
            log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0]
                .error
                .clone()
                .unwrap_or_default()
        })
        .collect();
    assert!(errors.iter().any(|error| error.contains("update-boom")));
    assert!(errors.iter().any(|error| error.contains("delete-boom")));

    // Insert constraint/backend errors cover insert failure paths.
    *scripted.state().update_error_message.lock().unwrap() = None;
    *scripted.state().delete_error_message.lock().unwrap() = None;
    *scripted.state().insert_error.lock().unwrap() = Some((
        target_table.clone(),
        InsertErrorKind::Backend,
    ));
    let before = harness.sink.logs().len();
    insert_row(
        &harness,
        "storage_request",
        &[("key", Value::String("new".into()))],
    )
    .await;
    let logs = harness.sink.logs();
    assert_eq!(logs.len() - before, 11);
    let errors: Vec<String> = logs[before..]
        .iter()
        .map(|log| {
            log.stages.as_ref().unwrap()[0].units.as_ref().unwrap()[0].actions[0]
                .error
                .clone()
                .unwrap_or_default()
        })
        .collect();
    assert!(errors.iter().any(|error| error.contains("insert boom")));
}

#[tokio::test]
async fn action_last_try_session_error_paths() {
    // Session begin failure on last try.
    let scenario = setup_retry_scenario(false, true, true, 0).await;
    scenario.scripted.state().update_zero.store(1, Ordering::SeqCst);
    *scenario.scripted.state().begin_error_message.lock().unwrap() = Some("begin-boom".into());
    let mut action_log = MonitorLogAction::default();
    run_retry_scenario(&scenario, &mut action_log).await;
    assert!(
        action_log.error.as_deref().unwrap_or_default().contains("begin-boom"),
        "{:?}",
        action_log.error
    );

    // Session find_one failure inside last try.
    let scenario = setup_retry_scenario(false, true, true, 0).await;
    scenario.scripted.state().update_zero.store(1, Ordering::SeqCst);
    *scenario
        .scripted
        .state()
        .session_find_one_error_message
        .lock()
        .unwrap() = Some("session-find-one-boom".into());
    let mut action_log = MonitorLogAction::default();
    run_retry_scenario(&scenario, &mut action_log).await;
    assert!(
        action_log
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("session-find-one-boom"),
        "{:?}",
        action_log.error
    );

    // Session update failure inside last try.
    let scenario = setup_retry_scenario(false, true, true, 0).await;
    scenario.scripted.state().update_zero.store(1, Ordering::SeqCst);
    *scenario
        .scripted
        .state()
        .session_update_error_message
        .lock()
        .unwrap() = Some("session-update-boom".into());
    let mut action_log = MonitorLogAction::default();
    run_retry_scenario(&scenario, &mut action_log).await;
    assert!(
        action_log
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("session-update-boom"),
        "{:?}",
        action_log.error
    );

    // Session insert failure when last try inserts a new row.
    let scenario = setup_retry_scenario(true, true, true, 0).await;
    scenario.scripted.state().update_zero.store(1, Ordering::SeqCst);
    *scenario.scripted.state().session_find_mode.lock().unwrap() = SessionFindMode::HideRows;
    *scenario
        .scripted
        .state()
        .session_insert_error_message
        .lock()
        .unwrap() = Some("session-insert-boom".into());
    let mut action_log = MonitorLogAction::default();
    run_retry_scenario(&scenario, &mut action_log).await;
    assert!(
        action_log
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("session-insert-boom"),
        "{:?}",
        action_log.error
    );
}

fn blank_variable_joint() -> ParameterJoint {
    joint(vec![condition(
        Parameter::Variable {
            conditional: false,
            on: None,
            variable_name: Some(" ".into()),
            factor_name: None,
        },
        ParameterExpressionOperator::Equals,
        Some(Parameter::constant("x")),
    )])
}

fn expect_compiled_error<T>(result: Result<T, KernelError>) -> KernelError {
    match result {
        Ok(_) => panic!("expected compile error"),
        Err(error) => error,
    }
}

fn compile_error_action_variants(topic_id: TopicId) -> Vec<PipelineAction> {
    vec![
        PipelineAction::ReadRow {
            action_id: Default::default(),
            topic_id: topic_id.clone(),
            variable_name: "v".into(),
            by: None,
        },
        PipelineAction::ReadRows {
            action_id: Default::default(),
            topic_id: topic_id.clone(),
            variable_name: "v".into(),
            by: None,
        },
        PipelineAction::ReadFactor {
            action_id: Default::default(),
            topic_id: topic_id.clone(),
            variable_name: "v".into(),
            factor_id: FactorId::new("f"),
            arithmetic: None,
            by: None,
        },
        PipelineAction::ReadFactors {
            action_id: Default::default(),
            topic_id: topic_id.clone(),
            variable_name: "v".into(),
            factor_id: FactorId::new("f"),
            by: None,
        },
        PipelineAction::Exists {
            action_id: Default::default(),
            topic_id: topic_id.clone(),
            variable_name: "v".into(),
            by: None,
        },
        PipelineAction::InsertRow {
            action_id: Default::default(),
            topic_id: topic_id.clone(),
            mapping: Vec::new(),
            accumulate_mode: AccumulateMode::Standard,
        },
        PipelineAction::InsertOrMergeRow {
            action_id: Default::default(),
            topic_id: topic_id.clone(),
            mapping: Vec::new(),
            by: None,
            accumulate_mode: AccumulateMode::Standard,
        },
        PipelineAction::MergeRow {
            action_id: Default::default(),
            topic_id: topic_id.clone(),
            mapping: Vec::new(),
            by: None,
            accumulate_mode: AccumulateMode::Standard,
        },
        PipelineAction::WriteFactor {
            action_id: Default::default(),
            topic_id: topic_id.clone(),
            factor_id: FactorId::new("f"),
            source: None,
            arithmetic: None,
            by: None,
            accumulate_mode: AccumulateMode::Standard,
        },
        PipelineAction::DeleteRow {
            action_id: Default::default(),
            topic_id: topic_id.clone(),
            by: None,
        },
        PipelineAction::DeleteRows {
            action_id: Default::default(),
            topic_id: topic_id.clone(),
            by: None,
        },
    ]
}

#[tokio::test]
async fn compile_action_topic_storage_and_mapping_error_paths() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "compile_error_source",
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
            "compile_error_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let base_pipeline = Pipeline {
        topic_id: source.topic_id.clone(),
        name: "compile-error-base".into(),
        ..Pipeline::default()
    };
    let base_context = build_compile_context(
        &base_pipeline,
        &harness.topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .unwrap();

    for action in compile_error_action_variants(TopicId::default()) {
        let error = expect_compiled_error(compile_action(&action, &base_context));
        assert!(
            error.to_string().contains("action topic id is required"),
            "{error}"
        );
    }
    for action in compile_error_action_variants(target.topic_id.clone()) {
        let error = expect_compiled_error(compile_action(&action, &base_context));
        assert!(
            error.to_string().contains("is not loaded for compilation"),
            "{error}"
        );
    }

    let alarm = PipelineAction::Alarm {
        action_id: Default::default(),
        conditional: true,
        on: Some(blank_variable_joint()),
        severity: AlarmActionSeverity::Medium,
        message: Some("m".into()),
    };
    let error = expect_compiled_error(compile_action(&alarm, &base_context));
    assert!(error.to_string().contains("variable name is required"), "{error}");

    for factor in [FactorId::new(""), FactorId::new("missing-factor")] {
        for action in [
            PipelineAction::ReadFactor {
                action_id: Default::default(),
                topic_id: source.topic_id.clone(),
                variable_name: "v".into(),
                factor_id: factor.clone(),
                arithmetic: None,
                by: None,
            },
            PipelineAction::ReadFactors {
                action_id: Default::default(),
                topic_id: source.topic_id.clone(),
                variable_name: "v".into(),
                factor_id: factor.clone(),
                by: None,
            },
        ] {
            let error = expect_compiled_error(compile_action(&action, &base_context));
            assert!(
                error.to_string().contains("factor")
                    && error.to_string().contains("action factor id is required")
                    || error.to_string().contains("not found in topic"),
                "{error}"
            );
        }
    }

    let valid_by = joint(vec![condition(
        Parameter::topic_factor(source.topic_id.clone(), factor_id(&source, "key")),
        ParameterExpressionOperator::Equals,
        Some(Parameter::constant("k")),
    )]);
    let ghost_mapping = vec![MappingFactor {
        source: Some(Parameter::topic_factor(
            source.topic_id.clone(),
            FactorId::new("ghost-factor"),
        )),
        factor_id: factor_id(&target, "key").into(),
        arithmetic: None,
    }];
    let mapping_actions = vec![
        PipelineAction::InsertRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            mapping: ghost_mapping.clone(),
            accumulate_mode: AccumulateMode::Standard,
        },
        PipelineAction::InsertOrMergeRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            mapping: ghost_mapping.clone(),
            by: Some(valid_by.clone()),
            accumulate_mode: AccumulateMode::Standard,
        },
        PipelineAction::MergeRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            mapping: ghost_mapping.clone(),
            by: Some(valid_by.clone()),
            accumulate_mode: AccumulateMode::Standard,
        },
        PipelineAction::WriteFactor {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            factor_id: factor_id(&target, "key").into(),
            source: Some(Parameter::topic_factor(
                source.topic_id.clone(),
                FactorId::new("ghost-factor"),
            )),
            arithmetic: None,
            by: Some(valid_by),
            accumulate_mode: AccumulateMode::Standard,
        },
    ];
    let load_both_pipeline = pipeline_with_actions(
        &source.topic_id,
        "load-both-topics",
        vec![PipelineAction::InsertRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            mapping: vec![MappingFactor {
                source: Some(Parameter::topic_factor(
                    source.topic_id.clone(),
                    factor_id(&source, "key"),
                )),
                factor_id: factor_id(&target, "key").into(),
                arithmetic: None,
            }],
            accumulate_mode: AccumulateMode::Standard,
        }],
    );
    let mapping_context = build_compile_context(
        &load_both_pipeline,
        &harness.topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .unwrap();
    for action in mapping_actions {
        let error = expect_compiled_error(compile_action(&action, &mapping_context));
        assert!(error.to_string().contains("ghost-factor"), "{error}");
    }
}

async fn update_topic_factors_row(
    harness: &Harness,
    topic: &Topic,
    mutate: impl FnOnce(&mut Vec<serde_json::Value>),
) {
    let table = TableRef::new("topics");
    let criteria = Criteria::single(Condition::Expr(Expr::column_equals(
        "topic_id",
        Value::String(topic.topic_id.to_string()),
    )));
    let request = FindRequest::new(table.clone()).criteria(criteria.clone());
    let row = harness.metadata.find_one(&request).await.unwrap().unwrap();
    let mut factors = row
        .get("factors")
        .unwrap()
        .clone()
        .into_json()
        .as_array()
        .unwrap()
        .clone();
    mutate(&mut factors);
    let mut values = Row::new();
    values.insert(
        "factors".into(),
        Value::from_json(serde_json::Value::Array(factors)),
    );
    harness
        .metadata
        .update(&UpdateRequest::new(table, criteria, values))
        .await
        .unwrap();
}

#[tokio::test]
async fn compile_pipeline_reference_catalog_and_prerequisite_errors() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "compile_pipe_source",
            TopicType::Distinct,
            vec![
                factor("key", FactorType::Text),
                factor("amount", FactorType::Number),
            ],
        ),
    )
    .await;
    let base_pipeline = Pipeline {
        topic_id: source.topic_id.clone(),
        name: "compile-pipe-base".into(),
        ..Pipeline::default()
    };

    // Pipeline, stage and unit prerequisite compilation errors.
    let mut pipeline_on = base_pipeline.clone();
    pipeline_on.conditional = true;
    pipeline_on.on = Some(blank_variable_joint());
    let ctx = build_compile_context(
        &pipeline_on,
        &harness.topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .unwrap();
    let error = expect_compiled_error(compile_pipeline_with_context(&pipeline_on, &ctx));
    assert!(error.to_string().contains("variable name is required"), "{error}");

    let mut stage_on = base_pipeline.clone();
    stage_on.stages = vec![PipelineStage {
        name: "s".into(),
        conditional: true,
        on: Some(blank_variable_joint()),
        ..PipelineStage::default()
    }];
    let ctx = build_compile_context(
        &stage_on,
        &harness.topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .unwrap();
    let error = expect_compiled_error(compile_pipeline_with_context(&stage_on, &ctx));
    assert!(error.to_string().contains("variable name is required"), "{error}");

    let mut unit_on = base_pipeline.clone();
    unit_on.stages = vec![PipelineStage {
        name: "s".into(),
        units: vec![PipelineUnit {
            name: "u".into(),
            conditional: true,
            on: Some(blank_variable_joint()),
            ..PipelineUnit::default()
        }],
        ..PipelineStage::default()
    }];
    let ctx = build_compile_context(
        &unit_on,
        &harness.topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .unwrap();
    let error = expect_compiled_error(compile_pipeline_with_context(&unit_on, &ctx));
    assert!(error.to_string().contains("variable name is required"), "{error}");

    // Condition with only a right-hand parameter.
    let mut right_only = base_pipeline.clone();
    right_only.on = Some(ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![ParameterCondition::Expression(ParameterExpression {
            left: None,
            operator: Some(ParameterExpressionOperator::Equals),
            right: Some(Parameter::constant("x")),
        })],
    });
    build_compile_context(
        &right_only,
        &harness.topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .unwrap();

    // Parameter references with a blank topic id or blank factor id are skipped.
    let blank_topic_pipeline = pipeline_with_actions(
        &source.topic_id,
        "blank-topic-ref",
        vec![PipelineAction::CopyToMemory {
            action_id: Default::default(),
            variable_name: "v".into(),
            source: Some(Parameter::Topic {
                conditional: false,
                on: None,
                topic_id: TopicId::default(),
                factor_id: FactorId::new("f"),
            }),
        }],
    );
    build_compile_context(
        &blank_topic_pipeline,
        &harness.topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .unwrap();

    let blank_factor_pipeline = pipeline_with_actions(
        &source.topic_id,
        "blank-factor-ref",
        vec![PipelineAction::CopyToMemory {
            action_id: Default::default(),
            variable_name: "v".into(),
            source: Some(Parameter::Topic {
                conditional: false,
                on: None,
                topic_id: source.topic_id.clone(),
                factor_id: FactorId::default(),
            }),
        }],
    );
    let blank_factor_context = build_compile_context(
        &blank_factor_pipeline,
        &harness.topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .unwrap();
    assert!(
        compile_pipeline_with_context(&blank_factor_pipeline, &blank_factor_context).is_err()
    );

    // Topic catalog skips factors with blank factor ids.
    let id_topic = create_topic(
        &harness,
        topic(
            "catalog_blank_id_topic",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    update_topic_factors_row(&harness, &id_topic, |factors| {
        factors[0]["factorId"] = json!("");
    })
    .await;
    let catalog_pipeline = Pipeline {
        topic_id: id_topic.topic_id.clone(),
        name: "catalog-blank-id".into(),
        ..Pipeline::default()
    };
    build_compile_context(
        &catalog_pipeline,
        &harness.topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .unwrap();

    // Storage error during topic lookup.
    let scripted = Arc::new(ScriptedStorage::new(harness.metadata.clone()));
    let scripted_topics = TopicService::new(scripted.clone(), harness.runtime.resolver.clone());
    *scripted.state().find_one_error_message.lock().unwrap() = Some("compile-lookup-boom".into());
    let error = build_compile_context(
        &base_pipeline,
        &scripted_topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .err()
    .unwrap();
    assert!(error.to_string().contains("compile-lookup-boom"), "{error}");

    // Invalid stored topic schema fails context construction.
    let invalid_topic = create_topic(
        &harness,
        topic(
            "invalid_schema_topic",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    update_topic_factors_row(&harness, &invalid_topic, |factors| {
        factors[0]["name"] = json!("");
    })
    .await;
    let invalid_pipeline = Pipeline {
        topic_id: invalid_topic.topic_id.clone(),
        name: "invalid-schema-pipeline".into(),
        ..Pipeline::default()
    };
    let error = build_compile_context(
        &invalid_pipeline,
        &harness.topics,
        harness.writers.clone(),
        &harness.config,
    )
    .await
    .err()
    .unwrap();
    assert!(error.to_string().contains("blank name"), "{error}");
}

#[tokio::test]
async fn compile_cache_storage_and_compile_error_paths() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "cache_error_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let target = create_topic(
        &harness,
        topic(
            "cache_error_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let pipeline = create_pipeline(
        &harness,
        pipeline_with_actions(
            &source.topic_id,
            "cache-error-pipeline",
            vec![PipelineAction::InsertRow {
                action_id: Default::default(),
                topic_id: target.topic_id.clone(),
                mapping: key_mapping(
                    &source,
                    &target,
                    Parameter::topic_factor(source.topic_id.clone(), factor_id(&source, "key")),
                ),
                accumulate_mode: AccumulateMode::Standard,
            }],
        ),
    )
    .await;
    let scripted = Arc::new(ScriptedStorage::new(harness.metadata.clone()));
    let topics = Arc::new(TopicService::new(scripted.clone(), harness.runtime.resolver.clone()));
    let compiler = ng::kernel::PipelineCompiler::new(
        topics,
        harness.writers.clone(),
        harness.config.clone(),
    );
    compiler.compile_cached(&pipeline).await.unwrap();
    *scripted.state().find_one_error_message.lock().unwrap() = Some("cache-boom".into());
    let error = expect_compiled_error(compiler.compile_cached(&pipeline).await);
    assert!(error.to_string().contains("cache-boom"), "{error}");
    *scripted.state().find_one_error_message.lock().unwrap() = None;

    let mut missing = pipeline.clone();
    missing.topic_id = TopicId::new("missing-cache-topic");
    let error = expect_compiled_error(compiler.compile_cached(&missing).await);
    assert!(error.to_string().contains("not found"), "{error}");
}

fn engine_row(key: &str) -> Row {
    let mut row = Row::new();
    row.insert("key".into(), Value::String(key.into()));
    row
}

#[tokio::test]
async fn engine_trigger_prepare_and_async_error_paths() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "engine_prepare_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &harness,
        pipeline_with_actions(&source.topic_id, "engine-prepare-pipeline", vec![alarm_action()]),
    )
    .await;

    // run_pipeline fails generating the monitor log uid after the trigger id
    // consumed the only generated id; the async-style dispatch error propagates.
    let limited_engine = Engine::new(
        harness.runtime.clone(),
        harness
            .context
            .clone()
            .with_ids(Arc::new(LimitedIds::new(1))),
    );
    let error = limited_engine
        .trigger(TriggerRequest {
            trace_id: Some("limited-trace".into()),
            ..TriggerRequest::by_id(
                source.topic_id.clone(),
                PipelineTriggerType::Insert,
                engine_row("a"),
                "tenant-1",
            )
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("boom"), "{error}");

    // Raw topic prepare_trigger_data uses the id generator for aid hierarchy.
    let raw = create_topic(
        &harness,
        Topic {
            name: "engine_prepare_raw".into(),
            topic_type: TopicType::Raw,
            kind: TopicKind::Business,
            data_source_id: Some("ds1".into()),
            factors: vec![factor("key", FactorType::Text)],
            ..Topic::default()
        },
    )
    .await;
    let failing_engine = Engine::new(
        harness.runtime.clone(),
        harness.context.clone().with_ids(Arc::new(FailingIds)),
    );
    let error = failing_engine
        .trigger(TriggerRequest {
            trace_id: Some("raw-trace".into()),
            ..TriggerRequest::by_id(
                raw.topic_id.clone(),
                PipelineTriggerType::Insert,
                engine_row("a"),
                "tenant-1",
            )
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("fail-ids"), "{error}");

    // trigger_async trace id generation failure.
    let error = failing_engine
        .trigger_async(TriggerRequest::insert_by_name(
            "engine_prepare_source",
            engine_row("a"),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("fail-ids"), "{error}");

    // trigger_async prepare failure with a provided trace id.
    let error = failing_engine
        .trigger_async(TriggerRequest {
            trace_id: Some("raw-async-trace".into()),
            ..TriggerRequest::by_id(
                raw.topic_id.clone(),
                PipelineTriggerType::Insert,
                engine_row("b"),
                "tenant-1",
            )
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("fail-ids"), "{error}");

    // trigger_async schema resolution failure.
    let error = harness
        .engine
        .trigger_async(TriggerRequest::insert_by_name(
            "missing_async_topic_name",
            engine_row("a"),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(matches!(error, KernelError::NotFound { .. }), "{error}");

    // trigger_async save failure through an unresolvable data source.
    let mut missing_ds = Topic {
        name: "engine_missing_ds_async".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        data_source_id: Some("missing-ds".into()),
        factors: vec![factor("key", FactorType::Text)],
        ..Topic::default()
    };
    let _ = harness.topics.create(&mut missing_ds, &harness.context).await;
    let error = harness
        .engine
        .trigger_async(TriggerRequest {
            trace_id: Some("missing-ds-trace".into()),
            ..TriggerRequest::by_id(
                missing_ds.topic_id.clone(),
                PipelineTriggerType::Insert,
                engine_row("a"),
                "tenant-1",
            )
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("missing-ds"), "{error}");
}

#[tokio::test]
async fn engine_schema_lookup_and_pipeline_dispatch_storage_errors() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "engine_storage_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &harness,
        pipeline_with_actions(&source.topic_id, "engine-storage-pipeline", vec![alarm_action()]),
    )
    .await;

    let scripted = Arc::new(ScriptedStorage::new(harness.metadata.clone()));
    let topics = Arc::new(TopicService::new(scripted.clone(), harness.runtime.resolver.clone()));
    let pipelines = Arc::new(PipelineService::new(scripted.clone()));
    let runtime = Arc::new(KernelRuntime::new(
        topics.clone(),
        pipelines.clone(),
        harness.runtime.resolver.clone(),
        harness.writers.clone(),
        harness.config.clone(),
    ));
    let engine = Engine::with_monitor_sink(runtime, harness.context.clone(), RecordingSink::ok());

    *scripted.state().find_one_error_message.lock().unwrap() = Some("schema-lookup-boom".into());
    let error = engine
        .trigger(TriggerRequest::by_id(
            source.topic_id.clone(),
            PipelineTriggerType::Insert,
            engine_row("a"),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("schema-lookup-boom"), "{error}");
    let error = engine
        .trigger(TriggerRequest::insert_by_name(
            "engine_storage_source",
            engine_row("a"),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("schema-lookup-boom"), "{error}");

    // Dispatch target pipeline lookup failure.
    *scripted.state().find_one_error_message.lock().unwrap() = None;
    let schema = harness.topics.schema_of(&source).await.unwrap();
    *scripted.state().find_one_error_message.lock().unwrap() = Some("target-pipeline-boom".into());
    let error = engine
        .trigger_prepared(
            schema.clone(),
            ng::model::TopicTrigger {
                previous: None,
                current: Some(engine_row("a")),
                trigger_type: PipelineTriggerType::Insert,
                internal_data_id: 1,
            },
            TenantId::new("tenant-1"),
            Some("trace".into()),
            Some(PipelineId::new("missing-pipeline")),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("target-pipeline-boom"), "{error}");

    // Dispatch topic pipeline list failure.
    *scripted.state().find_one_error_message.lock().unwrap() = None;
    *scripted.state().find_error_message.lock().unwrap() = Some("topic-pipeline-list-boom".into());
    let error = engine
        .trigger_prepared(
            schema,
            ng::model::TopicTrigger {
                previous: None,
                current: Some(engine_row("a")),
                trigger_type: PipelineTriggerType::Insert,
                internal_data_id: 1,
            },
            TenantId::new("tenant-1"),
            Some("trace".into()),
            None,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("topic-pipeline-list-boom"), "{error}");
}

#[tokio::test]
async fn engine_trigger_type_mutation_errors() {
    let data = Arc::new(MemoryStorage::new());
    let scripted = Arc::new(ScriptedStorage::new(data));
    let metadata = Arc::new(MemoryStorage::new());
    let harness = setup_with_storages(scripted.clone(), metadata, KernelConfig::default()).await;
    let topic = create_topic(
        &harness,
        topic(
            "engine_mutation_topic",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let table_name = harness
        .topics
        .schema_of(&topic)
        .await
        .unwrap()
        .table_ref(None)
        .name
        .clone();

    *scripted.state().insert_error.lock().unwrap() = Some((
        table_name.clone(),
        InsertErrorKind::Backend,
    ));
    let error = harness
        .engine
        .trigger(TriggerRequest::by_id(
            topic.topic_id.clone(),
            PipelineTriggerType::Insert,
            engine_row("k"),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("insert boom"), "{error}");
    let error = harness
        .engine
        .trigger(TriggerRequest::by_id(
            topic.topic_id.clone(),
            PipelineTriggerType::InsertOrMerge,
            engine_row("k"),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("insert boom"), "{error}");
    *scripted.state().insert_error.lock().unwrap() = None;

    // Seed a row normally to obtain its generated id.
    harness
        .engine
        .trigger(TriggerRequest::by_id(
            topic.topic_id.clone(),
            PipelineTriggerType::Insert,
            engine_row("seed"),
            "tenant-1",
        ))
        .await
        .unwrap();
    let rows = read_rows(&harness, &topic).await;
    let mut merge_row = engine_row("seed");
    merge_row.insert("id_".into(), Value::Int(rows[0].get("id_").and_then(Value::as_i64).unwrap()));
    *scripted.state().update_error_message.lock().unwrap() = Some("update-boom".into());
    let error = harness
        .engine
        .trigger(TriggerRequest::by_id(
            topic.topic_id.clone(),
            PipelineTriggerType::Merge,
            merge_row.clone(),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("update-boom"), "{error}");
    *scripted.state().update_error_message.lock().unwrap() = None;

    *scripted.state().delete_error_message.lock().unwrap() = Some("delete-boom".into());
    let error = harness
        .engine
        .trigger(TriggerRequest::by_id(
            topic.topic_id.clone(),
            PipelineTriggerType::Delete,
            merge_row,
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("delete-boom"), "{error}");
}

#[tokio::test]
async fn engine_compile_error_and_child_lookup_error_paths() {
    let harness = setup().await;
    let source = create_topic(
        &harness,
        topic(
            "engine_child_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let target = create_topic(
        &harness,
        topic(
            "engine_child_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;

    // Compile failure during dispatch.
    let mut invalid_pipeline = pipeline_with_actions(
        &source.topic_id,
        "engine-invalid-compile",
        vec![PipelineAction::InsertRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            mapping: vec![MappingFactor {
                source: Some(Parameter::topic_factor(
                    source.topic_id.clone(),
                    FactorId::new("ghost-factor"),
                )),
                factor_id: factor_id(&target, "key").into(),
                arithmetic: None,
            }],
            accumulate_mode: AccumulateMode::Standard,
        }],
    );
    invalid_pipeline.enabled = Some(true);
    harness
        .pipelines
        .create(&mut invalid_pipeline, &harness.context)
        .await
        .unwrap();
    let error = harness
        .engine
        .trigger(TriggerRequest::by_id(
            source.topic_id.clone(),
            PipelineTriggerType::Insert,
            engine_row("k"),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("ghost-factor"), "{error}");

    // Child pipeline lookup failure after an action triggers another topic.
    let child_source = create_topic(
        &harness,
        topic(
            "engine_child_lookup_source",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let child_target = create_topic(
        &harness,
        topic(
            "engine_child_lookup_target",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &harness,
        pipeline_with_actions(
            &child_source.topic_id,
            "engine-child-trigger",
            vec![PipelineAction::InsertRow {
                action_id: Default::default(),
                topic_id: child_target.topic_id.clone(),
                mapping: key_mapping(
                    &child_source,
                    &child_target,
                    Parameter::topic_factor(
                        child_source.topic_id.clone(),
                        factor_id(&child_source, "key"),
                    ),
                ),
                accumulate_mode: AccumulateMode::Standard,
            }],
        ),
    )
    .await;
    create_pipeline(
        &harness,
        pipeline_with_actions(
            &child_target.topic_id,
            "engine-child-target-pipeline",
            vec![alarm_action()],
        ),
    )
    .await;
    let scripted = Arc::new(ScriptedStorage::new(harness.metadata.clone()));
    let pipelines = Arc::new(PipelineService::new(scripted.clone()));
    let runtime = Arc::new(KernelRuntime::new(
        harness.topics.clone(),
        pipelines,
        harness.runtime.resolver.clone(),
        harness.writers.clone(),
        harness.config.clone(),
    ));
    let sink = RecordingSink::ok();
    let engine = Engine::with_monitor_sink(runtime, harness.context.clone(), sink.clone());
    scripted.state().find_error_after.store(2, Ordering::SeqCst);
    let error = engine
        .trigger(TriggerRequest::by_id(
            child_source.topic_id.clone(),
            PipelineTriggerType::Insert,
            engine_row("k"),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("find-after-boom"), "{error}");

    // Recursion limit is enforced when a child pipeline is queued.
    let limited_config = KernelConfig {
        recursion_limit: 0,
        ..KernelConfig::default()
    };
    let limited = setup_with_config(limited_config).await;
    let root = create_topic(
        &limited,
        topic(
            "engine_recursion_root",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    let leaf = create_topic(
        &limited,
        topic(
            "engine_recursion_leaf",
            TopicType::Distinct,
            vec![factor("key", FactorType::Text)],
        ),
    )
    .await;
    create_pipeline(
        &limited,
        pipeline_with_actions(
            &root.topic_id,
            "engine-recursion-root",
            vec![PipelineAction::InsertRow {
                action_id: Default::default(),
                topic_id: leaf.topic_id.clone(),
                mapping: key_mapping(
                    &root,
                    &leaf,
                    Parameter::topic_factor(root.topic_id.clone(), factor_id(&root, "key")),
                ),
                accumulate_mode: AccumulateMode::Standard,
            }],
        ),
    )
    .await;
    create_pipeline(
        &limited,
        pipeline_with_actions(&leaf.topic_id, "engine-recursion-leaf", vec![alarm_action()]),
    )
    .await;
    let error = limited
        .engine
        .trigger(TriggerRequest::by_id(
            root.topic_id.clone(),
            PipelineTriggerType::Insert,
            engine_row("k"),
            "tenant-1",
        ))
        .await
        .unwrap_err();
    assert!(matches!(error, KernelError::RecursionLimit { .. }), "{error}");
}

struct ScriptedSurfaceHarness {
    metadata: Arc<ScriptedStorage>,
    data: Arc<ScriptedStorage>,
    context: DataContext,
    topics: Arc<TopicService>,
    pipelines: Arc<PipelineService>,
    surface: Arc<PipelineSurface>,
    router: axum::Router,
}

async fn setup_scripted_surface(ids: Option<Arc<dyn IdGenerator>>) -> ScriptedSurfaceHarness {
    let metadata = Arc::new(ScriptedStorage::new(setup_metadata().await));
    let data = Arc::new(ScriptedStorage::new(Arc::new(MemoryStorage::new())));
    let resolver = Arc::new(StaticStorageResolver::new());
    resolver.insert("ds1", data.clone(), None);
    let mut context = DataContext::new(Principal::new("tenant-1").with_user("u-1", "user"))
        .with_ids(ids.unwrap_or_else(|| Arc::new(SequenceIdGenerator::new(700))))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )));
    context.principal.tenant_id = TenantId::new("tenant-1");
    let topics = Arc::new(TopicService::new(metadata.clone(), resolver.clone()));
    let pipelines = Arc::new(PipelineService::new(metadata.clone()));
    let schedulers = Arc::new(TopicSnapshotSchedulerService::new(metadata.clone()));
    let locks = Arc::new(TopicSnapshotJobLockService::new(metadata.clone()));
    let writers = Arc::new(ExternalWriterRegistry::new());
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
        resolver,
        context.clone(),
    ));
    let router = build_router(surface.clone()).await;
    ScriptedSurfaceHarness {
        metadata,
        data,
        context,
        topics,
        pipelines,
        surface,
        router,
    }
}

async fn send_surface_router(
    router: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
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
    let value = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, value)
}

#[tokio::test]
async fn scripted_surface_route_storage_error_paths() {
    let harness = setup_scripted_surface(None).await;
    let mut source = topic(
        "scripted_surface_source",
        TopicType::Distinct,
        vec![
            factor("key", FactorType::Text),
            factor("amount", FactorType::Number),
        ],
    );
    let source = harness
        .topics
        .create(&mut source, &harness.context)
        .await
        .unwrap();
    let mut target = topic(
        "scripted_surface_target",
        TopicType::Distinct,
        vec![
            factor("key", FactorType::Text),
            factor("amount", FactorType::Number),
        ],
    );
    let target = harness
        .topics
        .create(&mut target, &harness.context)
        .await
        .unwrap();
    let mut pipeline = pipeline_with_actions(
        &source.topic_id,
        "scripted-surface-pipeline",
        vec![PipelineAction::InsertRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            mapping: key_mapping(
                &source,
                &target,
                Parameter::topic_factor(source.topic_id.clone(), factor_id(&source, "key")),
            ),
            accumulate_mode: AccumulateMode::Standard,
        }],
    );
    let pipeline = harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap();
    let _ = harness.pipelines;

    let mut no_source = topic(
        "scripted_no_source",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    no_source.data_source_id = None;
    let no_source = harness
        .topics
        .create(&mut no_source, &harness.context)
        .await
        .unwrap();
    let mut missing_ds = topic(
        "scripted_missing_ds",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    missing_ds.data_source_id = Some("missing-ds".into());
    let _ = harness.topics.create(&mut missing_ds, &harness.context).await;
    let _ = &harness.surface;

    // Monitor log routes fail when the monitor topic is absent.
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/pipeline/log",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/pipeline/log/stats",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/pipeline/log/insight",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/pipeline/log/rerun/error",
        Some(json!({"errorDetails": [{"uid": "missing"}]})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Trigger routes propagate engine save-when-no-data-source errors.
    let trigger_body = json!({
        "code": no_source.name,
        "triggerType": "insert",
        "tenantId": "tenant-1",
        "data": {"key": "k"}
    });
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/pipeline/data",
        Some(trigger_body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/pipeline/data/async",
        Some(trigger_body),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);

    // Topic metadata lookup failures propagate through data routes.
    *harness.metadata.state().find_one_table_error.lock().unwrap() =
        Some(("topics".into(), "topics-one-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/topic/data/row?topicName={}&dataId=1", source.name),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    harness.topics.invalidate(&source.topic_id);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/topic/data/row?topicId={}&dataId=1", source.topic_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/topic/data/rerun?topicId={}&dataId=1", source.topic_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/pipeline?pipelineId={}", pipeline.pipeline_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        "/pipeline/all",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error.lock().unwrap() = None;

    // Missing data source fails data_service resolution.
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/topic/data/row?topicName={}&dataId=1", missing_ds.name),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/topic/data/rerun?topicName={}&dataId=1", missing_ds.name),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Data storage failure while fetching a row for lookup.
    let source_table = harness
        .topics
        .schema_of(&source)
        .await
        .unwrap()
        .table_ref(None)
        .name
        .clone();
    *harness.data.state().find_one_table_error.lock().unwrap() =
        Some((source_table.clone(), "data-row-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/topic/data/row?topicName={}&dataId=1", source.name),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.data.state().find_one_table_error.lock().unwrap() = None;

    // Pipeline storage failures through admin routes.
    harness.pipelines.cache().remove(&pipeline.pipeline_id);
    *harness.metadata.state().find_one_table_error.lock().unwrap() =
        Some(("pipelines".into(), "pipeline-one-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/pipeline?pipelineId={}", pipeline.pipeline_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error.lock().unwrap() = None;

    *harness.metadata.state().update_error_message.lock().unwrap() =
        Some("pipeline-update-boom".into());
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!(
            "/pipeline/rename?pipelineId={}&name=renamed",
            pipeline.pipeline_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!(
            "/pipeline/enabled?pipelineId={}&enabled=1",
            pipeline.pipeline_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/pipeline",
        Some(serde_json::to_value(&pipeline).unwrap()),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().update_error_message.lock().unwrap() = None;

    *harness.metadata.state().delete_error_message.lock().unwrap() =
        Some("pipeline-delete-boom".into());
    let (status, _) = send_surface_router(
        &harness.router,
        Method::DELETE,
        &format!("/pipeline?pipelineId={}", pipeline.pipeline_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().delete_error_message.lock().unwrap() = None;

    *harness.metadata.state().insert_error.lock().unwrap() = Some((
        "pipelines".into(),
        InsertErrorKind::Backend,
    ));
    let mut new_pipeline = pipeline.clone();
    new_pipeline.pipeline_id = Default::default();
    new_pipeline.name = "scripted-surface-new".into();
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/pipeline",
        Some(serde_json::to_value(&new_pipeline).unwrap()),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().insert_error.lock().unwrap() = None;

    *harness.metadata.state().find_table_error.lock().unwrap() =
        Some(("pipelines".into(), "pipeline-find-list-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        "/pipeline/all",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/pipeline/updated",
        Some(json!({"at": "2000-01-01 00:00:00"})),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_table_error.lock().unwrap() = None;

    // Agent view endpoints propagate topic and pipeline lookup failures.
    *harness.metadata.state().find_table_error.lock().unwrap() =
        Some(("topics".into(), "agent-topics-find-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/pipeline/yaml/agent-view?pipelineId={}", pipeline.pipeline_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        "/pipeline/all/yaml/agent-view",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_table_error.lock().unwrap() = None;

    *harness.metadata.state().find_table_error.lock().unwrap() =
        Some(("pipelines".into(), "agent-pipelines-find-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        "/pipeline/all/yaml/agent-view",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_table_error.lock().unwrap() = None;

    *harness.metadata.state().find_one_table_error.lock().unwrap() =
        Some(("topics".into(), "agent-topics-one-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/pipeline/name/yaml/agent-view?query_name={}", pipeline.name),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error.lock().unwrap() = None;

    let mut orphan = pipeline.clone();
    orphan.pipeline_id = Default::default();
    orphan.name = "scripted-orphan-pipeline".into();
    orphan.topic_id = TopicId::new("missing-source-topic");
    let orphan = harness
        .pipelines
        .create(&mut orphan, &harness.context)
        .await
        .unwrap();
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/pipeline/yaml/agent-view?pipelineId={}", orphan.pipeline_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/pipeline/name/yaml/agent-view?query_name={}", orphan.name),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        "/pipeline/all/yaml/agent-view",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Agent upsert create/update storage failures.
    let yaml_body = format!(
        "name: scripted-agent-create\nsourceTopicName: {}\ntype: insert\n",
        source.name
    );
    *harness.metadata.state().insert_error.lock().unwrap() = Some((
        "pipelines".into(),
        InsertErrorKind::Backend,
    ));
    let request = Request::builder()
        .method(Method::POST)
        .uri("/pipeline/yaml/agent-upsert")
        .header("content-type", "application/x-yaml")
        .body(Body::from(yaml_body.clone()))
        .unwrap();
    let response = harness.router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().insert_error.lock().unwrap() = None;

    let update_yaml = format!(
        "name: {}\nsourceTopicName: {}\ntype: insert\n",
        pipeline.name, source.name
    );
    *harness.metadata.state().update_error_message.lock().unwrap() =
        Some("agent-update-boom".into());
    let request = Request::builder()
        .method(Method::POST)
        .uri("/pipeline/yaml/agent-upsert")
        .header("content-type", "application/x-yaml")
        .body(Body::from(update_yaml))
        .unwrap();
    let response = harness.router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().update_error_message.lock().unwrap() = None;
}

#[tokio::test]
async fn scripted_surface_snapshot_and_rerun_error_paths() {
    let harness = setup_scripted_surface(None).await;
    let mut source = topic(
        "snapshot_route_source",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    let source = harness
        .topics
        .create(&mut source, &harness.context)
        .await
        .unwrap();
    let mut monitor = Topic {
        name: "raw_pipeline_monitor_log".into(),
        topic_type: TopicType::Raw,
        kind: TopicKind::System,
        data_source_id: Some("ds1".into()),
        ..Topic::default()
    };
    let monitor = harness
        .topics
        .create(&mut monitor, &harness.context)
        .await
        .unwrap();
    let monitor_table = harness
        .topics
        .schema_of(&monitor)
        .await
        .unwrap()
        .table_ref(None);
    let insert_time = NaiveDate::from_ymd_opt(2026, 1, 2)
        .unwrap()
        .and_hms_opt(10, 0, 0)
        .unwrap();
    let mut null_log = Row::new();
    null_log.insert("id_".into(), Value::Int(1));
    null_log.insert("tenant_id_".into(), Value::String("tenant-1".into()));
    null_log.insert("insert_time_".into(), Value::DateTime(insert_time));
    null_log.insert(
        "data_".into(),
        Value::from_json(json!({
            "uid": "null-data-id",
            "status": "DONE",
            "startTime": "2026-01-02T10:00:00",
            "spentInMills": 0
        })),
    );
    harness.data.insert(&monitor_table, &null_log).await.unwrap();
    let mut rerun_log = Row::new();
    rerun_log.insert("id_".into(), Value::Int(2));
    rerun_log.insert("tenant_id_".into(), Value::String("tenant-1".into()));
    rerun_log.insert("insert_time_".into(), Value::DateTime(insert_time));
    rerun_log.insert(
        "data_".into(),
        Value::from_json(json!({
            "uid": "u-rerun",
            "topicId": source.topic_id.to_string(),
            "dataId": 1,
            "newValue": {"key": "k"},
            "status": "ERROR",
            "startTime": "2026-01-02T10:00:00",
            "spentInMills": 10
        })),
    );
    harness
        .data
        .insert(&monitor_table, &rerun_log)
        .await
        .unwrap();

    // Log page with a null/missing dataId does not rewrite dataId.
    let (status, page) = send_surface_router(
        &harness.router,
        Method::POST,
        "/pipeline/log",
        Some(json!({"tenantId": "tenant-1", "pageNumber": 1, "pageSize": 10})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert!(!page["data"].as_array().unwrap().is_empty());

    // Monitor rerun trigger failure propagates through the uid route.
    *harness.metadata.state().find_table_error.lock().unwrap() = Some((
        "pipelines".into(),
        "rerun-dispatch-boom".into(),
    ));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        "/pipeline/log/rerun/uid?uid=u-rerun",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_table_error.lock().unwrap() = None;

    // Monitor rerun schema lookup failure after loading the log.
    harness.topics.invalidate(&source.topic_id);
    *harness.metadata.state().find_one_table_error_after.lock().unwrap() =
        Some(("topics".into(), "rerun-schema-boom".into(), 2));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        "/pipeline/log/rerun/uid?uid=u-rerun",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error_after.lock().unwrap() = None;
    harness.topics.invalidate(&source.topic_id);

    // Snapshot scheduler create errors through each storage stage.
    let scheduler_body = |target_name: &str| {
        json!({
            "topicId": source.topic_id.to_string(),
            "targetTopicName": target_name,
            "frequency": "daily",
            "enabled": true
        })
    };
    *harness.metadata.state().find_one_table_error.lock().unwrap() =
        Some(("topics".into(), "snapshot-source-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(scheduler_body("snapshot_err_source")),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error.lock().unwrap() = None;

    *harness.metadata.state().find_one_table_error_after.lock().unwrap() =
        Some(("topics".into(), "snapshot-existing-boom".into(), 2));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(scheduler_body("snapshot_err_existing")),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error_after.lock().unwrap() = None;

    *harness.metadata.state().find_one_table_error_after.lock().unwrap() =
        Some(("topics".into(), "snapshot-task-lookup-boom".into(), 3));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(scheduler_body("snapshot_err_task_lookup")),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error_after.lock().unwrap() = None;

    *harness.metadata.state().insert_error.lock().unwrap() = Some((
        "topics".into(),
        InsertErrorKind::Backend,
    ));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(scheduler_body("snapshot_err_target_insert")),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().insert_error.lock().unwrap() = None;

    *harness.metadata.state().insert_error.lock().unwrap() = Some((
        "pipelines".into(),
        InsertErrorKind::Backend,
    ));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(scheduler_body("snapshot_err_pipeline_insert")),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().insert_error.lock().unwrap() = None;

    *harness.metadata.state().insert_error.lock().unwrap() = Some((
        "topic_snapshot_schedulers".into(),
        InsertErrorKind::Backend,
    ));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(scheduler_body("snapshot_err_scheduler_insert")),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().insert_error.lock().unwrap() = None;

    // Successful create for update/delete routes.
    let (status, created) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(scheduler_body("snapshot_route_target")),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let scheduler_id = created["schedulerId"].as_str().unwrap().to_string();
    let target_id = created["targetTopicId"].as_str().unwrap().to_string();
    let pipeline_id = created["pipelineId"].as_str().unwrap().to_string();
    let target_name = created["targetTopicName"].as_str().unwrap().to_string();

    let update_body = json!({
        "schedulerId": scheduler_id,
        "topicId": source.topic_id.to_string(),
        "targetTopicId": target_id,
        "targetTopicName": target_name,
        "pipelineId": pipeline_id,
        "frequency": "daily",
        "enabled": true,
        "version": 1
    });

    *harness.metadata.state().find_one_table_error_after.lock().unwrap() =
        Some(("topics".into(), "snapshot-update-target-boom".into(), 2));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(update_body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error_after.lock().unwrap() = None;

    harness.pipelines.cache().remove(&PipelineId::new(&pipeline_id));
    *harness.metadata.state().find_one_table_error.lock().unwrap() =
        Some(("pipelines".into(), "snapshot-update-pipeline-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(update_body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error.lock().unwrap() = None;

    *harness.metadata.state().update_error_message.lock().unwrap() =
        Some("snapshot-update-boom".into());
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(update_body),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().update_error_message.lock().unwrap() = None;

    *harness.metadata.state().page_error_message.lock().unwrap() =
        Some("snapshot-page-boom".into());
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler/list",
        Some(json!({"pageNumber": 1, "pageSize": 10})),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().page_error_message.lock().unwrap() = None;

    *harness.metadata.state().find_one_table_error.lock().unwrap() = Some((
        "topic_snapshot_schedulers".into(),
        "snapshot-delete-lookup-boom".into(),
    ));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::DELETE,
        &format!("/topic/snapshot/scheduler?schedulerId={scheduler_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error.lock().unwrap() = None;

    *harness.metadata.state().delete_error_message.lock().unwrap() =
        Some("snapshot-delete-boom".into());
    let (status, _) = send_surface_router(
        &harness.router,
        Method::DELETE,
        &format!("/topic/snapshot/scheduler?schedulerId={scheduler_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().delete_error_message.lock().unwrap() = None;
}

#[tokio::test]
async fn scripted_surface_id_generation_error_paths() {
    // Rerun topic data id generation failure.
    let harness = setup_scripted_surface(Some(Arc::new(LimitedIds::new(2)))).await;
    let mut source = topic(
        "limited_rerun_source",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    let source = harness
        .topics
        .create(&mut source, &harness.context)
        .await
        .unwrap();
    let table = harness
        .topics
        .schema_of(&source)
        .await
        .unwrap()
        .table_ref(None);
    let insert_time = NaiveDate::from_ymd_opt(2026, 1, 2)
        .unwrap()
        .and_hms_opt(10, 0, 0)
        .unwrap();
    let mut row = Row::new();
    row.insert("id_".into(), Value::Int(1));
    row.insert("key".into(), Value::String("k".into()));
    row.insert("tenant_id_".into(), Value::String("tenant-1".into()));
    row.insert("insert_time_".into(), Value::DateTime(insert_time));
    row.insert("update_time_".into(), Value::DateTime(insert_time));
    harness.data.insert(&table, &row).await.unwrap();
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/topic/data/rerun?topicId={}&dataId=1", source.topic_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);

    // Monitor log rerun id generation failure.
    let harness = setup_scripted_surface(Some(Arc::new(LimitedIds::new(3)))).await;
    let mut source = topic(
        "limited_monitor_source",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    let source = harness
        .topics
        .create(&mut source, &harness.context)
        .await
        .unwrap();
    let mut monitor = Topic {
        name: "raw_pipeline_monitor_log".into(),
        topic_type: TopicType::Raw,
        kind: TopicKind::System,
        data_source_id: Some("ds1".into()),
        ..Topic::default()
    };
    let monitor = harness
        .topics
        .create(&mut monitor, &harness.context)
        .await
        .unwrap();
    let monitor_table = harness
        .topics
        .schema_of(&monitor)
        .await
        .unwrap()
        .table_ref(None);
    let mut log_row = Row::new();
    log_row.insert("id_".into(), Value::Int(1));
    log_row.insert("tenant_id_".into(), Value::String("tenant-1".into()));
    log_row.insert("insert_time_".into(), Value::DateTime(insert_time));
    log_row.insert(
        "data_".into(),
        Value::from_json(json!({
            "uid": "limited-rerun",
            "topicId": source.topic_id.to_string(),
            "dataId": 1,
            "newValue": {"key": "k"},
            "status": "ERROR",
            "startTime": "2026-01-02T10:00:00",
            "spentInMills": 5
        })),
    );
    harness
        .data
        .insert(&monitor_table, &log_row)
        .await
        .unwrap();
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        "/pipeline/log/rerun/uid?uid=limited-rerun",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn action_variants_propagate_missing_data_source_errors() {
    let harness = setup().await;
    let topic_no_ds = Topic {
        name: "no_ds".to_string(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        factors: vec![Factor::new("f1", "key", FactorType::Text)],
        ..Topic::default()
    };
    let schema = Arc::new(TopicSchema::new(topic_no_ds.clone()).unwrap());
    let lookup = |_: &TopicId, _: &FactorId| -> Result<String, DataError> {
        Err(DataError::invalid_factor("missing"))
    };
    let by = ng::data::storage_bridge::compile_storage_joint(
        &ParameterJoint {
            joint_type: ParameterJointType::And,
            filters: Vec::new(),
        },
        &schema,
        &lookup,
    )
    .unwrap();
    let mapping = ng::data::storage_bridge::compile_mapping(
        &schema,
        &[MappingFactor {
            source: Some(Parameter::constant("k")),
            factor_id: "f1".into(),
            arithmetic: None,
        }],
        AccumulateMode::Standard,
        &lookup,
    )
    .unwrap();
    let factor = schema.topic().factors[0].clone();

    let actions = vec![
        CompiledAction::ReadRow {
            action_id: "r".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            variable_name: "v".into(),
            by: by.clone(),
        },
        CompiledAction::ReadRows {
            action_id: "rs".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            variable_name: "v".into(),
            by: by.clone(),
        },
        CompiledAction::ReadFactor {
            action_id: "rf".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            variable_name: "v".into(),
            factor: factor.clone(),
            column_name: "key".into(),
            arithmetic: AggregateArithmetic::None,
            by: by.clone(),
        },
        CompiledAction::ReadFactors {
            action_id: "rfs".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            variable_name: "v".into(),
            factor: factor.clone(),
            column_name: "key".into(),
            by: by.clone(),
        },
        CompiledAction::Exists {
            action_id: "ex".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            variable_name: "v".into(),
            by: by.clone(),
        },
        CompiledAction::DeleteRow {
            action_id: "dr".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            by: by.clone(),
        },
        CompiledAction::DeleteRows {
            action_id: "drs".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            by: by.clone(),
        },
        CompiledAction::InsertRow {
            action_id: "ir".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            mapping: mapping.clone(),
        },
        CompiledAction::InsertOrMergeRow {
            action_id: "iom".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            by: by.clone(),
            mapping: mapping.clone(),
        },
        CompiledAction::MergeRow {
            action_id: "mr".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            by: by.clone(),
            mapping: mapping.clone(),
        },
        CompiledAction::WriteFactor {
            action_id: "wf".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            by: by.clone(),
            mapping,
        },
    ];

    for action in actions {
        let mut variables = PipelineVariables::new(None, None);
        let mut triggered = Vec::new();
        let mut log = create_action_log_without_uid(&action);
        let mut exec = ActionExecution {
            runtime: harness.runtime.as_ref(),
            data_context: &harness.context,
            trace_id: "trace",
            variables: &mut variables,
            triggered: &mut triggered,
            log: &mut log,
            config: &harness.config,
        };
        let error = match &action {
            CompiledAction::ReadRow { .. }
            | CompiledAction::ReadRows { .. }
            | CompiledAction::ReadFactor { .. }
            | CompiledAction::ReadFactors { .. }
            | CompiledAction::Exists { .. } => {
                run_read_action(&action, &mut exec).await.unwrap_err()
            }
            CompiledAction::DeleteRow { .. } | CompiledAction::DeleteRows { .. } => {
                run_delete_action(&action, &mut exec).await.unwrap_err()
            }
            _ => run_write_action(&action, &mut exec).await.unwrap_err(),
        };
        assert!(error.to_string().contains("Data source is not defined"), "{error}");
    }
}

async fn compiled_action_execution<'a>(
    harness: &'a Harness,
    _action: &CompiledAction,
    variables: &'a mut PipelineVariables,
    triggered: &'a mut Vec<ng::kernel::action::TriggeredPipeline>,
    log: &'a mut MonitorLogAction,
    ctx: &'a DataContext,
    config: &'a KernelConfig,
) -> ActionExecution<'a> {
    ActionExecution {
        runtime: harness.runtime.as_ref(),
        data_context: ctx,
        trace_id: "trace",
        variables,
        triggered,
        log,
        config,
    }
}

async fn secure_schema_and_row(harness: &Harness) -> (Arc<TopicSchema>, Topic, String) {
    let mut secure = topic("secure", TopicType::Distinct, vec![factor("secret", FactorType::Text)]);
    secure.factors[0].encrypt = Some(ng::model::FactorEncryptMethod::Aes256Pkcs5Padding);
    let secure = create_topic(harness, secure).await;
    let schema = harness
        .topics
        .schema_by_id(&secure.topic_id)
        .await
        .unwrap()
        .unwrap();
    let factor_id = factor_id(&secure, "secret");
    insert_row(
        harness,
        "secure",
        &[("secret", Value::String("hello".into()))],
    )
    .await;
    (schema, secure, factor_id)
}

#[tokio::test]
async fn read_actions_propagate_decrypt_errors() {
    let harness = setup().await;
    let (schema, secure, _) = secure_schema_and_row(&harness).await;
    let factor = secure.factors[0].clone();
    let lookup = |_: &TopicId, _: &FactorId| -> Result<String, DataError> {
        Err(DataError::invalid_factor("missing"))
    };
    let by = ng::data::storage_bridge::compile_storage_joint(
        &ParameterJoint {
            joint_type: ParameterJointType::And,
            filters: Vec::new(),
        },
        &schema,
        &lookup,
    )
    .unwrap();
    let actions = vec![
        CompiledAction::ReadRow {
            action_id: "rr".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            variable_name: "v".into(),
            by: by.clone(),
        },
        CompiledAction::ReadRows {
            action_id: "rrs".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            variable_name: "v".into(),
            by: by.clone(),
        },
        CompiledAction::ReadFactor {
            action_id: "rf".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            variable_name: "v".into(),
            factor: factor.clone(),
            column_name: "secret".into(),
            arithmetic: AggregateArithmetic::None,
            by: by.clone(),
        },
        CompiledAction::ReadFactors {
            action_id: "rfs".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            variable_name: "v".into(),
            factor,
            column_name: "secret".into(),
            by: by.clone(),
        },
    ];
    let failing_encryption = Arc::new(
        ng::data::encryption::EncryptionService::with_keys(None, "short", "short"),
    );
    let failing_ctx = harness
        .context
        .clone()
        .with_encryption(failing_encryption);
    let config = KernelConfig {
        decrypt_factor_value: true,
        ..harness.config.clone()
    };
    for action in actions {
        let mut variables = PipelineVariables::new(None, None);
        let mut triggered = Vec::new();
        let mut log = create_action_log_without_uid(&action);
        let mut exec = compiled_action_execution(
            &harness,
            &action,
            &mut variables,
            &mut triggered,
            &mut log,
            &failing_ctx,
            &config,
        )
        .await;
        let error = run_read_action(&action, &mut exec).await.unwrap_err();
        assert!(error.to_string().contains("encryptor"), "{error}");
    }
}

#[tokio::test]
async fn delete_and_write_actions_propagate_invalid_row_id_and_encrypt_errors() {
    let harness = setup().await;
    let plain = topic("items", TopicType::Distinct, vec![factor("key", FactorType::Text)]);
    let plain = create_topic(&harness, plain).await;
    let schema = harness
        .topics
        .schema_by_id(&plain.topic_id)
        .await
        .unwrap()
        .unwrap();
    let lookup = |_: &TopicId, _: &FactorId| -> Result<String, DataError> {
        Err(DataError::invalid_factor("missing"))
    };
    let by = ng::data::storage_bridge::compile_storage_joint(
        &ParameterJoint {
            joint_type: ParameterJointType::And,
            filters: Vec::new(),
        },
        &schema,
        &lookup,
    )
    .unwrap();
    let mapping = ng::data::storage_bridge::compile_mapping(
        &schema,
        &[MappingFactor {
            source: Some(Parameter::constant("k")),
            factor_id: factor_id(&plain, "key").into(),
            arithmetic: None,
        }],
        AccumulateMode::Standard,
        &lookup,
    )
    .unwrap();

    // Insert a row with malformed id_ directly into the data storage.
    let service = TopicDataService::with_storage(
        schema.clone(),
        harness.data.clone(),
        None,
        harness.context.clone(),
    );
    let mut data = Row::new();
    data.insert("key".to_string(), Value::String("k".into()));
    data.insert("id_".to_string(), Value::String("bad".into()));
    let stored = service.shaper().serialize(&data);
    ng::storage::StorageOps::insert(harness.data.as_ref(), service.table(), &stored)
        .await
        .unwrap();

    for action in [
        CompiledAction::DeleteRow {
            action_id: "dr".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            by: by.clone(),
        },
        CompiledAction::DeleteRows {
            action_id: "drs".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            by: by.clone(),
        },
        CompiledAction::MergeRow {
            action_id: "mr".into(),
            defined_as: json!(null),
            schema: schema.clone(),
            by: by.clone(),
            mapping: mapping.clone(),
        },
    ] {
        let mut variables = PipelineVariables::new(None, None);
        let mut triggered = Vec::new();
        let mut log = create_action_log_without_uid(&action);
        let mut exec = compiled_action_execution(
            &harness,
            &action,
            &mut variables,
            &mut triggered,
            &mut log,
            &harness.context,
            &harness.config,
        )
        .await;
        let error = match &action {
            CompiledAction::DeleteRow { .. } | CompiledAction::DeleteRows { .. } => {
                run_delete_action(&action, &mut exec).await.unwrap_err()
            }
            _ => run_write_action(&action, &mut exec).await.unwrap_err(),
        };
        assert!(error.to_string().contains("id"), "{error}");
    }

    // Encryption failures during insert/update preparation and id generation failure.
    let (secure_schema, secure, _) = secure_schema_and_row(&harness).await;
    let failing_encryption = Arc::new(
        ng::data::encryption::EncryptionService::with_keys(None, "short", "short"),
    );
    let failing_ctx = harness.context.clone().with_encryption(failing_encryption);
    let secure_by = ng::data::storage_bridge::compile_storage_joint(
        &ParameterJoint {
            joint_type: ParameterJointType::And,
            filters: Vec::new(),
        },
        &secure_schema,
        &lookup,
    )
    .unwrap();
    let secure_mapping = ng::data::storage_bridge::compile_mapping(
        &secure_schema,
        &[MappingFactor {
            source: Some(Parameter::constant("hello")),
            factor_id: factor_id(&secure, "secret").into(),
            arithmetic: None,
        }],
        AccumulateMode::Standard,
        &lookup,
    )
    .unwrap();
    for action in [
        CompiledAction::InsertRow {
            action_id: "ir".into(),
            defined_as: json!(null),
            schema: secure_schema.clone(),
            mapping: secure_mapping.clone(),
        },
        CompiledAction::InsertOrMergeRow {
            action_id: "iom".into(),
            defined_as: json!(null),
            schema: secure_schema.clone(),
            by: secure_by.clone(),
            mapping: secure_mapping.clone(),
        },
    ] {
        let mut variables = PipelineVariables::new(None, None);
        let mut triggered = Vec::new();
        let mut log = create_action_log_without_uid(&action);
        let mut exec = compiled_action_execution(
            &harness,
            &action,
            &mut variables,
            &mut triggered,
            &mut log,
            &failing_ctx,
            &harness.config,
        )
        .await;
        let error = run_write_action(&action, &mut exec).await.unwrap_err();
        assert!(error.to_string().contains("encryptor"), "{error}");
    }

    // Failing id generator during insert.
    struct FailingIdGen;
    #[async_trait]
    impl ng::data::IdGenerator for FailingIdGen {
        async fn next_id(&self) -> Result<i64, DataError> {
            Err(DataError::id_generation("id boom"))
        }
    }
    let failing_ids_ctx = harness.context.clone().with_ids(Arc::new(FailingIdGen));
    let insert_action = CompiledAction::InsertRow {
        action_id: "ir-id".into(),
        defined_as: json!(null),
        schema: schema.clone(),
        mapping: mapping.clone(),
    };
    let mut variables = PipelineVariables::new(None, None);
    let mut triggered = Vec::new();
    let mut log = create_action_log_without_uid(&insert_action);
    let mut exec = compiled_action_execution(
        &harness,
        &insert_action,
        &mut variables,
        &mut triggered,
        &mut log,
        &failing_ids_ctx,
        &harness.config,
    )
    .await;
    assert!(run_write_action(&insert_action, &mut exec).await.is_err());

    // by.to_criteria error in insert-or-merge.
    let bad_condition = ng::data::storage_bridge::compile_storage_condition(
        &condition(
            Parameter::variable("x.&count", None),
            ParameterExpressionOperator::Equals,
            Some(Parameter::constant("1")),
        ),
        &schema,
        &lookup,
    )
    .unwrap();
    let mut bad_by_ctx = {
        let mut row = Row::new();
        row.insert("x".to_string(), Value::Int(5));
        PipelineVariables::new(None, Some(row))
    };
    let bad_action = CompiledAction::InsertOrMergeRow {
        action_id: "iom-bad".into(),
        defined_as: json!(null),
        schema: schema.clone(),
        by: bad_condition,
        mapping,
    };
    let mut triggered = Vec::new();
    let mut log = create_action_log_without_uid(&bad_action);
    let mut exec = compiled_action_execution(
        &harness,
        &bad_action,
        &mut bad_by_ctx,
        &mut triggered,
        &mut log,
        &harness.context,
        &harness.config,
    )
    .await;
    assert!(run_write_action(&bad_action, &mut exec).await.is_err());
}



struct FailingWriter;

#[async_trait]
impl ExternalWriter for FailingWriter {
    async fn run(&self, _params: ExternalWriterParams) -> Result<bool, KernelError> {
        Err(KernelError::writer("writer boom"))
    }
}

#[tokio::test]
async fn zero_timeout_external_writer_propagates_error() {
    let harness = setup().await;
    let mut variables = PipelineVariables::new(None, None);
    let mut triggered = Vec::new();
    let mut log = MonitorLogAction::default();
    let action = CompiledAction::WriteToExternal {
        action_id: "external".into(),
        defined_as: json!(null),
        event_code: None,
        writer: Arc::new(FailingWriter),
        pat: None,
        url: None,
    };
    let config = KernelConfig {
        standard_writer_timeout_secs: 0,
        ..KernelConfig::default()
    };
    let mut exec = ActionExecution {
        runtime: harness.runtime.as_ref(),
        data_context: &harness.context,
        trace_id: "trace",
        variables: &mut variables,
        triggered: &mut triggered,
        log: &mut log,
        config: &config,
    };
    let error = run_system_action(&action, &mut exec).await.unwrap_err();
    assert!(error.to_string().contains("writer boom"), "{error}");
}

#[tokio::test]
async fn scripted_surface_additional_route_error_paths() {
    let harness = setup_scripted_surface(None).await;
    let mut source = topic(
        "extra_surface_source",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    let source = harness
        .topics
        .create(&mut source, &harness.context)
        .await
        .unwrap();
    let mut target = topic(
        "extra_surface_target",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    let target = harness
        .topics
        .create(&mut target, &harness.context)
        .await
        .unwrap();
    let mut pipeline = pipeline_with_actions(
        &source.topic_id,
        "extra-surface-pipeline",
        vec![PipelineAction::InsertRow {
            action_id: Default::default(),
            topic_id: target.topic_id.clone(),
            mapping: key_mapping(
                &source,
                &target,
                Parameter::topic_factor(source.topic_id.clone(), factor_id(&source, "key")),
            ),
            accumulate_mode: AccumulateMode::Standard,
        }],
    );
    let pipeline = harness
        .pipelines
        .create(&mut pipeline, &harness.context)
        .await
        .unwrap();

    // Rerun pipeline lookup failure.
    harness.pipelines.cache().remove(&pipeline.pipeline_id);
    *harness.metadata.state().find_one_table_error.lock().unwrap() =
        Some(("pipelines".into(), "rerun-pipeline-lookup-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!(
            "/topic/data/rerun?topicId={}&dataId=1&pipelineId={}",
            source.topic_id, pipeline.pipeline_id
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error.lock().unwrap() = None;
    harness.pipelines.cache().put(pipeline.clone());

    // save_pipeline topic lookup failure.
    *harness.metadata.state().find_one_table_error.lock().unwrap() =
        Some(("topics".into(), "save-pipeline-topic-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/pipeline",
        Some(serde_json::to_value(&pipeline).unwrap()),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error.lock().unwrap() = None;

    // Agent upsert topic listing failure.
    *harness.metadata.state().find_table_error.lock().unwrap() =
        Some(("topics".into(), "agent-upsert-topics-boom".into()));
    let request = Request::builder()
        .method(Method::POST)
        .uri("/pipeline/yaml/agent-upsert")
        .header("content-type", "application/x-yaml")
        .body(Body::from(format!(
            "name: extra-agent\nsourceTopicName: {}\ntype: insert\n",
            source.name
        )))
        .unwrap();
    let response = harness.router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_table_error.lock().unwrap() = None;

    // Agent view by id topic lookup failure.
    *harness.metadata.state().find_one_table_error.lock().unwrap() =
        Some(("topics".into(), "agent-view-topic-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/pipeline/yaml/agent-view?pipelineId={}", pipeline.pipeline_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_one_table_error.lock().unwrap() = None;

    // Agent view by name resolver topic listing failure.
    *harness.metadata.state().find_table_error.lock().unwrap() =
        Some(("topics".into(), "agent-view-name-resolver-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/pipeline/name/yaml/agent-view?query_name={}", pipeline.name),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_table_error.lock().unwrap() = None;

    // Rerun dispatch pipeline lookup failure in trigger_prepared.
    let source_table = harness
        .topics
        .schema_of(&source)
        .await
        .unwrap()
        .table_ref(None);
    let insert_time = NaiveDate::from_ymd_opt(2026, 1, 2)
        .unwrap()
        .and_hms_opt(10, 0, 0)
        .unwrap();
    let mut source_row = Row::new();
    source_row.insert("id_".into(), Value::Int(1));
    source_row.insert("key".into(), Value::String("k".into()));
    source_row.insert("tenant_id_".into(), Value::String("tenant-1".into()));
    source_row.insert("insert_time_".into(), Value::DateTime(insert_time));
    source_row.insert("update_time_".into(), Value::DateTime(insert_time));
    harness
        .data
        .insert(&source_table, &source_row)
        .await
        .unwrap();
    harness.pipelines.cache().clear();
    *harness.metadata.state().find_table_error.lock().unwrap() =
        Some(("pipelines".into(), "rerun-trigger-pipelines-boom".into()));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!("/topic/data/rerun?topicId={}&dataId=1", source.topic_id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().find_table_error.lock().unwrap() = None;

    // Snapshot task topic create failure after target topic creation.
    *harness.metadata.state().insert_error_after.lock().unwrap() =
        Some(("topics".into(), 2));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(json!({
            "topicId": source.topic_id.to_string(),
            "targetTopicName": "extra_snapshot_target",
            "frequency": "daily",
            "enabled": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().insert_error_after.lock().unwrap() = None;

}

#[tokio::test]
async fn scripted_snapshot_adhoc_covers_runner_error_and_success_stages() {
    let harness = setup_scripted_surface(None).await;
    let mut source = topic(
        "runner_source",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    let source = harness
        .topics
        .create(&mut source, &harness.context)
        .await
        .unwrap();
    let table = harness
        .topics
        .schema_of(&source)
        .await
        .unwrap()
        .table_ref(None);
    let insert_time = NaiveDate::from_ymd_opt(2026, 1, 2)
        .unwrap()
        .and_hms_opt(10, 0, 0)
        .unwrap();
    for id in [1, 2] {
        let mut row = Row::new();
        row.insert("id_".into(), Value::Int(id));
        row.insert("key".into(), Value::String(format!("k{id}")));
        row.insert("tenant_id_".into(), Value::String("tenant-1".into()));
        row.insert("insert_time_".into(), Value::DateTime(insert_time));
        row.insert("update_time_".into(), Value::DateTime(insert_time));
        harness.data.insert(&table, &row).await.unwrap();
    }
    let (status, created) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(json!({
            "topicId": source.topic_id.to_string(),
            "targetTopicName": "runner_target",
            "frequency": "daily",
            "enabled": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let scheduler_id = created["schedulerId"].as_str().unwrap().to_string();

    let base = NaiveDate::from_ymd_opt(2026, 3, 1).unwrap();
    let mut saw_error = false;
    let mut saw_success = false;
    for (iteration, (storage_is_data, fail_at)) in (0..80usize)
        .map(|n| (false, n))
        .chain((0..80usize).map(|n| (true, n)))
        .enumerate()
    {
        let date = base + chrono::Duration::days(iteration as i64);
        harness.metadata.set_fail_at_op(None);
        harness.data.set_fail_at_op(None);
        harness.pipelines.cache().clear();
        harness.topics.invalidate(&source.topic_id);
        harness.topics.invalidate(&TopicId::new(
            created["targetTopicId"].as_str().unwrap(),
        ));
        let task_name = ng::kernel::topic_snapshot::as_snapshot_task_topic_name(&source);
        if let Some(task_topic) = harness
            .topics
            .find_by_name(&task_name, &TenantId::new("tenant-1"))
            .await
            .unwrap()
        {
            harness.topics.invalidate(&task_topic.topic_id);
        }
        if storage_is_data {
            harness.metadata.set_fail_at_op(None);
            harness.data.set_fail_at_op(Some(fail_at));
        } else {
            harness.metadata.set_fail_at_op(Some(fail_at));
            harness.data.set_fail_at_op(None);
        }
        let (status, _) = send_surface_router(
            &harness.router,
            Method::GET,
            &format!(
                "/topic/snapshot/scheduler/adhoc?scheduler_id={scheduler_id}&process_date={date}"
            ),
            None,
        )
        .await;
        if status.is_success() {
            saw_success = true;
        } else {
            saw_error = true;
        }
        assert!(status.is_success() || status.is_server_error(), "{status}");
    }
    harness.metadata.set_fail_at_op(None);
    harness.data.set_fail_at_op(None);
    assert!(saw_error && saw_success);
}

async fn update_topic_column(
    storage: &dyn ng::storage::Storage,
    topic: &Topic,
    column: &str,
    value: Value,
) {
    let table = TableRef::new("topics");
    let criteria = Criteria::single(Condition::Expr(Expr::column_equals(
        "topic_id",
        Value::String(topic.topic_id.to_string()),
    )));
    let request = FindRequest::new(table.clone()).criteria(criteria.clone());
    let row = storage.find_one(&request).await.unwrap().unwrap();
    assert!(row.contains_key(column));
    let mut values = Row::new();
    values.insert(column.to_string(), value);
    storage
        .update(&UpdateRequest::new(table, criteria, values))
        .await
        .unwrap();
}

#[tokio::test]
async fn snapshot_runner_schema_service_and_id_error_paths() {
    // Source schema validation failure.
    let harness = setup().await;
    let (source, target, _task, pipeline) = prepare_snapshot_base(&harness).await;
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        None,
        TopicSnapshotFrequency::Daily,
    )
    .await;
    update_topic_factors_row(&harness, &source, |factors| {
        factors[0]["name"] = json!("");
    })
    .await;
    harness.topics.invalidate(&source.topic_id);
    let runner = snapshot_runner(&harness);
    let date = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    assert!(runner.run_job(&scheduler.scheduler_id, date).await.is_err());

    // Task schema validation failure.
    let harness = setup().await;
    let (source, target, task, pipeline) = prepare_snapshot_base(&harness).await;
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        None,
        TopicSnapshotFrequency::Daily,
    )
    .await;
    update_topic_factors_row(&harness, &task, |factors| {
        factors[0]["name"] = json!("");
    })
    .await;
    harness.topics.invalidate(&task.topic_id);
    let runner = snapshot_runner(&harness);
    assert!(runner.run_job(&scheduler.scheduler_id, date).await.is_err());

    // Source data service resolution failure.
    let harness = setup().await;
    let (source, target, _task, pipeline) = prepare_snapshot_base(&harness).await;
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        None,
        TopicSnapshotFrequency::Daily,
    )
    .await;
    update_topic_column(
        harness.metadata.as_ref(),
        &source,
        "data_source_id",
        Value::String("missing-ds".into()),
    )
    .await;
    harness.topics.invalidate(&source.topic_id);
    let runner = snapshot_runner(&harness);
    assert!(runner.run_job(&scheduler.scheduler_id, date).await.is_err());

    // Task data service resolution failure in create_tasks.
    let harness = setup().await;
    let (source, target, task, pipeline) = prepare_snapshot_base(&harness).await;
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        None,
        TopicSnapshotFrequency::Daily,
    )
    .await;
    update_topic_column(
        harness.metadata.as_ref(),
        &task,
        "data_source_id",
        Value::String("missing-ds".into()),
    )
    .await;
    harness.topics.invalidate(&task.topic_id);
    let runner = snapshot_runner(&harness);
    assert!(runner.run_job(&scheduler.scheduler_id, date).await.is_err());

    // Task data service resolution failure in run_tasks.
    let harness = setup().await;
    let (source, target, task, pipeline) = prepare_snapshot_base(&harness).await;
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        None,
        TopicSnapshotFrequency::Daily,
    )
    .await;
    insert_source_row(&harness, &source, "a", 5).await;
    let mut existing_lock = TopicSnapshotJobLock {
        scheduler_id: scheduler.scheduler_id.clone(),
        tenant_id: TenantId::new("tenant-1"),
        frequency: scheduler.frequency,
        process_date: Some(date),
        ..TopicSnapshotJobLock::default()
    };
    harness
        .locks
        .create(&mut existing_lock, &harness.context)
        .await
        .unwrap();
    update_topic_column(
        harness.metadata.as_ref(),
        &task,
        "data_source_id",
        Value::String("missing-ds".into()),
    )
    .await;
    harness.topics.invalidate(&task.topic_id);
    let runner = snapshot_runner(&harness);
    assert!(runner.run_job(&scheduler.scheduler_id, date).await.is_err());

    // Trace id generation failure in run_tasks.
    let harness = setup().await;
    let (source, target, _task, pipeline) = prepare_snapshot_base(&harness).await;
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        None,
        TopicSnapshotFrequency::Daily,
    )
    .await;
    insert_source_row(&harness, &source, "a", 5).await;
    let failing_context = harness
        .context
        .clone()
        .with_ids(Arc::new(LimitedIds::new(2)));
    let engine = Engine::new(harness.runtime.clone(), failing_context.clone());
    let runner = TopicSnapshotRunner::new(
        engine,
        failing_context,
        harness.topics.clone(),
        harness.schedulers.clone(),
        harness.locks.clone(),
    );
    assert!(runner.run_job(&scheduler.scheduler_id, date).await.is_err());

    // Filter evaluation failure in find_task_rows.
    let harness = setup().await;
    let (source, target, _task, pipeline) = prepare_snapshot_base(&harness).await;
    let filter = joint(vec![condition(
        Parameter::variable("processStartYear.&count", None),
        ParameterExpressionOperator::Equals,
        Some(Parameter::constant("1")),
    )]);
    let scheduler = create_snapshot_scheduler_for(
        &harness,
        &source,
        &target,
        &pipeline,
        Some(filter),
        TopicSnapshotFrequency::Daily,
    )
    .await;
    insert_source_row(&harness, &source, "a", 5).await;
    let runner = snapshot_runner(&harness);
    let result = runner.run_job(&scheduler.scheduler_id, date).await;
    assert!(result.is_err(), "{result:?}");
}

#[tokio::test]
async fn scripted_snapshot_empty_source_and_constraint_error_paths() {
    let harness = setup_scripted_surface(None).await;
    let mut source = topic(
        "empty_runner_source",
        TopicType::Distinct,
        vec![factor("key", FactorType::Text)],
    );
    let source = harness
        .topics
        .create(&mut source, &harness.context)
        .await
        .unwrap();
    let (status, created) = send_surface_router(
        &harness.router,
        Method::POST,
        "/topic/snapshot/scheduler",
        Some(json!({
            "topicId": source.topic_id.to_string(),
            "targetTopicName": "empty_runner_target",
            "frequency": "daily",
            "enabled": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let scheduler_id = created["schedulerId"].as_str().unwrap().to_string();
    let base = NaiveDate::from_ymd_opt(2026, 4, 1).unwrap();
    let mut saw_error = false;
    let mut saw_success = false;
    for (iteration, fail_at) in (0..70usize).enumerate() {
        let date = base + chrono::Duration::days(iteration as i64);
        harness.metadata.set_fail_at_op(None);
        harness.data.set_fail_at_op(None);
        harness.pipelines.cache().clear();
        harness.topics.invalidate(&source.topic_id);
        let task_name = ng::kernel::topic_snapshot::as_snapshot_task_topic_name(&source);
        if let Some(task_topic) = harness
            .topics
            .find_by_name(&task_name, &TenantId::new("tenant-1"))
            .await
            .unwrap()
        {
            harness.topics.invalidate(&task_topic.topic_id);
        }
        harness.metadata.set_fail_at_op(Some(fail_at));
        let (status, _) = send_surface_router(
            &harness.router,
            Method::GET,
            &format!(
                "/topic/snapshot/scheduler/adhoc?scheduler_id={scheduler_id}&process_date={date}"
            ),
            None,
        )
        .await;
        if status.is_success() {
            saw_success = true;
        } else {
            saw_error = true;
        }
        assert!(status.is_success() || status.is_server_error(), "{status}");
    }
    harness.metadata.set_fail_at_op(None);

    // Constraint retry re-find failure.
    *harness.metadata.state().insert_error.lock().unwrap() = Some((
        "topic_snapshot_job_locks".into(),
        InsertErrorKind::Constraint,
    ));
    *harness.metadata.state().find_one_table_error_after.lock().unwrap() = Some((
        "topic_snapshot_job_locks".into(),
        "constraint-refind-boom".into(),
        3,
    ));
    let (status, _) = send_surface_router(
        &harness.router,
        Method::GET,
        &format!(
            "/topic/snapshot/scheduler/adhoc?scheduler_id={scheduler_id}&process_date=2030-01-01"
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    *harness.metadata.state().insert_error.lock().unwrap() = None;
    *harness.metadata.state().find_one_table_error_after.lock().unwrap() = None;

    // Scheduler service delete lookup failure and malformed page row.
    let scheduler_service = TopicSnapshotSchedulerService::new(harness.metadata.clone());
    *harness.metadata.state().find_one_table_error.lock().unwrap() = Some((
        "topic_snapshot_schedulers".into(),
        "direct-delete-boom".into(),
    ));
    assert!(scheduler_service
        .delete(
            &ng::model::TopicSnapshotSchedulerId::new(&scheduler_id),
            &harness.context
        )
        .await
        .is_err());
    *harness.metadata.state().find_one_table_error.lock().unwrap() = None;
    let mut malformed = serialize_scheduler(&ng::model::TopicSnapshotScheduler::default()).unwrap();
    malformed.insert("frequency".into(), Value::String("bad".into()));
    harness
        .metadata
        .insert(&TableRef::new("topic_snapshot_schedulers"), &malformed)
        .await
        .unwrap();
    assert!(scheduler_service
        .find_page_by_topic_and_frequency(&ng::model::TopicSnapshotSchedulerCriteria {
            topic_id: None,
            frequency: None,
            tenant_id: None,
            page_number: 1,
            page_size: 10,
        })
        .await
        .is_err());
    assert!(saw_error && saw_success);
}
