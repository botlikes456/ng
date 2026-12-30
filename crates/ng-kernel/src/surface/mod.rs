pub mod agent;
pub mod connectors;
pub mod serverless;

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::NaiveDate;
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};

use ng_data_kernel::{
    DataContext, DataError, PipelineService, StorageResolver, TopicDataService, TopicSchema,
    TopicService,
};
use crate::error::KernelError;
use crate::monitor_log::PipelineMonitorLogDataService;
use crate::runtime::Engine;
use crate::topic_snapshot::{
    TopicSnapshotJobLockService, TopicSnapshotJobs, TopicSnapshotRunResult, TopicSnapshotRunner,
    TopicSnapshotSchedulerService, as_snapshot_task_topic_name, create_snapshot_pipeline,
    create_snapshot_target_topic, create_snapshot_task_topic,
};
use crate::trigger::{TopicSelector, TriggerRequest};
use ng_model::{
    MonitorLogInsightCriteria, MonitorLogStatsCriteria, Pipeline, PipelineId,
    PipelineMonitorLogCriteria, PipelineTriggerData, PipelineTriggerDataWithPat,
    PipelineTriggerResult, PipelineTriggerType, Row, TenantId, TopicId, TopicKind,
    TopicSnapshotScheduler, TopicSnapshotSchedulerId, TopicType, Value, row_to_json,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiErrorBody {
    pub detail: String,
}

#[derive(Clone, Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub message: String,
}

impl ApiError {
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: message.into(),
        }
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            message: message.into(),
        }
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            message: message.into(),
        }
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: message.into(),
        }
    }

    pub fn from_data(error: DataError) -> Self {
        match &error {
            DataError::NotFound { .. } | DataError::TopicNotFound { .. } => {
                Self::not_found(error.to_string())
            }
            DataError::InvalidData { .. }
            | DataError::InvalidTopic { .. }
            | DataError::InvalidFactor { .. }
            | DataError::OptimisticLock { .. }
            | DataError::InvalidConfig { .. } => Self::bad_request(error.to_string()),
            DataError::TooManyEntities { .. } => Self::conflict(error.to_string()),
            _ => Self::internal(error.to_string()),
        }
    }

    pub fn from_kernel(error: KernelError) -> Self {
        match error {
            KernelError::Data(error) => Self::from_data(error),
            KernelError::NotFound { .. } => Self::not_found(error.to_string()),
            KernelError::Runtime { ref message } if message.contains("run already") => {
                Self::conflict(error.to_string())
            }
            KernelError::Compile { .. }
            | KernelError::Config { .. }
            | KernelError::Action { .. }
            | KernelError::Writer { .. }
            | KernelError::MonitorLog { .. }
            | KernelError::Runtime { .. }
            | KernelError::RecursionLimit { .. } => Self::internal(error.to_string()),
        }
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ApiError {}

impl From<DataError> for ApiError {
    fn from(error: DataError) -> Self {
        Self::from_data(error)
    }
}

impl From<KernelError> for ApiError {
    fn from(error: KernelError) -> Self {
        Self::from_kernel(error)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ApiErrorBody {
                detail: self.message,
            }),
        )
            .into_response()
    }
}

pub struct PipelineSurface {
    pub engine: Engine,
    pub topics: Arc<TopicService>,
    pub pipelines: Arc<PipelineService>,
    pub schedulers: Arc<TopicSnapshotSchedulerService>,
    pub locks: Arc<TopicSnapshotJobLockService>,
    pub resolver: Arc<dyn StorageResolver>,
    pub base_context: DataContext,
    pub snapshot_jobs: Arc<TopicSnapshotJobs>,
    pub design_environment: bool,
}

impl PipelineSurface {
    pub fn new(
        engine: Engine,
        topics: Arc<TopicService>,
        pipelines: Arc<PipelineService>,
        schedulers: Arc<TopicSnapshotSchedulerService>,
        locks: Arc<TopicSnapshotJobLockService>,
        resolver: Arc<dyn StorageResolver>,
        base_context: DataContext,
    ) -> Self {
        Self {
            engine,
            topics,
            pipelines,
            schedulers,
            locks,
            resolver,
            base_context,
            snapshot_jobs: Arc::new(TopicSnapshotJobs::new()),
            design_environment: true,
        }
    }

    pub fn with_design_environment(mut self, enabled: bool) -> Self {
        self.design_environment = enabled;
        self
    }

    pub fn context_for(&self, tenant_id: Option<&TenantId>) -> DataContext {
        let mut ctx = self.base_context.clone();
        if let Some(tenant_id) = tenant_id
            && !tenant_id.is_blank()
        {
            ctx.principal.tenant_id = tenant_id.clone();
        }
        ctx
    }

    pub fn snapshot_runner(&self, ctx: DataContext) -> TopicSnapshotRunner {
        TopicSnapshotRunner::new(
            self.engine.clone(),
            ctx,
            self.topics.clone(),
            self.schedulers.clone(),
            self.locks.clone(),
        )
    }

    async fn schema_by_name(
        &self,
        name: &str,
        tenant_id: &TenantId,
    ) -> Result<Arc<TopicSchema>, ApiError> {
        self.topics
            .schema_by_name(name, tenant_id)
            .await?
            .ok_or_else(|| {
                ApiError::not_found(format!(
                    "Topic schema[name={name}, tenant={tenant_id}] not found."
                ))
            })
    }

    async fn schema_by_id(
        &self,
        topic_id: &TopicId,
        tenant_id: &TenantId,
    ) -> Result<Arc<TopicSchema>, ApiError> {
        let schema = self
            .topics
            .schema_by_id(topic_id)
            .await?
            .ok_or_else(|| ApiError::not_found(format!("Topic[id={topic_id}] not found.")))?;
        if schema.topic().tenant_id != *tenant_id {
            return Err(ApiError::not_found(format!(
                "Topic[id={topic_id}] not found."
            )));
        }
        Ok(schema)
    }

    pub async fn invoke_trigger_data(
        &self,
        trigger_data: PipelineTriggerData,
        asynchronized: bool,
    ) -> Result<PipelineTriggerResult, ApiError> {
        let Some(data) = trigger_data.data else {
            return Err(ApiError::bad_request("Trigger data is null."));
        };
        let Some(code) = trigger_data
            .code
            .clone()
            .filter(|code| !code.trim().is_empty())
        else {
            return Err(ApiError::bad_request("Trigger topic code is required."));
        };
        let ctx = self.context_for(trigger_data.tenant_id.as_ref());
        let tenant_id = ctx.tenant_id().clone();
        let schema = self.schema_by_name(&code, &tenant_id).await?;
        let request = TriggerRequest {
            topic: TopicSelector::Id(schema.topic().topic_id.clone()),
            trigger_type: trigger_data.trigger_type,
            data,
            tenant_id,
            trace_id: trigger_data
                .trace_id
                .clone()
                .filter(|value| !value.trim().is_empty()),
            target_pipeline_id: None,
        };
        let outcome = if asynchronized {
            self.engine.trigger_async(request).await?
        } else {
            self.engine.trigger(request).await?
        };
        Ok(PipelineTriggerResult {
            received: true,
            trace_id: Some(outcome.trace_id),
            internal_data_id: outcome.internal_data_id.to_string(),
            log_id: None,
        })
    }

    pub async fn handle_trigger_data_with_pat(
        &self,
        trigger_data: PipelineTriggerDataWithPat,
    ) -> Result<PipelineTriggerResult, ApiError> {
        let Some(pat) = trigger_data
            .pat
            .as_deref()
            .map(str::trim)
            .filter(|pat| !pat.is_empty())
        else {
            return Err(ApiError::bad_request("PAT not found."));
        };
        let _ = pat;
        self.invoke_trigger_data(trigger_data.trigger, false).await
    }

    async fn unwrap_row(&self, schema: &Arc<TopicSchema>, row: Row) -> Row {
        if schema.kind() == ng_data_kernel::TopicSchemaKind::Raw {
            let mut output = Row::new();
            output.extend(
                ["id_", "tenant_id_", "insert_time_", "update_time_"]
                    .into_iter()
                    .filter_map(|key| row.get(key).map(|value| (key.to_string(), value.clone()))),
            );
            if let Some(Value::Object(pure)) = row.get("data_") {
                for (key, value) in pure {
                    output.insert(key.clone(), value.clone());
                }
            }
            output
        } else {
            row
        }
    }

    async fn data_service(
        &self,
        schema: &Arc<TopicSchema>,
        ctx: &DataContext,
    ) -> Result<TopicDataService, ApiError> {
        let data_source_id = schema.topic().data_source_id.as_ref().ok_or_else(|| {
            ApiError::bad_request(format!(
                "Data source is not defined for topic[id={}, name={}]",
                schema.topic().topic_id,
                schema.topic().name
            ))
        })?;
        let resolved = self.resolver.resolve(data_source_id).await?;
        Ok(TopicDataService::new(schema.clone(), resolved, ctx.clone()))
    }

    pub async fn rerun_topic_data(
        &self,
        params: &RerunQuery,
    ) -> Result<PipelineTriggerResult, ApiError> {
        let ctx = self.context_for(params.tenant_id.as_ref());
        let tenant_id = ctx.tenant_id().clone();
        let schema = if let Some(topic_id) = params
            .topic_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
        {
            self.schema_by_id(&TopicId::new(topic_id), &tenant_id)
                .await?
        } else if let Some(topic_name) = params
            .topic_name
            .as_deref()
            .filter(|value| !value.trim().is_empty())
        {
            self.schema_by_name(topic_name, &tenant_id).await?
        } else {
            return Err(ApiError::bad_request("Topic id or name is required."));
        };
        if schema.topic().kind == TopicKind::Synonym {
            return Err(ApiError::bad_request(
                "Rerun by data id is not supported on synonym topic.",
            ));
        }
        let data_id = params
            .data_id
            .ok_or_else(|| ApiError::bad_request("Data id is required."))?;
        if let Some(pipeline_id) = params
            .pipeline_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
        {
            let pipeline = self
                .pipelines
                .find_by_id(&PipelineId::new(pipeline_id))
                .await?;
            let Some(pipeline) = pipeline else {
                return Err(ApiError::not_found("Pipeline not found."));
            };
            if pipeline.tenant_id != tenant_id {
                return Err(ApiError::not_found("Pipeline not found."));
            }
        }
        let service = self.data_service(&schema, &ctx).await?;
        let existing = service
            .find_previous_data_by_id(data_id, true)
            .await?
            .unwrap_or_default();
        let unwrapped = self.unwrap_row(&schema, existing).await;
        let trace_id = ctx.ids.next_id().await?.to_string();
        let target_pipeline_id = params.pipeline_id.clone().map(PipelineId::new);
        self.engine
            .trigger_prepared(
                schema,
                ng_model::TopicTrigger {
                    previous: None,
                    current: Some(unwrapped),
                    trigger_type: PipelineTriggerType::Insert,
                    internal_data_id: data_id,
                },
                tenant_id,
                Some(trace_id.clone()),
                target_pipeline_id,
            )
            .await?;
        Ok(PipelineTriggerResult {
            received: true,
            trace_id: Some(trace_id),
            internal_data_id: data_id.to_string(),
            log_id: None,
        })
    }

    pub async fn find_topic_data_row(&self, params: &RerunQuery) -> Result<JsonValue, ApiError> {
        let ctx = self.context_for(params.tenant_id.as_ref());
        let tenant_id = ctx.tenant_id().clone();
        let schema = if let Some(topic_id) = params
            .topic_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
        {
            self.schema_by_id(&TopicId::new(topic_id), &tenant_id)
                .await?
        } else if let Some(topic_name) = params
            .topic_name
            .as_deref()
            .filter(|value| !value.trim().is_empty())
        {
            self.schema_by_name(topic_name, &tenant_id).await?
        } else {
            return Err(ApiError::bad_request("Topic id or name is required."));
        };
        if schema.topic().kind == TopicKind::Synonym {
            return Err(ApiError::bad_request(
                "Rerun by data id is not supported on synonym topic.",
            ));
        }
        let data_id = params
            .data_id
            .ok_or_else(|| ApiError::bad_request("Data id is required."))?;
        let service = self.data_service(&schema, &ctx).await?;
        let Some(existing) = service.find_previous_data_by_id(data_id, false).await? else {
            return Ok(JsonValue::Null);
        };
        let unwrapped = self.unwrap_row(&schema, existing).await;
        Ok(row_to_json(&unwrapped))
    }

    pub async fn rerun_monitor_log(&self, uid: &str) -> Result<PipelineTriggerResult, ApiError> {
        let ctx = self.context_for(None);
        let tenant_id = ctx.tenant_id().clone();
        let service = PipelineMonitorLogDataService::new(
            self.topics.clone(),
            self.resolver.clone(),
            ctx.clone(),
        );
        let log_data = service.find_error_log_with_uid(uid).await?;
        let Some(topic_id) = log_data.topic_id.clone() else {
            return Err(ApiError::not_found(format!(
                "Log[uid={uid}] topic is missing."
            )));
        };
        let schema = self.schema_by_id(&topic_id, &tenant_id).await?;
        let trace_id = ctx.ids.next_id().await?.to_string();
        let previous = log_data.old_value.clone();
        let trigger_type = if previous.is_some() {
            PipelineTriggerType::Merge
        } else {
            PipelineTriggerType::Insert
        };
        let data_id = log_data.data_id.unwrap_or(-1);
        self.engine
            .trigger_prepared(
                schema,
                ng_model::TopicTrigger {
                    previous,
                    current: log_data.new_value.clone(),
                    trigger_type,
                    internal_data_id: data_id,
                },
                tenant_id,
                Some(trace_id.clone()),
                log_data.pipeline_id.clone(),
            )
            .await?;
        Ok(PipelineTriggerResult {
            received: true,
            trace_id: Some(trace_id),
            internal_data_id: data_id.to_string(),
            log_id: Some(uid.to_string()),
        })
    }

    pub async fn save_snapshot_scheduler(
        &self,
        scheduler: &mut TopicSnapshotScheduler,
        ctx: &DataContext,
    ) -> Result<TopicSnapshotScheduler, ApiError> {
        let source_topic = self
            .topics
            .find_by_id(&scheduler.topic_id)
            .await?
            .ok_or_else(|| {
                ApiError::not_found(format!("Topic[id={}] not found.", scheduler.topic_id))
            })?;
        if source_topic.tenant_id != *ctx.tenant_id() {
            return Err(ApiError::not_found(format!(
                "Topic[id={}] not found.",
                scheduler.topic_id
            )));
        }
        if source_topic.topic_type == TopicType::Raw {
            return Err(ApiError::bad_request(format!(
                "Topic[id={}] is raw topic.",
                scheduler.topic_id
            )));
        }
        if source_topic.kind == TopicKind::System {
            return Err(ApiError::bad_request(format!(
                "Topic[id={}] is system topic.",
                scheduler.topic_id
            )));
        }
        if source_topic.kind == TopicKind::Synonym {
            return Err(ApiError::bad_request(format!(
                "Topic snapshot scheduler[id={}] cannot apply to synonym.",
                scheduler.scheduler_id
            )));
        }
        if scheduler.scheduler_id.is_blank() {
            let existing_target = self
                .topics
                .find_by_name(&scheduler.target_topic_name, ctx.tenant_id())
                .await?;
            if existing_target.is_some() {
                return Err(ApiError::internal(format!(
                    "Topic[name={}] already exists.",
                    scheduler.target_topic_name
                )));
            }
            let mut target = create_snapshot_target_topic(scheduler, &source_topic);
            let target = self.topics.create(&mut target, ctx).await?;
            let task_name = as_snapshot_task_topic_name(&source_topic);
            let task = match self
                .topics
                .find_by_name(&task_name, ctx.tenant_id())
                .await?
            {
                Some(task) => task,
                None => {
                    let mut task = create_snapshot_task_topic(&source_topic);
                    self.topics.create(&mut task, ctx).await?
                }
            };
            let mut pipeline = create_snapshot_pipeline(&task, &target);
            let pipeline = self.pipelines.create(&mut pipeline, ctx).await?;
            scheduler.target_topic_id = Some(target.topic_id.clone());
            scheduler.pipeline_id = Some(pipeline.pipeline_id.clone());
            let saved = self.schedulers.create(scheduler, ctx).await?;
            self.register_snapshot_job(&saved);
            Ok(saved)
        } else {
            scheduler.tenant_id = ctx.tenant_id().clone();
            let target_topic_id = scheduler
                .target_topic_id
                .clone()
                .filter(|id| !id.is_blank())
                .ok_or_else(|| ApiError::internal("TargetTopicId is required on scheduler."))?;
            let target_topic =
                self.topics
                    .find_by_id(&target_topic_id)
                    .await?
                    .ok_or_else(|| {
                        ApiError::internal(format!("Topic[id={target_topic_id}] not found."))
                    })?;
            if target_topic.tenant_id != *ctx.tenant_id() {
                return Err(ApiError::internal(format!(
                    "Topic[id={target_topic_id}] not found."
                )));
            }
            if target_topic.topic_type == TopicType::Raw {
                return Err(ApiError::internal(format!(
                    "Target topic[id={target_topic_id}] is raw topic."
                )));
            }
            if target_topic.kind == TopicKind::System {
                return Err(ApiError::internal(format!(
                    "Target topic[id={target_topic_id}] is system topic."
                )));
            }
            if !scheduler.target_topic_name.trim().is_empty()
                && target_topic.name != scheduler.target_topic_name
            {
                return Err(ApiError::internal(format!(
                    "Target topic[id={target_topic_id}, name={}] has different name with given scheduler[targetTopicName={}].",
                    target_topic.name, scheduler.target_topic_name
                )));
            }
            let pipeline_id = scheduler
                .pipeline_id
                .clone()
                .filter(|id| !id.is_blank())
                .ok_or_else(|| ApiError::internal("PipelineId is required on scheduler."))?;
            let pipeline = self
                .pipelines
                .find_by_id(&pipeline_id)
                .await?
                .ok_or_else(|| {
                    ApiError::internal(format!("Pipeline[id={pipeline_id}] not found."))
                })?;
            if pipeline.tenant_id != *ctx.tenant_id() {
                return Err(ApiError::internal(format!(
                    "Pipeline[id={pipeline_id}] not found."
                )));
            }
            let saved = self.schedulers.update(scheduler, ctx).await?;
            self.register_snapshot_job(&saved);
            Ok(saved)
        }
    }

    fn register_snapshot_job(&self, scheduler: &TopicSnapshotScheduler) {
        register_snapshot_job(&self.snapshot_jobs, scheduler);
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RerunQuery {
    #[serde(alias = "topic_name")]
    pub topic_name: Option<String>,
    #[serde(alias = "topic_id")]
    pub topic_id: Option<String>,
    #[serde(alias = "data_id")]
    pub data_id: Option<i64>,
    #[serde(alias = "pipeline_id")]
    pub pipeline_id: Option<String>,
    #[serde(alias = "tenant_id")]
    pub tenant_id: Option<TenantId>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryTenant {
    pub tenant_id: Option<TenantId>,
}

pub async fn build_router(state: Arc<PipelineSurface>) -> Router {
    Router::new()
        .route("/pipeline/data", post(trigger_pipeline))
        .route("/pipeline/data/async", post(trigger_pipeline_async))
        .route("/topic/data/rerun", get(rerun_topic_data))
        .route("/topic/data/row", get(find_topic_data_row))
        .route("/pipeline/log/rerun/uid", get(rerun_log_by_uid))
        .route("/pipeline/log/rerun/error", post(rerun_log_by_error))
        .route("/pipeline/log", post(fetch_pipeline_logs))
        .route("/pipeline/log/stats", post(fetch_pipeline_log_stats))
        .route("/pipeline/log/insight", post(fetch_pipeline_log_insight))
        .route("/topic/snapshot/scheduler/adhoc", get(snapshot_adhoc))
        .route("/topic/snapshot/scheduler/list", post(list_snapshots))
        .route(
            "/topic/snapshot/scheduler",
            post(save_snapshot).delete(delete_snapshot),
        )
        .route(
            "/pipeline",
            get(load_pipeline)
                .post(save_pipeline)
                .delete(delete_pipeline),
        )
        .route("/pipeline/rename", get(rename_pipeline))
        .route("/pipeline/enabled", get(set_pipeline_enabled))
        .route("/pipeline/all", get(all_pipelines))
        .route("/pipeline/updated", post(updated_pipelines))
        .route("/pipeline/yaml/agent-view", get(agent::load_agent_view))
        .route(
            "/pipeline/name/yaml/agent-view",
            get(agent::find_agent_view_by_name),
        )
        .route("/pipeline/all/yaml/agent-view", get(agent::all_agent_views))
        .route(
            "/pipeline/yaml/agent-upsert",
            post(agent::upsert_agent_yaml),
        )
        .with_state(state)
}

async fn trigger_pipeline(
    State(state): State<Arc<PipelineSurface>>,
    Json(trigger_data): Json<PipelineTriggerData>,
) -> Result<Json<PipelineTriggerResult>, ApiError> {
    Ok(Json(state.invoke_trigger_data(trigger_data, false).await?))
}

async fn trigger_pipeline_async(
    State(state): State<Arc<PipelineSurface>>,
    Json(trigger_data): Json<PipelineTriggerData>,
) -> Result<Json<PipelineTriggerResult>, ApiError> {
    Ok(Json(state.invoke_trigger_data(trigger_data, true).await?))
}

async fn rerun_topic_data(
    State(state): State<Arc<PipelineSurface>>,
    Query(params): Query<RerunQuery>,
) -> Result<Json<PipelineTriggerResult>, ApiError> {
    Ok(Json(state.rerun_topic_data(&params).await?))
}

async fn find_topic_data_row(
    State(state): State<Arc<PipelineSurface>>,
    Query(params): Query<RerunQuery>,
) -> Result<Json<JsonValue>, ApiError> {
    Ok(Json(state.find_topic_data_row(&params).await?))
}

async fn rerun_log_by_uid(
    State(state): State<Arc<PipelineSurface>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<PipelineTriggerResult>, ApiError> {
    let uid = query
        .get("uid")
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ApiError::bad_request("Log uid is required."))?;
    Ok(Json(state.rerun_monitor_log(uid).await?))
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MonitorRerunBody {
    #[serde(default)]
    pub error_details: Vec<HashMap<String, String>>,
}

async fn rerun_log_by_error(
    State(state): State<Arc<PipelineSurface>>,
    Json(body): Json<MonitorRerunBody>,
) -> Result<Json<Vec<PipelineTriggerResult>>, ApiError> {
    if body.error_details.len() > 2000 {
        return Err(ApiError::bad_request(
            "Too many error logs to rerun, please seplit them into multiple requests.",
        ));
    }
    let mut results = Vec::new();
    for detail in body.error_details {
        let uid = detail
            .get("uid")
            .filter(|uid| !uid.trim().is_empty())
            .ok_or_else(|| ApiError::bad_request("Log uid is required."))?;
        results.push(state.rerun_monitor_log(uid).await?);
    }
    Ok(Json(results))
}

async fn fetch_pipeline_logs(
    State(state): State<Arc<PipelineSurface>>,
    Json(mut criteria): Json<PipelineMonitorLogCriteria>,
) -> Result<Json<JsonValue>, ApiError> {
    let ctx = state.context_for(criteria.tenant_id.as_ref());
    criteria.tenant_id = Some(ctx.tenant_id().clone());
    let service =
        PipelineMonitorLogDataService::new(state.topics.clone(), state.resolver.clone(), ctx);
    let page = service.page(&criteria).await?;
    let mut value = serialize_json(&page)?;
    for log in value
        .get_mut("data")
        .and_then(JsonValue::as_array_mut)
        .into_iter()
        .flatten()
    {
        if let Some(data_id) = log.get("dataId").cloned()
            && !data_id.is_null()
        {
            log["dataId"] = JsonValue::String(data_id.to_string());
        }
    }
    Ok(Json(value))
}

async fn fetch_pipeline_log_stats(
    State(state): State<Arc<PipelineSurface>>,
    Json(mut criteria): Json<MonitorLogStatsCriteria>,
) -> Result<Json<JsonValue>, ApiError> {
    let ctx = state.context_for(criteria.tenant_id.as_ref());
    criteria.tenant_id = Some(ctx.tenant_id().clone());
    let service =
        PipelineMonitorLogDataService::new(state.topics.clone(), state.resolver.clone(), ctx);
    Ok(Json(service.stats(&criteria).await?))
}

async fn fetch_pipeline_log_insight(
    State(state): State<Arc<PipelineSurface>>,
    Json(mut criteria): Json<MonitorLogInsightCriteria>,
) -> Result<Json<JsonValue>, ApiError> {
    let ctx = state.context_for(criteria.tenant_id.as_ref());
    criteria.tenant_id = Some(ctx.tenant_id().clone());
    let service =
        PipelineMonitorLogDataService::new(state.topics.clone(), state.resolver.clone(), ctx);
    Ok(Json(service.insight(&criteria).await?))
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotAdhocQuery {
    #[serde(alias = "scheduler_id")]
    pub scheduler_id: Option<String>,
    #[serde(alias = "process_date")]
    pub process_date: Option<String>,
}

async fn snapshot_adhoc(
    State(state): State<Arc<PipelineSurface>>,
    Query(query): Query<SnapshotAdhocQuery>,
) -> Result<Json<TopicSnapshotRunResult>, ApiError> {
    let scheduler_id = query
        .scheduler_id
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ApiError::bad_request("Scheduler id is required."))?;
    let process_date = query
        .process_date
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ApiError::bad_request("Process date is required."))?;
    let process_date = NaiveDate::parse_from_str(process_date.trim(), "%Y-%m-%d")
        .map_err(|_| ApiError::bad_request("Process date must be date."))?;
    let ctx = state.context_for(None);
    let runner = state.snapshot_runner(ctx);
    runner
        .adhoc(&TopicSnapshotSchedulerId::new(scheduler_id), process_date)
        .await
        .map(Json)
        .map_err(ApiError::from)
}

async fn list_snapshots(
    State(state): State<Arc<PipelineSurface>>,
    Json(mut criteria): Json<ng_model::TopicSnapshotSchedulerCriteria>,
) -> Result<Json<ng_model::Page<TopicSnapshotScheduler>>, ApiError> {
    let ctx = state.context_for(criteria.tenant_id.as_ref());
    criteria.tenant_id = Some(ctx.tenant_id().clone());
    Ok(Json(
        state
            .schedulers
            .find_page_by_topic_and_frequency(&criteria)
            .await?,
    ))
}

async fn save_snapshot(
    State(state): State<Arc<PipelineSurface>>,
    Json(mut scheduler): Json<TopicSnapshotScheduler>,
) -> Result<Json<TopicSnapshotScheduler>, ApiError> {
    let ctx = state.context_for(Some(&scheduler.tenant_id));
    let actual = state.save_snapshot_scheduler(&mut scheduler, &ctx).await?;
    let _ = state.design_environment;
    Ok(Json(actual))
}

async fn delete_snapshot(
    State(state): State<Arc<PipelineSurface>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<JsonValue>, ApiError> {
    let scheduler_id = query
        .get("schedulerId")
        .or_else(|| query.get("scheduler_id"))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ApiError::bad_request("Scheduler id is required."))?;
    let ctx = state.context_for(None);
    let id = TopicSnapshotSchedulerId::new(scheduler_id.clone());
    if state.schedulers.find_by_id(&id).await?.is_none() {
        return Err(ApiError::not_found("Scheduler not found."));
    }
    state.schedulers.delete(&id, &ctx).await?;
    state.snapshot_jobs.remove_job(&id);
    Ok(Json(json!({"received": true})))
}

async fn load_pipeline(
    State(state): State<Arc<PipelineSurface>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Pipeline>, ApiError> {
    let pipeline_id = query
        .get("pipelineId")
        .or_else(|| query.get("pipeline_id"))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ApiError::bad_request("Pipeline id is required."))?;
    let ctx = state.context_for(None);
    let pipeline = state
        .pipelines
        .find_by_id(&PipelineId::new(pipeline_id))
        .await?
        .ok_or_else(|| ApiError::not_found("Pipeline not found."))?;
    if pipeline.tenant_id != *ctx.tenant_id() {
        return Err(ApiError::not_found("Pipeline not found."));
    }
    if let Some(topic) = state.topics.find_by_id(&pipeline.topic_id).await?
        && topic.kind == TopicKind::System
    {
        return Err(ApiError::not_found("Pipeline not found."));
    }
    Ok(Json(pipeline))
}

async fn save_pipeline(
    State(state): State<Arc<PipelineSurface>>,
    Json(mut pipeline): Json<Pipeline>,
) -> Result<Json<Pipeline>, ApiError> {
    let ctx = state.context_for(Some(&pipeline.tenant_id));
    if let Some(topic) = state.topics.find_by_id(&pipeline.topic_id).await?
        && topic.kind == TopicKind::System
    {
        return Err(ApiError::bad_request(format!(
            "Topic[id={}] is system topic.",
            pipeline.topic_id
        )));
    }
    let saved = if pipeline.pipeline_id.is_blank() {
        state.pipelines.create(&mut pipeline, &ctx).await?
    } else {
        state.pipelines.update(&mut pipeline, &ctx).await?
    };
    Ok(Json(saved))
}

async fn rename_pipeline(
    State(state): State<Arc<PipelineSurface>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Pipeline>, ApiError> {
    let pipeline_id = query
        .get("pipelineId")
        .or_else(|| query.get("pipeline_id"))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ApiError::bad_request("Pipeline id is required."))?;
    let name = query.get("name").cloned().unwrap_or_default();
    let ctx = state.context_for(None);
    let updated = state
        .pipelines
        .update_name(&PipelineId::new(pipeline_id), &name, &ctx)
        .await?;
    Ok(Json(updated))
}

async fn set_pipeline_enabled(
    State(state): State<Arc<PipelineSurface>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Pipeline>, ApiError> {
    let pipeline_id = query
        .get("pipelineId")
        .or_else(|| query.get("pipeline_id"))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ApiError::bad_request("Pipeline id is required."))?;
    let enabled = query
        .get("enabled")
        .and_then(|value| match value.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => Some(true),
            "false" | "0" => Some(false),
            _ => None,
        })
        .ok_or_else(|| ApiError::bad_request("Enabled is required."))?;
    let ctx = state.context_for(None);
    let updated = state
        .pipelines
        .update_enablement(&PipelineId::new(pipeline_id), enabled, &ctx)
        .await?;
    Ok(Json(updated))
}

async fn all_pipelines(
    State(state): State<Arc<PipelineSurface>>,
) -> Result<Json<Vec<Pipeline>>, ApiError> {
    let ctx = state.context_for(None);
    let mut pipelines = state.pipelines.find_all(Some(ctx.tenant_id())).await?;
    let mut result = Vec::new();
    for pipeline in pipelines.drain(..) {
        if let Some(topic) = state.topics.find_by_id(&pipeline.topic_id).await?
            && topic.kind == TopicKind::System
        {
            continue;
        }
        result.push(pipeline);
    }
    Ok(Json(result))
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdatedRequest {
    #[serde(default)]
    pub at: Option<String>,
    #[serde(default)]
    pub last_modified: Option<UpdatedAt>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdatedAt {
    pub at: Option<String>,
}

async fn updated_pipelines(
    State(state): State<Arc<PipelineSurface>>,
    Json(body): Json<UpdatedRequest>,
) -> Result<Json<Vec<Pipeline>>, ApiError> {
    let at = body
        .at
        .or_else(|| body.last_modified.and_then(|value| value.at));
    let Some(at) = at.filter(|value| !value.trim().is_empty()) else {
        return Ok(Json(Vec::new()));
    };
    let parsed = ng_data_kernel::date_time::parse_datetime_string(at.trim())
        .ok_or_else(|| ApiError::bad_request("Invalid last modified date."))?;
    let ctx = state.context_for(None);
    Ok(Json(
        state
            .pipelines
            .find_modified_after(parsed, Some(ctx.tenant_id()))
            .await?,
    ))
}

async fn delete_pipeline(
    State(state): State<Arc<PipelineSurface>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Pipeline>, ApiError> {
    let pipeline_id = query
        .get("pipelineId")
        .or_else(|| query.get("pipeline_id"))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ApiError::bad_request("Pipeline id is required."))?;
    let ctx = state.context_for(None);
    let deleted = state
        .pipelines
        .delete(&PipelineId::new(pipeline_id), &ctx)
        .await?
        .ok_or_else(|| ApiError::not_found("Pipeline not found."))?;
    Ok(Json(deleted))
}

pub fn route_paths() -> Vec<&'static str> {
    vec![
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
    ]
}

fn serialize_json<T: Serialize>(value: &T) -> Result<JsonValue, ApiError> {
    serde_json::to_value(value)
        .map_err(|error| ApiError::internal(format!("JSON serialization failed: {error}")))
}

fn register_snapshot_job(
    snapshot_jobs: &crate::topic_snapshot::TopicSnapshotJobs,
    scheduler: &TopicSnapshotScheduler,
) {
    snapshot_jobs.remove_job(&scheduler.scheduler_id);
    if !scheduler.enabled {
        return;
    }
    if let Ok(Some(job)) = crate::topic_snapshot::create_job(scheduler) {
        snapshot_jobs.put_job(job);
    }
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
    fn serialize_json_reports_serialization_errors() {
        let error = serialize_json(&FailingSerialize).unwrap_err();
        assert!(error.message.contains("serialization failed"));
    }

    #[test]
    fn register_snapshot_job_skips_disabled_and_incomplete_schedulers() {
        let jobs = crate::topic_snapshot::TopicSnapshotJobs::new();
        let disabled = TopicSnapshotScheduler::default();
        register_snapshot_job(&jobs, &disabled);
        assert!(jobs.get_job(&disabled.scheduler_id).is_none());

        let mut blank_topic = TopicSnapshotScheduler {
            scheduler_id: "blank-topic".into(),
            enabled: true,
            ..TopicSnapshotScheduler::default()
        };
        blank_topic.topic_id = TopicId::default();
        register_snapshot_job(&jobs, &blank_topic);
        assert!(jobs.get_job(&blank_topic.scheduler_id).is_none());

        let valid = TopicSnapshotScheduler {
            scheduler_id: "valid".into(),
            topic_id: TopicId::new("topic-1"),
            enabled: true,
            ..TopicSnapshotScheduler::default()
        };
        register_snapshot_job(&jobs, &valid);
        assert!(jobs.get_job(&valid.scheduler_id).is_some());
    }
}
