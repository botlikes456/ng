use std::sync::Arc;

use async_trait::async_trait;

use crate::data::{DataContext, TopicDataService};
use crate::kernel::error::KernelError;
use crate::kernel::monitor_log::{MonitorLogSink, TopicMonitorLogSink};
use crate::kernel::runtime::KernelRuntime;
use crate::kernel::runtime::context::{PipelineRunContext, PipelineRunOutput};
use crate::kernel::runtime::runner::run_pipeline;
use crate::kernel::scheduler::DispatchQueue;
use crate::kernel::trigger::{
    TopicSelector, TriggerOutcome, TriggerPort, TriggerPortSlot, TriggerRequest,
};
use crate::model::{
    Pipeline, PipelineMonitorLog, PipelineTriggerType, Row, TenantId, TopicKind, TopicTrigger,
    row_from_json,
};

struct EngineInner {
    runtime: Arc<KernelRuntime>,
    base_context: DataContext,
    monitor_sink: Arc<dyn MonitorLogSink>,
}

#[derive(Clone)]
pub struct Engine {
    inner: Arc<EngineInner>,
    trigger_port_guard: Option<Arc<dyn TriggerPort>>,
}

impl Engine {
    pub fn new(runtime: Arc<KernelRuntime>, base_context: DataContext) -> Self {
        let slot = Arc::new(TriggerPortSlot::new());
        let sink = Arc::new(TopicMonitorLogSink::new(
            slot.clone(),
            runtime.topics.clone(),
            runtime.config.clone(),
        ));
        let mut engine = Self {
            inner: Arc::new(EngineInner {
                runtime,
                base_context,
                monitor_sink: sink,
            }),
            trigger_port_guard: None,
        };
        let port: Arc<dyn TriggerPort> = Arc::new(engine.clone());
        slot.bind(port.clone());
        engine.trigger_port_guard = Some(port);
        engine
    }

    pub fn with_monitor_sink(
        runtime: Arc<KernelRuntime>,
        base_context: DataContext,
        monitor_sink: Arc<dyn MonitorLogSink>,
    ) -> Self {
        Self {
            inner: Arc::new(EngineInner {
                runtime,
                base_context,
                monitor_sink,
            }),
            trigger_port_guard: None,
        }
    }

    pub fn runtime(&self) -> &Arc<KernelRuntime> {
        &self.inner.runtime
    }

    pub async fn trigger(&self, request: TriggerRequest) -> Result<TriggerOutcome, KernelError> {
        self.inner.trigger_impl(request).await
    }

    /// Persist the trigger data synchronously, then dispatch pipelines on a background task.
    pub async fn trigger_async(
        &self,
        request: TriggerRequest,
    ) -> Result<TriggerOutcome, KernelError> {
        let mut data_context = self.inner.base_context.clone();
        data_context.principal.tenant_id = request.tenant_id.clone();
        let trace_id = match request.trace_id.clone() {
            Some(trace_id) => trace_id,
            None => data_context.ids.next_id().await?.to_string(),
        };
        let schema = self.inner.resolve_trigger_schema(&request).await?;
        let mut data = request.data;
        schema
            .prepare_trigger_data(&mut data, &data_context)
            .await?;
        let mut trigger = self
            .inner
            .save_trigger(&schema, request.trigger_type, &mut data, &data_context)
            .await?;
        let internal_data_id = trigger.internal_data_id;
        let trace = trace_id.clone();
        if trigger.current.is_none() && trigger.previous.is_none() {
            trigger.current = Some(data);
        }
        let inner = self.inner.clone();
        let tenant_id = request.tenant_id.clone();
        let target_pipeline_id = request.target_pipeline_id.clone();
        tokio::spawn(async move {
            if let Err(error) = inner
                .dispatch_prepared(schema, trigger, tenant_id, Some(trace), target_pipeline_id)
                .await
            {
                tracing::error!(%error, "failed to dispatch asynchronously triggered pipelines");
            }
        });
        Ok(TriggerOutcome {
            internal_data_id,
            trace_id,
        })
    }

    /// Dispatch an already-loaded topic trigger without persisting trigger data again.
    pub async fn trigger_prepared(
        &self,
        schema: Arc<crate::data::TopicSchema>,
        trigger: TopicTrigger,
        tenant_id: TenantId,
        trace_id: Option<String>,
        target_pipeline_id: Option<crate::model::PipelineId>,
    ) -> Result<TriggerOutcome, KernelError> {
        self.inner
            .dispatch_prepared(schema, trigger, tenant_id, trace_id, target_pipeline_id)
            .await
    }

    pub fn spawn_trigger(
        &self,
        request: TriggerRequest,
    ) -> tokio::task::JoinHandle<Result<TriggerOutcome, KernelError>> {
        let engine = self.clone();
        tokio::spawn(async move { engine.trigger(request).await })
    }
}

#[async_trait]
impl TriggerPort for Engine {
    async fn trigger(&self, request: TriggerRequest) -> Result<TriggerOutcome, KernelError> {
        self.inner.trigger_impl(request).await
    }
}

impl EngineInner {
    async fn resolve_trigger_schema(
        &self,
        request: &TriggerRequest,
    ) -> Result<Arc<crate::data::TopicSchema>, KernelError> {
        match &request.topic {
            TopicSelector::Id(topic_id) => {
                let schema = self
                    .runtime
                    .topics
                    .schema_by_id(topic_id)
                    .await?
                    .ok_or_else(|| KernelError::NotFound {
                        entity: format!("topic[id={topic_id}]"),
                    })?;
                if schema.topic().tenant_id != request.tenant_id {
                    return Err(KernelError::runtime(format!(
                        "topic[{topic_id}] does not belong to tenant[{}]",
                        request.tenant_id
                    )));
                }
                Ok(schema)
            }
            TopicSelector::Name(name) => self
                .runtime
                .topics
                .schema_by_name(name, &request.tenant_id)
                .await?
                .ok_or_else(|| KernelError::NotFound {
                    entity: format!("topic[name={name}, tenant={}]", request.tenant_id),
                }),
        }
    }

    async fn save_trigger(
        &self,
        schema: &Arc<crate::data::TopicSchema>,
        trigger_type: PipelineTriggerType,
        data: &mut Row,
        data_context: &DataContext,
    ) -> Result<TopicTrigger, KernelError> {
        let topic = schema.topic();
        if topic.kind == TopicKind::Synonym {
            if trigger_type != PipelineTriggerType::Insert {
                return Err(KernelError::runtime(format!(
                    "Trigger type[{trigger_type:?}] is not supported on synonym"
                )));
            }
            return Ok(TopicTrigger {
                previous: None,
                current: Some(data.clone()),
                trigger_type: PipelineTriggerType::Insert,
                internal_data_id: -1,
            });
        }
        let data_source_id = topic.data_source_id.as_ref().ok_or_else(|| {
            KernelError::runtime(format!(
                "Data source is not defined for topic[id={}, name={}]",
                topic.topic_id, topic.name
            ))
        })?;
        let resolved = self.runtime.resolver.resolve(data_source_id).await?;
        let service = TopicDataService::new(schema.clone(), resolved, data_context.clone());
        match trigger_type {
            PipelineTriggerType::Insert => Ok(service.trigger_by_insert(data).await?),
            PipelineTriggerType::InsertOrMerge => {
                Ok(service.trigger_by_insert_or_merge(data).await?)
            }
            PipelineTriggerType::Merge => Ok(service.trigger_by_merge(data).await?),
            PipelineTriggerType::Delete => Ok(service.trigger_by_delete(data).await?),
        }
    }

    async fn emit_monitor_log(
        &self,
        log: PipelineMonitorLog,
        tenant_id: &TenantId,
    ) -> Result<(), KernelError> {
        if self.runtime.config.monitor_log_async {
            let sink = self.monitor_sink.clone();
            let tenant_id = tenant_id.clone();
            tokio::spawn(async move {
                if let Err(error) = sink.emit(log, &tenant_id).await {
                    tracing::error!(%error, "failed to persist monitor log asynchronously");
                }
            });
            Ok(())
        } else {
            self.monitor_sink.emit(log, tenant_id).await
        }
    }

    async fn trigger_impl(&self, request: TriggerRequest) -> Result<TriggerOutcome, KernelError> {
        let mut data_context = self.base_context.clone();
        data_context.principal.tenant_id = request.tenant_id.clone();
        let schema = self.resolve_trigger_schema(&request).await?;
        let mut data = request.data;
        schema
            .prepare_trigger_data(&mut data, &data_context)
            .await?;
        let trigger = self
            .save_trigger(&schema, request.trigger_type, &mut data, &data_context)
            .await?;
        self.dispatch_prepared(
            schema,
            trigger,
            request.tenant_id,
            request.trace_id,
            request.target_pipeline_id,
        )
        .await
    }

    async fn dispatch_prepared(
        &self,
        schema: Arc<crate::data::TopicSchema>,
        trigger: TopicTrigger,
        tenant_id: TenantId,
        trace_id: Option<String>,
        target_pipeline_id: Option<crate::model::PipelineId>,
    ) -> Result<TriggerOutcome, KernelError> {
        let mut data_context = self.base_context.clone();
        data_context.principal.tenant_id = tenant_id.clone();
        let trace_id = match trace_id {
            Some(trace_id) => trace_id,
            None => match data_context.ids.next_id().await {
                Ok(id) => id.to_string(),
                Err(error) => return Err(error.into()),
            },
        };
        let topic = schema.topic();
        let pipelines = if let Some(pipeline_id) = &target_pipeline_id {
            let pipeline = self
                .runtime
                .pipelines
                .find_by_id(pipeline_id)
                .await?
                .ok_or_else(|| KernelError::NotFound {
                    entity: format!("pipeline[id={pipeline_id}]"),
                })?;
            vec![pipeline]
        } else {
            self.runtime
                .pipelines
                .find_by_topic_id(&topic.topic_id, &tenant_id)
                .await?
        };
        let matching = pipelines
            .into_iter()
            .filter(|pipeline: &Pipeline| pipeline.should_run(trigger.trigger_type))
            .collect::<Vec<_>>();
        if matching.is_empty() {
            if let Some(pipeline_id) = &target_pipeline_id {
                return Err(KernelError::runtime(format!(
                    "Given pipeline[id={pipeline_id}] does not match trigger type[{:?}]",
                    trigger.trigger_type
                )));
            }
            return Ok(TriggerOutcome {
                internal_data_id: trigger.internal_data_id,
                trace_id,
            });
        }
        let mut queue = DispatchQueue::new(self.runtime.config.recursion_limit);
        for pipeline in matching {
            queue.push(PipelineRunContext {
                pipeline,
                trigger_topic_id: topic.topic_id.clone(),
                trigger_topic_schema: schema.clone(),
                previous_data: trigger.previous.clone(),
                current_data: trigger.current.clone(),
                data_context: data_context.clone(),
                trace_id: trace_id.clone(),
                data_id: trigger.internal_data_id,
                depth: 0,
            })?;
        }
        let mut handled = 0usize;
        while let Some(context) = queue.pop() {
            handled += 1;
            if handled > self.runtime.config.recursion_limit {
                return Err(KernelError::RecursionLimit {
                    limit: self.runtime.config.recursion_limit,
                });
            }
            let compiled = self
                .runtime
                .compiler
                .compile_cached(&context.pipeline)
                .await?;
            let output: PipelineRunOutput =
                run_pipeline(self.runtime.clone(), compiled, &context).await?;
            self.emit_monitor_log(
                output.monitor_log,
                &context.data_context.principal.tenant_id,
            )
            .await?;
            for item in output.triggered {
                let child_topic = item.schema.topic();
                let child_pipelines = self
                    .runtime
                    .pipelines
                    .find_by_topic_id(
                        &child_topic.topic_id,
                        &context.data_context.principal.tenant_id,
                    )
                    .await?;
                for pipeline in child_pipelines
                    .into_iter()
                    .filter(|pipeline| pipeline.should_run(item.trigger.trigger_type))
                {
                    queue.push(PipelineRunContext {
                        pipeline,
                        trigger_topic_id: child_topic.topic_id.clone(),
                        trigger_topic_schema: item.schema.clone(),
                        previous_data: item.trigger.previous.clone(),
                        current_data: item.trigger.current.clone(),
                        data_context: context.data_context.clone(),
                        trace_id: context.trace_id.clone(),
                        data_id: item.trigger.internal_data_id,
                        depth: context.depth + 1,
                    })?;
                }
            }
        }
        Ok(TriggerOutcome {
            internal_data_id: trigger.internal_data_id,
            trace_id,
        })
    }
}

#[allow(dead_code)]
fn _ensure_row_from_json(_: Row) {
    let _ = row_from_json;
}
