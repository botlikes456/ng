use std::sync::Arc;

use chrono::NaiveDate;
use serde::{Deserialize, Serialize};

use ng_data_kernel::storage_bridge::compile_storage_joint;
use ng_data_kernel::{DataContext, DataError, TopicDataService, TopicSchema, TopicService};
use crate::error::KernelError;
use crate::runtime::Engine;
use ng_model::{
    FactorId, Row, TopicId, TopicKind, TopicSnapshotJobLock, TopicSnapshotJobLockStatus,
    TopicSnapshotScheduler, TopicSnapshotSchedulerId, TopicTrigger, Value,
};
use ng_storage::{Condition, Criteria, Expr};

use super::builders::{build_snapshot_tag, build_variables};
use super::service::{TopicSnapshotJobLockService, TopicSnapshotSchedulerService};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicSnapshotRunResult {
    pub lock_id: Option<String>,
    pub locked: bool,
    pub task_count: usize,
    pub processed_count: usize,
    pub status: Option<TopicSnapshotJobLockStatus>,
}

pub struct TopicSnapshotRunner {
    engine: Engine,
    context: DataContext,
    topics: Arc<TopicService>,
    schedulers: Arc<TopicSnapshotSchedulerService>,
    locks: Arc<TopicSnapshotJobLockService>,
}

impl TopicSnapshotRunner {
    pub fn new(
        engine: Engine,
        context: DataContext,
        topics: Arc<TopicService>,
        schedulers: Arc<TopicSnapshotSchedulerService>,
        locks: Arc<TopicSnapshotJobLockService>,
    ) -> Self {
        Self {
            engine,
            context,
            topics,
            schedulers,
            locks,
        }
    }

    fn context_for_tenant(&self, tenant_id: &ng_model::TenantId) -> DataContext {
        let mut ctx = self.context.clone();
        ctx.principal.tenant_id = tenant_id.clone();
        ctx
    }

    async fn source_schema(
        &self,
        scheduler: &TopicSnapshotScheduler,
        ctx: &DataContext,
    ) -> Result<Arc<TopicSchema>, KernelError> {
        let topic = self
            .topics
            .find_by_id(&scheduler.topic_id)
            .await?
            .ok_or_else(|| {
                KernelError::runtime(format!("Topic[id={}] not found.", scheduler.topic_id))
            })?;
        if topic.tenant_id != scheduler.tenant_id {
            return Err(KernelError::runtime(format!(
                "Topic[id={}] does not belong to tenant[{}].",
                scheduler.topic_id, scheduler.tenant_id
            )));
        }
        if topic.kind == TopicKind::Synonym {
            return Err(KernelError::runtime(format!(
                "Topic snapshot scheduler[id={}] cannot apply to synonym.",
                scheduler.scheduler_id
            )));
        }
        let _ = ctx;
        Ok(self.topics.schema_of(&topic).await?)
    }

    async fn task_schema_and_pipeline(
        &self,
        scheduler: &TopicSnapshotScheduler,
    ) -> Result<(Arc<TopicSchema>, ng_model::Pipeline), KernelError> {
        let pipeline_id = scheduler.pipeline_id.as_ref().ok_or_else(|| {
            KernelError::runtime(format!(
                "PipelineId is required on scheduler[id={}].",
                scheduler.scheduler_id
            ))
        })?;
        let pipeline = self
            .engine
            .runtime()
            .pipelines
            .find_by_id(pipeline_id)
            .await?
            .ok_or_else(|| KernelError::NotFound {
                entity: format!("pipeline[id={pipeline_id}]"),
            })?;
        if pipeline.tenant_id != scheduler.tenant_id {
            return Err(KernelError::NotFound {
                entity: format!("pipeline[id={pipeline_id}]"),
            });
        }
        let topic = self
            .topics
            .find_by_id(&pipeline.topic_id)
            .await?
            .ok_or_else(|| KernelError::NotFound {
                entity: format!("topic[id={}]", pipeline.topic_id),
            })?;
        let schema = self.topics.schema_of(&topic).await?;
        Ok((schema, pipeline))
    }

    async fn source_data_service(
        &self,
        schema: &Arc<TopicSchema>,
        ctx: &DataContext,
    ) -> Result<TopicDataService, KernelError> {
        self.engine.runtime().topic_data_service(schema, ctx).await
    }

    async fn find_task_rows(
        &self,
        process_date: NaiveDate,
        scheduler: &TopicSnapshotScheduler,
        source_schema: &Arc<TopicSchema>,
        source_service: &TopicDataService,
        ctx: &DataContext,
    ) -> Result<Vec<i64>, KernelError> {
        let criteria = match &scheduler.filter {
            Some(filter) if !filter.filters.is_empty() => {
                let lookup =
                    |topic_id: &TopicId, factor_id: &FactorId| -> Result<String, DataError> {
                        if topic_id == &source_schema.topic().topic_id {
                            source_schema
                                .factor_by_id(factor_id.as_str())
                                .map(|factor| factor.name.trim().to_string())
                                .ok_or_else(|| DataError::FactorNotFound {
                                    topic_id: topic_id.to_string(),
                                    factor_id: factor_id.to_string(),
                                })
                        } else {
                            Err(DataError::FactorNotFound {
                                topic_id: topic_id.to_string(),
                                factor_id: factor_id.to_string(),
                            })
                        }
                    };
                let compiled = compile_storage_joint(filter, source_schema, &lookup)?;
                let variables = build_variables(process_date, scheduler.frequency);
                Some(compiled.to_criteria(&variables, ctx).await?)
            }
            _ => None,
        };
        let rows = source_service
            .find_distinct_values(criteria.as_ref(), &["id_".to_string()], false)
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| row.get("id_").and_then(Value::as_i64))
            .collect())
    }

    async fn create_tasks(
        &self,
        lock: &mut TopicSnapshotJobLock,
        scheduler: &TopicSnapshotScheduler,
        ctx: &DataContext,
    ) -> Result<(usize, bool), KernelError> {
        let process_date = lock
            .process_date
            .ok_or_else(|| KernelError::runtime("snapshot process date is required"))?;
        let source_schema = self.source_schema(scheduler, ctx).await?;
        let source_service = self.source_data_service(&source_schema, ctx).await?;
        let (task_schema, _pipeline) = self.task_schema_and_pipeline(scheduler).await?;
        let task_service = self.source_data_service(&task_schema, ctx).await?;
        let data_ids = self
            .find_task_rows(
                process_date,
                scheduler,
                &source_schema,
                &source_service,
                ctx,
            )
            .await?;
        if data_ids.is_empty() {
            self.accomplish(lock, TopicSnapshotJobLockStatus::Success, ctx)
                .await?;
            return Ok((0, false));
        }
        let snapshot_tag = build_snapshot_tag(process_date, scheduler.frequency);
        for data_id in &data_ids {
            let source_data = source_service
                .find_previous_data_by_id(*data_id, true)
                .await?
                .expect("find_previous_data_by_id with raise_on_not_found returns data");
            let mut task_data = Row::new();
            task_data.insert("originaldataid".to_string(), Value::Int(*data_id));
            for (key, value) in &source_data {
                if matches!(
                    key.as_str(),
                    "id_"
                        | "tenant_id_"
                        | "insert_time_"
                        | "update_time_"
                        | "version_"
                        | "aggregate_assist_"
                        | "data_"
                ) {
                    continue;
                }
                task_data.insert(key.clone(), value.clone());
            }
            task_data.insert("status".to_string(), Value::String("ready".into()));
            task_data.insert(
                "snapshottag".to_string(),
                Value::String(snapshot_tag.clone()),
            );
            task_data.insert(
                "targettopicname".to_string(),
                Value::String(scheduler.target_topic_name.clone()),
            );
            task_data.insert("jobid".to_string(), Value::String(lock.lock_id.to_string()));
            task_data.insert(
                "schedulerid".to_string(),
                Value::String(scheduler.scheduler_id.to_string()),
            );
            task_service.trigger_by_insert(&mut task_data).await?;
        }
        lock.row_count = data_ids.len() as i64;
        self.locks.update(lock, ctx).await?;
        Ok((data_ids.len(), true))
    }

    async fn run_tasks(
        &self,
        lock: &mut TopicSnapshotJobLock,
        scheduler: &TopicSnapshotScheduler,
        ctx: &DataContext,
    ) -> Result<usize, KernelError> {
        let (task_schema, pipeline) = self.task_schema_and_pipeline(scheduler).await?;
        let task_service = self.source_data_service(&task_schema, ctx).await?;
        let criteria = Criteria::new(vec![
            Condition::Expr(Expr::column_equals(
                "jobid",
                Value::String(lock.lock_id.to_string()),
            )),
            Condition::Expr(Expr::column_equals(
                "schedulerid",
                Value::String(scheduler.scheduler_id.to_string()),
            )),
            Condition::Expr(Expr::column_equals("status", Value::String("ready".into()))),
        ]);
        let mut rows = task_service.find(&criteria).await?;
        let mut processed = 0usize;
        while let Some(mut row) = rows.first().cloned() {
            let data_id = row
                .get("id_")
                .and_then(Value::as_i64)
                .ok_or_else(|| KernelError::runtime("task row id is missing"))?;
            row.insert("status".to_string(), Value::String("processed".into()));
            let status_criteria = Criteria::single(Condition::Expr(Expr::column_equals(
                "status",
                Value::String("ready".into()),
            )));
            let (updated, _) = task_service
                .update_by_id_and_version(&mut row, Some(&status_criteria))
                .await?;
            if updated == 0 {
                rows.remove(0);
                continue;
            }
            let trace_id = ctx.ids.next_id().await?.to_string();
            let unwrapped = match row.get("data_") {
                Some(Value::Object(map)) => map.clone(),
                _ => row.clone(),
            };
            let outcome = self
                .engine
                .trigger_prepared(
                    task_schema.clone(),
                    TopicTrigger {
                        previous: None,
                        current: Some(unwrapped),
                        trigger_type: ng_model::PipelineTriggerType::Insert,
                        internal_data_id: data_id,
                    },
                    scheduler.tenant_id.clone(),
                    Some(trace_id),
                    Some(pipeline.pipeline_id.clone()),
                )
                .await?;
            let _ = outcome;
            processed += 1;
            rows = task_service.find(&criteria).await?;
        }
        if lock.status == TopicSnapshotJobLockStatus::Ready {
            lock.status = TopicSnapshotJobLockStatus::Success;
            self.locks.update(lock, ctx).await?;
        }
        Ok(processed)
    }

    async fn accomplish(
        &self,
        lock: &mut TopicSnapshotJobLock,
        status: TopicSnapshotJobLockStatus,
        ctx: &DataContext,
    ) -> Result<(), KernelError> {
        lock.status = status;
        self.locks.update(lock, ctx).await?;
        Ok(())
    }

    async fn try_to_lock(
        &self,
        scheduler: &TopicSnapshotScheduler,
        process_date: NaiveDate,
        ctx: &DataContext,
    ) -> Result<(Option<TopicSnapshotJobLock>, bool), KernelError> {
        if let Some(existing) = self
            .locks
            .find_by_scheduler_and_process_date(
                &scheduler.scheduler_id,
                scheduler.frequency,
                process_date,
            )
            .await?
        {
            return Ok((Some(existing), false));
        }
        let mut lock = TopicSnapshotJobLock {
            lock_id: ng_model::TopicSnapshotJobLockId::default(),
            scheduler_id: scheduler.scheduler_id.clone(),
            tenant_id: ctx.tenant_id().clone(),
            frequency: scheduler.frequency,
            process_date: Some(process_date),
            row_count: 0,
            status: TopicSnapshotJobLockStatus::Ready,
            user_id: ctx.principal.actor_id().map(ng_model::UserId::new),
            created_at: None,
        };
        match self.locks.create(&mut lock, ctx).await {
            Ok(created) => Ok((Some(created), true)),
            Err(DataError::Storage(ng_storage::StorageError::Constraint { .. })) => {
                let existing = self
                    .locks
                    .find_by_scheduler_and_process_date(
                        &scheduler.scheduler_id,
                        scheduler.frequency,
                        process_date,
                    )
                    .await?;
                Ok((existing, false))
            }
            Err(error) => Err(error.into()),
        }
    }

    pub async fn run_job(
        &self,
        scheduler_id: &TopicSnapshotSchedulerId,
        process_date: NaiveDate,
    ) -> Result<TopicSnapshotRunResult, KernelError> {
        let scheduler = self
            .schedulers
            .find_by_id(scheduler_id)
            .await?
            .ok_or_else(|| KernelError::NotFound {
                entity: format!("scheduler[id={scheduler_id}]"),
            })?;
        let ctx = self.context_for_tenant(&scheduler.tenant_id);
        let _ = self.source_schema(&scheduler, &ctx).await?;
        let (lock_option, locked) = self.try_to_lock(&scheduler, process_date, &ctx).await?;
        let Some(mut lock) = lock_option else {
            return Ok(TopicSnapshotRunResult {
                lock_id: None,
                locked,
                task_count: 0,
                processed_count: 0,
                status: None,
            });
        };
        let mut should_run_task = true;
        let mut task_count = 0usize;
        if locked {
            match self.create_tasks(&mut lock, &scheduler, &ctx).await {
                Ok((count, should_run)) => {
                    task_count = count;
                    should_run_task = should_run;
                }
                Err(error) => {
                    let _ = self
                        .accomplish(&mut lock, TopicSnapshotJobLockStatus::Fail, &ctx)
                        .await;
                    return Err(error);
                }
            }
        }
        let mut processed_count = 0usize;
        if should_run_task {
            processed_count = self.run_tasks(&mut lock, &scheduler, &ctx).await?;
        }
        Ok(TopicSnapshotRunResult {
            lock_id: Some(lock.lock_id.to_string()),
            locked,
            task_count,
            processed_count,
            status: Some(lock.status),
        })
    }

    pub async fn run_scheduler(
        &self,
        scheduler_id: &TopicSnapshotSchedulerId,
        process_date: NaiveDate,
    ) -> Result<TopicSnapshotRunResult, KernelError> {
        self.run_job(scheduler_id, process_date).await
    }

    pub async fn adhoc(
        &self,
        scheduler_id: &TopicSnapshotSchedulerId,
        process_date: NaiveDate,
    ) -> Result<TopicSnapshotRunResult, KernelError> {
        let scheduler = self
            .schedulers
            .find_by_id(scheduler_id)
            .await?
            .ok_or_else(|| KernelError::NotFound {
                entity: format!("scheduler[id={scheduler_id}]"),
            })?;
        if scheduler.tenant_id != *self.context.tenant_id() {
            return Err(KernelError::NotFound {
                entity: format!("scheduler[id={scheduler_id}]"),
            });
        }
        if self
            .locks
            .find_by_scheduler_and_process_date(scheduler_id, scheduler.frequency, process_date)
            .await?
            .is_some()
        {
            return Err(KernelError::runtime(format!(
                "Scheduler[id={scheduler_id}, processDate={process_date}] run already."
            )));
        }
        self.run_job(scheduler_id, process_date).await
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use ng_backend::memory::MemoryStorage;
    use ng_data_kernel::{
        FixedClock, PipelineService, Principal, SequenceIdGenerator, StaticStorageResolver,
        TopicService,
    };

    #[tokio::test]
    async fn create_tasks_requires_process_date() {
        let metadata = Arc::new(MemoryStorage::new());
        let resolver = Arc::new(StaticStorageResolver::new());
        let context = DataContext::new(Principal::new("tenant-1"))
            .with_ids(Arc::new(SequenceIdGenerator::new(1)))
            .with_clock(Arc::new(FixedClock::new(
                chrono::NaiveDate::from_ymd_opt(2026, 1, 2)
                    .unwrap()
                    .and_hms_opt(3, 4, 5)
                    .unwrap(),
            )));
        let topics = Arc::new(TopicService::new(metadata.clone(), resolver.clone()));
        let pipelines = Arc::new(PipelineService::new(metadata.clone()));
        let schedulers = Arc::new(TopicSnapshotSchedulerService::new(metadata.clone()));
        let locks = Arc::new(TopicSnapshotJobLockService::new(metadata));
        let runtime = Arc::new(crate::runtime::KernelRuntime::new(
            topics.clone(),
            pipelines,
            resolver,
            Arc::new(crate::writer::ExternalWriterRegistry::new()),
            crate::config::KernelConfig::default(),
        ));
        let engine = Engine::new(runtime, context.clone());
        let runner =
            TopicSnapshotRunner::new(engine, context.clone(), topics, schedulers, locks);
        let mut lock = TopicSnapshotJobLock::default();
        let scheduler = TopicSnapshotScheduler::default();
        let error = runner
            .create_tasks(&mut lock, &scheduler, &context)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("snapshot process date is required")
        );
    }
}
