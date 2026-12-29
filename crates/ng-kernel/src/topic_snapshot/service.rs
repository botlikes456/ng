use std::sync::Arc;

use ng_data_kernel::row_utils::{get_bool, get_i64, get_json, get_naive_datetime, get_string};
use ng_data_kernel::{DataContext, DataError};
use ng_model::{
    Page, PipelineId, Row, TenantId, TopicId, TopicSnapshotFrequency, TopicSnapshotJobLock,
    TopicSnapshotJobLockId, TopicSnapshotJobLockStatus, TopicSnapshotScheduler,
    TopicSnapshotSchedulerCriteria, TopicSnapshotSchedulerId, UserId, Value,
};
use ng_storage::{
    Condition, Criteria, DeleteRequest, Expr, FindRequest, PageRequest, Storage, TableRef,
    UpdateRequest,
};

fn filter_value(filter: &ng_model::ParameterJoint) -> Value {
    Value::from_json(
        serde_json::to_value(filter).expect("parameter joint serialization cannot fail"),
    )
}

fn frequency_value(frequency: TopicSnapshotFrequency) -> Value {
    let text = match frequency {
        TopicSnapshotFrequency::Daily => "daily",
        TopicSnapshotFrequency::Weekly => "weekly",
        TopicSnapshotFrequency::Monthly => "monthly",
    };
    Value::String(text.to_string())
}

fn lock_status_value(status: TopicSnapshotJobLockStatus) -> Value {
    let text = match status {
        TopicSnapshotJobLockStatus::Ready => "ready",
        TopicSnapshotJobLockStatus::Fail => "fail",
        TopicSnapshotJobLockStatus::Success => "success",
    };
    Value::String(text.to_string())
}

fn parse_enum<T: serde::de::DeserializeOwned>(value: String, what: &str) -> Result<T, DataError> {
    serde_json::from_value(serde_json::Value::String(value))
        .map_err(|error| DataError::invalid_data(format!("{what}: {error}")))
}

pub fn serialize_scheduler(scheduler: &TopicSnapshotScheduler) -> Row {
    let mut row = Row::new();
    row.insert(
        "scheduler_id".to_string(),
        Value::String(scheduler.scheduler_id.to_string()),
    );
    row.insert(
        "topic_id".to_string(),
        Value::String(scheduler.topic_id.to_string()),
    );
    row.insert(
        "target_topic_name".to_string(),
        Value::String(scheduler.target_topic_name.clone()),
    );
    row.insert(
        "target_topic_id".to_string(),
        scheduler
            .target_topic_id
            .as_ref()
            .map(|id| Value::String(id.to_string()))
            .unwrap_or(Value::Null),
    );
    row.insert(
        "pipeline_id".to_string(),
        scheduler
            .pipeline_id
            .as_ref()
            .map(|id| Value::String(id.to_string()))
            .unwrap_or(Value::Null),
    );
    row.insert("frequency".to_string(), frequency_value(scheduler.frequency));
    row.insert(
        "filter".to_string(),
        match &scheduler.filter {
            Some(filter) => filter_value(filter),
            None => Value::Null,
        },
    );
    row.insert(
        "weekday".to_string(),
        scheduler
            .weekday
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    row.insert(
        "day".to_string(),
        scheduler
            .day
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    row.insert(
        "hour".to_string(),
        scheduler.hour.map(Value::Int).unwrap_or(Value::Null),
    );
    row.insert(
        "minute".to_string(),
        scheduler.minute.map(Value::Int).unwrap_or(Value::Null),
    );
    row.insert("enabled".to_string(), Value::Bool(scheduler.enabled));
    row.insert(
        "tenant_id".to_string(),
        Value::String(scheduler.tenant_id.to_string()),
    );
    row.insert(
        "created_at".to_string(),
        scheduler
            .created_at
            .map(Value::DateTime)
            .unwrap_or(Value::Null),
    );
    row.insert(
        "created_by".to_string(),
        scheduler
            .created_by
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    row.insert(
        "last_modified_at".to_string(),
        scheduler
            .last_modified_at
            .map(Value::DateTime)
            .unwrap_or(Value::Null),
    );
    row.insert(
        "last_modified_by".to_string(),
        scheduler
            .last_modified_by
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    row.insert("version".to_string(), Value::Int(scheduler.version));
    row
}

pub fn deserialize_scheduler(row: &Row) -> Result<TopicSnapshotScheduler, DataError> {
    let frequency = parse_enum(
        get_string(row, "frequency").unwrap_or_else(|| "daily".to_string()),
        "invalid snapshot frequency",
    )?;
    let filter = match get_json(row, "filter") {
        Some(serde_json::Value::Null) | None => None,
        Some(value) => Some(
            serde_json::from_value(value)
                .map_err(|error| DataError::invalid_data(error.to_string()))?,
        ),
    };
    Ok(TopicSnapshotScheduler {
        scheduler_id: TopicSnapshotSchedulerId::new(
            get_string(row, "scheduler_id").unwrap_or_default(),
        ),
        topic_id: TopicId::new(get_string(row, "topic_id").unwrap_or_default()),
        target_topic_name: get_string(row, "target_topic_name").unwrap_or_default(),
        target_topic_id: get_string(row, "target_topic_id").map(TopicId::new),
        pipeline_id: get_string(row, "pipeline_id").map(PipelineId::new),
        frequency,
        filter,
        weekday: get_string(row, "weekday"),
        day: get_string(row, "day"),
        hour: get_i64(row, "hour"),
        minute: get_i64(row, "minute"),
        enabled: get_bool(row, "enabled").unwrap_or(true),
        tenant_id: TenantId::new(get_string(row, "tenant_id").unwrap_or_default()),
        created_at: get_naive_datetime(row, "created_at"),
        created_by: get_string(row, "created_by"),
        last_modified_at: get_naive_datetime(row, "last_modified_at"),
        last_modified_by: get_string(row, "last_modified_by"),
        version: get_i64(row, "version").unwrap_or(1),
    })
}

pub fn serialize_job_lock(lock: &TopicSnapshotJobLock) -> Row {
    let mut row = Row::new();
    row.insert(
        "lock_id".to_string(),
        Value::String(lock.lock_id.to_string()),
    );
    row.insert(
        "tenant_id".to_string(),
        Value::String(lock.tenant_id.to_string()),
    );
    row.insert(
        "scheduler_id".to_string(),
        Value::String(lock.scheduler_id.to_string()),
    );
    row.insert("frequency".to_string(), frequency_value(lock.frequency));
    row.insert(
        "process_date".to_string(),
        lock.process_date.map(Value::Date).unwrap_or(Value::Null),
    );
    row.insert("row_count".to_string(), Value::Int(lock.row_count));
    row.insert("status".to_string(), lock_status_value(lock.status));
    row.insert(
        "user_id".to_string(),
        lock.user_id
            .as_ref()
            .map(|id| Value::String(id.to_string()))
            .unwrap_or(Value::Null),
    );
    row.insert(
        "created_at".to_string(),
        lock.created_at.map(Value::DateTime).unwrap_or(Value::Null),
    );
    row
}

pub fn deserialize_job_lock(row: &Row) -> Result<TopicSnapshotJobLock, DataError> {
    let frequency = parse_enum(
        get_string(row, "frequency").unwrap_or_else(|| "daily".to_string()),
        "invalid snapshot frequency",
    )?;
    let status = parse_enum(
        get_string(row, "status").unwrap_or_else(|| "ready".to_string()),
        "invalid snapshot job lock status",
    )?;
    let process_date = match row.get("process_date") {
        Some(Value::Date(value)) => Some(*value),
        Some(Value::DateTime(value)) => Some(value.date()),
        Some(Value::String(text)) => ng_data_kernel::date_time::parse_date_string(text),
        _ => None,
    };
    Ok(TopicSnapshotJobLock {
        lock_id: TopicSnapshotJobLockId::new(get_string(row, "lock_id").unwrap_or_default()),
        scheduler_id: TopicSnapshotSchedulerId::new(
            get_string(row, "scheduler_id").unwrap_or_default(),
        ),
        tenant_id: TenantId::new(get_string(row, "tenant_id").unwrap_or_default()),
        frequency,
        process_date,
        row_count: get_i64(row, "row_count").unwrap_or(0),
        status,
        user_id: get_string(row, "user_id").map(UserId::new),
        created_at: get_naive_datetime(row, "created_at"),
    })
}

pub struct TopicSnapshotSchedulerService {
    storage: Arc<dyn Storage>,
    table: TableRef,
}

impl TopicSnapshotSchedulerService {
    pub fn new(storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            table: TableRef::new("topic_snapshot_schedulers"),
        }
    }

    pub fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
    }

    pub async fn create(
        &self,
        scheduler: &mut TopicSnapshotScheduler,
        ctx: &DataContext,
    ) -> Result<TopicSnapshotScheduler, DataError> {
        if scheduler.topic_id.is_blank() {
            return Err(DataError::invalid_data("scheduler topicId is required"));
        }
        if scheduler.target_topic_name.trim().is_empty() {
            return Err(DataError::invalid_data(
                "scheduler targetTopicName is required",
            ));
        }
        if scheduler.scheduler_id.is_blank() {
            scheduler.scheduler_id =
                TopicSnapshotSchedulerId::new(ctx.ids.next_id().await?.to_string());
        }
        scheduler.tenant_id = ctx.tenant_id().clone();
        let now = ctx.clock.now();
        scheduler.version = 1;
        scheduler.created_at = Some(now);
        scheduler.created_by = ctx.principal.actor_id();
        scheduler.last_modified_at = Some(now);
        scheduler.last_modified_by = ctx.principal.actor_id();
        let row = serialize_scheduler(scheduler);
        self.storage.insert(&self.table, &row).await?;
        Ok(scheduler.clone())
    }

    pub async fn update(
        &self,
        scheduler: &mut TopicSnapshotScheduler,
        ctx: &DataContext,
    ) -> Result<TopicSnapshotScheduler, DataError> {
        if scheduler.scheduler_id.is_blank() {
            return Err(DataError::invalid_data(
                "scheduler id is required for update",
            ));
        }
        let existing = self
            .find_by_id(&scheduler.scheduler_id)
            .await?
            .ok_or_else(|| DataError::NotFound {
                entity: format!("scheduler[{}]", scheduler.scheduler_id),
            })?;
        if existing.tenant_id != *ctx.tenant_id() {
            return Err(DataError::invalid_data(format!(
                "scheduler[{}] does not belong to tenant[{}]",
                scheduler.scheduler_id,
                ctx.tenant_id()
            )));
        }
        if scheduler.version != existing.version {
            return Err(DataError::OptimisticLock {
                entity: "topic_snapshot_scheduler".to_string(),
                id: scheduler.scheduler_id.to_string(),
                version: existing.version,
            });
        }
        scheduler.tenant_id = existing.tenant_id.clone();
        scheduler.created_at = existing.created_at;
        scheduler.created_by = existing.created_by.clone();
        scheduler.last_modified_at = Some(ctx.clock.now());
        scheduler.last_modified_by = ctx.principal.actor_id();
        scheduler.version = existing.version + 1;
        let mut values = serialize_scheduler(scheduler);
        values.shift_remove("scheduler_id");
        let criteria = Criteria::new(vec![
            Condition::Expr(Expr::column_equals(
                "scheduler_id",
                Value::String(scheduler.scheduler_id.to_string()),
            )),
            Condition::Expr(Expr::column_equals("version", Value::Int(existing.version))),
        ]);
        let updated = self
            .storage
            .update(&UpdateRequest::new(self.table.clone(), criteria, values))
            .await?;
        if updated == 0 {
            scheduler.version = existing.version;
            return Err(DataError::OptimisticLock {
                entity: "topic_snapshot_scheduler".to_string(),
                id: scheduler.scheduler_id.to_string(),
                version: existing.version,
            });
        }
        if updated > 1 {
            return Err(DataError::TooManyEntities {
                entity: format!("scheduler[{}]", scheduler.scheduler_id),
                found: updated as usize,
            });
        }
        Ok(scheduler.clone())
    }

    pub async fn delete(
        &self,
        scheduler_id: &TopicSnapshotSchedulerId,
        ctx: &DataContext,
    ) -> Result<Option<TopicSnapshotScheduler>, DataError> {
        let existing = self.find_by_id(scheduler_id).await?;
        let Some(existing) = existing else {
            return Ok(None);
        };
        if existing.tenant_id != *ctx.tenant_id() {
            return Err(DataError::invalid_data(format!(
                "scheduler[{scheduler_id}] does not belong to tenant[{}]",
                ctx.tenant_id()
            )));
        }
        let criteria = Criteria::single(Condition::Expr(Expr::column_equals(
            "scheduler_id",
            Value::String(scheduler_id.to_string()),
        )));
        let deleted = self
            .storage
            .delete(&DeleteRequest::new(self.table.clone(), criteria))
            .await?;
        if deleted == 0 {
            return Ok(None);
        }
        Ok(Some(existing))
    }

    pub async fn find_by_id(
        &self,
        scheduler_id: &TopicSnapshotSchedulerId,
    ) -> Result<Option<TopicSnapshotScheduler>, DataError> {
        let request =
            FindRequest::new(self.table.clone()).criteria(Criteria::single(Condition::Expr(
                Expr::column_equals("scheduler_id", Value::String(scheduler_id.to_string())),
            )));
        let row = self.storage.find_one(&request).await?;
        row.map(|row| deserialize_scheduler(&row)).transpose()
    }

    pub async fn find_by_topic(
        &self,
        topic_id: &TopicId,
    ) -> Result<Vec<TopicSnapshotScheduler>, DataError> {
        let request =
            FindRequest::new(self.table.clone()).criteria(Criteria::single(Condition::Expr(
                Expr::column_equals("topic_id", Value::String(topic_id.to_string())),
            )));
        let rows = self.storage.find(&request).await?;
        rows.iter().map(deserialize_scheduler).collect()
    }

    pub async fn find_all(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<TopicSnapshotScheduler>, DataError> {
        let criteria = match tenant_id {
            Some(tenant_id) => Criteria::single(Condition::Expr(Expr::column_equals(
                "tenant_id",
                Value::String(tenant_id.to_string()),
            ))),
            None => Criteria::empty(),
        };
        let rows = self
            .storage
            .find(&FindRequest::new(self.table.clone()).criteria(criteria))
            .await?;
        rows.iter().map(deserialize_scheduler).collect()
    }

    pub async fn find_all_enabled(&self) -> Result<Vec<TopicSnapshotScheduler>, DataError> {
        let criteria = Criteria::single(Condition::Expr(Expr::column_equals(
            "enabled",
            Value::Bool(true),
        )));
        let rows = self
            .storage
            .find(&FindRequest::new(self.table.clone()).criteria(criteria))
            .await?;
        rows.iter().map(deserialize_scheduler).collect()
    }

    pub async fn find_page_by_topic_and_frequency(
        &self,
        criteria: &TopicSnapshotSchedulerCriteria,
    ) -> Result<Page<TopicSnapshotScheduler>, DataError> {
        let mut conditions = Vec::new();
        if let Some(topic_id) = &criteria.topic_id
            && !topic_id.is_blank()
        {
            conditions.push(Condition::Expr(Expr::column_equals(
                "topic_id",
                Value::String(topic_id.to_string()),
            )));
        }
        if let Some(frequencies) = &criteria.frequency
            && !frequencies.is_empty()
        {
            if frequencies.len() == 1 {
                conditions.push(Condition::Expr(Expr::column_equals(
                    "frequency",
                    frequency_value(frequencies[0]),
                )));
            } else {
                let values = frequencies
                    .iter()
                    .map(|frequency| frequency_value(*frequency))
                    .collect::<Vec<_>>();
                conditions.push(Condition::Expr(Expr::column_in("frequency", values)));
            }
        }
        if let Some(tenant_id) = &criteria.tenant_id
            && !tenant_id.is_blank()
        {
            conditions.push(Condition::Expr(Expr::column_equals(
                "tenant_id",
                Value::String(tenant_id.to_string()),
            )));
        }
        let pageable = criteria.pageable();
        let page = self
            .storage
            .page(&PageRequest::new(
                FindRequest::new(self.table.clone()).criteria(Criteria::new(conditions)),
                pageable,
            ))
            .await?;
        let data = page
            .data
            .iter()
            .map(deserialize_scheduler)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Page {
            data,
            page_number: page.page_number,
            page_size: page.page_size,
            item_count: page.item_count,
            page_count: page.page_count,
        })
    }
}

pub struct TopicSnapshotJobLockService {
    storage: Arc<dyn Storage>,
    table: TableRef,
}

impl TopicSnapshotJobLockService {
    pub fn new(storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            table: TableRef::new("topic_snapshot_job_locks"),
        }
    }

    pub fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
    }

    pub async fn create(
        &self,
        lock: &mut TopicSnapshotJobLock,
        ctx: &DataContext,
    ) -> Result<TopicSnapshotJobLock, DataError> {
        if lock.process_date.is_none() {
            return Err(DataError::invalid_data("snapshot process date is required"));
        }
        if lock.scheduler_id.is_blank() {
            return Err(DataError::invalid_data("snapshot scheduler id is required"));
        }
        if lock.lock_id.is_blank() {
            lock.lock_id = TopicSnapshotJobLockId::new(ctx.ids.next_id().await?.to_string());
        }
        lock.tenant_id = ctx.tenant_id().clone();
        lock.created_at = Some(ctx.clock.now());
        let row = serialize_job_lock(lock);
        self.storage.insert(&self.table, &row).await?;
        Ok(lock.clone())
    }

    pub async fn update(
        &self,
        lock: &mut TopicSnapshotJobLock,
        ctx: &DataContext,
    ) -> Result<TopicSnapshotJobLock, DataError> {
        if lock.lock_id.is_blank() {
            return Err(DataError::invalid_data("snapshot lock id is required"));
        }
        let mut values = serialize_job_lock(lock);
        values.shift_remove("lock_id");
        let criteria = Criteria::single(Condition::Expr(Expr::column_equals(
            "lock_id",
            Value::String(lock.lock_id.to_string()),
        )));
        let updated = self
            .storage
            .update(&UpdateRequest::new(self.table.clone(), criteria, values))
            .await?;
        if updated == 0 {
            return Err(DataError::NotFound {
                entity: format!("snapshot_job_lock[{}]", lock.lock_id),
            });
        }
        let _ = ctx;
        Ok(lock.clone())
    }

    pub async fn find_by_id(
        &self,
        lock_id: &TopicSnapshotJobLockId,
    ) -> Result<Option<TopicSnapshotJobLock>, DataError> {
        let request =
            FindRequest::new(self.table.clone()).criteria(Criteria::single(Condition::Expr(
                Expr::column_equals("lock_id", Value::String(lock_id.to_string())),
            )));
        let row = self.storage.find_one(&request).await?;
        row.map(|row| deserialize_job_lock(&row)).transpose()
    }

    pub async fn find_by_scheduler_and_process_date(
        &self,
        scheduler_id: &TopicSnapshotSchedulerId,
        frequency: TopicSnapshotFrequency,
        process_date: chrono::NaiveDate,
    ) -> Result<Option<TopicSnapshotJobLock>, DataError> {
        let criteria = Criteria::new(vec![
            Condition::Expr(Expr::column_equals(
                "scheduler_id",
                Value::String(scheduler_id.to_string()),
            )),
            Condition::Expr(Expr::column_equals("frequency", frequency_value(frequency))),
            Condition::Expr(Expr::column_equals(
                "process_date",
                Value::Date(process_date),
            )),
        ]);
        let row = self
            .storage
            .find_one(&FindRequest::new(self.table.clone()).criteria(criteria))
            .await?;
        row.map(|row| deserialize_job_lock(&row)).transpose()
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frequency_and_lock_status_values_cover_all_variants() {
        assert_eq!(
            frequency_value(TopicSnapshotFrequency::Daily),
            Value::String("daily".into())
        );
        assert_eq!(
            frequency_value(TopicSnapshotFrequency::Weekly),
            Value::String("weekly".into())
        );
        assert_eq!(
            frequency_value(TopicSnapshotFrequency::Monthly),
            Value::String("monthly".into())
        );
        assert_eq!(
            lock_status_value(TopicSnapshotJobLockStatus::Ready),
            Value::String("ready".into())
        );
        assert_eq!(
            lock_status_value(TopicSnapshotJobLockStatus::Fail),
            Value::String("fail".into())
        );
        assert_eq!(
            lock_status_value(TopicSnapshotJobLockStatus::Success),
            Value::String("success".into())
        );
    }

    #[test]
    fn serialize_scheduler_and_lock_cover_filter_and_optional_fields() {
        let scheduler = TopicSnapshotScheduler {
            frequency: TopicSnapshotFrequency::Monthly,
            filter: Some(ng_model::ParameterJoint::default()),
            ..TopicSnapshotScheduler::default()
        };
        let row = serialize_scheduler(&scheduler);
        assert_eq!(row.get("frequency"), Some(&Value::String("monthly".into())));
        assert!(row.get("filter").and_then(Value::as_object).is_some());
        let no_filter = serialize_scheduler(&TopicSnapshotScheduler::default());
        assert_eq!(no_filter.get("filter"), Some(&Value::Null));

        let lock = TopicSnapshotJobLock {
            frequency: TopicSnapshotFrequency::Daily,
            status: TopicSnapshotJobLockStatus::Success,
            ..TopicSnapshotJobLock::default()
        };
        let row = serialize_job_lock(&lock);
        assert_eq!(row.get("frequency"), Some(&Value::String("daily".into())));
        assert_eq!(row.get("status"), Some(&Value::String("success".into())));
    }

    #[test]
    fn parse_enum_reports_invalid_enum_text() {
        let error = parse_enum::<TopicSnapshotFrequency>(
            "hourly".to_string(),
            "invalid snapshot frequency",
        )
        .unwrap_err();
        assert!(error.to_string().contains("invalid snapshot frequency"));
        let error = parse_enum::<TopicSnapshotJobLockStatus>(
            "unknown".to_string(),
            "invalid snapshot status",
        )
        .unwrap_err();
        assert!(error.to_string().contains("invalid snapshot status"));
    }
}
