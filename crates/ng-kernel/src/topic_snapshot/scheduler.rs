use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;
use std::time::Duration;

use chrono::{Datelike, NaiveDate, NaiveDateTime};
use serde::{Deserialize, Serialize};

use super::service::TopicSnapshotSchedulerService;
use crate::error::KernelError;
use ng_model::{
    TopicSnapshotFrequency, TopicSnapshotScheduler, TopicSnapshotSchedulerCriteria,
    TopicSnapshotSchedulerId,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotJob {
    pub scheduler_id: TopicSnapshotSchedulerId,
    pub version: i64,
    pub frequency: TopicSnapshotFrequency,
    pub hour: Option<i64>,
    pub minute: Option<i64>,
    pub weekday: Option<String>,
    pub day: Option<String>,
}

impl SnapshotJob {
    pub fn process_date_for(&self, now: NaiveDateTime) -> NaiveDate {
        previous_process_date(now.date(), self.frequency)
    }
}

pub fn previous_process_date(today: NaiveDate, frequency: TopicSnapshotFrequency) -> NaiveDate {
    match frequency {
        TopicSnapshotFrequency::Daily => today - chrono::Duration::days(1),
        TopicSnapshotFrequency::Weekly => {
            let weekday = today.iso_weekday_number();
            today - chrono::Duration::days((weekday % 7 + 7) as i64)
        }
        TopicSnapshotFrequency::Monthly => {
            let (year, month) = if today.month() == 1 {
                (today.year() - 1, 12)
            } else {
                (today.year(), today.month() - 1)
            };
            NaiveDate::from_ymd_opt(year, month, 1).unwrap_or(today)
        }
    }
}

trait IsoWeekdayNumber {
    fn iso_weekday_number(&self) -> u32;
}

impl IsoWeekdayNumber for NaiveDate {
    fn iso_weekday_number(&self) -> u32 {
        self.weekday().number_from_monday()
    }
}

pub fn create_job(scheduler: &TopicSnapshotScheduler) -> Result<Option<SnapshotJob>, KernelError> {
    if scheduler.scheduler_id.is_blank() {
        return Err(KernelError::runtime("scheduler id is required"));
    }
    if scheduler.topic_id.is_blank() {
        return Ok(None);
    }
    Ok(Some(SnapshotJob {
        scheduler_id: scheduler.scheduler_id.clone(),
        version: scheduler.version,
        frequency: scheduler.frequency,
        hour: scheduler.hour,
        minute: scheduler.minute,
        weekday: scheduler.weekday.clone(),
        day: scheduler.day.clone(),
    }))
}

#[derive(Default)]
pub struct TopicSnapshotJobs {
    jobs: RwLock<HashMap<TopicSnapshotSchedulerId, SnapshotJob>>,
}

impl TopicSnapshotJobs {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn put_job(&self, job: SnapshotJob) {
        self.jobs.write()
            .insert(job.scheduler_id.clone(), job);
    }

    pub fn get_job(&self, scheduler_id: &TopicSnapshotSchedulerId) -> Option<SnapshotJob> {
        self.jobs.read()
            .get(scheduler_id)
            .cloned()
    }

    pub fn remove_job(&self, scheduler_id: &TopicSnapshotSchedulerId) -> Option<SnapshotJob> {
        self.jobs.write()
            .remove(scheduler_id)
    }

    pub fn clear_jobs(&self) {
        self.jobs.write()
            .clear();
    }

    pub fn should_put_job(&self, scheduler_id: &TopicSnapshotSchedulerId, version: i64) -> bool {
        match self.get_job(scheduler_id) {
            None => true,
            Some(existing) => existing.version < version,
        }
    }

    pub fn remove_jobs_but(&self, scheduler_ids: &[TopicSnapshotSchedulerId]) {
        let mut jobs = self.jobs.write();
        jobs.retain(|id, _| scheduler_ids.contains(id));
    }

    pub fn all(&self) -> Vec<SnapshotJob> {
        self.jobs.read()
            .values()
            .cloned()
            .collect()
    }
}

pub struct TopicSnapshotSchedulerRuntime {
    jobs: Arc<TopicSnapshotJobs>,
    service: Arc<TopicSnapshotSchedulerService>,
}

impl TopicSnapshotSchedulerRuntime {
    pub fn new(service: Arc<TopicSnapshotSchedulerService>, jobs: Arc<TopicSnapshotJobs>) -> Self {
        Self { jobs, service }
    }

    pub fn jobs(&self) -> &Arc<TopicSnapshotJobs> {
        &self.jobs
    }

    pub async fn scan(&self) -> Result<Vec<SnapshotJob>, KernelError> {
        let schedulers = self.service.find_all_enabled().await?;
        let active_ids = schedulers
            .iter()
            .map(|scheduler| scheduler.scheduler_id.clone())
            .collect::<Vec<_>>();
        self.jobs.remove_jobs_but(&active_ids);
        let mut registered = Vec::new();
        for scheduler in schedulers {
            if !self
                .jobs
                .should_put_job(&scheduler.scheduler_id, scheduler.version)
            {
                continue;
            }
            if let Some(job) = create_job(&scheduler)? {
                self.jobs.put_job(job.clone());
                registered.push(job);
            }
        }
        Ok(registered)
    }

    pub fn spawn_interval(self: Arc<Self>, interval: Duration) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                ticker.tick().await;
                if let Err(error) = self.scan().await {
                    tracing::error!(%error, "failed to scan topic snapshot schedulers");
                }
            }
        })
    }

    pub async fn register_scheduler(
        &self,
        scheduler: &TopicSnapshotScheduler,
    ) -> Result<Option<SnapshotJob>, KernelError> {
        self.jobs.remove_job(&scheduler.scheduler_id);
        if !scheduler.enabled {
            return Ok(None);
        }
        let Some(job) = create_job(scheduler)? else {
            return Ok(None);
        };
        self.jobs.put_job(job.clone());
        Ok(Some(job))
    }
}


pub fn build_page_criteria(
    topic_id: Option<ng_model::TopicId>,
    frequency: Option<Vec<TopicSnapshotFrequency>>,
    tenant_id: Option<ng_model::TenantId>,
    page_number: u64,
    page_size: u64,
) -> TopicSnapshotSchedulerCriteria {
    TopicSnapshotSchedulerCriteria {
        topic_id,
        frequency,
        tenant_id,
        page_number,
        page_size,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ng_backend::memory::MemoryStorage;
    use std::sync::Arc;

    #[test]
    fn snapshot_job_serde_round_trip_and_validation() {
        let job = SnapshotJob {
            scheduler_id: TopicSnapshotSchedulerId::new("s1"),
            version: 2,
            frequency: TopicSnapshotFrequency::Weekly,
            hour: Some(1),
            minute: Some(2),
            weekday: Some("Monday".into()),
            day: Some("1".into()),
        };
        let encoded = serde_json::to_value(&job).unwrap();
        assert_eq!(encoded["frequency"], "weekly");
        let decoded: SnapshotJob = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, job);
        assert!(serde_json::from_value::<SnapshotJob>(serde_json::json!({
            "schedulerId": "s1",
            "version": "bad",
            "frequency": "weekly"
        }))
        .is_err());
        assert!(serde_json::from_value::<SnapshotJob>(serde_json::json!({
            "schedulerId": "s1",
            "version": 1,
            "frequency": "bad"
        }))
        .is_err());
    }

    #[tokio::test]
    async fn register_scheduler_handles_disabled_blank_and_valid_schedulers() {
        let service = TopicSnapshotSchedulerService::new(Arc::new(MemoryStorage::new()));
        let jobs = Arc::new(TopicSnapshotJobs::new());
        let runtime = TopicSnapshotSchedulerRuntime::new(Arc::new(service), jobs.clone());
        let disabled = TopicSnapshotScheduler {
            enabled: false,
            ..TopicSnapshotScheduler::default()
        };
        assert!(runtime.register_scheduler(&disabled).await.unwrap().is_none());
        let incomplete = TopicSnapshotScheduler {
            scheduler_id: "incomplete".into(),
            enabled: true,
            ..TopicSnapshotScheduler::default()
        };
        assert!(runtime
            .register_scheduler(&incomplete)
            .await
            .unwrap()
            .is_none());
        let valid = TopicSnapshotScheduler {
            scheduler_id: "valid".into(),
            topic_id: "topic-1".into(),
            enabled: true,
            ..TopicSnapshotScheduler::default()
        };
        let job = runtime.register_scheduler(&valid).await.unwrap().unwrap();
        assert_eq!(job.scheduler_id, valid.scheduler_id);
        assert!(jobs.get_job(&valid.scheduler_id).is_some());
    }

    #[test]
    fn snapshot_job_constructs_with_expected_fields() {
        let job = SnapshotJob {
            scheduler_id: TopicSnapshotSchedulerId::new("s1"),
            version: 2,
            frequency: TopicSnapshotFrequency::Weekly,
            hour: Some(1),
            minute: Some(2),
            weekday: Some("Monday".into()),
            day: Some("1".into()),
        };
        assert_eq!(job.frequency, TopicSnapshotFrequency::Weekly);
        assert_eq!(job.hour, Some(1));
    }
}
