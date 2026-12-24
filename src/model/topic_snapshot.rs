use chrono::{NaiveDate, NaiveDateTime};
use serde::{Deserialize, Serialize};

use super::ids::{
    PipelineId, TenantId, TopicId, TopicSnapshotJobLockId, TopicSnapshotSchedulerId, UserId,
};
use super::parameter::ParameterJoint;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TopicSnapshotFrequency {
    #[default]
    Daily,
    Weekly,
    Monthly,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TopicSnapshotJobLockStatus {
    #[default]
    Ready,
    Fail,
    Success,
}

fn default_enabled() -> bool {
    true
}

fn default_version() -> i64 {
    1
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicSnapshotScheduler {
    #[serde(default)]
    pub scheduler_id: TopicSnapshotSchedulerId,
    #[serde(default)]
    pub topic_id: TopicId,
    #[serde(default)]
    pub target_topic_name: String,
    #[serde(default)]
    pub target_topic_id: Option<TopicId>,
    #[serde(default)]
    pub pipeline_id: Option<PipelineId>,
    #[serde(default)]
    pub frequency: TopicSnapshotFrequency,
    #[serde(default)]
    pub filter: Option<ParameterJoint>,
    #[serde(default)]
    pub weekday: Option<String>,
    #[serde(default)]
    pub day: Option<String>,
    #[serde(default)]
    pub hour: Option<i64>,
    #[serde(default)]
    pub minute: Option<i64>,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub tenant_id: TenantId,
    #[serde(default)]
    pub created_at: Option<NaiveDateTime>,
    #[serde(default)]
    pub created_by: Option<String>,
    #[serde(default)]
    pub last_modified_at: Option<NaiveDateTime>,
    #[serde(default)]
    pub last_modified_by: Option<String>,
    #[serde(default = "default_version")]
    pub version: i64,
}

impl Default for TopicSnapshotScheduler {
    fn default() -> Self {
        Self {
            scheduler_id: TopicSnapshotSchedulerId::default(),
            topic_id: TopicId::default(),
            target_topic_name: String::new(),
            target_topic_id: None,
            pipeline_id: None,
            frequency: TopicSnapshotFrequency::Daily,
            filter: None,
            weekday: None,
            day: None,
            hour: None,
            minute: None,
            enabled: true,
            tenant_id: TenantId::default(),
            created_at: None,
            created_by: None,
            last_modified_at: None,
            last_modified_by: None,
            version: 1,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicSnapshotSchedulerCriteria {
    #[serde(default)]
    pub topic_id: Option<TopicId>,
    #[serde(default)]
    pub frequency: Option<Vec<TopicSnapshotFrequency>>,
    #[serde(default)]
    pub tenant_id: Option<TenantId>,
    #[serde(default = "default_page_number")]
    pub page_number: u64,
    #[serde(default = "default_page_size")]
    pub page_size: u64,
}

fn default_page_number() -> u64 {
    1
}

fn default_page_size() -> u64 {
    10
}

impl TopicSnapshotSchedulerCriteria {
    pub fn pageable(&self) -> crate::storage::Pageable {
        crate::storage::Pageable::new(
            if self.page_number == 0 {
                1
            } else {
                self.page_number
            },
            if self.page_size == 0 {
                10
            } else {
                self.page_size
            },
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicSnapshotJobLock {
    #[serde(default)]
    pub lock_id: TopicSnapshotJobLockId,
    #[serde(default)]
    pub scheduler_id: TopicSnapshotSchedulerId,
    #[serde(default)]
    pub tenant_id: TenantId,
    #[serde(default)]
    pub frequency: TopicSnapshotFrequency,
    #[serde(default)]
    pub process_date: Option<NaiveDate>,
    #[serde(default)]
    pub row_count: i64,
    #[serde(default)]
    pub status: TopicSnapshotJobLockStatus,
    #[serde(default)]
    pub user_id: Option<UserId>,
    #[serde(default)]
    pub created_at: Option<NaiveDateTime>,
}

impl Default for TopicSnapshotJobLock {
    fn default() -> Self {
        Self {
            lock_id: TopicSnapshotJobLockId::default(),
            scheduler_id: TopicSnapshotSchedulerId::default(),
            tenant_id: TenantId::default(),
            frequency: TopicSnapshotFrequency::Daily,
            process_date: None,
            row_count: 0,
            status: TopicSnapshotJobLockStatus::Ready,
            user_id: None,
            created_at: None,
        }
    }
}
