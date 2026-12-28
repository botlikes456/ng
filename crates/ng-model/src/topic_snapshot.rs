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
    pub fn pageable(&self) -> crate::pager::Pageable {
        crate::pager::Pageable::new(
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn timestamp() -> NaiveDateTime {
        NaiveDate::from_ymd_opt(2026, 1, 2)
            .unwrap()
            .and_hms_opt(3, 4, 5)
            .unwrap()
    }

    #[test]
    fn topic_snapshot_enums_round_trip_and_default() {
        assert_eq!(TopicSnapshotFrequency::default(), TopicSnapshotFrequency::Daily);
        for (value, name) in [
            (TopicSnapshotFrequency::Daily, "daily"),
            (TopicSnapshotFrequency::Weekly, "weekly"),
            (TopicSnapshotFrequency::Monthly, "monthly"),
        ] {
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{name}\""));
            let decoded: TopicSnapshotFrequency = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }
        assert_eq!(TopicSnapshotJobLockStatus::default(), TopicSnapshotJobLockStatus::Ready);
        for (value, name) in [
            (TopicSnapshotJobLockStatus::Ready, "ready"),
            (TopicSnapshotJobLockStatus::Fail, "fail"),
            (TopicSnapshotJobLockStatus::Success, "success"),
        ] {
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{name}\""));
            let decoded: TopicSnapshotJobLockStatus = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }
    }

    #[test]
    fn topic_snapshot_scheduler_defaults_and_round_trip() {
        let default_scheduler = TopicSnapshotScheduler::default();
        assert!(default_scheduler.enabled);
        assert_eq!(default_scheduler.version, 1);
        assert_eq!(default_scheduler.frequency, TopicSnapshotFrequency::Daily);
        let parsed: TopicSnapshotScheduler = serde_json::from_value(json!({})).unwrap();
        assert_eq!(parsed, default_scheduler);

        let scheduler = TopicSnapshotScheduler {
            scheduler_id: TopicSnapshotSchedulerId::new("sch-1"),
            topic_id: TopicId::new("t-1"),
            target_topic_name: "target".to_string(),
            target_topic_id: Some(TopicId::new("t-2")),
            pipeline_id: Some(PipelineId::new("p-1")),
            frequency: TopicSnapshotFrequency::Monthly,
            filter: Some(ParameterJoint::default()),
            weekday: Some("MON".to_string()),
            day: Some("1".to_string()),
            hour: Some(2),
            minute: Some(30),
            enabled: false,
            tenant_id: TenantId::new("tenant-1"),
            created_at: Some(timestamp()),
            created_by: Some("u-1".to_string()),
            last_modified_at: Some(timestamp()),
            last_modified_by: Some("u-2".to_string()),
            version: 5,
        };
        let encoded = serde_json::to_value(&scheduler).unwrap();
        assert_eq!(encoded["schedulerId"], json!("sch-1"));
        assert_eq!(encoded["targetTopicName"], json!("target"));
        assert_eq!(encoded["targetTopicId"], json!("t-2"));
        assert_eq!(encoded["pipelineId"], json!("p-1"));
        assert_eq!(encoded["tenantId"], json!("tenant-1"));
        assert_eq!(encoded["lastModifiedBy"], json!("u-2"));
        assert_eq!(encoded["version"], json!(5));
        let decoded: TopicSnapshotScheduler = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, scheduler);
    }

    #[test]
    fn topic_snapshot_criteria_defaults_paging_and_round_trip() {
        let parsed: TopicSnapshotSchedulerCriteria = serde_json::from_value(json!({})).unwrap();
        assert_eq!(parsed.topic_id, None);
        assert_eq!(parsed.frequency, None);
        assert_eq!(parsed.tenant_id, None);
        assert_eq!(parsed.page_number, 1);
        assert_eq!(parsed.page_size, 10);
        assert_eq!(parsed.pageable(), crate::pager::Pageable::new(1, 10));

        let zero = TopicSnapshotSchedulerCriteria {
            topic_id: None,
            frequency: None,
            tenant_id: None,
            page_number: 0,
            page_size: 0,
        };
        assert_eq!(zero.pageable(), crate::pager::Pageable::new(1, 10));

        let criteria = TopicSnapshotSchedulerCriteria {
            topic_id: Some(TopicId::new("t-1")),
            frequency: Some(vec![
                TopicSnapshotFrequency::Daily,
                TopicSnapshotFrequency::Weekly,
            ]),
            tenant_id: Some(TenantId::new("tenant-1")),
            page_number: 2,
            page_size: 50,
        };
        assert_eq!(criteria.pageable(), crate::pager::Pageable::new(2, 50));
        let encoded = serde_json::to_value(&criteria).unwrap();
        assert_eq!(encoded["topicId"], json!("t-1"));
        assert_eq!(encoded["tenantId"], json!("tenant-1"));
        let decoded: TopicSnapshotSchedulerCriteria = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, criteria);
    }

    #[test]
    fn topic_snapshot_job_lock_defaults_and_round_trip() {
        let default_lock = TopicSnapshotJobLock::default();
        assert_eq!(default_lock.row_count, 0);
        assert_eq!(default_lock.status, TopicSnapshotJobLockStatus::Ready);
        assert_eq!(default_lock.frequency, TopicSnapshotFrequency::Daily);
        let parsed: TopicSnapshotJobLock = serde_json::from_value(json!({})).unwrap();
        assert_eq!(parsed, default_lock);

        let lock = TopicSnapshotJobLock {
            lock_id: TopicSnapshotJobLockId::new("lock-1"),
            scheduler_id: TopicSnapshotSchedulerId::new("sch-1"),
            tenant_id: TenantId::new("tenant-1"),
            frequency: TopicSnapshotFrequency::Weekly,
            process_date: Some(NaiveDate::from_ymd_opt(2026, 1, 2).unwrap()),
            row_count: 10,
            status: TopicSnapshotJobLockStatus::Success,
            user_id: Some(UserId::new("u-1")),
            created_at: Some(timestamp()),
        };
        let encoded = serde_json::to_value(&lock).unwrap();
        assert_eq!(encoded["lockId"], json!("lock-1"));
        assert_eq!(encoded["schedulerId"], json!("sch-1"));
        assert_eq!(encoded["processDate"], json!("2026-01-02"));
        assert_eq!(encoded["rowCount"], json!(10));
        let decoded: TopicSnapshotJobLock = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, lock);
    }
}
