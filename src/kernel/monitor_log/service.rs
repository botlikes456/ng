use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{NaiveDate, NaiveDateTime};
use serde_json::{Value as JsonValue, json};

use crate::data::{
    DataContext, DataError, StorageResolver, TopicDataService, TopicSchema, TopicService,
};
use crate::model::{
    MonitorLogInsightCriteria, MonitorLogStatsCriteria, MonitorLogStatus, Page, PipelineMonitorLog,
    PipelineMonitorLogCriteria, Value,
};
use crate::storage::{Criteria, compute_page, page_offset};

const MONITOR_LOG_TOPIC_NAME: &str = "raw_pipeline_monitor_log";
const TREND_WINDOW_DAYS: i64 = 14;
const TREND_MAX_DAYS: i64 = 62;
const INSIGHT_SAMPLE_DEFAULT: u32 = 1000;
const INSIGHT_SAMPLE_MAX: u32 = 2000;
const SLOW_COUNT_DEFAULT: u32 = 8;
const SLOW_COUNT_MAX: u32 = 20;

pub struct PipelineMonitorLogDataService {
    topics: Arc<TopicService>,
    resolver: Arc<dyn StorageResolver>,
    context: DataContext,
}

struct StoredLog {
    tenant_id: Option<String>,
    log: PipelineMonitorLog,
}

struct LogFilter {
    tenant_id: Option<String>,
    trace_id: Option<String>,
    topic_id: Option<String>,
    pipeline_id: Option<String>,
    status: Option<MonitorLogStatus>,
    start: Option<NaiveDateTime>,
    end: Option<NaiveDateTime>,
}

impl PipelineMonitorLogDataService {
    pub fn new(
        topics: Arc<TopicService>,
        resolver: Arc<dyn StorageResolver>,
        context: DataContext,
    ) -> Self {
        Self {
            topics,
            resolver,
            context,
        }
    }

    async fn monitor_schema(&self) -> Result<Arc<TopicSchema>, DataError> {
        self.topics
            .schema_by_name(MONITOR_LOG_TOPIC_NAME, self.context.tenant_id())
            .await?
            .ok_or_else(|| DataError::NotFound {
                entity: format!("topic[name={MONITOR_LOG_TOPIC_NAME}]"),
            })
    }

    async fn monitor_data_service(&self) -> Result<TopicDataService, DataError> {
        let schema = self.monitor_schema().await?;
        let data_source_id = schema
            .topic()
            .data_source_id
            .as_ref()
            .ok_or_else(|| DataError::invalid_topic("monitor log topic has no data source"))?;
        let resolved = self.resolver.resolve(data_source_id).await?;
        Ok(TopicDataService::new(
            schema,
            resolved,
            self.context.clone(),
        ))
    }

    async fn all_logs(&self) -> Result<Vec<StoredLog>, DataError> {
        let service = self.monitor_data_service().await?;
        let rows = service.find(&Criteria::empty()).await?;
        let mut logs = Vec::new();
        for row in rows {
            let tenant_id = row
                .get("tenant_id_")
                .and_then(Value::as_str)
                .map(str::to_string);
            let insert_time = row.get("insert_time_").and_then(value_as_datetime);
            let Some(data) = row.get("data_").and_then(raw_log_value) else {
                continue;
            };
            let Ok(mut log) = serde_json::from_value::<PipelineMonitorLog>(data.into_json()) else {
                continue;
            };
            if log.start_time.is_none() {
                log.start_time = insert_time;
            }
            logs.push(StoredLog { tenant_id, log });
        }
        Ok(logs)
    }

    pub async fn find_last(
        &self,
        data_id: i64,
        topic_id: &str,
        tenant_id: &str,
    ) -> Result<Option<PipelineMonitorLog>, DataError> {
        let logs = self.all_logs().await?;
        Ok(logs
            .into_iter()
            .filter(|stored| stored.tenant_id.as_deref() == Some(tenant_id))
            .map(|stored| stored.log)
            .filter(|log| {
                log.data_id == Some(data_id)
                    && log.topic_id.as_ref().map(|id| id.as_str()) == Some(topic_id)
            })
            .max_by_key(|log| log.start_time.unwrap_or(NaiveDateTime::MIN)))
    }

    pub async fn page(
        &self,
        criteria: &PipelineMonitorLogCriteria,
    ) -> Result<Page<PipelineMonitorLog>, DataError> {
        let filter = LogFilter {
            tenant_id: criteria.tenant_id.as_ref().map(ToString::to_string),
            trace_id: criteria.trace_id.clone(),
            topic_id: criteria.topic_id.as_ref().map(ToString::to_string),
            pipeline_id: criteria.pipeline_id.as_ref().map(ToString::to_string),
            status: criteria.status,
            start: criteria.start_date.as_deref().and_then(parse_date_bound),
            end: criteria.end_date.as_deref().and_then(parse_date_bound),
        };
        let mut logs = self
            .all_logs()
            .await?
            .into_iter()
            .filter(|stored| filter_matches(stored, &filter))
            .map(|stored| stored.log)
            .collect::<Vec<_>>();
        logs.sort_by(|left, right| {
            right
                .start_time
                .unwrap_or(NaiveDateTime::MIN)
                .cmp(&left.start_time.unwrap_or(NaiveDateTime::MIN))
        });
        let item_count = logs.len() as u64;
        let pageable = criteria.pageable();
        pageable
            .validate()
            .map_err(|error| DataError::invalid_data(error.to_string()))?;
        let (page_number, page_count) =
            compute_page(item_count, pageable.page_size, pageable.page_number);
        let offset = page_offset(pageable.page_size, page_number) as usize;
        let data = logs
            .into_iter()
            .skip(offset)
            .take(pageable.page_size as usize)
            .collect();
        Ok(Page {
            data,
            page_number,
            page_size: pageable.page_size,
            item_count,
            page_count,
        })
    }

    pub async fn find_error_log_with_uid(
        &self,
        uid: &str,
    ) -> Result<PipelineMonitorLog, DataError> {
        self.all_logs()
            .await?
            .into_iter()
            .map(|stored| stored.log)
            .find(|log| log.uid.as_deref() == Some(uid))
            .ok_or_else(|| DataError::NotFound {
                entity: format!("monitor_log[uid={uid}]"),
            })
    }

    pub async fn stats(&self, criteria: &MonitorLogStatsCriteria) -> Result<JsonValue, DataError> {
        let tenant_id = criteria
            .tenant_id
            .as_ref()
            .unwrap_or_else(|| self.context.tenant_id());
        let logs = self
            .all_logs()
            .await?
            .into_iter()
            .filter(|stored| {
                let filter = LogFilter {
                    tenant_id: Some(tenant_id.to_string()),
                    trace_id: None,
                    topic_id: criteria.topic_id.as_ref().map(ToString::to_string),
                    pipeline_id: criteria.pipeline_id.as_ref().map(ToString::to_string),
                    status: None,
                    start: criteria.start_date.as_deref().and_then(parse_date_bound),
                    end: criteria.end_date.as_deref().and_then(parse_date_bound),
                };
                filter_matches(stored, &filter)
            })
            .map(|stored| stored.log)
            .collect::<Vec<_>>();
        let sample_size = criteria.sample_size.unwrap_or(200).clamp(1, 500) as usize;
        let mut sorted_logs = logs.clone();
        sorted_logs.sort_by(|left, right| {
            right
                .start_time
                .unwrap_or(NaiveDateTime::MIN)
                .cmp(&left.start_time.unwrap_or(NaiveDateTime::MIN))
        });
        let sample = sorted_logs
            .into_iter()
            .take(sample_size)
            .collect::<Vec<_>>();
        Ok(stats_json(&logs, &sample))
    }

    pub async fn insight(
        &self,
        criteria: &MonitorLogInsightCriteria,
    ) -> Result<JsonValue, DataError> {
        let tenant_id = criteria
            .tenant_id
            .as_ref()
            .unwrap_or_else(|| self.context.tenant_id());
        let logs = self
            .all_logs()
            .await?
            .into_iter()
            .filter(|stored| {
                let filter = LogFilter {
                    tenant_id: Some(tenant_id.to_string()),
                    trace_id: None,
                    topic_id: criteria.topic_id.as_ref().map(ToString::to_string),
                    pipeline_id: criteria.pipeline_id.as_ref().map(ToString::to_string),
                    status: None,
                    start: criteria.start_date.as_deref().and_then(parse_date_bound),
                    end: criteria.end_date.as_deref().and_then(parse_date_bound),
                };
                filter_matches(stored, &filter)
            })
            .map(|stored| stored.log)
            .collect::<Vec<_>>();
        let sample_size = criteria
            .sample_size
            .unwrap_or(INSIGHT_SAMPLE_DEFAULT)
            .clamp(1, INSIGHT_SAMPLE_MAX) as usize;
        let mut sorted_logs = logs.clone();
        sorted_logs.sort_by(|left, right| {
            right
                .start_time
                .unwrap_or(NaiveDateTime::MIN)
                .cmp(&left.start_time.unwrap_or(NaiveDateTime::MIN))
        });
        let sample = sorted_logs
            .into_iter()
            .take(sample_size)
            .collect::<Vec<_>>();
        let mut value = stats_json(&logs, &sample);
        let today = self.context.clock.now().date();
        let (start_day, end_day) = insight_window(
            criteria.start_date.as_deref(),
            criteria.end_date.as_deref(),
            today,
        );
        let trend = build_trend_buckets(start_day, end_day, &sample);
        let slow_count = criteria
            .slow_count
            .unwrap_or(SLOW_COUNT_DEFAULT)
            .clamp(1, SLOW_COUNT_MAX) as usize;
        let slow = build_slow_pipelines(&sample, slow_count);
        value["trend"] = trend;
        value["slowPipelines"] = slow;
        Ok(value)
    }
}

fn value_as_datetime(value: &Value) -> Option<NaiveDateTime> {
    match value {
        Value::DateTime(value) => Some(*value),
        _ => None,
    }
}

fn raw_log_value(value: &Value) -> Option<Value> {
    match value {
        Value::Object(_) => Some(value.clone()),
        Value::String(text) => serde_json::from_str::<JsonValue>(text)
            .ok()
            .map(Value::from_json),
        _ => None,
    }
}

fn parse_date_bound(value: &str) -> Option<NaiveDateTime> {
    crate::data::date_time::parse_datetime_string(value)
}

fn filter_matches(stored: &StoredLog, filter: &LogFilter) -> bool {
    if let Some(tenant_id) = &filter.tenant_id
        && stored.tenant_id.as_deref() != Some(tenant_id.as_str())
    {
        return false;
    }
    let log = &stored.log;
    if let Some(trace_id) = &filter.trace_id
        && log.trace_id.as_deref() != Some(trace_id.as_str())
    {
        return false;
    }
    if let Some(topic_id) = &filter.topic_id
        && log.topic_id.as_ref().map(|id| id.as_str()) != Some(topic_id.as_str())
    {
        return false;
    }
    if let Some(pipeline_id) = &filter.pipeline_id
        && log.pipeline_id.as_ref().map(|id| id.as_str()) != Some(pipeline_id.as_str())
    {
        return false;
    }
    if let Some(status) = filter.status
        && log.status != Some(status)
    {
        return false;
    }
    let timestamp = log.start_time.unwrap_or(NaiveDateTime::MIN);
    if let Some(start) = filter.start
        && timestamp < start
    {
        return false;
    }
    if let Some(end) = filter.end
        && timestamp > end
    {
        return false;
    }
    true
}

fn percentile(sorted: &[i64], pct: f64) -> i64 {
    if sorted.is_empty() {
        return 0;
    }
    let index = ((pct / 100.0 * sorted.len() as f64).ceil() as usize)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    sorted[index]
}

fn stats_json(all: &[PipelineMonitorLog], sample: &[PipelineMonitorLog]) -> JsonValue {
    let total = all.len() as u64;
    let done = all
        .iter()
        .filter(|log| log.status == Some(MonitorLogStatus::Done))
        .count() as u64;
    let error = all
        .iter()
        .filter(|log| log.status == Some(MonitorLogStatus::Error))
        .count() as u64;
    let ignored = all
        .iter()
        .filter(|log| log.status == Some(MonitorLogStatus::Ignored))
        .count() as u64;
    let mut durations = sample
        .iter()
        .map(|log| log.spent_in_mills)
        .filter(|value| *value > 0)
        .collect::<Vec<_>>();
    durations.sort_unstable();
    let average_duration = if durations.is_empty() {
        0
    } else {
        (durations.iter().sum::<i64>() as f64 / durations.len() as f64).round_ties_even() as i64
    };
    let mut insert_count = 0i64;
    let mut update_count = 0i64;
    let mut delete_count = 0i64;
    for log in sample {
        for stage in log.stages.as_deref().unwrap_or_default() {
            for unit in stage.units.as_deref().unwrap_or_default() {
                for action in &unit.actions {
                    insert_count += action.insert_count;
                    update_count += action.update_count;
                    delete_count += action.delete_count;
                }
            }
        }
    }
    json!({
        "total": total,
        "byStatus": {
            "DONE": done,
            "ERROR": error,
            "IGNORED": ignored
        },
        "avgDurationMs": average_duration,
        "p95DurationMs": percentile(&durations, 95.0),
        "insertCount": insert_count,
        "updateCount": update_count,
        "deleteCount": delete_count,
        "sampleSize": sample.len()
    })
}

fn as_day(value: Option<NaiveDateTime>) -> Option<NaiveDate> {
    value.map(|value| value.date())
}

fn parse_day(value: &str) -> Option<NaiveDate> {
    parse_date_bound(value).map(|value| value.date())
}

fn insight_window(
    start_date: Option<&str>,
    end_date: Option<&str>,
    today: NaiveDate,
) -> (NaiveDate, NaiveDate) {
    let end_day = end_date.and_then(parse_day).unwrap_or(today);
    let mut start_day = start_date
        .and_then(parse_day)
        .unwrap_or_else(|| end_day - chrono::Duration::days(TREND_WINDOW_DAYS - 1));
    if (end_day - start_day).num_days() >= TREND_MAX_DAYS {
        start_day = end_day - chrono::Duration::days(TREND_MAX_DAYS - 1);
    }
    (start_day, end_day)
}

fn build_trend_buckets(
    start_day: NaiveDate,
    end_day: NaiveDate,
    logs: &[PipelineMonitorLog],
) -> JsonValue {
    let mut buckets: BTreeMap<NaiveDate, (u64, u64, u64)> = BTreeMap::new();
    let mut day = start_day;
    while day <= end_day {
        buckets.insert(day, (0, 0, 0));
        day += chrono::Duration::days(1);
    }
    for log in logs {
        let Some(day) = as_day(log.start_time) else {
            continue;
        };
        let Some(bucket) = buckets.get_mut(&day) else {
            continue;
        };
        bucket.0 += 1;
        match log.status {
            Some(MonitorLogStatus::Done) => bucket.1 += 1,
            Some(MonitorLogStatus::Error) => bucket.2 += 1,
            _ => {}
        }
    }
    JsonValue::Array(
        buckets
            .into_iter()
            .map(|(day, (total, done, error))| {
                json!({
                    "date": day.format("%Y-%m-%d").to_string(),
                    "total": total,
                    "done": done,
                    "error": error
                })
            })
            .collect(),
    )
}

fn build_slow_pipelines(logs: &[PipelineMonitorLog], slow_count: usize) -> JsonValue {
    let mut groups: BTreeMap<String, (u64, u64, Vec<i64>)> = BTreeMap::new();
    for log in logs {
        let Some(pipeline_id) = log.pipeline_id.as_ref().map(ToString::to_string) else {
            continue;
        };
        if pipeline_id.trim().is_empty() {
            continue;
        }
        let group = groups.entry(pipeline_id).or_insert((0, 0, Vec::new()));
        group.0 += 1;
        if log.status == Some(MonitorLogStatus::Error) {
            group.1 += 1;
        }
        if log.spent_in_mills > 0 {
            group.2.push(log.spent_in_mills);
        }
    }
    let mut slow = groups
        .into_iter()
        .filter(|(_, (_, _, durations))| !durations.is_empty())
        .map(|(pipeline_id, (runs, errors, durations))| {
            let avg = (durations.iter().sum::<i64>() as f64 / durations.len() as f64)
                .round_ties_even() as i64;
            let max = *durations.iter().max().unwrap_or(&0);
            (pipeline_id, runs, errors, avg, max)
        })
        .collect::<Vec<_>>();
    slow.sort_by(|left, right| {
        (right.3, right.4)
            .cmp(&(left.3, left.4))
            .then_with(|| left.0.cmp(&right.0))
    });
    JsonValue::Array(
        slow.into_iter()
            .take(slow_count)
            .map(|(pipeline_id, runs, errors, avg, max)| {
                json!({
                    "pipelineId": pipeline_id,
                    "runs": runs,
                    "errors": errors,
                    "avgDurationMs": avg,
                    "maxDurationMs": max
                })
            })
            .collect(),
    )
}
