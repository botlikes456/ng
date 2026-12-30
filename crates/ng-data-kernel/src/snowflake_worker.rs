use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::config::{SnowflakeIdConfig, WorkerSlotConfig};
use ng_model::{Row, Value};
use ng_storage::criteria::{CriteriaOp, Joint};
use ng_storage::{
    ColumnSpec, ColumnType, Condition, Criteria, Expr, FindRequest, Literal, RowLock, SortKey,
    Storage, TableRef, TableSpec, UpdateRequest,
};

use super::error::DataError;
use super::internal_id::{
    IdGenerator, MAX_SEQUENCE, MillisTimeSource, SystemMillisTimeSource, datetime_from_millis,
    pack_id, run_with_retry,
};
use super::snowflake_prefetch::verify_watermark;

pub const DEFAULT_WORKER_TABLE: &str = "snowflake_workers";
const MIN_WORKER_ROW_BEAT_MS: i64 = 0;

pub fn worker_table_spec() -> TableSpec {
    TableSpec::new(
        TableRef::new(DEFAULT_WORKER_TABLE),
        vec![
            ColumnSpec::new("worker_id", ColumnType::SmallInt).not_null(),
            ColumnSpec::new("enabled", ColumnType::SmallInt).not_null(),
            ColumnSpec::new("last_beat_at", ColumnType::DateTime).not_null(),
            ColumnSpec::new("owner_token", ColumnType::VarChar { length: Some(64) }),
        ],
    )
    .primary_key(vec!["worker_id".to_string()])
}

fn worker_table_ref(config: &WorkerSlotConfig) -> TableRef {
    TableRef::new(config.worker_table.clone()).with_namespace(
        config
            .worker_table_schema
            .clone()
            .filter(|schema| !schema.trim().is_empty()),
    )
}

fn new_owner_token() -> String {
    format!("{:032x}", rand::random::<u128>())
}

struct WorkerSlotInner {
    storage: Arc<dyn Storage>,
    config: SnowflakeIdConfig,
    source: Box<dyn MillisTimeSource>,
    table: TableRef,
    state: tokio::sync::Mutex<WorkerState>,
    heartbeat: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

struct WorkerState {
    watermark_checked: bool,
    worker_id: Option<i64>,
    owner_token: Option<String>,
    local_last_beat_ms: i64,
    last_timestamp_ms: i64,
    sequence: i64,
}

impl Default for WorkerState {
    fn default() -> Self {
        Self {
            watermark_checked: false,
            worker_id: None,
            owner_token: None,
            local_last_beat_ms: 0,
            last_timestamp_ms: -1,
            sequence: 0,
        }
    }
}

#[derive(Clone)]
pub struct WorkerSlotGenerator {
    inner: Arc<WorkerSlotInner>,
}

impl WorkerSlotGenerator {
    pub fn new(storage: Arc<dyn Storage>, config: SnowflakeIdConfig) -> Result<Self, DataError> {
        Self::with_source(storage, config, Box::new(SystemMillisTimeSource))
    }

    pub fn with_source(
        storage: Arc<dyn Storage>,
        config: SnowflakeIdConfig,
        source: Box<dyn MillisTimeSource>,
    ) -> Result<Self, DataError> {
        config.validate()?;
        let table = worker_table_ref(&config.worker_slot);
        Ok(Self {
            inner: Arc::new(WorkerSlotInner {
                storage,
                config,
                source,
                table,
                state: tokio::sync::Mutex::new(WorkerState::default()),
                heartbeat: tokio::sync::Mutex::new(None),
            }),
        })
    }

    pub async fn current_worker_id(&self) -> Option<i64> {
        self.inner.state.lock().await.worker_id
    }

    pub async fn start(&self) -> Result<(), DataError> {
        {
            let mut state = self.inner.state.lock().await;
            self.ensure_ready(&mut state).await?;
        }
        self.maybe_start_heartbeat().await;
        Ok(())
    }

    pub async fn shutdown(&self) -> Result<(), DataError> {
        let handle = {
            let mut heartbeat = self.inner.heartbeat.lock().await;
            heartbeat.take()
        };
        if let Some(handle) = handle {
            handle.abort();
        }

        let mut state = self.inner.state.lock().await;
        let result = match (state.worker_id, state.owner_token.clone()) {
            (Some(worker_id), Some(owner_token)) => {
                self.release_worker(worker_id, &owner_token).await
            }
            _ => Ok(()),
        };
        if state.worker_id.is_some() {
            self.remove_release_file();
        }
        state.worker_id = None;
        state.owner_token = None;
        state.last_timestamp_ms = -1;
        state.sequence = 0;
        result
    }

    async fn maybe_start_heartbeat(&self) {
        if !self.inner.config.worker_slot.background_heartbeat_enabled {
            return;
        }
        let mut heartbeat = self.inner.heartbeat.lock().await;
        if heartbeat.is_some() {
            return;
        }
        let interval_ms = self.inner.config.worker_slot.heartbeat_interval_ms;
        let weak = Arc::downgrade(&self.inner);
        let handle = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(interval_ms)).await;
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                inner.heartbeat_once().await;
            }
        });
        *heartbeat = Some(handle);
    }

    async fn ensure_ready(&self, state: &mut WorkerState) -> Result<(), DataError> {
        if !state.watermark_checked {
            if self.inner.config.switch_watermark_enabled {
                let now_ms = self.inner.source.now_millis();
                verify_watermark(&self.inner.storage, &self.inner.config.prefetch, now_ms).await?;
            }
            state.watermark_checked = true;
        }

        let (worker_id, owner_token) = match (state.worker_id, state.owner_token.clone()) {
            (Some(worker_id), Some(owner_token)) => (worker_id, owner_token),
            _ => return self.claim_worker(state).await,
        };

        let now_ms = self.inner.source.now_millis();
        let elapsed = now_ms.saturating_sub(state.local_last_beat_ms);
        if elapsed >= self.inner.config.worker_slot.renew_threshold_ms as i64 {
            match self
                .inner
                .renew_worker(worker_id, &owner_token, now_ms)
                .await
            {
                Ok(true) => {
                    state.local_last_beat_ms = now_ms;
                }
                Ok(false) => {
                    tracing::warn!(message = "snowflake worker slot was reclaimed; acquiring a new slot", worker_id);
                    reset_worker_state(state);
                    self.claim_worker(state).await?;
                }
                Err(error) => {
                    tracing::warn!(message = "snowflake worker renewal failed; reclaiming before emitting", %error, worker_id);
                    reset_worker_state(state);
                    self.claim_worker(state).await?;
                }
            }
        }
        Ok(())
    }

    async fn claim_worker(&self, state: &mut WorkerState) -> Result<(), DataError> {
        let worker_config = self.inner.config.worker_slot.clone();
        let owner_token = new_owner_token();
        let (worker_id, claimed_at_ms) = run_with_retry(
            worker_config.claim_retry_limit,
            worker_config.claim_retry_base_backoff_ms,
            worker_config.claim_retry_max_backoff_ms,
            worker_config.claim_retry_jitter_ratio,
            || async { self.claim_once(&owner_token).await },
        )
        .await?;
        state.worker_id = Some(worker_id);
        state.owner_token = Some(owner_token.clone());
        state.local_last_beat_ms = claimed_at_ms;
        state.last_timestamp_ms = -1;
        state.sequence = 0;
        self.write_release_file(worker_id, &owner_token);
        Ok(())
    }

    async fn claim_once(&self, owner_token: &str) -> Result<(i64, i64), DataError> {
        let worker_config = &self.inner.config.worker_slot;
        let now_ms = self.inner.source.now_millis();
        let stale_before_ms = now_ms.saturating_sub(
            worker_config
                .heartbeat_interval_ms
                .saturating_add(worker_config.heartbeat_tolerance_ms) as i64,
        );
        let mut session = self.inner.storage.begin().await?;
        let result = async {
            let criteria = Criteria::single(Condition::Joint(Joint::or(vec![
                Condition::Expr(Expr::column_equals("enabled", Value::Int(0))),
                Condition::Expr(Expr {
                    left: Literal::column("last_beat_at"),
                    op: CriteriaOp::Lt,
                    right: Some(Literal::Value(Value::DateTime(datetime_from_millis(
                        stale_before_ms,
                    )))),
                }),
            ])));
            let request = FindRequest::new(self.inner.table.clone())
                .criteria(criteria)
                .sort(vec![SortKey::asc("worker_id")])
                .limit(1)
                .lock(RowLock::ForUpdateSkipLocked);
            let row = session.find_one(&request).await?;
            let row = row.ok_or_else(|| {
                DataError::id_generation(
                    "no available snowflake worker slot; all worker slots are held or table is not seeded",
                )
            })?;
            let worker_id = row
                .get("worker_id")
                .and_then(Value::as_i64)
                .ok_or_else(|| DataError::id_generation("worker row has no worker_id"))?;
            let mut values = Row::new();
            values.insert("enabled".to_string(), Value::Int(1));
            values.insert(
                "last_beat_at".to_string(),
                Value::DateTime(datetime_from_millis(now_ms)),
            );
            values.insert(
                "owner_token".to_string(),
                Value::String(owner_token.to_string()),
            );
            let update_criteria = Criteria::single(Condition::Expr(Expr::column_equals(
                "worker_id",
                Value::Int(worker_id),
            )));
            let updated = session
                .update(&UpdateRequest::new(
                    self.inner.table.clone(),
                    update_criteria,
                    values,
                ))
                .await?;
            if updated != 1 {
                return Err(DataError::id_generation(format!(
                    "failed to claim snowflake worker slot[{worker_id}]"
                )));
            }
            Ok((worker_id, now_ms))
        }
        .await;
        match result {
            Ok(claimed) => {
                session.commit().await?;
                Ok(claimed)
            }
            Err(error) => {
                let _ = session.rollback().await;
                Err(error)
            }
        }
    }

    async fn release_worker(&self, worker_id: i64, owner_token: &str) -> Result<(), DataError> {
        let mut values = Row::new();
        values.insert("enabled".to_string(), Value::Int(0));
        values.insert(
            "last_beat_at".to_string(),
            Value::DateTime(datetime_from_millis(MIN_WORKER_ROW_BEAT_MS)),
        );
        values.insert("owner_token".to_string(), Value::Null);
        let criteria = Criteria::new(vec![
            Condition::Expr(Expr::column_equals("worker_id", Value::Int(worker_id))),
            Condition::Expr(Expr::column_equals(
                "owner_token",
                Value::String(owner_token.to_string()),
            )),
        ]);
        let _ = self
            .inner
            .storage
            .update(&UpdateRequest::new(
                self.inner.table.clone(),
                criteria,
                values,
            ))
            .await?;
        Ok(())
    }

    fn generate_id(&self, state: &mut WorkerState) -> Result<i64, DataError> {
        let worker_id = state
            .worker_id
            .ok_or(DataError::id_generation("no snowflake worker slot held"))?;
        let mut timestamp = self.inner.source.now_millis();
        if timestamp < state.last_timestamp_ms {
            timestamp = state.last_timestamp_ms;
        }
        if state.last_timestamp_ms == -1 || timestamp != state.last_timestamp_ms {
            state.last_timestamp_ms = timestamp;
            state.sequence = 0;
        } else {
            state.sequence = (state.sequence + 1) & MAX_SEQUENCE;
            if state.sequence == 0 {
                let mut next = self.inner.source.now_millis();
                while next <= state.last_timestamp_ms {
                    next = self.inner.source.now_millis();
                }
                state.last_timestamp_ms = next;
                timestamp = next;
            }
        }
        pack_id(timestamp, worker_id, state.sequence)
    }

    fn write_release_file(&self, worker_id: i64, owner_token: &str) {
        let Some(path) = &self.inner.config.worker_slot.shutdown_release_file else {
            return;
        };
        let content = format!("worker_id={worker_id}\nowner_token={owner_token}\n");
        if let Err(error) = std::fs::write(path, content) {
            tracing::warn!(message = "failed to write snowflake shutdown release file", %error, path);
        }
    }

    fn remove_release_file(&self) {
        let Some(path) = &self.inner.config.worker_slot.shutdown_release_file else {
            return;
        };
        if let Err(error) = std::fs::remove_file(path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(message = "failed to remove snowflake shutdown release file", %error, path);
        }
    }
}

fn reset_worker_state(state: &mut WorkerState) {
    state.worker_id = None;
    state.owner_token = None;
    state.last_timestamp_ms = -1;
    state.sequence = 0;
}

impl WorkerSlotInner {
    async fn renew_worker(
        &self,
        worker_id: i64,
        owner_token: &str,
        now_ms: i64,
    ) -> Result<bool, DataError> {
        let mut values = Row::new();
        values.insert(
            "last_beat_at".to_string(),
            Value::DateTime(datetime_from_millis(now_ms)),
        );
        let criteria = Criteria::new(vec![
            Condition::Expr(Expr::column_equals("worker_id", Value::Int(worker_id))),
            Condition::Expr(Expr::column_equals("enabled", Value::Int(1))),
            Condition::Expr(Expr::column_equals(
                "owner_token",
                Value::String(owner_token.to_string()),
            )),
        ]);
        let updated = self
            .storage
            .update(&UpdateRequest::new(self.table.clone(), criteria, values))
            .await?;
        Ok(updated == 1)
    }

    async fn heartbeat_once(&self) {
        let mut state = self.state.lock().await;
        let (Some(worker_id), Some(owner_token)) = (state.worker_id, state.owner_token.clone())
        else {
            return;
        };
        let now_ms = self.source.now_millis();
        match self.renew_worker(worker_id, &owner_token, now_ms).await {
            Ok(true) => state.local_last_beat_ms = now_ms,
            Ok(false) => {
                tracing::warn!(message = "snowflake heartbeat lost its worker slot; next_id will re-claim", worker_id);
                reset_worker_state(&mut state);
            }
            Err(error) => {
                tracing::warn!(message = "snowflake heartbeat failed", %error, worker_id);
            }
        }
    }
}

#[async_trait]
impl IdGenerator for WorkerSlotGenerator {
    async fn next_id(&self) -> Result<i64, DataError> {
        let id = {
            let mut state = self.inner.state.lock().await;
            self.ensure_ready(&mut state).await?;
            self.generate_id(&mut state)?
        };
        self.maybe_start_heartbeat().await;
        Ok(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::internal_id::TWEPOCH;

    async fn seeded_worker_storage(owner_token: &str, now_ms: i64) -> Arc<crate::test_support::TestStorage> {
        let storage = Arc::new(crate::test_support::TestStorage::new());
        ng_storage::Storage::apply_schema(
            storage.as_ref(),
            &ng_storage::SchemaChange::create_table(worker_table_spec()),
        )
        .await
        .unwrap();
        let mut row = Row::new();
        row.insert("worker_id".to_string(), Value::Int(0));
        row.insert("enabled".to_string(), Value::Int(0));
        row.insert(
            "last_beat_at".to_string(),
            Value::DateTime(datetime_from_millis(0)),
        );
        row.insert(
            "owner_token".to_string(),
            Value::String(owner_token.to_string()),
        );
        ng_storage::StorageOps::insert(
            storage.as_ref(),
            &TableRef::new(DEFAULT_WORKER_TABLE),
            &row,
        )
        .await
        .unwrap();
        let _ = now_ms;
        storage
    }

    fn worker_config() -> SnowflakeIdConfig {
        let mut config = SnowflakeIdConfig::default();
        config.worker_slot.claim_retry_limit = 0;
        config.worker_slot.background_heartbeat_enabled = false;
        config
    }

    #[tokio::test]
    async fn worker_propagates_claim_and_heartbeat_errors() {
        crate::test_support::enable_tracing();
        for fail_from in 0..3 {
            let storage = seeded_worker_storage("token", 0).await;
            storage.fail_from(Some(fail_from));
            let storage_dyn: Arc<dyn Storage> = storage;
            let generator = WorkerSlotGenerator::with_source(
                storage_dyn,
                worker_config(),
                Box::new(crate::internal_id::FixedMillisTimeSource::new(TWEPOCH + 1_000)),
            )
            .unwrap();
            assert!(generator.start().await.is_err());
        }

        let storage = seeded_worker_storage("token", 0).await;
        let storage_dyn: Arc<dyn Storage> = storage;
        let generator = WorkerSlotGenerator::with_source(
            storage_dyn,
            worker_config(),
            Box::new(crate::internal_id::FixedMillisTimeSource::new(TWEPOCH + 1_000)),
        )
        .unwrap();
        assert!(generator
            .generate_id(&mut WorkerState::default())
            .unwrap_err()
            .to_string()
            .contains("no snowflake worker slot held"));

        // Renewal returns false -> reclaim failure.
        let storage = seeded_worker_storage("stored-token", 0).await;
        storage.fail_from(Some(1));
        let storage_dyn: Arc<dyn Storage> = storage;
        let generator = WorkerSlotGenerator::with_source(
            storage_dyn,
            worker_config(),
            Box::new(crate::internal_id::FixedMillisTimeSource::new(TWEPOCH + 1_000)),
        )
        .unwrap();
        let mut state = WorkerState {
            watermark_checked: true,
            worker_id: Some(0),
            owner_token: Some("wrong-token".to_string()),
            local_last_beat_ms: 0,
            last_timestamp_ms: -1,
            sequence: 0,
        };
        assert!(generator.ensure_ready(&mut state).await.is_err());

        // Renewal returns error -> reclaim failure.
        let storage = seeded_worker_storage("token", 0).await;
        storage.fail_from(Some(0));
        let storage_dyn: Arc<dyn Storage> = storage;
        let generator = WorkerSlotGenerator::with_source(
            storage_dyn,
            worker_config(),
            Box::new(crate::internal_id::FixedMillisTimeSource::new(TWEPOCH + 1_000)),
        )
        .unwrap();
        let mut state = WorkerState {
            watermark_checked: true,
            worker_id: Some(0),
            owner_token: Some("token".to_string()),
            local_last_beat_ms: 0,
            last_timestamp_ms: -1,
            sequence: 0,
        };
        assert!(generator.ensure_ready(&mut state).await.is_err());

        // Heartbeat lost slot and heartbeat error branches.
        let storage = seeded_worker_storage("stored-token", 0).await;
        let storage_dyn: Arc<dyn Storage> = storage;
        let generator = WorkerSlotGenerator::with_source(
            storage_dyn,
            worker_config(),
            Box::new(crate::internal_id::FixedMillisTimeSource::new(TWEPOCH + 1_000)),
        )
        .unwrap();
        *generator.inner.state.lock().await = WorkerState {
            watermark_checked: true,
            worker_id: Some(0),
            owner_token: Some("wrong-token".to_string()),
            local_last_beat_ms: 0,
            last_timestamp_ms: -1,
            sequence: 0,
        };
        generator.inner.heartbeat_once().await;
        assert!(generator.inner.state.lock().await.worker_id.is_none());

        let storage = seeded_worker_storage("token", 0).await;
        storage.fail_from(Some(0));
        let storage_dyn: Arc<dyn Storage> = storage;
        let generator = WorkerSlotGenerator::with_source(
            storage_dyn,
            worker_config(),
            Box::new(crate::internal_id::FixedMillisTimeSource::new(TWEPOCH + 1_000)),
        )
        .unwrap();
        *generator.inner.state.lock().await = WorkerState {
            watermark_checked: true,
            worker_id: Some(0),
            owner_token: Some("token".to_string()),
            local_last_beat_ms: 0,
            last_timestamp_ms: -1,
            sequence: 0,
        };
        generator.inner.heartbeat_once().await;
        assert!(generator.inner.state.lock().await.worker_id.is_some());

        // Release file write/remove failures.
        let dir = std::env::temp_dir();
        let mut config = worker_config();
        config.worker_slot.shutdown_release_file = Some(dir.to_string_lossy().to_string());
        let storage = seeded_worker_storage("token", 0).await;
        let storage_dyn: Arc<dyn Storage> = storage;
        let generator = WorkerSlotGenerator::new(storage_dyn, config).unwrap();
        generator.write_release_file(1, "token");
        generator.remove_release_file();
    }

}
