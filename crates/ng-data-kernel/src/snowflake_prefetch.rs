use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::config::{PrefetchConfig, SnowflakeIdConfig};
use ng_model::{Row, Value};
use ng_storage::{
    ColumnSpec, ColumnType, Condition, Criteria, Expr, FindRequest, RowLock, Storage, TableRef,
    TableSpec, UpdateRequest,
};

use super::error::DataError;
use super::internal_id::{
    IdGenerator, MillisTimeSource, SystemMillisTimeSource, TWEPOCH, extract_timestamp_ms,
    run_with_retry, utc_day_from_id, utc_day_from_timestamp_ms,
};

pub const DEFAULT_ALLOCATOR_TABLE: &str = "snowflake_id_allocator";

pub fn allocator_table_spec() -> TableSpec {
    TableSpec::new(
        TableRef::new(DEFAULT_ALLOCATOR_TABLE),
        vec![
            ColumnSpec::new("allocator_id", ColumnType::SmallInt).not_null(),
            ColumnSpec::new("last_allocated_id", ColumnType::BigInt).not_null(),
        ],
    )
    .primary_key(vec!["allocator_id".to_string()])
}

pub(crate) fn prefetch_table_ref(config: &PrefetchConfig) -> TableRef {
    TableRef::new(config.allocator_table.clone()).with_namespace(
        config
            .allocator_table_schema
            .clone()
            .filter(|schema| !schema.trim().is_empty()),
    )
}

pub(crate) async fn verify_watermark(
    storage: &Arc<dyn Storage>,
    config: &PrefetchConfig,
    now_ms: i64,
) -> Result<(), DataError> {
    let table = prefetch_table_ref(config);
    let request = FindRequest::new(table.clone()).criteria(Criteria::single(Condition::Expr(
        Expr::column_equals("allocator_id", Value::Int(config.allocator_id)),
    )));
    let row = storage.find_one(&request).await?;
    let row = row.ok_or_else(|| {
        DataError::id_generation(format!(
            "allocator row[{}] not found in table[{}] for watermark check",
            config.allocator_id, table.name
        ))
    })?;
    let last_allocated_id = row
        .get("last_allocated_id")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if last_allocated_id > 0 {
        let watermark_ts = extract_timestamp_ms(last_allocated_id);
        if now_ms <= watermark_ts {
            return Err(DataError::id_generation(format!(
                "current timestamp[{now_ms}] must be strictly greater than snowflake watermark timestamp[{watermark_ts}] before startup"
            )));
        }
    }
    Ok(())
}

struct PrefetchInner {
    storage: Arc<dyn Storage>,
    config: SnowflakeIdConfig,
    source: Box<dyn MillisTimeSource>,
    table: TableRef,
    state: tokio::sync::Mutex<PrefetchState>,
}

#[derive(Default)]
struct PrefetchState {
    started: bool,
    next: i64,
    end: i64,
    last_consumed_id: Option<i64>,
}

pub struct PrefetchIdGenerator {
    inner: Arc<PrefetchInner>,
}

impl PrefetchIdGenerator {
    pub fn new(storage: Arc<dyn Storage>, config: SnowflakeIdConfig) -> Result<Self, DataError> {
        Self::with_source(storage, config, Box::new(SystemMillisTimeSource))
    }

    pub fn with_source(
        storage: Arc<dyn Storage>,
        config: SnowflakeIdConfig,
        source: Box<dyn MillisTimeSource>,
    ) -> Result<Self, DataError> {
        config.validate()?;
        let table = prefetch_table_ref(&config.prefetch);
        Ok(Self {
            inner: Arc::new(PrefetchInner {
                storage,
                config,
                source,
                table,
                state: tokio::sync::Mutex::new(PrefetchState::default()),
            }),
        })
    }

    pub async fn start(&self) -> Result<(), DataError> {
        let mut state = self.inner.state.lock().await;
        self.ensure_started(&mut state).await
    }

    async fn ensure_started(&self, state: &mut PrefetchState) -> Result<(), DataError> {
        if state.started {
            return Ok(());
        }
        let now_ms = self.inner.source.now_millis();
        if self.inner.config.switch_watermark_enabled {
            verify_watermark(&self.inner.storage, &self.inner.config.prefetch, now_ms).await?;
        }
        let (start, end) = self.claim_block(state.last_consumed_id).await?;
        state.next = start;
        state.end = end;
        state.started = true;
        Ok(())
    }

    async fn claim_block(&self, last_consumed_id: Option<i64>) -> Result<(i64, i64), DataError> {
        let prefetch = self.inner.config.prefetch.clone();
        run_with_retry(
            prefetch.claim_retry_limit,
            prefetch.claim_retry_base_backoff_ms,
            prefetch.claim_retry_max_backoff_ms,
            prefetch.claim_retry_jitter_ratio,
            || async {
                let timeout = Duration::from_millis(prefetch.lock_timeout_ms);
                match tokio::time::timeout(timeout, self.claim_block_once(last_consumed_id)).await {
                    Ok(result) => result,
                    Err(_) => Err(DataError::id_generation(format!(
                        "timed out waiting for snowflake allocator row lock after {} ms",
                        prefetch.lock_timeout_ms
                    ))),
                }
            },
        )
        .await
    }

    async fn claim_block_once(
        &self,
        last_consumed_id: Option<i64>,
    ) -> Result<(i64, i64), DataError> {
        let prefetch = &self.inner.config.prefetch;
        let now_ms = self.inner.source.now_millis();
        let delta = now_ms - TWEPOCH;
        if delta < 0 {
            return Err(DataError::id_generation(format!(
                "current timestamp[{now_ms}] is before snowflake epoch[{TWEPOCH}]"
            )));
        }
        let now_base = delta << 22;
        let today = utc_day_from_timestamp_ms(now_ms);
        let block_size = prefetch.block_size;
        let allocator_id = prefetch.allocator_id;
        let mut session = self.inner.storage.begin().await?;

        let result = async {
            let request = FindRequest::new(self.inner.table.clone())
                .criteria(Criteria::single(Condition::Expr(Expr::column_equals(
                    "allocator_id",
                    Value::Int(allocator_id),
                ))))
                .lock(RowLock::ForUpdate);
            let row = session.find_one(&request).await?;
            let row = row.ok_or_else(|| {
                DataError::id_generation(format!(
                    "allocator row[{allocator_id}] not found in table[{}]",
                    self.inner.table.name
                ))
            })?;
            let base_last_id = row
                .get("last_allocated_id")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let base_floor = if base_last_id <= 0 || utc_day_from_id(base_last_id) < today {
                now_base
            } else {
                base_last_id.checked_add(1).ok_or_else(|| {
                    DataError::id_generation("snowflake allocator base id overflow")
                })?
            };
            let local_floor = match last_consumed_id {
                Some(last) if utc_day_from_id(last) >= today => last
                    .checked_add(1)
                    .ok_or(DataError::id_generation("last consumed id overflow"))?,
                _ => now_base,
            };
            let start = base_floor.max(local_floor);
            let end = start
                .checked_add(block_size)
                .ok_or_else(|| DataError::id_generation("snowflake block end overflow"))?;
            let mut values = Row::new();
            values.insert("last_allocated_id".to_string(), Value::Int(end - 1));
            let criteria = Criteria::single(Condition::Expr(Expr::column_equals(
                "allocator_id",
                Value::Int(allocator_id),
            )));
            let updated = session
                .update(&UpdateRequest::new(
                    self.inner.table.clone(),
                    criteria,
                    values,
                ))
                .await?;
            if updated != 1 {
                return Err(DataError::id_generation(format!(
                    "failed to update snowflake allocator row[{allocator_id}]"
                )));
            }
            Ok((start, end))
        }
        .await;

        match result {
            Ok(block) => {
                session.commit().await?;
                Ok(block)
            }
            Err(error) => {
                let _ = session.rollback().await;
                Err(error)
            }
        }
    }
}

#[async_trait]
impl IdGenerator for PrefetchIdGenerator {
    async fn next_id(&self) -> Result<i64, DataError> {
        let mut state = self.inner.state.lock().await;
        self.ensure_started(&mut state).await?;
        if state.next >= state.end {
            let (start, end) = self.claim_block(state.last_consumed_id).await?;
            state.next = start;
            state.end = end;
        }
        let id = state.next;
        state.next += 1;
        state.last_consumed_id = Some(id);
        Ok(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocator_table_spec_and_table_ref_apply_schema_config() {
        let spec = allocator_table_spec();
        assert_eq!(spec.table, TableRef::new(DEFAULT_ALLOCATOR_TABLE));
        assert_eq!(spec.primary_key, vec!["allocator_id".to_string()]);
        assert_eq!(spec.columns.len(), 2);
        assert_eq!(spec.columns[0].name, "allocator_id");
        assert_eq!(spec.columns[1].name, "last_allocated_id");

        let mut config = PrefetchConfig::default();
        assert_eq!(
            prefetch_table_ref(&config),
            TableRef::new(DEFAULT_ALLOCATOR_TABLE)
        );

        config.allocator_table = "custom_allocator".to_string();
        config.allocator_table_schema = Some("   ".to_string());
        assert_eq!(
            prefetch_table_ref(&config),
            TableRef::new("custom_allocator")
        );

        config.allocator_table_schema = Some("public".to_string());
        assert_eq!(
            prefetch_table_ref(&config),
            TableRef::new("custom_allocator").with_namespace(Some("public".to_string()))
        );
    }
    fn prefetch_config() -> SnowflakeIdConfig {
        let mut config = SnowflakeIdConfig::default();
        config.prefetch.claim_retry_limit = 0;
        config
    }

    async fn seeded_storage() -> Arc<crate::test_support::TestStorage> {
        let storage = Arc::new(crate::test_support::TestStorage::new());
        ng_storage::Storage::apply_schema(
            storage.as_ref(),
            &ng_storage::SchemaChange::create_table(allocator_table_spec()),
        )
        .await
        .unwrap();
        let mut row = Row::new();
        row.insert("allocator_id".to_string(), Value::Int(1));
        row.insert("last_allocated_id".to_string(), Value::Int(0));
        ng_storage::StorageOps::insert(
            storage.as_ref(),
            &TableRef::new(DEFAULT_ALLOCATOR_TABLE),
            &row,
        )
        .await
        .unwrap();
        storage
    }

    #[tokio::test]
    async fn prefetch_propagates_watermark_session_update_and_overflow_errors() {
        crate::test_support::enable_tracing();
        let storage = seeded_storage().await;
        let config = prefetch_config();
        let storage_dyn: Arc<dyn Storage> = storage.clone();
        storage.fail_at(Some(0));
        assert!(verify_watermark(&storage_dyn, &config.prefetch, 0).await.is_err());

        for fail_from in 0..3 {
            let storage = seeded_storage().await;
            storage.fail_from(Some(fail_from));
            let storage_dyn: Arc<dyn Storage> = storage.clone();
            let generator = PrefetchIdGenerator::new(storage_dyn, prefetch_config()).unwrap();
            assert!(generator.start().await.is_err());
        }

        let storage = seeded_storage().await;
        let storage_dyn: Arc<dyn Storage> = storage.clone();
        let generator = PrefetchIdGenerator::new(storage_dyn, prefetch_config()).unwrap();
        assert!(generator
            .claim_block_once(Some(i64::MAX))
            .await
            .unwrap_err()
            .to_string()
            .contains("last consumed id overflow"));

        let mut watermark = prefetch_config();
        watermark.switch_watermark_enabled = true;
        let storage = seeded_storage().await;
        storage.fail_from(Some(0));
        let storage_dyn: Arc<dyn Storage> = storage;
        let generator = PrefetchIdGenerator::new(storage_dyn, watermark).unwrap();
        assert!(generator.start().await.is_err());
    }

}
