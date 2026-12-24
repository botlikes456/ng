use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

use ng::backend::memory::MemoryStorage;
use ng::config::{
    AppConfig, PrefetchConfig, SnowflakeGenerationMode, SnowflakeIdConfig, WorkerSlotConfig,
};
use ng::data::internal_id::{
    FixedMillisTimeSource, IdGenerator, MAX_WORKER_ID, MillisTimeSource, SequenceIdGenerator,
    SnowflakeIdGenerator, TWEPOCH, datetime_from_millis, extract_sequence, extract_timestamp_ms,
    extract_worker_id, pack_id, utc_day_from_id, utc_day_from_timestamp_ms,
};
use ng::data::snowflake_prefetch::{PrefetchIdGenerator, allocator_table_spec};
use ng::data::snowflake_worker::{WorkerSlotGenerator, worker_table_spec};
use ng::model::{Row, Value};
use ng::storage::{Condition, Criteria, Expr, SchemaChange, Storage, StorageOps, TableRef};

struct TestSource(Arc<AtomicI64>);

impl MillisTimeSource for TestSource {
    fn now_millis(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

struct OverflowSource {
    now: Arc<AtomicI64>,
    calls: AtomicUsize,
    advance_after: usize,
}

impl MillisTimeSource for OverflowSource {
    fn now_millis(&self) -> i64 {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call >= self.advance_after {
            let next = self.now.load(Ordering::SeqCst) + 1;
            self.now.store(next, Ordering::SeqCst);
        }
        self.now.load(Ordering::SeqCst)
    }
}

fn source(now: Arc<AtomicI64>) -> Box<dyn MillisTimeSource> {
    Box::new(TestSource(now))
}

fn worker_config() -> SnowflakeIdConfig {
    let mut config = SnowflakeIdConfig {
        generation_mode: SnowflakeGenerationMode::WorkerSlot,
        ..Default::default()
    };
    config.worker_slot.background_heartbeat_enabled = false;
    config.worker_slot.claim_retry_limit = 0;
    config
}

fn prefetch_config(block_size: i64) -> SnowflakeIdConfig {
    let mut config = SnowflakeIdConfig {
        generation_mode: SnowflakeGenerationMode::Prefetch,
        ..Default::default()
    };
    config.prefetch.block_size = block_size;
    config.prefetch.claim_retry_limit = 0;
    config
}

async fn empty_worker_storage() -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    storage
        .apply_schema(&SchemaChange::create_table(worker_table_spec()))
        .await
        .unwrap();
    storage
}

fn worker_row(worker_id: i64, enabled: i64, last_beat_ms: i64, owner: Option<&str>) -> Row {
    let mut row = Row::new();
    row.insert("worker_id".to_string(), Value::Int(worker_id));
    row.insert("enabled".to_string(), Value::Int(enabled));
    row.insert(
        "last_beat_at".to_string(),
        Value::DateTime(datetime_from_millis(last_beat_ms)),
    );
    row.insert(
        "owner_token".to_string(),
        owner
            .map(|value| Value::String(value.to_string()))
            .unwrap_or(Value::Null),
    );
    row
}

async fn seeded_worker_storage() -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    let rows = (0..=MAX_WORKER_ID)
        .map(|worker_id| worker_row(worker_id, 0, 0, None))
        .collect::<Vec<_>>();
    storage
        .insert_many(&TableRef::new("snowflake_workers"), &rows)
        .await
        .unwrap();
    storage
}

async fn allocator_storage(last_allocated_id: i64) -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    storage
        .apply_schema(&SchemaChange::create_table(allocator_table_spec()))
        .await
        .unwrap();
    let mut row = Row::new();
    row.insert("allocator_id".to_string(), Value::Int(1));
    row.insert(
        "last_allocated_id".to_string(),
        Value::Int(last_allocated_id),
    );
    storage
        .insert(&TableRef::new("snowflake_id_allocator"), &row)
        .await
        .unwrap();
    storage
}

async fn read_worker_row(storage: &Arc<MemoryStorage>, worker_id: i64) -> Row {
    storage
        .find_one(
            &ng::storage::FindRequest::new(TableRef::new("snowflake_workers")).criteria(
                Criteria::single(Condition::Expr(Expr::column_equals(
                    "worker_id",
                    Value::Int(worker_id),
                ))),
            ),
        )
        .await
        .unwrap()
        .unwrap()
}

async fn read_allocator_last(storage: &Arc<MemoryStorage>) -> i64 {
    let row = storage
        .find_one(
            &ng::storage::FindRequest::new(TableRef::new("snowflake_id_allocator")).criteria(
                Criteria::single(Condition::Expr(Expr::column_equals(
                    "allocator_id",
                    Value::Int(1),
                ))),
            ),
        )
        .await
        .unwrap()
        .unwrap();
    row.get("last_allocated_id")
        .and_then(Value::as_i64)
        .unwrap()
}

fn day_start_ms(timestamp_ms: i64) -> i64 {
    MathHelper::day_start_ms(timestamp_ms)
}

struct MathHelper;

impl MathHelper {
    fn day_start_ms(timestamp_ms: i64) -> i64 {
        let day = utc_day_from_timestamp_ms(timestamp_ms);
        day * 86_400_000
    }
}

fn config_tests_compile() -> bool {
    let _ = (
        AppConfig::default(),
        WorkerSlotConfig::default(),
        PrefetchConfig::default(),
    );
    true
}

#[test]
fn snowflake_layout_is_41_12_10_without_data_center_bits() {
    assert_eq!(TWEPOCH, 1_420_041_600_000);
    assert_eq!(MAX_WORKER_ID, 4095);
    let id = pack_id(TWEPOCH + 1000, 4095, 1023).unwrap();
    assert_eq!(extract_timestamp_ms(id), TWEPOCH + 1000);
    assert_eq!(extract_worker_id(id), 4095);
    assert_eq!(extract_sequence(id), 1023);
    assert_eq!(id, (1000i64 << 22) | (4095i64 << 10) | 1023);
    assert!(pack_id(TWEPOCH, 4096, 0).is_err());
    assert!(pack_id(TWEPOCH, -1, 0).is_err());
    assert!(pack_id(TWEPOCH, 0, 1024).is_err());
    assert_eq!(
        utc_day_from_timestamp_ms(TWEPOCH + 1000),
        utc_day_from_id(id)
    );
    assert!(config_tests_compile());
}

#[tokio::test]
async fn snowflake_generator_emits_sequence_and_wraps_to_next_millisecond() {
    let now = Arc::new(AtomicI64::new(TWEPOCH + 1000));
    let generator = SnowflakeIdGenerator::with_source(7, source(now.clone())).unwrap();
    let first = generator.next_id().await.unwrap();
    let second = generator.next_id().await.unwrap();
    assert_eq!(first, (1000i64 << 22) | (7i64 << 10));
    assert_eq!(second, (1000i64 << 22) | (7i64 << 10) | 1);
    assert!(SnowflakeIdGenerator::new(4096).is_err());

    let now = Arc::new(AtomicI64::new(TWEPOCH + 2000));
    let overflow_source = Box::new(OverflowSource {
        now: now.clone(),
        calls: AtomicUsize::new(0),
        advance_after: 1025,
    });
    let generator = SnowflakeIdGenerator::with_source(0, overflow_source).unwrap();
    let mut last_sequence = 0;
    for index in 0..1024 {
        let id = generator.next_id().await.unwrap();
        assert_eq!(extract_timestamp_ms(id), TWEPOCH + 2000);
        assert_eq!(extract_sequence(id), index);
        last_sequence = index;
    }
    assert_eq!(last_sequence, 1023);
    let wrapped = generator.next_id().await.unwrap();
    assert_eq!(extract_timestamp_ms(wrapped), TWEPOCH + 2001);
    assert_eq!(extract_sequence(wrapped), 0);
    let _ = FixedMillisTimeSource::new(TWEPOCH);
}

#[tokio::test]
async fn sequence_generator_is_async() {
    let generator = SequenceIdGenerator::new(10);
    assert_eq!(generator.next_id().await.unwrap(), 10);
    assert_eq!(generator.next_id().await.unwrap(), 11);
}

#[test]
fn config_file_defaults_and_validation() {
    let from_file = AppConfig::from_toml_str(include_str!("../ng.toml")).unwrap();
    assert_eq!(from_file, AppConfig::default());
    assert_eq!(
        from_file.snowflake_id.generation_mode,
        SnowflakeGenerationMode::WorkerSlot
    );
    assert!(!from_file.snowflake_id.switch_watermark_enabled);
    assert_eq!(
        from_file.snowflake_id.worker_slot.heartbeat_interval_ms,
        60_000
    );
    assert_eq!(
        from_file.snowflake_id.worker_slot.heartbeat_tolerance_ms,
        30_000
    );
    assert_eq!(
        from_file.snowflake_id.worker_slot.renew_threshold_ms,
        60_000
    );
    assert_eq!(from_file.snowflake_id.prefetch.block_size, 1024);

    let defaults = AppConfig::from_toml_str("").unwrap();
    assert_eq!(defaults, AppConfig::default());
    let parsed = AppConfig::from_toml_str(
        r#"
[snowflake_id]
generation_mode = "prefetch"
switch_watermark_enabled = true
[snowflake_id.prefetch]
block_size = 2048
"#,
    )
    .unwrap();
    assert_eq!(
        parsed.snowflake_id.generation_mode,
        SnowflakeGenerationMode::Prefetch
    );
    assert!(parsed.snowflake_id.switch_watermark_enabled);
    assert_eq!(parsed.snowflake_id.prefetch.block_size, 2048);
    assert_eq!(
        parsed.snowflake_id.worker_slot.heartbeat_interval_ms,
        60_000
    );

    let mut invalid = SnowflakeIdConfig::default();
    invalid.worker_slot.renew_threshold_ms = 90_000;
    assert!(invalid.validate().is_err());
    let mut invalid_block = SnowflakeIdConfig::default();
    invalid_block.prefetch.block_size = 0;
    assert!(invalid_block.validate().is_err());
    assert!(AppConfig::from_toml_str("[snowflake_id\n").is_err());
}

#[tokio::test]
async fn worker_slot_claims_free_slot_and_generates_local_ids() {
    let storage = seeded_worker_storage().await;
    let now = Arc::new(AtomicI64::new(TWEPOCH + 10));
    let generator =
        WorkerSlotGenerator::with_source(storage.clone(), worker_config(), source(now.clone()))
            .unwrap();
    generator.start().await.unwrap();
    assert_eq!(generator.current_worker_id().await, Some(0));
    let first = generator.next_id().await.unwrap();
    let second = generator.next_id().await.unwrap();
    assert_eq!(first, pack_id(TWEPOCH + 10, 0, 0).unwrap());
    assert_eq!(second, pack_id(TWEPOCH + 10, 0, 1).unwrap());
    let row = read_worker_row(&storage, 0).await;
    assert_eq!(row.get("enabled").and_then(Value::as_i64), Some(1));
    assert!(row.get("owner_token").and_then(Value::as_str).is_some());
    assert_eq!(
        row.get("last_beat_at"),
        Some(&Value::DateTime(datetime_from_millis(TWEPOCH + 10)))
    );
}

#[tokio::test]
async fn worker_slot_skips_fresh_and_reclaims_expired_slots() {
    let storage = seeded_worker_storage().await;
    let now_ms = TWEPOCH + 100_000;
    storage
        .update(&ng::storage::UpdateRequest::new(
            TableRef::new("snowflake_workers"),
            Criteria::single(Condition::Expr(Expr::column_equals(
                "worker_id",
                Value::Int(0),
            ))),
            {
                let mut values = Row::new();
                values.insert("enabled".to_string(), Value::Int(1));
                values.insert(
                    "last_beat_at".to_string(),
                    Value::DateTime(datetime_from_millis(now_ms)),
                );
                values.insert("owner_token".to_string(), Value::String("other".into()));
                values
            },
        ))
        .await
        .unwrap();
    let now = Arc::new(AtomicI64::new(now_ms));
    let generator =
        WorkerSlotGenerator::with_source(storage.clone(), worker_config(), source(now.clone()))
            .unwrap();
    generator.start().await.unwrap();
    assert_eq!(generator.current_worker_id().await, Some(1));

    let storage = seeded_worker_storage().await;
    let stale_ms = now_ms - (60_000 + 30_000) - 1;
    storage
        .update(&ng::storage::UpdateRequest::new(
            TableRef::new("snowflake_workers"),
            Criteria::single(Condition::Expr(Expr::column_equals(
                "worker_id",
                Value::Int(0),
            ))),
            {
                let mut values = Row::new();
                values.insert("enabled".to_string(), Value::Int(1));
                values.insert(
                    "last_beat_at".to_string(),
                    Value::DateTime(datetime_from_millis(stale_ms)),
                );
                values.insert("owner_token".to_string(), Value::String("old".into()));
                values
            },
        ))
        .await
        .unwrap();
    let generator =
        WorkerSlotGenerator::with_source(storage.clone(), worker_config(), source(now.clone()))
            .unwrap();
    generator.start().await.unwrap();
    assert_eq!(generator.current_worker_id().await, Some(0));
}

#[tokio::test]
async fn worker_slot_renews_before_threshold_and_reclaims_after_freeze() {
    let storage = seeded_worker_storage().await;
    let now_ms = TWEPOCH + 10_000;
    let now = Arc::new(AtomicI64::new(now_ms));
    let mut config = worker_config();
    config.worker_slot.heartbeat_interval_ms = 20;
    config.worker_slot.heartbeat_tolerance_ms = 10;
    config.worker_slot.renew_threshold_ms = 10;
    let first_generator =
        WorkerSlotGenerator::with_source(storage.clone(), config.clone(), source(now.clone()))
            .unwrap();
    first_generator.start().await.unwrap();
    assert_eq!(first_generator.current_worker_id().await, Some(0));
    let _ = first_generator.next_id().await.unwrap();

    now.store(now_ms + 10, Ordering::SeqCst);
    let renewed = first_generator.next_id().await.unwrap();
    assert_eq!(extract_worker_id(renewed), 0);
    assert_eq!(
        read_worker_row(&storage, 0).await.get("last_beat_at"),
        Some(&Value::DateTime(datetime_from_millis(now_ms + 10)))
    );

    let freeze_time = now_ms + 10 + 30 + 5;
    now.store(freeze_time, Ordering::SeqCst);
    let second_generator =
        WorkerSlotGenerator::with_source(storage.clone(), config.clone(), source(now.clone()))
            .unwrap();
    second_generator.start().await.unwrap();
    assert_eq!(second_generator.current_worker_id().await, Some(0));

    let resumed = first_generator.next_id().await.unwrap();
    assert_eq!(extract_worker_id(resumed), 1);
}

#[tokio::test]
async fn worker_slot_release_requires_owner_token() {
    let storage = seeded_worker_storage().await;
    let now = Arc::new(AtomicI64::new(TWEPOCH + 500));
    let generator =
        WorkerSlotGenerator::with_source(storage.clone(), worker_config(), source(now.clone()))
            .unwrap();
    generator.start().await.unwrap();
    storage
        .update(&ng::storage::UpdateRequest::new(
            TableRef::new("snowflake_workers"),
            Criteria::single(Condition::Expr(Expr::column_equals(
                "worker_id",
                Value::Int(0),
            ))),
            {
                let mut values = Row::new();
                values.insert("owner_token".to_string(), Value::String("new-owner".into()));
                values
            },
        ))
        .await
        .unwrap();
    generator.shutdown().await.unwrap();
    let row = read_worker_row(&storage, 0).await;
    assert_eq!(row.get("enabled").and_then(Value::as_i64), Some(1));
    assert_eq!(
        row.get("owner_token").and_then(Value::as_str),
        Some("new-owner")
    );
}

#[tokio::test]
async fn worker_slot_capacity_exhaustion_and_missing_seed_error() {
    let now_ms = TWEPOCH + 1_000;
    let now = Arc::new(AtomicI64::new(now_ms));
    let storage = Arc::new(MemoryStorage::new());
    let rows = (0..=MAX_WORKER_ID)
        .map(|worker_id| worker_row(worker_id, 1, now_ms, Some("other")))
        .collect::<Vec<_>>();
    storage
        .insert_many(&TableRef::new("snowflake_workers"), &rows)
        .await
        .unwrap();
    let generator =
        WorkerSlotGenerator::with_source(storage, worker_config(), source(now.clone())).unwrap();
    assert!(generator.start().await.is_err());

    let empty = empty_worker_storage().await;
    let generator = WorkerSlotGenerator::with_source(empty, worker_config(), source(now)).unwrap();
    assert!(generator.start().await.is_err());
}

#[tokio::test]
async fn worker_slot_background_heartbeat_updates_row() {
    let storage = seeded_worker_storage().await;
    let now_ms = TWEPOCH + 5_000;
    let now = Arc::new(AtomicI64::new(now_ms));
    let mut config = worker_config();
    config.worker_slot.background_heartbeat_enabled = true;
    config.worker_slot.heartbeat_interval_ms = 10;
    config.worker_slot.heartbeat_tolerance_ms = 10;
    config.worker_slot.renew_threshold_ms = 10;
    let generator =
        WorkerSlotGenerator::with_source(storage.clone(), config, source(now.clone())).unwrap();
    generator.start().await.unwrap();
    now.store(now_ms + 5, Ordering::SeqCst);
    let mut updated = false;
    for _ in 0..50 {
        if read_worker_row(&storage, 0).await.get("last_beat_at")
            == Some(&Value::DateTime(datetime_from_millis(now_ms + 5)))
        {
            updated = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    generator.shutdown().await.unwrap();
    assert!(updated);
}

#[tokio::test]
async fn worker_slot_watermark_blocks_startup_and_can_be_disabled() {
    let now_ms = TWEPOCH + 40_000;
    let now = Arc::new(AtomicI64::new(now_ms));
    let storage = seeded_worker_storage().await;
    storage
        .apply_schema(&SchemaChange::create_table(allocator_table_spec()))
        .await
        .unwrap();
    let watermark_id = pack_id(now_ms, 0, 0).unwrap();
    let mut row = Row::new();
    row.insert("allocator_id".to_string(), Value::Int(1));
    row.insert("last_allocated_id".to_string(), Value::Int(watermark_id));
    storage
        .insert(&TableRef::new("snowflake_id_allocator"), &row)
        .await
        .unwrap();

    let mut config = worker_config();
    config.switch_watermark_enabled = true;
    let generator =
        WorkerSlotGenerator::with_source(storage.clone(), config, source(now.clone())).unwrap();
    assert!(generator.start().await.is_err());
    assert_eq!(generator.current_worker_id().await, None);

    now.store(now_ms + 1, Ordering::SeqCst);
    generator.start().await.unwrap();
    assert_eq!(generator.current_worker_id().await, Some(0));

    let storage_without_allocator = seeded_worker_storage().await;
    let mut disabled_config = worker_config();
    disabled_config.switch_watermark_enabled = false;
    let generator = WorkerSlotGenerator::with_source(
        storage_without_allocator,
        disabled_config,
        source(now.clone()),
    )
    .unwrap();
    generator.start().await.unwrap();
}

#[tokio::test]
async fn prefetch_first_block_starts_at_current_millisecond_base() {
    let storage = allocator_storage(0).await;
    let now_ms = TWEPOCH + 1_000;
    let now = Arc::new(AtomicI64::new(now_ms));
    let generator =
        PrefetchIdGenerator::with_source(storage.clone(), prefetch_config(4), source(now.clone()))
            .unwrap();
    generator.start().await.unwrap();
    let base = (now_ms - TWEPOCH) << 22;
    assert_eq!(generator.next_id().await.unwrap(), base);
    assert_eq!(generator.next_id().await.unwrap(), base + 1);
    assert_eq!(read_allocator_last(&storage).await, base + 3);
}

#[tokio::test]
async fn prefetch_continues_across_blocks_same_day_and_resets_next_day() {
    let storage = allocator_storage(0).await;
    let day_one = MathHelper::day_start_ms(TWEPOCH) + 86_400_000 + 1_000;
    let now = Arc::new(AtomicI64::new(day_one));
    let generator =
        PrefetchIdGenerator::with_source(storage.clone(), prefetch_config(4), source(now.clone()))
            .unwrap();
    generator.start().await.unwrap();
    let first_block_start = generator.next_id().await.unwrap();
    let _ = generator.next_id().await.unwrap();
    let _ = generator.next_id().await.unwrap();
    let last_consumed_first = generator.next_id().await.unwrap();
    assert_eq!(last_consumed_first, first_block_start + 3);
    let second_block_start = generator.next_id().await.unwrap();
    assert_eq!(second_block_start, first_block_start + 4);
    assert_eq!(read_allocator_last(&storage).await, first_block_start + 7);

    let day_two = day_start_ms(day_one) + 86_400_000 + 2_000;
    now.store(day_two, Ordering::SeqCst);
    for _ in 0..3 {
        let _ = generator.next_id().await.unwrap();
    }
    let reset = generator.next_id().await.unwrap();
    assert_eq!(reset, (day_two - TWEPOCH) << 22);
}

#[tokio::test]
async fn prefetch_low_bits_carry_into_timestamp() {
    let now_ms = TWEPOCH + 5_000;
    let near_end = pack_id(now_ms, 4095, 1020).unwrap();
    assert_eq!(extract_sequence(near_end), 1020);
    let storage = allocator_storage(near_end).await;
    let now = Arc::new(AtomicI64::new(now_ms));
    let generator =
        PrefetchIdGenerator::with_source(storage.clone(), prefetch_config(8), source(now.clone()))
            .unwrap();
    generator.start().await.unwrap();
    let first = generator.next_id().await.unwrap();
    assert_eq!(extract_timestamp_ms(first), now_ms);
    assert_eq!(extract_sequence(first), 1021);
    let _ = generator.next_id().await.unwrap();
    let _ = generator.next_id().await.unwrap();
    let crossed = generator.next_id().await.unwrap();
    assert_eq!(extract_timestamp_ms(crossed), now_ms + 1);
    assert_eq!(extract_sequence(crossed), 0);
}

#[tokio::test]
async fn prefetch_new_instance_skips_unused_buffer_without_duplicate() {
    let storage = allocator_storage(0).await;
    let now_ms = TWEPOCH + 10_000;
    let now = Arc::new(AtomicI64::new(now_ms));
    let first =
        PrefetchIdGenerator::with_source(storage.clone(), prefetch_config(4), source(now.clone()))
            .unwrap();
    first.start().await.unwrap();
    let consumed = first.next_id().await.unwrap();
    drop(first);
    let second =
        PrefetchIdGenerator::with_source(storage.clone(), prefetch_config(4), source(now.clone()))
            .unwrap();
    second.start().await.unwrap();
    let next = second.next_id().await.unwrap();
    assert!(next > consumed);
    assert_eq!(next, consumed + 4);
}

#[tokio::test]
async fn prefetch_multiple_generators_do_not_overlap() {
    let storage = allocator_storage(0).await;
    let now_ms = TWEPOCH + 20_000;
    let now = Arc::new(AtomicI64::new(now_ms));
    let first =
        PrefetchIdGenerator::with_source(storage.clone(), prefetch_config(3), source(now.clone()))
            .unwrap();
    let second =
        PrefetchIdGenerator::with_source(storage.clone(), prefetch_config(3), source(now.clone()))
            .unwrap();
    first.start().await.unwrap();
    second.start().await.unwrap();
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(first.next_id().await.unwrap());
        ids.push(second.next_id().await.unwrap());
    }
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(ids.len(), sorted.len());
}

#[tokio::test]
async fn prefetch_missing_allocator_row_and_watermark_startup() {
    let storage = Arc::new(MemoryStorage::new());
    storage
        .apply_schema(&SchemaChange::create_table(allocator_table_spec()))
        .await
        .unwrap();
    let now = Arc::new(AtomicI64::new(TWEPOCH + 1_000));
    let generator =
        PrefetchIdGenerator::with_source(storage.clone(), prefetch_config(4), source(now.clone()))
            .unwrap();
    assert!(generator.start().await.is_err());

    let now_ms = TWEPOCH + 30_000;
    let watermark_id = pack_id(now_ms, 0, 100).unwrap();
    let storage = allocator_storage(watermark_id).await;
    let now = Arc::new(AtomicI64::new(now_ms));
    let mut config = prefetch_config(4);
    config.switch_watermark_enabled = true;
    let generator =
        PrefetchIdGenerator::with_source(storage.clone(), config.clone(), source(now.clone()))
            .unwrap();
    assert!(generator.start().await.is_err());
    now.store(now_ms + 1, Ordering::SeqCst);
    generator.start().await.unwrap();
    let id = generator.next_id().await.unwrap();
    assert!(id > watermark_id);
}

#[tokio::test]
async fn prefetch_old_day_base_is_reset_even_without_local_consumed() {
    let now_ms = TWEPOCH + 86_400_000 * 2 + 500;
    let today_start = day_start_ms(now_ms);
    let yesterday_ms = today_start - 1_000;
    let old_base = pack_id(yesterday_ms, 10, 5).unwrap();
    let storage = allocator_storage(old_base).await;
    let now = Arc::new(AtomicI64::new(now_ms));
    let generator =
        PrefetchIdGenerator::with_source(storage.clone(), prefetch_config(2), source(now)).unwrap();
    generator.start().await.unwrap();
    assert_eq!(generator.next_id().await.unwrap(), (now_ms - TWEPOCH) << 22);
    assert_eq!(
        utc_day_from_id(read_allocator_last(&storage).await),
        utc_day_from_timestamp_ms(now_ms)
    );
}
