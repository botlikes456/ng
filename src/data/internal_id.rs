use std::future::Future;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use chrono::{DateTime, NaiveDateTime, Utc};
use rand::Rng;

use super::error::DataError;

pub const TWEPOCH: i64 = 1_420_041_600_000;
pub const TIMESTAMP_BITS: u8 = 41;
pub const WORKER_ID_BITS: u8 = 12;
pub const SEQUENCE_BITS: u8 = 10;
pub const MAX_WORKER_ID: i64 = (1 << WORKER_ID_BITS) - 1;
pub const MAX_SEQUENCE: i64 = (1 << SEQUENCE_BITS) - 1;
pub const WORKER_ID_SHIFT: u8 = SEQUENCE_BITS;
pub const TIMESTAMP_LEFT_SHIFT: u8 = SEQUENCE_BITS + WORKER_ID_BITS;
const MAX_TIMESTAMP_DELTA: i64 = (1i64 << TIMESTAMP_BITS) - 1;
const MILLIS_PER_DAY: i64 = 86_400_000;

pub fn pack_id(timestamp_ms: i64, worker_id: i64, sequence: i64) -> Result<i64, DataError> {
    if !(0..=MAX_WORKER_ID).contains(&worker_id) {
        return Err(DataError::id_generation(format!(
            "worker id[{worker_id}] must be between 0 and {MAX_WORKER_ID}"
        )));
    }
    if !(0..=MAX_SEQUENCE).contains(&sequence) {
        return Err(DataError::id_generation(format!(
            "sequence[{sequence}] must be between 0 and {MAX_SEQUENCE}"
        )));
    }
    let delta = timestamp_ms - TWEPOCH;
    if !(0..=MAX_TIMESTAMP_DELTA).contains(&delta) {
        return Err(DataError::id_generation(format!(
            "timestamp[{timestamp_ms}] is outside the supported range"
        )));
    }
    Ok((delta << TIMESTAMP_LEFT_SHIFT) | (worker_id << WORKER_ID_SHIFT) | sequence)
}

pub fn extract_timestamp_ms(id: i64) -> i64 {
    (id >> TIMESTAMP_LEFT_SHIFT) + TWEPOCH
}

pub fn extract_worker_id(id: i64) -> i64 {
    (id >> WORKER_ID_SHIFT) & MAX_WORKER_ID
}

pub fn extract_sequence(id: i64) -> i64 {
    id & MAX_SEQUENCE
}

pub fn utc_day_from_timestamp_ms(timestamp_ms: i64) -> i64 {
    timestamp_ms.div_euclid(MILLIS_PER_DAY)
}

pub fn utc_day_from_id(id: i64) -> i64 {
    utc_day_from_timestamp_ms(extract_timestamp_ms(id))
}

pub fn datetime_from_millis(millis: i64) -> NaiveDateTime {
    DateTime::<Utc>::from_timestamp_millis(millis)
        .map(|value| value.naive_utc())
        .unwrap_or_else(|| {
            DateTime::<Utc>::from_timestamp(0, 0)
                .map(|value| value.naive_utc())
                .unwrap_or_default()
        })
}

#[async_trait]
pub trait IdGenerator: Send + Sync {
    async fn next_id(&self) -> Result<i64, DataError>;
}

pub trait MillisTimeSource: Send + Sync {
    fn now_millis(&self) -> i64;
}

#[derive(Clone, Debug, Default)]
pub struct SystemMillisTimeSource;

impl MillisTimeSource for SystemMillisTimeSource {
    fn now_millis(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis() as i64)
            .unwrap_or(TWEPOCH)
    }
}

#[derive(Debug)]
pub struct FixedMillisTimeSource {
    millis: Mutex<i64>,
}

impl FixedMillisTimeSource {
    pub fn new(millis: i64) -> Self {
        Self {
            millis: Mutex::new(millis),
        }
    }

    pub fn advance(&self, millis: i64) {
        let mut guard = self.millis.lock().expect("millis source lock poisoned");
        *guard += millis;
    }
}

impl MillisTimeSource for FixedMillisTimeSource {
    fn now_millis(&self) -> i64 {
        *self.millis.lock().expect("millis source lock poisoned")
    }
}

#[derive(Debug)]
struct SnowflakeState {
    sequence: i64,
    last_timestamp: i64,
}

pub struct SnowflakeIdGenerator {
    worker_id: i64,
    source: Box<dyn MillisTimeSource>,
    state: Mutex<SnowflakeState>,
}

impl SnowflakeIdGenerator {
    pub fn new(worker_id: i64) -> Result<Self, DataError> {
        Self::with_source(worker_id, Box::new(SystemMillisTimeSource))
    }

    pub fn with_source(
        worker_id: i64,
        source: Box<dyn MillisTimeSource>,
    ) -> Result<Self, DataError> {
        if !(0..=MAX_WORKER_ID).contains(&worker_id) {
            return Err(DataError::id_generation(format!(
                "worker id[{worker_id}] must be between 0 and {MAX_WORKER_ID}"
            )));
        }
        Ok(Self {
            worker_id,
            source,
            state: Mutex::new(SnowflakeState {
                sequence: 0,
                last_timestamp: -1,
            }),
        })
    }

    fn next_millisecond(source: &dyn MillisTimeSource, last_timestamp: i64) -> i64 {
        let mut timestamp = source.now_millis();
        while timestamp <= last_timestamp {
            timestamp = source.now_millis();
        }
        timestamp
    }

    fn next_id_sync(&self) -> i64 {
        let mut state = self.state.lock().expect("snowflake state lock poisoned");
        let mut timestamp = self.source.now_millis();
        if timestamp < state.last_timestamp {
            timestamp = state.last_timestamp;
        }
        if timestamp == state.last_timestamp {
            state.sequence = (state.sequence + 1) & MAX_SEQUENCE;
            if state.sequence == 0 {
                timestamp = Self::next_millisecond(self.source.as_ref(), state.last_timestamp);
                state.last_timestamp = timestamp;
            }
        } else {
            state.sequence = 0;
            state.last_timestamp = timestamp;
        }
        let timestamp_delta = (timestamp - TWEPOCH).max(0);
        (timestamp_delta << TIMESTAMP_LEFT_SHIFT)
            | (self.worker_id << WORKER_ID_SHIFT)
            | state.sequence
    }
}

#[async_trait]
impl IdGenerator for SnowflakeIdGenerator {
    async fn next_id(&self) -> Result<i64, DataError> {
        Ok(self.next_id_sync())
    }
}

pub struct SequenceIdGenerator {
    next: Mutex<i64>,
}

impl SequenceIdGenerator {
    pub fn new(start: i64) -> Self {
        Self {
            next: Mutex::new(start),
        }
    }
}

#[async_trait]
impl IdGenerator for SequenceIdGenerator {
    async fn next_id(&self) -> Result<i64, DataError> {
        let mut guard = self.next.lock().expect("sequence id lock poisoned");
        let value = *guard;
        *guard += 1;
        Ok(value)
    }
}

pub(crate) fn retry_delay_ms(attempt: u32, base_ms: u64, max_ms: u64, jitter_ratio: f64) -> u64 {
    let exponential = base_ms.saturating_mul(1u64 << attempt.min(20));
    let bounded = exponential.min(max_ms);
    if jitter_ratio <= 0.0 || bounded == 0 {
        return bounded;
    }
    let jitter = (bounded as f64 * jitter_ratio).round() as i64;
    if jitter <= 0 {
        return bounded;
    }
    let offset = rand::thread_rng().gen_range(-jitter..=jitter);
    (bounded as i64 + offset).clamp(0, i64::MAX) as u64
}

pub(crate) async fn run_with_retry<T, F, Fut>(
    retry_limit: u32,
    base_backoff_ms: u64,
    max_backoff_ms: u64,
    jitter_ratio: f64,
    mut operation: F,
) -> Result<T, DataError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, DataError>>,
{
    let mut attempt = 0u32;
    loop {
        match operation().await {
            Ok(value) => return Ok(value),
            Err(error) => {
                if attempt >= retry_limit {
                    return Err(error);
                }
                let delay = retry_delay_ms(attempt, base_backoff_ms, max_backoff_ms, jitter_ratio);
                if delay > 0 {
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                }
                attempt += 1;
            }
        }
    }
}
