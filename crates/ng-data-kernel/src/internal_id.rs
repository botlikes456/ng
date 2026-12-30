use std::future::Future;
use parking_lot::Mutex;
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
        let mut guard = self.millis.lock();
        *guard += millis;
    }
}

impl MillisTimeSource for FixedMillisTimeSource {
    fn now_millis(&self) -> i64 {
        *self.millis.lock()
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
        Ok(Self::with_validated_worker(worker_id, source))
    }

    pub(crate) fn zero_worker() -> Self {
        Self::with_validated_worker(0, Box::new(SystemMillisTimeSource))
    }

    fn with_validated_worker(worker_id: i64, source: Box<dyn MillisTimeSource>) -> Self {
        Self {
            worker_id,
            source,
            state: Mutex::new(SnowflakeState {
                sequence: 0,
                last_timestamp: -1,
            }),
        }
    }

    fn next_millisecond(source: &dyn MillisTimeSource, last_timestamp: i64) -> i64 {
        let mut timestamp = source.now_millis();
        while timestamp <= last_timestamp {
            timestamp = source.now_millis();
        }
        timestamp
    }

    fn next_id_sync(&self) -> i64 {
        let mut state = self.state.lock();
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
        let mut guard = self.next.lock();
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

    use chrono::NaiveDate;

    use super::*;

    struct StaticMillisSource(AtomicI64);

    impl MillisTimeSource for StaticMillisSource {
        fn now_millis(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    #[test]
    fn pack_id_validates_all_bit_fields_and_timestamp_bounds() {
        let max_delta = (1i64 << TIMESTAMP_BITS) - 1;
        assert!(pack_id(TWEPOCH - 1, 0, 0).is_err());
        assert!(pack_id(TWEPOCH + max_delta + 1, 0, 0).is_err());
        let max_id = pack_id(TWEPOCH + max_delta, MAX_WORKER_ID, MAX_SEQUENCE).unwrap();
        assert_eq!(extract_timestamp_ms(max_id), TWEPOCH + max_delta);
        assert_eq!(extract_worker_id(max_id), MAX_WORKER_ID);
        assert_eq!(extract_sequence(max_id), MAX_SEQUENCE);
        assert_eq!(pack_id(TWEPOCH, 0, 0).unwrap(), 0);
    }

    #[test]
    fn time_helpers_handle_valid_and_out_of_range_millis() {
        let valid = datetime_from_millis(TWEPOCH + 1000);
        assert_eq!(
            valid,
            NaiveDate::from_ymd_opt(2014, 12, 31)
                .unwrap()
                .and_hms_opt(16, 0, 1)
                .unwrap()
        );
        let fallback = datetime_from_millis(i64::MAX);
        assert_eq!(
            fallback,
            NaiveDate::from_ymd_opt(1970, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        );
        assert_eq!(utc_day_from_timestamp_ms(-1), -1);
        assert_eq!(utc_day_from_timestamp_ms(0), 0);
    }

    #[test]
    fn system_and_fixed_millis_sources_report_time() {
        let system = SystemMillisTimeSource;
        assert!(system.now_millis() > TWEPOCH);

        let fixed = FixedMillisTimeSource::new(1_000);
        assert_eq!(fixed.now_millis(), 1_000);
        fixed.advance(250);
        assert_eq!(fixed.now_millis(), 1_250);
    }

    #[tokio::test]
    async fn snowflake_generator_keeps_monotonic_timestamp_when_clock_moves_back() {
        let source = StaticMillisSource(AtomicI64::new(TWEPOCH + 100));
        let generator = SnowflakeIdGenerator::with_source(1, Box::new(source)).unwrap();
        let first = generator.next_id().await.unwrap();
        assert_eq!(extract_timestamp_ms(first), TWEPOCH + 100);
        assert_eq!(extract_sequence(first), 0);

        // Simulate a backward clock read by replacing the source behavior via a shared handle.
        let shared = std::sync::Arc::new(AtomicI64::new(TWEPOCH + 100));
        struct SharedSource(std::sync::Arc<AtomicI64>);
        impl MillisTimeSource for SharedSource {
            fn now_millis(&self) -> i64 {
                self.0.load(Ordering::SeqCst)
            }
        }
        let generator =
            SnowflakeIdGenerator::with_source(1, Box::new(SharedSource(shared.clone()))).unwrap();
        let first = generator.next_id().await.unwrap();
        shared.store(TWEPOCH + 50, Ordering::SeqCst);
        let second = generator.next_id().await.unwrap();
        assert_eq!(extract_timestamp_ms(first), TWEPOCH + 100);
        assert_eq!(extract_timestamp_ms(second), TWEPOCH + 100);
        assert_eq!(extract_sequence(second), 1);
    }

    #[test]
    fn retry_delay_respects_bounds_jitter_and_saturation() {
        assert_eq!(retry_delay_ms(0, 100, 5_000, 0.0), 100);
        assert_eq!(retry_delay_ms(3, 100, 500, 0.0), 500);
        assert_eq!(retry_delay_ms(0, 100, 5_000, -0.5), 100);
        assert_eq!(retry_delay_ms(0, 0, 0, 0.5), 0);
        assert_eq!(retry_delay_ms(0, 0, 100, 0.5), 0);
        assert_eq!(retry_delay_ms(0, 1, 100, 0.1), 1);
        assert_eq!(retry_delay_ms(30, 1, u64::MAX, 0.0), 1u64 << 20);
        assert_eq!(retry_delay_ms(30, u64::MAX, u64::MAX, 0.0), u64::MAX);
        for _ in 0..32 {
            let delay = retry_delay_ms(0, 100, 100, 1.0);
            assert!(delay <= 200);
        }
    }

    async fn run_retry_scenario(
        limit: u32,
        base: u64,
        outcomes: std::sync::Arc<[bool]>,
    ) -> (Result<i64, DataError>, usize) {
        let attempts = std::sync::Arc::new(AtomicUsize::new(0));
        let index = std::sync::Arc::new(AtomicUsize::new(0));
        let counter = attempts.clone();
        let result = run_with_retry(limit, base, base, 0.0, move || {
            let counter = counter.clone();
            let index = index.clone();
            let outcomes = outcomes.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                let position = index.fetch_add(1, Ordering::SeqCst);
                if *outcomes.get(position).unwrap_or(&false) {
                    Ok(42)
                } else {
                    Err(DataError::id_generation("flaky"))
                }
            }
        })
        .await;
        (result, attempts.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn run_with_retry_retries_until_success_and_surfaces_final_error() {
        let (value, attempts) =
            run_retry_scenario(2, 0, std::sync::Arc::from([false, false, true])).await;
        assert_eq!(value.unwrap(), 42);
        assert_eq!(attempts, 3);

        let (error, attempts) =
            run_retry_scenario(1, 0, std::sync::Arc::from([false])).await;
        assert!(error.unwrap_err().to_string().contains("flaky"));
        assert_eq!(attempts, 2);

        let (value, attempts) =
            run_retry_scenario(1, 1, std::sync::Arc::from([false, true])).await;
        assert_eq!(value.unwrap(), 42);
        assert_eq!(attempts, 2);

        let (value, attempts) =
            run_retry_scenario(1, 0, std::sync::Arc::from([false, true])).await;
        assert_eq!(value.unwrap(), 42);
        assert_eq!(attempts, 2);
    }

    struct StallingSource {
        calls: AtomicUsize,
        base: i64,
    }

    impl MillisTimeSource for StallingSource {
        fn now_millis(&self) -> i64 {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call < 1026 {
                self.base
            } else {
                self.base + 1
            }
        }
    }

    #[tokio::test]
    async fn snowflake_generator_waits_for_next_millisecond_when_clock_stalls() {
        let base = TWEPOCH + 500;
        let source = StallingSource {
            calls: AtomicUsize::new(0),
            base,
        };
        let generator = SnowflakeIdGenerator::with_source(0, Box::new(source)).unwrap();
        for expected in 0..1024i64 {
            let id = generator.next_id().await.unwrap();
            assert_eq!(extract_timestamp_ms(id), base);
            assert_eq!(extract_sequence(id), expected);
        }
        let wrapped = generator.next_id().await.unwrap();
        assert_eq!(extract_timestamp_ms(wrapped), base + 1);
        assert_eq!(extract_sequence(wrapped), 0);
    }
}
