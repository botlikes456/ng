use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use super::error::DataError;

pub const TWEPOCH: i64 = 1_420_041_600_000;
const DATACENTER_ID_BITS: u8 = 2;
const WORKER_ID_BITS: u8 = 10;
const SEQUENCE_BITS: u8 = 10;
const MAX_WORKER_ID: i64 = (1 << WORKER_ID_BITS) - 1;
const MAX_DATACENTER_ID: i64 = (1 << DATACENTER_ID_BITS) - 1;
const MAX_SEQUENCE: i64 = (1 << SEQUENCE_BITS) - 1;
const WORKER_ID_SHIFT: u8 = SEQUENCE_BITS;
const DATACENTER_ID_SHIFT: u8 = SEQUENCE_BITS + WORKER_ID_BITS;
const TIMESTAMP_LEFT_SHIFT: u8 = SEQUENCE_BITS + WORKER_ID_BITS + DATACENTER_ID_BITS;

pub trait IdGenerator: Send + Sync {
    fn next_id(&self) -> i64;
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
    data_center_id: i64,
    worker_id: i64,
    source: Box<dyn MillisTimeSource>,
    state: Mutex<SnowflakeState>,
}

impl SnowflakeIdGenerator {
    pub fn new(data_center_id: i64, worker_id: i64) -> Result<Self, DataError> {
        Self::with_source(data_center_id, worker_id, Box::new(SystemMillisTimeSource))
    }

    pub fn with_source(
        data_center_id: i64,
        worker_id: i64,
        source: Box<dyn MillisTimeSource>,
    ) -> Result<Self, DataError> {
        if !(0..=MAX_DATACENTER_ID).contains(&data_center_id) {
            return Err(DataError::id_generation(format!(
                "data center id[{data_center_id}] must be between 0 and {MAX_DATACENTER_ID}"
            )));
        }
        if !(0..=MAX_WORKER_ID).contains(&worker_id) {
            return Err(DataError::id_generation(format!(
                "worker id[{worker_id}] must be between 0 and {MAX_WORKER_ID}"
            )));
        }
        Ok(Self {
            data_center_id,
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
}

impl IdGenerator for SnowflakeIdGenerator {
    fn next_id(&self) -> i64 {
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
        ((timestamp - TWEPOCH) << TIMESTAMP_LEFT_SHIFT)
            | (self.data_center_id << DATACENTER_ID_SHIFT)
            | (self.worker_id << WORKER_ID_SHIFT)
            | state.sequence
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

impl IdGenerator for SequenceIdGenerator {
    fn next_id(&self) -> i64 {
        let mut guard = self.next.lock().expect("sequence id lock poisoned");
        let value = *guard;
        *guard += 1;
        value
    }
}
