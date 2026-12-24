use std::env;
use std::fs;
use std::path::Path;

use serde::Deserialize;

use crate::data::DataError;

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub snowflake_id: SnowflakeIdConfig,
}

impl AppConfig {
    pub fn from_toml_str(content: &str) -> Result<Self, DataError> {
        let config: Self = toml::from_str(content).map_err(|error| {
            DataError::invalid_config(format!("failed to parse config: {error}"))
        })?;
        config.snowflake_id.validate()?;
        Ok(config)
    }

    pub fn from_path(path: impl AsRef<Path>) -> Result<Self, DataError> {
        let path = path.as_ref();
        let content = fs::read_to_string(path).map_err(|error| {
            DataError::invalid_config(format!(
                "failed to read config[{}]: {error}",
                path.display()
            ))
        })?;
        Self::from_toml_str(&content)
    }

    pub fn load_default() -> Result<Self, DataError> {
        let path = env::var("NG_CONFIG").unwrap_or_else(|_| "ng.toml".to_string());
        Self::from_path(path)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnowflakeGenerationMode {
    #[default]
    WorkerSlot,
    Prefetch,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(default)]
pub struct SnowflakeIdConfig {
    pub generation_mode: SnowflakeGenerationMode,
    pub switch_watermark_enabled: bool,
    pub worker_slot: WorkerSlotConfig,
    pub prefetch: PrefetchConfig,
}

impl Default for SnowflakeIdConfig {
    fn default() -> Self {
        Self {
            generation_mode: SnowflakeGenerationMode::WorkerSlot,
            switch_watermark_enabled: false,
            worker_slot: WorkerSlotConfig::default(),
            prefetch: PrefetchConfig::default(),
        }
    }
}

impl SnowflakeIdConfig {
    pub fn validate(&self) -> Result<(), DataError> {
        let worker = &self.worker_slot;
        if worker.worker_table.trim().is_empty() {
            return Err(DataError::invalid_config(
                "snowflake_id.worker_slot.worker_table cannot be blank",
            ));
        }
        if worker.heartbeat_interval_ms == 0 {
            return Err(DataError::invalid_config(
                "snowflake_id.worker_slot.heartbeat_interval_ms must be greater than 0",
            ));
        }
        let stale_threshold = worker
            .heartbeat_interval_ms
            .saturating_add(worker.heartbeat_tolerance_ms);
        if worker.renew_threshold_ms >= stale_threshold {
            return Err(DataError::invalid_config(format!(
                "snowflake_id.worker_slot.renew_threshold_ms[{}] must be strictly less than heartbeat_interval_ms + heartbeat_tolerance_ms[{stale_threshold}]",
                worker.renew_threshold_ms
            )));
        }
        for (name, ratio) in [
            (
                "snowflake_id.worker_slot.claim_retry_jitter_ratio",
                worker.claim_retry_jitter_ratio,
            ),
            (
                "snowflake_id.prefetch.claim_retry_jitter_ratio",
                self.prefetch.claim_retry_jitter_ratio,
            ),
        ] {
            if !ratio.is_finite() || !(0.0..=1.0).contains(&ratio) {
                return Err(DataError::invalid_config(format!(
                    "{name}[{ratio}] must be between 0 and 1"
                )));
            }
        }
        if worker.claim_retry_max_backoff_ms < worker.claim_retry_base_backoff_ms {
            return Err(DataError::invalid_config(
                "snowflake_id.worker_slot.claim_retry_max_backoff_ms must be >= claim_retry_base_backoff_ms",
            ));
        }

        let prefetch = &self.prefetch;
        if prefetch.allocator_table.trim().is_empty() {
            return Err(DataError::invalid_config(
                "snowflake_id.prefetch.allocator_table cannot be blank",
            ));
        }
        if prefetch.block_size <= 0 {
            return Err(DataError::invalid_config(format!(
                "snowflake_id.prefetch.block_size[{}] must be greater than 0",
                prefetch.block_size
            )));
        }
        if prefetch.lock_timeout_ms == 0 {
            return Err(DataError::invalid_config(
                "snowflake_id.prefetch.lock_timeout_ms must be greater than 0",
            ));
        }
        if prefetch.claim_retry_max_backoff_ms < prefetch.claim_retry_base_backoff_ms {
            return Err(DataError::invalid_config(
                "snowflake_id.prefetch.claim_retry_max_backoff_ms must be >= claim_retry_base_backoff_ms",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(default)]
pub struct WorkerSlotConfig {
    pub worker_table: String,
    pub worker_table_schema: Option<String>,
    pub background_heartbeat_enabled: bool,
    pub heartbeat_interval_ms: u64,
    pub heartbeat_tolerance_ms: u64,
    pub renew_threshold_ms: u64,
    pub claim_retry_limit: u32,
    pub claim_retry_base_backoff_ms: u64,
    pub claim_retry_max_backoff_ms: u64,
    pub claim_retry_jitter_ratio: f64,
    pub shutdown_release_file: Option<String>,
}

impl Default for WorkerSlotConfig {
    fn default() -> Self {
        Self {
            worker_table: "snowflake_workers".to_string(),
            worker_table_schema: None,
            background_heartbeat_enabled: true,
            heartbeat_interval_ms: 60_000,
            heartbeat_tolerance_ms: 30_000,
            renew_threshold_ms: 60_000,
            claim_retry_limit: 3,
            claim_retry_base_backoff_ms: 100,
            claim_retry_max_backoff_ms: 5_000,
            claim_retry_jitter_ratio: 0.3,
            shutdown_release_file: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(default)]
pub struct PrefetchConfig {
    pub allocator_table: String,
    pub allocator_table_schema: Option<String>,
    pub allocator_id: i64,
    pub block_size: i64,
    pub lock_timeout_ms: u64,
    pub claim_retry_limit: u32,
    pub claim_retry_base_backoff_ms: u64,
    pub claim_retry_max_backoff_ms: u64,
    pub claim_retry_jitter_ratio: f64,
}

impl Default for PrefetchConfig {
    fn default() -> Self {
        Self {
            allocator_table: "snowflake_id_allocator".to_string(),
            allocator_table_schema: None,
            allocator_id: 1,
            block_size: 1024,
            lock_timeout_ms: 5_000,
            claim_retry_limit: 3,
            claim_retry_base_backoff_ms: 100,
            claim_retry_max_backoff_ms: 5_000,
            claim_retry_jitter_ratio: 0.3,
        }
    }
}
