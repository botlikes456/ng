use std::time::Duration;

use rand::Rng;

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub enum LoopExecutionMode {
    #[default]
    Sequential,
    Parallel {
        max_concurrency: usize,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct RetryConfig {
    pub enabled: bool,
    pub times: u32,
    pub base_interval_ms: u64,
    pub force_after_retries: bool,
    pub jitter_ratio: f64,
    pub minimum_interval_ms: u64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            times: 3,
            base_interval_ms: 10,
            force_after_retries: true,
            jitter_ratio: 0.3,
            minimum_interval_ms: 5,
        }
    }
}

impl RetryConfig {
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let exponential = self
            .base_interval_ms
            .saturating_mul(1u64 << attempt.min(20));
        let jitter = (exponential as f64 * self.jitter_ratio).round() as i64;
        let offset = if jitter > 0 {
            rand::thread_rng().gen_range(-jitter..=jitter)
        } else {
            0
        };
        let interval = (exponential as i64 + offset).max(self.minimum_interval_ms as i64);
        Duration::from_millis(interval.max(0) as u64)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct KernelConfig {
    pub decrypt_factor_value: bool,
    pub loop_execution: LoopExecutionMode,
    pub retry: RetryConfig,
    pub recursion_limit: usize,
    pub monitor_log_async: bool,
    pub monitor_log_error_only: bool,
    pub standard_writer_timeout_secs: u64,
    pub monitor_log_topic_name: String,
}

impl Default for KernelConfig {
    fn default() -> Self {
        Self {
            decrypt_factor_value: false,
            loop_execution: LoopExecutionMode::Sequential,
            retry: RetryConfig::default(),
            recursion_limit: 900,
            monitor_log_async: false,
            monitor_log_error_only: false,
            standard_writer_timeout_secs: 60,
            monitor_log_topic_name: "raw_pipeline_monitor_log".to_string(),
        }
    }
}

impl KernelConfig {
    pub fn with_loop_parallel(mut self, max_concurrency: usize) -> Self {
        self.loop_execution = LoopExecutionMode::Parallel {
            max_concurrency: max_concurrency.max(1),
        };
        self
    }

    pub fn with_decrypt_factor_value(mut self, decrypt: bool) -> Self {
        self.decrypt_factor_value = decrypt;
        self
    }

    pub fn with_monitor_log_error_only(mut self, error_only: bool) -> Self {
        self.monitor_log_error_only = error_only;
        self
    }

    pub fn with_monitor_log_async(mut self, async_log: bool) -> Self {
        self.monitor_log_async = async_log;
        self
    }

    pub fn with_recursion_limit(mut self, limit: usize) -> Self {
        self.recursion_limit = limit;
        self
    }
}
