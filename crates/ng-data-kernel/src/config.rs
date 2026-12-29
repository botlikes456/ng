use std::env;
use std::fs;
use std::path::Path;

use serde::Deserialize;

use ng_model::DataSourceType;
use ng_storage::{BackendKind, StorageConfig};

use crate::DataError;

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub snowflake_id: SnowflakeIdConfig,
    pub cache: CacheSettings,
    pub meta_storage: MetaStorageSettings,
    pub super_admin: SuperAdminSettings,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct CacheSettings {
    pub enabled: bool,
    pub heartbeat_enabled: bool,
    pub heartbeat_interval_seconds: u64,
}

impl Default for CacheSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            heartbeat_enabled: true,
            heartbeat_interval_seconds: 60,
        }
    }
}

impl CacheSettings {
    pub fn validate(&self) -> Result<(), DataError> {
        if self.heartbeat_interval_seconds == 0 {
            return Err(DataError::invalid_config(
                "cache.heartbeat_interval_seconds must be greater than 0",
            ));
        }
        Ok(())
    }

    pub fn heartbeat_interval(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.heartbeat_interval_seconds)
    }
}

fn default_meta_storage_type() -> DataSourceType {
    DataSourceType::Mysql
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(default)]
pub struct MetaStorageSettings {
    #[serde(rename = "type")]
    pub storage_type: DataSourceType,
    pub username: String,
    pub password: String,
    pub host: String,
    pub port: u16,
    pub name: String,
    pub echo: bool,
    pub ssl: bool,
    pub ssl_ca: String,
    pub ssl_client_cert: String,
    pub ssl_client_key: String,
    pub sid: String,
}

impl Default for MetaStorageSettings {
    fn default() -> Self {
        Self {
            storage_type: default_meta_storage_type(),
            username: "watchmen".to_string(),
            password: "watchmen".to_string(),
            host: "localhost".to_string(),
            port: 3306,
            name: "watchmen".to_string(),
            echo: false,
            ssl: false,
            ssl_ca: String::new(),
            ssl_client_cert: String::new(),
            ssl_client_key: String::new(),
            sid: String::new(),
        }
    }
}

pub fn meta_backend_kind(storage_type: DataSourceType) -> Result<BackendKind, DataError> {
    match storage_type {
        DataSourceType::Postgresql | DataSourceType::Snowflake => Ok(BackendKind::PostgreSql),
        DataSourceType::Mysql => Ok(BackendKind::MySql),
        DataSourceType::Oracle => Ok(BackendKind::Oracle),
        DataSourceType::Mssql => Ok(BackendKind::MsSql),
        DataSourceType::Mongodb => Ok(BackendKind::MongoDb),
        other => Err(DataError::invalid_config(format!(
            "meta storage type[{}] is not supported",
            other.as_str()
        ))),
    }
}

impl MetaStorageSettings {
    pub fn validate(&self) -> Result<(), DataError> {
        meta_backend_kind(self.storage_type).map(|_| ())
    }

    pub fn to_storage_config(&self) -> Result<StorageConfig, DataError> {
        let backend = meta_backend_kind(self.storage_type)?;
        let mut config = StorageConfig::new(backend);
        config.host = Some(self.host.clone());
        config.port = Some(self.port);
        config.database = Some(self.name.clone());
        config.username = Some(self.username.clone());
        config.password = Some(self.password.clone());
        if self.echo {
            config.params.insert("echo".to_string(), "true".to_string());
        }
        if self.ssl {
            config.params.insert("ssl".to_string(), "true".to_string());
        }
        if !self.ssl_ca.trim().is_empty() {
            config.params.insert("ssl_ca".to_string(), self.ssl_ca.trim().to_string());
        }
        if !self.ssl_client_cert.trim().is_empty() {
            config
                .params
                .insert("ssl_client_cert".to_string(), self.ssl_client_cert.trim().to_string());
        }
        if !self.ssl_client_key.trim().is_empty() {
            config
                .params
                .insert("ssl_client_key".to_string(), self.ssl_client_key.trim().to_string());
        }
        if !self.sid.trim().is_empty() {
            config.params.insert("sid".to_string(), self.sid.trim().to_string());
        }
        Ok(config)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct SuperAdminSettings {
    pub tenant_id: String,
    pub user_id: String,
    pub user_name: String,
    pub nick_name: String,
}

impl Default for SuperAdminSettings {
    fn default() -> Self {
        Self {
            tenant_id: "1".to_string(),
            user_id: "1".to_string(),
            user_name: "imma-super".to_string(),
            nick_name: "IMMA Super".to_string(),
        }
    }
}

fn parse_env_bool(name: &str, value: &str) -> Result<bool, DataError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(DataError::invalid_config(format!(
            "invalid boolean for {name}[{value}]"
        ))),
    }
}

fn parse_env_number<T: std::str::FromStr>(name: &str, value: &str) -> Result<T, DataError> {
    value.trim().parse::<T>().map_err(|_| {
        DataError::invalid_config(format!("invalid number for {name}[{value}]"))
    })
}

fn parse_storage_type_env(value: &str) -> Option<DataSourceType> {
    match value.trim().to_ascii_lowercase().as_str() {
        "mysql" => Some(DataSourceType::Mysql),
        "oracle" => Some(DataSourceType::Oracle),
        "mongodb" => Some(DataSourceType::Mongodb),
        "mssql" => Some(DataSourceType::Mssql),
        "postgresql" => Some(DataSourceType::Postgresql),
        "snowflake" => Some(DataSourceType::Snowflake),
        "oss" => Some(DataSourceType::Oss),
        "dynamodb" => Some(DataSourceType::Dynamodb),
        "s3" => Some(DataSourceType::S3),
        "adls" => Some(DataSourceType::Adls),
        "dsql" => Some(DataSourceType::Dsql),
        _ => None,
    }
}

impl AppConfig {
    pub fn validate(&self) -> Result<(), DataError> {
        self.snowflake_id.validate()?;
        self.cache.validate()?;
        self.meta_storage.validate()?;
        Ok(())
    }

    pub fn from_toml_str(content: &str) -> Result<Self, DataError> {
        let config: Self = toml::from_str(content).map_err(|error| {
            DataError::invalid_config(format!("failed to parse config: {error}"))
        })?;
        config.validate()?;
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
        let mut config = Self::from_path(path)?;
        config.apply_env_overrides(&|name| env::var(name).ok())?;
        config.validate()?;
        Ok(config)
    }

    /// Applies upstream-compatible environment variables over file values.
    pub fn apply_env_overrides(
        &mut self,
        get: &dyn Fn(&str) -> Option<String>,
    ) -> Result<(), DataError> {
        if let Some(value) = get("KERNEL_CACHE") {
            self.cache.enabled = parse_env_bool("KERNEL_CACHE", &value)?;
        }
        if let Some(value) = get("KERNEL_CACHE_HEART_BEAT") {
            self.cache.heartbeat_enabled =
                parse_env_bool("KERNEL_CACHE_HEART_BEAT", &value)?;
        }
        if let Some(value) = get("KERNEL_CACHE_HEART_BEAT_INTERVAL") {
            self.cache.heartbeat_interval_seconds =
                parse_env_number("KERNEL_CACHE_HEART_BEAT_INTERVAL", &value)?;
        }
        if let Some(value) = get("META_STORAGE_TYPE") {
            self.meta_storage.storage_type = parse_storage_type_env(&value).ok_or_else(|| {
                DataError::invalid_config(format!(
                    "invalid meta storage type for META_STORAGE_TYPE[{value}]"
                ))
            })?;
        }
        if let Some(value) = get("META_STORAGE_USER_NAME") {
            self.meta_storage.username = value;
        }
        if let Some(value) = get("META_STORAGE_PASSWORD") {
            self.meta_storage.password = value;
        }
        if let Some(value) = get("META_STORAGE_HOST") {
            self.meta_storage.host = value;
        }
        if let Some(value) = get("META_STORAGE_PORT") {
            self.meta_storage.port = parse_env_number("META_STORAGE_PORT", &value)?;
        }
        if let Some(value) = get("META_STORAGE_NAME") {
            self.meta_storage.name = value;
        }
        if let Some(value) = get("META_STORAGE_ECHO") {
            self.meta_storage.echo = parse_env_bool("META_STORAGE_ECHO", &value)?;
        }
        if let Some(value) = get("META_STORAGE_SSL") {
            self.meta_storage.ssl = parse_env_bool("META_STORAGE_SSL", &value)?;
        }
        if let Some(value) = get("META_STORAGE_SSL_CA") {
            self.meta_storage.ssl_ca = value;
        }
        if let Some(value) = get("META_STORAGE_SSL_CLIENT_CERT") {
            self.meta_storage.ssl_client_cert = value;
        }
        if let Some(value) = get("META_STORAGE_SSL_CLIENT_KEY") {
            self.meta_storage.ssl_client_key = value;
        }
        if let Some(value) = get("META_STORAGE_SID") {
            self.meta_storage.sid = value;
        }
        if let Some(value) = get("SUPER_ADMIN_TENANT_ID") {
            self.super_admin.tenant_id = value;
        }
        if let Some(value) = get("SUPER_ADMIN_USER_ID") {
            self.super_admin.user_id = value;
        }
        if let Some(value) = get("SUPER_ADMIN_USER_NAME") {
            self.super_admin.user_name = value;
        }
        if let Some(value) = get("SUPER_ADMIN_USER_NICKNAME") {
            self.super_admin.nick_name = value;
        }
        Ok(())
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_path(label: &str) -> std::path::PathBuf {
        let suffix = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        env::temp_dir().join(format!(
            "ng_data_config_{}_{}_{}.toml",
            std::process::id(),
            label,
            suffix
        ))
    }

    #[test]
    fn from_path_reads_valid_file_and_reports_missing_file() {
        let path = temp_path("valid");
        fs::write(&path, "[snowflake_id]\ngeneration_mode = \"prefetch\"\n").unwrap();
        let config = AppConfig::from_path(&path).unwrap();
        assert_eq!(
            config.snowflake_id.generation_mode,
            SnowflakeGenerationMode::Prefetch
        );
        let _ = fs::remove_file(&path);

        let missing = temp_path("missing");
        let error = AppConfig::from_path(&missing).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("failed to read config"));
        assert!(message.contains(missing.display().to_string().as_str()));
    }

    #[test]
    fn from_path_propagates_toml_validation_errors() {
        let path = temp_path("invalid");
        fs::write(
            &path,
            "[snowflake_id.prefetch]\nblock_size = 0\n",
        )
        .unwrap();
        let error = AppConfig::from_path(&path).unwrap_err();
        assert!(error.to_string().contains("block_size[0]"));
        let _ = fs::remove_file(&path);

        let path = temp_path("parse_error");
        fs::write(&path, "[snowflake_id\n").unwrap();
        let error = AppConfig::from_path(&path).unwrap_err();
        assert!(error.to_string().contains("failed to parse config"));
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn load_default_uses_env_override_and_default_path() {
        let path = temp_path("env");
        fs::write(
            &path,
            "[snowflake_id]\nswitch_watermark_enabled = true\n",
        )
        .unwrap();

        // SAFETY: this test is the only test in the crate that reads or writes NG_CONFIG.
        unsafe {
            env::set_var("NG_CONFIG", &path);
        }
        let loaded = AppConfig::load_default().unwrap();
        assert!(loaded.snowflake_id.switch_watermark_enabled);

        // Environment overrides apply after file parsing and are validated.
        // SAFETY: this test is the only test in the crate that mutates these variables.
        unsafe {
            env::set_var("KERNEL_CACHE", "not-a-bool");
        }
        let error = AppConfig::load_default().unwrap_err();
        assert!(error.to_string().contains("KERNEL_CACHE"));
        // SAFETY: same single-threaded ownership of the environment variables.
        unsafe {
            env::set_var("KERNEL_CACHE", "false");
            env::set_var("KERNEL_CACHE_HEART_BEAT_INTERVAL", "0");
        }
        let error = AppConfig::load_default().unwrap_err();
        assert!(error.to_string().contains("heartbeat_interval_seconds"));
        // SAFETY: same single-threaded ownership of the environment variables.
        unsafe {
            env::remove_var("KERNEL_CACHE");
            env::remove_var("KERNEL_CACHE_HEART_BEAT_INTERVAL");
            env::remove_var("NG_CONFIG");
        }
        // Unit tests run from the crate root, which has no ng.toml.
        let error = AppConfig::load_default().unwrap_err();
        assert!(error.to_string().contains("ng.toml"));
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn validation_rejects_invalid_worker_slot_settings() {
        let mut config = SnowflakeIdConfig::default();
        config.worker_slot.worker_table = "   ".to_string();
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("worker_table cannot be blank")
        );

        let mut config = SnowflakeIdConfig::default();
        config.worker_slot.heartbeat_interval_ms = 0;
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("heartbeat_interval_ms must be greater than 0")
        );

        let mut config = SnowflakeIdConfig::default();
        config.worker_slot.heartbeat_interval_ms = 1;
        config.worker_slot.heartbeat_tolerance_ms = 1;
        config.worker_slot.renew_threshold_ms = 2;
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("must be strictly less than")
        );

        for (ratio, expected_valid) in [
            (0.0, true),
            (1.0, true),
            (-0.01, false),
            (1.01, false),
            (f64::NAN, false),
            (f64::INFINITY, false),
        ] {
            let mut config = SnowflakeIdConfig::default();
            config.worker_slot.claim_retry_jitter_ratio = ratio;
            assert_eq!(config.validate().is_ok(), expected_valid);
            let mut config = SnowflakeIdConfig::default();
            config.prefetch.claim_retry_jitter_ratio = ratio;
            assert_eq!(config.validate().is_ok(), expected_valid);
        }

        let mut config = SnowflakeIdConfig::default();
        config.worker_slot.claim_retry_base_backoff_ms = 200;
        config.worker_slot.claim_retry_max_backoff_ms = 100;
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("claim_retry_max_backoff_ms must be >= claim_retry_base_backoff_ms")
        );
    }

    #[test]
    fn validation_rejects_invalid_prefetch_settings() {
        let mut config = SnowflakeIdConfig::default();
        config.prefetch.allocator_table = String::new();
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("allocator_table cannot be blank")
        );

        let mut config = SnowflakeIdConfig::default();
        config.prefetch.block_size = 0;
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("block_size[0] must be greater than 0")
        );

        let mut config = SnowflakeIdConfig::default();
        config.prefetch.block_size = -10;
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("block_size[-10] must be greater than 0")
        );

        let mut config = SnowflakeIdConfig::default();
        config.prefetch.lock_timeout_ms = 0;
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("lock_timeout_ms must be greater than 0")
        );

        let mut config = SnowflakeIdConfig::default();
        config.prefetch.claim_retry_base_backoff_ms = 500;
        config.prefetch.claim_retry_max_backoff_ms = 499;
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("claim_retry_max_backoff_ms must be >= claim_retry_base_backoff_ms")
        );
    }

    #[test]
    fn validation_handles_saturating_stale_threshold_and_boundary_values() {
        let mut config = SnowflakeIdConfig::default();
        config.worker_slot.heartbeat_interval_ms = u64::MAX;
        config.worker_slot.heartbeat_tolerance_ms = u64::MAX;
        config.worker_slot.renew_threshold_ms = u64::MAX;
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains(&u64::MAX.to_string())
        );

        let mut config = SnowflakeIdConfig::default();
        config.worker_slot.heartbeat_interval_ms = u64::MAX;
        config.worker_slot.heartbeat_tolerance_ms = u64::MAX;
        config.worker_slot.renew_threshold_ms = u64::MAX - 1;
        config.prefetch.claim_retry_base_backoff_ms = 5_000;
        config.prefetch.claim_retry_max_backoff_ms = 5_000;
        assert_eq!(config.validate(), Ok(()));
    }
}

#[cfg(test)]
mod phase1_tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn default_config_sections_match_upstream_defaults() {
        let config = AppConfig::default();
        assert!(config.cache.enabled);
        assert!(config.cache.heartbeat_enabled);
        assert_eq!(config.cache.heartbeat_interval_seconds, 60);
        assert_eq!(config.cache.heartbeat_interval(), std::time::Duration::from_secs(60));
        assert_eq!(config.meta_storage.storage_type, DataSourceType::Mysql);
        assert_eq!(config.meta_storage.username, "watchmen");
        assert_eq!(config.meta_storage.password, "watchmen");
        assert_eq!(config.meta_storage.host, "localhost");
        assert_eq!(config.meta_storage.port, 3306);
        assert_eq!(config.meta_storage.name, "watchmen");
        assert!(!config.meta_storage.echo);
        assert!(!config.meta_storage.ssl);
        assert_eq!(config.meta_storage.ssl_ca, "");
        assert_eq!(config.meta_storage.ssl_client_cert, "");
        assert_eq!(config.meta_storage.ssl_client_key, "");
        assert_eq!(config.meta_storage.sid, "");
        assert_eq!(config.super_admin.tenant_id, "1");
        assert_eq!(config.super_admin.user_id, "1");
        assert_eq!(config.super_admin.user_name, "imma-super");
        assert_eq!(config.super_admin.nick_name, "IMMA Super");

        let parsed: AppConfig = toml::from_str("").unwrap();
        assert_eq!(parsed, config);
        assert_eq!(config.validate(), Ok(()));
    }

    #[test]
    fn toml_sections_parse_and_validate() {
        let config = AppConfig::from_toml_str(
            r#"
[cache]
enabled = false
heartbeat_enabled = false
heartbeat_interval_seconds = 15

[meta_storage]
type = "postgresql"
host = "db"
port = 5432
name = "app"
username = "u"
password = "p"
echo = true
ssl = true
ssl_ca = " ca.pem "
ssl_client_cert = " cert.pem "
ssl_client_key = " key.pem "
sid = " sid "

[super_admin]
tenant_id = "t1"
user_id = "u1"
user_name = "root"
nick_name = "Root"
"#,
        )
        .unwrap();
        assert!(!config.cache.enabled);
        assert!(!config.cache.heartbeat_enabled);
        assert_eq!(config.cache.heartbeat_interval_seconds, 15);
        assert_eq!(config.meta_storage.storage_type, DataSourceType::Postgresql);
        assert_eq!(config.meta_storage.host, "db");
        assert_eq!(config.meta_storage.port, 5432);
        assert_eq!(config.meta_storage.name, "app");
        assert_eq!(config.meta_storage.username, "u");
        assert_eq!(config.meta_storage.password, "p");
        assert!(config.meta_storage.echo);
        assert!(config.meta_storage.ssl);
        assert_eq!(config.meta_storage.ssl_ca, " ca.pem ");
        assert_eq!(config.super_admin.tenant_id, "t1");
        assert_eq!(config.super_admin.user_id, "u1");
        assert_eq!(config.super_admin.user_name, "root");
        assert_eq!(config.super_admin.nick_name, "Root");

        let invalid_interval = AppConfig::from_toml_str(
            "[cache]\nheartbeat_interval_seconds = 0\n",
        )
        .unwrap_err();
        assert!(invalid_interval.to_string().contains("heartbeat_interval_seconds"));

        let invalid_type = AppConfig::from_toml_str(
            "[meta_storage]\ntype = \"s3\"\n",
        )
        .unwrap_err();
        assert!(invalid_type.to_string().contains("meta storage type[s3]"));

        let unknown_type = AppConfig::from_toml_str(
            "[meta_storage]\ntype = \"clickhouse\"\n",
        )
        .unwrap_err();
        assert!(unknown_type.to_string().contains("meta storage type[unknown]"));
    }

    #[test]
    fn meta_storage_to_storage_config_maps_backends_and_options() {
        let mut settings = MetaStorageSettings::default();
        let config = settings.to_storage_config().unwrap();
        assert_eq!(config.backend, BackendKind::MySql);
        assert_eq!(config.host.as_deref(), Some("localhost"));
        assert_eq!(config.port, Some(3306));
        assert_eq!(config.database.as_deref(), Some("watchmen"));
        assert_eq!(config.username.as_deref(), Some("watchmen"));
        assert_eq!(config.password.as_deref(), Some("watchmen"));
        assert!(config.params.is_empty());

        settings.echo = true;
        settings.ssl = true;
        settings.ssl_ca = " ca ".to_string();
        settings.ssl_client_cert = " cert ".to_string();
        settings.ssl_client_key = " key ".to_string();
        settings.sid = " sid ".to_string();
        let config = settings.to_storage_config().unwrap();
        assert_eq!(config.params.get("echo").map(String::as_str), Some("true"));
        assert_eq!(config.params.get("ssl").map(String::as_str), Some("true"));
        assert_eq!(config.params.get("ssl_ca").map(String::as_str), Some("ca"));
        assert_eq!(
            config.params.get("ssl_client_cert").map(String::as_str),
            Some("cert")
        );
        assert_eq!(
            config.params.get("ssl_client_key").map(String::as_str),
            Some("key")
        );
        assert_eq!(config.params.get("sid").map(String::as_str), Some("sid"));

        settings.echo = false;
        settings.ssl = false;
        settings.ssl_ca = "  ".to_string();
        settings.ssl_client_cert = String::new();
        settings.ssl_client_key = String::new();
        settings.sid = String::new();
        let config = settings.to_storage_config().unwrap();
        assert!(config.params.is_empty());

        for (storage_type, expected) in [
            (DataSourceType::Postgresql, BackendKind::PostgreSql),
            (DataSourceType::Snowflake, BackendKind::PostgreSql),
            (DataSourceType::Mysql, BackendKind::MySql),
            (DataSourceType::Oracle, BackendKind::Oracle),
            (DataSourceType::Mssql, BackendKind::MsSql),
            (DataSourceType::Mongodb, BackendKind::MongoDb),
        ] {
            let settings = MetaStorageSettings {
                storage_type,
                ..MetaStorageSettings::default()
            };
            assert_eq!(settings.to_storage_config().unwrap().backend, expected);
        }
        for storage_type in [
            DataSourceType::Oss,
            DataSourceType::Dynamodb,
            DataSourceType::S3,
            DataSourceType::Adls,
            DataSourceType::Dsql,
            DataSourceType::Unknown,
        ] {
            let settings = MetaStorageSettings {
                storage_type,
                ..MetaStorageSettings::default()
            };
            assert!(settings.to_storage_config().is_err());
            assert!(settings.validate().is_err());
        }
    }

    #[test]
    fn env_overrides_beat_file_values_and_report_invalid_values() {
        let mut config = AppConfig::default();
        let vars = HashMap::from([
            ("KERNEL_CACHE", "0"),
            ("KERNEL_CACHE_HEART_BEAT", "no"),
            ("KERNEL_CACHE_HEART_BEAT_INTERVAL", "30"),
            ("META_STORAGE_TYPE", "POSTGRESQL"),
            ("META_STORAGE_USER_NAME", "env_user"),
            ("META_STORAGE_PASSWORD", "env_pw"),
            ("META_STORAGE_HOST", "env_host"),
            ("META_STORAGE_PORT", "5432"),
            ("META_STORAGE_NAME", "env_db"),
            ("META_STORAGE_ECHO", "yes"),
            ("META_STORAGE_SSL", "on"),
            ("META_STORAGE_SSL_CA", "ca"),
            ("META_STORAGE_SSL_CLIENT_CERT", "cert"),
            ("META_STORAGE_SSL_CLIENT_KEY", "key"),
            ("META_STORAGE_SID", "sid"),
            ("SUPER_ADMIN_TENANT_ID", "env_t"),
            ("SUPER_ADMIN_USER_ID", "env_u"),
            ("SUPER_ADMIN_USER_NAME", "env_name"),
            ("SUPER_ADMIN_USER_NICKNAME", "Env Nick"),
        ]);
        config
            .apply_env_overrides(&|name| vars.get(name).map(|value| value.to_string()))
            .unwrap();
        assert!(!config.cache.enabled);
        assert!(!config.cache.heartbeat_enabled);
        assert_eq!(config.cache.heartbeat_interval_seconds, 30);
        assert_eq!(config.meta_storage.storage_type, DataSourceType::Postgresql);
        assert_eq!(config.meta_storage.username, "env_user");
        assert_eq!(config.meta_storage.password, "env_pw");
        assert_eq!(config.meta_storage.host, "env_host");
        assert_eq!(config.meta_storage.port, 5432);
        assert_eq!(config.meta_storage.name, "env_db");
        assert!(config.meta_storage.echo);
        assert!(config.meta_storage.ssl);
        assert_eq!(config.meta_storage.ssl_ca, "ca");
        assert_eq!(config.meta_storage.ssl_client_cert, "cert");
        assert_eq!(config.meta_storage.ssl_client_key, "key");
        assert_eq!(config.meta_storage.sid, "sid");
        assert_eq!(config.super_admin.tenant_id, "env_t");
        assert_eq!(config.super_admin.user_id, "env_u");
        assert_eq!(config.super_admin.user_name, "env_name");
        assert_eq!(config.super_admin.nick_name, "Env Nick");

        let mut unchanged = AppConfig::default();
        unchanged.apply_env_overrides(&|_| None).unwrap();
        assert_eq!(unchanged, AppConfig::default());

        for (name, value, expected) in [
            ("KERNEL_CACHE", "maybe", "boolean for KERNEL_CACHE"),
            ("KERNEL_CACHE_HEART_BEAT", "maybe", "boolean for KERNEL_CACHE_HEART_BEAT"),
            (
                "KERNEL_CACHE_HEART_BEAT_INTERVAL",
                "x",
                "number for KERNEL_CACHE_HEART_BEAT_INTERVAL",
            ),
            ("META_STORAGE_TYPE", "clickhouse", "invalid meta storage type"),
            ("META_STORAGE_PORT", "x", "number for META_STORAGE_PORT"),
            ("META_STORAGE_ECHO", "x", "boolean for META_STORAGE_ECHO"),
            ("META_STORAGE_SSL", "x", "boolean for META_STORAGE_SSL"),
        ] {
            let mut config = AppConfig::default();
            let error = config
                .apply_env_overrides(&|key| (key == name).then(|| value.to_string()))
                .unwrap_err();
            assert!(error.to_string().contains(expected));
        }
    }

    #[test]
    fn storage_type_env_parser_covers_all_variants() {
        for (text, expected) in [
            ("mysql", DataSourceType::Mysql),
            ("oracle", DataSourceType::Oracle),
            ("mongodb", DataSourceType::Mongodb),
            ("mssql", DataSourceType::Mssql),
            ("postgresql", DataSourceType::Postgresql),
            ("snowflake", DataSourceType::Snowflake),
            ("oss", DataSourceType::Oss),
            ("dynamodb", DataSourceType::Dynamodb),
            ("s3", DataSourceType::S3),
            ("adls", DataSourceType::Adls),
            ("dsql", DataSourceType::Dsql),
        ] {
            assert_eq!(parse_storage_type_env(text), Some(expected));
        }
        assert_eq!(parse_storage_type_env("other"), None);
    }
}
