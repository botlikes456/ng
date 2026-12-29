use std::fmt::{Display, Formatter};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogLevel {
    Fatal,
    Error,
    Warn,
    Info,
    Debug,
}

impl LogLevel {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_uppercase().as_str() {
            "FATAL" => Some(Self::Fatal),
            "ERROR" => Some(Self::Error),
            "WARN" | "WARNING" => Some(Self::Warn),
            "INFO" => Some(Self::Info),
            "DEBUG" => Some(Self::Debug),
            _ => None,
        }
    }
}

impl Display for LogLevel {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Fatal => "FATAL",
            Self::Error => "ERROR",
            Self::Warn => "WARN",
            Self::Info => "INFO",
            Self::Debug => "DEBUG",
        })
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum LoggingError {
    #[error("invalid value[{value}] for logger setting[{variable}]")]
    InvalidValue { variable: String, value: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoggerSettings {
    pub level: LogLevel,
    pub to_file: bool,
    pub file: String,
    pub file_size: u64,
    pub file_backup_count: u32,
    pub file_encoding: String,
    pub json_format: bool,
    pub format: String,
    pub default_datazone: String,
}

impl Default for LoggerSettings {
    fn default() -> Self {
        Self {
            level: LogLevel::Error,
            to_file: false,
            file: "temp/rotating.log".to_string(),
            file_size: 10_242_880,
            file_backup_count: 5,
            file_encoding: "utf-8".to_string(),
            json_format: false,
            format: "%(asctime)s - %(tenant)s - %(process)d - %(threadName)s - %(name)s - %(levelname)s - %(message)s".to_string(),
            default_datazone: "watchmen".to_string(),
        }
    }
}

impl LoggerSettings {
    /// Loads logger settings from `LOGGER_*` environment variables with upstream defaults.
    pub fn from_env() -> Result<Self, LoggingError> {
        Self::from_lookup(&|name| std::env::var(name).ok())
    }

    pub fn from_lookup(get: &dyn Fn(&str) -> Option<String>) -> Result<Self, LoggingError> {
        let mut settings = Self::default();
        if let Some(value) = get("LOGGER_LEVEL") {
            settings.level = LogLevel::parse(&value).ok_or_else(|| LoggingError::InvalidValue {
                variable: "LOGGER_LEVEL".to_string(),
                value: value.clone(),
            })?;
        }
        if let Some(value) = get("LOGGER_TO_FILE") {
            settings.to_file = parse_bool("LOGGER_TO_FILE", &value)?;
        }
        if let Some(value) = get("LOGGER_FILE") {
            settings.file = value;
        }
        if let Some(value) = get("LOGGER_FILE_SIZE") {
            settings.file_size = parse_number("LOGGER_FILE_SIZE", &value)?;
        }
        if let Some(value) = get("LOGGER_FILE_BACKUP_COUNT") {
            settings.file_backup_count = parse_number("LOGGER_FILE_BACKUP_COUNT", &value)?;
        }
        if let Some(value) = get("LOGGER_FILE_ENCODING") {
            settings.file_encoding = value;
        }
        if let Some(value) = get("LOGGER_JSON_FORMAT") {
            settings.json_format = parse_bool("LOGGER_JSON_FORMAT", &value)?;
        }
        if let Some(value) = get("LOGGER_FORMAT") {
            settings.format = value;
        }
        if let Some(value) = get("LOGGER_DEFAULT_DATAZONE") {
            settings.default_datazone = value;
        }
        Ok(settings)
    }
}

fn parse_bool(variable: &str, value: &str) -> Result<bool, LoggingError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(LoggingError::InvalidValue {
            variable: variable.to_string(),
            value: value.to_string(),
        }),
    }
}

fn parse_number<T: std::str::FromStr>(variable: &str, value: &str) -> Result<T, LoggingError> {
    value.trim().parse::<T>().map_err(|_| LoggingError::InvalidValue {
        variable: variable.to_string(),
        value: value.to_string(),
    })
}

pub fn log_level_to_tracing(level: LogLevel) -> tracing::Level {
    match level {
        LogLevel::Fatal | LogLevel::Error => tracing::Level::ERROR,
        LogLevel::Warn => tracing::Level::WARN,
        LogLevel::Info => tracing::Level::INFO,
        LogLevel::Debug => tracing::Level::DEBUG,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn log_level_parse_display_and_tracing_mapping() {
        for (text, level, display) in [
            ("fatal", LogLevel::Fatal, "FATAL"),
            ("ERROR", LogLevel::Error, "ERROR"),
            ("warn", LogLevel::Warn, "WARN"),
            ("warning", LogLevel::Warn, "WARN"),
            ("info", LogLevel::Info, "INFO"),
            ("debug", LogLevel::Debug, "DEBUG"),
        ] {
            let parsed = LogLevel::parse(text).unwrap();
            assert_eq!(parsed, level);
            assert_eq!(parsed.to_string(), display);
        }
        assert_eq!(LogLevel::parse("trace"), None);
        assert_eq!(log_level_to_tracing(LogLevel::Fatal), tracing::Level::ERROR);
        assert_eq!(log_level_to_tracing(LogLevel::Error), tracing::Level::ERROR);
        assert_eq!(log_level_to_tracing(LogLevel::Warn), tracing::Level::WARN);
        assert_eq!(log_level_to_tracing(LogLevel::Info), tracing::Level::INFO);
        assert_eq!(log_level_to_tracing(LogLevel::Debug), tracing::Level::DEBUG);
    }

    #[test]
    fn logger_settings_defaults_and_env_lookup() {
        let defaults = LoggerSettings::default();
        assert_eq!(defaults.level, LogLevel::Error);
        assert!(!defaults.to_file);
        assert_eq!(defaults.file, "temp/rotating.log");
        assert_eq!(defaults.file_size, 10_242_880);
        assert_eq!(defaults.file_backup_count, 5);
        assert_eq!(defaults.file_encoding, "utf-8");
        assert!(!defaults.json_format);
        assert!(defaults.format.contains("%(tenant)s"));
        assert_eq!(defaults.default_datazone, "watchmen");

        let empty = LoggerSettings::from_lookup(&|_| None).unwrap();
        assert_eq!(empty, defaults);

        let values = HashMap::from([
            ("LOGGER_LEVEL", "debug"),
            ("LOGGER_TO_FILE", "yes"),
            ("LOGGER_FILE", "logs/a.log"),
            ("LOGGER_FILE_SIZE", "42"),
            ("LOGGER_FILE_BACKUP_COUNT", "7"),
            ("LOGGER_FILE_ENCODING", "utf-8"),
            ("LOGGER_JSON_FORMAT", "on"),
            ("LOGGER_FORMAT", "fmt"),
            ("LOGGER_DEFAULT_DATAZONE", "zone"),
        ]);
        let loaded = LoggerSettings::from_lookup(&|name| values.get(name).map(|v| v.to_string())).unwrap();
        assert_eq!(loaded.level, LogLevel::Debug);
        assert!(loaded.to_file);
        assert_eq!(loaded.file, "logs/a.log");
        assert_eq!(loaded.file_size, 42);
        assert_eq!(loaded.file_backup_count, 7);
        assert!(loaded.json_format);
        assert_eq!(loaded.format, "fmt");
        assert_eq!(loaded.default_datazone, "zone");

        let error = LoggerSettings::from_lookup(&|name| {
            (name == "LOGGER_LEVEL").then(|| "nope".to_string())
        })
        .unwrap_err();
        assert!(error.to_string().contains("LOGGER_LEVEL"));
        let bool_error = LoggerSettings::from_lookup(&|name| {
            (name == "LOGGER_TO_FILE").then(|| "maybe".to_string())
        })
        .unwrap_err();
        assert!(bool_error.to_string().contains("LOGGER_TO_FILE"));
        let size_error = LoggerSettings::from_lookup(&|name| {
            (name == "LOGGER_FILE_SIZE").then(|| "x".to_string())
        })
        .unwrap_err();
        assert!(size_error.to_string().contains("LOGGER_FILE_SIZE"));

        let false_values = HashMap::from([
            ("LOGGER_TO_FILE", "false"),
            ("LOGGER_JSON_FORMAT", "0"),
        ]);
        let loaded = LoggerSettings::from_lookup(&|name| false_values.get(name).map(|v| v.to_string())).unwrap();
        assert!(!loaded.to_file);
        assert!(!loaded.json_format);
        let backup_error = LoggerSettings::from_lookup(&|name| {
            (name == "LOGGER_FILE_BACKUP_COUNT").then(|| "x".to_string())
        })
        .unwrap_err();
        assert!(backup_error.to_string().contains("LOGGER_FILE_BACKUP_COUNT"));
        let json_error = LoggerSettings::from_lookup(&|name| {
            (name == "LOGGER_JSON_FORMAT").then(|| "maybe".to_string())
        })
        .unwrap_err();
        assert!(json_error.to_string().contains("LOGGER_JSON_FORMAT"));

        assert_eq!(LoggerSettings::from_env().unwrap().level, LogLevel::Error);
    }
}
