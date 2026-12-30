use ng_storage::{BackendKind, StorageError};
use thiserror::Error;

pub mod cli;
mod preflight;
mod runner;
mod splitter;

mod manifest {
    include!(concat!(env!("OUT_DIR"), "/manifest.rs"));
}

pub use manifest::{EmbeddedScript, EXPECTED_FUNCTIONS, EXPECTED_TABLES, SCRIPTS};
pub use runner::{AdoptReport, MigrationReport, MigrationRunner, MigrationStatus};
pub use splitter::split_script;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    PostgreSql,
    MySql,
    MsSql,
}

impl Dialect {
    pub fn key(self) -> &'static str {
        match self {
            Self::PostgreSql => "postgresql",
            Self::MySql => "mysql",
            Self::MsSql => "mssql",
        }
    }

    pub fn parse(value: &str) -> Result<Self, MigrationError> {
        match value.trim().to_ascii_lowercase().as_str() {
            "postgresql" | "postgres" | "pg" => Ok(Self::PostgreSql),
            "mysql" => Ok(Self::MySql),
            "mssql" | "sqlserver" | "sql-server" => Ok(Self::MsSql),
            other => Err(MigrationError::UnsupportedDialect(other.to_string())),
        }
    }

    pub fn from_backend(backend: &BackendKind) -> Result<Self, MigrationError> {
        match backend {
            BackendKind::PostgreSql => Ok(Self::PostgreSql),
            BackendKind::MySql => Ok(Self::MySql),
            BackendKind::MsSql => Ok(Self::MsSql),
            other => Err(MigrationError::UnsupportedDialect(other.to_string())),
        }
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum MigrationError {
    #[error("storage error: {0}")]
    Storage(#[from] StorageError),
    #[error("migration error: {0}")]
    Message(String),
    #[error(
        "checksum mismatch for script[{script_id}]: applied={applied}, embedded={expected}"
    )]
    ChecksumMismatch {
        script_id: String,
        applied: String,
        expected: String,
    },
    #[error("adopt preflight failed, missing: {0}")]
    PreflightMissing(String),
    #[error("unsupported migration dialect: {0}")]
    UnsupportedDialect(String),
    #[error("script[{script_id}] failed at statement {statement}: {message}")]
    ScriptFailed {
        script_id: String,
        statement: usize,
        message: String,
    },
}

/// Returns embedded scripts for the dialect in explicit manifest order.
pub fn scripts_for(dialect: Dialect) -> Vec<&'static EmbeddedScript> {
    SCRIPTS
        .iter()
        .filter(|script| script.dialect == dialect.key())
        .collect()
}
