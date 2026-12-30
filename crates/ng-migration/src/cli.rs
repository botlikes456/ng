use ng_storage::{BackendKind, StorageConfig};

use crate::runner::MigrationRunner;
use crate::{Dialect, MigrationError};

fn usage() -> String {
    "usage: ng-migrate <migrate|status|verify|adopt|dry-run> --dialect <postgresql|mysql|mssql> [--url <url> | --host <host> --port <port> --database <db> --username <user> --password <password>] [base options]"
        .to_string()
}

fn parse_args(args: &[String]) -> Result<(String, StorageConfig), MigrationError> {
    if args.is_empty() {
        return Err(MigrationError::Message(usage()));
    }
    let command = args[0].clone();
    if !matches!(
        command.as_str(),
        "migrate" | "status" | "verify" | "adopt" | "dry-run" | "dry_run"
    ) {
        return Err(MigrationError::Message(format!(
            "unknown command[{command}]; {}",
            usage()
        )));
    }
    let mut dialect: Option<Dialect> = None;
    let mut config = StorageConfig::new(BackendKind::PostgreSql);
    let mut options = config.params.clone();
    let mut index = 1;
    while index < args.len() {
        let flag = args[index].as_str();
        let value = args
            .get(index + 1)
            .ok_or_else(|| MigrationError::Message(format!("missing value for {flag}")))?;
        match flag {
            "--dialect" => dialect = Some(Dialect::parse(value)?),
            "--url" => {
                config.params.insert("url".to_string(), value.clone());
            }
            "--host" => config.host = Some(value.clone()),
            "--port" => {
                config.port = Some(value.parse::<u16>().map_err(|error| {
                    MigrationError::Message(format!("invalid port[{value}]: {error}"))
                })?);
            }
            "--database" => config.database = Some(value.clone()),
            "--username" => config.username = Some(value.clone()),
            "--password" => config.password = Some(value.clone()),
            "--params" => {
                if let Some((key, param_value)) = value.split_once('=') {
                    options.insert(key.trim().to_ascii_lowercase(), param_value.to_string());
                } else {
                    return Err(MigrationError::Message(format!(
                        "invalid --params value[{value}], expected key=value"
                    )));
                }
            }
            other => {
                return Err(MigrationError::Message(format!("unknown option[{other}]")));
            }
        }
        index += 2;
    }
    let dialect = dialect
        .ok_or_else(|| MigrationError::Message("--dialect is required".to_string()))?;
    config.backend = match dialect {
        Dialect::PostgreSql => BackendKind::PostgreSql,
        Dialect::MySql => BackendKind::MySql,
        Dialect::MsSql => BackendKind::MsSql,
    };
    config.params.extend(options);
    Ok((command, config))
}

pub async fn run_cli(args: Vec<String>) -> Result<String, MigrationError> {
    let (command, config) = parse_args(&args)?;
    let runner = MigrationRunner::connect(&config).await?;
    match command.as_str() {
        "migrate" => {
            let report = runner.migrate().await?;
            Ok(format!(
                "applied={} skipped={}\n{}",
                report.applied.len(),
                report.skipped,
                report.applied.join("\n")
            ))
        }
        "status" => {
            let status = runner.status().await?;
            Ok(format!(
                "applied={} pending={} mismatched={}\n{}\n{}\n{}",
                status.applied.len(),
                status.pending.len(),
                status.mismatched.len(),
                status.applied.join("\n"),
                status.pending.join("\n"),
                status.mismatched.join("\n")
            ))
        }
        "verify" => {
            runner.verify().await?;
            Ok("verified".to_string())
        }
        "adopt" => {
            let report = runner.adopt().await?;
            Ok(format!(
                "recorded={} already_recorded={}",
                report.recorded, report.already_recorded
            ))
        }
        "dry-run" | "dry_run" => {
            let pending = runner.dry_run().await?;
            Ok(format!("pending={}\n{}", pending.len(), pending.join("\n")))
        }
        other => Err(MigrationError::Message(format!("unknown command[{other}]"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn parse_args_covers_flags_and_errors() {
        let (command, config) = parse_args(&args(&[
            "migrate",
            "--dialect",
            "mysql",
            "--host",
            "localhost",
            "--port",
            "3306",
            "--database",
            "db",
            "--username",
            "user",
            "--password",
            "pass",
            "--params",
            "ssl=true",
            "--url",
            "ignored",
        ]))
        .unwrap();
        assert_eq!(command, "migrate");
        assert_eq!(config.backend, BackendKind::MySql);
        assert_eq!(config.host.as_deref(), Some("localhost"));
        assert_eq!(config.port, Some(3306));
        assert_eq!(config.database.as_deref(), Some("db"));
        assert_eq!(config.username.as_deref(), Some("user"));
        assert_eq!(config.password.as_deref(), Some("pass"));
        assert_eq!(config.param("ssl"), Some("true"));
        assert_eq!(config.param("url"), Some("ignored"));

        assert!(parse_args(&[]).is_err());
        assert!(parse_args(&args(&["unknown"])).is_err());
        assert!(parse_args(&args(&["migrate"])).is_err());
        assert!(parse_args(&args(&["migrate", "--dialect"])).is_err());
        assert!(parse_args(&args(&["migrate", "--dialect", "oracle"])).is_err());
        assert!(parse_args(&args(&["migrate", "--dialect", "mysql", "--port", "bad"])).is_err());
        assert!(parse_args(&args(&["migrate", "--dialect", "mysql", "--params", "bad"])).is_err());
        assert!(parse_args(&args(&["migrate", "--dialect", "mysql", "--bogus", "x"])).is_err());
        let (_, config) = parse_args(&args(&["status", "--dialect", "mssql", "--url", "mssql://x"]))
            .unwrap();
        assert_eq!(config.backend, BackendKind::MsSql);
    }

    #[tokio::test]
    async fn run_cli_reports_usage_and_connection_errors() {
        assert!(run_cli(Vec::new()).await.is_err());
        assert!(run_cli(args(&["bogus"])).await.is_err());
        let error = run_cli(args(&[
            "status",
            "--dialect",
            "mongodb",
        ]))
        .await
        .unwrap_err();
        assert!(matches!(error, MigrationError::UnsupportedDialect(_)));
        let error = run_cli(args(&[
            "status",
            "--dialect",
            "postgresql",
            "--url",
            "postgres://invalid:invalid@127.0.0.1:1/none",
        ]))
        .await
        .unwrap_err();
        assert!(matches!(error, MigrationError::Storage(_)));
    }
}
