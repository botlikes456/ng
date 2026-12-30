use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use ng_backend::raw::{RawSqlConnection, connect_raw};
use ng_migration::{Dialect, MigrationError, MigrationRunner, scripts_for};
use ng_storage::{BackendKind, StorageConfig};

fn unique_schema() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    format!("ng_mig_{}_{}", std::process::id(), nanos % 1_000_000_000)
}

fn with_search_path(url: &str, schema: &str) -> String {
    let separator = if url.contains('?') { '&' } else { '?' };
    format!("{url}{separator}options=-c%20search_path%3D{schema}")
}

#[tokio::test]
async fn postgres_live_migrate_verify_and_adopt() {
    let Ok(url) = std::env::var("NG_TEST_POSTGRES_URL") else {
        return;
    };
    let base_config = {
        let mut config = StorageConfig::new(BackendKind::PostgreSql);
        config.params.insert("url".to_string(), url.clone());
        config
    };
    let Ok(admin) = connect_raw(&base_config).await else {
        return;
    };
    let schema = unique_schema();
    admin
        .execute_batch(&format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}"
        ))
        .await
        .unwrap();
    let config = {
        let mut config = StorageConfig::new(BackendKind::PostgreSql);
        config
            .params
            .insert("url".to_string(), with_search_path(&url, &schema));
        config
    };
    let result = run_migration_flow(&config).await;
    let cleanup = admin
        .execute_batch(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .await;
    cleanup.unwrap();
    result
}

async fn run_migration_flow(config: &StorageConfig) {
    let runner = MigrationRunner::connect(config).await.unwrap();
    assert_eq!(runner.dialect(), Dialect::PostgreSql);
    let expected = scripts_for(Dialect::PostgreSql).len();
    let pending = runner.dry_run().await.unwrap();
    assert_eq!(pending.len(), expected);
    let status = runner.status().await.unwrap();
    assert_eq!(status.pending.len(), expected);
    assert!(status.applied.is_empty());

    let report = runner.migrate().await.unwrap();
    assert_eq!(report.applied.len(), expected);
    assert_eq!(report.skipped, 0);
    let repeated = runner.migrate().await.unwrap();
    assert!(repeated.applied.is_empty());
    assert_eq!(repeated.skipped, expected);
    runner.verify().await.unwrap();
    assert!(runner.dry_run().await.unwrap().is_empty());

    let adopt = runner.adopt().await.unwrap();
    assert_eq!(adopt.recorded, 0);
    assert_eq!(adopt.already_recorded, expected);

    let connection: Arc<dyn RawSqlConnection> = connect_raw(config).await.unwrap();
    let first = scripts_for(Dialect::PostgreSql)[0].script_id;
    connection
        .execute_batch(&format!(
            "UPDATE ng_schema_migrations SET checksum = 'tampered' WHERE script_id = '{}'",
            first.replace('\'', "''")
        ))
        .await
        .unwrap();
    let error = runner.verify().await.unwrap_err();
    assert!(matches!(error, MigrationError::ChecksumMismatch { .. }));
    let error = runner.migrate().await.unwrap_err();
    assert!(matches!(error, MigrationError::ChecksumMismatch { .. }));
    let status = runner.status().await.unwrap();
    assert_eq!(status.mismatched.len(), 1);
}
