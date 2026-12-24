use crate::model::Topic;
use crate::storage::{SchemaChange, Storage};

use super::error::DataError;
use super::topic_table::{build_column_deltas, build_topic_table_spec, index_changes};

fn schema_error(operation: &str, error: impl ToString) -> DataError {
    DataError::SchemaSync {
        message: format!("{operation} failed: {}", error.to_string()),
    }
}

pub async fn create_topic_structure(
    storage: &dyn Storage,
    topic: &Topic,
    namespace: Option<String>,
) -> Result<(), DataError> {
    if topic.kind == crate::model::TopicKind::Synonym {
        return Ok(());
    }
    let spec = build_topic_table_spec(topic, namespace)?;
    storage
        .apply_schema(&SchemaChange::create_table(spec))
        .await
        .map_err(|error| schema_error("create topic table", error))
}

pub async fn update_topic_structure(
    storage: &dyn Storage,
    topic: &Topic,
    original_topic: &Topic,
    namespace: Option<String>,
) -> Result<(), DataError> {
    if topic.kind == crate::model::TopicKind::Synonym {
        return Ok(());
    }
    let previous = build_topic_table_spec(original_topic, namespace.clone())?;
    let current = build_topic_table_spec(topic, namespace)?;
    let deltas = build_column_deltas(&previous, &current)?;
    if !deltas.is_empty() {
        storage
            .apply_schema(&SchemaChange::AlterTable {
                table: current.table.clone(),
                deltas,
            })
            .await
            .map_err(|error| schema_error("alter topic table", error))?;
    }
    for change in index_changes(&previous, &current) {
        storage
            .apply_schema(&change)
            .await
            .map_err(|error| schema_error("update topic indexes", error))?;
    }
    Ok(())
}

pub async fn drop_topic_structure(
    storage: &dyn Storage,
    topic: &Topic,
    namespace: Option<String>,
) -> Result<(), DataError> {
    if topic.kind == crate::model::TopicKind::Synonym {
        return Ok(());
    }
    let spec = build_topic_table_spec(topic, namespace)?;
    storage
        .apply_schema(&SchemaChange::drop_table(spec.table))
        .await
        .map_err(|error| schema_error("drop topic table", error))
}

pub async fn truncate_topic_structure(
    storage: &dyn Storage,
    topic: &Topic,
    namespace: Option<String>,
) -> Result<(), DataError> {
    if topic.kind == crate::model::TopicKind::Synonym {
        return Ok(());
    }
    let spec = build_topic_table_spec(topic, namespace)?;
    storage
        .truncate(&spec.table)
        .await
        .map_err(|error| schema_error("truncate topic table", error))
}
