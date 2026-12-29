use indexmap::IndexMap;

use ng_model::{Topic, TopicKind};
use ng_storage::{
    ColumnSpec, ColumnType, IndexSpec, SchemaChange, SchemaDelta, TableRef, TableSpec,
};

use super::error::DataError;
use super::topic_schema::{
    TopicSchema, TopicSchemaKind, canonical_column_name, table_name_for_topic,
};
use super::topic_shaper::{
    AGGREGATE_ASSIST_COLUMN, ID_COLUMN, INSERT_TIME_COLUMN, RAW_DATA_COLUMN, TENANT_ID_COLUMN,
    UPDATE_TIME_COLUMN, VERSION_COLUMN,
};

pub fn build_topic_table_spec(
    topic: &Topic,
    namespace: Option<String>,
) -> Result<TableSpec, DataError> {
    let schema = TopicSchema::new(topic.clone())?;
    build_table_spec_from_schema(&schema, namespace)
}

pub fn build_table_spec_from_schema(
    schema: &TopicSchema,
    namespace: Option<String>,
) -> Result<TableSpec, DataError> {
    let topic = schema.topic();
    let table = TableRef {
        namespace,
        name: table_name_for_topic(topic),
    };
    if topic.kind == TopicKind::Synonym {
        let columns = schema
            .column_factors()
            .iter()
            .map(|factor| {
                let factor_type = factor
                    .factor_type
                    .expect("column factor must declare a factor type");
                ColumnSpec::new(
                    canonical_column_name(&factor.name),
                    ColumnType::factor(factor_type, factor.precision.clone()),
                )
            })
            .collect::<Vec<_>>();
        return Ok(TableSpec::new(table, columns));
    }
    let mut columns = vec![ColumnSpec::new(ID_COLUMN, ColumnType::BigInt).not_null()];
    for factor in schema.column_factors() {
        let factor_type = factor
            .factor_type
            .expect("column factor must declare a factor type");
        columns.push(ColumnSpec::new(
            canonical_column_name(&factor.name),
            ColumnType::factor(factor_type, factor.precision.clone()),
        ));
    }
    match schema.kind() {
        TopicSchemaKind::Raw => {
            columns.push(ColumnSpec::new(RAW_DATA_COLUMN, ColumnType::Json));
        }
        TopicSchemaKind::Regular => {
            if topic.is_aggregation() {
                columns.push(ColumnSpec::new(AGGREGATE_ASSIST_COLUMN, ColumnType::Json));
                columns.push(ColumnSpec::new(VERSION_COLUMN, ColumnType::Integer));
            }
        }
    }
    columns.push(ColumnSpec::new(TENANT_ID_COLUMN, ColumnType::varchar(50)).not_null());
    columns.push(ColumnSpec::new(INSERT_TIME_COLUMN, ColumnType::DateTime).not_null());
    columns.push(ColumnSpec::new(UPDATE_TIME_COLUMN, ColumnType::DateTime).not_null());

    let mut indexes = Vec::new();
    let mut unique_groups: IndexMap<String, Vec<String>> = IndexMap::new();
    let mut normal_groups: IndexMap<String, Vec<String>> = IndexMap::new();
    for factor in schema.column_factors() {
        if let Some(group) = factor.index_group {
            let group_name = group.as_str();
            if group_name.is_empty() {
                continue;
            }
            let column = canonical_column_name(&factor.name);
            if group_name.starts_with("u-") {
                unique_groups
                    .entry(group_name.to_string())
                    .or_default()
                    .push(column);
            } else {
                normal_groups
                    .entry(group_name.to_string())
                    .or_default()
                    .push(column);
            }
        }
    }
    for (position, columns) in unique_groups.into_values().enumerate() {
        indexes.push(IndexSpec::new(
            Some(format!("u_{}_{}", table.name, position + 1)),
            columns,
            true,
        ));
    }
    for (position, columns) in normal_groups.into_values().enumerate() {
        indexes.push(IndexSpec::new(
            Some(format!("i_{}_{}", table.name, position + 1)),
            columns,
            false,
        ));
    }
    indexes.push(IndexSpec::new(
        Some(format!("i_{}_tenant_id_", table.name)),
        vec![TENANT_ID_COLUMN.to_string()],
        false,
    ));
    indexes.push(IndexSpec::new(
        Some(format!("i_{}_insert_time_", table.name)),
        vec![INSERT_TIME_COLUMN.to_string()],
        false,
    ));
    indexes.push(IndexSpec::new(
        Some(format!("i_{}_update_time_", table.name)),
        vec![UPDATE_TIME_COLUMN.to_string()],
        false,
    ));
    Ok(TableSpec::new(table, columns)
        .primary_key(vec![ID_COLUMN.to_string()])
        .indexes(indexes))
}

/// Column deltas for an existing table. Columns are never dropped.
pub fn build_column_deltas(previous: &TableSpec, current: &TableSpec) -> Vec<SchemaDelta> {
    let mut deltas = Vec::new();
    for column in &current.columns {
        match previous.column(&column.name) {
            None => {
                deltas.push(SchemaDelta::AddColumn {
                    column: column.clone(),
                });
            }
            Some(existing) => {
                if existing.data_type != column.data_type || existing.nullable != column.nullable {
                    deltas.push(SchemaDelta::AlterColumn {
                        name: column.name.clone(),
                        data_type: column.data_type.clone(),
                        nullable: Some(column.nullable),
                    });
                }
            }
        }
    }
    deltas
}

pub fn index_changes(previous: &TableSpec, current: &TableSpec) -> Vec<SchemaChange> {
    let mut changes = Vec::new();
    for index in &previous.indexes {
        if let Some(name) = &index.name {
            changes.push(SchemaChange::DropIndex {
                table: previous.table.clone(),
                name: name.clone(),
            });
        }
    }
    for index in &current.indexes {
        changes.push(SchemaChange::CreateIndex {
            table: current.table.clone(),
            index: index.clone(),
        });
    }
    changes
}

#[cfg(test)]
mod tests {
    use super::*;
    use ng_model::{Factor, FactorIndexGroup, FactorType, Topic};

    #[test]
    fn index_groups_build_unique_and_normal_indexes() {
        let topic = Topic {
            name: "orders".to_string(),
            factors: vec![
                Factor {
                    name: "code".to_string(),
                    factor_type: Some(FactorType::Text),
                    index_group: Some(FactorIndexGroup::UniqueIndex2),
                    ..Factor::default()
                },
                Factor {
                    name: "name".to_string(),
                    factor_type: Some(FactorType::Text),
                    index_group: Some(FactorIndexGroup::Index1),
                    ..Factor::default()
                },
            ],
            ..Topic::default()
        };
        let schema = crate::topic_schema::TopicSchema::new(topic).unwrap();
        let spec = build_table_spec_from_schema(&schema, None).unwrap();
        assert!(spec.indexes.iter().any(|index| index.name.as_deref() == Some("u_topic_orders_1")));
        assert!(spec.indexes.iter().any(|index| index.name.as_deref() == Some("i_topic_orders_1")));
    }
}
