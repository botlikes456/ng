use crate::storage::{ColumnSpec, ColumnType, IndexSpec, TableRef, TableSpec};

fn varchar(length: u32) -> ColumnType {
    ColumnType::varchar(length)
}

pub fn topics_table_spec() -> TableSpec {
    TableSpec::new(
        TableRef::new("topics"),
        vec![
            ColumnSpec::new("topic_id", varchar(50)).not_null(),
            ColumnSpec::new("name", varchar(255)).not_null(),
            ColumnSpec::new("description", ColumnType::Text),
            ColumnSpec::new("type", varchar(20)).not_null(),
            ColumnSpec::new("kind", varchar(20)).not_null(),
            ColumnSpec::new("data_source_id", varchar(50)),
            ColumnSpec::new("factors", ColumnType::Json),
            ColumnSpec::new("tenant_id", varchar(50)).not_null(),
            ColumnSpec::new("created_at", ColumnType::DateTime),
            ColumnSpec::new("created_by", varchar(50)),
            ColumnSpec::new("last_modified_at", ColumnType::DateTime),
            ColumnSpec::new("last_modified_by", varchar(50)),
            ColumnSpec::new("version", ColumnType::Integer).not_null(),
        ],
    )
    .primary_key(vec!["topic_id".to_string()])
    .indexes(vec![IndexSpec::new(
        Some("i_topics_tenant_id".to_string()),
        vec!["tenant_id".to_string()],
        false,
    )])
}

pub fn pipelines_table_spec() -> TableSpec {
    TableSpec::new(
        TableRef::new("pipelines"),
        vec![
            ColumnSpec::new("pipeline_id", varchar(50)).not_null(),
            ColumnSpec::new("topic_id", varchar(50)).not_null(),
            ColumnSpec::new("name", varchar(255)).not_null(),
            ColumnSpec::new("type", varchar(20)).not_null(),
            ColumnSpec::new("prerequisite_enabled", ColumnType::Boolean),
            ColumnSpec::new("prerequisite_on", ColumnType::Json),
            ColumnSpec::new("stages", ColumnType::Json),
            ColumnSpec::new("enabled", ColumnType::Boolean),
            ColumnSpec::new("validated", ColumnType::Boolean),
            ColumnSpec::new("tenant_id", varchar(50)).not_null(),
            ColumnSpec::new("created_at", ColumnType::DateTime),
            ColumnSpec::new("created_by", varchar(50)),
            ColumnSpec::new("last_modified_at", ColumnType::DateTime),
            ColumnSpec::new("last_modified_by", varchar(50)),
            ColumnSpec::new("version", ColumnType::Integer).not_null(),
        ],
    )
    .primary_key(vec!["pipeline_id".to_string()])
    .indexes(vec![
        IndexSpec::new(
            Some("i_pipelines_topic_id".to_string()),
            vec!["topic_id".to_string()],
            false,
        ),
        IndexSpec::new(
            Some("i_pipelines_tenant_id".to_string()),
            vec!["tenant_id".to_string()],
            false,
        ),
    ])
}

pub fn data_sources_table_spec() -> TableSpec {
    TableSpec::new(
        TableRef::new("data_sources"),
        vec![
            ColumnSpec::new("data_source_id", varchar(50)).not_null(),
            ColumnSpec::new("data_source_code", varchar(50)).not_null(),
            ColumnSpec::new("data_source_type", varchar(20)).not_null(),
            ColumnSpec::new("host", varchar(100)),
            ColumnSpec::new("port", varchar(10)),
            ColumnSpec::new("username", varchar(255)),
            ColumnSpec::new("password", varchar(255)),
            ColumnSpec::new("name", varchar(255)),
            ColumnSpec::new("url", varchar(255)),
            ColumnSpec::new("params", ColumnType::Json),
            ColumnSpec::new("tenant_id", varchar(50)).not_null(),
            ColumnSpec::new("created_at", ColumnType::DateTime),
            ColumnSpec::new("created_by", varchar(50)),
            ColumnSpec::new("last_modified_at", ColumnType::DateTime),
            ColumnSpec::new("last_modified_by", varchar(50)),
            ColumnSpec::new("version", ColumnType::Integer).not_null(),
        ],
    )
    .primary_key(vec!["data_source_id".to_string()])
}

pub fn key_stores_table_spec() -> TableSpec {
    TableSpec::new(
        TableRef::new("key_stores"),
        vec![
            ColumnSpec::new("tenant_id", varchar(50)).not_null(),
            ColumnSpec::new("key_type", varchar(50)).not_null(),
            ColumnSpec::new("params", ColumnType::Json).not_null(),
            ColumnSpec::new("created_at", ColumnType::DateTime),
            ColumnSpec::new("created_by", varchar(50)),
        ],
    )
    .primary_key(vec!["tenant_id".to_string(), "key_type".to_string()])
}

pub fn metadata_table_specs() -> Vec<TableSpec> {
    vec![
        topics_table_spec(),
        pipelines_table_spec(),
        data_sources_table_spec(),
        key_stores_table_spec(),
    ]
}
