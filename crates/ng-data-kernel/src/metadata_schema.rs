use ng_storage::{ColumnSpec, ColumnType, IndexSpec, TableRef, TableSpec};

fn varchar(length: u32) -> ColumnType {
    ColumnType::varchar(length)
}

fn audit_columns() -> Vec<ColumnSpec> {
    vec![
        ColumnSpec::new("created_at", ColumnType::DateTime).not_null(),
        ColumnSpec::new("created_by", varchar(50)).not_null(),
        ColumnSpec::new("last_modified_at", ColumnType::DateTime).not_null(),
        ColumnSpec::new("last_modified_by", varchar(50)).not_null(),
        ColumnSpec::new("version", ColumnType::Integer),
    ]
}

fn named_indexes(prefix: &str, columns: &[(&str, bool)]) -> Vec<IndexSpec> {
    columns
        .iter()
        .enumerate()
        .map(|(position, (column, unique))| {
            IndexSpec::new(
                Some(format!("{prefix}_{}", position + 1)),
                vec![(*column).to_string()],
                *unique,
            )
        })
        .collect()
}

pub fn topics_table_spec() -> TableSpec {
    let mut columns = vec![
        ColumnSpec::new("topic_id", varchar(50)).not_null(),
        ColumnSpec::new("name", varchar(64)).not_null(),
        ColumnSpec::new("description", varchar(1024)),
        ColumnSpec::new("type", varchar(20)).not_null(),
        ColumnSpec::new("kind", varchar(20)).not_null(),
        ColumnSpec::new("data_source_id", varchar(50)),
        ColumnSpec::new("factors", ColumnType::Json),
        ColumnSpec::new("tenant_id", varchar(50)).not_null(),
    ];
    columns.extend(audit_columns());
    let mut indexes = vec![IndexSpec::new(
        Some("u_topics_1".to_string()),
        vec!["name".to_string(), "tenant_id".to_string()],
        true,
    )];
    indexes.extend(named_indexes(
        "i_topics",
        &[
            ("name", false),
            ("type", false),
            ("kind", false),
            ("data_source_id", false),
            ("tenant_id", false),
            ("created_at", false),
            ("created_by", false),
            ("last_modified_at", false),
            ("last_modified_by", false),
        ],
    ));
    TableSpec::new(TableRef::new("topics"), columns)
        .primary_key(vec!["topic_id".to_string()])
        .indexes(indexes)
}

pub fn pipelines_table_spec() -> TableSpec {
    let mut columns = vec![
        ColumnSpec::new("pipeline_id", varchar(50)).not_null(),
        ColumnSpec::new("topic_id", varchar(50)).not_null(),
        ColumnSpec::new("name", varchar(128)).not_null(),
        ColumnSpec::new("type", varchar(20)).not_null(),
        ColumnSpec::new("prerequisite_enabled", ColumnType::Boolean),
        ColumnSpec::new("prerequisite_on", ColumnType::Json),
        ColumnSpec::new("stages", ColumnType::Json),
        ColumnSpec::new("enabled", ColumnType::Boolean),
        ColumnSpec::new("validated", ColumnType::Boolean),
        ColumnSpec::new("tenant_id", varchar(50)).not_null(),
    ];
    columns.extend(audit_columns());
    let indexes = named_indexes(
        "i_pipelines",
        &[
            ("name", false),
            ("type", false),
            ("enabled", false),
            ("validated", false),
            ("tenant_id", false),
            ("created_at", false),
            ("created_by", false),
            ("last_modified_at", false),
            ("last_modified_by", false),
        ],
    );
    TableSpec::new(TableRef::new("pipelines"), columns)
        .primary_key(vec!["pipeline_id".to_string()])
        .indexes(indexes)
}

pub fn data_sources_table_spec() -> TableSpec {
    let mut columns = vec![
        ColumnSpec::new("data_source_id", varchar(50)).not_null(),
        ColumnSpec::new("data_source_code", varchar(50)).not_null(),
        ColumnSpec::new("data_source_type", varchar(20)).not_null(),
        ColumnSpec::new("host", varchar(100)),
        ColumnSpec::new("port", varchar(5)),
        ColumnSpec::new("username", varchar(50)),
        ColumnSpec::new("password", varchar(50)),
        ColumnSpec::new("name", varchar(50)),
        ColumnSpec::new("url", varchar(255)),
        ColumnSpec::new("params", ColumnType::Json),
        ColumnSpec::new("tenant_id", varchar(50)).not_null(),
    ];
    columns.extend(audit_columns());
    let indexes = named_indexes(
        "i_data_sources",
        &[
            ("data_source_code", false),
            ("data_source_type", false),
            ("tenant_id", false),
            ("created_at", false),
            ("created_by", false),
            ("last_modified_at", false),
            ("last_modified_by", false),
        ],
    );
    TableSpec::new(TableRef::new("data_sources"), columns)
        .primary_key(vec!["data_source_id".to_string()])
        .indexes(indexes)
}

pub fn key_stores_table_spec() -> TableSpec {
    TableSpec::new(
        TableRef::new("key_stores"),
        vec![
            ColumnSpec::new("tenant_id", varchar(50)).not_null(),
            ColumnSpec::new("key_type", varchar(20)).not_null(),
            ColumnSpec::new("params", ColumnType::Json).not_null(),
            ColumnSpec::new("created_at", ColumnType::DateTime).not_null(),
            ColumnSpec::new("created_by", varchar(50)).not_null(),
        ],
    )
    .primary_key(vec!["tenant_id".to_string(), "key_type".to_string()])
}

pub fn snapshot_schedulers_table_spec() -> TableSpec {
    let mut columns = vec![
        ColumnSpec::new("scheduler_id", varchar(50)).not_null(),
        ColumnSpec::new("topic_id", varchar(50)).not_null(),
        ColumnSpec::new("target_topic_name", varchar(50)).not_null(),
        ColumnSpec::new("target_topic_id", varchar(50)).not_null(),
        ColumnSpec::new("pipeline_id", varchar(50)).not_null(),
        ColumnSpec::new("frequency", varchar(20)).not_null(),
        ColumnSpec::new("filter", ColumnType::Json),
        ColumnSpec::new("weekday", varchar(10)),
        ColumnSpec::new("day", varchar(10)),
        ColumnSpec::new("hour", ColumnType::SmallInt),
        ColumnSpec::new("minute", ColumnType::SmallInt),
        ColumnSpec::new("enabled", ColumnType::Boolean),
        ColumnSpec::new("tenant_id", varchar(50)).not_null(),
    ];
    columns.extend(audit_columns());
    let indexes = named_indexes(
        "i_snapshot_schedulers",
        &[
            ("topic_id", false),
            ("target_topic_id", false),
            ("tenant_id", false),
            ("created_at", false),
            ("created_by", false),
            ("last_modified_at", false),
            ("last_modified_by", false),
        ],
    );
    TableSpec::new(TableRef::new("snapshot_schedulers"), columns)
        .primary_key(vec!["scheduler_id".to_string()])
        .indexes(indexes)
}

pub fn snapshot_job_locks_table_spec() -> TableSpec {
    let mut indexes = vec![IndexSpec::new(
        Some("u_snapshot_job_locks_1".to_string()),
        vec![
            "tenant_id".to_string(),
            "scheduler_id".to_string(),
            "process_date".to_string(),
        ],
        true,
    )];
    indexes.extend(named_indexes(
        "i_snapshot_job_locks",
        &[
            ("tenant_id", false),
            ("scheduler_id", false),
            ("frequency", false),
            ("process_date", false),
            ("status", false),
            ("created_at", false),
        ],
    ));
    TableSpec::new(
        TableRef::new("snapshot_job_locks"),
        vec![
            ColumnSpec::new("lock_id", varchar(50)).not_null(),
            ColumnSpec::new("tenant_id", varchar(50)).not_null(),
            ColumnSpec::new("scheduler_id", varchar(50)).not_null(),
            ColumnSpec::new("frequency", varchar(20)).not_null(),
            ColumnSpec::new("process_date", ColumnType::Date),
            ColumnSpec::new("row_count", ColumnType::Integer).not_null(),
            ColumnSpec::new("status", varchar(20)).not_null(),
            ColumnSpec::new("user_id", varchar(50)).not_null(),
            ColumnSpec::new("created_at", ColumnType::DateTime).not_null(),
        ],
    )
    .primary_key(vec!["lock_id".to_string()])
    .indexes(indexes)
}

pub fn metadata_table_specs() -> Vec<TableSpec> {
    vec![
        topics_table_spec(),
        pipelines_table_spec(),
        data_sources_table_spec(),
        key_stores_table_spec(),
        snapshot_schedulers_table_spec(),
        snapshot_job_locks_table_spec(),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column<'a>(spec: &'a TableSpec, name: &str) -> &'a ColumnSpec {
        spec.column(name).unwrap()
    }

    #[test]
    fn metadata_specs_match_upstream_names_keys_and_indexes() {
        let specs = metadata_table_specs();
        let names: Vec<&str> = specs.iter().map(|spec| spec.table.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "topics",
                "pipelines",
                "data_sources",
                "key_stores",
                "snapshot_schedulers",
                "snapshot_job_locks"
            ]
        );

        let topics = topics_table_spec();
        assert_eq!(column(&topics, "name").data_type, varchar(64));
        assert_eq!(column(&topics, "description").data_type, varchar(1024));
        assert!(!column(&topics, "created_at").nullable);
        assert!(column(&topics, "version").nullable);
        assert!(topics.indexes.iter().any(|index| {
            index.name.as_deref() == Some("u_topics_1")
                && index.unique
                && index.columns == vec!["name".to_string(), "tenant_id".to_string()]
        }));

        let pipelines = pipelines_table_spec();
        assert_eq!(column(&pipelines, "name").data_type, varchar(128));
        assert_eq!(column(&pipelines, "enabled").data_type, ColumnType::Boolean);
        assert_eq!(pipelines.indexes.len(), 9);

        let data_sources = data_sources_table_spec();
        assert_eq!(column(&data_sources, "host").data_type, varchar(100));
        assert_eq!(column(&data_sources, "port").data_type, varchar(5));
        assert_eq!(data_sources.indexes.len(), 7);

        let key_stores = key_stores_table_spec();
        assert_eq!(column(&key_stores, "key_type").data_type, varchar(20));
        assert!(column(&key_stores, "params").data_type == ColumnType::Json);
        assert_eq!(key_stores.primary_key.len(), 2);

        let schedulers = snapshot_schedulers_table_spec();
        assert_eq!(column(&schedulers, "target_topic_name").data_type, varchar(50));
        assert_eq!(column(&schedulers, "hour").data_type, ColumnType::SmallInt);
        assert!(!column(&schedulers, "target_topic_id").nullable);
        assert!(!column(&schedulers, "pipeline_id").nullable);
        assert_eq!(schedulers.indexes.len(), 7);
        assert!(schedulers
            .indexes
            .iter()
            .all(|index| !index.unique));

        let locks = snapshot_job_locks_table_spec();
        assert!(column(&locks, "process_date").nullable);
        assert_eq!(column(&locks, "row_count").data_type, ColumnType::Integer);
        assert!(!column(&locks, "user_id").nullable);
        assert!(locks.indexes.iter().any(|index| {
            index.name.as_deref() == Some("u_snapshot_job_locks_1")
                && index.unique
                && index.columns
                    == vec![
                        "tenant_id".to_string(),
                        "scheduler_id".to_string(),
                        "process_date".to_string(),
                    ]
        }));
        assert_eq!(locks.indexes.len(), 7);
        assert!(column(&locks, "user_id")
            .data_type
            == varchar(50));
    }
}
