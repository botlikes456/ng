use std::sync::Arc;

use ng_data_kernel::storage_bridge::CompiledMapping;
use ng_data_kernel::{DataContext, DataError, PipelineVariables, TopicDataService, TopicSchema};
use crate::action::retry::run_insert_or_merge;
use crate::action::{ActionExecution, TriggeredPipeline, touched_row};
use crate::compile::CompiledAction;
use crate::error::KernelError;
use ng_model::{Row, TopicTrigger, Value};
use ng_storage::{ConstraintKind, StorageError};

pub(crate) fn merge_rows(original: &Row, updated: &Row) -> Row {
    let mut merged = original.clone();
    for (key, value) in updated {
        merged.insert(key.clone(), value.clone());
    }
    merged
}

pub(crate) fn row_id(row: &Row) -> Result<i64, KernelError> {
    match row.get("id_") {
        Some(Value::Int(value)) => Ok(*value),
        Some(Value::Decimal(value)) => value
            .to_string()
            .parse::<i64>()
            .map_err(|_| KernelError::runtime("invalid data id")),
        Some(Value::String(value)) => value
            .trim()
            .parse::<i64>()
            .map_err(|_| KernelError::runtime("invalid data id")),
        _ => Err(KernelError::runtime("data id is missing")),
    }
}

pub(crate) async fn prepare_insert_data(
    schema: &TopicSchema,
    mapping: &CompiledMapping,
    variables: &PipelineVariables,
    ctx: &DataContext,
) -> Result<Row, KernelError> {
    let mut data = mapping.run(None, variables, ctx).await?;
    schema.initialize_default_values(&mut data);
    schema.cast_date_or_time(&mut data);
    schema.encrypt(&mut data, ctx).await?;
    Ok(data)
}

pub(crate) async fn prepare_update_data(
    schema: &TopicSchema,
    mapping: &CompiledMapping,
    original: &Row,
    variables: &PipelineVariables,
    ctx: &DataContext,
) -> Result<Row, KernelError> {
    let updated = mapping.run(Some(original), variables, ctx).await?;
    let mut merged = merge_rows(original, &updated);
    schema.initialize_default_values(&mut merged);
    schema.cast_date_or_time(&mut merged);
    schema.encrypt(&mut merged, ctx).await?;
    Ok(merged)
}

pub(crate) async fn assign_create_columns(
    data: &mut Row,
    tenant_id: &str,
    ids: &dyn ng_data_kernel::IdGenerator,
    clock: &dyn ng_data_kernel::Clock,
    versioned: bool,
) -> Result<i64, DataError> {
    let id = ids.next_id().await?;
    let now = clock.now();
    data.insert("id_".to_string(), Value::Int(id));
    data.insert(
        "tenant_id_".to_string(),
        Value::String(tenant_id.to_string()),
    );
    data.insert("insert_time_".to_string(), Value::DateTime(now));
    data.insert("update_time_".to_string(), Value::DateTime(now));
    if versioned {
        data.insert("version_".to_string(), Value::Int(1));
    }
    Ok(id)
}

pub(crate) async fn do_insert_into(
    service: &TopicDataService,
    schema: &Arc<TopicSchema>,
    mapping: &CompiledMapping,
    exec: &mut ActionExecution<'_>,
    allow_failure: bool,
) -> Result<bool, KernelError> {
    let ctx = exec.data_context;
    let variables = &*exec.variables;
    let log = &mut *exec.log;
    let triggered = &mut *exec.triggered;
    let mut data = prepare_insert_data(schema, mapping, variables, ctx).await?;
    let id = assign_create_columns(
        &mut data,
        ctx.tenant_id().as_str(),
        ctx.ids.as_ref(),
        ctx.clock.as_ref(),
        service.is_versioned(),
    )
    .await?;
    let row = service.shaper().serialize(&data);
    match service.storage().insert(service.table(), &row).await {
        Ok(()) => {
            log.insert_count = 1;
            touched_row(log, &data);
            triggered.push(TriggeredPipeline {
                schema: schema.clone(),
                trigger: TopicTrigger::insert(data, id),
            });
            Ok(true)
        }
        Err(StorageError::Constraint {
            kind: ConstraintKind::Unique,
            ..
        }) if allow_failure => Ok(false),
        Err(error) => Err(DataError::Storage(error).into()),
    }
}

pub(crate) async fn do_update_into(
    service: &TopicDataService,
    schema: &Arc<TopicSchema>,
    mapping: &CompiledMapping,
    original: &Row,
    exec: &mut ActionExecution<'_>,
) -> Result<bool, KernelError> {
    let ctx = exec.data_context;
    let variables = &*exec.variables;
    let log = &mut *exec.log;
    let triggered = &mut *exec.triggered;
    let id = row_id(original)?;
    let mut updated = prepare_update_data(schema, mapping, original, variables, ctx).await?;
    let (count, _) = service.update_by_id_and_version(&mut updated, None).await?;
    if count == 0 {
        return Ok(false);
    }
    log.update_count = 1;
    touched_row(log, &updated);
    triggered.push(TriggeredPipeline {
        schema: schema.clone(),
        trigger: TopicTrigger::merge(original.clone(), updated, id),
    });
    Ok(true)
}

pub(crate) async fn insert_or_merge_locked(
    session: &mut dyn ng_storage::StorageSession,
    service: &TopicDataService,
    schema: &Arc<TopicSchema>,
    mapping: &CompiledMapping,
    criteria: &ng_storage::Criteria,
    exec: &mut ActionExecution<'_>,
    allow_insert: bool,
) -> Result<(), KernelError> {
    let ctx = exec.data_context;
    let variables = &*exec.variables;
    let log = &mut *exec.log;
    let triggered = &mut *exec.triggered;
    let rows = session
        .find(&ng_storage::FindRequest::new(service.table().clone()).criteria(criteria.clone()))
        .await?;
    let mut data_rows = Vec::with_capacity(rows.len());
    for row in &rows {
        data_rows.push(service.shaper().deserialize(row));
    }
    match data_rows.len() {
        0 => {
            if !allow_insert {
                return Err(KernelError::action(
                    "insert-or-merge",
                    "Data not found on last try to update",
                ));
            }
            let mut data = prepare_insert_data(schema, mapping, variables, ctx).await?;
            let id = assign_create_columns(
                &mut data,
                ctx.tenant_id().as_str(),
                ctx.ids.as_ref(),
                ctx.clock.as_ref(),
                service.is_versioned(),
            )
            .await?;
            let storage_row = service.shaper().serialize(&data);
            session.insert(service.table(), &storage_row).await?;
            log.insert_count = 1;
            touched_row(log, &data);
            triggered.push(TriggeredPipeline {
                schema: schema.clone(),
                trigger: TopicTrigger::insert(data, id),
            });
        }
        1 => {
            let original = data_rows[0].clone();
            let id = row_id(&original)?;
            let lock_request = ng_storage::FindRequest::new(service.table().clone())
                .criteria(ng_storage::Criteria::single(
                    ng_storage::Condition::Expr(ng_storage::Expr::column_equals(
                        "id_",
                        Value::Int(id),
                    )),
                ))
                .lock(ng_storage::RowLock::ForUpdate);
            let locked = session.find_one(&lock_request).await?.ok_or_else(|| {
                KernelError::action(
                    "insert-or-merge",
                    "Data not found on doing last try to update",
                )
            })?;
            let mut locked_original = service.shaper().deserialize(&locked);
            let mut updated =
                prepare_update_data(schema, mapping, &locked_original, variables, ctx).await?;
            if service.is_versioned() {
                let current_version = locked_original
                    .get("version_")
                    .and_then(Value::as_i64)
                    .unwrap_or(1);
                updated.insert("version_".to_string(), Value::Int(current_version + 1));
            }
            updated.insert("update_time_".to_string(), Value::DateTime(ctx.clock.now()));
            let update_values = service.shaper().serialize(&updated);
            let update_criteria =
                ng_storage::Criteria::single(ng_storage::Condition::Expr(
                    ng_storage::Expr::column_equals("id_", Value::Int(id)),
                ));
            let updated_count = session
                .update(&ng_storage::UpdateRequest::new(
                    service.table().clone(),
                    update_criteria,
                    update_values,
                ))
                .await?;
            if updated_count == 0 {
                return Err(KernelError::action(
                    "insert-or-merge",
                    "Data not found on doing last try to update",
                ));
            }
            locked_original.insert(
                "version_".to_string(),
                locked_original
                    .get("version_")
                    .cloned()
                    .unwrap_or(Value::Int(1)),
            );
            log.update_count = 1;
            touched_row(log, &updated);
            triggered.push(TriggeredPipeline {
                schema: schema.clone(),
                trigger: TopicTrigger::merge(locked_original, updated, id),
            });
        }
        count => {
            return Err(KernelError::action(
                "insert-or-merge",
                format!("Too many data[count={count}] found on last try"),
            ));
        }
    }
    Ok(())
}

pub async fn run_write_action(
    action: &CompiledAction,
    exec: &mut ActionExecution<'_>,
) -> Result<(), KernelError> {
    match action {
        CompiledAction::InsertRow {
            schema, mapping, ..
        } => {
            let service = exec
                .runtime
                .topic_data_service(schema, exec.data_context)
                .await?;
            do_insert_into(&service, schema, mapping, exec, false).await?;
            Ok(())
        }
        CompiledAction::InsertOrMergeRow {
            action_id,
            schema,
            by,
            mapping,
            ..
        } => run_insert_or_merge(exec, schema, mapping, by, true, action_id).await,
        CompiledAction::MergeRow {
            action_id,
            schema,
            by,
            mapping,
            ..
        } => run_insert_or_merge(exec, schema, mapping, by, false, action_id).await,
        CompiledAction::WriteFactor {
            action_id,
            schema,
            by,
            mapping,
            ..
        } => run_insert_or_merge(exec, schema, mapping, by, false, action_id).await,
        _ => Err(KernelError::action("", "action is not a write action")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use bigdecimal::BigDecimal;
    use chrono::NaiveDate;
    use ng_data_kernel::{Clock, DataError, FixedClock, IdGenerator, SequenceIdGenerator};

    #[test]
    fn merge_rows_overlays_updated_values() {
        let mut original = Row::new();
        original.insert("key".to_string(), Value::String("a".into()));
        original.insert("amount".to_string(), Value::Int(1));
        let mut updated = Row::new();
        updated.insert("amount".to_string(), Value::Int(2));
        updated.insert("extra".to_string(), Value::Bool(true));
        let merged = merge_rows(&original, &updated);
        assert_eq!(merged.get("key"), Some(&Value::String("a".into())));
        assert_eq!(merged.get("amount"), Some(&Value::Int(2)));
        assert_eq!(merged.get("extra"), Some(&Value::Bool(true)));
    }

    #[test]
    fn row_id_parses_supported_value_representations() {
        let row = |value: Value| {
            let mut row = Row::new();
            row.insert("id_".to_string(), value);
            row
        };
        assert_eq!(row_id(&row(Value::Int(42))).unwrap(), 42);
        assert_eq!(
            row_id(&row(Value::Decimal(BigDecimal::from(43)))).unwrap(),
            43
        );
        assert_eq!(
            row_id(&row(Value::String(" 44 ".to_string()))).unwrap(),
            44
        );
        let decimal_error = row_id(&row(Value::Decimal(BigDecimal::from(1) / BigDecimal::from(2))))
            .unwrap_err();
        assert!(decimal_error.to_string().contains("invalid data id"));
        let string_error = row_id(&row(Value::String("not-a-number".to_string()))).unwrap_err();
        assert!(string_error.to_string().contains("invalid data id"));
        let missing_error = row_id(&Row::new()).unwrap_err();
        assert!(missing_error.to_string().contains("data id is missing"));
        let wrong_type_error = row_id(&row(Value::Bool(true))).unwrap_err();
        assert!(wrong_type_error.to_string().contains("data id is missing"));
    }

    struct FailingIds;

    #[async_trait]
    impl IdGenerator for FailingIds {
        async fn next_id(&self) -> Result<i64, DataError> {
            Err(DataError::id_generation("boom"))
        }
    }

    #[tokio::test]
    async fn assign_create_columns_sets_fix_columns_and_propagates_id_errors() {
        let clock = FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        );
        let ids = SequenceIdGenerator::new(100);
        let mut versioned = Row::new();
        let id = assign_create_columns(&mut versioned, "tenant-1", &ids, &clock, true)
            .await
            .unwrap();
        assert_eq!(id, 100);
        assert_eq!(versioned.get("id_"), Some(&Value::Int(100)));
        assert_eq!(
            versioned.get("tenant_id_"),
            Some(&Value::String("tenant-1".into()))
        );
        assert_eq!(versioned.get("version_"), Some(&Value::Int(1)));
        assert_eq!(
            versioned.get("insert_time_"),
            Some(&Value::DateTime(clock.now()))
        );
        assert_eq!(
            versioned.get("update_time_"),
            Some(&Value::DateTime(clock.now()))
        );

        let mut plain = Row::new();
        let plain_id = assign_create_columns(&mut plain, "tenant-2", &ids, &clock, false)
            .await
            .unwrap();
        assert_eq!(plain_id, 101);
        assert!(!plain.contains_key("version_"));
        assert!(assign_create_columns(&mut plain, "tenant-2", &FailingIds, &clock, false)
            .await
            .is_err());
    }
    #[tokio::test]
    async fn insert_or_merge_locked_propagates_prepare_id_and_row_errors() {
        use ng_backend::memory::MemoryStorage;
        use ng_data_kernel::storage_bridge::compile_mapping;
        use ng_data_kernel::{
            PipelineService, StaticStorageResolver, TopicDataService, TopicSchema, TopicService,
        };
        use crate::config::KernelConfig;
        use ng_data_kernel::Principal;
        use ng_model::{
            AccumulateMode, FactorType, MappingFactor, MonitorLogAction, Parameter, Topic, TopicKind,
            TopicType,
        };
        use ng_storage::{Criteria, SchemaChange, Storage};

        let metadata = Arc::new(MemoryStorage::new());
        let data = Arc::new(MemoryStorage::new());
        let resolver = Arc::new(StaticStorageResolver::new());
        resolver.insert("ds1", data.clone(), None);
        let topic_service = Arc::new(TopicService::new(metadata.clone(), resolver.clone()));
        let pipeline_service = Arc::new(PipelineService::new(metadata.clone()));
        let writers = Arc::new(crate::writer::ExternalWriterRegistry::new());
        let runtime = crate::runtime::KernelRuntime::new(
            topic_service,
            pipeline_service,
            resolver.clone(),
            writers,
            KernelConfig::default(),
        );
        let clock = FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        );
        let ctx = DataContext::new(Principal::new("t1"))
            .with_ids(Arc::new(SequenceIdGenerator::new(1)))
            .with_clock(Arc::new(clock));

        let make_schema = |encrypt: bool| {
            let mut factor = ng_model::Factor::new("f1", "secret", FactorType::Text);
            if encrypt {
                factor.encrypt = Some(ng_model::FactorEncryptMethod::Aes256Pkcs5Padding);
            }
            TopicSchema::new(Topic {
                topic_id: "t".into(),
                name: "t".to_string(),
                topic_type: TopicType::Distinct,
                kind: TopicKind::Business,
                data_source_id: Some("ds1".into()),
                factors: vec![factor],
                ..Topic::default()
            })
            .unwrap()
        };
        let lookup = |_: &ng_model::TopicId, _: &ng_model::FactorId| -> Result<String, DataError> {
            Ok("secret".to_string())
        };
        let _ = lookup(&ng_model::TopicId::new("t"), &ng_model::FactorId::new("f1"));
        let compile = |schema: &TopicSchema| {
            compile_mapping(
                schema,
                &[MappingFactor {
                    source: Some(Parameter::constant("hello")),
                    factor_id: "f1".into(),
                    arithmetic: None,
                }],
                AccumulateMode::Standard,
                &lookup,
            )
            .unwrap()
        };

        // A) prepare_insert_data encryption error.
        let schema = Arc::new(make_schema(true));
        data.apply_schema(&SchemaChange::create_table(
            ng_data_kernel::build_topic_table_spec(schema.topic(), None).unwrap(),
        ))
        .await
        .unwrap();
        let service = TopicDataService::with_storage(schema.clone(), data.clone(), None, ctx.clone());
        let mapping = compile(&schema);
        let failing_ctx = ctx.clone().with_encryption(Arc::new(
            ng_data_kernel::encryption::EncryptionService::with_keys(None, "short", "short"),
        ));
        let mut variables = PipelineVariables::new(None, None);
        let mut triggered = Vec::new();
        let mut log = MonitorLogAction::default();
        let mut exec = ActionExecution {
            runtime: &runtime,
            data_context: &failing_ctx,
            trace_id: "t",
            variables: &mut variables,
            triggered: &mut triggered,
            log: &mut log,
            config: &KernelConfig::default(),
        };
        let mut session = data.begin().await.unwrap();
        assert!(insert_or_merge_locked(
            session.as_mut(),
            &service,
            &schema,
            &mapping,
            &Criteria::empty(),
            &mut exec,
            true,
        )
        .await
        .is_err());

        // B) assign_create_columns id failure.
        let plain = Arc::new(make_schema(false));
        let plain_data = Arc::new(MemoryStorage::new());
        plain_data
            .apply_schema(&SchemaChange::create_table(
                ng_data_kernel::build_topic_table_spec(plain.topic(), None).unwrap(),
            ))
            .await
            .unwrap();
        let plain_service =
            TopicDataService::with_storage(plain.clone(), plain_data.clone(), None, ctx.clone());
        let plain_mapping = compile(&plain);
        let failing_ids_ctx = ctx.clone().with_ids(Arc::new(FailingIds));
        let mut variables = PipelineVariables::new(None, None);
        let mut triggered = Vec::new();
        let mut log = MonitorLogAction::default();
        let mut exec = ActionExecution {
            runtime: &runtime,
            data_context: &failing_ids_ctx,
            trace_id: "t",
            variables: &mut variables,
            triggered: &mut triggered,
            log: &mut log,
            config: &KernelConfig::default(),
        };
        let mut session = plain_data.begin().await.unwrap();
        assert!(insert_or_merge_locked(
            session.as_mut(),
            &plain_service,
            &plain,
            &plain_mapping,
            &Criteria::empty(),
            &mut exec,
            true,
        )
        .await
        .is_err());

        // C) valid row but prepare_update_data encryption error.
        let mut seed = Row::new();
        seed.insert("id_".to_string(), Value::Int(7));
        seed.insert("secret".to_string(), Value::String("hello".into()));
        let seed_row = plain_service.shaper().serialize(&seed);
        ng_storage::StorageOps::insert(data.as_ref(), plain_service.table(), &seed_row)
            .await
            .unwrap();
        let mut variables = PipelineVariables::new(None, None);
        let mut triggered = Vec::new();
        let mut log = MonitorLogAction::default();
        let mut exec = ActionExecution {
            runtime: &runtime,
            data_context: &failing_ctx,
            trace_id: "t",
            variables: &mut variables,
            triggered: &mut triggered,
            log: &mut log,
            config: &KernelConfig::default(),
        };
        let mut session = data.begin().await.unwrap();
        assert!(insert_or_merge_locked(
            session.as_mut(),
            &service,
            &schema,
            &mapping,
            &Criteria::empty(),
            &mut exec,
            true,
        )
        .await
        .is_err());

        // D) malformed id row.
        let bad_data = Arc::new(MemoryStorage::new());
        bad_data
            .apply_schema(&SchemaChange::create_table(
                ng_data_kernel::build_topic_table_spec(plain.topic(), None).unwrap(),
            ))
            .await
            .unwrap();
        let mut bad = seed.clone();
        bad.insert("id_".to_string(), Value::String("bad".into()));
        let bad_row = plain_service.shaper().serialize(&bad);
        ng_storage::StorageOps::insert(bad_data.as_ref(), plain_service.table(), &bad_row)
            .await
            .unwrap();
        let bad_service =
            TopicDataService::with_storage(plain.clone(), bad_data.clone(), None, ctx.clone());
        let mut variables = PipelineVariables::new(None, None);
        let mut triggered = Vec::new();
        let mut log = MonitorLogAction::default();
        let mut exec = ActionExecution {
            runtime: &runtime,
            data_context: &ctx,
            trace_id: "t",
            variables: &mut variables,
            triggered: &mut triggered,
            log: &mut log,
            config: &KernelConfig::default(),
        };
        let mut session = bad_data.begin().await.unwrap();
        assert!(insert_or_merge_locked(
            session.as_mut(),
            &bad_service,
            &plain,
            &plain_mapping,
            &Criteria::empty(),
            &mut exec,
            true,
        )
        .await
        .is_err());

        // E) versioned row update succeeds.
        let versioned = Arc::new(
            TopicSchema::new(Topic {
                topic_id: "tv".into(),
                name: "tv".to_string(),
                topic_type: TopicType::Aggregate,
                kind: TopicKind::Business,
                data_source_id: Some("ds1".into()),
                factors: vec![ng_model::Factor::new("f1", "secret", FactorType::Text)],
                ..Topic::default()
            })
            .unwrap(),
        );
        let versioned_data = Arc::new(MemoryStorage::new());
        versioned_data
            .apply_schema(&SchemaChange::create_table(
                ng_data_kernel::build_topic_table_spec(versioned.topic(), None).unwrap(),
            ))
            .await
            .unwrap();
        let versioned_service = TopicDataService::with_storage(
            versioned.clone(),
            versioned_data.clone(),
            None,
            ctx.clone(),
        );
        let versioned_mapping = compile(&versioned);
        let mut versioned_seed = Row::new();
        versioned_seed.insert("id_".to_string(), Value::Int(9));
        versioned_seed.insert("secret".to_string(), Value::String("old".into()));
        versioned_seed.insert("version_".to_string(), Value::Int(1));
        let stored = versioned_service.shaper().serialize(&versioned_seed);
        ng_storage::StorageOps::insert(
            versioned_data.as_ref(),
            versioned_service.table(),
            &stored,
        )
        .await
        .unwrap();
        let mut variables = PipelineVariables::new(None, None);
        let mut triggered = Vec::new();
        let mut log = MonitorLogAction::default();
        let mut exec = ActionExecution {
            runtime: &runtime,
            data_context: &ctx,
            trace_id: "t",
            variables: &mut variables,
            triggered: &mut triggered,
            log: &mut log,
            config: &KernelConfig::default(),
        };
        let mut session = versioned_data.begin().await.unwrap();
        insert_or_merge_locked(
            session.as_mut(),
            &versioned_service,
            &versioned,
            &versioned_mapping,
            &Criteria::empty(),
            &mut exec,
            true,
        )
        .await
        .unwrap();
        assert_eq!(triggered.len(), 1);

        // F) non-versioned row update succeeds.
        let mut plain_seed = Row::new();
        plain_seed.insert("id_".to_string(), Value::Int(11));
        plain_seed.insert("secret".to_string(), Value::String("old".into()));
        let stored = plain_service.shaper().serialize(&plain_seed);
        ng_storage::StorageOps::insert(plain_data.as_ref(), plain_service.table(), &stored)
            .await
            .unwrap();
        let mut variables = PipelineVariables::new(None, None);
        let mut triggered = Vec::new();
        let mut log = MonitorLogAction::default();
        let mut exec = ActionExecution {
            runtime: &runtime,
            data_context: &ctx,
            trace_id: "t",
            variables: &mut variables,
            triggered: &mut triggered,
            log: &mut log,
            config: &KernelConfig::default(),
        };
        let mut session = plain_data.begin().await.unwrap();
        insert_or_merge_locked(
            session.as_mut(),
            &plain_service,
            &plain,
            &plain_mapping,
            &Criteria::empty(),
            &mut exec,
            true,
        )
        .await
        .unwrap();
        assert_eq!(triggered.len(), 1);
    }

}
