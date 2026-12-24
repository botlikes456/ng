use std::sync::Arc;

use crate::data::storage_bridge::{CompiledMapping, StorageCondition};
use crate::data::{DataContext, DataError, PipelineVariables, TopicDataService, TopicSchema};
use crate::kernel::action::retry::run_insert_or_merge;
use crate::kernel::action::{ActionExecution, TriggeredPipeline, touched_row};
use crate::kernel::compile::CompiledAction;
use crate::kernel::error::KernelError;
use crate::model::{Row, TopicTrigger, Value};
use crate::storage::{ConstraintKind, StorageError};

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
    schema.initialize_default_values(&mut data)?;
    schema.cast_date_or_time(&mut data)?;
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
    schema.initialize_default_values(&mut merged)?;
    schema.cast_date_or_time(&mut merged)?;
    schema.encrypt(&mut merged, ctx).await?;
    Ok(merged)
}

pub(crate) async fn assign_create_columns(
    data: &mut Row,
    tenant_id: &str,
    ids: &dyn crate::data::IdGenerator,
    clock: &dyn crate::data::Clock,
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

fn is_unique_conflict(error: &DataError) -> bool {
    matches!(
        error,
        DataError::Storage(StorageError::Constraint {
            kind: ConstraintKind::Unique,
            ..
        })
    )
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
        Err(error) => {
            let data_error = DataError::Storage(error);
            if allow_failure && is_unique_conflict(&data_error) {
                Ok(false)
            } else {
                Err(data_error.into())
            }
        }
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
    let mut updated = prepare_update_data(schema, mapping, original, variables, ctx).await?;
    let (count, _) = service.update_by_id_and_version(&mut updated, None).await?;
    if count == 0 {
        return Ok(false);
    }
    let id = row_id(&updated)?;
    log.update_count = 1;
    touched_row(log, &updated);
    triggered.push(TriggeredPipeline {
        schema: schema.clone(),
        trigger: TopicTrigger::merge(original.clone(), updated, id),
    });
    Ok(true)
}

pub(crate) async fn insert_or_merge_locked(
    session: &mut dyn crate::storage::StorageSession,
    service: &TopicDataService,
    schema: &Arc<TopicSchema>,
    mapping: &CompiledMapping,
    by: &StorageCondition,
    exec: &mut ActionExecution<'_>,
    allow_insert: bool,
) -> Result<(), KernelError> {
    let ctx = exec.data_context;
    let variables = &*exec.variables;
    let log = &mut *exec.log;
    let triggered = &mut *exec.triggered;
    let criteria = by.to_criteria(variables, ctx).await?;
    let rows = session
        .find(&crate::storage::FindRequest::new(service.table().clone()).criteria(criteria))
        .await?;
    let mut data_rows = Vec::with_capacity(rows.len());
    for row in &rows {
        data_rows.push(service.shaper().deserialize(row)?);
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
            let lock_request = crate::storage::FindRequest::new(service.table().clone())
                .criteria(crate::storage::Criteria::single(
                    crate::storage::Condition::Expr(crate::storage::Expr::column_equals(
                        "id_",
                        Value::Int(id),
                    )),
                ))
                .lock(crate::storage::RowLock::ForUpdate);
            let locked = session.find_one(&lock_request).await?.ok_or_else(|| {
                KernelError::action(
                    "insert-or-merge",
                    "Data not found on doing last try to update",
                )
            })?;
            let mut locked_original = service.shaper().deserialize(&locked)?;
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
                crate::storage::Criteria::single(crate::storage::Condition::Expr(
                    crate::storage::Expr::column_equals("id_", Value::Int(id)),
                ));
            let updated_count = session
                .update(&crate::storage::UpdateRequest::new(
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
            let inserted = do_insert_into(&service, schema, mapping, exec, false).await?;
            if !inserted {
                return Err(KernelError::action(action.action_id(), "insert failed"));
            }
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
