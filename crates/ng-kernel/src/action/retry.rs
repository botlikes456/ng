use std::sync::Arc;

use ng_data_kernel::TopicSchema;
use ng_data_kernel::storage_bridge::{CompiledMapping, StorageCondition};
use crate::action::write::{do_insert_into, do_update_into, insert_or_merge_locked};
use crate::action::{ActionExecution, set_find_by};
use crate::error::KernelError;
use ng_model::PipelineActionId;

fn action_error(action_id: &PipelineActionId, message: impl Into<String>) -> KernelError {
    KernelError::action(action_id.to_string(), message.into())
}

pub async fn run_insert_or_merge(
    exec: &mut ActionExecution<'_>,
    schema: &Arc<TopicSchema>,
    mapping: &CompiledMapping,
    by: &StorageCondition,
    allow_insert: bool,
    action_id: &PipelineActionId,
) -> Result<(), KernelError> {
    let data_context = exec.data_context;
    let service = exec
        .runtime
        .topic_data_service(schema, data_context)
        .await?;
    let mut times: u32 = 0;
    let mut is_insert_allowed = allow_insert;
    loop {
        let criteria = by.to_criteria(exec.variables, data_context).await?;
        set_find_by(exec.log, &criteria);
        let rows = service.find(&criteria).await?;
        match rows.len() {
            0 => {
                if is_insert_allowed {
                    let inserted = do_insert_into(&service, schema, mapping, exec, true).await?;
                    if inserted {
                        return Ok(());
                    }
                    is_insert_allowed = false;
                    continue;
                }
                return Err(action_error(
                    action_id,
                    "Data not found, insertion is not allowed",
                ));
            }
            1 => {
                let original = rows[0].clone();
                let updated = do_update_into(&service, schema, mapping, &original, exec).await?;
                if updated {
                    return Ok(());
                }
                if !service.is_versioned() {
                    return Err(action_error(action_id, "Data not found on do update"));
                }
                if exec.config.retry.enabled && times < exec.config.retry.times {
                    let delay = exec.config.retry.delay_for_attempt(times);
                    tokio::time::sleep(delay).await;
                    times += 1;
                    continue;
                }
                if exec.config.retry.enabled && exec.config.retry.force_after_retries {
                    return last_try(
                        &service,
                        schema,
                        mapping,
                        &criteria,
                        exec,
                        allow_insert,
                        action_id,
                    )
                    .await;
                }
                return Err(action_error(action_id, "Data not found on do update"));
            }
            count => {
                return Err(action_error(
                    action_id,
                    format!("Too many data[count={count}] found"),
                ));
            }
        }
    }
}

async fn last_try(
    service: &ng_data_kernel::TopicDataService,
    schema: &Arc<TopicSchema>,
    mapping: &CompiledMapping,
    criteria: &ng_storage::Criteria,
    exec: &mut ActionExecution<'_>,
    allow_insert: bool,
    action_id: &PipelineActionId,
) -> Result<(), KernelError> {
    let mut session = service.storage().begin().await?;
    let outcome = insert_or_merge_locked(
        session.as_mut(),
        service,
        schema,
        mapping,
        criteria,
        exec,
        allow_insert,
    )
    .await;
    match outcome {
        Ok(()) => {
            session.commit().await?;
            Ok(())
        }
        Err(error) => {
            let _ = session.rollback().await;
            Err(match error {
                KernelError::Action { .. } => KernelError::action(action_id, error.to_string()),
                other => other,
            })
        }
    }
}
