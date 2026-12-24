use crate::kernel::action::write::row_id;
use crate::kernel::action::{ActionExecution, TriggeredPipeline, set_find_by, touched_rows};
use crate::kernel::compile::CompiledAction;
use crate::kernel::error::KernelError;
use crate::model::TopicTrigger;

fn action_error(action_id: &str, message: impl Into<String>) -> KernelError {
    KernelError::action(action_id, message.into())
}

pub async fn run_delete_action(
    action: &CompiledAction,
    exec: &mut ActionExecution<'_>,
) -> Result<(), KernelError> {
    let runtime = exec.runtime;
    let data_context = exec.data_context;
    let variables = &mut *exec.variables;
    let triggered = &mut *exec.triggered;
    let log = &mut *exec.log;
    match action {
        CompiledAction::DeleteRow {
            action_id,
            schema,
            by,
            ..
        } => {
            let criteria = by.to_criteria(variables, data_context).await?;
            set_find_by(log, &criteria);
            let service = runtime.topic_data_service(schema, data_context).await?;
            let rows = service.find(&criteria).await?;
            match rows.len() {
                0 => return Err(action_error(action_id, "Data not found before do deletion")),
                1 => {}
                count => {
                    return Err(action_error(
                        action_id,
                        format!("Too many data[count={count}] found"),
                    ));
                }
            }
            let row = rows[0].clone();
            let (deleted, _) = service.delete_by_id_and_version(&row).await?;
            if deleted == 0 {
                return Err(action_error(action_id, "Data not found on do deletion"));
            }
            let id = row_id(&row)?;
            log.delete_count = 1;
            touched_rows(log, std::slice::from_ref(&row));
            triggered.push(TriggeredPipeline {
                schema: schema.clone(),
                trigger: TopicTrigger::delete(row, id),
            });
            Ok(())
        }
        CompiledAction::DeleteRows {
            action_id,
            schema,
            by,
            ..
        } => {
            let criteria = by.to_criteria(variables, data_context).await?;
            set_find_by(log, &criteria);
            let service = runtime.topic_data_service(schema, data_context).await?;
            let rows = service.find(&criteria).await?;
            let mut touched = Vec::new();
            let mut error: Option<KernelError> = None;
            for row in rows {
                let (deleted, _) = service.delete_by_id_and_version(&row).await?;
                if deleted == 0 {
                    error = Some(action_error(
                        action_id,
                        "Data not found on do deletion, bulk deletion stopped",
                    ));
                    break;
                }
                touched.push(row.clone());
                let id = row_id(&row)?;
                triggered.push(TriggeredPipeline {
                    schema: schema.clone(),
                    trigger: TopicTrigger::delete(row, id),
                });
            }
            log.delete_count = touched.len() as i64;
            touched_rows(log, &touched);
            match error {
                Some(error) => Err(error),
                None => Ok(()),
            }
        }
        _ => Err(action_error("", "action is not a delete action")),
    }
}
