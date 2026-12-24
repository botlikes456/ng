pub mod delete;
pub mod read;
pub mod retry;
pub mod system;
pub mod write;

use std::sync::Arc;
use std::time::Instant;

use serde_json::{Value as JsonValue, json};

use crate::data::{DataContext, PipelineVariables, TopicSchema};
use crate::kernel::compile::CompiledAction;
use crate::kernel::config::KernelConfig;
use crate::kernel::runtime::KernelRuntime;
use crate::model::{MonitorLogAction, MonitorLogStatus, Row, TopicTrigger, Value, row_to_json};
use crate::storage::Criteria;

#[derive(Clone)]
pub struct TriggeredPipeline {
    pub schema: Arc<TopicSchema>,
    pub trigger: TopicTrigger,
}

pub struct ActionExecution<'a> {
    pub runtime: &'a KernelRuntime,
    pub data_context: &'a DataContext,
    pub trace_id: &'a str,
    pub variables: &'a mut PipelineVariables,
    pub triggered: &'a mut Vec<TriggeredPipeline>,
    pub log: &'a mut MonitorLogAction,
    pub config: &'a KernelConfig,
}

pub fn create_action_log_without_uid(action: &CompiledAction) -> MonitorLogAction {
    MonitorLogAction {
        uid: String::new(),
        action_id: action.action_id().clone(),
        action_type: Some(action.action_type()),
        status: None,
        start_time: None,
        spent_in_mills: 0,
        error: None,
        prerequisite: None,
        prerequisite_defined_as: None,
        insert_count: 0,
        update_count: 0,
        delete_count: 0,
        defined_as: Some(action.defined_as().clone()),
        find_by: None,
        touched: None,
    }
}

pub async fn create_action_log(
    action: &CompiledAction,
    ctx: &DataContext,
) -> Result<MonitorLogAction, crate::data::DataError> {
    let mut log = create_action_log_without_uid(action);
    log.uid = ctx.ids.next_id().await?.to_string();
    Ok(log)
}

pub async fn execute_action(action: &CompiledAction, exec: &mut ActionExecution<'_>) -> bool {
    let started = Instant::now();
    exec.log.start_time = Some(exec.data_context.clock.now());
    let result = match action {
        CompiledAction::Alarm { .. }
        | CompiledAction::CopyToMemory { .. }
        | CompiledAction::WriteToExternal { .. } => system::run_system_action(action, exec).await,
        CompiledAction::ReadRow { .. }
        | CompiledAction::ReadRows { .. }
        | CompiledAction::ReadFactor { .. }
        | CompiledAction::ReadFactors { .. }
        | CompiledAction::Exists { .. } => read::run_read_action(action, exec).await,
        CompiledAction::InsertRow { .. }
        | CompiledAction::InsertOrMergeRow { .. }
        | CompiledAction::MergeRow { .. }
        | CompiledAction::WriteFactor { .. } => write::run_write_action(action, exec).await,
        CompiledAction::DeleteRow { .. } | CompiledAction::DeleteRows { .. } => {
            delete::run_delete_action(action, exec).await
        }
    };
    exec.log.spent_in_mills = started.elapsed().as_millis() as i64;
    match result {
        Ok(()) => {
            exec.log.status = Some(MonitorLogStatus::Done);
            true
        }
        Err(error) => {
            exec.log.status = Some(MonitorLogStatus::Error);
            exec.log.error = Some(error.to_string());
            false
        }
    }
}

pub(crate) fn set_find_by(log: &mut MonitorLogAction, criteria: &Criteria) {
    log.find_by = serde_json::to_value(criteria).ok();
}

pub(crate) fn touched_row(log: &mut MonitorLogAction, row: &Row) {
    log.touched = Some(json!({ "data": row_to_json(row) }));
}

pub(crate) fn touched_rows(log: &mut MonitorLogAction, rows: &[Row]) {
    log.touched = Some(json!({
        "data": rows.iter().map(row_to_json).collect::<Vec<JsonValue>>(),
    }));
}

pub(crate) fn touched_value(log: &mut MonitorLogAction, value: &Value) {
    log.touched = Some(json!({ "data": value.clone().into_json() }));
}
