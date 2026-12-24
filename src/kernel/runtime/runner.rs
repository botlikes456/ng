use std::sync::Arc;
use std::time::Instant;

use tokio::task::JoinSet;

use crate::data::DataContext;
use crate::data::storage_bridge::PipelineVariables;
use crate::kernel::action::{
    ActionExecution, TriggeredPipeline, create_action_log, create_action_log_without_uid,
    execute_action,
};
use crate::kernel::compile::{CompiledPipeline, CompiledStage, CompiledUnit};
use crate::kernel::config::{KernelConfig, LoopExecutionMode};
use crate::kernel::error::KernelError;
use crate::kernel::runtime::KernelRuntime;
use crate::kernel::runtime::context::{PipelineRunContext, PipelineRunOutput};
use crate::model::{MonitorLogStage, MonitorLogStatus, MonitorLogUnit, PipelineMonitorLog, Value};

fn stage_units_mut(log: &mut MonitorLogStage) -> &mut Vec<MonitorLogUnit> {
    if log.units.is_none() {
        log.units = Some(Vec::new());
    }
    log.units.as_mut().expect("units initialized")
}

pub async fn run_pipeline(
    runtime: Arc<KernelRuntime>,
    compiled: Arc<CompiledPipeline>,
    context: &PipelineRunContext,
) -> Result<PipelineRunOutput, KernelError> {
    let data_context = context.data_context.clone();
    let mut variables =
        PipelineVariables::new(context.previous_data.clone(), context.current_data.clone())
            .with_topic(context.trigger_topic_schema.topic().clone());
    let mut triggered = Vec::new();
    let started = Instant::now();
    let start_time = data_context.clock.now();
    let mut monitor_log = PipelineMonitorLog {
        uid: Some(data_context.ids.next_id().await?.to_string()),
        trace_id: Some(context.trace_id.clone()),
        pipeline_id: Some(compiled.pipeline.pipeline_id.clone()),
        topic_id: Some(compiled.trigger_topic_id.clone()),
        data_id: Some(context.data_id),
        old_value: context.previous_data.clone(),
        new_value: context.current_data.clone(),
        stages: Some(Vec::new()),
        status: Some(MonitorLogStatus::Done),
        start_time: Some(start_time),
        spent_in_mills: 0,
        error: None,
        prerequisite: Some(true),
        prerequisite_defined_as: Some(compiled.prerequisite_defined_as.clone()),
    };
    let prerequisite_result = match &compiled.prerequisite {
        Some(condition) => condition.evaluate(&variables, &data_context).await,
        None => Ok(true),
    };
    match prerequisite_result {
        Err(error) => {
            monitor_log.status = Some(MonitorLogStatus::Error);
            monitor_log.error = Some(error.to_string());
        }
        Ok(false) => {
            monitor_log.prerequisite = Some(false);
            monitor_log.status = Some(MonitorLogStatus::Done);
        }
        Ok(true) => {
            monitor_log.prerequisite = Some(true);
            let mut all_success = true;
            if monitor_log.stages.is_none() {
                monitor_log.stages = Some(Vec::new());
            }
            for stage in &compiled.stages {
                let (stage_log, success, updated_variables) = run_stage(
                    &runtime,
                    stage.clone(),
                    data_context.clone(),
                    &context.trace_id,
                    &runtime.config,
                    variables,
                    &mut triggered,
                )
                .await;
                variables = updated_variables;
                monitor_log
                    .stages
                    .as_mut()
                    .expect("stages initialized")
                    .push(stage_log);
                if !success {
                    all_success = false;
                    break;
                }
            }
            monitor_log.status = Some(if all_success {
                MonitorLogStatus::Done
            } else {
                MonitorLogStatus::Error
            });
        }
    }
    monitor_log.spent_in_mills = started.elapsed().as_millis() as i64;
    Ok(PipelineRunOutput {
        monitor_log,
        triggered,
    })
}

async fn run_stage(
    runtime: &Arc<KernelRuntime>,
    stage: Arc<CompiledStage>,
    data_context: DataContext,
    trace_id: &str,
    config: &KernelConfig,
    mut variables: PipelineVariables,
    triggered: &mut Vec<TriggeredPipeline>,
) -> (MonitorLogStage, bool, PipelineVariables) {
    let started = Instant::now();
    let now = data_context.clock.now();
    let mut log = MonitorLogStage {
        stage_id: Some(stage.stage_id.clone()),
        name: Some(stage.name.clone()),
        units: Some(Vec::new()),
        status: Some(MonitorLogStatus::Done),
        start_time: Some(now),
        spent_in_mills: 0,
        error: None,
        prerequisite: None,
        prerequisite_defined_as: Some(stage.prerequisite_defined_as.clone()),
    };
    let prerequisite_result = match &stage.prerequisite {
        Some(condition) => condition.evaluate(&variables, &data_context).await,
        None => Ok(true),
    };
    let success;
    match prerequisite_result {
        Err(error) => {
            log.status = Some(MonitorLogStatus::Error);
            log.error = Some(error.to_string());
            success = false;
        }
        Ok(false) => {
            log.prerequisite = Some(false);
            log.status = Some(MonitorLogStatus::Done);
            success = true;
        }
        Ok(true) => {
            log.prerequisite = Some(true);
            let mut all_success = true;
            for unit in &stage.units {
                let (unit_logs, unit_success, updated_variables) = run_unit(
                    runtime,
                    unit.clone(),
                    data_context.clone(),
                    trace_id,
                    config,
                    variables,
                    triggered,
                )
                .await;
                variables = updated_variables;
                stage_units_mut(&mut log).extend(unit_logs);
                if !unit_success {
                    all_success = false;
                    break;
                }
            }
            success = all_success;
            log.status = Some(if all_success {
                MonitorLogStatus::Done
            } else {
                MonitorLogStatus::Error
            });
        }
    }
    log.spent_in_mills = started.elapsed().as_millis() as i64;
    (log, success, variables)
}

struct SingleUnitRequest {
    runtime: Arc<KernelRuntime>,
    unit: Arc<CompiledUnit>,
    data_context: DataContext,
    trace_id: String,
    config: KernelConfig,
    variables: PipelineVariables,
    triggered: Vec<TriggeredPipeline>,
    loop_name: Option<String>,
    loop_value: Option<Value>,
}

struct SingleUnitResult {
    log: MonitorLogUnit,
    success: bool,
    triggered: Vec<TriggeredPipeline>,
    variables: PipelineVariables,
}

async fn run_unit(
    runtime: &Arc<KernelRuntime>,
    unit: Arc<CompiledUnit>,
    data_context: DataContext,
    trace_id: &str,
    config: &KernelConfig,
    variables: PipelineVariables,
    triggered: &mut Vec<TriggeredPipeline>,
) -> (Vec<MonitorLogUnit>, bool, PipelineVariables) {
    let Some(loop_name) = unit.loop_variable_name.clone() else {
        let result = run_single_unit(SingleUnitRequest {
            runtime: runtime.clone(),
            unit,
            data_context,
            trace_id: trace_id.to_string(),
            config: config.clone(),
            variables,
            triggered: std::mem::take(triggered),
            loop_name: None,
            loop_value: None,
        })
        .await;
        *triggered = result.triggered;
        return (vec![result.log], result.success, result.variables);
    };
    match variables.find(&loop_name).cloned() {
        None | Some(Value::Null) => {
            let log = MonitorLogUnit {
                unit_id: unit.unit_id.clone(),
                name: unit.name.clone(),
                loop_variable_name: Some(loop_name),
                loop_variable_value: None,
                actions: Vec::new(),
                status: Some(MonitorLogStatus::Done),
                start_time: Some(data_context.clock.now()),
                spent_in_mills: 0,
                error: None,
                prerequisite: None,
                prerequisite_defined_as: None,
            };
            (vec![log], true, variables)
        }
        Some(Value::Array(items)) => match config.loop_execution {
            LoopExecutionMode::Sequential => {
                let mut logs = Vec::new();
                let mut success = true;
                for item in items {
                    let mut iter_variables = variables.shallow_clone();
                    iter_variables.put(loop_name.clone(), item.clone());
                    let result = run_single_unit(SingleUnitRequest {
                        runtime: runtime.clone(),
                        unit: unit.clone(),
                        data_context: data_context.clone(),
                        trace_id: trace_id.to_string(),
                        config: config.clone(),
                        variables: iter_variables,
                        triggered: std::mem::take(triggered),
                        loop_name: Some(loop_name.clone()),
                        loop_value: Some(item),
                    })
                    .await;
                    *triggered = result.triggered;
                    logs.push(result.log);
                    if !result.success {
                        success = false;
                        break;
                    }
                }
                (logs, success, variables)
            }
            LoopExecutionMode::Parallel { max_concurrency } => {
                let max_concurrency = max_concurrency.max(1);
                let mut logs = Vec::new();
                let mut success = true;
                for chunk in items.chunks(max_concurrency) {
                    let mut set = JoinSet::new();
                    for (index, item) in chunk.iter().cloned().enumerate() {
                        let runtime = runtime.clone();
                        let unit = unit.clone();
                        let data_context = data_context.clone();
                        let trace_id = trace_id.to_string();
                        let config = config.clone();
                        let mut iter_variables = variables.clone_all();
                        iter_variables.put(loop_name.clone(), item.clone());
                        let loop_name = loop_name.clone();
                        set.spawn(async move {
                            let result = run_single_unit(SingleUnitRequest {
                                runtime,
                                unit,
                                data_context,
                                trace_id,
                                config,
                                variables: iter_variables,
                                triggered: Vec::new(),
                                loop_name: Some(loop_name),
                                loop_value: Some(item),
                            })
                            .await;
                            (index, result.log, result.success, result.triggered)
                        });
                    }
                    let mut results: Vec<Option<(MonitorLogUnit, bool, Vec<TriggeredPipeline>)>> =
                        (0..chunk.len()).map(|_| None).collect();
                    while let Some(joined) = set.join_next().await {
                        match joined {
                            Ok((index, log, ok, chunk_triggered)) => {
                                results[index] = Some((log, ok, chunk_triggered));
                            }
                            Err(error) => {
                                success = false;
                                logs.push(MonitorLogUnit {
                                    unit_id: unit.unit_id.clone(),
                                    name: unit.name.clone(),
                                    loop_variable_name: Some(loop_name.clone()),
                                    loop_variable_value: None,
                                    actions: Vec::new(),
                                    status: Some(MonitorLogStatus::Error),
                                    start_time: Some(data_context.clock.now()),
                                    spent_in_mills: 0,
                                    error: Some(format!("parallel loop task failed: {error}")),
                                    prerequisite: None,
                                    prerequisite_defined_as: None,
                                });
                            }
                        }
                    }
                    for result in results.into_iter().flatten() {
                        let (log, ok, chunk_triggered) = result;
                        logs.push(log);
                        if !ok {
                            success = false;
                        }
                        triggered.extend(chunk_triggered);
                    }
                }
                (logs, success, variables)
            }
        },
        Some(other) => {
            let log = MonitorLogUnit {
                unit_id: unit.unit_id.clone(),
                name: unit.name.clone(),
                loop_variable_name: Some(loop_name.clone()),
                loop_variable_value: Some(other.clone().into_json()),
                actions: Vec::new(),
                status: Some(MonitorLogStatus::Error),
                start_time: Some(data_context.clock.now()),
                spent_in_mills: 0,
                error: Some(format!(
                    "Value of loop variable[{loop_name}] must be a list, current is [{other}]."
                )),
                prerequisite: None,
                prerequisite_defined_as: None,
            };
            (vec![log], false, variables)
        }
    }
}

async fn run_single_unit(request: SingleUnitRequest) -> SingleUnitResult {
    let SingleUnitRequest {
        runtime,
        unit,
        data_context,
        trace_id,
        config,
        mut variables,
        mut triggered,
        loop_name,
        loop_value,
    } = request;
    let started = Instant::now();
    let now = data_context.clock.now();
    let mut log = MonitorLogUnit {
        unit_id: unit.unit_id.clone(),
        name: unit.name.clone(),
        loop_variable_name: loop_name,
        loop_variable_value: loop_value.map(Value::into_json),
        actions: Vec::new(),
        status: None,
        start_time: Some(now),
        spent_in_mills: 0,
        error: None,
        prerequisite: None,
        prerequisite_defined_as: None,
    };
    let prerequisite_result = match &unit.prerequisite {
        Some(condition) => condition.evaluate(&variables, &data_context).await,
        None => Ok(true),
    };
    let mut success = true;
    match prerequisite_result {
        Err(error) => {
            success = false;
            log.status = Some(MonitorLogStatus::Error);
            log.error = Some(error.to_string());
        }
        Ok(false) => {
            log.prerequisite = Some(false);
            log.status = Some(MonitorLogStatus::Done);
        }
        Ok(true) => {
            log.prerequisite = Some(true);
            let mut all_success = true;
            for action in &unit.actions {
                let mut action_log = match create_action_log(action.as_ref(), &data_context).await {
                    Ok(log) => log,
                    Err(error) => {
                        let mut failed = create_action_log_without_uid(action.as_ref());
                        failed.status = Some(MonitorLogStatus::Error);
                        failed.error = Some(error.to_string());
                        log.actions.push(failed);
                        all_success = false;
                        break;
                    }
                };
                let action_success = execute_action(
                    action.as_ref(),
                    &mut ActionExecution {
                        runtime: runtime.as_ref(),
                        data_context: &data_context,
                        trace_id: &trace_id,
                        variables: &mut variables,
                        triggered: &mut triggered,
                        log: &mut action_log,
                        config: &config,
                    },
                )
                .await;
                log.actions.push(action_log);
                if !action_success {
                    all_success = false;
                    break;
                }
            }
            success = all_success;
            log.status = Some(if all_success {
                MonitorLogStatus::Done
            } else {
                MonitorLogStatus::Error
            });
        }
    }
    log.spent_in_mills = started.elapsed().as_millis() as i64;
    SingleUnitResult {
        log,
        success,
        triggered,
        variables,
    }
}
