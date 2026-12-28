use std::time::Duration;

use crate::action::{ActionExecution, touched_value};
use crate::compile::CompiledAction;
use crate::error::KernelError;
use crate::writer::ExternalWriterParams;
use ng_model::MonitorLogStatus;

pub async fn run_system_action(
    action: &CompiledAction,
    exec: &mut ActionExecution<'_>,
) -> Result<(), KernelError> {
    let data_context = exec.data_context;
    let variables = &mut *exec.variables;
    let log = &mut *exec.log;
    match action {
        CompiledAction::Alarm {
            prerequisite,
            prerequisite_defined_as,
            severity,
            message,
            ..
        } => {
            log.prerequisite_defined_as = Some(prerequisite_defined_as.clone());
            let should_run = match prerequisite {
                Some(condition) => condition.evaluate(variables, data_context).await?,
                None => true,
            };
            log.prerequisite = Some(should_run);
            if !should_run {
                log.status = Some(MonitorLogStatus::Done);
                return Ok(());
            }
            let value = message.evaluate(variables, data_context).await?;
            touched_value(log, &value);
            tracing::warn!(severity = ?severity, message = %value, "pipeline alarm");
            Ok(())
        }
        CompiledAction::CopyToMemory {
            variable_name,
            source,
            source_constant,
            ..
        } => {
            let value = source.evaluate(variables, data_context).await?;
            touched_value(log, &value);
            match source_constant {
                Some(raw) if !raw.trim().is_empty() => {
                    let mut constant_value = raw.trim().to_string();
                    if constant_value.starts_with('{') && constant_value.ends_with('}') {
                        constant_value = constant_value
                            .trim_start_matches('{')
                            .trim_end_matches('}')
                            .to_string();
                    }
                    let names: Vec<&str> = constant_value.split('.').collect();
                    let first = names.first().copied().unwrap_or("");
                    let rest = names
                        .get(1..)
                        .map(|parts| parts.join("."))
                        .unwrap_or_default();
                    if first.starts_with("&old") {
                        variables.put_with_from(variable_name.clone(), value, rest);
                    } else if variables.has(first) {
                        let (traceable, from) = variables.trace_variable(first);
                        if traceable {
                            let from = from.unwrap_or_default();
                            let from_path = if rest.is_empty() {
                                from
                            } else {
                                format!("{from}.{rest}")
                            };
                            variables.put_with_from(variable_name.clone(), value, from_path);
                        } else {
                            variables.put(variable_name.clone(), value);
                        }
                    } else {
                        variables.put_with_from(variable_name.clone(), value, constant_value);
                    }
                }
                _ => {
                    variables.put(variable_name.clone(), value);
                }
            }
            Ok(())
        }
        CompiledAction::WriteToExternal {
            event_code,
            writer,
            pat,
            url,
            ..
        } => {
            let cloned = variables.clone_all();
            let params = ExternalWriterParams {
                pat: pat.clone(),
                url: url.clone(),
                event_code: event_code.clone(),
                current_data: cloned.current_data,
                previous_data: cloned.previous_data,
                variables: Some(cloned.variables),
            };
            let timeout_secs = exec.config.standard_writer_timeout_secs;
            if timeout_secs == 0 {
                writer.run(params).await?;
            } else {
                match tokio::time::timeout(Duration::from_secs(timeout_secs), writer.run(params))
                    .await
                {
                    Ok(result) => {
                        result?;
                    }
                    Err(_) => {
                        return Err(KernelError::writer(format!(
                            "external writer timed out after {timeout_secs}s"
                        )));
                    }
                }
            }
            Ok(())
        }
        _ => Err(KernelError::action("", "action is not a system action")),
    }
}
