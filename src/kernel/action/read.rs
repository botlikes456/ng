use crate::data::TopicDataService;
use crate::kernel::action::{
    ActionExecution, set_find_by, touched_row, touched_rows, touched_value,
};
use crate::kernel::compile::CompiledAction;
use crate::kernel::error::KernelError;
use crate::model::{AggregateArithmetic, Row, Value};
use crate::storage::{Aggregate, Literal, SelectColumn};

fn action_error(action_id: &str, message: impl Into<String>) -> KernelError {
    KernelError::action(action_id, message.into())
}

fn topic_message(schema: &crate::data::TopicSchema) -> String {
    format!(
        "on topic[id={}, name={}]",
        schema.topic().topic_id,
        schema.topic().name
    )
}

async fn data_service(
    exec: &ActionExecution<'_>,
    schema: &std::sync::Arc<crate::data::TopicSchema>,
) -> Result<TopicDataService, KernelError> {
    exec.runtime
        .topic_data_service(schema, exec.data_context)
        .await
}

pub async fn run_read_action(
    action: &CompiledAction,
    exec: &mut ActionExecution<'_>,
) -> Result<(), KernelError> {
    match action {
        CompiledAction::ReadRow {
            action_id,
            schema,
            variable_name,
            by,
            ..
        } => {
            let criteria = by.to_criteria(exec.variables, exec.data_context).await?;
            set_find_by(exec.log, &criteria);
            let service = data_service(exec, schema).await?;
            let rows = service.find(&criteria).await?;
            let count = rows.len();
            if count == 0 {
                return Err(action_error(
                    action_id,
                    format!("Data not found, {}", topic_message(schema)),
                ));
            }
            if count > 1 {
                return Err(action_error(
                    action_id,
                    format!(
                        "Too many data[count={count}] found, {}",
                        topic_message(schema)
                    ),
                ));
            }
            let mut row = rows.into_iter().next().unwrap_or_default();
            if exec.config.decrypt_factor_value && schema.should_encrypt() {
                schema.decrypt_row(&mut row, exec.data_context).await?;
            }
            touched_rows(exec.log, std::slice::from_ref(&row));
            exec.variables
                .put(variable_name.clone(), Value::Object(row));
            Ok(())
        }
        CompiledAction::ReadRows {
            schema,
            variable_name,
            by,
            ..
        } => {
            let criteria = by.to_criteria(exec.variables, exec.data_context).await?;
            set_find_by(exec.log, &criteria);
            let service = data_service(exec, schema).await?;
            let mut rows = service.find(&criteria).await?;
            if exec.config.decrypt_factor_value && schema.should_encrypt() {
                for row in &mut rows {
                    schema.decrypt_row(row, exec.data_context).await?;
                }
            }
            touched_rows(exec.log, &rows);
            exec.variables.put(
                variable_name.clone(),
                Value::Array(rows.into_iter().map(Value::Object).collect()),
            );
            Ok(())
        }
        CompiledAction::ReadFactor {
            action_id,
            schema,
            variable_name,
            factor,
            column_name,
            arithmetic,
            by,
            ..
        } => {
            let criteria = by.to_criteria(exec.variables, exec.data_context).await?;
            set_find_by(exec.log, &criteria);
            let service = data_service(exec, schema).await?;
            let aggregate = match arithmetic {
                AggregateArithmetic::None => None,
                AggregateArithmetic::Count => Some(Aggregate::Count),
                AggregateArithmetic::Sum => Some(Aggregate::Sum),
                AggregateArithmetic::Avg => Some(Aggregate::Avg),
            };
            let factor_name = factor.name.trim().to_string();
            let column = SelectColumn {
                expression: Literal::column(column_name.clone()),
                alias: Some(factor_name.clone()),
                aggregate,
            };
            let rows = service
                .find_straight_values(&criteria, vec![column])
                .await?;
            let Some(first_row) = rows.first() else {
                return Err(action_error(
                    action_id,
                    format!("Data not found, {}", topic_message(schema)),
                ));
            };
            let mut value = first_row
                .get(&factor_name)
                .cloned()
                .or_else(|| first_row.values().next().cloned())
                .unwrap_or(Value::Null);
            if exec.config.decrypt_factor_value
                && schema.should_encrypt()
                && *arithmetic == AggregateArithmetic::None
                && !value.is_null()
            {
                value = decrypt_factor_value(schema, &factor_name, value, exec).await?;
            }
            touched_value(exec.log, &value);
            exec.variables.put(variable_name.clone(), value);
            Ok(())
        }
        CompiledAction::ReadFactors {
            schema,
            variable_name,
            factor,
            column_name,
            by,
            ..
        } => {
            let criteria = by.to_criteria(exec.variables, exec.data_context).await?;
            set_find_by(exec.log, &criteria);
            let service = data_service(exec, schema).await?;
            let factor_name = factor.name.trim().to_string();
            let rows = service
                .find_distinct_values(Some(&criteria), std::slice::from_ref(column_name), false)
                .await?;
            let mut values = Vec::with_capacity(rows.len());
            for row in rows {
                let value = row.get(&factor_name).cloned().unwrap_or(Value::Null);
                let value = if exec.config.decrypt_factor_value && schema.should_encrypt() {
                    decrypt_factor_value(schema, &factor_name, value, exec).await?
                } else {
                    value
                };
                values.push(value);
            }
            let values = Value::Array(values);
            touched_value(exec.log, &values);
            exec.variables.put(variable_name.clone(), values);
            Ok(())
        }
        CompiledAction::Exists {
            schema,
            variable_name,
            by,
            ..
        } => {
            let criteria = by.to_criteria(exec.variables, exec.data_context).await?;
            set_find_by(exec.log, &criteria);
            let service = data_service(exec, schema).await?;
            let existing = service.exists(&criteria).await?;
            exec.variables
                .put(variable_name.clone(), Value::Bool(existing));
            Ok(())
        }
        _ => Err(action_error("", "action is not a read action")),
    }
}

async fn decrypt_factor_value(
    schema: &std::sync::Arc<crate::data::TopicSchema>,
    factor_name: &str,
    value: Value,
    exec: &ActionExecution<'_>,
) -> Result<Value, KernelError> {
    let mut row = Row::new();
    row.insert(factor_name.to_string(), value);
    schema.decrypt_row(&mut row, exec.data_context).await?;
    Ok(row.get(factor_name).cloned().unwrap_or(Value::Null))
}

#[allow(dead_code)]
fn _ensure_touched_row(_: &Row) {
    let _ = touched_row;
}
