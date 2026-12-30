use bigdecimal::BigDecimal;
use indexmap::IndexMap;

use ng_model::{
    AccumulateMode, ActionType, AggregateArithmetic, Factor, MappingFactor, Row, Value,
};

use super::super::context::DataContext;
use super::super::date_time::cast_value_for_factor;
use super::super::error::DataError;
use super::super::topic_schema::TopicSchema;
use super::super::topic_shaper::AGGREGATE_ASSIST_COLUMN;
use super::parameter::{CompiledParameter, FactorLookup, compile_parameter};
use super::variables::PipelineVariables;

#[derive(Clone)]
pub struct CompiledMapping {
    factors: Vec<CompiledMappingFactor>,
}

#[derive(Clone)]
struct CompiledMappingFactor {
    factor: Factor,
    source: CompiledParameter,
    arithmetic: AggregateArithmetic,
    accumulate_mode: AccumulateMode,
}

pub fn normalize_accumulate_mode(action_type: ActionType, mode: AccumulateMode) -> AccumulateMode {
    match action_type {
        ActionType::InsertRow => AccumulateMode::Standard,
        ActionType::InsertOrMergeRow => {
            if mode == AccumulateMode::Reverse {
                AccumulateMode::Standard
            } else {
                mode
            }
        }
        ActionType::MergeRow | ActionType::WriteFactor => mode,
        _ => AccumulateMode::Standard,
    }
}

pub fn compile_mapping(
    schema: &TopicSchema,
    mapping: &[MappingFactor],
    accumulate_mode: AccumulateMode,
    lookup: &dyn FactorLookup,
) -> Result<CompiledMapping, DataError> {
    if mapping.is_empty() {
        return Err(DataError::invalid_data(
            "mapping requires at least one factor",
        ));
    }
    let mut factors = Vec::with_capacity(mapping.len());
    for mapping_factor in mapping {
        if mapping_factor.factor_id.is_blank() {
            return Err(DataError::invalid_data("mapping factor id is required"));
        }
        let factor = schema
            .factor_by_id(mapping_factor.factor_id.as_str())
            .ok_or_else(|| DataError::FactorNotFound {
                topic_id: schema.topic().topic_id.to_string(),
                factor_id: mapping_factor.factor_id.to_string(),
            })?
            .clone();
        if !schema.is_column_factor(&factor.name) {
            return Err(DataError::invalid_factor(format!(
                "factor[name={}] is not a column factor and cannot be a mapping target",
                factor.name
            )));
        }
        let source = mapping_factor.source.as_ref().ok_or_else(|| {
            DataError::invalid_data(format!(
                "mapping source is required for factor[{}]",
                factor.name
            ))
        })?;
        let source = compile_parameter(source, lookup)?;
        factors.push(CompiledMappingFactor {
            factor,
            source,
            arithmetic: mapping_factor
                .arithmetic
                .unwrap_or(AggregateArithmetic::None),
            accumulate_mode,
        });
    }
    Ok(CompiledMapping { factors })
}

impl CompiledMapping {
    pub async fn run(
        &self,
        original_data: Option<&Row>,
        variables: &PipelineVariables,
        ctx: &DataContext,
    ) -> Result<Row, DataError> {
        let mut data = Row::new();
        for factor in &self.factors {
            let value = factor.run(&mut data, original_data, variables, ctx).await?;
            data.insert(factor.factor.name.trim().to_string(), value);
        }
        Ok(data)
    }
}

impl CompiledMappingFactor {
    fn get_aggregate_assist(
        &self,
        data: &Row,
        return_default: bool,
    ) -> Option<IndexMap<String, Value>> {
        match data.get(AGGREGATE_ASSIST_COLUMN) {
            Some(Value::Object(assist)) => Some(assist.clone()),
            Some(Value::Null) | None => {
                if return_default {
                    Some(IndexMap::new())
                } else {
                    None
                }
            }
            _ => {
                if return_default {
                    Some(IndexMap::new())
                } else {
                    None
                }
            }
        }
    }

    fn set_aggregate_assist(&self, data: &mut Row, assist: IndexMap<String, Value>) {
        data.insert(AGGREGATE_ASSIST_COLUMN.to_string(), Value::Object(assist));
    }

    fn avg_count_key(&self) -> String {
        format!("{}.avg_count", self.factor.name.trim())
    }

    fn get_avg_count(&self, original_data: &Row) -> i64 {
        self.get_aggregate_assist(original_data, true)
            .unwrap_or_default()
            .get(&self.avg_count_key())
            .and_then(Value::as_i64)
            .unwrap_or(0)
    }

    fn set_avg_count(&self, data: &mut Row, value: i64) {
        let mut assist = self.get_aggregate_assist(data, true).unwrap_or_default();
        assist.insert(self.avg_count_key(), Value::Int(value));
        self.set_aggregate_assist(data, assist);
    }

    fn original_decimal(&self, original_data: Option<&Row>) -> BigDecimal {
        original_data
            .and_then(|data| data.get(self.factor.name.trim()))
            .and_then(Value::as_decimal)
            .unwrap_or_else(|| BigDecimal::from(0))
    }

    async fn evaluate_decimal(
        &self,
        variables: &PipelineVariables,
        ctx: &DataContext,
    ) -> Result<BigDecimal, DataError> {
        let value = self.source.evaluate(variables, ctx).await?;
        Ok(value.as_decimal().unwrap_or_else(|| BigDecimal::from(0)))
    }

    async fn evaluate_previous_decimal(
        &self,
        variables: &PipelineVariables,
        ctx: &DataContext,
    ) -> Result<BigDecimal, DataError> {
        let previous = variables.backward_to_previous();
        self.evaluate_decimal(&previous, ctx).await
    }

    async fn run(
        &self,
        data: &mut Row,
        original_data: Option<&Row>,
        variables: &PipelineVariables,
        ctx: &DataContext,
    ) -> Result<Value, DataError> {
        match self.arithmetic {
            AggregateArithmetic::None => {
                let value = self.source.evaluate(variables, ctx).await?;
                if value.is_null() {
                    Ok(Value::Null)
                } else {
                    cast_value_for_factor(&value, &self.factor)
                }
            }
            AggregateArithmetic::Sum => {
                let current = self.evaluate_decimal(variables, ctx).await?;
                match original_data {
                    None => {
                        if self.accumulate_mode == AccumulateMode::Reverse {
                            return Err(DataError::invalid_data(
                                "reverse accumulating is not allowed without existing data",
                            ));
                        }
                        Ok(Value::Decimal(current))
                    }
                    Some(original) => {
                        let original_value = self.original_decimal(Some(original));
                        if self.accumulate_mode == AccumulateMode::Cumulate {
                            Ok(Value::Decimal(current + original_value))
                        } else if variables.has_previous_trigger_data() {
                            if self.accumulate_mode == AccumulateMode::Reverse {
                                let previous =
                                    self.evaluate_previous_decimal(variables, ctx).await?;
                                Ok(Value::Decimal(original_value - previous))
                            } else {
                                let previous =
                                    self.evaluate_previous_decimal(variables, ctx).await?;
                                Ok(Value::Decimal(original_value - previous + current))
                            }
                        } else if self.accumulate_mode == AccumulateMode::Reverse {
                            Err(DataError::invalid_data(
                                "reverse accumulating requires previous trigger data",
                            ))
                        } else {
                            Ok(Value::Decimal(original_value + current))
                        }
                    }
                }
            }
            AggregateArithmetic::Avg => {
                let evaluated = self.source.evaluate(variables, ctx).await?;
                let current = evaluated
                    .as_decimal()
                    .unwrap_or_else(|| BigDecimal::from(0));
                match original_data {
                    None => {
                        if self.accumulate_mode == AccumulateMode::Reverse {
                            return Err(DataError::invalid_data(
                                "reverse accumulating is not allowed without existing data",
                            ));
                        }
                        self.set_avg_count(data, 1);
                        if evaluated.is_null() {
                            Ok(Value::Null)
                        } else {
                            Ok(evaluated)
                        }
                    }
                    Some(original) => {
                        let original_value = self.original_decimal(Some(original));
                        let count = self.get_avg_count(original);
                        if self.accumulate_mode == AccumulateMode::Cumulate {
                            if count < 0 {
                                return Err(DataError::invalid_data("invalid average count"));
                            }
                            let value = (original_value * BigDecimal::from(count) + current)
                                / BigDecimal::from(count + 1);
                            self.set_avg_count(data, count + 1);
                            Ok(Value::Decimal(value))
                        } else if variables.has_previous_trigger_data() {
                            if count == 0 {
                                return Err(DataError::invalid_data(
                                    "average count is zero and cannot accumulate on change",
                                ));
                            }
                            if self.accumulate_mode == AccumulateMode::Reverse {
                                if count == 1 {
                                    self.set_avg_count(data, 0);
                                    Ok(Value::Decimal(BigDecimal::from(0)))
                                } else {
                                    let previous =
                                        self.evaluate_previous_decimal(variables, ctx).await?;
                                    let value = (original_value * BigDecimal::from(count)
                                        - previous)
                                        / BigDecimal::from(count - 1);
                                    self.set_avg_count(data, count - 1);
                                    Ok(Value::Decimal(value))
                                }
                            } else {
                                let previous =
                                    self.evaluate_previous_decimal(variables, ctx).await?;
                                let value = (original_value * BigDecimal::from(count) + current
                                    - previous)
                                    / BigDecimal::from(count);
                                self.set_avg_count(data, count);
                                Ok(Value::Decimal(value))
                            }
                        } else if self.accumulate_mode == AccumulateMode::Reverse {
                            Err(DataError::invalid_data(
                                "reverse accumulating requires previous trigger data",
                            ))
                        } else {
                            let value = (original_value * BigDecimal::from(count) + current)
                                / BigDecimal::from(count + 1);
                            self.set_avg_count(data, count + 1);
                            Ok(Value::Decimal(value))
                        }
                    }
                }
            }
            AggregateArithmetic::Count => match original_data {
                None => {
                    if self.accumulate_mode == AccumulateMode::Reverse {
                        return Err(DataError::invalid_data(
                            "reverse accumulating is not allowed without existing data",
                        ));
                    }
                    Ok(Value::Int(1))
                }
                Some(original) => {
                    let original_count = self
                        .original_decimal(Some(original))
                        .to_string()
                        .parse::<i64>()
                        .unwrap_or(0);
                    if self.accumulate_mode == AccumulateMode::Cumulate {
                        Ok(Value::Int(original_count + 1))
                    } else if variables.has_previous_trigger_data() {
                        if self.accumulate_mode == AccumulateMode::Reverse {
                            if original_count <= 0 {
                                return Err(DataError::invalid_data(
                                    "count is <= 0 and cannot reverse",
                                ));
                            }
                            Ok(Value::Int(original_count - 1))
                        } else {
                            Ok(Value::Int(if original_count == 0 {
                                1
                            } else {
                                original_count
                            }))
                        }
                    } else if self.accumulate_mode == AccumulateMode::Reverse {
                        Err(DataError::invalid_data(
                            "reverse accumulating requires previous trigger data",
                        ))
                    } else {
                        Ok(Value::Int(original_count + 1))
                    }
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ng_model::{FactorType, Parameter, Topic, TopicKind, TopicType};

    fn compiled_factor() -> CompiledMappingFactor {
        let schema = TopicSchema::new(Topic {
            topic_id: "t".into(),
            name: "t".into(),
            topic_type: TopicType::Distinct,
            kind: TopicKind::Business,
            factors: vec![Factor::new("f1", "total", FactorType::Number)],
            ..Topic::default()
        })
        .unwrap();
        let mapping = [MappingFactor {
            source: Some(Parameter::topic_factor("source", "src")),
            factor_id: "f1".into(),
            arithmetic: None,
        }];
        let lookup = |_: &ng_model::TopicId, _: &ng_model::FactorId| -> Result<String, DataError> {
            Ok("total".to_string())
        };
        let compiled =
            compile_mapping(&schema, &mapping, AccumulateMode::Standard, &lookup).unwrap();
        compiled.factors.into_iter().next().unwrap()
    }

    #[test]
    fn aggregate_assist_access_handles_all_value_shapes() {
        let factor = compiled_factor();
        let mut row = Row::new();
        assert!(factor.get_aggregate_assist(&row, false).is_none());
        assert_eq!(
            factor.get_aggregate_assist(&row, true).unwrap().len(),
            0
        );
        row.insert(AGGREGATE_ASSIST_COLUMN.to_string(), Value::Null);
        assert!(factor.get_aggregate_assist(&row, false).is_none());
        assert_eq!(
            factor.get_aggregate_assist(&row, true).unwrap().len(),
            0
        );
        row.insert(
            AGGREGATE_ASSIST_COLUMN.to_string(),
            Value::String("not-object".into()),
        );
        assert!(factor.get_aggregate_assist(&row, false).is_none());
        assert_eq!(
            factor.get_aggregate_assist(&row, true).unwrap().len(),
            0
        );
        let mut assist = IndexMap::new();
        assist.insert("total.avg_count".to_string(), Value::Int(3));
        row.insert(
            AGGREGATE_ASSIST_COLUMN.to_string(),
            Value::Object(assist.clone()),
        );
        assert_eq!(factor.get_aggregate_assist(&row, false), Some(assist));
        assert_eq!(factor.get_avg_count(&row), 3);
        row.insert(
            AGGREGATE_ASSIST_COLUMN.to_string(),
            Value::Object(
                [("total.avg_count".to_string(), Value::String("bad".into()))]
                    .into_iter()
                    .collect(),
            ),
        );
        assert_eq!(factor.get_avg_count(&row), 0);
        row.insert(
            AGGREGATE_ASSIST_COLUMN.to_string(),
            Value::Object(IndexMap::new()),
        );
        assert_eq!(factor.get_avg_count(&row), 0);
    }
    fn failing_factor(
        arithmetic: AggregateArithmetic,
        accumulate_mode: AccumulateMode,
    ) -> CompiledMappingFactor {
        let schema = TopicSchema::new(Topic {
            topic_id: "t".into(),
            name: "t".into(),
            topic_type: TopicType::Distinct,
            kind: TopicKind::Business,
            factors: vec![Factor::new("f1", "total", FactorType::Number)],
            ..Topic::default()
        })
        .unwrap();
        let mapping = [MappingFactor {
            source: Some(Parameter::variable("1.&count", None)),
            factor_id: "f1".into(),
            arithmetic: Some(arithmetic),
        }];
        let lookup = |_: &ng_model::TopicId, _: &ng_model::FactorId| -> Result<String, DataError> {
            Ok("total".to_string())
        };
        let _ = lookup(&ng_model::TopicId::new("t"), &ng_model::FactorId::new("f1"));
        let compiled =
            compile_mapping(&schema, &mapping, accumulate_mode, &lookup).unwrap();
        compiled.factors.into_iter().next().unwrap()
    }

    fn context() -> DataContext {
        DataContext::new(crate::Principal::new("t1"))
    }

    fn current_vars() -> PipelineVariables {
        let mut current = Row::new();
        current.insert("1".to_string(), Value::Int(5));
        PipelineVariables::new(None, Some(current))
    }

    #[tokio::test]
    async fn mapping_run_propagates_source_and_previous_evaluation_errors() {
        let mut ctx_data = Row::new();
        let ctx = context();
        let vars = current_vars();

        for arithmetic in [
            AggregateArithmetic::None,
            AggregateArithmetic::Sum,
            AggregateArithmetic::Avg,
        ] {
            let factor = failing_factor(arithmetic, AccumulateMode::Standard);
            assert!(factor
                .run(&mut ctx_data, None, &vars, &ctx)
                .await
                .is_err());
        }

        // Previous trigger evaluation errors for Sum and Avg with original data.
        let mut previous_trigger = Row::new();
        previous_trigger.insert("1".to_string(), Value::Int(5));
        let mut current = Row::new();
        current.insert("1".to_string(), Value::Array(Vec::new()));
        let vars_with_previous = PipelineVariables::new(Some(previous_trigger), Some(current));
        let mut original = Row::new();
        original.insert("total".to_string(), Value::Int(10));
        let mut assist = IndexMap::new();
        assist.insert("total.avg_count".to_string(), Value::Int(2));
        original.insert(AGGREGATE_ASSIST_COLUMN.to_string(), Value::Object(assist));

        for arithmetic in [AggregateArithmetic::Sum, AggregateArithmetic::Avg] {
            for mode in [AccumulateMode::Reverse, AccumulateMode::Standard] {
                let factor = failing_factor(arithmetic, mode);
                assert!(factor
                    .run(&mut ctx_data, Some(&original), &vars_with_previous, &ctx)
                    .await
                    .is_err());
            }
        }

        // Avg reverse with count == 1 succeeds without evaluating previous data.
        let mut assist_one = IndexMap::new();
        assist_one.insert("total.avg_count".to_string(), Value::Int(1));
        let mut original_one = Row::new();
        original_one.insert("total".to_string(), Value::Int(10));
        original_one.insert(AGGREGATE_ASSIST_COLUMN.to_string(), Value::Object(assist_one));
        let factor = failing_factor(AggregateArithmetic::Avg, AccumulateMode::Reverse);
        assert!(factor
            .run(&mut ctx_data, Some(&original_one), &vars_with_previous, &ctx)
            .await
            .is_ok());
    }

}
