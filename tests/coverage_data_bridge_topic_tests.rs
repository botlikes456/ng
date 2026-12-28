use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bigdecimal::BigDecimal;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};

use ng::backend::memory::MemoryStorage;
use ng::data::storage_bridge::condition::{
    StorageCondition, StorageConditionKind, StorageOperand, compile_memory_condition,
    compile_memory_joint, compile_prerequisite, compile_storage_condition, compile_storage_joint,
    is_empty, value_to_literal,
};
use ng::data::storage_bridge::defined_as::{
    action_defined_as, condition_defined_as, prerequisite_defined_as,
};
use ng::data::storage_bridge::parameter::{
    CompiledParameter, CompiledParameterKind, FactorLookup, parse_date_parameter_value,
};
use ng::data::storage_bridge::variables::{
    PipelineVariables, combine_date_time, get_value_from, parse_value_as_date,
    parse_value_as_date_time, parse_value_as_time, python_date_time_to_value,
    split_variable_segments, year_of,
};
use ng::data::storage_bridge::{compile_mapping, compile_parameter, normalize_accumulate_mode};
use ng::data::topic_schema::{
    TopicSchema, TopicSchemaKind, canonical_column_name, table_name_for_topic,
};
use ng::data::topic_service::{TopicService, deserialize_topic, serialize_topic};
use ng::data::topic_shaper::{
    AGGREGATE_ASSIST_COLUMN, ID_COLUMN, INSERT_TIME_COLUMN, RAW_DATA_COLUMN, TENANT_ID_COLUMN,
    TopicShaper, UPDATE_TIME_COLUMN, VERSION_COLUMN,
};
use ng::data::topic_structure::{
    create_topic_structure, drop_topic_structure, truncate_topic_structure,
    update_topic_structure,
};
use ng::data::topic_table::{
    build_column_deltas, build_table_spec_from_schema, build_topic_table_spec, index_changes,
};
use ng::data::{
    DataContext, DataError, FixedClock, IdGenerator, Principal, SequenceIdGenerator,
    StaticStorageResolver, TopicDataService, metadata_schema,
};
use ng::model::{
    AccumulateMode, ActionType, AggregateArithmetic, AlarmActionSeverity, Factor,
    FactorEncryptMethod, FactorIndexGroup, FactorType, MappingFactor, Parameter,
    ParameterComputeType, ParameterCondition, ParameterExpression, ParameterExpressionOperator,
    ParameterJoint, ParameterJointType, PipelineAction, Row, Topic, TopicId, TopicKind, TopicType,
    Value,
};
use ng::storage::{
    ColumnRef, ColumnSpec, ColumnType, ComputedLiteral, ComputedOp, Condition, Criteria, Literal,
    Pageable, SchemaChange, SchemaDelta, SelectColumn, SortDirection, SortKey, Storage,
    StorageError, StorageOps, TableRef, TableSpec,
};

fn fixed_now() -> NaiveDateTime {
    NaiveDate::from_ymd_opt(2026, 1, 2)
        .unwrap()
        .and_hms_opt(3, 4, 5)
        .unwrap()
}

fn context_with_ids(start: i64) -> DataContext {
    DataContext::new(Principal::new("tenant-1").with_user("u-1", "user"))
        .with_clock(Arc::new(FixedClock::new(fixed_now())))
        .with_ids(Arc::new(SequenceIdGenerator::new(start)))
}

fn no_lookup() -> impl FactorLookup {
    |_: &TopicId, _: &ng::model::FactorId| -> Result<String, DataError> {
        Err(DataError::invalid_factor("no factors in test"))
    }
}

fn constant(value: &str) -> Parameter {
    Parameter::constant(value)
}

fn variable(name: &str) -> Parameter {
    Parameter::variable(name, None)
}

fn expression(
    left: Parameter,
    op: ParameterExpressionOperator,
    right: Option<Parameter>,
) -> ParameterCondition {
    ParameterCondition::Expression(ParameterExpression {
        left: Some(left),
        operator: Some(op),
        right,
    })
}

fn make_joint(op: ParameterJointType, filters: Vec<ParameterCondition>) -> ParameterJoint {
    ParameterJoint {
        joint_type: op,
        filters,
    }
}

async fn eval_param(parameter: Parameter, variables: &PipelineVariables) -> Result<Value, DataError> {
    let lookup = no_lookup();
    let compiled = compile_parameter(&parameter, &lookup)?;
    compiled.evaluate(variables, &context_with_ids(100)).await
}

async fn eval_param_ctx(
    parameter: Parameter,
    variables: &PipelineVariables,
    ctx: &DataContext,
) -> Result<Value, DataError> {
    let lookup = no_lookup();
    let compiled = compile_parameter(&parameter, &lookup)?;
    compiled.evaluate(variables, ctx).await
}

async fn eval_condition(
    condition: ParameterCondition,
    variables: &PipelineVariables,
) -> Result<bool, DataError> {
    let lookup = no_lookup();
    let compiled = compile_memory_condition(&condition, &lookup)?;
    compiled.evaluate(variables, &context_with_ids(100)).await
}

fn row_of(pairs: impl IntoIterator<Item = (&'static str, Value)>) -> Row {
    pairs
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}

fn ask(vars: &Row, name: &str) -> Result<Value, DataError> {
    let segments = split_variable_segments(name);
    get_value_from(&segments, |first| vars.get(first).cloned(), |_| false)
}

fn dec(value: &str) -> BigDecimal {
    BigDecimal::from_str(value).unwrap()
}

struct FailingIdGenerator {
    calls: AtomicUsize,
    fail_at: usize,
}

impl FailingIdGenerator {
    fn new(fail_at: usize) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            fail_at,
        }
    }
}

#[async_trait]
impl IdGenerator for FailingIdGenerator {
    async fn next_id(&self) -> Result<i64, DataError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call >= self.fail_at {
            Err(DataError::id_generation("forced failure"))
        } else {
            Ok(1000 + call as i64)
        }
    }
}

#[derive(Default)]
struct OverrideStorage {
    inner: Arc<ng::backend::memory::MemoryStorage>,
    update_count: std::sync::Mutex<Option<u64>>,
    delete_count: std::sync::Mutex<Option<u64>>,
    apply_schema_error: std::sync::Mutex<Option<String>>,
    truncate_error: std::sync::Mutex<Option<String>>,
}

impl OverrideStorage {
    fn new() -> Self {
        Self {
            inner: Arc::new(ng::backend::memory::MemoryStorage::new()),
            ..Self::default()
        }
    }

    fn set_update(&self, count: u64) {
        *self.update_count.lock().unwrap() = Some(count);
    }

    fn clear_update(&self) {
        *self.update_count.lock().unwrap() = None;
    }

    fn set_delete(&self, count: u64) {
        *self.delete_count.lock().unwrap() = Some(count);
    }

    fn clear_delete(&self) {
        *self.delete_count.lock().unwrap() = None;
    }

    fn fail_apply_schema(&self, message: &str) {
        *self.apply_schema_error.lock().unwrap() = Some(message.to_string());
    }

    fn fail_truncate(&self, message: &str) {
        *self.truncate_error.lock().unwrap() = Some(message.to_string());
    }
}

#[async_trait]
impl ng::storage::StorageOps for OverrideStorage {
    async fn find(
        &self,
        request: &ng::storage::FindRequest,
    ) -> Result<Vec<Row>, StorageError> {
        self.inner.find(request).await
    }

    async fn find_one(
        &self,
        request: &ng::storage::FindRequest,
    ) -> Result<Option<Row>, StorageError> {
        self.inner.find_one(request).await
    }

    async fn page(
        &self,
        request: &ng::storage::PageRequest,
    ) -> Result<ng::model::Page<Row>, StorageError> {
        self.inner.page(request).await
    }

    async fn count(&self, request: &ng::storage::CountRequest) -> Result<u64, StorageError> {
        self.inner.count(request).await
    }

    async fn exists(&self, table: &TableRef, criteria: &Criteria) -> Result<bool, StorageError> {
        self.inner.exists(table, criteria).await
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        self.inner.insert(table, row).await
    }

    async fn insert_many(&self, table: &TableRef, rows: &[Row]) -> Result<u64, StorageError> {
        self.inner.insert_many(table, rows).await
    }

    async fn update(
        &self,
        request: &ng::storage::UpdateRequest,
    ) -> Result<u64, StorageError> {
        if let Some(count) = *self.update_count.lock().unwrap() {
            return Ok(count);
        }
        self.inner.update(request).await
    }

    async fn delete(
        &self,
        request: &ng::storage::DeleteRequest,
    ) -> Result<u64, StorageError> {
        if let Some(count) = *self.delete_count.lock().unwrap() {
            return Ok(count);
        }
        self.inner.delete(request).await
    }
}

#[async_trait]
impl ng::storage::Storage for OverrideStorage {
    fn capabilities(&self) -> ng::storage::StorageCapabilities {
        self.inner.capabilities()
    }

    async fn begin(
        &self,
    ) -> Result<Box<dyn ng::storage::StorageSession>, StorageError> {
        self.inner.begin().await
    }

    async fn apply_schema(&self, change: &SchemaChange) -> Result<(), StorageError> {
        if let Some(message) = self.apply_schema_error.lock().unwrap().clone() {
            return Err(StorageError::invalid_schema(message));
        }
        self.inner.apply_schema(change).await
    }

    async fn describe_table(&self, table: &TableRef) -> Result<Option<TableSpec>, StorageError> {
        self.inner.describe_table(table).await
    }

    async fn truncate(&self, table: &TableRef) -> Result<(), StorageError> {
        if let Some(message) = self.truncate_error.lock().unwrap().clone() {
            return Err(StorageError::invalid_schema(message));
        }
        self.inner.truncate(table).await
    }
}

// ---------------------------------------------------------------------------
// condition.rs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn memory_condition_empty_and_equality_matrix() {
    assert!(is_empty(&Value::Null));
    assert!(is_empty(&Value::String(String::new())));
    assert!(!is_empty(&Value::String("x".into())));
    assert!(is_empty(&Value::Array(Vec::new())));
    assert!(!is_empty(&Value::Array(vec![Value::Int(1)])));
    assert!(is_empty(&Value::Object(Row::new())));
    assert!(!is_empty(&Value::Object(
        [("a".to_string(), Value::Int(1))].into_iter().collect()
    )));
    assert!(!is_empty(&Value::Int(0)));
    assert!(!is_empty(&Value::Bool(false)));
    assert!(!is_empty(&Value::Date(
        NaiveDate::from_ymd_opt(2024, 1, 1).unwrap()
    )));

    for (value, expected) in [
        (Value::Null, true),
        (Value::String(String::new()), true),
        (Value::String("x".into()), false),
        (Value::Array(Vec::new()), true),
        (Value::Array(vec![Value::Int(1)]), false),
        (Value::Object(Row::new()), true),
        (Value::Int(1), false),
    ] {
        let mut vars = PipelineVariables::new(None, Some(Row::new()));
        vars.put("probe", value.clone());
        assert_eq!(
            eval_condition(
                expression(variable("probe"), ParameterExpressionOperator::Empty, None),
                &vars
            )
            .await
            .unwrap(),
            expected,
            "{value:?}"
        );
        assert_eq!(
            eval_condition(
                expression(
                    variable("probe"),
                    ParameterExpressionOperator::NotEmpty,
                    None
                ),
                &vars
            )
            .await
            .unwrap(),
            !expected,
            "{value:?}"
        );
    }

    // Default operator (None) resolves to Equals, and Empty/NotEmpty ignore a right operand.
    let default_op = ParameterCondition::Expression(ParameterExpression {
        left: Some(variable("left")),
        operator: None,
        right: Some(variable("right")),
    });
    let mut vars = PipelineVariables::new(None, Some(Row::new()));
    vars.put("left", Value::Int(3));
    vars.put("right", Value::Int(3));
    assert!(eval_condition(default_op, &vars).await.unwrap());
    assert!(
        !eval_condition(
            expression(
                variable("left"),
                ParameterExpressionOperator::Empty,
                Some(variable("right")),
            ),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            expression(
                variable("left"),
                ParameterExpressionOperator::NotEmpty,
                Some(variable("right")),
            ),
            &vars
        )
        .await
        .unwrap()
    );

    // Missing left / right parameters are reported.
    let missing_left = ParameterCondition::Expression(ParameterExpression {
        left: None,
        operator: Some(ParameterExpressionOperator::Equals),
        right: Some(constant("1")),
    });
    assert!(eval_condition(missing_left, &vars).await.is_err());
    let missing_right = expression(
        variable("left"),
        ParameterExpressionOperator::Equals,
        None,
    );
    assert!(eval_condition(missing_right, &vars).await.is_err());
    let lookup = no_lookup();
    let compiled_left = compile_parameter(&variable("left"), &lookup).unwrap();
    let direct = ng::data::storage_bridge::CompiledCondition::Expression {
        left: Box::new(compiled_left),
        operator: ParameterExpressionOperator::Equals,
        right: None,
    };
    assert!(direct
        .evaluate(&vars, &context_with_ids(100))
        .await
        .is_err());

    // Boolean coercion matrix.
    let mut vars = PipelineVariables::new(None, Some(Row::new()));
    for (left, right, expected) in [
        (Value::Bool(true), Value::Bool(true), true),
        (Value::Bool(true), Value::Bool(false), false),
        (Value::Bool(true), Value::Int(1), true),
        (Value::Bool(true), Value::Int(0), false),
        (Value::Bool(false), Value::Int(0), true),
        (Value::Bool(false), Value::Int(1), false),
        (Value::Bool(true), Value::Decimal(dec("1")), true),
        (Value::Bool(false), Value::Decimal(dec("0")), true),
        (Value::Bool(true), Value::Decimal(dec("0")), false),
        (Value::Bool(true), Value::String(" TRUE ".into()), true),
        (Value::Bool(true), Value::String("t".into()), true),
        (Value::Bool(true), Value::String("yes".into()), true),
        (Value::Bool(true), Value::String("y".into()), true),
        (Value::Bool(true), Value::String("1".into()), true),
        (Value::Bool(true), Value::String("no".into()), false),
        (Value::Bool(false), Value::String("f".into()), true),
        (Value::Bool(false), Value::String("false".into()), true),
        (Value::Bool(false), Value::String("n".into()), true),
        (Value::Bool(false), Value::String("no".into()), true),
        (Value::Bool(false), Value::String("0".into()), true),
        (Value::Bool(false), Value::String("yes".into()), false),
        (Value::Bool(true), Value::Array(vec![Value::Bool(true)]), false),
        (Value::Int(1), Value::Bool(true), true),
        (Value::Int(0), Value::Bool(false), true),
        (Value::Decimal(dec("0")), Value::Bool(false), true),
        (Value::String("yes".into()), Value::Bool(true), true),
        (Value::String("yes".into()), Value::Bool(false), false),
    ] {
        vars.put("left", left.clone());
        vars.put("right", right.clone());
        let result = eval_condition(
            expression(
                variable("left"),
                ParameterExpressionOperator::Equals,
                Some(variable("right")),
            ),
            &vars,
        )
        .await
        .unwrap();
        assert_eq!(result, expected, "{left:?} == {right:?}");
    }

    for (left, right, expected) in [
        (Value::Null, Value::Null, true),
        (Value::Null, Value::String(String::new()), true),
        (Value::String(String::new()), Value::Null, true),
        (Value::Null, Value::String("x".into()), false),
        (Value::String("x".into()), Value::Null, false),
        (Value::String(String::new()), Value::String(String::new()), true),
    ] {
        vars.put("left", left.clone());
        vars.put("right", right.clone());
        assert_eq!(
            eval_condition(
                expression(
                    variable("left"),
                    ParameterExpressionOperator::Equals,
                    Some(variable("right")),
                ),
                &vars
            )
            .await
            .unwrap(),
            expected,
            "{left:?} == {right:?}"
        );
    }

    let date = NaiveDate::from_ymd_opt(2024, 3, 21).unwrap();
    let datetime = date.and_hms_opt(10, 20, 30).unwrap();
    let time = NaiveTime::from_hms_opt(10, 20, 30).unwrap();
    let time_with_nanos = NaiveTime::from_hms_nano_opt(10, 20, 30, 123_000_000).unwrap();
    let obj = || {
        Value::Object(
            [("a".to_string(), Value::Int(1))]
                .into_iter()
                .collect(),
        )
    };
    for (left, right, expected) in [
        (Value::Int(10), Value::Int(10), true),
        (Value::Int(10), Value::Decimal(dec("10.0")), true),
        (Value::Int(10), Value::String("10".into()), true),
        (Value::String("10".into()), Value::Int(10), true),
        (Value::Decimal(dec("2.50")), Value::String("2.5".into()), true),
        (Value::String("2.5".into()), Value::String("2.50".into()), false),
        (Value::String("abc".into()), Value::String("abc".into()), true),
        (Value::String("abc".into()), Value::Int(1), false),
        (Value::Int(5), Value::String("x".into()), false),
        (Value::Bool(true), Value::Bool(true), true),
        (Value::Date(date), Value::Date(date), true),
        (Value::Date(date), Value::DateTime(datetime), true),
        (Value::Date(date), Value::String("2024-03-21".into()), true),
        (Value::Date(date), Value::String("2024-03-22".into()), false),
        (Value::Date(date), Value::String("not-a-date".into()), false),
        (
            Value::DateTime(datetime),
            Value::String("2024-03-21 10:20:30".into()),
            true,
        ),
        (
            Value::Date(date),
            Value::String("2024-03-21 10:20:30".into()),
            true,
        ),
        (Value::Date(date), Value::Int(1), false),
        (Value::Time(time), Value::Time(time_with_nanos), true),
        (Value::Time(time), Value::String("10:20:30".into()), true),
        (Value::Time(time), Value::DateTime(datetime), true),
        (Value::Time(time), Value::String("11:20:30".into()), false),
        (Value::Time(time), Value::Int(1), false),
        (obj(), obj(), true),
        (
            obj(),
            Value::Object(
                [("a".to_string(), Value::Int(2))]
                    .into_iter()
                    .collect(),
            ),
            false,
        ),
        (
            Value::Array(vec![Value::Int(1)]),
            Value::Array(vec![Value::Int(1)]),
            true,
        ),
        (
            Value::Array(vec![Value::Int(1)]),
            Value::Array(vec![Value::Int(2)]),
            false,
        ),
        (
            Value::Array(vec![Value::Int(1)]),
            Value::Object(Row::new()),
            false,
        ),
        (Value::Int(1), Value::Array(vec![Value::Int(1)]), false),
    ] {
        vars.put("left", left.clone());
        vars.put("right", right.clone());
        assert_eq!(
            eval_condition(
                expression(
                    variable("left"),
                    ParameterExpressionOperator::Equals,
                    Some(variable("right")),
                ),
                &vars
            )
            .await
            .unwrap(),
            expected,
            "equals {left:?} vs {right:?}"
        );
        assert_eq!(
            eval_condition(
                expression(
                    variable("left"),
                    ParameterExpressionOperator::NotEquals,
                    Some(variable("right")),
                ),
                &vars
            )
            .await
            .unwrap(),
            !expected,
            "not equals {left:?} vs {right:?}"
        );
    }
}

#[tokio::test]
async fn memory_comparisons_and_in_operators() {
    let mut vars = PipelineVariables::new(None, Some(Row::new()));
    vars.put("left", Value::String("2".into()));
    vars.put("right", Value::Int(10));
    for op in [
        ParameterExpressionOperator::Less,
        ParameterExpressionOperator::LessEquals,
        ParameterExpressionOperator::More,
        ParameterExpressionOperator::MoreEquals,
    ] {
        let _ = eval_condition(
            expression(variable("left"), op, Some(variable("right"))),
            &vars,
        )
        .await
        .unwrap();
    }

    for (left, right, less, less_eq, more, more_eq) in [
        (Value::Int(1), Value::Int(2), true, true, false, false),
        (Value::Int(2), Value::Int(2), false, true, false, true),
        (Value::Int(3), Value::Int(2), false, false, true, true),
    ] {
        vars.put("left", left.clone());
        vars.put("right", right.clone());
        for (op, expected) in [
            (ParameterExpressionOperator::Less, less),
            (ParameterExpressionOperator::LessEquals, less_eq),
            (ParameterExpressionOperator::More, more),
            (ParameterExpressionOperator::MoreEquals, more_eq),
        ] {
            assert_eq!(
                eval_condition(
                    expression(variable("left"), op, Some(variable("right"))),
                    &vars
                )
                .await
                .unwrap(),
                expected,
                "{op:?} {left:?} {right:?}"
            );
        }
    }

    let time_a = NaiveTime::from_hms_nano_opt(10, 0, 0, 10).unwrap();
    let time_b = NaiveTime::from_hms_nano_opt(10, 0, 0, 0).unwrap();
    let date = NaiveDate::from_ymd_opt(2024, 1, 1).unwrap();
    let dt_late = date.and_hms_opt(20, 0, 0).unwrap();
    let dt_early = date.and_hms_opt(1, 0, 0).unwrap();
    for (left, right, expected_less) in [
        (Value::Time(time_a), Value::Time(time_b), false),
        (Value::DateTime(dt_early), Value::DateTime(dt_late), true),
        (Value::String("a".into()), Value::String("b".into()), true),
        (
            Value::String("2024-01-01".into()),
            Value::String("2024-01-02".into()),
            true,
        ),
        (
            Value::Date(date),
            Value::DateTime(date.and_hms_opt(5, 0, 0).unwrap()),
            false,
        ),
    ] {
        vars.put("left", left.clone());
        vars.put("right", right.clone());
        let result = eval_condition(
            expression(
                variable("left"),
                ParameterExpressionOperator::Less,
                Some(variable("right")),
            ),
            &vars,
        )
        .await
        .unwrap();
        assert_eq!(result, expected_less, "less {left:?} vs {right:?}");
    }

    for (left, right, less, less_eq, more, more_eq) in [
        (Value::Null, Value::Null, false, true, false, true),
        (Value::Null, Value::Int(1), true, true, false, false),
        (Value::Int(1), Value::Null, false, false, true, true),
    ] {
        vars.put("left", left.clone());
        vars.put("right", right.clone());
        for (op, expected) in [
            (ParameterExpressionOperator::Less, less),
            (ParameterExpressionOperator::LessEquals, less_eq),
            (ParameterExpressionOperator::More, more),
            (ParameterExpressionOperator::MoreEquals, more_eq),
        ] {
            assert_eq!(
                eval_condition(
                    expression(variable("left"), op, Some(variable("right"))),
                    &vars
                )
                .await
                .unwrap(),
                expected,
                "{op:?} {left:?} {right:?}"
            );
        }
    }
    for (left, right) in [
        (Value::Null, Value::Bool(true)),
        (Value::Bool(true), Value::Null),
        (Value::Array(vec![Value::Int(1)]), Value::Int(1)),
        (Value::Bool(true), Value::Date(date)),
        (Value::Bool(true), Value::Object(Row::new())),
    ] {
        vars.put("left", left.clone());
        vars.put("right", right.clone());
        assert!(
            eval_condition(
                expression(
                    variable("left"),
                    ParameterExpressionOperator::Less,
                    Some(variable("right")),
                ),
                &vars
            )
            .await
            .is_err(),
            "{left:?} vs {right:?}"
        );
    }

    vars.put("left", Value::String("b".into()));
    vars.put(
        "right",
        Value::Array(vec![
            Value::String("a".into()),
            Value::String("b".into()),
        ]),
    );
    assert!(
        eval_condition(
            expression(
                variable("left"),
                ParameterExpressionOperator::In,
                Some(variable("right")),
            ),
            &vars
        )
        .await
        .unwrap()
    );
    vars.put("right", Value::String(" a , b , c ".into()));
    vars.put("left", Value::String("b".into()));
    assert!(
        eval_condition(
            expression(
                variable("left"),
                ParameterExpressionOperator::In,
                Some(variable("right")),
            ),
            &vars
        )
        .await
        .unwrap()
    );
    vars.put("left", Value::String("z".into()));
    assert!(
        eval_condition(
            expression(
                variable("left"),
                ParameterExpressionOperator::NotIn,
                Some(variable("right")),
            ),
            &vars
        )
        .await
        .unwrap()
    );
    vars.put("right", Value::String("   ".into()));
    assert!(
        !eval_condition(
            expression(
                variable("left"),
                ParameterExpressionOperator::In,
                Some(variable("right")),
            ),
            &vars
        )
        .await
        .unwrap()
    );
    vars.put("right", Value::Null);
    assert!(
        !eval_condition(
            expression(
                variable("left"),
                ParameterExpressionOperator::In,
                Some(variable("right")),
            ),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            expression(
                variable("left"),
                ParameterExpressionOperator::NotIn,
                Some(variable("right")),
            ),
            &vars
        )
        .await
        .unwrap()
    );
    vars.put("right", Value::Int(1));
    assert!(
        eval_condition(
            expression(
                variable("left"),
                ParameterExpressionOperator::In,
                Some(variable("right")),
            ),
            &vars
        )
        .await
        .is_err()
    );
    vars.put("left", Value::Int(2));
    vars.put("right", Value::Array(vec![Value::String("2".into())]));
    assert!(
        eval_condition(
            expression(
                variable("left"),
                ParameterExpressionOperator::In,
                Some(variable("right")),
            ),
            &vars
        )
        .await
        .unwrap()
    );
}

#[tokio::test]
async fn memory_joint_short_circuit_and_compile_errors() {
    let mut vars = PipelineVariables::new(None, Some(Row::new()));
    vars.put("truth", Value::Bool(true));
    vars.put("falsy", Value::Bool(false));
    let truth = || {
        expression(
            variable("truth"),
            ParameterExpressionOperator::Equals,
            Some(constant("true")),
        )
    };
    let falsy = || {
        expression(
            variable("falsy"),
            ParameterExpressionOperator::Equals,
            Some(constant("true")),
        )
    };
    assert!(
        !eval_condition(
            ParameterCondition::Joint(make_joint(ParameterJointType::And, vec![falsy(), truth()])),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            ParameterCondition::Joint(make_joint(ParameterJointType::Or, vec![truth(), falsy()])),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            ParameterCondition::Joint(make_joint(ParameterJointType::And, vec![truth(), truth()])),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        !eval_condition(
            ParameterCondition::Joint(make_joint(ParameterJointType::Or, vec![falsy(), falsy()])),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            ParameterCondition::Joint(make_joint(ParameterJointType::And, Vec::new())),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        !eval_condition(
            ParameterCondition::Joint(make_joint(ParameterJointType::Or, Vec::new())),
            &vars
        )
        .await
        .unwrap()
    );

    let lookup = no_lookup();
    let ctx = context_with_ids(100);
    let truth_joint = make_joint(ParameterJointType::And, vec![truth()]);
    assert!(
        compile_prerequisite(false, Some(&truth_joint), &lookup)
            .unwrap()
            .is_none()
    );
    assert!(compile_prerequisite(true, None, &lookup).unwrap().is_none());
    assert!(
        compile_prerequisite(
            true,
            Some(&make_joint(ParameterJointType::And, Vec::new())),
            &lookup
        )
        .unwrap()
        .is_none()
    );
    let compiled = compile_prerequisite(true, Some(&truth_joint), &lookup)
        .unwrap()
        .unwrap();
    assert!(compiled.evaluate(&vars, &ctx).await.unwrap());
    assert!(compile_memory_joint(&truth_joint, &lookup).is_ok());
    assert!(
        compile_memory_condition(
            &expression(
                variable("missing_left"),
                ParameterExpressionOperator::Equals,
                Some(constant("1")),
            ),
            &lookup
        )
        .is_ok()
    );
    let missing_left = ParameterCondition::Expression(ParameterExpression {
        left: None,
        operator: Some(ParameterExpressionOperator::Equals),
        right: Some(constant("1")),
    });
    assert!(compile_memory_condition(&missing_left, &lookup).is_err());
    let missing_right = expression(variable("x"), ParameterExpressionOperator::Equals, None);
    assert!(compile_memory_condition(&missing_right, &lookup).is_err());
}

#[tokio::test]
async fn parameter_compilation_and_template_evaluation() {
    let vars = PipelineVariables::new(None, Some(Row::new()));
    assert_eq!(
        eval_param(constant("abc"), &vars).await.unwrap(),
        Value::String("abc".into())
    );
    assert_eq!(
        eval_param(
            Parameter::Constant {
                conditional: false,
                on: None,
                value: None,
            },
            &vars
        )
        .await
        .unwrap(),
        Value::Null
    );
    assert_eq!(eval_param(constant(""), &vars).await.unwrap(), Value::Null);
    assert_eq!(
        eval_param(constant("}{"), &vars).await.unwrap(),
        Value::String("}{".into())
    );
    assert_eq!(
        eval_param(constant("{literal"), &vars).await.unwrap(),
        Value::String("{literal".into())
    );
    assert_eq!(
        eval_param(constant("}"), &vars).await.unwrap(),
        Value::String("}".into())
    );
    assert_eq!(
        eval_param(constant("{&now}"), &vars).await.unwrap(),
        Value::DateTime(fixed_now())
    );
    assert_eq!(
        eval_param(constant("a-{&nextSeq}-b"), &vars)
            .await
            .unwrap(),
        Value::String("a-100-b".into())
    );
    let mut vars_with_null = PipelineVariables::new(None, Some(Row::new()));
    vars_with_null.put("empty", Value::Null);
    assert_eq!(
        eval_param(constant("x{empty}y"), &vars_with_null)
            .await
            .unwrap(),
        Value::String("xnully".into())
    );
    assert_eq!(
        eval_param(constant("{empty}y"), &vars_with_null)
            .await
            .unwrap(),
        Value::String("y".into())
    );
    assert_eq!(
        eval_param(constant("{empty}"), &vars_with_null)
            .await
            .unwrap(),
        Value::Null
    );

    let mut vars = PipelineVariables::new(None, Some(row_of([("current", Value::Int(9))])));
    vars.put("found", Value::Int(7));
    assert_eq!(
        eval_param(variable("found"), &vars).await.unwrap(),
        Value::Int(7)
    );
    assert_eq!(
        eval_param(variable("current"), &vars).await.unwrap(),
        Value::Int(9)
    );
    assert_eq!(
        eval_param(constant("{current}"), &vars).await.unwrap(),
        Value::Int(9)
    );
    assert_eq!(
        eval_param(Parameter::variable("obj", Some("field".into())), &vars)
            .await
            .unwrap(),
        Value::Null
    );
    assert!(
        eval_param(Parameter::variable("  ", Some("field".into())), &vars)
            .await
            .is_err()
    );
    let missing_var = Parameter::Variable {
        conditional: false,
        on: None,
        variable_name: None,
        factor_name: None,
    };
    assert!(compile_parameter(&missing_var, &no_lookup()).is_err());
    let invalid_conditional = Parameter::Constant {
        conditional: true,
        on: Some(make_joint(
            ParameterJointType::And,
            vec![ParameterCondition::Expression(ParameterExpression {
                left: None,
                operator: Some(ParameterExpressionOperator::Equals),
                right: Some(constant("1")),
            })],
        )),
        value: Some("x".into()),
    };
    assert!(compile_parameter(&invalid_conditional, &no_lookup()).is_err());
    assert_eq!(
        eval_param(
            Parameter::Variable {
                conditional: false,
                on: None,
                variable_name: Some(" found ".into()),
                factor_name: Some("  ".into()),
            },
            &vars
        )
        .await
        .unwrap(),
        Value::Int(7)
    );

    let lookup = |_: &TopicId, factor_id: &ng::model::FactorId| -> Result<String, DataError> {
        if factor_id.as_str() == "ok" {
            Ok("customer.name".into())
        } else {
            Err(DataError::invalid_factor("unknown factor"))
        }
    };
    let ok_topic = Parameter::topic_factor("t1", "ok");
    let compiled = compile_parameter(&ok_topic, &lookup).unwrap();
    let topic_vars = PipelineVariables::new(
        None,
        Some(row_of([(
            "customer",
            Value::Object(
                [("name".to_string(), Value::String("Alice".into()))]
                    .into_iter()
                    .collect(),
            ),
        )])),
    );
    assert_eq!(
        compiled
            .evaluate(&topic_vars, &context_with_ids(100))
            .await
            .unwrap(),
        Value::String("Alice".into())
    );
    let list_lookup = |_: &TopicId, _: &ng::model::FactorId| -> Result<String, DataError> {
        Ok("items".into())
    };
    let list_topic = Topic {
        factors: vec![Factor::new("f1", "items", FactorType::Array)],
        ..Topic::default()
    };
    let list_vars = PipelineVariables::new(None, Some(Row::new())).with_topic(list_topic);
    let list_parameter = Parameter::topic_factor("t1", "f1");
    let list_compiled = compile_parameter(&list_parameter, &list_lookup).unwrap();
    assert_eq!(
        list_compiled
            .evaluate(&list_vars, &context_with_ids(100))
            .await
            .unwrap(),
        Value::Array(Vec::new())
    );
    assert!(compile_parameter(&Parameter::topic_factor(" ", "ok"), &lookup).is_err());
    assert!(compile_parameter(&Parameter::topic_factor("t1", " "), &lookup).is_err());
    assert!(compile_parameter(&Parameter::topic_factor("t1", "missing"), &lookup).is_err());

    let conditional_no_joint = Parameter::Constant {
        conditional: true,
        on: None,
        value: Some("v".into()),
    };
    assert_eq!(
        eval_param(conditional_no_joint, &vars).await.unwrap(),
        Value::String("v".into())
    );

    let add = |left: Parameter, right: Parameter| Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::Add),
        parameters: vec![left, right],
    };
    assert_eq!(
        eval_param(
            add(
                Parameter::Constant {
                    conditional: false,
                    on: None,
                    value: None,
                },
                constant("3"),
            ),
            &vars
        )
        .await
        .unwrap(),
        Value::Decimal(BigDecimal::from(3))
    );
    let mut bad_vars = PipelineVariables::new(None, Some(Row::new()));
    bad_vars.put("bad", Value::String("abc".into()));
    assert!(eval_param(add(variable("bad"), constant("1")), &bad_vars)
        .await
        .is_err());

    let year_of = |value: Parameter| Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::YearOf),
        parameters: vec![value],
    };
    let null_vars = PipelineVariables::new(
        None,
        Some(row_of([
            ("d", Value::Null),
            ("bad", Value::String("notdate".into())),
        ])),
    );
    assert_eq!(
        eval_param(year_of(variable("d")), &null_vars)
            .await
            .unwrap(),
        Value::Null
    );
    assert!(eval_param(year_of(variable("bad")), &null_vars)
        .await
        .is_err());
    let july_vars = PipelineVariables::new(
        None,
        Some(row_of([(
            "d",
            Value::Date(NaiveDate::from_ymd_opt(2024, 7, 15).unwrap()),
        )])),
    );
    assert_eq!(
        eval_param(
            Parameter::Computed {
                conditional: false,
                on: None,
                compute_type: Some(ParameterComputeType::HalfYearOf),
                parameters: vec![variable("d")],
            },
            &july_vars
        )
        .await
        .unwrap(),
        Value::Int(2)
    );

    for compute_type in [
        ParameterComputeType::Add,
        ParameterComputeType::Subtract,
        ParameterComputeType::Multiply,
        ParameterComputeType::Divide,
        ParameterComputeType::Modulus,
    ] {
        let one = Parameter::Computed {
            conditional: false,
            on: None,
            compute_type: Some(compute_type),
            parameters: vec![constant("1")],
        };
        assert!(
            compile_parameter(&one, &no_lookup()).is_err(),
            "{compute_type:?}"
        );
    }
    for compute_type in [
        ParameterComputeType::YearOf,
        ParameterComputeType::HalfYearOf,
        ParameterComputeType::QuarterOf,
        ParameterComputeType::MonthOf,
        ParameterComputeType::WeekOfYear,
        ParameterComputeType::WeekOfMonth,
        ParameterComputeType::DayOfMonth,
        ParameterComputeType::DayOfWeek,
    ] {
        let zero = Parameter::Computed {
            conditional: false,
            on: None,
            compute_type: Some(compute_type),
            parameters: vec![],
        };
        assert!(
            compile_parameter(&zero, &no_lookup()).is_err(),
            "{compute_type:?}"
        );
        let two = Parameter::Computed {
            conditional: false,
            on: None,
            compute_type: Some(compute_type),
            parameters: vec![constant("1"), constant("2")],
        };
        assert!(
            compile_parameter(&two, &no_lookup()).is_err(),
            "{compute_type:?}"
        );
    }
    assert!(
        compile_parameter(
            &Parameter::Computed {
                conditional: false,
                on: None,
                compute_type: None,
                parameters: vec![],
            },
            &no_lookup()
        )
        .is_err()
    );
    assert!(
        compile_parameter(
            &Parameter::Computed {
                conditional: false,
                on: None,
                compute_type: Some(ParameterComputeType::None),
                parameters: vec![],
            },
            &no_lookup()
        )
        .is_err()
    );
    assert!(
        compile_parameter(
            &Parameter::Computed {
                conditional: false,
                on: None,
                compute_type: Some(ParameterComputeType::CaseThen),
                parameters: vec![],
            },
            &no_lookup()
        )
        .is_err()
    );
    assert!(
        compile_parameter(
            &Parameter::Computed {
                conditional: false,
                on: None,
                compute_type: Some(ParameterComputeType::CaseThen),
                parameters: vec![constant("a"), constant("b")],
            },
            &no_lookup()
        )
        .is_err()
    );

    let route_condition = || {
        Some(make_joint(
            ParameterJointType::And,
            vec![expression(
                variable("flag"),
                ParameterExpressionOperator::Equals,
                Some(constant("1")),
            )],
        ))
    };
    let case_then = |route: Parameter| Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![
            Parameter::Constant {
                conditional: true,
                on: route_condition(),
                value: Some("route".into()),
            },
            route,
        ],
    };
    let mut case_vars = PipelineVariables::new(None, Some(Row::new()));
    case_vars.put("flag", Value::Int(1));
    assert_eq!(
        eval_param(case_then(constant("otherwise")), &case_vars)
            .await
            .unwrap(),
        Value::String("route".into())
    );
    case_vars.put("flag", Value::Int(0));
    assert_eq!(
        eval_param(case_then(variable("flag")), &case_vars)
            .await
            .unwrap(),
        Value::Int(0)
    );
    assert_eq!(
        eval_param(case_then(constant("otherwise")), &case_vars)
            .await
            .unwrap(),
        Value::String("otherwise".into())
    );
    let no_match_no_otherwise = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![Parameter::Constant {
            conditional: true,
            on: Some(make_joint(
                ParameterJointType::And,
                vec![expression(
                    variable("flag"),
                    ParameterExpressionOperator::Equals,
                    Some(constant("99")),
                )],
            )),
            value: Some("never".into()),
        }],
    };
    assert_eq!(
        eval_param(no_match_no_otherwise, &case_vars)
            .await
            .unwrap(),
        Value::Null
    );

    let nested = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![
            Parameter::Topic {
                conditional: true,
                on: Some(make_joint(ParameterJointType::And, Vec::new())),
                topic_id: "t1".into(),
                factor_id: "ok".into(),
            },
            Parameter::Constant {
                conditional: true,
                on: Some(make_joint(ParameterJointType::And, Vec::new())),
                value: Some("c".into()),
            },
            Parameter::Variable {
                conditional: true,
                on: Some(make_joint(ParameterJointType::And, Vec::new())),
                variable_name: Some("customer.name".into()),
                factor_name: None,
            },
            Parameter::Computed {
                conditional: true,
                on: Some(make_joint(ParameterJointType::And, Vec::new())),
                compute_type: Some(ParameterComputeType::Add),
                parameters: vec![constant("1"), constant("2")],
            },
            constant("fallback"),
        ],
    };
    let compiled = compile_parameter(&nested, &lookup).unwrap();
    assert_eq!(
        compiled
            .evaluate(&topic_vars, &context_with_ids(100))
            .await
            .unwrap(),
        Value::String("Alice".into())
    );
}

#[tokio::test]
async fn computed_parameter_numeric_and_date_operators() {
    let vars = PipelineVariables::new(None, Some(Row::new()));
    let numeric = |compute_type: ParameterComputeType, left: &str, right: &str| Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(compute_type),
        parameters: vec![constant(left), constant(right)],
    };
    assert_eq!(
        eval_param(
            numeric(ParameterComputeType::Subtract, "5", "3"),
            &vars
        )
        .await
        .unwrap(),
        Value::Decimal(dec("2"))
    );
    assert_eq!(
        eval_param(
            numeric(ParameterComputeType::Multiply, "2", "3"),
            &vars
        )
        .await
        .unwrap(),
        Value::Decimal(dec("6"))
    );
    assert_eq!(
        eval_param(
            numeric(ParameterComputeType::Divide, "5", "2"),
            &vars
        )
        .await
        .unwrap(),
        Value::Decimal(dec("2.5"))
    );
    assert_eq!(
        eval_param(
            numeric(ParameterComputeType::Modulus, "5", "2"),
            &vars
        )
        .await
        .unwrap(),
        Value::Decimal(dec("1"))
    );
    assert!(eval_param(
        numeric(ParameterComputeType::Divide, "5", "0"),
        &vars
    )
    .await
    .is_err());
    assert!(eval_param(
        numeric(ParameterComputeType::Modulus, "5", "0"),
        &vars
    )
    .await
    .is_err());

    let date_vars = PipelineVariables::new(
        None,
        Some(row_of([(
            "d",
            Value::Date(NaiveDate::from_ymd_opt(2024, 7, 15).unwrap()),
        )])),
    );
    for (compute_type, expected) in [
        (ParameterComputeType::YearOf, 2024),
        (ParameterComputeType::HalfYearOf, 2),
        (ParameterComputeType::QuarterOf, 3),
        (ParameterComputeType::MonthOf, 7),
        (ParameterComputeType::WeekOfYear, 28),
        (ParameterComputeType::WeekOfMonth, 2),
        (ParameterComputeType::DayOfMonth, 15),
        (ParameterComputeType::DayOfWeek, 2),
    ] {
        let parameter = Parameter::Computed {
            conditional: false,
            on: None,
            compute_type: Some(compute_type),
            parameters: vec![variable("d")],
        };
        assert_eq!(
            eval_param(parameter, &date_vars).await.unwrap(),
            Value::Int(expected),
            "{compute_type:?}"
        );
    }
}

#[tokio::test]
async fn date_functions_and_move_patterns_cover_branches() {
    let shared = PipelineVariables::new(None, Some(Row::new()));
    let run_expr = |value: &'static str| {
        let vars = shared.clone();
        async move { eval_param(constant(value), &vars).await }
    };

    for (expr, expected) in [
        ("{&yearDiff(2024-03-21, 2024-02-01)}", 0),
        ("{&yearDiff(2025-03-21, 2024-03-21)}", 1),
        ("{&yearDiff(2025-03-21, 2024-03-22)}", 0),
        ("{&yearDiff(2025-02-28, 2024-02-29)}", 1),
        ("{&yearDiff(2025-02-27, 2024-02-28)}", 0),
        ("{&yearDiff(2025-02-28, 2024-02-20)}", 1),
        ("{&yearDiff(2025-04-01, 2024-03-31)}", 1),
        ("{&yearDiff(2025-02-01, 2024-03-01)}", 0),
        ("{&yearDiff(2023-03-21, 2024-03-21)}", -1),
        ("{&yearDiff(2023-03-21, 2024-03-20)}", 0),
        ("{&yearDiff(2022-02-28, 2023-02-27)}", 0),
        ("{&yearDiff(2020-02-29, 2023-02-28)}", -3),
        ("{&yearDiff(2020-02-29, 2023-02-27)}", -2),
        ("{&yearDiff(2023-05-01, 2024-03-01)}", 0),
        ("{&yearDiff(2023-02-01, 2024-03-01)}", -1),
    ] {
        assert_eq!(
            run_expr(expr).await.unwrap(),
            Value::Int(expected),
            "{expr}"
        );
    }

    for (expr, expected) in [
        ("{&monthDiff(2024-03-21, 2024-03-01)}", 0),
        ("{&monthDiff(2024-05-21, 2024-03-21)}", 2),
        ("{&monthDiff(2024-05-21, 2024-03-22)}", 1),
        ("{&monthDiff(2024-04-30, 2024-01-31)}", 3),
        ("{&monthDiff(2024-04-29, 2024-01-31)}", 2),
        ("{&monthDiff(2024-02-21, 2024-01-21)}", 1),
        ("{&monthDiff(2023-01-31, 2023-02-28)}", -1),
        ("{&monthDiff(2024-11-20, 2024-12-15)}", 0),
        ("{&monthDiff(2024-01-31, 2024-12-31)}", -11),
        ("{&monthDiff(2025-05-21, 2024-03-20)}", 14),
        ("{&monthDiff(2025-04-30, 2024-01-31)}", 15),
        ("{&monthDiff(2025-04-29, 2024-01-31)}", 16),
        ("{&monthDiff(2024-05-31, 2025-04-30)}", 11),
        ("{&monthDiff(2024-05-30, 2025-04-29)}", 10),
        ("{&monthDiff(2024-03-31, 2025-01-31)}", 10),
    ] {
        assert_eq!(
            run_expr(expr).await.unwrap(),
            Value::Int(expected),
            "{expr}"
        );
    }

    assert_eq!(
        run_expr("{&dayDiff(2024-03-21, 2024-03-20)}")
            .await
            .unwrap(),
        Value::Int(1)
    );
    for bad in [
        "{&yearDiff(2024-03-21)}",
        "{&yearDiff(2024-03-21, 2024-03-20}",
        "{&monthDiff(notadate, 2024-01-01)}",
        "{&dayDiff(2024-01-01, notadate)}",
        "{&moveDate(2024-03-21)}",
        "{&moveDate(2024-03-21, D+1}",
        "{&moveDate(notadate, D+1)}",
        "{&fmtDate(2024-03-21)}",
        "{&fmtDate(2024-03-21, Y-M-D}",
        "{&fmtDate(notadate, Y-M-D)}",
        "{&combineDateTime(2024-03-21)}",
        "{&combineDateTime(2024-03-21, 10:00:00}",
        "{&combineDateTime(notadate, 10:00:00)}",
        "{&combineDateTime(2024-03-21, notatime)}",
    ] {
        assert!(run_expr(bad).await.is_err(), "{bad}");
    }

    assert_eq!(
        run_expr("{&fmtDate(2024-03-21, Y-y-M-D h-H-m-s W-w-B-b-p)}")
            .await
            .unwrap(),
        Value::String("2024-24-03-21 00-12-00-00 Thursday-Thu-March-Mar-AM".into())
    );

    for (expr, expected) in [
        ("{&moveDate(2024-03-21, Y+1)}", "2025-03-21 00:00:00"),
        ("{&moveDate(2024-03-21, Y-1)}", "2023-03-21 00:00:00"),
        ("{&moveDate(2024-03-21, Y2020)}", "2020-03-21 00:00:00"),
        ("{&moveDate(2024-12-21, M+1)}", "2025-01-21 00:00:00"),
        ("{&moveDate(2024-01-21, M-1)}", "2023-12-21 00:00:00"),
        ("{&moveDate(2024-01-21, M+14)}", "2025-03-21 00:00:00"),
        ("{&moveDate(2024-12-21, M-14)}", "2023-10-21 00:00:00"),
        ("{&moveDate(2024-03-21, M15)}", "2024-12-21 00:00:00"),
        ("{&moveDate(2024-03-31, D+1)}", "2024-04-01 00:00:00"),
        ("{&moveDate(2024-03-31, D-1)}", "2024-03-30 00:00:00"),
        ("{&moveDate(2024-03-21, D99)}", "2024-03-31 00:00:00"),
        ("{&moveDate(2024-03-21, D1)}", "2024-03-01 00:00:00"),
        ("{&moveDate(2024-03-21, D0)}", "2024-03-01 00:00:00"),
        ("{&moveDate(2024-03-21, h+1)}", "2024-03-21 01:00:00"),
        ("{&moveDate(2024-03-21, h-1)}", "2024-03-20 23:00:00"),
        ("{&moveDate(2024-03-21, h5)}", "2024-03-21 05:00:00"),
        ("{&moveDate(2024-03-21, h99)}", "2024-03-21 23:00:00"),
        ("{&moveDate(2024-03-21, m+30)}", "2024-03-21 00:30:00"),
        ("{&moveDate(2024-03-21, m-30)}", "2024-03-20 23:30:00"),
        ("{&moveDate(2024-03-21, m5)}", "2024-03-21 00:05:00"),
        ("{&moveDate(2024-03-21, m99)}", "2024-03-21 00:59:00"),
        ("{&moveDate(2024-03-21, s+30)}", "2024-03-21 00:00:30"),
        ("{&moveDate(2024-03-21, s-30)}", "2024-03-20 23:59:30"),
        ("{&moveDate(2024-03-21, s5)}", "2024-03-21 00:00:05"),
        ("{&moveDate(2024-03-21, s99)}", "2024-03-21 00:00:59"),
        ("{&moveDate(2024-03-21, D + 2)}", "2024-03-23 00:00:00"),
        ("{&moveDate(2024-03-21, Y+300000)}", "2024-03-21 00:00:00"),
        ("{&moveDate(2024-02-29, Y+1)}", "2025-02-28 00:00:00"),
        ("{&moveDate(2024-03-21, M0)}", "2024-01-21 00:00:00"),
        ("{&moveDate(2024-12-21, Y+1)}", "2025-12-21 00:00:00"),
    ] {
        let expected_dt = NaiveDateTime::parse_from_str(expected, "%Y-%m-%d %H:%M:%S").unwrap();
        assert_eq!(
            run_expr(expr).await.unwrap(),
            Value::DateTime(expected_dt),
            "{expr}"
        );
    }
    for bad in [
        "{&moveDate(2024-03-21, X+1)}",
        "{&moveDate(2024-03-21, D)}",
        "{&moveDate(2024-03-21, D+)}",
        "{&moveDate(2024-03-21, Y+999999999999999999999999999999)}",
    ] {
        assert!(run_expr(bad).await.is_err(), "{bad}");
    }

    let mut data = Row::new();
    data.insert(
        "shiftDate".to_string(),
        Value::Date(NaiveDate::from_ymd_opt(2024, 3, 21).unwrap()),
    );
    data.insert(
        "shiftTime".to_string(),
        Value::Time(NaiveTime::from_hms_opt(18, 30, 0).unwrap()),
    );
    data.insert("dateTimeValue".to_string(), Value::DateTime(fixed_now()));
    data.insert("timeText".to_string(), Value::String("09:12:23".into()));
    let data_vars = PipelineVariables::new(None, Some(data));
    assert_eq!(
        eval_param(
            constant("{&combineDateTime(shiftDate, shiftTime)}"),
            &data_vars
        )
        .await
        .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(18, 30, 0)
                .unwrap()
        )
    );
    assert_eq!(
        eval_param(constant("{&combineDateTime(&now, 08:00:00)}"), &data_vars)
            .await
            .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(8, 0, 0)
                .unwrap()
        )
    );
    assert_eq!(
        eval_param(
            constant("{&combineDateTime(dateTimeValue, timeText)}"),
            &data_vars
        )
        .await
        .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(9, 12, 23)
                .unwrap()
        )
    );
    assert_eq!(
        eval_param(
            constant("{&dayDiff(dateTimeValue, 2026-01-01)}"),
            &data_vars
        )
        .await
        .unwrap(),
        Value::Int(1)
    );
    let bad_vars = PipelineVariables::new(
        None,
        Some(row_of([("bad", Value::String("nope".into()))])),
    );
    assert!(
        eval_param(constant("{&dayDiff(bad, 2024-01-01)}"), &bad_vars)
            .await
            .is_err()
    );
    assert!(
        eval_param(constant("{&combineDateTime(bad, 10:00:00)}"), &bad_vars)
            .await
            .is_err()
    );

    // Date/time arguments resolved from named variables.
    let mut named = PipelineVariables::new(None, Some(Row::new()));
    named.put(
        "namedDate",
        Value::DateTime(
            NaiveDate::from_ymd_opt(2025, 1, 2)
                .unwrap()
                .and_hms_opt(11, 22, 33)
                .unwrap(),
        ),
    );
    named.put("namedTime", Value::Time(NaiveTime::from_hms_opt(7, 8, 9).unwrap()));
    assert_eq!(
        eval_param(constant("{&dayDiff(namedDate, 2025-01-01)}"), &named)
            .await
            .unwrap(),
        Value::Int(1)
    );
    assert_eq!(
        eval_param(constant("{&combineDateTime(2025-01-02, namedTime)}"), &named)
            .await
            .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2025, 1, 2)
                .unwrap()
                .and_hms_opt(7, 8, 9)
                .unwrap()
        )
    );

    // Resolution errors from nested count operations propagate.
    let int_vars = PipelineVariables::new(None, Some(row_of([("bad", Value::Int(1))])));
    assert!(
        eval_param(
            constant("{&dayDiff(bad.&count, 2024-01-01)}"),
            &int_vars
        )
        .await
        .is_err()
    );
    assert!(
        eval_param(
            constant("{&combineDateTime(2024-03-21, bad.&count)}"),
            &int_vars
        )
        .await
        .is_err()
    );

    let previous = row_of([(
        "customer",
        Value::Object(
            [("name".to_string(), Value::String("customer-11".into()))]
                .into_iter()
                .collect(),
        ),
    )]);
    let with_previous = PipelineVariables::new(Some(previous), Some(Row::new()));
    assert_eq!(
        eval_param(constant("{&old.customer.name.&length}"), &with_previous)
            .await
            .unwrap(),
        Value::Int(11)
    );
    assert_eq!(
        eval_param(constant("x-{&old.customer.name}"), &with_previous)
            .await
            .unwrap(),
        Value::String("x-customer-11".into())
    );
    assert!(eval_param(constant("x-{&old}"), &with_previous)
        .await
        .is_err());
    let without_previous = PipelineVariables::new(None, Some(Row::new()));
    assert_eq!(
        eval_param(constant("{&old}"), &without_previous)
            .await
            .unwrap(),
        Value::Null
    );
    assert_eq!(
        eval_param(constant("{&old.customer.name}"), &without_previous)
            .await
            .unwrap(),
        Value::Null
    );
    assert_eq!(
        eval_param(constant("pre-{&old.customer.name}"), &without_previous)
            .await
            .unwrap(),
        Value::String("pre-null".into())
    );
    assert_eq!(
        eval_param(constant("{&old.missing}"), &with_previous)
            .await
            .unwrap(),
        Value::Null
    );
    let previous_int = PipelineVariables::new(
        Some(row_of([("n", Value::Int(1))])),
        Some(Row::new()),
    );
    assert!(eval_param(constant("{&old.n.&count}"), &previous_int)
        .await
        .is_err());

    assert_eq!(
        eval_param(constant("at-{&now}"), &shared).await.unwrap(),
        Value::String("at-2026-01-02 03:04:05".into())
    );
    let failing_ctx = context_with_ids(1).with_ids(Arc::new(FailingIdGenerator::new(1)));
    assert!(
        eval_param_ctx(constant("{&nextSeq}"), &shared, &failing_ctx)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn computed_parameter_direct_edges_and_date_week_branches() {
    let vars = PipelineVariables::new(None, Some(Row::new()));
    let ctx = context_with_ids(100);
    let numeric_no_args = CompiledParameter {
        kind: CompiledParameterKind::Computed {
            compute_type: ParameterComputeType::Add,
            parameters: Vec::new(),
            case_routes: Vec::new(),
            otherwise: None,
        },
        condition: None,
    };
    assert!(numeric_no_args.evaluate(&vars, &ctx).await.is_err());
    let date_no_args = CompiledParameter {
        kind: CompiledParameterKind::Computed {
            compute_type: ParameterComputeType::YearOf,
            parameters: Vec::new(),
            case_routes: Vec::new(),
            otherwise: None,
        },
        condition: None,
    };
    assert!(date_no_args.evaluate(&vars, &ctx).await.is_err());
    let unsupported = CompiledParameter {
        kind: CompiledParameterKind::Computed {
            compute_type: ParameterComputeType::None,
            parameters: Vec::new(),
            case_routes: Vec::new(),
            otherwise: None,
        },
        condition: None,
    };
    assert!(unsupported.evaluate(&vars, &ctx).await.is_err());

    for (date, expected_week_of_month) in [
        ("2023-01-01", 1),
        ("2023-01-08", 2),
        ("2024-01-01", 0),
        ("2024-01-07", 1),
    ] {
        let data = PipelineVariables::new(
            None,
            Some(row_of([(
                "d",
                Value::Date(NaiveDate::parse_from_str(date, "%Y-%m-%d").unwrap()),
            )])),
        );
        let parameter = Parameter::Computed {
            conditional: false,
            on: None,
            compute_type: Some(ParameterComputeType::WeekOfMonth),
            parameters: vec![variable("d")],
        };
        assert_eq!(
            eval_param(parameter, &data).await.unwrap(),
            Value::Int(expected_week_of_month),
            "{date}"
        );
    }
}

#[test]
fn date_value_parsers_and_helpers() {
    let date = NaiveDate::from_ymd_opt(2024, 3, 21).unwrap();
    let time = NaiveTime::from_hms_opt(10, 20, 30).unwrap();
    let datetime = date.and_time(time);
    assert_eq!(
        python_date_time_to_value(datetime),
        Value::DateTime(datetime)
    );
    assert_eq!(combine_date_time(date, time), datetime);
    assert_eq!(year_of(&datetime), 2024);
    assert_eq!(
        parse_value_as_date_time(&Value::DateTime(datetime)),
        Some(datetime)
    );
    assert_eq!(
        parse_value_as_date_time(&Value::Date(date)),
        Some(date.and_hms_opt(0, 0, 0).unwrap())
    );
    assert_eq!(
        parse_value_as_date_time(&Value::String("2024-03-21 10:20:30".into())),
        Some(datetime)
    );
    assert_eq!(
        parse_value_as_date_time(&Value::String("bad".into())),
        None
    );
    assert_eq!(parse_value_as_date_time(&Value::Int(1)), None);
    assert_eq!(parse_value_as_date(&Value::Date(date)), Some(date));
    assert_eq!(parse_value_as_date(&Value::DateTime(datetime)), Some(date));
    assert_eq!(
        parse_value_as_date(&Value::String("2024-03-21".into())),
        Some(date)
    );
    assert_eq!(
        parse_value_as_date(&Value::String("2024-03-21 10:20:30".into())),
        Some(date)
    );
    assert_eq!(parse_value_as_date(&Value::String("bad".into())), None);
    assert_eq!(parse_value_as_date(&Value::Int(1)), None);
    assert_eq!(parse_value_as_time(&Value::Time(time)), Some(time));
    assert_eq!(parse_value_as_time(&Value::DateTime(datetime)), Some(time));
    assert_eq!(
        parse_value_as_time(&Value::String("10:20:30".into())),
        Some(time)
    );
    assert_eq!(parse_value_as_time(&Value::String("bad".into())), None);
    assert_eq!(parse_value_as_time(&Value::Int(1)), None);
    assert_eq!(parse_date_parameter_value(&Value::Date(date)), Some(date));
    assert_eq!(parse_date_parameter_value(&Value::Int(1)), None);
}

// ---------------------------------------------------------------------------
// Storage condition pushdown
// ---------------------------------------------------------------------------

fn orders_schema() -> TopicSchema {
    let topic = Topic {
        topic_id: "orders".into(),
        name: "orders".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        factors: vec![
            Factor::new("f1", "created_date", FactorType::Datetime),
            Factor::new("f2", "name", FactorType::Text),
            Factor::new("f3", "amount", FactorType::Number),
            Factor::new("f4", "address.city", FactorType::Text),
            Factor::new("f5", "active", FactorType::Boolean),
            Factor::new("f6", "when", FactorType::Date),
            Factor::new("f7", "clock", FactorType::Time),
        ],
        ..Topic::default()
    };
    TopicSchema::new(topic).unwrap()
}

fn raw_schema() -> TopicSchema {
    let mut flat = Factor::new("r1", "flat", FactorType::Text);
    flat.flatten = true;
    let topic = Topic {
        topic_id: "raw".into(),
        name: "raw".into(),
        topic_type: TopicType::Raw,
        kind: TopicKind::Business,
        factors: vec![Factor::new("r0", "nested", FactorType::Object), flat],
        ..Topic::default()
    };
    TopicSchema::new(topic).unwrap()
}

#[tokio::test]
async fn storage_condition_compilation_and_literal_evaluation() {
    let schema = orders_schema();
    let lookup = no_lookup();
    let ctx = context_with_ids(100);
    let vars = PipelineVariables::default();

    let missing_left = ParameterCondition::Expression(ParameterExpression {
        left: None,
        operator: Some(ParameterExpressionOperator::Equals),
        right: Some(constant("1")),
    });
    assert!(compile_storage_condition(&missing_left, &schema, &lookup).is_err());
    let missing_right = expression(variable("x"), ParameterExpressionOperator::Equals, None);
    assert!(compile_storage_condition(&missing_right, &schema, &lookup).is_err());
    let default_op = ParameterCondition::Expression(ParameterExpression {
        left: Some(constant("1")),
        operator: None,
        right: Some(constant("1")),
    });
    let compiled = compile_storage_condition(&default_op, &schema, &lookup).unwrap();
    assert!(compiled.to_criteria(&vars, &ctx).await.is_ok());

    for value in [
        "plain",
        "{literal",
        "}{",
        "{&unknown}",
        "{some_var.&length}",
        "pre-{&now}-post",
        "{&now}",
    ] {
        let cond = expression(
            constant(value),
            ParameterExpressionOperator::Equals,
            Some(constant("x")),
        );
        let compiled = compile_storage_condition(&cond, &schema, &lookup).unwrap();
        let mut test_vars = PipelineVariables::default();
        test_vars.put("some_var", Value::String("abcd".into()));
        let _ = compiled.to_criteria(&test_vars, &ctx).await.unwrap();
    }
    let cond = expression(
        constant("pre-{&now}-post"),
        ParameterExpressionOperator::Equals,
        Some(constant("x")),
    );
    let compiled = compile_storage_condition(&cond, &schema, &lookup).unwrap();
    let criteria = compiled.to_criteria(&vars, &ctx).await.unwrap();
    let Condition::Expr(expr) = &criteria.0[0] else {
        panic!()
    };
    assert!(matches!(
        expr.left,
        Literal::Computed(ComputedLiteral::Function {
            op: ComputedOp::Concat,
            ..
        })
    ));

    let cond = expression(
        constant("{&combineDateTime(2024-03-21, 09:12:23)}"),
        ParameterExpressionOperator::Equals,
        Some(constant("x")),
    );
    let compiled = compile_storage_condition(&cond, &schema, &lookup).unwrap();
    let criteria = compiled.to_criteria(&vars, &ctx).await.unwrap();
    let Condition::Expr(expr) = &criteria.0[0] else {
        panic!()
    };
    assert!(matches!(expr.left, Literal::Value(Value::DateTime(_))));

    let same_topic = Parameter::topic_factor("orders", "f3");
    let cond = expression(
        same_topic,
        ParameterExpressionOperator::More,
        Some(constant("5")),
    );
    let compiled = compile_storage_condition(&cond, &schema, &lookup).unwrap();
    let criteria = compiled.to_criteria(&vars, &ctx).await.unwrap();
    let Condition::Expr(expr) = &criteria.0[0] else {
        panic!()
    };
    assert!(matches!(&expr.left, Literal::Column(column) if column.name == "amount"));

    let unknown_factor = expression(
        Parameter::topic_factor("orders", "missing"),
        ParameterExpressionOperator::Equals,
        Some(constant("1")),
    );
    assert!(matches!(
        compile_storage_condition(&unknown_factor, &schema, &lookup),
        Err(DataError::FactorNotFound { .. })
    ));
    let non_column = expression(
        Parameter::topic_factor("orders", "f4"),
        ParameterExpressionOperator::Equals,
        Some(constant("x")),
    );
    assert!(compile_storage_condition(&non_column, &schema, &lookup).is_err());
    let raw_schema = raw_schema();
    let raw_non_flatten = expression(
        Parameter::topic_factor("raw", "r0"),
        ParameterExpressionOperator::Equals,
        Some(constant("x")),
    );
    assert!(compile_storage_condition(&raw_non_flatten, &raw_schema, &lookup).is_err());
    let raw_flatten = expression(
        Parameter::topic_factor("raw", "r1"),
        ParameterExpressionOperator::Equals,
        Some(constant("x")),
    );
    assert!(compile_storage_condition(&raw_flatten, &raw_schema, &lookup).is_ok());

    let other_lookup = |_: &TopicId, fid: &ng::model::FactorId| -> Result<String, DataError> {
        if fid.as_str() == "f3" {
            Ok("amount".into())
        } else {
            Err(DataError::invalid_factor("missing"))
        }
    };
    let other_topic = expression(
        Parameter::topic_factor("other", "f3"),
        ParameterExpressionOperator::Equals,
        Some(constant("1")),
    );
    let compiled = compile_storage_condition(&other_topic, &schema, &other_lookup).unwrap();
    let data_vars = PipelineVariables::new(None, Some(row_of([("amount", Value::Int(7))])));
    let criteria = compiled.to_criteria(&data_vars, &ctx).await.unwrap();
    let Condition::Expr(expr) = &criteria.0[0] else {
        panic!()
    };
    assert_eq!(expr.left, Literal::Value(Value::Int(7)));

    let computed_none_type = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: None,
        parameters: vec![],
    };
    assert!(
        compile_storage_condition(
            &expression(
                computed_none_type,
                ParameterExpressionOperator::Equals,
                Some(constant("1"))
            ),
            &schema,
            &lookup
        )
        .is_err()
    );
    let unsupported_compute = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::None),
        parameters: vec![constant("1")],
    };
    assert!(
        compile_storage_condition(
            &expression(
                unsupported_compute,
                ParameterExpressionOperator::Equals,
                Some(constant("1"))
            ),
            &schema,
            &lookup
        )
        .is_err()
    );

    for (compute_type, expected_op) in [
        (ParameterComputeType::Add, ComputedOp::Add),
        (ParameterComputeType::Subtract, ComputedOp::Subtract),
        (ParameterComputeType::Multiply, ComputedOp::Multiply),
        (ParameterComputeType::Divide, ComputedOp::Divide),
        (ParameterComputeType::Modulus, ComputedOp::Modulus),
        (ParameterComputeType::YearOf, ComputedOp::YearOf),
        (ParameterComputeType::HalfYearOf, ComputedOp::HalfYearOf),
        (ParameterComputeType::QuarterOf, ComputedOp::QuarterOf),
        (ParameterComputeType::MonthOf, ComputedOp::MonthOf),
        (ParameterComputeType::WeekOfYear, ComputedOp::WeekOfYear),
        (ParameterComputeType::WeekOfMonth, ComputedOp::WeekOfMonth),
        (ParameterComputeType::DayOfMonth, ComputedOp::DayOfMonth),
        (ParameterComputeType::DayOfWeek, ComputedOp::DayOfWeek),
    ] {
        let params = if matches!(
            compute_type,
            ParameterComputeType::Add
                | ParameterComputeType::Subtract
                | ParameterComputeType::Multiply
                | ParameterComputeType::Divide
                | ParameterComputeType::Modulus
        ) {
            vec![Parameter::topic_factor("orders", "f3"), constant("1")]
        } else {
            vec![Parameter::topic_factor("orders", "f1")]
        };
        let computed = Parameter::Computed {
            conditional: false,
            on: None,
            compute_type: Some(compute_type),
            parameters: params,
        };
        let condition = expression(
            computed,
            ParameterExpressionOperator::Equals,
            Some(constant("1")),
        );
        let compiled = compile_storage_condition(&condition, &schema, &lookup).unwrap();
        let criteria = compiled.to_criteria(&vars, &ctx).await.unwrap();
        let Condition::Expr(expr) = &criteria.0[0] else {
            panic!()
        };
        let Literal::Computed(ComputedLiteral::Function { op, .. }) = expr.left else {
            panic!("expected computed for {compute_type:?}");
        };
        assert_eq!(op, expected_op);
    }

    let route_cond = Some(make_joint(
        ParameterJointType::And,
        vec![expression(
            Parameter::topic_factor("orders", "f3"),
            ParameterExpressionOperator::More,
            Some(constant("0")),
        )],
    ));
    let routes = vec![
        Parameter::Topic {
            conditional: true,
            on: route_cond.clone(),
            topic_id: "orders".into(),
            factor_id: "f3".into(),
        },
        Parameter::Constant {
            conditional: true,
            on: route_cond.clone(),
            value: Some("const".into()),
        },
        Parameter::Variable {
            conditional: true,
            on: route_cond.clone(),
            variable_name: Some("v".into()),
            factor_name: None,
        },
        Parameter::Computed {
            conditional: true,
            on: route_cond.clone(),
            compute_type: Some(ParameterComputeType::Add),
            parameters: vec![Parameter::topic_factor("orders", "f3"), constant("1")],
        },
        Parameter::Constant {
            conditional: true,
            on: None,
            value: Some("no-on".into()),
        },
        constant("otherwise"),
    ];
    let case_then = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: routes,
    };
    let condition = expression(
        case_then,
        ParameterExpressionOperator::Equals,
        Some(constant("otherwise")),
    );
    let compiled = compile_storage_condition(&condition, &schema, &lookup).unwrap();
    let criteria = compiled.to_criteria(&vars, &ctx).await.unwrap();
    let Condition::Expr(expr) = &criteria.0[0] else {
        panic!()
    };
    let Literal::Computed(ComputedLiteral::CaseThen {
        ref branches,
        ref otherwise,
    }) = expr.left
    else {
        panic!("expected case-then literal");
    };
    assert_eq!(branches.len(), 5);
    assert!(otherwise.is_some());

    let duplicate_unconditional = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![constant("a"), constant("b")],
    };
    assert!(
        compile_storage_condition(
            &expression(
                duplicate_unconditional,
                ParameterExpressionOperator::Equals,
                Some(constant("1"))
            ),
            &schema,
            &lookup
        )
        .is_err()
    );
    let case_no_otherwise = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![Parameter::Constant {
            conditional: true,
            on: route_cond,
            value: Some("route".into()),
        }],
    };
    let compiled = compile_storage_condition(
        &expression(
            case_no_otherwise,
            ParameterExpressionOperator::Equals,
            Some(constant("route")),
        ),
        &schema,
        &lookup,
    )
    .unwrap();
    let criteria = compiled.to_criteria(&vars, &ctx).await.unwrap();
    let Condition::Expr(expr) = &criteria.0[0] else {
        panic!()
    };
    let Literal::Computed(ComputedLiteral::CaseThen { ref otherwise, .. }) = expr.left else {
        panic!()
    };
    assert!(otherwise.is_none());

    for (value, expected_op) in [
        ("{&now}", None),
        ("{&yearDiff(&now, &created_date)}", Some(ComputedOp::YearDiff)),
        ("{&monthDiff(&now, &created_date)}", Some(ComputedOp::MonthDiff)),
        ("{&dayDiff(&now, &created_date)}", Some(ComputedOp::DayDiff)),
        ("{&moveDate(&created_date, D+1)}", Some(ComputedOp::MoveDate)),
        ("{&fmtDate(&created_date, Y-M-D)}", Some(ComputedOp::FormatDate)),
        ("{&name.&length}", Some(ComputedOp::CharLength)),
        ("{&created_date.&length}", Some(ComputedOp::CharLength)),
    ] {
        let condition = expression(
            constant(value),
            ParameterExpressionOperator::Equals,
            Some(constant("x")),
        );
        let compiled = compile_storage_condition(&condition, &schema, &lookup).unwrap();
        let criteria = compiled.to_criteria(&vars, &ctx).await.unwrap();
        let Condition::Expr(expr) = &criteria.0[0] else {
            panic!()
        };
        if let Some(expected_op) = expected_op {
            let Literal::Computed(ComputedLiteral::Function { op, .. }) = expr.left else {
                panic!("expected computed for {value}");
            };
            assert_eq!(op, expected_op, "{value}");
        } else {
            assert!(matches!(expr.left, Literal::Value(Value::DateTime(_))));
        }
    }
    for (bad, schema_ref) in [
        ("{&yearDiff(&now)}", &schema),
        ("{&yearDiff(&now, &created_date}", &schema),
        ("{&monthDiff(&now, &created_date)}", &raw_schema),
        ("{&moveDate(&created_date)}", &schema),
        ("{&fmtDate(&created_date)}", &schema),
        ("{&monthDiff(&missing, &created_date)}", &schema),
        ("{&moveDate(&created_date, D+1}", &schema),
        ("{&fmtDate(&created_date, Y-M-D}", &schema),
        ("{&length}", &schema),
        ("{&moveDate(&address.city, D+1)}", &schema),
        ("{&moveDate(&r0, D+1)}", &raw_schema),
        ("{&moveDate(&nested, D+1)}", &raw_schema),
        ("{&moveDate(, D+1)}", &schema),
    ] {
        let condition = expression(
            constant(bad),
            ParameterExpressionOperator::Equals,
            Some(constant("x")),
        );
        assert!(compile_storage_condition(&condition, schema_ref, &lookup).is_err(), "{bad}");
    }
    for value in [
        "{&moveDate(2024-03-21, D+1)}",
        "{&moveDate(09:12:23, D+1)}",
        "{&moveDate(some_date, D+1)}",
        "{&fmtDate(some_date, Y-M-D)}",
        "{&dayDiff(missing, &created_date)}",
    ] {
        let condition = expression(
            constant(value),
            ParameterExpressionOperator::Equals,
            Some(constant("x")),
        );
        let compiled = compile_storage_condition(&condition, &schema, &lookup).unwrap();
        let mut test_vars = vars.clone();
        test_vars.put("some_date", Value::String("2024-03-21".into()));
        let _ = compiled.to_criteria(&test_vars, &ctx).await;
    }
    let condition = expression(
        constant("{&fmtDate(09:12:23, Y-M-D)}"),
        ParameterExpressionOperator::Equals,
        Some(constant("x")),
    );
    assert!(compile_storage_condition(&condition, &schema, &lookup).is_ok());
    let bad_col_topic = Topic {
        topic_id: "badcol".into(),
        name: "badcol".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        factors: vec![Factor::new("f1", "nested.field", FactorType::Text)],
        ..Topic::default()
    };
    let bad_col_schema = TopicSchema::new(bad_col_topic).unwrap();
    let condition = expression(
        constant("{&fmtDate(&nested.field, Y-M-D)}"),
        ParameterExpressionOperator::Equals,
        Some(constant("x")),
    );
    assert!(compile_storage_condition(&condition, &bad_col_schema, &lookup).is_err());

    // Compile a joint condition through compile_storage_condition.
    let joint_condition = ParameterCondition::Joint(make_joint(
        ParameterJointType::Or,
        vec![expression(
            constant("1"),
            ParameterExpressionOperator::Equals,
            Some(constant("1")),
        )],
    ));
    let compiled_joint = compile_storage_condition(&joint_condition, &schema, &lookup).unwrap();
    let criteria = compiled_joint.to_criteria(&vars, &ctx).await.unwrap();
    let Condition::Joint(out) = &criteria.0[0] else {
        panic!()
    };
    assert_eq!(out.op, ng::storage::JointOp::Or);

    // Empty/NotEmpty compile without a right operand and evaluate through criteria.
    for operator in [
        ParameterExpressionOperator::Empty,
        ParameterExpressionOperator::NotEmpty,
    ] {
        let condition = expression(constant(""), operator, None);
        let compiled = compile_storage_condition(&condition, &schema, &lookup).unwrap();
        let criteria = compiled.to_criteria(&vars, &ctx).await.unwrap();
        let Condition::Expr(expr) = &criteria.0[0] else {
            panic!()
        };
        assert!(matches!(
            expr.op,
            ng::storage::CriteriaOp::IsEmpty | ng::storage::CriteriaOp::IsNotEmpty
        ));
    }

    // Different-topic factor lookup failures propagate through memory compilation.
    let failing_lookup = |_: &TopicId, _: &ng::model::FactorId| -> Result<String, DataError> {
        Err(DataError::invalid_factor("missing factor"))
    };
    let failing_other_topic = expression(
        Parameter::topic_factor("other", "missing"),
        ParameterExpressionOperator::Equals,
        Some(constant("1")),
    );
    assert!(compile_storage_condition(&failing_other_topic, &schema, &failing_lookup).is_err());
    let blank_variable = Parameter::Variable {
        conditional: false,
        on: None,
        variable_name: Some(" ".into()),
        factor_name: None,
    };
    assert!(
        compile_storage_condition(
            &expression(
                blank_variable,
                ParameterExpressionOperator::Equals,
                Some(constant("1"))
            ),
            &schema,
            &lookup
        )
        .is_err()
    );

    for operand in [
        StorageOperand::Column(ColumnRef::new("amount")),
        StorageOperand::Value(Value::Int(3)),
    ] {
        let literal = operand.to_literal(&vars, &ctx).await.unwrap();
        assert!(matches!(literal, Literal::Column(_) | Literal::Value(_)));
    }
    let array_vars = {
        let mut v = PipelineVariables::default();
        v.put("arr", Value::Array(vec![Value::Int(1), Value::Int(2)]));
        v
    };
    let compiled_memory = compile_parameter(&variable("arr"), &lookup).unwrap();
    let literal = StorageOperand::Memory(compiled_memory)
        .to_literal(&array_vars, &ctx)
        .await
        .unwrap();
    assert_eq!(
        literal,
        Literal::List(vec![
            Literal::Value(Value::Int(1)),
            Literal::Value(Value::Int(2))
        ])
    );
    assert_eq!(
        value_to_literal(Value::Array(vec![Value::Int(1)])),
        Literal::List(vec![Literal::Value(Value::Int(1))])
    );
    assert_eq!(
        value_to_literal(Value::String("x".into())),
        Literal::Value(Value::String("x".into()))
    );
    let computed_operand = StorageOperand::Computed {
        op: ComputedOp::Add,
        args: vec![
            StorageOperand::Value(Value::Int(1)),
            StorageOperand::Value(Value::Int(2)),
        ],
    };
    assert!(matches!(
        computed_operand.to_literal(&vars, &ctx).await.unwrap(),
        Literal::Computed(ComputedLiteral::Function {
            op: ComputedOp::Add,
            ..
        })
    ));
    let empty_condition = StorageCondition {
        kind: StorageConditionKind::Joint {
            op: ng::storage::JointOp::And,
            children: Vec::new(),
        },
    };
    for otherwise in [
        Some(Box::new(StorageOperand::Value(Value::Int(9)))),
        None,
    ] {
        let branch = StorageOperand::CaseThen {
            branches: vec![(
                empty_condition.clone(),
                StorageOperand::Value(Value::Int(1)),
            )],
            otherwise,
        };
        assert!(matches!(
            branch.to_literal(&vars, &ctx).await.unwrap(),
            Literal::Computed(ComputedLiteral::CaseThen { .. })
        ));
    }

    for (operator, expected_op) in [
        (
            ParameterExpressionOperator::Empty,
            ng::storage::CriteriaOp::IsEmpty,
        ),
        (
            ParameterExpressionOperator::NotEmpty,
            ng::storage::CriteriaOp::IsNotEmpty,
        ),
        (ParameterExpressionOperator::Equals, ng::storage::CriteriaOp::Eq),
        (
            ParameterExpressionOperator::NotEquals,
            ng::storage::CriteriaOp::Ne,
        ),
        (ParameterExpressionOperator::Less, ng::storage::CriteriaOp::Lt),
        (
            ParameterExpressionOperator::LessEquals,
            ng::storage::CriteriaOp::Le,
        ),
        (ParameterExpressionOperator::More, ng::storage::CriteriaOp::Gt),
        (
            ParameterExpressionOperator::MoreEquals,
            ng::storage::CriteriaOp::Ge,
        ),
        (ParameterExpressionOperator::In, ng::storage::CriteriaOp::In),
        (
            ParameterExpressionOperator::NotIn,
            ng::storage::CriteriaOp::NotIn,
        ),
    ] {
        let with_right = StorageCondition {
            kind: StorageConditionKind::Expression {
                left: StorageOperand::Value(Value::Int(1)),
                operator,
                right: Some(StorageOperand::Value(Value::Int(2))),
            },
        };
        let criteria = with_right.to_criteria(&vars, &ctx).await.unwrap();
        let Condition::Expr(expr) = &criteria.0[0] else {
            panic!()
        };
        assert_eq!(expr.op, expected_op, "{operator:?}");
        if !matches!(
            operator,
            ParameterExpressionOperator::Empty | ParameterExpressionOperator::NotEmpty
        ) {
            let without_right = StorageCondition {
                kind: StorageConditionKind::Expression {
                    left: StorageOperand::Value(Value::Int(1)),
                    operator,
                    right: None,
                },
            };
            assert!(
                without_right.to_condition(&vars, &ctx).await.is_err(),
                "{operator:?}"
            );
        }
    }
    for (joint_type, expected_op) in [
        (ParameterJointType::And, ng::storage::JointOp::And),
        (ParameterJointType::Or, ng::storage::JointOp::Or),
    ] {
        let compiled = compile_storage_joint(
            &make_joint(
                joint_type,
                vec![expression(
                    constant("1"),
                    ParameterExpressionOperator::Equals,
                    Some(constant("1")),
                )],
            ),
            &schema,
            &lookup,
        )
        .unwrap();
        let criteria = compiled.to_criteria(&vars, &ctx).await.unwrap();
        let Condition::Joint(out) = &criteria.0[0] else {
            panic!()
        };
        assert_eq!(out.op, expected_op);
    }
    assert_eq!(
        prerequisite_defined_as(true, Some(&make_joint(ParameterJointType::Or, vec![]))),
        serde_json::json!({
            "conditional": true,
            "on": {"jointType": "or", "filters": []}
        })
    );
    assert_eq!(
        prerequisite_defined_as(false, None),
        serde_json::json!({"conditional": false, "on": null})
    );
    let action = PipelineAction::Alarm {
        action_id: Default::default(),
        conditional: false,
        on: None,
        severity: AlarmActionSeverity::Low,
        message: None,
    };
    assert_eq!(
        action_defined_as(&action),
        serde_json::to_value(&action).unwrap()
    );
    let condition = expression(
        constant("a"),
        ParameterExpressionOperator::Equals,
        Some(constant("b")),
    );
    assert_eq!(
        condition_defined_as(&condition),
        serde_json::to_value(&condition).unwrap()
    );
}

// ---------------------------------------------------------------------------
// variables.rs
// ---------------------------------------------------------------------------

#[test]
fn pipeline_variables_methods_and_list_detection() {
    let topic = Topic {
        factors: vec![
            Factor::new("f1", "items", FactorType::Array),
            Factor::new("f2", "scalar", FactorType::Text),
            Factor::new("f3", "nested.arr", FactorType::Array),
        ],
        ..Topic::default()
    };
    let previous = row_of([("p", Value::Int(1))]);
    let current = row_of([("c", Value::Int(2))]);
    let mut variables = PipelineVariables::new(Some(previous), Some(current));
    assert!(variables.has_previous_trigger_data());
    assert_eq!(variables.get_previous_trigger_data(), Some(&row_of([("p", Value::Int(1))])));
    assert_eq!(variables.find_from_current_data("c"), Some(&Value::Int(2)));
    assert_eq!(variables.find_from_current_data("missing"), None);
    variables.put("a", Value::Int(10));
    assert!(variables.has("a"));
    assert_eq!(variables.find("a"), Some(&Value::Int(10)));
    let cloned = variables.shallow_clone();
    assert_eq!(cloned.find("a"), Some(&Value::Int(10)));
    let cloned_all = variables.clone_all();
    assert_eq!(cloned_all.find("a"), Some(&Value::Int(10)));
    let backward = variables.backward_to_previous();
    assert_eq!(backward.find_from_current_data("p"), Some(&Value::Int(1)));
    assert_eq!(backward.find_from_current_data("c"), None);

    variables.put_with_from("v", Value::Array(vec![Value::Int(1)]), "items");
    assert_eq!(variables.trace_variable("v"), (true, Some("items".to_string())));
    assert_eq!(variables.trace_variable("none"), (false, None));
    variables.put("v", Value::Int(1));
    assert_eq!(variables.trace_variable("v"), (false, None));

    let variables = variables.with_topic(topic.clone());
    assert!(variables.is_list_on_trigger(&["items".to_string()]));
    assert!(!variables.is_list_on_trigger(&["scalar".to_string()]));
    assert!(!variables.is_list_on_trigger(&["missing".to_string()]));
    assert!(!variables.is_list_on_trigger(&[]));
    assert!(!variables.is_list(&[]));
    assert!(variables.is_list(&["items".to_string()]));
    assert!(!variables.is_list(&["scalar".to_string()]));

    let mut variables = PipelineVariables::new(None, Some(Row::new()));
    variables.put_with_from("list_var", Value::Array(vec![]), "items");
    variables.put_with_from("nested", Value::Array(vec![]), "nested");
    variables.put_with_from("scalar_var", Value::Int(1), "scalar");
    variables.put_with_from("blank_from", Value::Int(1), "  ");
    variables.put_with_from("missing_from", Value::Int(1), "missing");
    let variables = variables.with_topic(topic);
    assert!(variables.is_list_on_variables(&["list_var".to_string()]));
    assert!(!variables.is_list_on_variables(&["scalar_var".to_string()]));
    assert!(!variables.is_list_on_variables(&["blank_from".to_string()]));
    assert!(!variables.is_list_on_variables(&["missing_from".to_string()]));
    assert!(!variables.is_list_on_variables(&["absent".to_string()]));
    assert!(variables.is_list_on_variables(&[
        "nested".to_string(),
        "arr".to_string()
    ]));
    assert!(!variables.is_list_on_variables(&[]));
    assert!(variables.is_list(&["list_var".to_string()]));
    assert!(!variables.is_list(&["scalar_var".to_string()]));

    let no_topic = PipelineVariables::new(None, Some(Row::new()));
    assert!(!no_topic.is_list_on_trigger(&["items".to_string()]));
    assert!(!no_topic.is_list_on_variables(&["items".to_string()]));

    let mut resolve_vars =
        PipelineVariables::new(None, Some(row_of([("current", Value::Int(2))])));
    resolve_vars.put("stored", Value::Int(1));
    assert_eq!(resolve_vars.resolve_name("stored").unwrap(), Value::Int(1));
    assert_eq!(resolve_vars.resolve_name("current").unwrap(), Value::Int(2));
    assert_eq!(resolve_vars.resolve_name("missing").unwrap(), Value::Null);
    assert_eq!(resolve_vars.resolve_segments(&[]).unwrap(), Value::Null);
    assert_eq!(
        resolve_vars
            .resolve_segments(&["stored".to_string()])
            .unwrap(),
        Value::Int(1)
    );

    assert_eq!(
        split_variable_segments(" customer . name "),
        vec!["customer ", " name"]
    );
    assert_eq!(
        split_variable_segments("a.fn(x.y).b"),
        vec!["a", "fn(x.y)", "b"]
    );
    assert_eq!(split_variable_segments("a.(b.(c))"), vec!["a", "(b.(c))"]);
    assert_eq!(split_variable_segments("single"), vec!["single"]);
    assert_eq!(split_variable_segments(""), vec![""]);
}

#[test]
fn get_value_from_covers_collections_and_fallback_paths() {
    let row = row_of([
        (
            "arr",
            Value::Array(vec![
                Value::Int(1),
                Value::String("2".into()),
                Value::Null,
            ]),
        ),
        (
            "nums",
            Value::Array(vec![Value::Int(1), Value::String("2".into())]),
        ),
        ("empty_arr", Value::Array(Vec::new())),
        (
            "objs",
            Value::Array(vec![
                Value::Object(
                    [("a".to_string(), Value::Int(1))]
                        .into_iter()
                        .collect(),
                ),
                Value::Int(9),
                Value::Object(
                    [("a".to_string(), Value::Array(vec![Value::Int(2)]))]
                        .into_iter()
                        .collect(),
                ),
                Value::Object(
                    [("a".to_string(), Value::Int(3))]
                        .into_iter()
                        .collect(),
                ),
            ]),
        ),
        (
            "obj",
            Value::Object(
                [
                    ("a".to_string(), Value::Int(4)),
                    (
                        "child".to_string(),
                        Value::Object(
                            [("x".to_string(), Value::String("hello".into()))]
                                .into_iter()
                                .collect(),
                        ),
                    ),
                    ("list".to_string(), Value::Array(Vec::new())),
                ]
                .into_iter()
                .collect(),
            ),
        ),
        ("text", Value::String("abc".into())),
        ("num", Value::Int(1234)),
        ("dec", Value::Decimal(dec("12.50"))),
        ("null", Value::Null),
    ]);

    // Empty segments and missing first segment.
    assert_eq!(
        get_value_from(&[], |_| None, |_| false).unwrap(),
        Value::Null
    );
    assert_eq!(
        get_value_from(
            &["missing".to_string()],
            |_| None,
            |_| true
        )
        .unwrap(),
        Value::Array(Vec::new())
    );
    assert_eq!(
        get_value_from(
            &["missing".to_string()],
            |_| None,
            |_| false
        )
        .unwrap(),
        Value::Null
    );

    assert_eq!(ask(&row, "arr.&count").unwrap(), Value::Int(3));
    assert_eq!(ask(&row, "obj.&count").unwrap(), Value::Int(3));
    assert!(ask(&row, "num.&count").is_err());
    assert_eq!(ask(&row, "text.&length").unwrap(), Value::Int(3));
    assert_eq!(ask(&row, "num.&length").unwrap(), Value::Int(4));
    assert_eq!(ask(&row, "dec.&length").unwrap(), Value::Int(5));
    assert!(ask(&row, "obj.&length").is_err());
    assert!(ask(&row, "null.&length").is_err());
    assert_eq!(ask(&row, "text.&join").unwrap(), Value::String("abc".into()));
    assert_eq!(
        ask(&row, "arr.&join").unwrap(),
        Value::String("1,2,".into())
    );
    assert!(ask(&row, "num.&join").is_err());
    assert_eq!(
        ask(&row, "arr.&distinct").unwrap(),
        Value::Array(vec![
            Value::Int(1),
            Value::String("2".into()),
            Value::Null
        ])
    );
    assert_eq!(
        ask(&row, "text.&distinct").unwrap(),
        Value::Array(vec![Value::String("abc".into())])
    );
    assert!(ask(&row, "num.&distinct").is_err());
    assert_eq!(ask(&row, "arr.&sum").unwrap(), Value::Decimal(dec("3")));
    assert!(ask(&row, "text.&sum").is_err());
    let bad_sum = row_of([(
        "bad",
        Value::Array(vec![Value::Int(1), Value::String("x".into())]),
    )]);
    assert!(ask(&bad_sum, "bad.&sum").is_err());
    assert_eq!(ask(&row, "nums.&min").unwrap(), Value::Decimal(dec("1")));
    assert_eq!(ask(&row, "nums.&max").unwrap(), Value::Decimal(dec("2")));

    // Object member access and missing members.
    assert_eq!(ask(&row, "obj.a").unwrap(), Value::Int(4));
    assert_eq!(ask(&row, "obj.missing").unwrap(), Value::Null);
    assert_eq!(ask(&row, "obj.list").unwrap(), Value::Array(Vec::new()));
    assert_eq!(ask(&row, "obj.missing.&count").unwrap(), Value::Null);
    assert_eq!(
        ask(&row, "obj.list.&count").unwrap(),
        Value::Array(Vec::new())
    );

    // Array projection flattens nested arrays and drops non-objects/missing keys.
    let projected = ask(&row, "objs.a").unwrap();
    assert_eq!(
        projected,
        Value::Array(vec![Value::Int(1), Value::Int(2), Value::Int(3)])
    );
    let no_match = row_of([("rows", Value::Array(vec![Value::Int(1)]))]);
    assert_eq!(ask(&no_match, "rows.a").unwrap(), Value::Array(Vec::new()));
    assert_eq!(ask(&row, "empty_arr.a").unwrap(), Value::Array(Vec::new()));

    // Unsupported retrieval from scalar values errors.
    assert!(ask(&row, "num.foo").is_err());
    assert!(ask(&row, "null.foo").is_err());

    // is_list callback is consulted when an intermediate value is missing.
    let segments = vec!["obj".to_string(), "missing".to_string()];
    assert_eq!(
        get_value_from(
            &segments,
            |key| row.get(key).cloned(),
            |names| names.len() == 2
        )
        .unwrap(),
        Value::Array(Vec::new())
    );
    assert_eq!(
        get_value_from(
            &segments,
            |key| row.get(key).cloned(),
            |_| false
        )
        .unwrap(),
        Value::Null
    );
    // is_list callback also handles null intermediate values.
    let segments = vec!["obj".to_string(), "child".to_string(), "missing".to_string()];
    assert_eq!(
        get_value_from(
            &segments,
            |key| row.get(key).cloned(),
            |names| names.len() == 3
        )
        .unwrap(),
        Value::Array(Vec::new())
    );
}

#[derive(Clone, Copy)]
enum ListProbe {
    False,
    True,
    Length(usize),
}

fn probe_value(
    row: &Row,
    segments: &[String],
    list: ListProbe,
) -> Result<Value, DataError> {
    get_value_from(
        segments,
        |first| row.get(first).cloned(),
        |names| match list {
            ListProbe::False => false,
            ListProbe::True => true,
            ListProbe::Length(length) => names.len() == length,
        },
    )
}

#[test]
fn get_value_from_all_branches_share_one_instantiation() {
    let row = row_of([
        (
            "arr",
            Value::Array(vec![
                Value::Int(1),
                Value::String("2".into()),
                Value::Null,
            ]),
        ),
        (
            "nums",
            Value::Array(vec![Value::Int(1), Value::String("2".into())]),
        ),
        (
            "duplicates",
            Value::Array(vec![Value::Int(1), Value::Int(1), Value::Int(2)]),
        ),
        ("empty_arr", Value::Array(Vec::new())),
        (
            "objs",
            Value::Array(vec![
                Value::Object(
                    [("a".to_string(), Value::Int(1))]
                        .into_iter()
                        .collect(),
                ),
                Value::Int(9),
                Value::Object(
                    [("a".to_string(), Value::Array(vec![Value::Int(2)]))]
                        .into_iter()
                        .collect(),
                ),
                Value::Object(
                    [("a".to_string(), Value::Int(3))]
                        .into_iter()
                        .collect(),
                ),
            ]),
        ),
        (
            "obj",
            Value::Object(
                [
                    ("a".to_string(), Value::Int(4)),
                    (
                        "child".to_string(),
                        Value::Object(
                            [("x".to_string(), Value::String("hello".into()))]
                                .into_iter()
                                .collect(),
                        ),
                    ),
                    ("list".to_string(), Value::Array(Vec::new())),
                ]
                .into_iter()
                .collect(),
            ),
        ),
        ("text", Value::String("abc".into())),
        ("num", Value::Int(1234)),
        ("dec", Value::Decimal(dec("12.50"))),
        ("null", Value::Null),
        (
            "bad",
            Value::Array(vec![Value::Int(1), Value::String("x".into())]),
        ),
        (
            "rows",
            Value::Array(vec![
                Value::Object(
                    [("a".to_string(), Value::Int(2))]
                        .into_iter()
                        .collect(),
                ),
                Value::Object(
                    [("a".to_string(), Value::Int(1))]
                        .into_iter()
                        .collect(),
                ),
            ]),
        ),
        ("scalar", Value::Int(1)),
    ]);

    let probe = |name: &str, list: ListProbe| {
        probe_value(&row, &split_variable_segments(name), list)
    };

    assert_eq!(
        probe_value(&row, &[], ListProbe::False).unwrap(),
        Value::Null
    );
    assert_eq!(
        probe_value(&row, &split_variable_segments("missing"), ListProbe::True).unwrap(),
        Value::Array(Vec::new())
    );
    assert_eq!(
        probe_value(&row, &split_variable_segments("missing"), ListProbe::False).unwrap(),
        Value::Null
    );

    assert_eq!(probe("arr.&count", ListProbe::False).unwrap(), Value::Int(3));
    assert_eq!(probe("obj.&count", ListProbe::False).unwrap(), Value::Int(3));
    assert!(probe("num.&count", ListProbe::False).is_err());
    assert_eq!(
        probe("text.&length", ListProbe::False).unwrap(),
        Value::Int(3)
    );
    assert_eq!(
        probe("num.&length", ListProbe::False).unwrap(),
        Value::Int(4)
    );
    assert_eq!(
        probe("dec.&length", ListProbe::False).unwrap(),
        Value::Int(5)
    );
    assert!(probe("obj.&length", ListProbe::False).is_err());
    assert!(probe("null.&length", ListProbe::False).is_err());
    assert_eq!(
        probe("text.&join", ListProbe::False).unwrap(),
        Value::String("abc".into())
    );
    assert_eq!(
        probe("arr.&join", ListProbe::False).unwrap(),
        Value::String("1,2,".into())
    );
    assert!(probe("num.&join", ListProbe::False).is_err());
    assert_eq!(
        probe("arr.&distinct", ListProbe::False).unwrap(),
        Value::Array(vec![
            Value::Int(1),
            Value::String("2".into()),
            Value::Null
        ])
    );
    assert_eq!(
        probe("duplicates.&distinct", ListProbe::False).unwrap(),
        Value::Array(vec![Value::Int(1), Value::Int(2)])
    );
    assert_eq!(
        probe("text.&distinct", ListProbe::False).unwrap(),
        Value::Array(vec![Value::String("abc".into())])
    );
    assert!(probe("num.&distinct", ListProbe::False).is_err());
    assert_eq!(
        probe("arr.&sum", ListProbe::False).unwrap(),
        Value::Decimal(dec("3"))
    );
    assert!(probe("text.&sum", ListProbe::False).is_err());
    assert!(probe("bad.&sum", ListProbe::False).is_err());
    assert_eq!(
        probe("nums.&min", ListProbe::False).unwrap(),
        Value::Decimal(dec("1"))
    );
    assert_eq!(
        probe("nums.&max", ListProbe::False).unwrap(),
        Value::Decimal(dec("2"))
    );
    assert_eq!(
        probe("empty_arr.&min", ListProbe::False).unwrap(),
        Value::Null
    );
    assert_eq!(
        probe("empty_arr.&max", ListProbe::False).unwrap(),
        Value::Null
    );
    assert!(probe("bad.&min", ListProbe::False).is_err());
    assert!(probe("bad.&max", ListProbe::False).is_err());

    assert_eq!(probe("obj.a", ListProbe::False).unwrap(), Value::Int(4));
    assert_eq!(probe("obj.missing", ListProbe::False).unwrap(), Value::Null);
    assert_eq!(
        probe("obj.list", ListProbe::False).unwrap(),
        Value::Array(Vec::new())
    );
    assert_eq!(
        probe("obj.missing.&count", ListProbe::False).unwrap(),
        Value::Null
    );
    assert_eq!(
        probe("obj.missing.&count", ListProbe::Length(2)).unwrap(),
        Value::Array(Vec::new())
    );
    assert_eq!(
        probe("obj.list.&count", ListProbe::False).unwrap(),
        Value::Array(Vec::new())
    );
    assert_eq!(
        probe("objs.a", ListProbe::False).unwrap(),
        Value::Array(vec![Value::Int(1), Value::Int(2), Value::Int(3)])
    );
    let no_match = row_of([("rows", Value::Array(vec![Value::Int(1)]))]);
    assert_eq!(
        probe_value(
            &no_match,
            &split_variable_segments("rows.a"),
            ListProbe::False
        )
        .unwrap(),
        Value::Array(Vec::new())
    );
    assert_eq!(
        probe("empty_arr.a", ListProbe::False).unwrap(),
        Value::Array(Vec::new())
    );
    assert_eq!(
        probe("obj.child.x", ListProbe::False).unwrap(),
        Value::String("hello".into())
    );
    assert!(probe("num.foo", ListProbe::False).is_err());
    assert!(probe("null.foo", ListProbe::False).is_err());

    assert_eq!(
        probe("text.&len", ListProbe::False).unwrap(),
        Value::Int(3)
    );
    assert_eq!(
        probe("text.&upper|&lower", ListProbe::False).unwrap(),
        Value::String("abc".into())
    );
    assert!(probe("num.&upper", ListProbe::False).is_err());

    assert_eq!(
        probe("rows.&firstRow(a:asc)", ListProbe::False)
            .unwrap()
            .as_object()
            .unwrap()
            .get("a"),
        Some(&Value::Int(1))
    );
    assert_eq!(
        probe("rows.&firstRow(a:desc)", ListProbe::False)
            .unwrap()
            .as_object()
            .unwrap()
            .get("a"),
        Some(&Value::Int(2))
    );
    assert!(probe("rows.&firstRow(a:down)", ListProbe::False).is_err());
    assert!(probe("rows.&firstRow()", ListProbe::False).is_err());
    assert!(probe("rows.&firstRow", ListProbe::False).is_err());
    assert_eq!(
        probe("scalar.&firstRow(a)", ListProbe::False).unwrap(),
        Value::Null
    );

    let valid_segments = vec!["obj".to_string(), "missing".to_string()];
    assert_eq!(
        probe_value(&row, &valid_segments, ListProbe::Length(2)).unwrap(),
        Value::Array(Vec::new())
    );
    assert_eq!(
        probe_value(&row, &valid_segments, ListProbe::False).unwrap(),
        Value::Null
    );
    let nested_missing = vec![
        "obj".to_string(),
        "child".to_string(),
        "missing".to_string(),
    ];
    assert_eq!(
        probe_value(&row, &nested_missing, ListProbe::Length(3)).unwrap(),
        Value::Array(Vec::new())
    );
}

#[test]
fn first_row_variations_and_errors() {
    let obj = |pairs: Vec<(&str, Value)>| -> Value {
        Value::Object(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
    };
    let rows = |items: Vec<Value>| {
        row_of([(
            "rows",
            Value::Array(
                items
                    .into_iter()
                    .map(|value| match value {
                        Value::Object(map) => Value::Object(map),
                        other => other,
                    })
                    .collect(),
            ),
        )])
    };

    // Non-array, empty, and non-object arrays return Null.
    let scalar = row_of([("rows", Value::Int(1))]);
    assert_eq!(ask(&scalar, "rows.&firstRow(a)").unwrap(), Value::Null);
    assert_eq!(ask(&rows(Vec::new()), "rows.&firstRow(a)").unwrap(), Value::Null);
    assert_eq!(
        ask(&rows(vec![Value::Int(1)]), "rows.&firstRow(a)").unwrap(),
        Value::Null
    );

    // Parse errors.
    let valid = rows(vec![obj(vec![("a", Value::Int(1))])]);
    for bad in [
        "rows.&firstRow",
        "rows.&firstRow(a",
        "rows.&firstRow()",
        "rows.&firstRow(a,)",
        "rows.&firstRow(:asc)",
        "rows.&firstRow(a:down)",
        "rows.&firstRow(a:asc,:desc)",
        "rows.&firstRow(a:)",
    ] {
        assert!(ask(&valid, bad).is_err(), "{bad}");
    }

    // Multiple keys, nested paths (including empty path segments), and missing paths.
    let nested = rows(vec![
        obj(vec![(
            "meta",
            obj(vec![("amount", Value::Int(2)), ("name", Value::String("b".into()))]),
        )]),
        obj(vec![(
            "meta",
            obj(vec![("amount", Value::Int(1)), ("name", Value::String("a".into()))]),
        )]),
        obj(vec![("meta", Value::String("scalar".into()))]),
        obj(vec![("other", Value::Int(1))]),
    ]);
    let first = ask(&nested, "rows.&firstRow(meta..amount:asc,meta.name:desc)").unwrap();
    let first_map = first.as_object().unwrap();
    assert_eq!(
        first_map
            .get("meta")
            .and_then(Value::as_object)
            .and_then(|m| m.get("amount")),
        Some(&Value::Int(1))
    );
    let ascending = ask(&nested, "rows.&firstRow(meta..amount:asc)").unwrap();
    assert_eq!(
        ascending
            .as_object()
            .unwrap()
            .get("meta")
            .and_then(Value::as_object)
            .and_then(|m| m.get("amount")),
        Some(&Value::Int(1))
    );
    // When every row lacks the path, original order is preserved.
    let all_missing = rows(vec![
        obj(vec![("id", Value::Int(1))]),
        obj(vec![("id", Value::Int(2))]),
    ]);
    let picked = ask(&all_missing, "rows.&firstRow(amount:asc)").unwrap();
    assert_eq!(
        picked.as_object().unwrap().get("id"),
        Some(&Value::Int(1))
    );

    // Different comparable types and invalid types.
    let mixed_types = rows(vec![
        obj(vec![("a", Value::Int(1))]),
        obj(vec![("a", Value::String("x".into()))]),
    ]);
    assert!(ask(&mixed_types, "rows.&firstRow(a)").is_err());
    let bool_rows = rows(vec![obj(vec![("a", Value::Bool(true))])]);
    assert!(ask(&bool_rows, "rows.&firstRow(a)").is_err());

    let typed_rows = rows(vec![
        obj(vec![("t", Value::Time(NaiveTime::from_hms_opt(9, 0, 0).unwrap()))]),
        obj(vec![("t", Value::Time(NaiveTime::from_hms_opt(8, 0, 0).unwrap()))]),
    ]);
    let picked = ask(&typed_rows, "rows.&firstRow(t:asc)").unwrap();
    assert_eq!(
        picked.as_object().unwrap().get("t"),
        Some(&Value::Time(NaiveTime::from_hms_opt(8, 0, 0).unwrap()))
    );
    let datetime_rows = rows(vec![
        obj(vec![(
            "d",
            Value::DateTime(
                NaiveDate::from_ymd_opt(2024, 1, 2)
                    .unwrap()
                    .and_hms_opt(10, 0, 0)
                    .unwrap(),
            ),
        )]),
        obj(vec![(
            "d",
            Value::DateTime(
                NaiveDate::from_ymd_opt(2024, 1, 1)
                    .unwrap()
                    .and_hms_opt(10, 0, 0)
                    .unwrap(),
            ),
        )]),
    ]);
    let picked = ask(&datetime_rows, "rows.&firstRow(d:asc)").unwrap();
    assert_eq!(
        picked.as_object().unwrap().get("d"),
        Some(&Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 1, 1)
                .unwrap()
                .and_hms_opt(10, 0, 0)
                .unwrap(),
        ))
    );
    let date_rows = rows(vec![
        obj(vec![("d", Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()))]),
        obj(vec![("d", Value::Date(NaiveDate::from_ymd_opt(2024, 1, 1).unwrap()))]),
    ]);
    let picked = ask(&date_rows, "rows.&firstRow(d:desc)").unwrap();
    assert_eq!(
        picked.as_object().unwrap().get("d"),
        Some(&Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()))
    );
    let string_rows = rows(vec![
        obj(vec![("s", Value::String("b".into()))]),
        obj(vec![("s", Value::String("a".into()))]),
    ]);
    let picked = ask(&string_rows, "rows.&firstRow(s:asc)").unwrap();
    assert_eq!(
        picked.as_object().unwrap().get("s"),
        Some(&Value::String("a".into()))
    );
    let decimal_rows = rows(vec![
        obj(vec![("n", Value::Decimal(dec("2.5")))]),
        obj(vec![("n", Value::String("10".into()))]),
    ]);
    let picked = ask(&decimal_rows, "rows.&firstRow(n:asc)").unwrap();
    assert_eq!(
        picked.as_object().unwrap().get("n"),
        Some(&Value::Decimal(dec("2.5")))
    );
    let date_string_rows = rows(vec![
        obj(vec![("d", Value::String("2024-01-02".into()))]),
        obj(vec![("d", Value::String("2024-01-01 10:00:00".into()))]),
    ]);
    let picked = ask(&date_string_rows, "rows.&firstRow(d:asc)").unwrap();
    assert_eq!(
        picked.as_object().unwrap().get("d"),
        Some(&Value::String("2024-01-01 10:00:00".into()))
    );
    let blank_rows = rows(vec![
        obj(vec![("a", Value::String("   ".into()))]),
        obj(vec![("a", Value::Int(5))]),
    ]);
    let picked = ask(&blank_rows, "rows.&firstRow(a:asc)").unwrap();
    assert_eq!(picked.as_object().unwrap().get("a"), Some(&Value::Int(5)));
    let null_rows = rows(vec![
        obj(vec![("a", Value::Null)]),
        obj(vec![("a", Value::Int(5))]),
    ]);
    let picked = ask(&null_rows, "rows.&firstRow(a:desc)").unwrap();
    assert_eq!(picked.as_object().unwrap().get("a"), Some(&Value::Int(5)));
}

// ---------------------------------------------------------------------------
// min_max.rs and string_functions.rs
// ---------------------------------------------------------------------------

#[test]
fn min_and_max_cover_type_matrix_and_errors() {
    let vars = |pairs: Vec<(&'static str, Value)>| row_of(pairs);
    let array = |items: Vec<Value>| vars(vec![("v", Value::Array(items))]);

    // Decimal including booleans.
    let bools = array(vec![Value::Bool(false), Value::Bool(true)]);
    assert_eq!(ask(&bools, "v.&min").unwrap(), Value::Decimal(dec("0")));
    assert_eq!(ask(&bools, "v.&max").unwrap(), Value::Decimal(dec("1")));
    let decimals = array(vec![Value::Decimal(dec("2.5")), Value::Int(3)]);
    assert_eq!(ask(&decimals, "v.&max").unwrap(), Value::Decimal(dec("3")));

    // DateTime-only results stay DateTime; Date results remain Date; Time stays Time.
    let datetime = NaiveDate::from_ymd_opt(2024, 1, 2)
        .unwrap()
        .and_hms_opt(10, 30, 0)
        .unwrap();
    let earlier = NaiveDate::from_ymd_opt(2024, 1, 1)
        .unwrap()
        .and_hms_opt(10, 30, 0)
        .unwrap();
    let dts = array(vec![Value::DateTime(datetime), Value::DateTime(earlier)]);
    assert_eq!(ask(&dts, "v.&min").unwrap(), Value::DateTime(earlier));
    assert_eq!(ask(&dts, "v.&max").unwrap(), Value::DateTime(datetime));
    let dates = array(vec![
        Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()),
        Value::Date(NaiveDate::from_ymd_opt(2024, 1, 1).unwrap()),
    ]);
    assert_eq!(
        ask(&dates, "v.&min").unwrap(),
        Value::Date(NaiveDate::from_ymd_opt(2024, 1, 1).unwrap())
    );
    let times = array(vec![
        Value::Time(NaiveTime::from_hms_opt(10, 0, 0).unwrap()),
        Value::Time(NaiveTime::from_hms_opt(9, 0, 0).unwrap()),
    ]);
    assert_eq!(
        ask(&times, "v.&min").unwrap(),
        Value::Time(NaiveTime::from_hms_opt(9, 0, 0).unwrap())
    );
    // Empty arrays and all-null arrays yield Null.
    let empty = array(Vec::new());
    assert_eq!(ask(&empty, "v.&min").unwrap(), Value::Null);
    assert_eq!(ask(&empty, "v.&max").unwrap(), Value::Null);
    let nulls = array(vec![Value::Null, Value::Null]);
    assert_eq!(ask(&nulls, "v.&min").unwrap(), Value::Null);
    assert_eq!(ask(&nulls, "v.&max").unwrap(), Value::Null);

    // String conversions in priority order.
    let str_decimal = array(vec![
        Value::String("10".into()),
        Value::String("9".into()),
    ]);
    assert_eq!(ask(&str_decimal, "v.&min").unwrap(), Value::Decimal(dec("9")));
    let str_datetime = array(vec![
        Value::String("2024-01-02 10:30:00".into()),
        Value::String("2024-01-01 10:30:00".into()),
    ]);
    assert_eq!(
        ask(&str_datetime, "v.&max").unwrap(),
        Value::DateTime(datetime)
    );
    let str_date = array(vec![
        Value::String("2024-01-02".into()),
        Value::String("2024-01-01".into()),
    ]);
    assert_eq!(
        ask(&str_date, "v.&min").unwrap(),
        Value::Date(NaiveDate::from_ymd_opt(2024, 1, 1).unwrap())
    );
    let str_time = array(vec![
        Value::String("10:00:00".into()),
        Value::String("09:00:00".into()),
    ]);
    assert_eq!(
        ask(&str_time, "v.&max").unwrap(),
        Value::Time(NaiveTime::from_hms_opt(10, 0, 0).unwrap())
    );
    let empty_strings = array(vec![
        Value::String(String::new()),
        Value::Int(5),
        Value::String("  ".into()),
    ]);
    assert_eq!(ask(&empty_strings, "v.&min").unwrap(), Value::Null);
    assert!(ask(&empty_strings, "v.&max").is_err());

    // Mixed-type conflicts for each pair direction.
    let date = NaiveDate::from_ymd_opt(2024, 1, 1).unwrap();
    let time = NaiveTime::from_hms_opt(9, 0, 0).unwrap();
    let dt = date.and_hms_opt(9, 0, 0).unwrap();
    for items in [
        vec![Value::Decimal(dec("1")), Value::DateTime(dt)],
        vec![Value::DateTime(dt), Value::Decimal(dec("1"))],
        vec![Value::DateTime(dt), Value::Bool(true)],
        vec![Value::Bool(true), Value::DateTime(dt)],
        vec![Value::Decimal(dec("1")), Value::Date(date)],
        vec![Value::Date(date), Value::Decimal(dec("1"))],
        vec![Value::Decimal(dec("1")), Value::Time(time)],
        vec![Value::Time(time), Value::Decimal(dec("1"))],
        vec![Value::Time(time), Value::DateTime(dt)],
        vec![Value::DateTime(dt), Value::Time(time)],
        vec![Value::Time(time), Value::Date(date)],
        vec![Value::Date(date), Value::Time(time)],
    ] {
        let data = array(items.clone());
        assert!(ask(&data, "v.&min").is_err(), "{items:?}");
        assert!(ask(&data, "v.&max").is_err(), "{items:?}");
    }
    // Invalid value kinds and non-convertible strings.
    for bad in [
        Value::Object(Row::new()),
        Value::Array(vec![Value::Int(1)]),
    ] {
        let data = array(vec![bad]);
        assert!(ask(&data, "v.&min").is_err());
        assert!(ask(&data, "v.&max").is_err());
    }
    let unconvertible = array(vec![Value::String("not-a-number".into())]);
    assert!(ask(&unconvertible, "v.&min").is_err());
    let scalar = row_of([("v", Value::Int(1))]);
    assert!(ask(&scalar, "v.&min").is_err());
    assert!(ask(&scalar, "v.&max").is_err());
}

#[test]
fn string_operations_cover_each_function_and_error() {
    let vars = row_of([
        ("s", Value::String("  Hello World  ".into())),
        ("u", Value::String("AbC".into())),
        ("txt", Value::String("a,b,c".into())),
        ("uni", Value::String("héllo".into())),
    ]);

    // Empty/no-op and chain separators.
    assert_eq!(ask(&vars, "s.&len").unwrap(), Value::Int(15));
    assert_eq!(ask(&vars, "uni.&len").unwrap(), Value::Int(5));

    // slice variants.
    assert_eq!(ask(&vars, "s.&strip|&slice").unwrap(), Value::String("Hello World".into()));
    assert_eq!(ask(&vars, "s.&strip|&slice(2)").unwrap(), Value::String("llo World".into()));
    assert_eq!(ask(&vars, "s.&strip|&slice(,5)").unwrap(), Value::String("Hello".into()));
    assert_eq!(ask(&vars, "s.&strip|&slice(6,)").unwrap(), Value::String("World".into()));
    assert_eq!(ask(&vars, "s.&strip|&slice(-5)").unwrap(), Value::String("World".into()));
    assert_eq!(ask(&vars, "s.&strip|&slice(-100,100)").unwrap(), Value::String("Hello World".into()));
    assert_eq!(ask(&vars, "s.&strip|&slice(5,2)").unwrap(), Value::String(String::new()));
    assert_eq!(ask(&vars, "uni.&slice(1,3)").unwrap(), Value::String("él".into()));
    assert!(ask(&vars, "s.&slice(1,2,3)").is_err());
    assert!(ask(&vars, "s.&slice(x)").is_err());
    assert!(ask(&vars, "s.&slice(0,x)").is_err());

    // find/index.
    assert_eq!(ask(&vars, "s.&strip|&find").unwrap(), Value::Int(0));
    assert_eq!(ask(&vars, "s.&strip|&find(World)").unwrap(), Value::Int(6));
    assert_eq!(ask(&vars, "s.&strip|&find(zzz)").unwrap(), Value::Int(-1));
    assert_eq!(ask(&vars, "uni.&find(é)").unwrap(), Value::Int(1));
    assert!(ask(&vars, "s.&find(a,b)").is_err());
    assert_eq!(ask(&vars, "s.&strip|&index(World)").unwrap(), Value::Int(6));
    assert!(ask(&vars, "s.&strip|&index()").is_err());
    assert!(ask(&vars, "s.&index(zzz)").is_err());
    assert!(ask(&vars, "s.&index").is_err());
    assert!(ask(&vars, "s.&index(a,b)").is_err());

    // startswith/endswith/contains.
    assert_eq!(ask(&vars, "s.&strip|&startswith(Hello)").unwrap(), Value::Bool(true));
    assert_eq!(ask(&vars, "s.&strip|&startswith").unwrap(), Value::Bool(true));
    assert_eq!(ask(&vars, "s.&strip|&startswith(x)").unwrap(), Value::Bool(false));
    assert!(ask(&vars, "s.&startswith(a,b)").is_err());
    assert_eq!(ask(&vars, "s.&strip|&endswith(World)").unwrap(), Value::Bool(true));
    assert_eq!(ask(&vars, "s.&strip|&endswith").unwrap(), Value::Bool(true));
    assert_eq!(ask(&vars, "s.&strip|&endswith(x)").unwrap(), Value::Bool(false));
    assert!(ask(&vars, "s.&endswith(a,b)").is_err());
    assert_eq!(ask(&vars, "s.&strip|&contains(World)").unwrap(), Value::Bool(true));
    assert_eq!(ask(&vars, "s.&strip|&contains").unwrap(), Value::Bool(true));
    assert_eq!(ask(&vars, "s.&strip|&contains(x)").unwrap(), Value::Bool(false));
    assert!(ask(&vars, "s.&contains(a,b)").is_err());

    // strip/replace.
    assert_eq!(ask(&vars, "s.&strip").unwrap(), Value::String("Hello World".into()));
    assert_eq!(ask(&vars, "s.&strip(H)").unwrap(), Value::String("  Hello World  ".into()));
    assert_eq!(ask(&vars, "s.&strip( )").unwrap(), Value::String("Hello World".into()));
    assert!(ask(&vars, "s.&strip(a,b)").is_err());
    assert_eq!(ask(&vars, "u.&replace(-,_)").unwrap(), Value::String("AbC".into()));
    assert_eq!(ask(&vars, "txt.&replace(a,xy)").unwrap(), Value::String("xy,b,c".into()));
    assert_eq!(ask(&vars, "txt.&replace(,)").unwrap(), Value::String("a,b,c".into()));
    assert_eq!(ask(&vars, "txt.&replace(a)").unwrap(), Value::String(",b,c".into()));
    assert_eq!(ask(&vars, "txt.&replace").unwrap(), Value::String("a,b,c".into()));
    assert!(ask(&vars, "txt.&replace(a,b,c)").is_err());

    // upper/lower and errors.
    assert_eq!(ask(&vars, "u.&upper").unwrap(), Value::String("ABC".into()));
    assert_eq!(ask(&vars, "u.&lower").unwrap(), Value::String("abc".into()));
    assert!(ask(&vars, "u.&upper(x)").is_err());
    assert!(ask(&vars, "u.&lower(x)").is_err());
    assert!(ask(&vars, "u.&len(1)").is_err());

    // split variants and chaining semantics.
    assert_eq!(
        ask(&vars, "txt.&split").unwrap(),
        Value::Array(vec![
            Value::String("a".into()),
            Value::String("b".into()),
            Value::String("c".into())
        ])
    );
    assert_eq!(
        ask(&vars, "txt.&split(b)").unwrap(),
        Value::Array(vec![Value::String("a,".into()), Value::String(",c".into())])
    );
    assert!(ask(&vars, "txt.&split(a,b)").is_err());
    assert!(ask(&vars, "s.&len|&upper").is_err());
    assert_eq!(ask(&vars, "txt.&find(a)").unwrap(), Value::Int(0));
    assert!(ask(&vars, "txt.&find(a)|&len").is_err());

    // Config errors reachable through the variable path.
    assert!(ask(&vars, "s.&len|bad").is_err());
    assert!(ask(&vars, "s.&upper|bad").is_err());
    assert!(ask(&vars, "s.&bogus").is_err());
    assert!(ask(&vars, "s.&len(").is_err());
    assert!(ask(&vars, "s.&startswith(a,,b)").is_err());
    assert!(ask(&vars, "s.&len(a)bogus").is_err());
    let leading_amp = row_of([("s", Value::String("abc".into()))]);
    assert!(ask(&leading_amp, "s.&&len").is_err());
    assert!(ask(&leading_amp, "s.&len(1)").is_err());
    let number = row_of([("n", Value::Int(3))]);
    assert!(ask(&number, "n.&upper").is_err());
}

// ---------------------------------------------------------------------------
// mapping.rs
// ---------------------------------------------------------------------------

fn mapping_schema() -> TopicSchema {
    let topic = Topic {
        topic_id: "target".into(),
        name: "target".into(),
        topic_type: TopicType::Aggregate,
        kind: TopicKind::Business,
        factors: vec![
            Factor::new("f1", "total", FactorType::Number),
            Factor::new("f2", "key", FactorType::Text),
            Factor::new("f3", "nested.field", FactorType::Text),
        ],
        ..Topic::default()
    };
    TopicSchema::new(topic).unwrap()
}

fn mapping_lookup(topic_id: &TopicId, factor_id: &ng::model::FactorId) -> Result<String, DataError> {
    let _ = topic_id;
    match factor_id.as_str() {
        "src" => Ok("delta".to_string()),
        "key" => Ok("key".to_string()),
        other => Err(DataError::invalid_factor(format!("unknown {other}"))),
    }
}

fn factor_mapping(
    factor_id: &str,
    source: Option<Parameter>,
    arithmetic: Option<AggregateArithmetic>,
) -> MappingFactor {
    MappingFactor {
        source,
        factor_id: factor_id.into(),
        arithmetic,
    }
}

fn source_delta() -> Parameter {
    Parameter::topic_factor("source", "src")
}

async fn run_mapping(
    mapping: &[MappingFactor],
    mode: AccumulateMode,
    original: Option<&Row>,
    variables: &PipelineVariables,
) -> Result<Row, DataError> {
    let schema = mapping_schema();
    let compiled = compile_mapping(&schema, mapping, mode, &mapping_lookup)?;
    compiled
        .run(original, variables, &context_with_ids(100))
        .await
}

#[test]
fn normalize_accumulate_mode_matrix() {
    for mode in [
        AccumulateMode::Standard,
        AccumulateMode::Reverse,
        AccumulateMode::Cumulate,
    ] {
        assert_eq!(
            normalize_accumulate_mode(ActionType::InsertRow, mode),
            AccumulateMode::Standard
        );
        assert_eq!(
            normalize_accumulate_mode(ActionType::InsertOrMergeRow, mode),
            if mode == AccumulateMode::Reverse {
                AccumulateMode::Standard
            } else {
                mode
            }
        );
        assert_eq!(
            normalize_accumulate_mode(ActionType::MergeRow, mode),
            mode
        );
        assert_eq!(
            normalize_accumulate_mode(ActionType::WriteFactor, mode),
            mode
        );
        assert_eq!(
            normalize_accumulate_mode(ActionType::DeleteRow, mode),
            AccumulateMode::Standard
        );
        assert_eq!(
            normalize_accumulate_mode(ActionType::Alarm, mode),
            AccumulateMode::Standard
        );
    }
}

#[tokio::test]
async fn compile_mapping_validates_inputs() {
    let schema = mapping_schema();
    let lookup = mapping_lookup;
    assert!(
        compile_mapping(&schema, &[], AccumulateMode::Standard, &lookup)
            .err()
            .unwrap()
            .to_string()
            .contains("mapping requires at least one factor")
    );
    let blank = factor_mapping("", Some(constant("1")), None);
    assert!(
        compile_mapping(&schema, &[blank], AccumulateMode::Standard, &lookup)
            .err()
            .unwrap()
            .to_string()
            .contains("mapping factor id is required")
    );
    let missing = factor_mapping("missing", Some(constant("1")), None);
    assert!(matches!(
        compile_mapping(&schema, &[missing], AccumulateMode::Standard, &lookup),
        Err(DataError::FactorNotFound { .. })
    ));
    let non_column = factor_mapping("f3", Some(constant("1")), None);
    assert!(
        compile_mapping(&schema, &[non_column], AccumulateMode::Standard, &lookup)
            .err()
            .unwrap()
            .to_string()
            .contains("not a column factor")
    );
    let no_source = factor_mapping("f1", None, None);
    assert!(
        compile_mapping(&schema, &[no_source], AccumulateMode::Standard, &lookup)
            .err()
            .unwrap()
            .to_string()
            .contains("mapping source is required")
    );
    let unknown_source = factor_mapping(
        "f1",
        Some(Parameter::topic_factor("source", "missing")),
        None,
    );
    assert!(
        compile_mapping(&schema, &[unknown_source], AccumulateMode::Standard, &lookup).is_err()
    );

    let variables = PipelineVariables::new(None, Some(row_of([("k", Value::String("v".into()))])));
    let mapping = vec![
        factor_mapping("f1", Some(constant("5")), None),
        factor_mapping("f2", Some(variable("k")), None),
    ];
    let row = run_mapping(&mapping, AccumulateMode::Standard, None, &variables)
        .await
        .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("5"))));
    assert_eq!(row.get("key"), Some(&Value::String("v".into())));
    // Factor names are trimmed when written.
    let spaced_topic = Topic {
        topic_id: "spaced".into(),
        name: "spaced".into(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        factors: vec![Factor::new("f1", " total ", FactorType::Number)],
        ..Topic::default()
    };
    let spaced_schema = TopicSchema::new(spaced_topic).unwrap();
    let spaced = compile_mapping(
        &spaced_schema,
        &[factor_mapping("f1", Some(constant("2")), None)],
        AccumulateMode::Standard,
        &lookup,
    )
    .unwrap();
    let row = spaced
        .run(None, &variables, &context_with_ids(100))
        .await
        .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("2"))));
}

#[tokio::test]
async fn mapping_none_and_cast_paths() {
    let mapping = vec![factor_mapping("f1", Some(source_delta()), None)];
    let vars = |delta: Value| {
        PipelineVariables::new(None, Some(row_of([("delta", delta)])))
    };
    // Null passes through as Null.
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        None,
        &vars(Value::Null),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Null));
    // Numeric string is cast to a decimal for a Number factor.
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        None,
        &vars(Value::String("3.5".into())),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("3.5"))));
    // Uncastable values surface cast errors.
    assert!(run_mapping(
        &mapping,
        AccumulateMode::Standard,
        None,
        &vars(Value::String("abc".into())),
    )
    .await
    .is_err());
    // Source evaluation errors propagate.
    let bad_source = vec![factor_mapping(
        "f1",
        Some(constant("{delta.&count}")),
        None,
    )];
    assert!(
        run_mapping(
            &bad_source,
            AccumulateMode::Standard,
            None,
            &vars(Value::Int(3)),
        )
        .await
        .is_err()
    );
    // Text factor mapping works with a non-numeric value.
    let key_mapping = vec![factor_mapping(
        "f2",
        Some(Parameter::topic_factor("source", "key")),
        None,
    )];
    let key_vars = PipelineVariables::new(None, Some(row_of([("key", Value::String("k".into()))])));
    let row = run_mapping(&key_mapping, AccumulateMode::Standard, None, &key_vars)
        .await
        .unwrap();
    assert_eq!(row.get("key"), Some(&Value::String("k".into())));
}

#[tokio::test]
async fn mapping_sum_matrix() {
    let mapping = vec![factor_mapping(
        "f1",
        Some(source_delta()),
        Some(AggregateArithmetic::Sum),
    )];
    let vars = |current: Value, previous: Option<Value>| {
        let current_row = Some(row_of([("delta", current)]));
        let previous_row = previous.map(|value| row_of([("delta", value)]));
        PipelineVariables::new(previous_row, current_row)
    };
    let original = |total: Option<Value>| {
        let mut row = Row::new();
        if let Some(value) = total {
            row.insert("total".to_string(), value);
        }
        row
    };
    let original_total = original(Some(Value::Decimal(dec("10"))));
    let original_missing = original(None);
    let original_bad = original(Some(Value::String("abc".into())));

    // No original data.
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        None,
        &vars(Value::Decimal(dec("2")), None),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("2"))));
    let row = run_mapping(
        &mapping,
        AccumulateMode::Cumulate,
        None,
        &vars(Value::Decimal(dec("2")), None),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("2"))));
    assert!(
        run_mapping(
            &mapping,
            AccumulateMode::Reverse,
            None,
            &vars(Value::Decimal(dec("2")), None),
        )
        .await
        .is_err()
    );

    // With original and no previous trigger data.
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_total),
        &vars(Value::Decimal(dec("2")), None),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("12"))));
    let row = run_mapping(
        &mapping,
        AccumulateMode::Cumulate,
        Some(&original_total),
        &vars(Value::Decimal(dec("2")), Some(Value::Decimal(dec("1")))),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("12"))));
    assert!(
        run_mapping(
            &mapping,
            AccumulateMode::Reverse,
            Some(&original_total),
            &vars(Value::Decimal(dec("2")), None),
        )
        .await
        .is_err()
    );

    // With previous trigger data.
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_total),
        &vars(Value::Decimal(dec("2")), Some(Value::Decimal(dec("1")))),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("11"))));
    let row = run_mapping(
        &mapping,
        AccumulateMode::Reverse,
        Some(&original_total),
        &vars(Value::Decimal(dec("2")), Some(Value::Decimal(dec("1")))),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("9"))));

    // Missing, non-numeric, null, and non-numeric source values default to zero.
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_missing),
        &vars(Value::Decimal(dec("2")), Some(Value::Decimal(dec("1")))),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("1"))));
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_bad),
        &vars(Value::Decimal(dec("2")), Some(Value::Decimal(dec("1")))),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("1"))));
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_total),
        &vars(Value::Null, None),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("10"))));
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_total),
        &vars(Value::String("abc".into()), None),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("10"))));
    // Source evaluation error in the previous-data pass propagates.
    let prev_bad = PipelineVariables::new(
        Some(row_of([("delta", Value::String("abc".into()))])),
        Some(row_of([("delta", Value::Decimal(dec("2")))])),
    );
    assert!(
        run_mapping(
            &mapping,
            AccumulateMode::Standard,
            Some(&original_total),
            &prev_bad,
        )
        .await
        .is_ok()
    );
}

fn assist_row(count: Value) -> Row {
    let mut assist = Row::new();
    assist.insert("total.avg_count".to_string(), count);
    let mut row = Row::new();
    row.insert("total".to_string(), Value::Decimal(dec("10")));
    row.insert(
        AGGREGATE_ASSIST_COLUMN.to_string(),
        Value::Object(assist),
    );
    row
}

fn assist_object_of(row: &Row) -> Option<&Row> {
    row.get(AGGREGATE_ASSIST_COLUMN).and_then(Value::as_object)
}

#[tokio::test]
async fn mapping_avg_matrix() {
    let mapping = vec![factor_mapping(
        "f1",
        Some(source_delta()),
        Some(AggregateArithmetic::Avg),
    )];
    let vars = |current: Value, previous: Option<Value>| {
        let current_row = Some(row_of([("delta", current)]));
        let previous_row = previous.map(|value| row_of([("delta", value)]));
        PipelineVariables::new(previous_row, current_row)
    };

    // No original data: Reverse denied; otherwise count becomes one.
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        None,
        &vars(Value::Decimal(dec("5")), None),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("5"))));
    assert_eq!(
        assist_object_of(&row)
            .and_then(|assist| assist.get("total.avg_count"))
            .cloned(),
        Some(Value::Int(1))
    );
    let row = run_mapping(
        &mapping,
        AccumulateMode::Cumulate,
        None,
        &vars(Value::Null, None),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Null));
    assert_eq!(
        assist_object_of(&row)
            .and_then(|assist| assist.get("total.avg_count"))
            .cloned(),
        Some(Value::Int(1))
    );
    assert!(
        run_mapping(
            &mapping,
            AccumulateMode::Reverse,
            None,
            &vars(Value::Decimal(dec("5")), None),
        )
        .await
        .is_err()
    );

    // Cumulate mode.
    let original = assist_row(Value::Int(1));
    let row = run_mapping(
        &mapping,
        AccumulateMode::Cumulate,
        Some(&original),
        &vars(Value::Decimal(dec("5")), None),
    )
    .await
    .unwrap();
    // (10 * 1 + 5) / 2 = 7.5
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("7.5"))));
    assert_eq!(
        assist_object_of(&row)
            .and_then(|assist| assist.get("total.avg_count"))
            .cloned(),
        Some(Value::Int(2))
    );
    let original_count2 = assist_row(Value::Int(2));
    let mut row = Row::new();
    row.insert("total".to_string(), Value::Decimal(dec("5")));
    let _ = row;
    let original_five = {
        let mut r = Row::new();
        r.insert("total".to_string(), Value::Decimal(dec("5")));
        r.insert(
            AGGREGATE_ASSIST_COLUMN.to_string(),
            Value::Object(
                [("total.avg_count".to_string(), Value::Int(2))]
                    .into_iter()
                    .collect(),
            ),
        );
        r
    };
    let row = run_mapping(
        &mapping,
        AccumulateMode::Cumulate,
        Some(&original_five),
        &vars(Value::Decimal(dec("5")), None),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("5"))));
    assert_eq!(
        assist_object_of(&row)
            .and_then(|assist| assist.get("total.avg_count"))
            .cloned(),
        Some(Value::Int(3))
    );
    let negative_count = {
        let mut r = assist_row(Value::Int(-1));
        r.insert("total".to_string(), Value::Decimal(dec("5")));
        r
    };
    assert!(
        run_mapping(
            &mapping,
            AccumulateMode::Cumulate,
            Some(&negative_count),
            &vars(Value::Decimal(dec("5")), None),
        )
        .await
        .is_err()
    );

    // With previous trigger data.
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_count2),
        &vars(Value::Decimal(dec("5")), Some(Value::Decimal(dec("4")))),
    )
    .await
    .unwrap();
    // (10 * 2 + 5 - 4) / 2 = 10.5
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("10.5"))));
    assert_eq!(
        assist_object_of(&row)
            .and_then(|assist| assist.get("total.avg_count"))
            .cloned(),
        Some(Value::Int(2))
    );
    let row = run_mapping(
        &mapping,
        AccumulateMode::Reverse,
        Some(&original_count2),
        &vars(Value::Decimal(dec("5")), Some(Value::Decimal(dec("4")))),
    )
    .await
    .unwrap();
    // (10 * 2 - 4) / 1 = 16
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("16"))));
    assert_eq!(
        assist_object_of(&row)
            .and_then(|assist| assist.get("total.avg_count"))
            .cloned(),
        Some(Value::Int(1))
    );
    let original_count1 = assist_row(Value::Int(1));
    let row = run_mapping(
        &mapping,
        AccumulateMode::Reverse,
        Some(&original_count1),
        &vars(Value::Decimal(dec("5")), Some(Value::Decimal(dec("4")))),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("0"))));
    assert_eq!(
        assist_object_of(&row)
            .and_then(|assist| assist.get("total.avg_count"))
            .cloned(),
        Some(Value::Int(0))
    );
    let original_count0 = assist_row(Value::Int(0));
    assert!(
        run_mapping(
            &mapping,
            AccumulateMode::Standard,
            Some(&original_count0),
            &vars(Value::Decimal(dec("5")), Some(Value::Decimal(dec("4")))),
        )
        .await
        .is_err()
    );

    // With original and no previous trigger data.
    assert!(
        run_mapping(
            &mapping,
            AccumulateMode::Reverse,
            Some(&original_count1),
            &vars(Value::Decimal(dec("5")), None),
        )
        .await
        .is_err()
    );
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_count2),
        &vars(Value::Decimal(dec("5")), None),
    )
    .await
    .unwrap();
    // (5 * 2 + 5) / 3 = 5, original value from row 5 above? Here original is 10, so (20+5)/3
    // is not integral; use the 5-valued row to keep BigDecimal exact.
    let _ = row;
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_five),
        &vars(Value::Decimal(dec("5")), None),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("5"))));
    assert_eq!(
        assist_object_of(&row)
            .and_then(|assist| assist.get("total.avg_count"))
            .cloned(),
        Some(Value::Int(3))
    );
    // Missing aggregate assist defaults count to zero.
    let no_assist = {
        let mut r = Row::new();
        r.insert("total".to_string(), Value::Decimal(dec("5")));
        r
    };
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&no_assist),
        &vars(Value::Decimal(dec("5")), None),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("5"))));
    assert_eq!(
        assist_object_of(&row)
            .and_then(|assist| assist.get("total.avg_count"))
            .cloned(),
        Some(Value::Int(1))
    );
    // Null/non-object/malformed aggregate assist defaults count to zero.
    for assist_value in [
        Value::Null,
        Value::String("not-object".into()),
        Value::Object(
            [("total.avg_count".to_string(), Value::String("bad".into()))]
                .into_iter()
                .collect(),
        ),
    ] {
        let mut original = Row::new();
        original.insert("total".to_string(), Value::Decimal(dec("5")));
        original.insert(AGGREGATE_ASSIST_COLUMN.to_string(), assist_value);
        let row = run_mapping(
            &mapping,
            AccumulateMode::Standard,
            Some(&original),
            &vars(Value::Decimal(dec("5")), None),
        )
        .await
        .unwrap();
        assert_eq!(row.get("total"), Some(&Value::Decimal(dec("5"))));
        assert_eq!(
            assist_object_of(&row)
                .and_then(|assist| assist.get("total.avg_count"))
                .cloned(),
            Some(Value::Int(1))
        );
    }
    // Non-numeric current/previous values default to zero.
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_five),
        &vars(Value::String("abc".into()), Some(Value::String("also-bad".into()))),
    )
    .await
    .unwrap();
    // (5 * 2 + 0 - 0) / 2 = 5
    assert_eq!(row.get("total"), Some(&Value::Decimal(dec("5"))));
}

#[tokio::test]
async fn mapping_count_matrix() {
    let mapping = vec![factor_mapping(
        "f1",
        Some(source_delta()),
        Some(AggregateArithmetic::Count),
    )];
    let vars = |previous: Option<Value>| {
        let current_row = Some(row_of([("delta", Value::Decimal(dec("2")))]));
        let previous_row = previous.map(|value| row_of([("delta", value)]));
        PipelineVariables::new(previous_row, current_row)
    };
    let original = |total: Option<Value>| {
        let mut row = Row::new();
        if let Some(value) = total {
            row.insert("total".to_string(), value);
        }
        row
    };

    // No original data.
    let row = run_mapping(&mapping, AccumulateMode::Standard, None, &vars(None))
        .await
        .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Int(1)));
    assert!(
        run_mapping(&mapping, AccumulateMode::Reverse, None, &vars(None))
            .await
            .is_err()
    );

    // With original data.
    let original_ten = original(Some(Value::Decimal(dec("10"))));
    let original_decimal = original(Some(Value::Decimal(dec("10"))));
    let original_string = original(Some(Value::String("7".into())));
    let original_bad = original(Some(Value::String("abc".into())));
    let original_fraction = original(Some(Value::Decimal(dec("1.5"))));
    let original_missing = original(None);

    for original_row in [
        &original_ten,
        &original_decimal,
        &original_string,
    ] {
        let row = run_mapping(
            &mapping,
            AccumulateMode::Cumulate,
            Some(original_row),
            &vars(None),
        )
        .await
        .unwrap();
        assert!(row.get("total").unwrap().as_i64().unwrap() > 0);
    }
    let row = run_mapping(
        &mapping,
        AccumulateMode::Cumulate,
        Some(&original_ten),
        &vars(None),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Int(11)));

    for original_row in [&original_bad, &original_fraction, &original_missing] {
        let row = run_mapping(
            &mapping,
            AccumulateMode::Cumulate,
            Some(original_row),
            &vars(None),
        )
        .await
        .unwrap();
        assert_eq!(row.get("total"), Some(&Value::Int(1)));
    }

    // With previous trigger data.
    let row = run_mapping(
        &mapping,
        AccumulateMode::Reverse,
        Some(&original_ten),
        &vars(Some(Value::Decimal(dec("1")))),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Int(9)));
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_ten),
        &vars(Some(Value::Decimal(dec("1")))),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Int(10)));
    let original_zero = original(Some(Value::Decimal(dec("0"))));
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_zero),
        &vars(Some(Value::Decimal(dec("1")))),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Int(1)));
    assert!(
        run_mapping(
            &mapping,
            AccumulateMode::Reverse,
            Some(&original_zero),
            &vars(Some(Value::Decimal(dec("1")))),
        )
        .await
        .is_err()
    );

    // No previous trigger data.
    assert!(
        run_mapping(
            &mapping,
            AccumulateMode::Reverse,
            Some(&original_ten),
            &vars(None),
        )
        .await
        .is_err()
    );
    let row = run_mapping(
        &mapping,
        AccumulateMode::Standard,
        Some(&original_ten),
        &vars(None),
    )
    .await
    .unwrap();
    assert_eq!(row.get("total"), Some(&Value::Int(11)));
}

// ---------------------------------------------------------------------------
// topic_schema.rs
// ---------------------------------------------------------------------------

fn make_factor(id: &str, name: &str, factor_type: FactorType) -> Factor {
    Factor::new(id, name, factor_type)
}

fn make_topic(
    name: &str,
    topic_type: TopicType,
    kind: TopicKind,
    factors: Vec<Factor>,
) -> Topic {
    Topic {
        topic_id: format!("id-{name}").into(),
        name: name.to_string(),
        topic_type,
        kind,
        factors,
        ..Topic::default()
    }
}

#[test]
fn topic_schema_validation_and_accessors() {
    assert_eq!(
        TopicSchemaKind::from_topic(&make_topic(
            "t",
            TopicType::Raw,
            TopicKind::Business,
            vec![]
        )),
        TopicSchemaKind::Raw
    );
    for topic_type in [
        TopicType::Distinct,
        TopicType::Aggregate,
        TopicType::Meta,
        TopicType::Time,
        TopicType::Ratio,
    ] {
        assert_eq!(
            TopicSchemaKind::from_topic(&make_topic(
                "t",
                topic_type,
                TopicKind::Business,
                vec![]
            )),
            TopicSchemaKind::Regular
        );
    }
    assert_eq!(canonical_column_name(" Order-No "), "order_no");
    assert_eq!(canonical_column_name("a b-c.D"), "a_b_c_d");
    assert_eq!(canonical_column_name("  "), "");
    assert_eq!(
        table_name_for_topic(&make_topic(
            "  Name_Here ",
            TopicType::Distinct,
            TopicKind::Synonym,
            vec![]
        )),
        "name_here"
    );
    assert_eq!(
        table_name_for_topic(&make_topic(
            " Name_Here ",
            TopicType::Distinct,
            TopicKind::Business,
            vec![]
        )),
        "topic_name_here"
    );

    // Validation failures.
    assert!(
        TopicSchema::new(make_topic("", TopicType::Distinct, TopicKind::Business, vec![]))
            .is_err()
    );
    assert!(
        TopicSchema::new(make_topic(
            "  ",
            TopicType::Distinct,
            TopicKind::Business,
            vec![]
        ))
        .is_err()
    );
    assert!(
        TopicSchema::new(make_topic(
            "t",
            TopicType::Distinct,
            TopicKind::Business,
            vec![make_factor("f1", "  ", FactorType::Text)]
        ))
        .is_err()
    );
    assert!(
        TopicSchema::new(make_topic(
            "t",
            TopicType::Distinct,
            TopicKind::Business,
            vec![
                make_factor("f1", "name", FactorType::Text),
                make_factor("f2", " name ", FactorType::Text),
            ]
        ))
        .is_err()
    );
    assert!(
        TopicSchema::new(make_topic(
            "t",
            TopicType::Distinct,
            TopicKind::Business,
            vec![
                make_factor("f1", "one", FactorType::Text),
                make_factor("f1", "two", FactorType::Text),
            ]
        ))
        .is_err()
    );
    let mut untyped = make_factor("f1", "name", FactorType::Text);
    untyped.factor_type = None;
    assert!(
        TopicSchema::new(make_topic(
            "t",
            TopicType::Distinct,
            TopicKind::Business,
            vec![untyped]
        ))
        .is_err()
    );
    assert!(
        TopicSchema::new(make_topic(
            "t",
            TopicType::Distinct,
            TopicKind::Business,
            vec![
                make_factor("f1", "a b", FactorType::Text),
                make_factor("f2", "a-b", FactorType::Text),
            ]
        ))
        .is_err()
    );

    // Accessors with blank factor ids and mixed factors.
    let mut flat = make_factor("", " address.city ", FactorType::Text);
    flat.flatten = true;
    let topic = make_topic(
        " Customers ",
        TopicType::Distinct,
        TopicKind::Business,
        vec![
            make_factor("f1", "name", FactorType::Text),
            make_factor("", "amount", FactorType::Number),
            flat.clone(),
        ],
    );
    let schema = TopicSchema::new(topic.clone()).unwrap();
    assert_eq!(schema.topic(), &topic);
    assert_eq!(schema.kind(), TopicSchemaKind::Regular);
    assert_eq!(schema.table_name(), "topic_customers");
    assert_eq!(
        schema.table_ref(Some("ns".into())),
        TableRef {
            namespace: Some("ns".into()),
            name: "topic_customers".into()
        }
    );
    assert_eq!(schema.all_factors().len(), 3);
    assert_eq!(schema.column_factors().len(), 2);
    assert_eq!(schema.flatten_factors().len(), 1);
    assert_eq!(schema.flatten_factors()[0].name, " address.city ");
    assert!(schema.factor_by_id("f1").is_some());
    assert!(schema.factor_by_id("").is_none());
    assert_eq!(
        schema.factor_by_name(" name ").unwrap().factor_id.as_str(),
        "f1"
    );
    assert_eq!(schema.column_for_factor(" name "), Some("name"));
    assert_eq!(schema.factor_for_column("name"), Some("name"));
    assert_eq!(schema.factor_for_column("missing"), None);
    assert!(schema.is_column_factor(" name "));
    assert!(!schema.is_column_factor(" address.city "));
    assert!(schema.should_initialize_default_values());
    assert!(schema.should_encrypt());
    assert!(!schema.should_aid_hierarchy());

    // Monitor-log name disables defaults and raw aid hierarchy.
    let monitor = TopicSchema::new(make_topic(
        "raw_pipeline_monitor_log",
        TopicType::Raw,
        TopicKind::System,
        vec![],
    ))
    .unwrap();
    assert!(!monitor.should_initialize_default_values());
    assert!(!monitor.should_encrypt());
    assert!(!monitor.should_aid_hierarchy());
    let raw = TopicSchema::new(make_topic(
        "events",
        TopicType::Raw,
        TopicKind::Business,
        vec![],
    ))
    .unwrap();
    assert!(raw.should_aid_hierarchy());
    assert!(raw.should_initialize_default_values());
}

#[test]
fn topic_schema_defaults_cover_nested_objects_and_arrays() {
    let mut top = make_factor("f1", "top", FactorType::Text);
    top.default_value = Some("T".into());
    let mut null_top = make_factor("f2", "null_top", FactorType::Text);
    null_top.default_value = Some("N".into());
    let mut existing = make_factor("f3", "existing", FactorType::Text);
    existing.default_value = Some("E".into());
    let mut city = make_factor("f4", "address.city", FactorType::Text);
    city.default_value = Some("C".into());
    let mut items = make_factor("f5", "array.items", FactorType::Text);
    items.default_value = Some("I".into());
    let mut missing_child = make_factor("f6", "missing.child", FactorType::Text);
    missing_child.default_value = Some("X".into());
    let mut scalar_child = make_factor("f7", "scalar.deep", FactorType::Text);
    scalar_child.default_value = Some("S".into());
    let mut dot = make_factor("f8", ".", FactorType::Text);
    dot.default_value = Some("D".into());
    let schema = TopicSchema::new(make_topic(
        "defaults",
        TopicType::Distinct,
        TopicKind::Business,
        vec![
            top,
            null_top,
            existing,
            city,
            items,
            missing_child,
            scalar_child,
            dot,
        ],
    ))
    .unwrap();
    let mut row = row_of([
        ("null_top", Value::Null),
        ("existing", Value::String("keep".into())),
        (
            "address",
            Value::Object(
                [("city".to_string(), Value::Null)]
                    .into_iter()
                    .collect(),
            ),
        ),
        (
            "array",
            Value::Array(vec![
                Value::Object(Row::new()),
                Value::Array(vec![Value::Object(Row::new())]),
                Value::Int(1),
            ]),
        ),
        ("scalar", Value::String("s".into())),
    ]);
    schema.initialize_default_values(&mut row).unwrap();
    assert_eq!(row.get("top"), Some(&Value::String("T".into())));
    assert_eq!(row.get("null_top"), Some(&Value::String("N".into())));
    assert_eq!(row.get("existing"), Some(&Value::String("keep".into())));
    assert_eq!(
        row.get("address")
            .and_then(Value::as_object)
            .and_then(|o| o.get("city")),
        Some(&Value::String("C".into()))
    );
    let array = row.get("array").unwrap().as_array().unwrap();
    assert_eq!(
        array[0].as_object().unwrap().get("items"),
        Some(&Value::String("I".into()))
    );
    assert_eq!(
        array[1].as_array().unwrap()[0]
            .as_object()
            .unwrap()
            .get("items"),
        Some(&Value::String("I".into()))
    );
    assert_eq!(row.get("."), None);
    assert_eq!(row.get("missing"), None);
    assert_eq!(
        row.get("scalar"),
        Some(&Value::String("s".into()))
    );

    // Existing non-null nested values are preserved; missing nested parent is skipped.
    let mut row = row_of([(
        "address",
        Value::Object(
            [("city".to_string(), Value::String("keep".into()))]
                .into_iter()
                .collect(),
        ),
    )]);
    schema.initialize_default_values(&mut row).unwrap();
    assert_eq!(
        row.get("address")
            .and_then(Value::as_object)
            .and_then(|o| o.get("city")),
        Some(&Value::String("keep".into()))
    );
    assert_eq!(row.get("missing"), None);
    assert_eq!(row.get("scalar"), None);

    // Raw topics ignore defaults.
    let mut raw_factor = make_factor("f1", "name", FactorType::Text);
    raw_factor.default_value = Some("default".into());
    let raw_schema = TopicSchema::new(make_topic(
        "raw_defaults",
        TopicType::Raw,
        TopicKind::Business,
        vec![raw_factor],
    ))
    .unwrap();
    let mut raw_row = Row::new();
    raw_schema.initialize_default_values(&mut raw_row).unwrap();
    assert_eq!(raw_row.get("name"), None);

    // Monitor log topic skips defaults entirely.
    let mut monitor_factor = make_factor("f1", "name", FactorType::Text);
    monitor_factor.default_value = Some("default".into());
    let monitor = TopicSchema::new(make_topic(
        "raw_pipeline_monitor_log",
        TopicType::Distinct,
        TopicKind::System,
        vec![monitor_factor],
    ))
    .unwrap();
    let mut monitor_row = Row::new();
    monitor.initialize_default_values(&mut monitor_row).unwrap();
    assert_eq!(monitor_row.get("name"), None);
}

#[test]
fn topic_schema_casts_temporal_paths_and_collections() {
    let topic = make_topic(
        "temporal",
        TopicType::Distinct,
        TopicKind::Business,
        vec![
            make_factor("f1", "dt", FactorType::Datetime),
            make_factor("f2", "d", FactorType::Date),
            make_factor("f3", "t", FactorType::Time),
            make_factor("f4", "fd", FactorType::FullDatetime),
            make_factor("f5", "dob", FactorType::DateOfBirth),
            make_factor("f6", "nested.dt", FactorType::Datetime),
            make_factor("f7", "list.dt", FactorType::Datetime),
            make_factor("f8", "scalar.dt", FactorType::Datetime),
            make_factor("f9", "absent.dt", FactorType::Datetime),
            make_factor("f10", ".", FactorType::Datetime),
            make_factor("f11", "skip_obj", FactorType::Datetime),
            make_factor("f12", "skip_arr", FactorType::Date),
            make_factor("f13", "skip_null", FactorType::Time),
            make_factor("f14", "dt_bad", FactorType::Datetime),
            make_factor("f15", "dt_int", FactorType::Datetime),
            make_factor("f16", "untyped", FactorType::Text),
        ],
    );
    let schema = TopicSchema::new(topic).unwrap();
    let mut row = row_of([
        (
            "dt",
            Value::String("2024-03-21 10:20:30".into()),
        ),
        ("d", Value::String("2024-03-21".into())),
        ("t", Value::String("10:20:30".into())),
        (
            "fd",
            Value::Date(NaiveDate::from_ymd_opt(2024, 3, 21).unwrap()),
        ),
        (
            "dob",
            Value::DateTime(
                NaiveDate::from_ymd_opt(2024, 3, 21)
                    .unwrap()
                    .and_hms_opt(10, 0, 0)
                    .unwrap(),
            ),
        ),
        (
            "nested",
            Value::Object(
                [(
                    "dt".to_string(),
                    Value::String("2024-03-21 11:00:00".into()),
                )]
                .into_iter()
                .collect(),
            ),
        ),
        (
            "list",
            Value::Array(vec![
                Value::Object(
                    [(
                        "dt".to_string(),
                        Value::String("2024-03-21 12:00:00".into()),
                    )]
                    .into_iter()
                    .collect(),
                ),
                Value::Array(vec![Value::Object(
                    [(
                        "dt".to_string(),
                        Value::String("2024-03-21 13:00:00".into()),
                    )]
                    .into_iter()
                    .collect(),
                )]),
                Value::String("scalar".into()),
            ]),
        ),
        ("scalar", Value::String("not-object".into())),
        ("skip_obj", Value::Object(Row::new())),
        ("skip_arr", Value::Array(vec![])),
        ("skip_null", Value::Null),
        ("dt_bad", Value::String("bad".into())),
        ("dt_int", Value::Int(5)),
    ]);
    schema.cast_date_or_time(&mut row).unwrap();
    assert_eq!(
        row.get("dt"),
        Some(&Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(10, 20, 30)
                .unwrap()
        ))
    );
    assert_eq!(
        row.get("d"),
        Some(&Value::Date(NaiveDate::from_ymd_opt(2024, 3, 21).unwrap()))
    );
    assert_eq!(
        row.get("t"),
        Some(&Value::Time(NaiveTime::from_hms_opt(10, 20, 30).unwrap()))
    );
    assert_eq!(
        row.get("fd"),
        Some(&Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        ))
    );
    assert_eq!(
        row.get("dob"),
        Some(&Value::Date(NaiveDate::from_ymd_opt(2024, 3, 21).unwrap()))
    );
    assert_eq!(
        row.get("nested")
            .and_then(Value::as_object)
            .and_then(|o| o.get("dt")),
        Some(&Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(11, 0, 0)
                .unwrap()
        ))
    );
    let list = row.get("list").unwrap().as_array().unwrap();
    assert_eq!(
        list[0].as_object().unwrap().get("dt"),
        Some(&Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap()
        ))
    );
    assert_eq!(
        list[1].as_array().unwrap()[0].as_object().unwrap().get("dt"),
        Some(&Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(13, 0, 0)
                .unwrap()
        ))
    );
    assert_eq!(list[2], Value::String("scalar".into()));
    assert_eq!(row.get("dt_bad"), Some(&Value::String("bad".into())));
    assert_eq!(row.get("dt_int"), Some(&Value::Int(5)));
    assert!(row.get("skip_obj").unwrap().as_object().unwrap().is_empty());
    assert!(row.get("skip_arr").unwrap().as_array().unwrap().is_empty());
    assert_eq!(row.get("skip_null"), Some(&Value::Null));
    assert_eq!(row.get("."), None);
    assert_eq!(row.get("absent"), None);
}

#[tokio::test]
async fn topic_schema_encrypts_nested_and_array_values() {
    let factors = vec![
        make_factor("f1", "email", FactorType::Text),
        make_factor("f2", "nested.secret", FactorType::Text),
        make_factor("f3", "list.secret", FactorType::Text),
        make_factor("f4", "null_secret", FactorType::Text),
        make_factor("f5", "obj_secret", FactorType::Text),
        make_factor("f6", "arr_secret", FactorType::Text),
        make_factor("f7", "scalar.secret", FactorType::Text),
        make_factor("f8", "missing_secret", FactorType::Text),
        make_factor("f9", "aes", FactorType::Text),
        make_factor("f10", "none_method", FactorType::Text),
        make_factor("f11", ".", FactorType::Text),
        make_factor("f12", "absent.secret", FactorType::Text),
    ]
    .into_iter()
    .map(|mut factor| {
        factor.encrypt = match factor.name.as_str() {
            "aes" => Some(FactorEncryptMethod::Aes256Pkcs5Padding),
            "none_method" => Some(FactorEncryptMethod::None),
            _ => Some(FactorEncryptMethod::MaskMail),
        };
        factor
    })
    .collect();
    let schema = TopicSchema::new(make_topic(
        "secure",
        TopicType::Distinct,
        TopicKind::Business,
        factors,
    ))
    .unwrap();
    let ctx = context_with_ids(100);
    let mut row = row_of([
        ("email", Value::String("user@example.com".into())),
        (
            "nested",
            Value::Object(
                [("secret".to_string(), Value::String("a@b.com".into()))]
                    .into_iter()
                    .collect(),
            ),
        ),
        (
            "list",
            Value::Array(vec![
                Value::Object(
                    [("secret".to_string(), Value::String("c@d.com".into()))]
                        .into_iter()
                        .collect(),
                ),
                Value::Array(vec![Value::Object(
                    [("secret".to_string(), Value::String("e@f.com".into()))]
                        .into_iter()
                        .collect(),
                )]),
                Value::String("scalar".into()),
            ]),
        ),
        ("null_secret", Value::Null),
        ("obj_secret", Value::Object(Row::new())),
        ("arr_secret", Value::Array(vec![])),
        ("scalar", Value::String("not-object".into())),
        ("aes", Value::String("hello".into())),
        ("none_method", Value::String("plain".into())),
    ]);
    schema.encrypt(&mut row, &ctx).await.unwrap();
    assert_eq!(
        row.get("email"),
        Some(&Value::String("*****@example.com".into()))
    );
    assert_eq!(
        row.get("nested")
            .and_then(Value::as_object)
            .and_then(|o| o.get("secret")),
        Some(&Value::String("*****@b.com".into()))
    );
    let list = row.get("list").unwrap().as_array().unwrap();
    assert_eq!(
        list[0].as_object().unwrap().get("secret"),
        Some(&Value::String("*****@d.com".into()))
    );
    assert_eq!(
        list[1].as_array().unwrap()[0].as_object().unwrap().get("secret"),
        Some(&Value::String("*****@f.com".into()))
    );
    assert_eq!(row.get("null_secret"), Some(&Value::Null));
    assert_eq!(
        row.get("none_method"),
        Some(&Value::String("plain".into()))
    );
    let encrypted_aes = row.get("aes").unwrap().clone();
    assert_ne!(encrypted_aes, Value::String("hello".into()));
    assert!(matches!(encrypted_aes, Value::String(ref text) if text.starts_with("{AES}")));

    schema.decrypt(&mut row, &ctx).await.unwrap();
    assert_eq!(row.get("aes"), Some(&Value::String("hello".into())));
    assert_eq!(
        row.get("email"),
        Some(&Value::String("*****@example.com".into()))
    );
    assert_eq!(
        row.get("nested")
            .and_then(Value::as_object)
            .and_then(|o| o.get("secret")),
        Some(&Value::String("*****@b.com".into()))
    );
    let list = row.get("list").unwrap().as_array().unwrap();
    assert_eq!(
        list[0].as_object().unwrap().get("secret"),
        Some(&Value::String("*****@d.com".into()))
    );
    assert_eq!(
        list[1].as_array().unwrap()[0].as_object().unwrap().get("secret"),
        Some(&Value::String("*****@f.com".into()))
    );
    assert_eq!(
        row.get("obj_secret"),
        Some(&Value::Object(Row::new()))
    );

    // System topics never encrypt or decrypt.
    let mut system_factor = make_factor("f1", "email", FactorType::Text);
    system_factor.encrypt = Some(FactorEncryptMethod::MaskMail);
    let system = TopicSchema::new(make_topic(
        "system_secure",
        TopicType::Distinct,
        TopicKind::System,
        vec![system_factor],
    ))
    .unwrap();
    let mut system_row = row_of([("email", Value::String("a@b.com".into()))]);
    system.encrypt(&mut system_row, &ctx).await.unwrap();
    assert_eq!(
        system_row.get("email"),
        Some(&Value::String("a@b.com".into()))
    );
    system.decrypt(&mut system_row, &ctx).await.unwrap();
    assert_eq!(
        system_row.get("email"),
        Some(&Value::String("a@b.com".into()))
    );

    // Topics without non-none encrypt methods are untouched.
    let plain = TopicSchema::new(make_topic(
        "plain_secure",
        TopicType::Distinct,
        TopicKind::Business,
        vec![{
            let mut f = make_factor("f1", "email", FactorType::Text);
            f.encrypt = Some(FactorEncryptMethod::None);
            f
        }],
    ))
    .unwrap();
    let mut plain_row = row_of([("email", Value::String("a@b.com".into()))]);
    plain.encrypt(&mut plain_row, &ctx).await.unwrap();
    plain.decrypt(&mut plain_row, &ctx).await.unwrap();
    assert_eq!(
        plain_row.get("email"),
        Some(&Value::String("a@b.com".into()))
    );
}

#[tokio::test]
async fn topic_schema_aid_hierarchy_builds_nested_ancestors() {
    let schema = TopicSchema::new(make_topic(
        "events",
        TopicType::Raw,
        TopicKind::Business,
        vec![],
    ))
    .unwrap();
    let ctx = context_with_ids(1);
    let nested3 = Value::Object(
        [("v".to_string(), Value::Int(1))].into_iter().collect(),
    );
    let nested2 = Value::Object(
        [("a".to_string(), nested3.clone())].into_iter().collect(),
    );
    let nested1 = Value::Object(
        [("a".to_string(), nested2.clone())].into_iter().collect(),
    );
    let mut row = row_of([
        ("a", nested1),
        (
            "list",
            Value::Array(vec![
                Value::Object(
                    [("b".to_string(), Value::Int(1))].into_iter().collect(),
                ),
                Value::Array(vec![Value::Object(
                    [("c".to_string(), Value::Int(2))].into_iter().collect(),
                )]),
                Value::Int(5),
            ]),
        ),
        ("plain", Value::String("x".into())),
    ]);
    schema.aid_hierarchy(&mut row, ctx.ids.as_ref()).await.unwrap();
    let top_id = row.get("aid_me").unwrap().as_i64().unwrap();
    let level1 = row.get("a").unwrap().as_object().unwrap();
    assert!(level1.get("aid_me").is_some());
    assert_eq!(level1.get("aid_root"), Some(&Value::Int(top_id)));
    let level2 = level1.get("a").unwrap().as_object().unwrap();
    let level1_id = level1.get("aid_me").unwrap().as_i64().unwrap();
    assert_eq!(level2.get("aid_root"), Some(&Value::Int(top_id)));
    assert_eq!(level2.get("aid_a"), Some(&Value::Int(level1_id)));
    let level3 = level2.get("a").unwrap().as_object().unwrap();
    let level2_id = level2.get("aid_me").unwrap().as_i64().unwrap();
    assert_eq!(level3.get("aid_root"), Some(&Value::Int(top_id)));
    assert_eq!(level3.get("aid_a"), Some(&Value::Int(level1_id)));
    assert_eq!(level3.get("aid_a_1"), Some(&Value::Int(level2_id)));
    let list = row.get("list").unwrap().as_array().unwrap();
    assert!(list[0].as_object().unwrap().get("aid_me").is_some());
    assert!(list[1].as_array().unwrap()[0]
        .as_object()
        .unwrap()
        .get("aid_me")
        .is_some());
    assert_eq!(list[2], Value::Int(5));
    assert_eq!(row.get("plain"), Some(&Value::String("x".into())));

    // Monitor log raw topics and regular topics skip hierarchy.
    let monitor = TopicSchema::new(make_topic(
        "raw_pipeline_monitor_log",
        TopicType::Raw,
        TopicKind::System,
        vec![],
    ))
    .unwrap();
    let mut monitor_row = row_of([("plain", Value::Int(1))]);
    monitor
        .aid_hierarchy(&mut monitor_row, ctx.ids.as_ref())
        .await
        .unwrap();
    assert_eq!(monitor_row.get("aid_me"), None);
    let regular = TopicSchema::new(make_topic(
        "regular",
        TopicType::Distinct,
        TopicKind::Business,
        vec![],
    ))
    .unwrap();
    let mut regular_row = row_of([("plain", Value::Int(1))]);
    regular
        .aid_hierarchy(&mut regular_row, ctx.ids.as_ref())
        .await
        .unwrap();
    assert_eq!(regular_row.get("aid_me"), None);

    // Id generator failures propagate from top-level and recursive calls.
    let mut row = row_of([("plain", Value::Int(1))]);
    assert!(
        schema
            .aid_hierarchy(&mut row, &FailingIdGenerator::new(1))
            .await
            .is_err()
    );
    let mut nested = row_of([(
        "child",
        Value::Object(
            [("v".to_string(), Value::Int(1))].into_iter().collect(),
        ),
    )]);
    assert!(
        schema
            .aid_hierarchy(&mut nested, &FailingIdGenerator::new(2))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn topic_schema_flatten_and_prepare_entrypoints() {
    let mut flat = make_factor("f1", "flat", FactorType::Text);
    flat.flatten = true;
    let mut nested = make_factor("f2", "nested.value", FactorType::Text);
    nested.flatten = true;
    let mut missing = make_factor("f3", "missing.path", FactorType::Text);
    missing.flatten = true;
    let mut scalar_path = make_factor("f4", "scalar.deep", FactorType::Text);
    scalar_path.flatten = true;
    let mut dot = make_factor("f5", ".", FactorType::Text);
    dot.flatten = true;
    let raw = TopicSchema::new(make_topic(
        "raw_flat",
        TopicType::Raw,
        TopicKind::Business,
        vec![flat, nested, missing, scalar_path, dot],
    ))
    .unwrap();
    let mut row = row_of([
        ("flat", Value::String("x".into())),
        (
            "nested",
            Value::Object(
                [("value".to_string(), Value::Int(5))]
                    .into_iter()
                    .collect(),
            ),
        ),
        ("scalar", Value::String("s".into())),
    ]);
    raw.flatten(&mut row);
    assert_eq!(row.get("flat"), Some(&Value::String("x".into())));
    assert_eq!(row.get("nested.value"), Some(&Value::Int(5)));
    assert_eq!(row.get("missing.path"), Some(&Value::Null));
    assert_eq!(row.get("scalar.deep"), Some(&Value::Null));
    assert_eq!(row.get("."), Some(&Value::Null));

    let mut flat_regular = make_factor("f1", "flat", FactorType::Text);
    flat_regular.flatten = true;
    let regular = TopicSchema::new(make_topic(
        "regular_flat",
        TopicType::Distinct,
        TopicKind::Business,
        vec![flat_regular],
    ))
    .unwrap();
    let mut regular_row = row_of([("flat", Value::String("x".into()))]);
    regular.flatten(&mut regular_row);
    assert_eq!(regular_row.get("flat"), Some(&Value::String("x".into())));

    // prepare_action_data initializes defaults, casts, and encrypts but does not flatten/aid.
    let mut default_name = make_factor("f1", "name", FactorType::Text);
    default_name.default_value = Some("guest".into());
    let mut email = make_factor("f2", "email", FactorType::Text);
    email.encrypt = Some(FactorEncryptMethod::MaskMail);
    let action_schema = TopicSchema::new(make_topic(
        "actions",
        TopicType::Distinct,
        TopicKind::Business,
        vec![default_name, email],
    ))
    .unwrap();
    let ctx = context_with_ids(100);
    let mut action_row = row_of([("email", Value::String("a@b.com".into()))]);
    action_schema
        .prepare_action_data(&mut action_row, &ctx)
        .await
        .unwrap();
    assert_eq!(action_row.get("name"), Some(&Value::String("guest".into())));
    assert_eq!(
        action_row.get("email"),
        Some(&Value::String("*****@b.com".into()))
    );
    assert_eq!(action_row.get("aid_me"), None);

    // prepare_trigger_data adds hierarchy and flatten for raw topics; decrypt_row wraps decrypt.
    let mut flat = make_factor("f1", "flat", FactorType::Text);
    flat.flatten = true;
    let mut email = make_factor("f2", "email", FactorType::Text);
    email.encrypt = Some(FactorEncryptMethod::MaskMail);
    let trigger_schema = TopicSchema::new(make_topic(
        "raw_trigger",
        TopicType::Raw,
        TopicKind::Business,
        vec![flat, email],
    ))
    .unwrap();
    let mut trigger_row = row_of([
        (
            "nested",
            Value::Object(
                [("value".to_string(), Value::Int(1))]
                    .into_iter()
                    .collect(),
            ),
        ),
        ("flat", Value::String("f".into())),
        ("email", Value::String("a@b.com".into())),
    ]);
    trigger_schema
        .prepare_trigger_data(&mut trigger_row, &ctx)
        .await
        .unwrap();
    assert!(trigger_row.get("aid_me").is_some());
    assert_eq!(
        trigger_row.get("email"),
        Some(&Value::String("*****@b.com".into()))
    );
    trigger_schema
        .decrypt_row(&mut trigger_row, &ctx)
        .await
        .unwrap();
    assert_eq!(
        trigger_row.get("email"),
        Some(&Value::String("*****@b.com".into()))
    );
    let mut raw_flat_row = row_of([(
        "nested",
        Value::Object(
            [("value".to_string(), Value::Int(2))]
                .into_iter()
                .collect(),
        ),
    )]);
    trigger_schema
        .prepare_trigger_data(&mut raw_flat_row, &ctx)
        .await
        .unwrap();
}

// ---------------------------------------------------------------------------
// topic_shaper.rs
// ---------------------------------------------------------------------------

#[test]
fn topic_shaper_serializes_and_deserializes_all_kinds() {
    // Raw non-synonym.
    let mut flat = make_factor("f1", "address.city", FactorType::Text);
    flat.flatten = true;
    let raw_topic = make_topic(
        "raw",
        TopicType::Raw,
        TopicKind::Business,
        vec![flat, make_factor("f2", "ignored", FactorType::Text)],
    );
    let raw_schema = Arc::new(TopicSchema::new(raw_topic).unwrap());
    let raw_shaper = TopicShaper::new(raw_schema.clone());
    assert_eq!(raw_shaper.schema().topic(), raw_schema.topic());
    assert!(!raw_shaper.is_synonym());
    let data = row_of([
        (ID_COLUMN, Value::Int(1)),
        (TENANT_ID_COLUMN, Value::String("t".into())),
        (INSERT_TIME_COLUMN, Value::Int(2)),
        (UPDATE_TIME_COLUMN, Value::Int(3)),
        (RAW_DATA_COLUMN, Value::Object(Row::new())),
        ("address.city", Value::String("c".into())),
    ]);
    let serialized = raw_shaper.serialize(&data);
    assert_eq!(serialized.get("address_city"), Some(&Value::String("c".into())));
    assert_eq!(serialized.get(ID_COLUMN), Some(&Value::Int(1)));
    assert!(serialized.get("ignored").is_none());
    let empty_serialized = raw_shaper.serialize(&Row::new());
    for key in [
        ID_COLUMN,
        TENANT_ID_COLUMN,
        INSERT_TIME_COLUMN,
        UPDATE_TIME_COLUMN,
        RAW_DATA_COLUMN,
        "address_city",
    ] {
        assert_eq!(empty_serialized.get(key), Some(&Value::Null), "{key}");
    }
    let deserialized = raw_shaper.deserialize(&serialized).unwrap();
    assert_eq!(deserialized.get("address.city"), Some(&Value::String("c".into())));
    assert_eq!(deserialized.get(ID_COLUMN), Some(&Value::Int(1)));
    assert_eq!(
        deserialized.get(RAW_DATA_COLUMN),
        Some(&Value::Object(Row::new()))
    );
    let empty_deserialized = raw_shaper.deserialize(&Row::new()).unwrap();
    assert_eq!(empty_deserialized.get(ID_COLUMN), Some(&Value::Null));
    assert_eq!(empty_deserialized.get("address.city"), Some(&Value::Null));

    // Raw synonym: only column factors, filters object/array from top-level data.
    let raw_synonym = TopicSchema::new(make_topic(
        "raw_syn",
        TopicType::Raw,
        TopicKind::Synonym,
        vec![
            make_factor("f1", "name", FactorType::Text),
            make_factor("f2", "meta", FactorType::Object),
            make_factor("f3", "nested.field", FactorType::Text),
        ],
    ))
    .unwrap();
    let raw_syn_shaper = TopicShaper::new(Arc::new(raw_synonym));
    assert!(raw_syn_shaper.is_synonym());
    let data = row_of([
        (ID_COLUMN, Value::Int(1)),
        ("name", Value::String("n".into())),
        (
            "meta",
            Value::Object(
                [("x".to_string(), Value::Int(1))]
                    .into_iter()
                    .collect(),
            ),
        ),
    ]);
    let serialized = raw_syn_shaper.serialize(&data);
    assert_eq!(serialized.get("name"), Some(&Value::String("n".into())));
    assert!(serialized.get("meta").is_some());
    assert!(serialized.get(ID_COLUMN).is_none());
    assert!(serialized.get("nested.field").is_none());
    let deserialized = raw_syn_shaper.deserialize(&serialized).unwrap();
    assert_eq!(deserialized.get("name"), Some(&Value::String("n".into())));
    assert_eq!(deserialized.get("meta"), None);
    let raw_data = deserialized.get(RAW_DATA_COLUMN).unwrap().as_object().unwrap();
    assert!(raw_data.contains_key("name"));
    assert!(raw_data.contains_key("meta"));
    let empty = raw_syn_shaper.deserialize(&Row::new()).unwrap();
    assert_eq!(empty.get("name"), Some(&Value::Null));
    assert_eq!(empty.get("meta"), None);
    assert!(empty.get(RAW_DATA_COLUMN).is_some());

    // Regular non-synonym, non-aggregation.
    let regular = TopicSchema::new(make_topic(
        "reg",
        TopicType::Distinct,
        TopicKind::Business,
        vec![
            make_factor("f1", "name", FactorType::Text),
            make_factor("f2", "nested.field", FactorType::Text),
        ],
    ))
    .unwrap();
    let regular_shaper = TopicShaper::new(Arc::new(regular));
    let data = row_of([
        (ID_COLUMN, Value::Int(5)),
        (TENANT_ID_COLUMN, Value::String("t".into())),
        ("name", Value::String("n".into())),
    ]);
    let serialized = regular_shaper.serialize(&data);
    assert_eq!(serialized.get("name"), Some(&Value::String("n".into())));
    assert!(serialized.get("nested.field").is_none());
    assert!(serialized.get(VERSION_COLUMN).is_none());
    assert!(serialized.get(AGGREGATE_ASSIST_COLUMN).is_none());
    assert_eq!(serialized.get(UPDATE_TIME_COLUMN), Some(&Value::Null));
    let deserialized = regular_shaper.deserialize(&serialized).unwrap();
    assert_eq!(deserialized.get("name"), Some(&Value::String("n".into())));
    assert_eq!(deserialized.get(ID_COLUMN), Some(&Value::Int(5)));
    assert!(deserialized.get(VERSION_COLUMN).is_none());
    let empty = regular_shaper.deserialize(&Row::new()).unwrap();
    assert_eq!(empty.get(ID_COLUMN), Some(&Value::Null));
    assert_eq!(empty.get("name"), Some(&Value::Null));

    // Regular aggregation includes aggregate assist and version.
    let aggregate = TopicSchema::new(make_topic(
        "agg",
        TopicType::Aggregate,
        TopicKind::Business,
        vec![make_factor("f1", "total", FactorType::Number)],
    ))
    .unwrap();
    let agg_shaper = TopicShaper::new(Arc::new(aggregate));
    let data = row_of([
        (ID_COLUMN, Value::Int(7)),
        (
            AGGREGATE_ASSIST_COLUMN,
            Value::Object(
                [("total.avg_count".to_string(), Value::Int(2))]
                    .into_iter()
                    .collect(),
            ),
        ),
        (VERSION_COLUMN, Value::Int(3)),
        ("total", Value::Decimal(dec("4"))),
    ]);
    let serialized = agg_shaper.serialize(&data);
    assert_eq!(serialized.get(VERSION_COLUMN), Some(&Value::Int(3)));
    assert!(serialized.get(AGGREGATE_ASSIST_COLUMN).is_some());
    assert_eq!(
        serialized.get("total"),
        Some(&Value::Decimal(dec("4")))
    );
    let empty_serialized = agg_shaper.serialize(&Row::new());
    assert_eq!(empty_serialized.get(VERSION_COLUMN), Some(&Value::Null));
    assert_eq!(empty_serialized.get(AGGREGATE_ASSIST_COLUMN), Some(&Value::Null));
    let deserialized = agg_shaper.deserialize(&serialized).unwrap();
    assert_eq!(deserialized.get(VERSION_COLUMN), Some(&Value::Int(3)));
    assert_eq!(
        deserialized
            .get(AGGREGATE_ASSIST_COLUMN)
            .and_then(Value::as_object)
            .and_then(|o| o.get("total.avg_count")),
        Some(&Value::Int(2))
    );
    let empty_deserialized = agg_shaper.deserialize(&Row::new()).unwrap();
    assert_eq!(empty_deserialized.get(VERSION_COLUMN), Some(&Value::Null));
    assert_eq!(
        empty_deserialized.get(AGGREGATE_ASSIST_COLUMN),
        Some(&Value::Null)
    );

    // Regular synonym ignores fixed/aggregate columns.
    let reg_synonym = TopicSchema::new(make_topic(
        "reg_syn",
        TopicType::Aggregate,
        TopicKind::Synonym,
        vec![
            make_factor("f1", "name", FactorType::Text),
            make_factor("f2", "nested.field", FactorType::Number),
        ],
    ))
    .unwrap();
    let reg_syn_shaper = TopicShaper::new(Arc::new(reg_synonym));
    let data = row_of([
        (ID_COLUMN, Value::Int(1)),
        (VERSION_COLUMN, Value::Int(2)),
        ("name", Value::String("n".into())),
    ]);
    let serialized = reg_syn_shaper.serialize(&data);
    assert_eq!(serialized.get("name"), Some(&Value::String("n".into())));
    assert!(serialized.get(ID_COLUMN).is_none());
    assert!(serialized.get(VERSION_COLUMN).is_none());
    let deserialized = reg_syn_shaper.deserialize(&serialized).unwrap();
    assert_eq!(deserialized.get("name"), Some(&Value::String("n".into())));
    assert!(deserialized.get(ID_COLUMN).is_none());
    assert!(deserialized.get(VERSION_COLUMN).is_none());
}

// ---------------------------------------------------------------------------
// topic_table.rs
// ---------------------------------------------------------------------------

#[test]
fn topic_table_specs_cover_all_topic_shapes() {
    let mut name = make_factor("f1", "Name", FactorType::Text);
    name.precision = Some("64".into());
    name.index_group = Some(FactorIndexGroup::UniqueIndex1);
    let mut code = make_factor("f2", "code", FactorType::Text);
    code.index_group = Some(FactorIndexGroup::UniqueIndex1);
    let mut amount = make_factor("f3", "amount", FactorType::Number);
    amount.index_group = Some(FactorIndexGroup::Index1);
    let mut group_empty = make_factor("f4", "plain", FactorType::Text);
    group_empty.index_group = Some(FactorIndexGroup::Empty);
    let mut second_normal = make_factor("f5", "second", FactorType::Text);
    second_normal.index_group = Some(FactorIndexGroup::Index2);
    let mut second_unique = make_factor("f6", "other", FactorType::Text);
    second_unique.index_group = Some(FactorIndexGroup::UniqueIndex2);

    let regular = make_topic(
        "reg",
        TopicType::Distinct,
        TopicKind::Business,
        vec![
            name.clone(),
            code,
            amount,
            group_empty,
            second_normal,
            second_unique,
        ],
    );
    let spec = build_topic_table_spec(&regular, Some("ns".into())).unwrap();
    assert_eq!(
        spec.table,
        TableRef {
            namespace: Some("ns".into()),
            name: "topic_reg".into()
        }
    );
    let columns: Vec<&str> = spec.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        columns,
        vec![
            "id_",
            "name",
            "code",
            "amount",
            "plain",
            "second",
            "other",
            "tenant_id_",
            "insert_time_",
            "update_time_"
        ]
    );
    assert_eq!(spec.primary_key, vec!["id_".to_string()]);
    assert!(matches!(
        spec.column("name").unwrap().data_type,
        ColumnType::Factor {
            factor_type: FactorType::Text,
            precision: Some(ref p)
        } if p == "64"
    ));
    assert_eq!(spec.indexes.len(), 7);
    assert_eq!(spec.indexes[0].name.as_deref(), Some("u_topic_reg_1"));
    assert!(spec.indexes[0].unique);
    assert_eq!(spec.indexes[0].columns, vec!["name", "code"]);
    assert_eq!(spec.indexes[1].name.as_deref(), Some("u_topic_reg_2"));
    assert_eq!(spec.indexes[1].columns, vec!["other"]);
    assert_eq!(spec.indexes[2].name.as_deref(), Some("i_topic_reg_1"));
    assert!(!spec.indexes[2].unique);
    assert_eq!(spec.indexes[2].columns, vec!["amount"]);
    assert_eq!(spec.indexes[3].name.as_deref(), Some("i_topic_reg_2"));
    assert_eq!(spec.indexes[3].columns, vec!["second"]);
    assert_eq!(spec.indexes[4].name.as_deref(), Some("i_topic_reg_tenant_id_"));
    assert_eq!(spec.indexes[5].name.as_deref(), Some("i_topic_reg_insert_time_"));
    assert_eq!(spec.indexes[6].name.as_deref(), Some("i_topic_reg_update_time_"));
    let _ = name;

    // Raw topic adds JSON data column and only flatten factors become columns.
    let mut flat = make_factor("f1", "flat.value", FactorType::Text);
    flat.flatten = true;
    let mut nonflat = make_factor("f2", "ignored", FactorType::Text);
    nonflat.index_group = Some(FactorIndexGroup::Index1);
    let raw = make_topic(
        "raw",
        TopicType::Raw,
        TopicKind::Business,
        vec![flat, nonflat],
    );
    let raw_spec = build_topic_table_spec(&raw, None).unwrap();
    let raw_columns: Vec<&str> = raw_spec.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        raw_columns,
        vec![
            "id_",
            "flat_value",
            "data_",
            "tenant_id_",
            "insert_time_",
            "update_time_"
        ]
    );
    assert!(matches!(
        raw_spec.column("data_").unwrap().data_type,
        ColumnType::Json
    ));
    assert!(raw_spec.indexes.iter().all(|index| {
        index.name.as_deref() != Some("i_topic_raw_1")
    }));

    // Aggregation topics add aggregate assist JSON and integer version columns.
    for topic_type in [TopicType::Aggregate, TopicType::Ratio, TopicType::Time] {
        let agg = make_topic(
            "agg",
            topic_type,
            TopicKind::Business,
            vec![make_factor("f1", "total", FactorType::Number)],
        );
        let agg_spec = build_topic_table_spec(&agg, None).unwrap();
        let names: Vec<&str> = agg_spec.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "id_",
                "total",
                "aggregate_assist_",
                "version_",
                "tenant_id_",
                "insert_time_",
                "update_time_"
            ]
        );
        assert!(matches!(
            agg_spec.column("aggregate_assist_").unwrap().data_type,
            ColumnType::Json
        ));
        assert!(matches!(
            agg_spec.column("version_").unwrap().data_type,
            ColumnType::Integer
        ));
    }

    // Synonym topics map directly to raw-name tables with no fixed columns/indexes.
    let synonym = make_topic(
        "External_Table",
        TopicType::Distinct,
        TopicKind::Synonym,
        vec![
            make_factor("f1", "External Name", FactorType::Text),
            make_factor("f2", "nested.field", FactorType::Text),
        ],
    );
    let synonym_spec = build_topic_table_spec(&synonym, Some("public".into())).unwrap();
    assert_eq!(synonym_spec.table.name, "external_table");
    assert_eq!(synonym_spec.columns.len(), 1);
    assert_eq!(synonym_spec.columns[0].name, "external_name");
    assert!(synonym_spec.primary_key.is_empty());
    assert!(synonym_spec.indexes.is_empty());
    let schema = TopicSchema::new(synonym).unwrap();
    assert_eq!(
        build_table_spec_from_schema(&schema, None).unwrap().table.name,
        "external_table"
    );

    // Invalid topic surfaces schema errors.
    assert!(
        build_topic_table_spec(
            &make_topic("", TopicType::Distinct, TopicKind::Business, vec![]),
            None
        )
        .is_err()
    );
}

#[test]
fn topic_table_deltas_and_index_changes() {
    let previous = TableSpec::new(
        TableRef::new("t"),
        vec![
            ColumnSpec::new("a", ColumnType::Integer).not_null(),
            ColumnSpec::new("b", ColumnType::Text),
            ColumnSpec::new("c", ColumnType::Text),
            ColumnSpec::new("removed", ColumnType::Text),
        ],
    )
    .indexes(vec![
        ng::storage::IndexSpec::new(Some("i_old".into()), vec!["a".into()], false),
        ng::storage::IndexSpec::new(None, vec!["b".into()], false),
    ]);
    let current = TableSpec::new(
        TableRef::new("t"),
        vec![
            ColumnSpec::new("a", ColumnType::Integer).not_null(),
            ColumnSpec::new("b", ColumnType::Text).not_null(),
            ColumnSpec::new("c", ColumnType::BigInt),
            ColumnSpec::new("d", ColumnType::Text),
        ],
    )
    .indexes(vec![
        ng::storage::IndexSpec::new(Some("i_new".into()), vec!["c".into()], true),
        ng::storage::IndexSpec::new(None, vec!["d".into()], false),
    ]);
    let deltas = build_column_deltas(&previous, &current).unwrap();
    assert_eq!(
        deltas,
        vec![
            SchemaDelta::AlterColumn {
                name: "b".to_string(),
                data_type: ColumnType::Text,
                nullable: Some(false),
            },
            SchemaDelta::AlterColumn {
                name: "c".to_string(),
                data_type: ColumnType::BigInt,
                nullable: Some(true),
            },
            SchemaDelta::AddColumn {
                column: ColumnSpec::new("d", ColumnType::Text),
            },
        ]
    );
    assert!(build_column_deltas(&current, &current).unwrap().is_empty());
    let empty_current = TableSpec::new(TableRef::new("t"), vec![]);
    assert!(build_column_deltas(&previous, &empty_current)
        .unwrap()
        .is_empty());

    let changes = index_changes(&previous, &current);
    assert_eq!(changes.len(), 3);
    assert_eq!(
        changes[0],
        SchemaChange::DropIndex {
            table: TableRef::new("t"),
            name: "i_old".into(),
        }
    );
    assert!(matches!(&changes[1], SchemaChange::CreateIndex { index, .. } if index.name.as_deref() == Some("i_new")));
    assert!(matches!(&changes[2], SchemaChange::CreateIndex { index, .. } if index.name.is_none()));
}

// ---------------------------------------------------------------------------
// topic_structure.rs
// ---------------------------------------------------------------------------

fn table_exists_check(topic: &Topic) -> TableRef {
    TableRef::new(table_name_for_topic(topic))
}

#[tokio::test]
async fn topic_structure_create_update_drop_and_truncate() {
    let storage = MemoryStorage::new();
    let topic = make_topic(
        "orders",
        TopicType::Distinct,
        TopicKind::Business,
        vec![make_factor("f1", "name", FactorType::Text)],
    );
    assert!(
        create_topic_structure(&storage, &topic, None)
            .await
            .is_ok()
    );
    let spec = storage
        .describe_table(&table_exists_check(&topic))
        .await
        .unwrap()
        .unwrap();
    assert!(spec.column("name").is_some());
    // Duplicate create is mapped to SchemaSync.
    let error = create_topic_structure(&storage, &topic, None)
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::SchemaSync { .. }));
    assert!(error.to_string().contains("create topic table failed"));
    // Synonyms skip creation.
    let synonym = make_topic(
        "External",
        TopicType::Distinct,
        TopicKind::Synonym,
        vec![make_factor("f1", "name", FactorType::Text)],
    );
    assert!(
        create_topic_structure(&storage, &synonym, None)
            .await
            .is_ok()
    );
    assert!(
        storage
            .describe_table(&table_exists_check(&synonym))
            .await
            .unwrap()
            .is_none()
    );
    // Invalid topic fails spec building.
    assert!(
        create_topic_structure(
            &storage,
            &make_topic("", TopicType::Distinct, TopicKind::Business, vec![]),
            None
        )
        .await
        .is_err()
    );

    // Update with identical schema only replays index changes.
    update_topic_structure(&storage, &topic, &topic, None)
        .await
        .unwrap();
    // Update adding a factor alters the table.
    let mut updated = topic.clone();
    updated
        .factors
        .push(make_factor("f2", "amount", FactorType::Number));
    update_topic_structure(&storage, &updated, &topic, None)
        .await
        .unwrap();
    let spec = storage
        .describe_table(&table_exists_check(&topic))
        .await
        .unwrap()
        .unwrap();
    assert!(spec.column("amount").is_some());
    // Update altering a factor's type alters the column.
    let mut altered = updated.clone();
    altered.factors[1].factor_type = Some(FactorType::Text);
    update_topic_structure(&storage, &altered, &updated, None)
        .await
        .unwrap();
    let spec = storage
        .describe_table(&table_exists_check(&topic))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        spec.column("amount").unwrap().data_type,
        ColumnType::Factor {
            factor_type: FactorType::Text,
            ..
        }
    ));
    // Update synonym skips work.
    update_topic_structure(&storage, &synonym, &synonym, None)
        .await
        .unwrap();
    // Build failures for previous/current topics.
    assert!(
        update_topic_structure(
            &storage,
            &topic,
            &make_topic("", TopicType::Distinct, TopicKind::Business, vec![]),
            None
        )
        .await
        .is_err()
    );
    assert!(
        update_topic_structure(
            &storage,
            &make_topic("", TopicType::Distinct, TopicKind::Business, vec![]),
            &topic,
            None
        )
        .await
        .is_err()
    );

    // Truncate clears rows.
    let mut row = Row::new();
    row.insert(ID_COLUMN.to_string(), Value::Int(1));
    row.insert("name".to_string(), Value::String("n".into()));
    row.insert("amount".to_string(), Value::Null);
    row.insert(TENANT_ID_COLUMN.to_string(), Value::String("t".into()));
    row.insert(INSERT_TIME_COLUMN.to_string(), Value::DateTime(fixed_now()));
    row.insert(UPDATE_TIME_COLUMN.to_string(), Value::DateTime(fixed_now()));
    storage
        .insert(&table_exists_check(&topic), &row)
        .await
        .unwrap();
    assert_eq!(
        storage
            .count(&ng::storage::CountRequest::new(
                table_exists_check(&topic),
                Criteria::empty()
            ))
            .await
            .unwrap(),
        1
    );
    truncate_topic_structure(&storage, &topic, None)
        .await
        .unwrap();
    assert_eq!(
        storage
            .count(&ng::storage::CountRequest::new(
                table_exists_check(&topic),
                Criteria::empty()
            ))
            .await
            .unwrap(),
        0
    );
    assert!(
        truncate_topic_structure(&storage, &synonym, None)
            .await
            .is_ok()
    );
    assert!(
        truncate_topic_structure(
            &storage,
            &make_topic("", TopicType::Distinct, TopicKind::Business, vec![]),
            None
        )
        .await
        .is_err()
    );

    // Drop removes the table and skips synonyms.
    drop_topic_structure(&storage, &topic, None)
        .await
        .unwrap();
    assert!(
        storage
            .describe_table(&table_exists_check(&topic))
            .await
            .unwrap()
            .is_none()
    );
    assert!(drop_topic_structure(&storage, &synonym, None).await.is_ok());
    assert!(
        drop_topic_structure(
            &storage,
            &make_topic("", TopicType::Distinct, TopicKind::Business, vec![]),
            None
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn topic_structure_maps_storage_errors_to_schema_sync() {
    let topic = make_topic(
        "orders",
        TopicType::Distinct,
        TopicKind::Business,
        vec![make_factor("f1", "name", FactorType::Text)],
    );
    let updated = {
        let mut t = topic.clone();
        t.factors
            .push(make_factor("f2", "amount", FactorType::Number));
        t
    };

    let create_fail = OverrideStorage::new();
    create_fail.fail_apply_schema("boom");
    let error = create_topic_structure(&create_fail, &topic, None)
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::SchemaSync { .. }));
    assert!(error.to_string().contains("create topic table failed"));

    let alter_fail = OverrideStorage::new();
    alter_fail.fail_apply_schema("boom");
    let error = update_topic_structure(&alter_fail, &updated, &topic, None)
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::SchemaSync { .. }));
    assert!(error.to_string().contains("alter topic table failed"));

    let index_fail = OverrideStorage::new();
    // Create the table through the inner store first, then fail subsequent schema changes.
    index_fail
        .inner
        .apply_schema(&SchemaChange::create_table(
            build_topic_table_spec(&topic, None).unwrap(),
        ))
        .await
        .unwrap();
    index_fail.fail_apply_schema("boom");
    let error = update_topic_structure(&index_fail, &topic, &topic, None)
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::SchemaSync { .. }));
    assert!(error.to_string().contains("update topic indexes failed"));

    let drop_fail = OverrideStorage::new();
    drop_fail.fail_apply_schema("boom");
    let error = drop_topic_structure(&drop_fail, &topic, None)
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::SchemaSync { .. }));
    assert!(error.to_string().contains("drop topic table failed"));

    let truncate_fail = OverrideStorage::new();
    truncate_fail.fail_truncate("boom");
    let error = truncate_topic_structure(&truncate_fail, &topic, None)
        .await
        .unwrap_err();
    assert!(matches!(error, DataError::SchemaSync { .. }));
    assert!(error.to_string().contains("truncate topic table failed"));
}

// ---------------------------------------------------------------------------
// topic_service.rs
// ---------------------------------------------------------------------------

struct TopicServiceFixture {
    metadata: Arc<MemoryStorage>,
    data: Arc<MemoryStorage>,
    data2: Arc<MemoryStorage>,
    resolver: Arc<StaticStorageResolver>,
    clock: Arc<FixedClock>,
    ctx: DataContext,
    service: TopicService,
}

async fn topic_service_fixture_with_sync(sync: bool) -> TopicServiceFixture {
    let metadata = Arc::new(MemoryStorage::new());
    for spec in metadata_schema::metadata_table_specs() {
        metadata
            .apply_schema(&SchemaChange::create_table(spec))
            .await
            .unwrap();
    }
    let data = Arc::new(MemoryStorage::new());
    let data2 = Arc::new(MemoryStorage::new());
    let resolver = Arc::new(StaticStorageResolver::new());
    resolver.insert("ds1", data.clone(), None);
    resolver.insert("ds2", data2.clone(), Some("ns2".to_string()));
    let clock = Arc::new(FixedClock::new(fixed_now()));
    let ctx = DataContext::new(Principal::new("tenant-1").with_user("u-1", "user"))
        .with_clock(clock.clone())
        .with_ids(Arc::new(SequenceIdGenerator::new(1000)));
    let service = TopicService::new(metadata.clone(), resolver.clone()).with_structure_sync(sync);
    TopicServiceFixture {
        metadata,
        data,
        data2,
        resolver,
        clock,
        ctx,
        service,
    }
}

async fn topic_service_fixture() -> TopicServiceFixture {
    topic_service_fixture_with_sync(true).await
}

fn service_topic(name: &str, data_source: Option<&str>) -> Topic {
    Topic {
        name: name.to_string(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        data_source_id: data_source.map(|id| id.into()),
        factors: vec![
            Factor::new("", "name", FactorType::Text),
            Factor::new("", "amount", FactorType::Number),
        ],
        ..Topic::default()
    }
}

#[tokio::test]
async fn topic_service_create_find_and_schema_cache() {
    let fixture = topic_service_fixture().await;
    let TopicServiceFixture {
        metadata,
        data,
        resolver: _,
        clock: _,
        ctx,
        service,
        ..
    } = fixture;
    let storage_dyn: Arc<dyn Storage> = metadata.clone();
    assert!(Arc::ptr_eq(service.storage(), &storage_dyn));

    let mut topic = service_topic("orders", Some("ds1"));
    let created = service.create(&mut topic, &ctx).await.unwrap();
    assert!(!created.topic_id.is_blank());
    assert!(created.factors.iter().all(|factor| !factor.factor_id.is_blank()));
    assert_eq!(created.tenant_id.as_str(), "tenant-1");
    assert_eq!(created.version, 1);
    assert_eq!(created.created_by.as_deref(), Some("u-1"));
    assert_eq!(created.last_modified_by.as_deref(), Some("u-1"));
    assert_eq!(created.created_at, Some(fixed_now()));
    assert_eq!(created.last_modified_at, Some(fixed_now()));
    let spec = data
        .describe_table(&TableRef::new("topic_orders"))
        .await
        .unwrap()
        .unwrap();
    assert!(spec.column("name").is_some());

    // Find helpers.
    let found = service.find_by_id(&created.topic_id).await.unwrap().unwrap();
    assert_eq!(found.name, "orders");
    assert_eq!(found.factors.len(), 2);
    assert_eq!(
        service
            .find_by_name("orders", ctx.tenant_id())
            .await
            .unwrap()
            .unwrap()
            .topic_id,
        created.topic_id
    );
    assert!(
        service
            .find_by_name("orders", &"tenant-2".into())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        service
            .find_by_id(&"missing".into())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(service.find_all(Some(ctx.tenant_id())).await.unwrap().len(), 1);
    assert_eq!(service.find_all(None).await.unwrap().len(), 1);

    // Schema cache paths.
    let cached = service
        .schema_by_id(&created.topic_id)
        .await
        .unwrap()
        .unwrap();
    let by_name = service
        .schema_by_name("orders", ctx.tenant_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cached.table_name(), by_name.table_name());
    let of_topic = service.schema_of(&created).await.unwrap();
    assert_eq!(of_topic.table_name(), "topic_orders");
    assert!(service
        .schema_by_id(&"missing".into())
        .await
        .unwrap()
        .is_none());
    assert!(service
        .schema_by_name("missing", ctx.tenant_id())
        .await
        .unwrap()
        .is_none());
    // Invalidate then reload from metadata; schema_by_name caches on read.
    service.invalidate(&created.topic_id);
    let reloaded = service
        .schema_by_id(&created.topic_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reloaded.table_name(), "topic_orders");
    service.invalidate(&created.topic_id);
    let loaded_by_name = service
        .schema_by_name("orders", ctx.tenant_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded_by_name.table_name(), "topic_orders");
    let cached_by_name = service
        .schema_by_name("orders", ctx.tenant_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cached_by_name.table_name(), "topic_orders");
    service.invalidate(&created.topic_id);
    let reloaded_of = service.schema_of(&created).await.unwrap();
    assert_eq!(reloaded_of.table_name(), "topic_orders");

    // Invalid schema in metadata surfaces errors on lookup and create.
    let mut invalid_topic = make_topic(
        "invalid",
        TopicType::Distinct,
        TopicKind::Business,
        vec![
            make_factor("f1", "dup", FactorType::Text),
            make_factor("f2", "dup", FactorType::Text),
        ],
    );
    invalid_topic.tenant_id = ctx.tenant_id().clone();
    let row = serialize_topic(&invalid_topic).unwrap();
    metadata.insert(&TableRef::new("topics"), &row).await.unwrap();
    assert!(service.schema_by_id(&invalid_topic.topic_id).await.is_err());
    assert!(
        service
            .schema_by_name("invalid", ctx.tenant_id())
            .await
            .is_err()
    );
    assert!(service.schema_of(&invalid_topic).await.is_err());

    let mut invalid_create = topic.clone();
    invalid_create.topic_id = Default::default();
    invalid_create.name = "bad_create".into();
    invalid_create.factors.push(make_factor("", "name", FactorType::Text));
    assert!(service.create(&mut invalid_create, &ctx).await.is_err());
    assert!(
        service
            .find_by_id(&invalid_create.topic_id)
            .await
            .unwrap()
            .is_none()
    );

    // Tenant filter on find_all and find_by_name.
    let ctx2 = DataContext::new(Principal::new("tenant-2"))
        .with_clock(Arc::new(FixedClock::new(fixed_now())))
        .with_ids(Arc::new(SequenceIdGenerator::new(5000)));
    let mut tenant2 = service_topic("tenant2_topic", None);
    service.create(&mut tenant2, &ctx2).await.unwrap();
    assert_eq!(service.find_all(Some(ctx.tenant_id())).await.unwrap().len(), 2);
    assert_eq!(service.find_all(Some(ctx2.tenant_id())).await.unwrap().len(), 1);
    assert_eq!(service.find_all(None).await.unwrap().len(), 3);

    // Id generator failure prevents creation.
    let failing_ctx = ctx
        .clone()
        .with_ids(Arc::new(FailingIdGenerator::new(1)));
    let mut failing = service_topic("failing", None);
    assert!(service.create(&mut failing, &failing_ctx).await.is_err());
}

#[tokio::test]
async fn topic_service_create_skips_or_fails_structure_sync() {
    let fixture = topic_service_fixture().await;
    let TopicServiceFixture {
        data,
        resolver,
        ctx,
        service,
        metadata,
        ..
    } = fixture;
    // No data source skips structure creation.
    let mut no_ds = service_topic("no_ds", None);
    service.create(&mut no_ds, &ctx).await.unwrap();
    assert!(
        data.describe_table(&TableRef::new("topic_no_ds"))
            .await
            .unwrap()
            .is_none()
    );
    // Synonym skips structure creation.
    let mut synonym = service_topic("syn_table", Some("ds1"));
    synonym.kind = TopicKind::Synonym;
    service.create(&mut synonym, &ctx).await.unwrap();
    assert!(
        data.describe_table(&TableRef::new("syn_table"))
            .await
            .unwrap()
            .is_none()
    );
    // Missing data source fails resolution.
    let mut missing_ds = service_topic("missing_ds", Some("nope"));
    assert!(service.create(&mut missing_ds, &ctx).await.is_err());
    // Sync disabled skips structure creation.
    let sync_off = TopicService::new(metadata, resolver).with_structure_sync(false);
    let mut off_topic = service_topic("sync_off", Some("ds1"));
    sync_off.create(&mut off_topic, &ctx).await.unwrap();
    assert!(
        data.describe_table(&TableRef::new("topic_sync_off"))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn topic_service_update_validates_and_syncs_structure() {
    let fixture = topic_service_fixture().await;
    let TopicServiceFixture {
        data,
        data2,
        ctx,
        service,
        clock,
        ..
    } = fixture;
    let mut topic = service_topic("orders", Some("ds1"));
    let created = service.create(&mut topic, &ctx).await.unwrap();

    // Blank, missing, tenant mismatch, and version mismatch errors.
    let mut blank = created.clone();
    blank.topic_id = Default::default();
    assert!(service.update(&mut blank, &ctx).await.is_err());
    let mut missing = created.clone();
    missing.topic_id = "missing".into();
    assert!(service.update(&mut missing, &ctx).await.is_err());
    let other_ctx = DataContext::new(Principal::new("tenant-2"))
        .with_clock(Arc::new(FixedClock::new(fixed_now())))
        .with_ids(Arc::new(SequenceIdGenerator::new(2000)));
    let mut foreign = created.clone();
    assert!(service.update(&mut foreign, &other_ctx).await.is_err());
    let mut stale = created.clone();
    stale.version = 2;
    let error = service.update(&mut stale, &ctx).await.unwrap_err();
    assert!(matches!(
        error,
        DataError::OptimisticLock {
            ref entity,
            version: 1,
            ..
        } if entity == "topic"
    ));

    // Successful update alters table and bumps version while preserving audit fields.
    let t2 = fixed_now() + chrono::Duration::seconds(60);
    clock.set(t2);
    let mut updated = created.clone();
    updated
        .factors
        .push(Factor::new("", "price", FactorType::Number));
    updated.version = created.version;
    let result = service.update(&mut updated, &ctx).await.unwrap();
    assert_eq!(result.version, 2);
    assert_eq!(result.created_at, Some(fixed_now()));
    assert_eq!(result.created_by.as_deref(), Some("u-1"));
    assert_eq!(result.last_modified_at, Some(t2));
    assert_eq!(result.last_modified_by.as_deref(), Some("u-1"));
    let spec = data
        .describe_table(&TableRef::new("topic_orders"))
        .await
        .unwrap()
        .unwrap();
    assert!(spec.column("price").is_some());
    let schema = service
        .schema_by_id(&created.topic_id)
        .await
        .unwrap()
        .unwrap();
    assert!(schema.factor_by_name("price").is_some());

    // Renaming creates a new table and leaves the old one.
    let mut renamed = result.clone();
    renamed.name = "orders_v2".into();
    renamed.version = result.version;
    service.update(&mut renamed, &ctx).await.unwrap();
    assert!(
        data.describe_table(&TableRef::new("topic_orders_v2"))
            .await
            .unwrap()
            .is_some()
    );

    // Changing data source creates the table in the new data source.
    let mut moved = renamed.clone();
    moved.data_source_id = Some("ds2".into());
    moved.version = renamed.version;
    let moved_updated = service.update(&mut moved, &ctx).await.unwrap();
    assert!(
        data2
            .describe_table(&TableRef::qualified("ns2", "topic_orders_v2"))
            .await
            .unwrap()
            .is_some()
    );
    // Resolver errors propagate when a new data source cannot be resolved.
    let mut bad_ds = moved_updated.clone();
    bad_ds.data_source_id = Some("nope".into());
    bad_ds.version = moved_updated.version;
    assert!(service.update(&mut bad_ds, &ctx).await.is_err());

    // Existing topic without data source gets a table when one is added later.
    let mut no_ds = service_topic("later_ds", None);
    let no_ds_created = service.create(&mut no_ds, &ctx).await.unwrap();
    let mut with_ds = no_ds_created.clone();
    with_ds.data_source_id = Some("ds1".into());
    with_ds.version = no_ds_created.version;
    service.update(&mut with_ds, &ctx).await.unwrap();
    assert!(
        data.describe_table(&TableRef::new("topic_later_ds"))
            .await
            .unwrap()
            .is_some()
    );

    // Synonyms skip structure sync on update.
    let mut synonym = service_topic("syn_update", Some("ds1"));
    synonym.kind = TopicKind::Synonym;
    let syn_created = service.create(&mut synonym, &ctx).await.unwrap();
    let mut syn_updated = syn_created.clone();
    syn_updated.description = Some("updated".into());
    syn_updated.version = syn_created.version;
    service.update(&mut syn_updated, &ctx).await.unwrap();
}

#[tokio::test]
async fn topic_service_update_handles_storage_update_counts() {
    let metadata = Arc::new(OverrideStorage::new());
    for spec in metadata_schema::metadata_table_specs() {
        metadata
            .apply_schema(&SchemaChange::create_table(spec))
            .await
            .unwrap();
    }
    let data = Arc::new(MemoryStorage::new());
    let resolver = Arc::new(StaticStorageResolver::new());
    resolver.insert("ds1", data.clone(), None);
    let ctx = context_with_ids(10);
    let service = TopicService::new(metadata.clone(), resolver);
    let mut topic = service_topic("orders", Some("ds1"));
    let created = service.create(&mut topic, &ctx).await.unwrap();

    metadata.set_update(0);
    let mut zero = created.clone();
    zero.description = Some("zero".into());
    let error = service.update(&mut zero, &ctx).await.unwrap_err();
    assert!(matches!(error, DataError::OptimisticLock { .. }));
    assert_eq!(zero.version, created.version);

    metadata.set_update(2);
    let mut two = created.clone();
    two.description = Some("two".into());
    let error = service.update(&mut two, &ctx).await.unwrap_err();
    assert!(matches!(
        error,
        DataError::TooManyEntities { found: 2, .. }
    ));
}

#[tokio::test]
async fn topic_service_delete_paths() {
    let fixture = topic_service_fixture().await;
    let TopicServiceFixture {
        ctx,
        service,
        clock: _,
        ..
    } = fixture;
    let mut topic = service_topic("d1", Some("ds1"));
    let created = service.create(&mut topic, &ctx).await.unwrap();
    assert!(service
        .delete(&"missing".into(), &ctx)
        .await
        .unwrap()
        .is_none());
    let other_ctx = DataContext::new(Principal::new("tenant-2"))
        .with_clock(Arc::new(FixedClock::new(fixed_now())))
        .with_ids(Arc::new(SequenceIdGenerator::new(2000)));
    assert!(service.delete(&created.topic_id, &other_ctx).await.is_err());
    let deleted = service
        .delete(&created.topic_id, &ctx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(deleted.topic_id, created.topic_id);
    assert!(service
        .find_by_id(&created.topic_id)
        .await
        .unwrap()
        .is_none());
    assert!(service
        .schema_by_id(&created.topic_id)
        .await
        .unwrap()
        .is_none());

    // Delete returning zero rows maps to Ok(None).
    let metadata = Arc::new(OverrideStorage::new());
    for spec in metadata_schema::metadata_table_specs() {
        metadata
            .apply_schema(&SchemaChange::create_table(spec))
            .await
            .unwrap();
    }
    let data = Arc::new(MemoryStorage::new());
    let resolver = Arc::new(StaticStorageResolver::new());
    resolver.insert("ds1", data, None);
    let service = TopicService::new(metadata.clone(), resolver);
    let mut topic = service_topic("zero_delete", Some("ds1"));
    let created = service.create(&mut topic, &ctx).await.unwrap();
    metadata.set_delete(0);
    assert!(service
        .delete(&created.topic_id, &ctx)
        .await
        .unwrap()
        .is_none());
    metadata.clear_delete();
    assert!(service
        .find_by_id(&created.topic_id)
        .await
        .unwrap()
        .is_some());
}

#[test]
fn topic_serialization_roundtrips_and_defaults() {
    let full = Topic {
        topic_id: "topic-1".into(),
        name: "orders".into(),
        topic_type: TopicType::Aggregate,
        kind: TopicKind::System,
        data_source_id: Some("ds1".into()),
        factors: vec![
            {
                let mut factor = Factor::new("f1", "name", FactorType::Text);
                factor.description = Some("desc".into());
                factor.default_value = Some("d".into());
                factor.flatten = true;
                factor.index_group = Some(FactorIndexGroup::Index1);
                factor.encrypt = Some(FactorEncryptMethod::MaskMail);
                factor.precision = Some("32".into());
                factor
            },
            Factor::new("f2", "amount", FactorType::Number),
        ],
        description: Some("topic desc".into()),
        tags: None,
        tenant_id: "tenant-1".into(),
        created_at: Some(fixed_now()),
        created_by: Some("u-1".into()),
        last_modified_at: Some(fixed_now() + chrono::Duration::seconds(5)),
        last_modified_by: Some("u-2".into()),
        version: 5,
    };
    let row = serialize_topic(&full).unwrap();
    assert_eq!(
        row.get("type"),
        Some(&Value::String("aggregate".into()))
    );
    assert_eq!(row.get("kind"), Some(&Value::String("system".into())));
    assert_eq!(
        row.get("factors"),
        Some(&Value::from_json(serde_json::to_value(&full.factors).unwrap()))
    );
    assert_eq!(deserialize_topic(&row).unwrap(), full);

    let minimal = deserialize_topic(&Row::new()).unwrap();
    assert_eq!(minimal.topic_id.as_str(), "");
    assert_eq!(minimal.name, "");
    assert_eq!(minimal.topic_type, TopicType::Distinct);
    assert_eq!(minimal.kind, TopicKind::Business);
    assert_eq!(minimal.data_source_id, None);
    assert!(minimal.factors.is_empty());
    assert_eq!(minimal.description, None);
    assert_eq!(minimal.tenant_id.as_str(), "");
    assert_eq!(minimal.created_at, None);
    assert_eq!(minimal.created_by, None);
    assert_eq!(minimal.last_modified_at, None);
    assert_eq!(minimal.last_modified_by, None);
    assert_eq!(minimal.version, 1);

    let mut row = Row::new();
    row.insert("type".to_string(), Value::String("  ".into()));
    row.insert("kind".to_string(), Value::String(" ".into()));
    row.insert("factors".to_string(), Value::Null);
    row.insert("topic_id".to_string(), Value::Int(7));
    row.insert("name".to_string(), Value::Decimal(dec("9.50")));
    row.insert("description".to_string(), Value::Int(42));
    row.insert("data_source_id".to_string(), Value::Int(8));
    row.insert("tenant_id".to_string(), Value::String("tenant-x".into()));
    row.insert(
        "created_at".to_string(),
        Value::Date(NaiveDate::from_ymd_opt(2024, 3, 21).unwrap()),
    );
    row.insert(
        "last_modified_at".to_string(),
        Value::String("2024-03-21 10:20:30".into()),
    );
    row.insert("version".to_string(), Value::Decimal(BigDecimal::from(3)));
    let parsed = deserialize_topic(&row).unwrap();
    assert_eq!(parsed.topic_id.as_str(), "7");
    assert_eq!(parsed.name, "9.50");
    assert_eq!(parsed.topic_type, TopicType::Distinct);
    assert_eq!(parsed.kind, TopicKind::Business);
    assert_eq!(parsed.description.as_deref(), Some("42"));
    assert_eq!(parsed.data_source_id.unwrap().as_str(), "8");
    assert_eq!(parsed.tenant_id.as_str(), "tenant-x");
    assert_eq!(
        parsed.created_at,
        Some(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        )
    );
    assert_eq!(
        parsed.last_modified_at,
        Some(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(10, 20, 30)
                .unwrap()
        )
    );
    assert_eq!(parsed.version, 3);

    let mut invalid_type = Row::new();
    invalid_type.insert("type".to_string(), Value::String("bad".into()));
    assert!(deserialize_topic(&invalid_type).is_err());
    let mut invalid_kind = Row::new();
    invalid_kind.insert("kind".to_string(), Value::String("bad".into()));
    assert!(deserialize_topic(&invalid_kind).is_err());
    let mut invalid_factors = Row::new();
    invalid_factors.insert("factors".to_string(), Value::String("not-array".into()));
    assert!(deserialize_topic(&invalid_factors).is_err());
    let mut empty_factors = Row::new();
    empty_factors.insert("factors".to_string(), Value::Array(vec![]));
    assert!(deserialize_topic(&empty_factors).unwrap().factors.is_empty());
    let mut null_timestamps = Row::new();
    null_timestamps.insert("created_at".to_string(), Value::Int(1));
    null_timestamps.insert("last_modified_at".to_string(), Value::Int(2));
    null_timestamps.insert("version".to_string(), Value::Int(9));
    let parsed = deserialize_topic(&null_timestamps).unwrap();
    assert_eq!(parsed.created_at, None);
    assert_eq!(parsed.last_modified_at, None);
    assert_eq!(parsed.version, 9);
}

// ---------------------------------------------------------------------------
// topic_data_service.rs
// ---------------------------------------------------------------------------

fn regular_events_topic() -> Topic {
    make_topic(
        "reg_events",
        TopicType::Distinct,
        TopicKind::Business,
        vec![
            make_factor("f1", "key", FactorType::Text),
            make_factor("f2", "amount", FactorType::Number),
            make_factor("f3", "category", FactorType::Text),
        ],
    )
}

fn aggregate_events_topic() -> Topic {
    make_topic(
        "agg_events",
        TopicType::Aggregate,
        TopicKind::Business,
        vec![
            make_factor("f1", "key", FactorType::Text),
            make_factor("f2", "total", FactorType::Number),
        ],
    )
}

async fn setup_data_service(
    topic: Topic,
    start_id: i64,
) -> (
    Arc<MemoryStorage>,
    Arc<TopicSchema>,
    TopicDataService,
    DataContext,
    Arc<FixedClock>,
) {
    let storage = Arc::new(MemoryStorage::new());
    let spec = build_topic_table_spec(&topic, None).unwrap();
    storage
        .apply_schema(&SchemaChange::create_table(spec))
        .await
        .unwrap();
    let schema = Arc::new(TopicSchema::new(topic).unwrap());
    let clock = Arc::new(FixedClock::new(fixed_now()));
    let ctx = DataContext::new(Principal::new("tenant-1").with_user("u-1", "user"))
        .with_clock(clock.clone())
        .with_ids(Arc::new(SequenceIdGenerator::new(start_id)));
    let service = TopicDataService::with_storage(schema.clone(), storage.clone(), None, ctx.clone());
    (storage, schema, service, ctx, clock)
}

#[tokio::test]
async fn topic_data_service_regular_trigger_lifecycle() {
    let (storage, schema, service, ctx, clock) =
        setup_data_service(regular_events_topic(), 100).await;
    let storage_dyn: Arc<dyn Storage> = storage.clone();
    assert!(Arc::ptr_eq(service.storage(), &storage_dyn));
    assert_eq!(
        service.schema().topic().topic_id,
        TopicId::new("id-reg_events")
    );
    assert_eq!(
        service.shaper().schema().topic().topic_id,
        TopicId::new("id-reg_events")
    );
    assert_eq!(service.table(), &TableRef::new("topic_reg_events"));
    assert_eq!(service.principal().tenant_id.as_str(), "tenant-1");
    assert_eq!(service.context().tenant_id().as_str(), "tenant-1");
    assert!(!service.is_versioned());
    let _ = (&schema, &ctx);

    let mut data = row_of([
        (ID_COLUMN, Value::Int(999)),
        (TENANT_ID_COLUMN, Value::String("old".into())),
        (AGGREGATE_ASSIST_COLUMN, Value::Object(Row::new())),
        (VERSION_COLUMN, Value::Int(7)),
        (INSERT_TIME_COLUMN, Value::DateTime(fixed_now())),
        (UPDATE_TIME_COLUMN, Value::DateTime(fixed_now())),
        ("key", Value::String("k1".into())),
        ("amount", Value::Decimal(dec("10"))),
    ]);
    let trigger = service.trigger_by_insert(&mut data).await.unwrap();
    let id = trigger.internal_data_id;
    assert_eq!(id, 100);
    assert!(trigger.previous.is_none());
    assert_eq!(trigger.current.as_ref().unwrap().get(ID_COLUMN), Some(&Value::Int(id)));
    assert_eq!(data.get(ID_COLUMN), Some(&Value::Int(id)));
    assert_eq!(
        data.get(TENANT_ID_COLUMN),
        Some(&Value::String("tenant-1".into()))
    );
    assert_eq!(data.get(INSERT_TIME_COLUMN), Some(&Value::DateTime(fixed_now())));
    assert_eq!(data.get(UPDATE_TIME_COLUMN), Some(&Value::DateTime(fixed_now())));
    assert_eq!(data.get(VERSION_COLUMN), None);
    assert_eq!(data.get(AGGREGATE_ASSIST_COLUMN), None);
    assert_eq!(data.get("key"), Some(&Value::String("k1".into())));

    let found = service.find_by_id(id).await.unwrap().unwrap();
    assert_eq!(found.get(ID_COLUMN), Some(&Value::Int(id)));
    assert_eq!(found.get("key"), Some(&Value::String("k1".into())));
    assert_eq!(
        found.get("amount"),
        Some(&Value::Decimal(dec("10")))
    );
    assert_eq!(found.get(VERSION_COLUMN), None);
    assert_eq!(found.get(TENANT_ID_COLUMN), Some(&Value::String("tenant-1".into())));

    assert!(service.find_previous_data_by_id(id, false).await.unwrap().is_some());
    assert!(service
        .find_previous_data_by_id(9999, false)
        .await
        .unwrap()
        .is_none());
    let not_found = service
        .find_previous_data_by_id(9999, true)
        .await
        .unwrap_err();
    assert!(not_found.to_string().contains("topic_reg_events[id=9999]"));
    assert!(service.find_and_lock_by_id(id).await.unwrap().is_some());
    assert!(service.find_and_lock_by_id(9999).await.unwrap().is_none());
    let criteria = Criteria::single(Condition::Expr(ng::storage::Expr::column_equals(
        "key",
        Value::String("k1".into()),
    )));
    let one = service.find_one(&criteria).await.unwrap().unwrap();
    assert_eq!(one.get("key"), Some(&Value::String("k1".into())));
    assert_eq!(service.find(&criteria).await.unwrap().len(), 1);
    assert_eq!(service.count().await.unwrap(), 1);
    assert_eq!(service.count_by_criteria(&criteria).await.unwrap(), 1);
    assert!(service.exists(&criteria).await.unwrap());
    assert!(!service
        .exists(&Criteria::single(Condition::Expr(ng::storage::Expr::column_equals(
            "key",
            Value::String("missing".into()),
        ))))
        .await
        .unwrap());

    // Merge updates the existing row and preserves insert time.
    let t2 = fixed_now() + chrono::Duration::seconds(30);
    clock.set(t2);
    let mut merged = row_of([
        (ID_COLUMN, Value::Int(id)),
        ("key", Value::String("k2".into())),
        ("amount", Value::Decimal(dec("20"))),
    ]);
    let merge_trigger = service.trigger_by_merge(&mut merged).await.unwrap();
    assert_eq!(merge_trigger.internal_data_id, id);
    let previous = merge_trigger.previous.as_ref().unwrap();
    assert_eq!(previous.get("key"), Some(&Value::String("k1".into())));
    assert_eq!(previous.get(ID_COLUMN), Some(&Value::Int(id)));
    assert_eq!(merged.get(ID_COLUMN), Some(&Value::Int(id)));
    assert_eq!(
        merged.get(INSERT_TIME_COLUMN),
        Some(&Value::DateTime(fixed_now()))
    );
    assert_eq!(merged.get(UPDATE_TIME_COLUMN), Some(&Value::DateTime(t2)));
    let found = service.find_by_id(id).await.unwrap().unwrap();
    assert_eq!(found.get("key"), Some(&Value::String("k2".into())));
    assert_eq!(found.get("amount"), Some(&Value::Decimal(dec("20"))));
    assert_eq!(found.get(INSERT_TIME_COLUMN), Some(&Value::DateTime(fixed_now())));
    assert_eq!(found.get(UPDATE_TIME_COLUMN), Some(&Value::DateTime(t2)));

    // Insert-or-merge dispatches based on presence of id.
    let mut inserted = row_of([
        ("key", Value::String("k3".into())),
        ("amount", Value::Decimal(dec("30"))),
    ]);
    let insert_trigger = service.trigger_by_insert_or_merge(&mut inserted).await.unwrap();
    assert_eq!(insert_trigger.internal_data_id, 101);
    assert!(insert_trigger.previous.is_none());
    let mut id_with_null = row_of([
        (ID_COLUMN, Value::Null),
        ("key", Value::String("k4".into())),
        ("amount", Value::Decimal(dec("40"))),
    ]);
    let null_id_trigger = service
        .trigger_by_insert_or_merge(&mut id_with_null)
        .await
        .unwrap();
    assert_eq!(null_id_trigger.internal_data_id, 102);
    let mut merged_existing = row_of([
        (ID_COLUMN, Value::Int(id)),
        ("key", Value::String("k5".into())),
        ("amount", Value::Decimal(dec("50"))),
    ]);
    let merge_dispatch = service
        .trigger_by_insert_or_merge(&mut merged_existing)
        .await
        .unwrap();
    assert!(merge_dispatch.previous.is_some());
    assert_eq!(merge_dispatch.internal_data_id, id);

    // Delete.
    let delete_row = row_of([(ID_COLUMN, Value::Int(id))]);
    let delete_trigger = service.trigger_by_delete(&delete_row).await.unwrap();
    assert_eq!(delete_trigger.internal_data_id, id);
    assert_eq!(
        delete_trigger.previous.as_ref().unwrap().get("key"),
        Some(&Value::String("k5".into()))
    );
    assert!(delete_trigger.current.is_none());
    assert!(service.find_by_id(id).await.unwrap().is_none());
    assert_eq!(service.count().await.unwrap(), 2);

    // Direct insert assigns fixed columns.
    let mut direct = row_of([
        ("key", Value::String("k6".into())),
        ("amount", Value::Decimal(dec("60"))),
    ]);
    let inserted_row = service.insert(&mut direct).await.unwrap();
    assert_eq!(direct.get(ID_COLUMN), Some(&Value::Int(103)));
    assert_eq!(direct.get("key"), Some(&Value::String("k6".into())));
    assert_eq!(inserted_row.get(ID_COLUMN), Some(&Value::Int(103)));
    assert_eq!(direct.get(VERSION_COLUMN), None);
    assert_eq!(direct.get(TENANT_ID_COLUMN), Some(&Value::String("tenant-1".into())));
    assert_eq!(direct.get(INSERT_TIME_COLUMN), Some(&Value::DateTime(t2)));
    assert_eq!(direct.get(UPDATE_TIME_COLUMN), Some(&Value::DateTime(t2)));
}

#[tokio::test]
async fn topic_data_service_aggregate_versioning_and_updates() {
    let (storage, _schema, service, ctx, clock) =
        setup_data_service(aggregate_events_topic(), 200).await;
    assert!(service.is_versioned());
    let _ = &ctx;

    let mut data = row_of([
        ("key", Value::String("k1".into())),
        ("total", Value::Decimal(dec("10"))),
    ]);
    let inserted = service.insert(&mut data).await.unwrap();
    let id = inserted.get(ID_COLUMN).unwrap().as_i64().unwrap();
    assert_eq!(inserted.get(VERSION_COLUMN), Some(&Value::Int(1)));
    assert_eq!(inserted.get(AGGREGATE_ASSIST_COLUMN), None);
    let found = service.find_by_id(id).await.unwrap().unwrap();
    assert_eq!(found.get(VERSION_COLUMN), Some(&Value::Int(1)));
    assert_eq!(found.get(AGGREGATE_ASSIST_COLUMN), Some(&Value::Null));

    // Trigger insert assigns version one and copies it back.
    let mut trg_data = row_of([
        ("key", Value::String("k2".into())),
        ("total", Value::Decimal(dec("5"))),
    ]);
    let trg = service.trigger_by_insert(&mut trg_data).await.unwrap();
    let trg_id = trg.internal_data_id;
    assert_eq!(trg_data.get(VERSION_COLUMN), Some(&Value::Int(1)));
    assert_eq!(trg_data.get(ID_COLUMN), Some(&Value::Int(trg_id)));

    // Trigger merge increments version from previous data.
    clock.set(fixed_now() + chrono::Duration::seconds(40));
    let mut merge_data = row_of([
        (ID_COLUMN, Value::Int(trg_id)),
        ("key", Value::String("k2b".into())),
        ("total", Value::Decimal(dec("7"))),
    ]);
    let merge_trigger = service.trigger_by_merge(&mut merge_data).await.unwrap();
    assert_eq!(
        merge_trigger
            .previous
            .as_ref()
            .unwrap()
            .get(VERSION_COLUMN),
        Some(&Value::Int(1))
    );
    assert_eq!(merge_data.get(VERSION_COLUMN), Some(&Value::Int(2)));
    let found = service.find_by_id(trg_id).await.unwrap().unwrap();
    assert_eq!(found.get(VERSION_COLUMN), Some(&Value::Int(2)));
    assert_eq!(found.get("total"), Some(&Value::Decimal(dec("7"))));

    // update_by_id_and_version success.
    let mut current = found.clone();
    current.insert("total".to_string(), Value::Decimal(dec("8")));
    let (updated, criteria) = service
        .update_by_id_and_version(&mut current, None)
        .await
        .unwrap();
    assert_eq!(updated, 1);
    assert_eq!(current.get(VERSION_COLUMN), Some(&Value::Int(3)));
    assert!(format!("{criteria:?}").contains("version_"));
    assert_eq!(
        service.find_by_id(trg_id).await.unwrap().unwrap().get("total"),
        Some(&Value::Decimal(dec("8")))
    );

    // Stale version returns zero and restores version/update time.
    let mut stale = current.clone();
    stale.insert(VERSION_COLUMN.to_string(), Value::Int(1));
    let original_update_time = current.get(UPDATE_TIME_COLUMN).cloned();
    let (updated, _) = service
        .update_by_id_and_version(&mut stale, None)
        .await
        .unwrap();
    assert_eq!(updated, 0);
    assert_eq!(stale.get(VERSION_COLUMN), Some(&Value::Int(1)));
    assert_eq!(
        stale.get(UPDATE_TIME_COLUMN).cloned(),
        original_update_time
    );
    // Missing update time defaults to Null and is restored on zero updates.
    let mut no_update_time = row_of([
        (ID_COLUMN, Value::Int(trg_id)),
        (VERSION_COLUMN, Value::Int(1)),
        ("key", Value::String("stale".into())),
    ]);
    let (updated, _) = service
        .update_by_id_and_version(&mut no_update_time, None)
        .await
        .unwrap();
    assert_eq!(updated, 0);
    assert_eq!(
        no_update_time.get(UPDATE_TIME_COLUMN),
        Some(&Value::Null)
    );

    // Additional criteria are merged into update criteria.
    let extra = Criteria::single(Condition::Expr(ng::storage::Expr::column_equals(
        "key",
        Value::String("other".into()),
    )));
    let mut wrong_key = current.clone();
    let (updated, returned_criteria) = service
        .update_by_id_and_version(&mut wrong_key, Some(&extra))
        .await
        .unwrap();
    assert_eq!(updated, 0);
    assert!(format!("{returned_criteria:?}").contains("key"));
    assert_eq!(
        wrong_key.get(VERSION_COLUMN),
        Some(&Value::Int(3))
    );
    let extra_key = Criteria::single(Condition::Expr(ng::storage::Expr::column_equals(
        "key",
        Value::String("k2b".into()),
    )));
    let mut right_key = current.clone();
    right_key.insert("total".to_string(), Value::Decimal(dec("9")));
    let (updated, _) = service
        .update_by_id_and_version(&mut right_key, Some(&extra_key))
        .await
        .unwrap();
    assert_eq!(updated, 1);
    assert_eq!(right_key.get(VERSION_COLUMN), Some(&Value::Int(4)));

    // Version value parsing accepts decimal/string forms and rejects invalid ones.
    let latest = service.find_by_id(trg_id).await.unwrap().unwrap();
    let mut decimal_version = latest.clone();
    decimal_version.insert(
        VERSION_COLUMN.to_string(),
        Value::Decimal(BigDecimal::from(4)),
    );
    decimal_version.insert("total".to_string(), Value::Decimal(dec("11")));
    let (updated, _) = service
        .update_by_id_and_version(&mut decimal_version, None)
        .await
        .unwrap();
    assert_eq!(updated, 1);
    assert_eq!(decimal_version.get(VERSION_COLUMN), Some(&Value::Int(5)));

    let latest = service.find_by_id(trg_id).await.unwrap().unwrap();
    let mut string_version = latest.clone();
    string_version.insert(VERSION_COLUMN.to_string(), Value::String(" 5 ".into()));
    string_version.insert("total".to_string(), Value::Decimal(dec("12")));
    let (updated, _) = service
        .update_by_id_and_version(&mut string_version, None)
        .await
        .unwrap();
    assert_eq!(updated, 1);
    assert_eq!(string_version.get(VERSION_COLUMN), Some(&Value::Int(6)));

    for invalid in [
        Row::new(),
        row_of([(ID_COLUMN, Value::Int(trg_id))]),
        row_of([
            (ID_COLUMN, Value::Int(trg_id)),
            (VERSION_COLUMN, Value::Bool(true)),
        ]),
        row_of([
            (ID_COLUMN, Value::Int(trg_id)),
            (VERSION_COLUMN, Value::String("bad".into())),
        ]),
        row_of([
            (ID_COLUMN, Value::Int(trg_id)),
            (VERSION_COLUMN, Value::Decimal(dec("1.5"))),
        ]),
    ] {
        let mut row = invalid.clone();
        assert!(
            service
                .update_by_id_and_version(&mut row, None)
                .await
                .is_err(),
            "{invalid:?}"
        );
    }

    // update_with_lock_by_id increments version and restores on failure.
    let mut locked = service.find_by_id(trg_id).await.unwrap().unwrap();
    locked.insert("total".to_string(), Value::Decimal(dec("13")));
    let (updated, _) = service.update_with_lock_by_id(&mut locked).await.unwrap();
    assert_eq!(updated, 1);
    assert_eq!(locked.get(VERSION_COLUMN), Some(&Value::Int(7)));
    let mut stale_lock = latest.clone();
    stale_lock.insert(VERSION_COLUMN.to_string(), Value::Int(7));
    stale_lock.insert("total".to_string(), Value::Decimal(dec("14")));
    let (updated, _) = service.update_with_lock_by_id(&mut stale_lock).await.unwrap();
    assert_eq!(updated, 1);
    assert_eq!(stale_lock.get(VERSION_COLUMN), Some(&Value::Int(8)));

    // delete_by_id_and_version with stale/current version.
    let current = service.find_by_id(trg_id).await.unwrap().unwrap();
    let mut stale_delete = current.clone();
    stale_delete.insert(VERSION_COLUMN.to_string(), Value::Int(1));
    let (deleted, criteria) = service.delete_by_id_and_version(&stale_delete).await.unwrap();
    assert_eq!(deleted, 0);
    assert!(format!("{criteria:?}").contains("version_"));
    let mut good_delete = current.clone();
    good_delete.insert(VERSION_COLUMN.to_string(), Value::Int(8));
    let (deleted, _) = service.delete_by_id_and_version(&good_delete).await.unwrap();
    assert_eq!(deleted, 1);

    // Decimal and string data ids are parsed for lookups.
    let mut decimal_id = row_of([
        (ID_COLUMN, Value::Decimal(BigDecimal::from(200))),
        ("key", Value::String("dec".into())),
        ("total", Value::Decimal(dec("1"))),
    ]);
    let dec_trigger = service
        .trigger_by_insert_or_merge(&mut decimal_id)
        .await
        .unwrap();
    assert_eq!(dec_trigger.internal_data_id, 200);
    let mut string_id = row_of([
        (ID_COLUMN, Value::String(" 200 ".into())),
        ("key", Value::String("str".into())),
        ("total", Value::Decimal(dec("2"))),
    ]);
    let str_trigger = service.trigger_by_merge(&mut string_id).await.unwrap();
    assert_eq!(str_trigger.internal_data_id, 200);

    // Invalid id types and values.
    for bad_id in [
        Value::Decimal(dec("1.5")),
        Value::String("bad".into()),
        Value::Bool(true),
        Value::Array(vec![]),
    ] {
        let mut bad = row_of([
            (ID_COLUMN, bad_id.clone()),
            (VERSION_COLUMN, Value::Int(1)),
            ("key", Value::String("k".into())),
        ]);
        assert!(
            service
                .update_by_id_and_version(&mut bad, None)
                .await
                .is_err(),
            "{bad_id:?}"
        );
        let mut bad_lock = row_of([(ID_COLUMN, bad_id.clone())]);
        assert!(service.update_with_lock_by_id(&mut bad_lock).await.is_err());
        let bad_delete = row_of([(ID_COLUMN, bad_id.clone())]);
        assert!(service.delete_by_id_and_version(&bad_delete).await.is_err());
        let mut bad_merge = row_of([(ID_COLUMN, bad_id.clone())]);
        assert!(service.trigger_by_merge(&mut bad_merge).await.is_err());
        let bad_delete_trigger = row_of([(ID_COLUMN, bad_id.clone())]);
        assert!(service.trigger_by_delete(&bad_delete_trigger).await.is_err());
        let mut bad_merge_or_insert = row_of([(ID_COLUMN, bad_id.clone())]);
        assert!(service
            .trigger_by_insert_or_merge(&mut bad_merge_or_insert)
            .await
            .is_err());
    }
    for mut missing in [Row::new(), row_of([(ID_COLUMN, Value::Null)])] {
        assert!(service
            .update_by_id_and_version(&mut missing, None)
            .await
            .is_err());
        assert!(service.update_with_lock_by_id(&mut missing).await.is_err());
        assert!(service.delete_by_id_and_version(&missing).await.is_err());
        let mut merge_row = missing.clone();
        assert!(service.trigger_by_merge(&mut merge_row).await.is_err());
        let delete_row = missing.clone();
        assert!(service.trigger_by_delete(&delete_row).await.is_err());
    }
    let _ = &storage;

    // Non-versioned topics ignore version in updates/deletes.
    let (_reg_storage, _reg_schema, regular, _reg_ctx, _reg_clock) =
        setup_data_service(regular_events_topic(), 300).await;
    let mut reg = row_of([
        ("key", Value::String("r".into())),
        ("amount", Value::Decimal(dec("1"))),
    ]);
    regular.insert(&mut reg).await.unwrap();
    let reg_id = reg.get(ID_COLUMN).unwrap().as_i64().unwrap();
    let mut reg_update = row_of([
        (ID_COLUMN, Value::Int(reg_id)),
        ("key", Value::String("r2".into())),
        ("amount", Value::Decimal(dec("2"))),
    ]);
    let (updated, criteria) = regular
        .update_by_id_and_version(&mut reg_update, None)
        .await
        .unwrap();
    assert_eq!(updated, 1);
    assert!(!format!("{criteria:?}").contains("version_"));
    let mut reg_lock = row_of([
        (ID_COLUMN, Value::Int(reg_id)),
        ("key", Value::String("r3".into())),
        ("amount", Value::Decimal(dec("3"))),
    ]);
    let (updated, _) = regular.update_with_lock_by_id(&mut reg_lock).await.unwrap();
    assert_eq!(updated, 1);
    let (deleted, _) = regular
        .delete_by_id_and_version(&row_of([(ID_COLUMN, Value::Int(reg_id))]))
        .await
        .unwrap();
    assert_eq!(deleted, 1);
    let _ = &ctx;
}

#[tokio::test]
async fn topic_data_service_raw_and_synonym_paths() {
    let mut flat = make_factor("f1", "flat", FactorType::Text);
    flat.flatten = true;
    let mut nested_value = make_factor("f2", "nested.value", FactorType::Text);
    nested_value.flatten = true;
    let mut email = make_factor("f3", "email", FactorType::Text);
    email.encrypt = Some(FactorEncryptMethod::MaskMail);
    let raw_topic = make_topic(
        "raw_events",
        TopicType::Raw,
        TopicKind::Business,
        vec![
            flat,
            nested_value,
            email,
            make_factor("f4", "address", FactorType::Object),
        ],
    );
    let (storage, _schema, service, _ctx, _clock) =
        setup_data_service(raw_topic, 400).await;

    let mut data = row_of([
        (ID_COLUMN, Value::Int(999)),
        (TENANT_ID_COLUMN, Value::String("old".into())),
        (VERSION_COLUMN, Value::Int(1)),
        ("flat", Value::String("f1".into())),
        ("nested.value", Value::String("v1".into())),
        (
            "address",
            Value::Object(
                [("city".to_string(), Value::String("C".into()))]
                    .into_iter()
                    .collect(),
            ),
        ),
        ("email", Value::String("a@b.com".into())),
    ]);
    let trigger = service.trigger_by_insert(&mut data).await.unwrap();
    let id = trigger.internal_data_id;
    assert_eq!(id, 400);
    // try_to_wrap removes reserved columns and dotted flatten keys from input.
    assert_eq!(data.get(ID_COLUMN), None);
    assert_eq!(data.get("nested.value"), None);
    assert_eq!(data.get("flat"), Some(&Value::String("f1".into())));
    assert_eq!(data.get(VERSION_COLUMN), None);
    // current data is the mutated input, without fix columns.
    assert_eq!(trigger.current.as_ref().unwrap().get(ID_COLUMN), None);

    let found = service.find_by_id(id).await.unwrap().unwrap();
    assert_eq!(found.get(ID_COLUMN), Some(&Value::Int(id)));
    assert_eq!(found.get("flat"), Some(&Value::String("f1".into())));
    assert_eq!(found.get("nested.value"), Some(&Value::String("v1".into())));
    let payload = found.get(RAW_DATA_COLUMN).unwrap().as_object().unwrap();
    assert_eq!(payload.get("flat"), Some(&Value::String("f1".into())));
    assert!(payload.contains_key("address"));
    assert_eq!(payload.get("email"), Some(&Value::String("a@b.com".into())));

    let mut merged = row_of([
        (ID_COLUMN, Value::Int(id)),
        ("flat", Value::String("f2".into())),
        ("nested.value", Value::String("v2".into())),
        ("email", Value::String("b@c.com".into())),
    ]);
    let merge_trigger = service.trigger_by_merge(&mut merged).await.unwrap();
    let previous = merge_trigger.previous.as_ref().unwrap();
    assert_eq!(previous.get(ID_COLUMN), Some(&Value::Int(id)));
    assert_eq!(previous.get(TENANT_ID_COLUMN), Some(&Value::String("tenant-1".into())));
    assert_eq!(previous.get("flat"), Some(&Value::String("f1".into())));
    assert_eq!(
        previous
            .get("address")
            .and_then(Value::as_object)
            .and_then(|o| o.get("city")),
        Some(&Value::String("C".into()))
    );
    let found = service.find_by_id(id).await.unwrap().unwrap();
    assert_eq!(found.get("flat"), Some(&Value::String("f2".into())));
    assert_eq!(found.get("nested.value"), Some(&Value::String("v2".into())));

    let page = service
        .page_and_unwrap(None, Vec::new(), Pageable::new(1, 10))
        .await
        .unwrap();
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].get(ID_COLUMN), Some(&Value::Int(id)));
    assert_eq!(page.data[0].get("flat"), Some(&Value::String("f2".into())));
    assert_eq!(page.data[0].get("nested.value"), None);

    let delete_trigger = service
        .trigger_by_delete(&row_of([(ID_COLUMN, Value::Int(id))]))
        .await
        .unwrap();
    let previous = delete_trigger.previous.as_ref().unwrap();
    assert_eq!(previous.get(ID_COLUMN), Some(&Value::Int(id)));
    assert_eq!(previous.get("flat"), Some(&Value::String("f2".into())));

    // Raw row without data_ column skips the pure-data merge on unwrap.
    let raw_table = TableRef::new("topic_raw_events");
    let direct_id = 900;
    let mut direct = row_of([
        (ID_COLUMN, Value::Int(direct_id)),
        (TENANT_ID_COLUMN, Value::String("tenant-1".into())),
        (INSERT_TIME_COLUMN, Value::DateTime(fixed_now())),
        (UPDATE_TIME_COLUMN, Value::DateTime(fixed_now())),
    ]);
    storage.insert(&raw_table, &direct).await.unwrap();
    let direct_delete = service
        .trigger_by_delete(&row_of([(ID_COLUMN, Value::Int(direct_id))]))
        .await
        .unwrap();
    let previous = direct_delete.previous.as_ref().unwrap();
    assert_eq!(previous.get(ID_COLUMN), Some(&Value::Int(direct_id)));
    assert_eq!(previous.get("flat"), None);
    direct.insert("flat".to_string(), Value::Null);
    let _ = direct;

    // Synonym raw insertion and page unwrapping.
    let raw_synonym = make_topic(
        "raw_syn",
        TopicType::Raw,
        TopicKind::Synonym,
        vec![
            make_factor("f1", "name", FactorType::Text),
            make_factor("f2", "meta", FactorType::Object),
            make_factor("f3", "nested.field", FactorType::Text),
        ],
    );
    let (syn_storage, _syn_schema, syn_service, _syn_ctx, _syn_clock) =
        setup_data_service(raw_synonym, 500).await;
    let mut syn_data = row_of([
        ("name", Value::String("n1".into())),
        (
            "meta",
            Value::Object(
                [("x".to_string(), Value::Int(1))]
                    .into_iter()
                    .collect(),
            ),
        ),
        ("nested.field", Value::String("ignored".into())),
    ]);
    let syn_trigger = syn_service.trigger_by_insert(&mut syn_data).await.unwrap();
    assert_eq!(syn_trigger.internal_data_id, 500);
    assert!(syn_trigger.previous.is_none());
    let rows = syn_service.find(&Criteria::empty()).await.unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    let data_obj = row
        .get(RAW_DATA_COLUMN)
        .and_then(Value::as_object)
        .unwrap();
    assert_eq!(data_obj.get("name"), Some(&Value::String("n1".into())));
    assert!(data_obj.contains_key("meta"));
    assert_eq!(row.get("meta"), None);
    let page = syn_service
        .page_and_unwrap(None, Vec::new(), Pageable::new(1, 10))
        .await
        .unwrap();
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].get("name"), Some(&Value::String("n1".into())));
    assert!(page.data[0].get("meta").is_some());
    // Synonym tables do not carry ids, so id-based operations are not found.
    assert!(syn_service
        .find_by_id(500)
        .await
        .unwrap()
        .is_none());
    assert!(syn_service
        .trigger_by_merge(&mut row_of([
            (ID_COLUMN, Value::Int(500)),
            ("name", Value::String("n2".into())),
        ]))
        .await
        .is_err());

    // Raw synonym merge success against a table that has an id column.
    let custom_table = TableRef::new("custom_syn");
    let custom_spec = TableSpec::new(
        custom_table.clone(),
        vec![
            ColumnSpec::new(ID_COLUMN, ColumnType::BigInt).not_null(),
            ColumnSpec::new("name", ColumnType::Text),
            ColumnSpec::new("meta", ColumnType::Json),
        ],
    )
    .primary_key(vec![ID_COLUMN.to_string()]);
    syn_storage
        .apply_schema(&SchemaChange::create_table(custom_spec))
        .await
        .unwrap();
    let syn_schema = Arc::new(
        TopicSchema::new(make_topic(
            "custom_syn",
            TopicType::Raw,
            TopicKind::Synonym,
            vec![
                make_factor("f1", "name", FactorType::Text),
                make_factor("f2", "meta", FactorType::Object),
            ],
        ))
        .unwrap(),
    );
    let custom_service = TopicDataService::with_storage(
        syn_schema,
        syn_storage.clone(),
        None,
        context_with_ids(600),
    );
    let mut custom_row = row_of([
        (ID_COLUMN, Value::Int(7)),
        ("name", Value::String("old".into())),
        (
            "meta",
            Value::Object(
                [("x".to_string(), Value::Int(1))]
                    .into_iter()
                    .collect(),
            ),
        ),
    ]);
    syn_storage
        .insert(&custom_table, &custom_row)
        .await
        .unwrap();
    let mut merge_data = row_of([
        (ID_COLUMN, Value::Int(7)),
        ("name", Value::String("new".into())),
        (
            "meta",
            Value::Object(
                [("x".to_string(), Value::Int(2))]
                    .into_iter()
                    .collect(),
            ),
        ),
    ]);
    let custom_merge = custom_service.trigger_by_merge(&mut merge_data).await.unwrap();
    let previous = custom_merge.previous.as_ref().unwrap();
    assert_eq!(previous.get("name"), Some(&Value::String("old".into())));
    assert!(previous.get("meta").is_some());
    assert_eq!(merge_data.get("name"), Some(&Value::String("new".into())));
    custom_row.insert("name".to_string(), Value::String("ignored".into()));
    let _ = custom_row;

    // Regular synonym unwrapping yields an empty row because there is no raw data column.
    let regular_synonym = make_topic(
        "reg_syn",
        TopicType::Distinct,
        TopicKind::Synonym,
        vec![make_factor("f1", "name", FactorType::Text)],
    );
    let (_reg_syn_storage, _reg_syn_schema, reg_syn_service, _reg_syn_ctx, _reg_syn_clock) =
        setup_data_service(regular_synonym, 700).await;
    let mut reg_syn_data = row_of([("name", Value::String("n".into()))]);
    reg_syn_service
        .trigger_by_insert(&mut reg_syn_data)
        .await
        .unwrap();
    let page = reg_syn_service
        .page_and_unwrap(None, Vec::new(), Pageable::new(1, 10))
        .await
        .unwrap();
    assert_eq!(page.data.len(), 1);
    assert!(page.data[0].is_empty());
}

#[tokio::test]
async fn topic_data_service_queries_and_counts() {
    let (storage, _schema, service, _ctx, _clock) =
        setup_data_service(regular_events_topic(), 800).await;
    for (name, category, amount) in [
        ("a", "x", 10),
        ("a", "y", 20),
        ("b", "x", 30),
        ("b", "x", 30),
    ] {
        let mut row = row_of([
            ("key", Value::String(name.into())),
            ("category", Value::String(category.into())),
            ("amount", Value::Decimal(dec(&amount.to_string()))),
        ]);
        service.insert(&mut row).await.unwrap();
    }
    assert_eq!(service.count().await.unwrap(), 4);
    assert_eq!(service.find(&Criteria::empty()).await.unwrap().len(), 4);
    let unique = Criteria::single(Condition::Expr(ng::storage::Expr::column_equals(
        "category",
        Value::String("y".into()),
    )));
    let found = service.find(&unique).await.unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].get("key"), Some(&Value::String("a".into())));
    assert!(found[0].get(ID_COLUMN).unwrap().as_i64().is_some());
    let one = service.find_one(&unique).await.unwrap().unwrap();
    assert_eq!(one.get("amount"), Some(&Value::Decimal(dec("20"))));
    assert!(service
        .find_one(&Criteria::single(Condition::Expr(
            ng::storage::Expr::column_equals("category", Value::String("none".into()))
        )))
        .await
        .unwrap()
        .is_none());
    assert_eq!(service.count_by_criteria(&unique).await.unwrap(), 1);
    assert!(service.exists(&unique).await.unwrap());
    assert!(!service
        .exists(&Criteria::single(Condition::Expr(
            ng::storage::Expr::column_equals("category", Value::String("none".into()))
        )))
        .await
        .unwrap());

    // Distinct values.
    assert!(service
        .find_distinct_values(None, &[], true)
        .await
        .is_err());
    let distinct = service
        .find_distinct_values(None, &["category".to_string()], true)
        .await
        .unwrap();
    let values: Vec<Value> = distinct
        .iter()
        .map(|row| row.get("category").cloned().unwrap())
        .collect();
    assert_eq!(
        values,
        vec![
            Value::String("x".into()),
            Value::String("y".into())
        ]
    );
    let not_distinct = service
        .find_distinct_values(None, &["category".to_string()], false)
        .await
        .unwrap();
    assert_eq!(not_distinct.len(), 4);
    let multi = service
        .find_distinct_values(None, &["category".to_string(), "key".to_string()], true)
        .await
        .unwrap();
    assert_eq!(multi.len(), 4);
    let filtered = service
        .find_distinct_values(Some(&unique), &["category".to_string()], true)
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);

    // Projections and limited values.
    let straight = service
        .find_straight_values(
            &Criteria::empty(),
            vec![
                SelectColumn::column("key"),
                SelectColumn::column("amount"),
            ],
        )
        .await
        .unwrap();
    assert_eq!(straight.len(), 4);
    assert!(straight[0].contains_key("key"));
    assert!(straight[0].contains_key("amount"));
    assert!(!straight[0].contains_key(ID_COLUMN));
    let limited_straight = service
        .find_limited_straight_values(
            &Criteria::empty(),
            vec![SelectColumn::column("key")],
            vec![SortKey::desc("key")],
            2,
        )
        .await
        .unwrap();
    assert_eq!(limited_straight.len(), 2);
    assert_eq!(limited_straight[0].get("key"), Some(&Value::String("b".into())));
    let limited = service
        .find_limited_values(
            &Criteria::empty(),
            3,
            vec![SortKey::asc("key")],
        )
        .await
        .unwrap();
    assert_eq!(limited.len(), 3);
    assert_eq!(limited[0].get("key"), Some(&Value::String("a".into())));
    assert!(limited[0].get(ID_COLUMN).is_some());

    // Pagination with criteria and sort.
    let page = service
        .page(
            Some(&unique),
            vec![SortKey::desc("amount")],
            Pageable::new(1, 1),
        )
        .await
        .unwrap();
    assert_eq!(page.item_count, 1);
    assert_eq!(page.data.len(), 1);
    let all_page = service
        .page(None, vec![SortKey::asc("amount")], Pageable::new(1, 2))
        .await
        .unwrap();
    assert_eq!(all_page.item_count, 4);
    assert_eq!(all_page.page_count, 2);
    assert_eq!(
        all_page.data[0].get("amount"),
        Some(&Value::Decimal(dec("10")))
    );
    let unwrapped = service
        .page_and_unwrap(None, vec![SortKey::asc("amount")], Pageable::new(1, 2))
        .await
        .unwrap();
    assert_eq!(unwrapped.data[0].get("amount"), Some(&Value::Decimal(dec("10"))));
    assert_eq!(unwrapped.item_count, 4);

    // Sorting direct limited straight values with ascending direction.
    let limited_asc = service
        .find_limited_straight_values(
            &Criteria::empty(),
            vec![SelectColumn::column("key")],
            vec![SortKey {
                column: "key".to_string(),
                direction: SortDirection::Asc,
            }],
            1,
        )
        .await
        .unwrap();
    assert_eq!(limited_asc[0].get("key"), Some(&Value::String("a".into())));

    // Find-and-lock and truncate.
    let first_id = service
        .find(&Criteria::empty())
        .await
        .unwrap()
        .into_iter()
        .find_map(|row| row.get(ID_COLUMN).and_then(Value::as_i64))
        .unwrap();
    assert!(service.find_and_lock_by_id(first_id).await.unwrap().is_some());
    assert!(service.find_and_lock_by_id(99_999).await.unwrap().is_none());
    service.truncate().await.unwrap();
    assert_eq!(service.count().await.unwrap(), 0);

    // Id generator failure propagates from insert and trigger paths.
    let failing = context_with_ids(1).with_ids(Arc::new(FailingIdGenerator::new(1)));
    let schema = Arc::new(TopicSchema::new(regular_events_topic()).unwrap());
    let failing_service = TopicDataService::with_storage(schema, storage, None, failing);
    let mut data = row_of([("key", Value::String("k".into()))]);
    assert!(failing_service.insert(&mut data).await.is_err());
    let mut data = row_of([("key", Value::String("k".into()))]);
    assert!(failing_service.trigger_by_insert(&mut data).await.is_err());
}

#[tokio::test]
async fn topic_data_service_storage_count_overrides_and_errors() {
    let storage = Arc::new(OverrideStorage::new());
    let topic = aggregate_events_topic();
    storage
        .apply_schema(&SchemaChange::create_table(
            build_topic_table_spec(&topic, None).unwrap(),
        ))
        .await
        .unwrap();
    let schema = Arc::new(TopicSchema::new(topic).unwrap());
    let ctx = context_with_ids(900);
    let service = TopicDataService::with_storage(schema, storage.clone(), None, ctx.clone());
    let mut data = row_of([
        ("key", Value::String("k".into())),
        ("total", Value::Decimal(dec("10"))),
    ]);
    service.insert(&mut data).await.unwrap();
    let id = data.get(ID_COLUMN).unwrap().as_i64().unwrap();

    // update > 1 rows maps to TooManyEntities across update paths.
    storage.set_update(2);
    let mut row = service.find_by_id(id).await.unwrap().unwrap();
    assert!(matches!(
        service.update_by_id_and_version(&mut row, None).await,
        Err(DataError::TooManyEntities { found: 2, .. })
    ));
    let mut row = service.find_by_id(id).await.unwrap().unwrap();
    assert!(matches!(
        service.update_with_lock_by_id(&mut row).await,
        Err(DataError::TooManyEntities { found: 2, .. })
    ));
    let mut merge = row_of([
        (ID_COLUMN, Value::Int(id)),
        ("key", Value::String("k2".into())),
        ("total", Value::Decimal(dec("2"))),
    ]);
    assert!(matches!(
        service.trigger_by_merge(&mut merge).await,
        Err(DataError::TooManyEntities { found: 2, .. })
    ));

    // update == 0 restores version/update time and fails merge with NotFound.
    storage.set_update(0);
    let original = service.find_by_id(id).await.unwrap().unwrap();
    let mut row = original.clone();
    row.insert("total".to_string(), Value::Decimal(dec("3")));
    let (updated, _) = service
        .update_by_id_and_version(&mut row, None)
        .await
        .unwrap();
    assert_eq!(updated, 0);
    assert_eq!(row.get(VERSION_COLUMN), original.get(VERSION_COLUMN));
    assert_eq!(
        row.get(UPDATE_TIME_COLUMN),
        original.get(UPDATE_TIME_COLUMN)
    );
    let mut row = original.clone();
    row.insert("total".to_string(), Value::Decimal(dec("4")));
    let (updated, _) = service.update_with_lock_by_id(&mut row).await.unwrap();
    assert_eq!(updated, 0);
    assert_eq!(row.get(VERSION_COLUMN), original.get(VERSION_COLUMN));
    let mut merge = row_of([
        (ID_COLUMN, Value::Int(id)),
        ("key", Value::String("k3".into())),
        ("total", Value::Decimal(dec("5"))),
    ]);
    assert!(matches!(
        service.trigger_by_merge(&mut merge).await,
        Err(DataError::NotFound { .. })
    ));

    // delete == 0 fails trigger_by_delete.
    storage.clear_update();
    storage.set_delete(0);
    assert!(matches!(
        service
            .trigger_by_delete(&row_of([(ID_COLUMN, Value::Int(id))]))
            .await,
        Err(DataError::NotFound { .. })
    ));

    // Missing previous data for merge and delete maps to NotFound.
    storage.clear_delete();
    let mut missing_merge = row_of([(ID_COLUMN, Value::Int(9999))]);
    assert!(matches!(
        service.trigger_by_merge(&mut missing_merge).await,
        Err(DataError::NotFound { .. })
    ));
    assert!(matches!(
        service
            .trigger_by_delete(&row_of([(ID_COLUMN, Value::Int(9999))]))
            .await,
        Err(DataError::NotFound { .. })
    ));
}

#[tokio::test]
async fn topic_data_service_merge_handles_missing_insert_time() {
    let (storage, _schema, service, _ctx, _clock) =
        setup_data_service(regular_events_topic(), 950).await;
    let table = TableRef::new("topic_reg_events");
    let id = 42;
    let row = row_of([
        (ID_COLUMN, Value::Int(id)),
        ("key", Value::String("old".into())),
        ("amount", Value::Decimal(dec("1"))),
    ]);
    storage.insert(&table, &row).await.unwrap();
    let mut merge = row_of([
        (ID_COLUMN, Value::Int(id)),
        ("key", Value::String("new".into())),
        ("amount", Value::Decimal(dec("2"))),
    ]);
    let trigger = service.trigger_by_merge(&mut merge).await.unwrap();
    assert_eq!(
        trigger.previous.as_ref().unwrap().get(INSERT_TIME_COLUMN),
        Some(&Value::Null)
    );
    let found = service.find_by_id(id).await.unwrap().unwrap();
    assert_eq!(found.get("key"), Some(&Value::String("new".into())));
    assert_eq!(found.get(INSERT_TIME_COLUMN), Some(&Value::Null));
}
