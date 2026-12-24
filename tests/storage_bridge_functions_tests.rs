use std::sync::Arc;

use bigdecimal::BigDecimal;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};

use ng::data::DataError;
use ng::data::TopicSchema;
use ng::data::storage_bridge::variables::{
    PipelineVariables, get_value_from, split_variable_segments,
};
use ng::data::storage_bridge::{
    CompiledParameter, FactorLookup, compile_parameter, compile_storage_joint,
};
use ng::data::{DataContext, FixedClock, IdGenerator, Principal, SequenceIdGenerator};
use ng::model::{
    Factor, FactorId, FactorType, Parameter, ParameterComputeType, ParameterCondition,
    ParameterExpression, ParameterExpressionOperator, ParameterJoint, ParameterJointType, Row,
    Topic, TopicId, TopicKind, TopicType, Value,
};
use ng::storage::{ComputedLiteral, ComputedOp, Condition, Literal};

fn ask(vars: &Row, name: &str) -> Result<Value, DataError> {
    let segments = split_variable_segments(name);
    get_value_from(&segments, |first| vars.get(first).cloned(), |_| false)
}

fn vars_with(pairs: impl IntoIterator<Item = (&'static str, Value)>) -> Row {
    pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect()
}

fn context() -> DataContext {
    let fixed = NaiveDate::from_ymd_opt(2026, 1, 2)
        .unwrap()
        .and_hms_opt(3, 4, 5)
        .unwrap();
    DataContext::new(Principal::new("tenant-1"))
        .with_clock(Arc::new(FixedClock::new(fixed)))
        .with_ids(Arc::new(SequenceIdGenerator::new(100)))
}

fn no_lookup() -> impl FactorLookup {
    |_: &TopicId, _: &FactorId| -> Result<String, DataError> {
        Err(DataError::invalid_factor("no factors in test"))
    }
}

async fn evaluate(parameter: Parameter, variables: &PipelineVariables) -> Result<Value, DataError> {
    let lookup = no_lookup();
    let compiled: CompiledParameter = compile_parameter(&parameter, &lookup)?;
    compiled.evaluate(variables, &context()).await
}

fn constant(value: &str) -> Parameter {
    Parameter::Constant {
        conditional: false,
        on: None,
        value: Some(value.to_string()),
    }
}

fn expression(
    left: Parameter,
    operator: ParameterExpressionOperator,
    right: Option<Parameter>,
) -> ParameterCondition {
    ParameterCondition::Expression(ParameterExpression {
        left: Some(left),
        operator: Some(operator),
        right,
    })
}

#[test]
fn string_function_chain_matches_python_str_utils() {
    let vars = vars_with([
        ("name", Value::String("  Hello World  ".into())),
        ("text", Value::String("AbC-123".into())),
    ]);

    assert_eq!(
        ask(&vars, "name.&strip|&upper").unwrap(),
        Value::String("HELLO WORLD".into())
    );
    assert_eq!(
        ask(&vars, "name.&strip|&lower").unwrap(),
        Value::String("hello world".into())
    );
    assert_eq!(
        ask(&vars, "name.&strip|&slice(0,5)").unwrap(),
        Value::String("Hello".into())
    );
    assert_eq!(
        ask(&vars, "name.&strip|&slice(-5)").unwrap(),
        Value::String("World".into())
    );
    assert_eq!(
        ask(&vars, "name.&strip|&replace(l,L)|&slice(2,5)").unwrap(),
        Value::String("LLo".into())
    );
    assert_eq!(ask(&vars, "name.&strip|&len").unwrap(), Value::Int(11));
    assert_eq!(
        ask(&vars, "name.&strip|&find(World)").unwrap(),
        Value::Int(6)
    );
    assert_eq!(
        ask(&vars, "name.&strip|&index(World)").unwrap(),
        Value::Int(6)
    );
    assert_eq!(
        ask(&vars, "name.&strip|&startswith(Hello)").unwrap(),
        Value::Bool(true)
    );
    assert_eq!(
        ask(&vars, "name.&strip|&endswith(World)").unwrap(),
        Value::Bool(true)
    );
    assert_eq!(
        ask(&vars, "name.&strip|&contains(World)").unwrap(),
        Value::Bool(true)
    );
    assert_eq!(
        ask(&vars, "text.&split(-)").unwrap(),
        Value::Array(vec![
            Value::String("AbC".into()),
            Value::String("123".into())
        ])
    );
    assert_eq!(
        ask(&vars, "text.&replace(-,_)").unwrap(),
        Value::String("AbC_123".into())
    );
    assert_eq!(
        ask(&vars, "text.&slice(0,3)|&lower").unwrap(),
        Value::String("abc".into())
    );
    assert!(ask(&vars, "text.&index(zzz)").is_err());
    assert!(ask(&vars, "text.&slice(x)").is_err());
    assert!(ask(&vars, "text.&split()").is_ok());
}

#[test]
fn min_and_max_follow_python_type_rules() {
    let vars = vars_with([
        (
            "numbers",
            Value::Array(vec![
                Value::Int(10),
                Value::String("9".into()),
                Value::Decimal(BigDecimal::from(15)),
            ]),
        ),
        (
            "min_nulls",
            Value::Array(vec![Value::Int(1), Value::Null, Value::Int(2)]),
        ),
        (
            "dates",
            Value::Array(vec![
                Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()),
                Value::Date(NaiveDate::from_ymd_opt(2023, 5, 1).unwrap()),
                Value::Date(NaiveDate::from_ymd_opt(2024, 7, 8).unwrap()),
            ]),
        ),
        (
            "mixed_dates",
            Value::Array(vec![
                Value::DateTime(
                    NaiveDate::from_ymd_opt(2024, 1, 2)
                        .unwrap()
                        .and_hms_opt(10, 30, 0)
                        .unwrap(),
                ),
                Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()),
                Value::DateTime(
                    NaiveDate::from_ymd_opt(2024, 1, 1)
                        .unwrap()
                        .and_hms_opt(10, 30, 0)
                        .unwrap(),
                ),
            ]),
        ),
        (
            "times",
            Value::Array(vec![
                Value::Time(NaiveTime::from_hms_opt(10, 0, 0).unwrap()),
                Value::String("09:30:00".into()),
                Value::Time(NaiveTime::from_hms_opt(11, 0, 0).unwrap()),
            ]),
        ),
    ]);

    assert_eq!(
        ask(&vars, "numbers.&min").unwrap(),
        Value::Decimal(BigDecimal::from(9))
    );
    let numbers_with_null = vars_with([(
        "numbers",
        Value::Array(vec![Value::Int(10), Value::String("9".into()), Value::Null]),
    )]);
    assert_eq!(
        ask(&numbers_with_null, "numbers.&min").unwrap(),
        Value::Null
    );
    assert_eq!(
        ask(&numbers_with_null, "numbers.&max").unwrap(),
        Value::Decimal(BigDecimal::from(10))
    );
    assert_eq!(
        ask(&vars, "numbers.&max").unwrap(),
        Value::Decimal(BigDecimal::from(15))
    );
    assert_eq!(ask(&vars, "min_nulls.&min").unwrap(), Value::Null);
    assert_eq!(
        ask(&vars, "min_nulls.&max").unwrap(),
        Value::Decimal(BigDecimal::from(2))
    );
    assert_eq!(
        ask(&vars, "dates.&min").unwrap(),
        Value::Date(NaiveDate::from_ymd_opt(2023, 5, 1).unwrap())
    );
    assert_eq!(
        ask(&vars, "dates.&max").unwrap(),
        Value::Date(NaiveDate::from_ymd_opt(2024, 7, 8).unwrap())
    );
    assert_eq!(
        ask(&vars, "mixed_dates.&min").unwrap(),
        Value::Date(NaiveDate::from_ymd_opt(2024, 1, 1).unwrap())
    );
    assert_eq!(
        ask(&vars, "mixed_dates.&max").unwrap(),
        Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap())
    );
    assert_eq!(
        ask(&vars, "times.&min").unwrap(),
        Value::Time(NaiveTime::from_hms_opt(9, 30, 0).unwrap())
    );

    let mismatch = vars_with([(
        "mixed",
        Value::Array(vec![
            Value::Int(1),
            Value::Date(NaiveDate::from_ymd_opt(2024, 1, 1).unwrap()),
        ]),
    )]);
    assert!(ask(&mismatch, "mixed.&min").is_err());
    let blank = vars_with([(
        "blank",
        Value::Array(vec![Value::String("  ".into()), Value::Int(1)]),
    )]);
    assert!(ask(&blank, "blank.&max").is_err());
}

#[tokio::test]
async fn date_variable_functions_match_python_cases() {
    let mut row = Row::new();
    row.insert(
        "orderDate".to_string(),
        Value::Date(NaiveDate::from_ymd_opt(2024, 3, 21).unwrap()),
    );
    row.insert(
        "shiftStart".to_string(),
        Value::Time(NaiveTime::from_hms_opt(18, 30, 0).unwrap()),
    );
    row.insert(
        "modifydate".to_string(),
        Value::String("date'2024-03-21'".into()),
    );
    row.insert("modifytime".to_string(), Value::String("09:12:23".into()));
    row.insert(
        "eventTime".to_string(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(15, 45, 30)
                .unwrap(),
        ),
    );
    let variables = PipelineVariables::new(None, Some(row));

    assert_eq!(
        evaluate(
            constant("{&combineDateTime(2024-03-21, 18:30:00)}"),
            &variables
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
        evaluate(
            constant("{&combineDateTime(date'2024-03-21', time'09:12:23')}"),
            &variables
        )
        .await
        .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(9, 12, 23)
                .unwrap()
        )
    );
    assert_eq!(
        evaluate(
            constant("{&combineDateTime(orderDate, shiftStart)}"),
            &variables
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
        evaluate(
            constant("{&combineDateTime(modifydate, modifytime)}"),
            &variables
        )
        .await
        .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(9, 12, 23)
                .unwrap()
        )
    );
    assert_eq!(
        evaluate(constant("{&combineDateTime(&now, 08:00:00)}"), &variables)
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
        evaluate(
            constant("{&combineDateTime(2024-03-21, eventTime)}"),
            &variables
        )
        .await
        .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(15, 45, 30)
                .unwrap()
        )
    );
    assert_eq!(
        evaluate(
            constant("{&combineDateTime(2024-03-21, 183000)}"),
            &variables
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
        evaluate(constant("{&dayDiff(2024-03-21, 2024-03-20)}"), &variables)
            .await
            .unwrap(),
        Value::Int(1)
    );
    assert_eq!(
        evaluate(constant("{&monthDiff(2024-03-21, 2024-01-21)}"), &variables)
            .await
            .unwrap(),
        Value::Int(2)
    );
    assert_eq!(
        evaluate(constant("{&yearDiff(2024-03-21, 2023-03-21)}"), &variables)
            .await
            .unwrap(),
        Value::Int(1)
    );
    assert_eq!(
        evaluate(constant("{&fmtDate(2024-03-21, Y-M-D)}"), &variables)
            .await
            .unwrap(),
        Value::String("2024-03-21".into())
    );
    assert_eq!(
        evaluate(constant("{&moveDate(2024-03-21, D+2)}"), &variables)
            .await
            .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 23)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        )
    );
    assert_eq!(
        evaluate(constant("{&nextSeq}"), &variables).await.unwrap(),
        Value::Int(100)
    );
    assert_eq!(
        evaluate(constant("prefix-{&nextSeq}"), &variables)
            .await
            .unwrap(),
        Value::String("prefix-100".into())
    );
    assert_eq!(
        evaluate(constant("{&now}"), &variables).await.unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap()
        )
    );
    assert!(
        evaluate(
            constant("{&combineDateTime(notADate, 18:30:00)}"),
            &variables
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn computed_parameters_match_python_cases() {
    let variables = PipelineVariables::new(None, Some(Row::new()));

    let add = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::Add),
        parameters: vec![constant("2"), constant("3")],
    };
    assert_eq!(
        evaluate(add, &variables).await.unwrap(),
        Value::Decimal(BigDecimal::from(5))
    );

    let case_then = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![
            Parameter::Constant {
                conditional: true,
                on: Some(ParameterJoint {
                    joint_type: ParameterJointType::And,
                    filters: vec![expression(
                        constant("1"),
                        ParameterExpressionOperator::Equals,
                        Some(constant("1")),
                    )],
                }),
                value: Some("yes".into()),
            },
            Parameter::Constant {
                conditional: false,
                on: None,
                value: Some("no".into()),
            },
        ],
    };
    assert_eq!(
        evaluate(case_then, &variables).await.unwrap(),
        Value::String("yes".into())
    );

    let ids = SequenceIdGenerator::new(7);
    assert_eq!(ids.next_id().await.unwrap(), 7);
    let _ = NaiveDateTime::default();
    let _ = ParameterExpressionOperator::Empty;
}

#[tokio::test]
async fn storage_condition_pushes_down_date_functions_with_target_columns() {
    let topic = Topic {
        topic_id: "orders".into(),
        name: "orders".to_string(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        factors: vec![
            Factor::new("f1", "created_date", FactorType::Datetime),
            Factor::new("f2", "updated_date", FactorType::Datetime),
            Factor::new("f3", "customer_name", FactorType::Text),
        ],
        ..Topic::default()
    };
    let schema = TopicSchema::new(topic).unwrap();
    let lookup = no_lookup();
    let ctx = context();

    let joint = ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![expression(
            constant("{&dayDiff(&now, &created_date)}"),
            ParameterExpressionOperator::LessEquals,
            Some(constant("30")),
        )],
    };
    let condition = compile_storage_joint(&joint, &schema, &lookup).unwrap();
    let criteria = condition
        .to_criteria(&PipelineVariables::default(), &ctx)
        .await
        .unwrap();
    let Condition::Joint(joint) = &criteria.0[0] else {
        panic!("expected joint criteria, got {:?}", criteria);
    };
    let Condition::Expr(expr) = &joint.children[0] else {
        panic!("expected expression condition");
    };
    let Literal::Computed(ComputedLiteral::Function { op, args }) = &expr.left else {
        panic!("expected pushed-down computed literal, got {:?}", criteria);
    };
    assert_eq!(*op, ComputedOp::DayDiff);
    assert!(matches!(args[0], Literal::Value(Value::DateTime(_))));
    assert!(matches!(&args[1], Literal::Column(column) if column.name == "created_date"));

    let joint = ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![expression(
            constant("{&moveDate(&created_date, D+1)}"),
            ParameterExpressionOperator::Equals,
            Some(constant("{&fmtDate(&updated_date, Y-M-D)}")),
        )],
    };
    let condition = compile_storage_joint(&joint, &schema, &lookup).unwrap();
    let criteria = condition
        .to_criteria(&PipelineVariables::default(), &ctx)
        .await
        .unwrap();
    let Condition::Joint(joint) = &criteria.0[0] else {
        panic!("expected joint criteria");
    };
    let Condition::Expr(expr) = &joint.children[0] else {
        panic!("expected expression condition");
    };
    let Literal::Computed(ComputedLiteral::Function { op, args }) = &expr.left else {
        panic!("expected moveDate computed literal, got {:?}", expr.left);
    };
    assert_eq!(*op, ComputedOp::MoveDate);
    assert!(matches!(&args[0], Literal::Column(column) if column.name == "created_date"));
    assert_eq!(args[1], Literal::Value(Value::String("D+1".into())));
    let Some(Literal::Computed(ComputedLiteral::Function { op, args })) = &expr.right else {
        panic!("expected fmtDate computed literal, got {:?}", expr.right);
    };
    assert_eq!(*op, ComputedOp::FormatDate);
    assert!(matches!(&args[0], Literal::Column(column) if column.name == "updated_date"));
    assert_eq!(args[1], Literal::Value(Value::String("Y-M-D".into())));
}

#[test]
fn first_row_function_matches_python_cases() {
    let rows = |items: Vec<Value>| {
        vars_with([(
            "rows",
            Value::Array(
                items
                    .iter()
                    .map(|value| Value::Object(value.as_object().unwrap().clone()))
                    .collect(),
            ),
        )])
    };
    let obj = |pairs: Vec<(&str, Value)>| -> Value {
        Value::Object(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
    };

    let vars = rows(vec![
        obj(vec![
            ("amount", Value::Int(3)),
            ("customerName", Value::String("c".into())),
        ]),
        obj(vec![
            ("amount", Value::Int(1)),
            ("customerName", Value::String("a".into())),
        ]),
        obj(vec![
            ("amount", Value::Int(2)),
            ("customerName", Value::String("b".into())),
        ]),
    ]);
    assert_eq!(
        ask(&vars, "rows.&firstRow(amount:asc)").unwrap(),
        obj(vec![
            ("amount", Value::Int(1)),
            ("customerName", Value::String("a".into()))
        ])
    );
    assert_eq!(
        ask(&vars, "rows.&firstRow(amount:desc)").unwrap(),
        obj(vec![
            ("amount", Value::Int(3)),
            ("customerName", Value::String("c".into()))
        ])
    );
    assert_eq!(
        ask(&vars, "rows.&firstRow(amount:desc).customerName").unwrap(),
        Value::String("c".into())
    );

    let numeric_strings = rows(vec![
        obj(vec![("amount", Value::String("10".into()))]),
        obj(vec![("amount", Value::String("9".into()))]),
    ]);
    assert_eq!(
        ask(&numeric_strings, "rows.&firstRow(amount:asc)").unwrap(),
        obj(vec![("amount", Value::String("9".into()))])
    );

    let mixed_dates = rows(vec![
        obj(vec![(
            "createdTime",
            Value::DateTime(
                NaiveDate::from_ymd_opt(2024, 1, 2)
                    .unwrap()
                    .and_hms_opt(10, 30, 0)
                    .unwrap(),
            ),
        )]),
        obj(vec![(
            "createdTime",
            Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()),
        )]),
        obj(vec![(
            "createdTime",
            Value::DateTime(
                NaiveDate::from_ymd_opt(2024, 1, 1)
                    .unwrap()
                    .and_hms_opt(10, 30, 0)
                    .unwrap(),
            ),
        )]),
    ]);
    assert_eq!(
        ask(&mixed_dates, "rows.&firstRow(createdTime:asc)").unwrap(),
        obj(vec![(
            "createdTime",
            Value::DateTime(
                NaiveDate::from_ymd_opt(2024, 1, 1)
                    .unwrap()
                    .and_hms_opt(10, 30, 0)
                    .unwrap(),
            ),
        )])
    );
    assert_eq!(
        ask(&mixed_dates, "rows.&firstRow(createdTime:desc)").unwrap(),
        obj(vec![(
            "createdTime",
            Value::DateTime(
                NaiveDate::from_ymd_opt(2024, 1, 2)
                    .unwrap()
                    .and_hms_opt(10, 30, 0)
                    .unwrap(),
            ),
        )])
    );

    let nulls = rows(vec![
        obj(vec![("amount", Value::Null)]),
        obj(vec![("amount", Value::Int(2))]),
        obj(vec![("amount", Value::Int(1))]),
    ]);
    assert_eq!(
        ask(&nulls, "rows.&firstRow(amount:asc)").unwrap(),
        obj(vec![("amount", Value::Int(1))])
    );
    assert_eq!(
        ask(&nulls, "rows.&firstRow(amount:desc)").unwrap(),
        obj(vec![("amount", Value::Int(2))])
    );

    let empty = rows(Vec::new());
    assert_eq!(
        ask(&empty, "rows.&firstRow(amount:asc)").unwrap(),
        Value::Null
    );
    assert_eq!(
        ask(&empty, "rows.&firstRow(amount:asc).customerName").unwrap(),
        Value::Null
    );
    assert!(ask(&vars, "rows.&firstRow(amount:down)").is_err());
    assert!(ask(&vars, "rows.&firstRow()").is_err());
    assert!(ask(&vars, "rows.&firstRow").is_err());
}

#[tokio::test]
async fn collection_and_old_functions_match_python_cases() {
    let mut data = Row::new();
    data.insert(
        "items".to_string(),
        Value::Array(vec![
            Value::Int(1),
            Value::String("2".into()),
            Value::Null,
            Value::Int(2),
        ]),
    );
    data.insert("name".to_string(), Value::String("hello".into()));
    let vars = vars_with([
        ("items", data.get("items").unwrap().clone()),
        ("name", data.get("name").unwrap().clone()),
    ]);
    assert_eq!(ask(&vars, "items.&count").unwrap(), Value::Int(4));
    assert_eq!(
        ask(&vars, "items.&sum").unwrap(),
        Value::Decimal(BigDecimal::from(5))
    );
    assert_eq!(
        ask(&vars, "items.&join").unwrap(),
        Value::String("1,2,,2".into())
    );
    assert_eq!(ask(&vars, "name.&length").unwrap(), Value::Int(5));
    assert_eq!(
        ask(&vars, "items.&distinct").unwrap(),
        Value::Array(vec![
            Value::Int(1),
            Value::String("2".into()),
            Value::Null,
            Value::Int(2)
        ])
    );

    let topic = Topic {
        factors: vec![Factor::new("f-items", "items", FactorType::Array)],
        ..Topic::default()
    };
    let list_variables = PipelineVariables::new(None, Some(Row::new())).with_topic(topic);
    assert_eq!(
        list_variables.resolve_name("items").unwrap(),
        Value::Array(Vec::new())
    );
    assert_eq!(
        list_variables.resolve_name("items.&count").unwrap(),
        Value::Array(Vec::new())
    );

    let mut previous = Row::new();
    previous.insert(
        "customer".to_string(),
        Value::Object(
            [("name".to_string(), Value::String("customer-11".into()))]
                .into_iter()
                .collect(),
        ),
    );
    let variables = PipelineVariables::new(Some(previous), Some(Row::new()));
    assert_eq!(
        evaluate(constant("{&old.customer.name}"), &variables)
            .await
            .unwrap(),
        Value::String("customer-11".into())
    );
    assert_eq!(
        evaluate(constant("{&old.customer.name.&length}"), &variables)
            .await
            .unwrap(),
        Value::Int(11)
    );
}
