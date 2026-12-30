use std::sync::Arc;

use bigdecimal::BigDecimal;
use chrono::{NaiveDate, NaiveTime};
use std::str::FromStr;

use ng::data::DataError;
use ng::data::storage_bridge::defined_as::{
    action_defined_as, condition_defined_as, prerequisite_defined_as,
};
use ng::data::storage_bridge::variables::{
    PipelineVariables, get_value_from, split_variable_segments,
};
use ng::data::storage_bridge::{
    CompiledCondition, FactorLookup, compile_memory_condition, compile_parameter,
    compile_storage_joint,
};
use ng::data::{DataContext, FixedClock, Principal, SequenceIdGenerator, TopicSchema};
use ng::model::{
    AccumulateMode, ActionType, AlarmActionSeverity, Factor, FactorId, FactorType, Parameter,
    ParameterComputeType, ParameterCondition, ParameterExpression, ParameterExpressionOperator,
    ParameterJoint, ParameterJointType, Pipeline, PipelineAction, PipelineTriggerData,
    PipelineTriggerDataWithPat, PipelineTriggerResult, PipelineTriggerType, Row, Topic, TopicId,
    TopicKind, TopicType, Value,
};
use ng::storage::{ComputedLiteral, ComputedOp, Condition, Criteria, Literal};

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

fn constant(value: &str) -> Parameter {
    Parameter::constant(value)
}

fn variable(name: &str) -> Parameter {
    Parameter::variable(name, None)
}

fn condition_of(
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

async fn eval_param(
    parameter: Parameter,
    variables: &PipelineVariables,
) -> Result<Value, DataError> {
    let lookup = no_lookup();
    let compiled = compile_parameter(&parameter, &lookup)?;
    compiled.evaluate(variables, &context()).await
}

async fn eval_condition(
    condition: ParameterCondition,
    variables: &PipelineVariables,
) -> Result<bool, DataError> {
    let lookup = no_lookup();
    let compiled = compile_memory_condition(&condition, &lookup)?;
    compiled.evaluate(variables, &context()).await
}

fn are_equal(condition: &CompiledCondition) -> bool {
    let _ = condition;
    true
}

fn ask(vars: &Row, name: &str) -> Result<Value, DataError> {
    let segments = split_variable_segments(name);
    get_value_from(&segments, |first| vars.get(first).cloned(), |_| false)
}

fn vars(pairs: impl IntoIterator<Item = (&'static str, Value)>) -> Row {
    pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect()
}

#[tokio::test]
async fn computed_all_numeric_and_date_types_match_python() {
    let variables = PipelineVariables::new(None, Some(Row::new()));
    let computed = |compute_type, values: Vec<Parameter>| Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(compute_type),
        parameters: values,
    };

    assert_eq!(
        eval_param(
            computed(
                ParameterComputeType::Subtract,
                vec![constant("5"), constant("3")]
            ),
            &variables
        )
        .await
        .unwrap(),
        Value::Decimal(BigDecimal::from(2))
    );
    assert_eq!(
        eval_param(
            computed(
                ParameterComputeType::Multiply,
                vec![constant("2"), constant("3")]
            ),
            &variables
        )
        .await
        .unwrap(),
        Value::Decimal(BigDecimal::from(6))
    );
    assert_eq!(
        eval_param(
            computed(
                ParameterComputeType::Divide,
                vec![constant("5"), constant("2")]
            ),
            &variables
        )
        .await
        .unwrap(),
        Value::Decimal(BigDecimal::from_str("2.5").unwrap())
    );
    assert_eq!(
        eval_param(
            computed(
                ParameterComputeType::Modulus,
                vec![constant("5"), constant("2")]
            ),
            &variables
        )
        .await
        .unwrap(),
        Value::Decimal(BigDecimal::from(1))
    );
    assert!(
        eval_param(
            computed(
                ParameterComputeType::Divide,
                vec![constant("5"), constant("0")]
            ),
            &variables
        )
        .await
        .is_err()
    );
    assert!(
        eval_param(
            computed(
                ParameterComputeType::Modulus,
                vec![constant("5"), constant("0")]
            ),
            &variables
        )
        .await
        .is_err()
    );
    assert!(
        eval_param(
            computed(ParameterComputeType::Add, vec![constant("5")]),
            &variables
        )
        .await
        .is_err()
    );
    assert!(
        eval_param(
            computed(ParameterComputeType::None, vec![constant("1")]),
            &variables
        )
        .await
        .is_err()
    );

    let mut row = Row::new();
    row.insert(
        "date".to_string(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap(),
        ),
    );
    let date_vars = PipelineVariables::new(None, Some(row));
    let date_param = || Parameter::Topic {
        conditional: false,
        on: None,
        topic_id: "topic".into(),
        factor_id: "f-date".into(),
    };
    // Use a variable parameter for date extraction instead of topic lookup.
    let date_var = variable("date");
    let _ = date_param;
    for (compute_type, expected) in [
        (ParameterComputeType::YearOf, 2024),
        (ParameterComputeType::HalfYearOf, 1),
        (ParameterComputeType::QuarterOf, 1),
        (ParameterComputeType::MonthOf, 3),
        (ParameterComputeType::WeekOfYear, 11),
        (ParameterComputeType::WeekOfMonth, 3),
        (ParameterComputeType::DayOfMonth, 21),
        (ParameterComputeType::DayOfWeek, 5),
    ] {
        assert_eq!(
            eval_param(computed(compute_type, vec![date_var.clone()]), &date_vars)
                .await
                .unwrap(),
            Value::Int(expected),
            "{compute_type:?}"
        );
    }

    let fallback = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![
            Parameter::Constant {
                conditional: true,
                on: Some(ParameterJoint {
                    joint_type: ParameterJointType::And,
                    filters: vec![condition_of(
                        constant("1"),
                        ParameterExpressionOperator::Equals,
                        Some(constant("2")),
                    )],
                }),
                value: Some("no".into()),
            },
            constant("fallback"),
        ],
    };
    assert_eq!(
        eval_param(fallback, &variables).await.unwrap(),
        Value::String("fallback".into())
    );
    let no_otherwise = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![Parameter::Constant {
            conditional: true,
            on: Some(ParameterJoint {
                joint_type: ParameterJointType::And,
                filters: vec![],
            }),
            value: Some("never".into()),
        }],
    };
    assert_eq!(
        eval_param(no_otherwise, &variables).await.unwrap(),
        Value::String("never".into())
    );
    let multiple_otherwise = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![constant("a"), constant("b")],
    };
    assert!(eval_param(multiple_otherwise, &variables).await.is_err());
    let _ = AccumulateMode::Standard;
    let _ = AlarmActionSeverity::Low;
    let _ = ActionType::Alarm.is_system();
}

#[tokio::test]
async fn memory_conditions_cover_all_operators_and_errors() {
    let mut vars = PipelineVariables::new(None, Some(Row::new()));
    vars.put("x", Value::String("10".into()));
    vars.put("y", Value::Int(10));
    vars.put("text", Value::String("abc".into()));
    vars.put("empty", Value::Null);
    vars.put(
        "list",
        Value::Array(vec![Value::String("a".into()), Value::Int(2)]),
    );
    vars.put("scalar", Value::Int(1));

    let check = |left, op, right| condition_of(left, op, right);
    assert!(
        eval_condition(
            check(
                variable("x"),
                ParameterExpressionOperator::Equals,
                Some(variable("y"))
            ),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        !eval_condition(
            check(
                variable("x"),
                ParameterExpressionOperator::NotEquals,
                Some(variable("y"))
            ),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            check(
                constant("2"),
                ParameterExpressionOperator::Less,
                Some(constant("10"))
            ),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            check(
                constant("10"),
                ParameterExpressionOperator::LessEquals,
                Some(constant("10"))
            ),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            check(
                constant("11"),
                ParameterExpressionOperator::More,
                Some(constant("10"))
            ),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            check(
                constant("10"),
                ParameterExpressionOperator::MoreEquals,
                Some(constant("10"))
            ),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            check(
                constant("a"),
                ParameterExpressionOperator::In,
                Some(constant("a,b"))
            ),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            check(
                constant("2"),
                ParameterExpressionOperator::In,
                Some(variable("list"))
            ),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            check(
                constant("z"),
                ParameterExpressionOperator::NotIn,
                Some(variable("list"))
            ),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            check(variable("empty"), ParameterExpressionOperator::Empty, None),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            check(
                variable("text"),
                ParameterExpressionOperator::NotEmpty,
                None
            ),
            &vars
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            check(constant(""), ParameterExpressionOperator::Empty, None),
            &vars
        )
        .await
        .unwrap()
    );

    let joint = ParameterCondition::Joint(ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![
            condition_of(
                constant("1"),
                ParameterExpressionOperator::Equals,
                Some(constant("1")),
            ),
            ParameterCondition::Joint(ParameterJoint {
                joint_type: ParameterJointType::Or,
                filters: vec![
                    condition_of(
                        constant("1"),
                        ParameterExpressionOperator::Equals,
                        Some(constant("2")),
                    ),
                    condition_of(
                        constant("3"),
                        ParameterExpressionOperator::Equals,
                        Some(constant("3")),
                    ),
                ],
            }),
        ],
    });
    assert!(eval_condition(joint, &vars).await.unwrap());

    let numeric_one = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::Add),
        parameters: vec![constant("0"), constant("1")],
    };
    assert!(
        eval_condition(
            check(
                numeric_one,
                ParameterExpressionOperator::Less,
                Some(constant("abc"))
            ),
            &vars
        )
        .await
        .is_err()
    );
    assert!(
        eval_condition(
            check(
                constant("1"),
                ParameterExpressionOperator::In,
                Some(variable("scalar"))
            ),
            &vars
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn string_date_and_collection_edge_cases_match_python() {
    let row = vars([
        ("name", Value::String("  Hello World  ".into())),
        (
            "items",
            Value::Array(vec![Value::Int(1), Value::Int(1), Value::Int(2)]),
        ),
        (
            "obj",
            Value::Object([("a".to_string(), Value::Int(1))].into_iter().collect()),
        ),
        ("num", Value::Int(1234)),
        ("txt", Value::String("a,b,,c".into())),
    ]);
    assert_eq!(
        ask(&row, "name.&strip(H)").unwrap(),
        Value::String("  Hello World  ".into())
    );
    assert_eq!(ask(&row, "name.&strip|&find(zzz)").unwrap(), Value::Int(-1));
    assert_eq!(
        ask(&row, "name.&strip|&startswith(x)").unwrap(),
        Value::Bool(false)
    );
    assert_eq!(
        ask(&row, "name.&strip|&endswith(x)").unwrap(),
        Value::Bool(false)
    );
    assert_eq!(
        ask(&row, "name.&strip|&contains(x)").unwrap(),
        Value::Bool(false)
    );
    assert_eq!(
        ask(&row, "txt.&split").unwrap(),
        Value::Array(vec![
            Value::String("a".into()),
            Value::String("b".into()),
            Value::String("".into()),
            Value::String("c".into()),
        ])
    );
    assert_eq!(
        ask(&row, "items.&distinct").unwrap(),
        Value::Array(vec![Value::Int(1), Value::Int(2)])
    );
    assert_eq!(ask(&row, "obj.&count").unwrap(), Value::Int(1));
    assert!(ask(&row, "num.&count").is_err());
    assert_eq!(ask(&row, "num.&length").unwrap(), Value::Int(4));
    assert!(ask(&row, "obj.&length").is_err());
    assert_eq!(
        ask(&row, "name.&strip").unwrap(),
        Value::String("Hello World".into())
    );
    assert!(ask(&row, "txt.&split()").is_ok());
    assert!(ask(&row, "name.&split()").is_ok());
    let empty_sep = vars([("s", Value::String("abc".into()))]);
    assert!(ask(&empty_sep, "s.&split(,)").is_err());
    assert!(ask(&row, "num.&upper").is_err());
    assert!(ask(&row, "name.&bogus").is_err());
    assert!(ask(&row, "name.&slice(0,2").is_err());
    assert!(ask(&row, "name.&slice(0,x)").is_err());
    assert!(ask(&row, "name.&contains(,)").is_err());
    assert!(ask(&row, "items.&sum").is_ok());
    assert!(ask(&row, "num.&sum").is_err());
    assert_eq!(ask(&row, "missing.&min").unwrap(), Value::Null);
    assert_eq!(
        ask(&row, "name.&join").unwrap(),
        Value::String("  Hello World  ".into())
    );

    let variables = PipelineVariables::new(
        Some(vars([("old", Value::String("prev".into()))])),
        Some(Row::new()),
    );
    assert_eq!(
        eval_param(constant("{&old}"), &variables).await.unwrap(),
        Value::Object(
            [("old".to_string(), Value::String("prev".into()))]
                .into_iter()
                .collect()
        )
    );
    assert_eq!(
        eval_param(constant("p-{&now}"), &variables).await.unwrap(),
        Value::String("p-2026-01-02 03:04:05".into())
    );
    assert_eq!(
        eval_param(constant("{&moveDate(2024-03-30, D+2)}"), &variables)
            .await
            .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 4, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        )
    );
    assert_eq!(
        eval_param(constant("{&moveDate(2024-02-29, Y+1)}"), &variables)
            .await
            .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2025, 2, 28)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        )
    );
    assert_eq!(
        eval_param(constant("{&moveDate(2024-01-31, M+1)}"), &variables)
            .await
            .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 2, 29)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        )
    );
    assert_eq!(
        eval_param(constant("{&moveDate(2024-03-21, h+25)}"), &variables)
            .await
            .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 22)
                .unwrap()
                .and_hms_opt(1, 0, 0)
                .unwrap()
        )
    );
    assert_eq!(
        eval_param(constant("{&moveDate(2024-03-21, m-30)}"), &variables)
            .await
            .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 20)
                .unwrap()
                .and_hms_opt(23, 30, 0)
                .unwrap()
        )
    );
    assert_eq!(
        eval_param(constant("{&moveDate(2024-03-21, s+65)}"), &variables)
            .await
            .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(0, 1, 5)
                .unwrap()
        )
    );
    assert_eq!(
        eval_param(constant("{&moveDate(2024-03-21, D-2)}"), &variables)
            .await
            .unwrap(),
        Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 19)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        )
    );
    assert!(
        eval_param(constant("{&moveDate(2024-03-21, X+1)}"), &variables)
            .await
            .is_err()
    );
    assert_eq!(
        eval_param(constant("{&monthDiff(2024-02-29, 2024-01-31)}"), &variables)
            .await
            .unwrap(),
        Value::Int(1)
    );
    assert_eq!(
        eval_param(constant("{&yearDiff(2023-03-21, 2024-03-20)}"), &variables)
            .await
            .unwrap(),
        Value::Int(0)
    );
    assert_eq!(
        eval_param(constant("{&fmtDate(2024-03-21, y/M/D h:m:s)}"), &variables)
            .await
            .unwrap(),
        Value::String("24/03/21 00:00:00".into())
    );
    assert!(
        eval_param(
            constant("{&combineDateTime(2024-03-21, notATime)}"),
            &variables
        )
        .await
        .is_err()
    );

    let _ = (NaiveTime::from_hms_opt(0, 0, 0), are_equal);
}

#[tokio::test]
async fn storage_condition_pushdown_and_errors_match_python() {
    let topic = Topic {
        topic_id: "orders".into(),
        name: "orders".to_string(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        factors: vec![
            Factor::new("f1", "created_date", FactorType::Datetime),
            Factor::new("f2", "name", FactorType::Text),
            Factor::new("f3", "amount", FactorType::Number),
            Factor::new("f4", "address.city", FactorType::Text),
        ],
        ..Topic::default()
    };
    let schema = TopicSchema::new(topic).unwrap();
    let lookup = no_lookup();
    let ctx = context();

    let compile = |value: &str| ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![condition_of(
            constant(value),
            ParameterExpressionOperator::Equals,
            Some(constant("x")),
        )],
    };
    let literal_of = |criteria: &Criteria| -> Literal {
        let Condition::Joint(joint) = &criteria.0[0] else {
            panic!("expected joint");
        };
        let Condition::Expr(expr) = &joint.children[0] else {
            panic!("expected expr");
        };
        expr.left.clone()
    };

    for (value, expected_op) in [
        ("{&monthDiff(&now, &created_date)}", ComputedOp::MonthDiff),
        ("{&yearDiff(&now, &created_date)}", ComputedOp::YearDiff),
        ("{&dayDiff(&now, &created_date)}", ComputedOp::DayDiff),
    ] {
        let criteria = compile_storage_joint(&compile(value), &schema, &lookup)
            .unwrap()
            .to_criteria(&PipelineVariables::default(), &ctx)
            .await
            .unwrap();
        let Literal::Computed(ComputedLiteral::Function { op, args }) = literal_of(&criteria)
        else {
            panic!("expected computed {value}");
        };
        assert_eq!(op, expected_op);
        assert!(matches!(args[0], Literal::Value(Value::DateTime(_))));
        assert!(matches!(&args[1], Literal::Column(column) if column.name == "created_date"));
    }

    let criteria = compile_storage_joint(
        &compile("pre-{&dayDiff(&now, &created_date)}"),
        &schema,
        &lookup,
    )
    .unwrap()
    .to_criteria(&PipelineVariables::default(), &ctx)
    .await
    .unwrap();
    let Literal::Computed(ComputedLiteral::Function { op, args }) = literal_of(&criteria) else {
        panic!("expected concat");
    };
    assert_eq!(op, ComputedOp::Concat);
    assert_eq!(args[0], Literal::Value(Value::String("pre-".into())));

    let criteria = compile_storage_joint(&compile("{&name.&length}"), &schema, &lookup)
        .unwrap()
        .to_criteria(&PipelineVariables::default(), &ctx)
        .await
        .unwrap();
    let Literal::Computed(ComputedLiteral::Function { op, args }) = literal_of(&criteria) else {
        panic!("expected char length");
    };
    assert_eq!(op, ComputedOp::CharLength);
    assert!(matches!(&args[0], Literal::Column(column) if column.name == "name"));

    let mut vars = PipelineVariables::default();
    vars.put("some_name", Value::String("abcd".into()));
    let criteria = compile_storage_joint(&compile("{some_name.&length}"), &schema, &lookup)
        .unwrap()
        .to_criteria(&vars, &ctx)
        .await
        .unwrap();
    let Literal::Computed(ComputedLiteral::Function { op, args }) = literal_of(&criteria) else {
        panic!("expected memory char length");
    };
    assert_eq!(op, ComputedOp::CharLength);
    assert_eq!(args[0], Literal::Value(Value::String("abcd".into())));

    let criteria = compile_storage_joint(&compile("{&now}"), &schema, &lookup)
        .unwrap()
        .to_criteria(&PipelineVariables::default(), &ctx)
        .await
        .unwrap();
    assert!(matches!(
        literal_of(&criteria),
        Literal::Value(Value::DateTime(_))
    ));

    // &combineDateTime falls back to memory evaluation in storage conditions.
    let criteria = compile_storage_joint(
        &compile("{&combineDateTime(2024-03-21, 09:12:23)}"),
        &schema,
        &lookup,
    )
    .unwrap()
    .to_criteria(&PipelineVariables::default(), &ctx)
    .await
    .unwrap();
    assert_eq!(
        literal_of(&criteria),
        Literal::Value(Value::DateTime(
            NaiveDate::from_ymd_opt(2024, 3, 21)
                .unwrap()
                .and_hms_opt(9, 12, 23)
                .unwrap()
        ))
    );

    let add_param = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::Add),
        parameters: vec![Parameter::topic_factor("orders", "f3"), constant("1")],
    };
    let joint = ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![condition_of(
            add_param,
            ParameterExpressionOperator::More,
            Some(constant("5")),
        )],
    };
    let criteria = compile_storage_joint(&joint, &schema, &lookup)
        .unwrap()
        .to_criteria(&PipelineVariables::default(), &ctx)
        .await
        .unwrap();
    let Literal::Computed(ComputedLiteral::Function { op, args }) = literal_of(&criteria) else {
        panic!("expected add computed");
    };
    assert_eq!(op, ComputedOp::Add);
    assert!(matches!(&args[0], Literal::Column(column) if column.name == "amount"));

    let year_param = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::YearOf),
        parameters: vec![Parameter::topic_factor("orders", "f1")],
    };
    let joint = ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![condition_of(
            year_param,
            ParameterExpressionOperator::Equals,
            Some(constant("2024")),
        )],
    };
    let criteria = compile_storage_joint(&joint, &schema, &lookup)
        .unwrap()
        .to_criteria(&PipelineVariables::default(), &ctx)
        .await
        .unwrap();
    let Literal::Computed(ComputedLiteral::Function { op, .. }) = literal_of(&criteria) else {
        panic!("expected year computed");
    };
    assert_eq!(op, ComputedOp::YearOf);

    let case_param = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![
            Parameter::Constant {
                conditional: true,
                on: Some(ParameterJoint {
                    joint_type: ParameterJointType::And,
                    filters: vec![condition_of(
                        Parameter::topic_factor("orders", "f3"),
                        ParameterExpressionOperator::More,
                        Some(constant("0")),
                    )],
                }),
                value: Some("positive".to_string()),
            },
            Parameter::Constant {
                conditional: false,
                on: None,
                value: Some("other".to_string()),
            },
        ],
    };
    let joint = ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![condition_of(
            case_param,
            ParameterExpressionOperator::Equals,
            Some(constant("positive")),
        )],
    };
    let criteria = compile_storage_joint(&joint, &schema, &lookup)
        .unwrap()
        .to_criteria(&PipelineVariables::default(), &ctx)
        .await
        .unwrap();
    assert!(matches!(
        literal_of(&criteria),
        Literal::Computed(ComputedLiteral::CaseThen { .. })
    ));

    let bad_topic = Topic {
        topic_id: "raw".into(),
        name: "raw".to_string(),
        topic_type: TopicType::Raw,
        kind: TopicKind::Business,
        factors: vec![Factor::new("f1", "nested", FactorType::Object)],
        ..Topic::default()
    };
    let bad_schema = TopicSchema::new(bad_topic).unwrap();
    let joint = ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![condition_of(
            Parameter::topic_factor("raw", "f1"),
            ParameterExpressionOperator::Equals,
            Some(constant("x")),
        )],
    };
    assert!(compile_storage_joint(&joint, &bad_schema, &lookup).is_err());

    let non_column_joint = ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![condition_of(
            Parameter::topic_factor("orders", "f4"),
            ParameterExpressionOperator::Equals,
            Some(constant("x")),
        )],
    };
    assert!(compile_storage_joint(&non_column_joint, &schema, &lookup).is_err());

    assert!(
        compile_storage_joint(
            &ParameterJoint {
                joint_type: ParameterJointType::Or,
                filters: vec![condition_of(
                    constant("1"),
                    ParameterExpressionOperator::NotEquals,
                    Some(constant("2")),
                )],
            },
            &schema,
            &lookup
        )
        .is_ok()
    );

    // defined_as helpers
    assert_eq!(
        prerequisite_defined_as(false, None),
        serde_json::json!({"conditional": false, "on": null})
    );
    assert_eq!(
        condition_defined_as(&condition_of(
            constant("a"),
            ParameterExpressionOperator::Equals,
            Some(constant("b"))
        )),
        serde_json::to_value(condition_of(
            constant("a"),
            ParameterExpressionOperator::Equals,
            Some(constant("b"))
        ))
        .unwrap()
    );
    let action = PipelineAction::Alarm {
        action_id: Default::default(),
        conditional: false,
        on: None,
        severity: AlarmActionSeverity::Medium,
        message: Some("m".into()),
    };
    assert_eq!(
        action_defined_as(&action),
        serde_json::to_value(&action).unwrap()
    );
}

#[test]
fn trigger_models_roundtrip() {
    let data: PipelineTriggerData = serde_json::from_value(serde_json::json!({
        "code": "orders",
        "data": {"a": 1},
        "triggerType": "insert-or-merge",
        "tenantId": "tenant-1",
        "traceId": "trace-1"
    }))
    .unwrap();
    assert_eq!(data.code.as_deref(), Some("orders"));
    assert_eq!(data.trigger_type, PipelineTriggerType::InsertOrMerge);
    assert_eq!(data.tenant_id.as_ref().unwrap().as_str(), "tenant-1");
    assert_eq!(data.trace_id.as_deref(), Some("trace-1"));

    let with_pat: PipelineTriggerDataWithPat = serde_json::from_value(serde_json::json!({
        "code": "orders",
        "data": {},
        "triggerType": "delete",
        "pat": "pat-1"
    }))
    .unwrap();
    assert_eq!(with_pat.pat.as_deref(), Some("pat-1"));
    assert_eq!(with_pat.trigger.trigger_type, PipelineTriggerType::Delete);
    let json = serde_json::to_value(&with_pat).unwrap();
    assert_eq!(json["pat"], "pat-1");
    assert_eq!(json["triggerType"], "delete");

    let result = PipelineTriggerResult::default();
    assert!(result.received);
    assert_eq!(result.internal_data_id, "");
    let result: PipelineTriggerResult = serde_json::from_value(serde_json::json!({
        "traceId": "t",
        "internalDataId": "123"
    }))
    .unwrap();
    assert!(result.received);
    assert_eq!(result.internal_data_id, "123");

    for (value, expected) in [
        ("insert", PipelineTriggerType::Insert),
        ("merge", PipelineTriggerType::Merge),
        ("insert-or-merge", PipelineTriggerType::InsertOrMerge),
        ("delete", PipelineTriggerType::Delete),
    ] {
        let parsed: PipelineTriggerType =
            serde_json::from_value(serde_json::Value::String(value.into())).unwrap();
        assert_eq!(parsed, expected);
        assert_eq!(
            serde_json::to_value(parsed).unwrap(),
            serde_json::json!(value)
        );
    }
    let _ = (
        Pipeline::default(),
        AccumulateMode::Reverse,
        ActionType::ReadRow.is_read(),
    );
}

#[tokio::test]
async fn nested_topic_path_and_equality_coercion_matrix_match_python() {
    // H04 nested topic factor path resolution.
    let mut current = Row::new();
    current.insert(
        "customer".to_string(),
        Value::Object(
            [("name".to_string(), Value::String("Alice".into()))]
                .into_iter()
                .collect(),
        ),
    );
    let variables = PipelineVariables::new(None, Some(current));
    let lookup = |topic_id: &TopicId, factor_id: &FactorId| -> Result<String, DataError> {
        if topic_id.as_str() == "orders" && factor_id.as_str() == "f-customer" {
            Ok("customer.name".to_string())
        } else {
            Err(DataError::invalid_factor("unknown"))
        }
    };
    let parameter = Parameter::Topic {
        conditional: false,
        on: None,
        topic_id: "orders".into(),
        factor_id: "f-customer".into(),
    };
    let compiled = compile_parameter(&parameter, &lookup).unwrap();
    assert_eq!(
        compiled.evaluate(&variables, &context()).await.unwrap(),
        Value::String("Alice".into())
    );
    let missing = Parameter::Topic {
        conditional: false,
        on: None,
        topic_id: "orders".into(),
        factor_id: "missing".into(),
    };
    assert!(compile_parameter(&missing, &lookup).is_err());

    // I15 memory equality coercion matrix.
    let check = |left: Value, right: Value, vars: &mut PipelineVariables| {
        vars.put("left", left);
        vars.put("right", right);
        condition_of(
            variable("left"),
            ParameterExpressionOperator::Equals,
            Some(variable("right")),
        )
    };
    let date = NaiveDate::from_ymd_opt(2024, 3, 21).unwrap();
    let datetime = date.and_hms_opt(10, 20, 30).unwrap();
    let time = NaiveTime::from_hms_opt(10, 20, 30).unwrap();
    let mut vars = PipelineVariables::new(None, Some(Row::new()));
    for (left, right, expected) in [
        (Value::Bool(true), Value::Int(1), true),
        (Value::Bool(false), Value::String("no".into()), true),
        (Value::Bool(true), Value::String("false".into()), false),
        (Value::String("10".into()), Value::Int(10), true),
        (
            Value::String("2.5".into()),
            Value::Decimal(BigDecimal::from_str("2.50").unwrap()),
            true,
        ),
        (
            Value::String("2.5".into()),
            Value::String("2.50".into()),
            false,
        ),
        (Value::Date(date), Value::String("2024-03-21".into()), true),
        (Value::Date(date), Value::DateTime(datetime), true),
        (
            Value::DateTime(datetime),
            Value::String("2024-03-21 10:20:30".into()),
            true,
        ),
        (Value::Time(time), Value::String("10:20:30".into()), true),
        (Value::Time(time), Value::String("10:20:31".into()), false),
        (
            Value::Array(vec![Value::Int(1), Value::Int(2)]),
            Value::Array(vec![Value::Int(1), Value::Int(2)]),
            true,
        ),
        (
            Value::Object([("a".to_string(), Value::Int(1))].into_iter().collect()),
            Value::Object([("a".to_string(), Value::Int(1))].into_iter().collect()),
            true,
        ),
        (Value::Null, Value::Null, true),
        (Value::Null, Value::String("".into()), true),
        (Value::Null, Value::String("x".into()), false),
    ] {
        let condition = check(left.clone(), right.clone(), &mut vars);
        let result = eval_condition(condition, &vars).await.unwrap();
        assert_eq!(result, expected, "{left:?} == {right:?}");
    }
    // Comparison / non-comparable matrix.
    assert!(
        eval_condition(
            condition_of(
                variable("left"),
                ParameterExpressionOperator::Less,
                Some(variable("right")),
            ),
            &{
                let mut vars = PipelineVariables::new(None, Some(Row::new()));
                vars.put("left", Value::String("2024-03-20".into()));
                vars.put("right", Value::String("2024-03-21".into()));
                vars
            }
        )
        .await
        .unwrap()
    );
    assert!(
        eval_condition(
            condition_of(
                variable("left"),
                ParameterExpressionOperator::Less,
                Some(variable("right")),
            ),
            &{
                let mut vars = PipelineVariables::new(None, Some(Row::new()));
                vars.put("left", Value::Array(vec![Value::Int(1)]));
                vars.put("right", Value::Int(1));
                vars
            }
        )
        .await
        .is_err()
    );
    let _ = (&mut Row::new(), NaiveTime::from_hms_opt(0, 0, 0));
}

#[tokio::test]
async fn condition_error_paths_cover_compile_and_evaluate_failures() {
    let lookup = no_lookup();
    let ctx = context();
    let mut values_row = Row::new();
    values_row.insert("1".to_string(), Value::Int(5));
    values_row.insert("flag".to_string(), Value::Bool(true));
    values_row.insert("flag_false".to_string(), Value::Bool(false));
    let variables = PipelineVariables::new(None, Some(values_row));

    let invalid_param = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: None,
        parameters: Vec::new(),
    };

    assert!(compile_memory_condition(
        &condition_of(
            constant("1"),
            ParameterExpressionOperator::Equals,
            Some(invalid_param.clone())
        ),
        &lookup
    )
    .is_err());

    let failing_child = condition_of(
        variable("1.&count"),
        ParameterExpressionOperator::Equals,
        Some(constant("x")),
    );
    let joint = ParameterCondition::Joint(ParameterJoint {
        joint_type: ParameterJointType::Or,
        filters: vec![failing_child],
    });
    let compiled = compile_memory_condition(&joint, &lookup).unwrap();
    assert!(compiled.evaluate(&variables, &ctx).await.is_err());

    let compiled = compile_memory_condition(
        &condition_of(
            constant("x"),
            ParameterExpressionOperator::Equals,
            Some(variable("1.&count")),
        ),
        &lookup,
    )
    .unwrap();
    assert!(compiled.evaluate(&variables, &ctx).await.is_err());

    let compiled = compile_memory_condition(
        &condition_of(
            constant("x"),
            ParameterExpressionOperator::NotIn,
            Some(variable("1")),
        ),
        &lookup,
    )
    .unwrap();
    assert!(compiled.evaluate(&variables, &ctx).await.is_err());

    let compiled = compile_memory_condition(
        &condition_of(
            variable("flag"),
            ParameterExpressionOperator::Equals,
            Some(variable("flag")),
        ),
        &lookup,
    )
    .unwrap();
    assert!(compiled.evaluate(&variables, &ctx).await.unwrap());
    let compiled = compile_memory_condition(
        &condition_of(
            variable("flag"),
            ParameterExpressionOperator::Less,
            Some(variable("flag")),
        ),
        &lookup,
    )
    .unwrap();
    assert!(!compiled.evaluate(&variables, &ctx).await.unwrap());
    let compiled = compile_memory_condition(
        &condition_of(
            variable("flag_false"),
            ParameterExpressionOperator::Less,
            Some(variable("flag_false")),
        ),
        &lookup,
    )
    .unwrap();
    assert!(!compiled.evaluate(&variables, &ctx).await.unwrap());

    let topic = Topic {
        topic_id: "orders".into(),
        name: "orders".to_string(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        factors: vec![
            Factor::new("f1", "created_date", FactorType::Datetime),
            Factor::new("f2", "name", FactorType::Text),
            Factor::new("f3", "amount", FactorType::Number),
            Factor::new("f4", "address.city", FactorType::Text),
        ],
        ..Topic::default()
    };
    let schema = TopicSchema::new(topic).unwrap();
    let compile_storage = |condition: &ParameterCondition| {
        ng::data::storage_bridge::compile_storage_condition(condition, &schema, &lookup)
    };

    assert!(compile_storage(&condition_of(
        constant("1"),
        ParameterExpressionOperator::Equals,
        Some(invalid_param.clone())
    ))
    .is_err());

    let bad_route_operand = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![invalid_param.clone()],
    };
    assert!(compile_storage(&condition_of(
        constant("1"),
        ParameterExpressionOperator::Equals,
        Some(bad_route_operand)
    ))
    .is_err());

    let bad_route_joint = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![Parameter::Variable {
            conditional: true,
            on: Some(ParameterJoint {
                joint_type: ParameterJointType::And,
                filters: vec![condition_of(
                    Parameter::topic_factor("orders", "f4"),
                    ParameterExpressionOperator::Equals,
                    Some(constant("x")),
                )],
            }),
            variable_name: Some("v".to_string()),
            factor_name: None,
        }],
    };
    assert!(compile_storage(&condition_of(
        constant("1"),
        ParameterExpressionOperator::Equals,
        Some(bad_route_joint)
    ))
    .is_err());

    let bad_computed_arg = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::Add),
        parameters: vec![invalid_param.clone()],
    };
    assert!(compile_storage(&condition_of(
        constant("1"),
        ParameterExpressionOperator::Equals,
        Some(bad_computed_arg)
    ))
    .is_err());

    assert!(compile_storage(&condition_of(
        constant("{&missing.&length}"),
        ParameterExpressionOperator::Equals,
        Some(constant("1"))
    ))
    .is_err());

    for operator in [
        ParameterExpressionOperator::Equals,
        ParameterExpressionOperator::NotEquals,
        ParameterExpressionOperator::Less,
        ParameterExpressionOperator::LessEquals,
        ParameterExpressionOperator::More,
        ParameterExpressionOperator::MoreEquals,
        ParameterExpressionOperator::In,
        ParameterExpressionOperator::NotIn,
    ] {
        let compiled = compile_storage(&condition_of(
            constant("1"),
            operator,
            Some(variable("1.&count")),
        ))
        .unwrap();
        assert!(compiled.to_condition(&variables, &ctx).await.is_err());
    }
    let compiled = compile_storage(&condition_of(
        variable("1.&count"),
        ParameterExpressionOperator::Equals,
        Some(constant("1")),
    ))
    .unwrap();
    assert!(compiled.to_condition(&variables, &ctx).await.is_err());

    let computed_failing_arg = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::Add),
        parameters: vec![variable("1.&count")],
    };
    let compiled = compile_storage(&condition_of(
        computed_failing_arg,
        ParameterExpressionOperator::Equals,
        Some(constant("1")),
    ))
    .unwrap();
    assert!(compiled.to_condition(&variables, &ctx).await.is_err());

    let route_condition_fails = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![Parameter::Variable {
            conditional: true,
            on: Some(ParameterJoint {
                joint_type: ParameterJointType::And,
                filters: vec![condition_of(
                    variable("1.&count"),
                    ParameterExpressionOperator::Equals,
                    Some(constant("1")),
                )],
            }),
            variable_name: Some("v".to_string()),
            factor_name: None,
        }],
    };
    let compiled = compile_storage(&condition_of(
        route_condition_fails,
        ParameterExpressionOperator::Equals,
        Some(constant("1")),
    ))
    .unwrap();
    assert!(compiled.to_condition(&variables, &ctx).await.is_err());

    let route_operand_fails = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![Parameter::Variable {
            conditional: true,
            on: Some(ParameterJoint {
                joint_type: ParameterJointType::And,
                filters: vec![condition_of(
                    constant("1"),
                    ParameterExpressionOperator::Equals,
                    Some(constant("1")),
                )],
            }),
            variable_name: Some("1.&count".to_string()),
            factor_name: None,
        }],
    };
    let compiled = compile_storage(&condition_of(
        route_operand_fails,
        ParameterExpressionOperator::Equals,
        Some(constant("1")),
    ))
    .unwrap();
    assert!(compiled.to_condition(&variables, &ctx).await.is_err());

    let otherwise_fails = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![variable("1.&count")],
    };
    let compiled = compile_storage(&condition_of(
        otherwise_fails,
        ParameterExpressionOperator::Equals,
        Some(constant("1")),
    ))
    .unwrap();
    assert!(compiled.to_condition(&variables, &ctx).await.is_err());
}

#[tokio::test]
async fn parameter_error_paths_cover_compile_and_evaluate_failures() {
    let lookup = no_lookup();
    let mut row = Row::new();
    row.insert("x".to_string(), Value::Int(5));
    row.insert("1".to_string(), Value::Int(5));
    let variables = PipelineVariables::new(None, Some(row));

    let invalid_param = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: None,
        parameters: Vec::new(),
    };
    assert!(compile_parameter(
        &Parameter::Computed {
            conditional: false,
            on: None,
            compute_type: Some(ParameterComputeType::Add),
            parameters: vec![invalid_param.clone()],
        },
        &lookup
    )
    .is_err());

    assert!(eval_param(constant("pre-{x.&count}-post"), &variables)
        .await
        .is_err());

    let condition = ParameterCondition::Expression(ParameterExpression {
        left: Some(variable("1.&count")),
        operator: Some(ParameterExpressionOperator::Equals),
        right: Some(constant("1")),
    });
    let case_condition_error = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![Parameter::Constant {
            conditional: true,
            on: Some(ParameterJoint {
                joint_type: ParameterJointType::And,
                filters: vec![condition],
            }),
            value: Some("x".to_string()),
        }],
    };
    assert!(eval_param(case_condition_error, &variables).await.is_err());

    let case_value_error = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::CaseThen),
        parameters: vec![Parameter::Constant {
            conditional: true,
            on: Some(ParameterJoint {
                joint_type: ParameterJointType::And,
                filters: vec![condition_of(
                    constant("1"),
                    ParameterExpressionOperator::Equals,
                    Some(constant("1")),
                )],
            }),
            value: Some("x".to_string()),
        }],
    };
    assert!(eval_param(case_value_error, &variables).await.is_ok());

    let values_error = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::Add),
        parameters: vec![constant("1"), variable("x.&count")],
    };
    assert!(eval_param(values_error, &variables).await.is_err());

    for template in [
        "{&yearDiff(x.&count, 2024-01-01)}",
        "{&yearDiff(2024-01-01, x.&count)}",
        "{&moveDate(x.&count, D+1)}",
        "{&fmtDate(x.&count, yyyy)}",
        "{&combineDateTime(x.&count, 10:00:00)}",
    ] {
        assert!(eval_param(constant(template), &variables).await.is_err());
    }

    let numeric_error = Parameter::Computed {
        conditional: false,
        on: None,
        compute_type: Some(ParameterComputeType::Add),
        parameters: vec![constant("1"), constant("a")],
    };
    assert!(eval_param(numeric_error, &variables).await.is_err());
}
