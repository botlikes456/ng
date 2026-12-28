use serde::{Deserialize, Serialize};

use ng_model::Value;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Criteria(pub Vec<Condition>);

impl Criteria {
    pub fn empty() -> Self {
        Self(Vec::new())
    }

    pub fn new(conditions: Vec<Condition>) -> Self {
        Self(conditions)
    }

    pub fn single(condition: Condition) -> Self {
        Self(vec![condition])
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn push(&mut self, condition: Condition) {
        self.0.push(condition);
    }

    pub fn extend(&mut self, other: Criteria) {
        self.0.extend(other.0);
    }
}

impl From<Vec<Condition>> for Criteria {
    fn from(value: Vec<Condition>) -> Self {
        Self(value)
    }
}

impl From<Condition> for Criteria {
    fn from(value: Condition) -> Self {
        Self(vec![value])
    }
}

impl IntoIterator for Criteria {
    type Item = Condition;
    type IntoIter = std::vec::IntoIter<Condition>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Condition {
    Expr(Expr),
    Joint(Joint),
}

impl From<Expr> for Condition {
    fn from(value: Expr) -> Self {
        Self::Expr(value)
    }
}

impl From<Joint> for Condition {
    fn from(value: Joint) -> Self {
        Self::Joint(value)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JointOp {
    And,
    Or,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Joint {
    pub op: JointOp,
    pub children: Vec<Condition>,
}

impl Joint {
    pub fn and(children: Vec<Condition>) -> Self {
        Self {
            op: JointOp::And,
            children,
        }
    }

    pub fn or(children: Vec<Condition>) -> Self {
        Self {
            op: JointOp::Or,
            children,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CriteriaOp {
    IsEmpty,
    IsNotEmpty,
    IsBlank,
    IsNotBlank,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    In,
    NotIn,
    Like,
    NotLike,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Expr {
    pub left: Literal,
    pub op: CriteriaOp,
    #[serde(default)]
    pub right: Option<Literal>,
}

impl Expr {
    pub fn equals(left: Literal, right: impl Into<Literal>) -> Self {
        Self {
            left,
            op: CriteriaOp::Eq,
            right: Some(right.into()),
        }
    }

    pub fn column_equals(column: impl Into<String>, value: impl Into<Value>) -> Self {
        Self {
            left: Literal::column(column),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(value.into())),
        }
    }

    pub fn column_in(column: impl Into<String>, values: Vec<Value>) -> Self {
        Self {
            left: Literal::column(column),
            op: CriteriaOp::In,
            right: Some(Literal::List(
                values.into_iter().map(Literal::Value).collect(),
            )),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ColumnRef {
    #[serde(default)]
    pub table: Option<String>,
    pub name: String,
}

impl ColumnRef {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            table: None,
            name: name.into(),
        }
    }

    pub fn qualified(table: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            table: Some(table.into()),
            name: name.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ComputedOp {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulus,
    YearOf,
    HalfYearOf,
    QuarterOf,
    MonthOf,
    WeekOfYear,
    WeekOfMonth,
    DayOfMonth,
    DayOfWeek,
    Concat,
    YearDiff,
    MonthDiff,
    DayDiff,
    MoveDate,
    FormatDate,
    CharLength,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ComputedLiteral {
    Function {
        op: ComputedOp,
        args: Vec<Literal>,
    },
    CaseThen {
        branches: Vec<(Condition, Literal)>,
        #[serde(default)]
        otherwise: Option<Box<Literal>>,
    },
}

impl ComputedLiteral {
    pub fn function(op: ComputedOp, args: Vec<Literal>) -> Self {
        Self::Function { op, args }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Literal {
    Value(Value),
    List(Vec<Literal>),
    Column(ColumnRef),
    Computed(ComputedLiteral),
}

impl Literal {
    pub fn column(name: impl Into<String>) -> Self {
        Self::Column(ColumnRef::new(name))
    }

    pub fn qualified_column(table: impl Into<String>, name: impl Into<String>) -> Self {
        Self::Column(ColumnRef::qualified(table, name))
    }

    pub fn function(op: ComputedOp, args: Vec<Literal>) -> Self {
        Self::Computed(ComputedLiteral::function(op, args))
    }
}

impl From<Value> for Literal {
    fn from(value: Value) -> Self {
        Self::Value(value)
    }
}

impl From<i64> for Literal {
    fn from(value: i64) -> Self {
        Self::Value(Value::Int(value))
    }
}

impl From<&str> for Literal {
    fn from(value: &str) -> Self {
        Self::Value(Value::String(value.to_string()))
    }
}

impl From<String> for Literal {
    fn from(value: String) -> Self {
        Self::Value(Value::String(value))
    }
}

impl From<bool> for Literal {
    fn from(value: bool) -> Self {
        Self::Value(Value::Bool(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ng_model::Value;
    use serde_json::json;
    use std::collections::HashSet;

    fn expression() -> Expr {
        Expr::column_equals("id", 1i64)
    }

    #[test]
    fn criteria_collections_build_convert_and_serialize() {
        let mut criteria = Criteria::empty();
        assert!(criteria.is_empty());
        assert_eq!(criteria.len(), 0);
        assert_eq!(criteria, Criteria::default());

        criteria.push(Condition::Expr(expression()));
        assert!(!criteria.is_empty());
        assert_eq!(criteria.len(), 1);
        let single = Criteria::single(Condition::Joint(Joint::and(Vec::new())));
        criteria.extend(single);
        assert_eq!(criteria.len(), 2);

        let from_vec = Criteria::from(vec![Condition::Expr(expression())]);
        assert_eq!(from_vec.len(), 1);
        let from_condition = Criteria::from(Condition::Expr(expression()));
        assert_eq!(from_condition.len(), 1);
        let from_joint = Condition::from(Joint::or(Vec::new()));
        assert_eq!(from_joint, Condition::Joint(Joint::or(Vec::new())));
        let from_expr = Condition::from(expression());
        assert_eq!(from_expr, Condition::Expr(expression()));

        let items: Vec<Condition> = criteria.into_iter().collect();
        assert_eq!(items.len(), 2);
        let criteria = Criteria::new(items);
        let encoded = serde_json::to_value(&criteria).unwrap();
        assert!(encoded.is_array());
        assert_eq!(encoded.as_array().unwrap().len(), 2);
        let decoded: Criteria = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, criteria);
    }

    #[test]
    fn joint_and_operator_enums_round_trip() {
        assert_eq!(Joint::and(Vec::new()).op, JointOp::And);
        assert_eq!(Joint::or(Vec::new()).op, JointOp::Or);
        for (value, name) in [(JointOp::And, "and"), (JointOp::Or, "or")] {
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{name}\""));
            let decoded: JointOp = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }
        let mut joint_ops = HashSet::new();
        joint_ops.insert(JointOp::And);
        joint_ops.insert(JointOp::Or);
        assert_eq!(joint_ops.len(), 2);

        for (value, name) in [
            (CriteriaOp::IsEmpty, "is-empty"),
            (CriteriaOp::IsNotEmpty, "is-not-empty"),
            (CriteriaOp::IsBlank, "is-blank"),
            (CriteriaOp::IsNotBlank, "is-not-blank"),
            (CriteriaOp::Eq, "eq"),
            (CriteriaOp::Ne, "ne"),
            (CriteriaOp::Lt, "lt"),
            (CriteriaOp::Le, "le"),
            (CriteriaOp::Gt, "gt"),
            (CriteriaOp::Ge, "ge"),
            (CriteriaOp::In, "in"),
            (CriteriaOp::NotIn, "not-in"),
            (CriteriaOp::Like, "like"),
            (CriteriaOp::NotLike, "not-like"),
        ] {
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{name}\""));
            let decoded: CriteriaOp = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }
        let mut ops = HashSet::new();
        ops.insert(CriteriaOp::Eq);
        ops.insert(CriteriaOp::In);
        assert_eq!(ops.len(), 2);
    }

    #[test]
    fn expr_constructors_and_defaults_work() {
        let equals = Expr::equals(Literal::column("a"), "value");
        assert_eq!(equals.left, Literal::column("a"));
        assert_eq!(equals.op, CriteriaOp::Eq);
        assert_eq!(
            equals.right,
            Some(Literal::Value(Value::String("value".to_string())))
        );

        let column_equals = Expr::column_equals("id", 7i64);
        assert_eq!(column_equals.left, Literal::column("id"));
        assert_eq!(column_equals.op, CriteriaOp::Eq);
        assert_eq!(column_equals.right, Some(Literal::Value(Value::Int(7))));

        let column_in = Expr::column_in(
            "status",
            vec![Value::String("a".to_string()), Value::String("b".to_string())],
        );
        assert_eq!(column_in.op, CriteriaOp::In);
        assert_eq!(
            column_in.right,
            Some(Literal::List(vec![
                Literal::Value(Value::String("a".to_string())),
                Literal::Value(Value::String("b".to_string()))
            ]))
        );
        let round_trip: Expr =
            serde_json::from_value(serde_json::to_value(&column_in).unwrap()).unwrap();
        assert_eq!(round_trip, column_in);

        let mut value = serde_json::to_value(Expr::equals(Literal::column("a"), 1i64)).unwrap();
        value.as_object_mut().unwrap().remove("right");
        let missing_right: Expr = serde_json::from_value(value).unwrap();
        assert_eq!(missing_right.right, None);

        let column = ColumnRef::new("a");
        assert_eq!(column.table, None);
        assert_eq!(column.name, "a");
        let qualified = ColumnRef::qualified("t", "a");
        assert_eq!(qualified.table.as_deref(), Some("t"));
        assert_eq!(qualified.name, "a");
        let parsed_column: ColumnRef = serde_json::from_value(json!({"name": "a"})).unwrap();
        assert_eq!(parsed_column, column);
        let parsed_qualified: ColumnRef =
            serde_json::from_value(serde_json::to_value(&qualified).unwrap()).unwrap();
        assert_eq!(parsed_qualified, qualified);
    }

    #[test]
    fn computed_ops_and_literals_round_trip() {
        for (value, name) in [
            (ComputedOp::Add, "add"),
            (ComputedOp::Subtract, "subtract"),
            (ComputedOp::Multiply, "multiply"),
            (ComputedOp::Divide, "divide"),
            (ComputedOp::Modulus, "modulus"),
            (ComputedOp::YearOf, "year-of"),
            (ComputedOp::HalfYearOf, "half-year-of"),
            (ComputedOp::QuarterOf, "quarter-of"),
            (ComputedOp::MonthOf, "month-of"),
            (ComputedOp::WeekOfYear, "week-of-year"),
            (ComputedOp::WeekOfMonth, "week-of-month"),
            (ComputedOp::DayOfMonth, "day-of-month"),
            (ComputedOp::DayOfWeek, "day-of-week"),
            (ComputedOp::Concat, "concat"),
            (ComputedOp::YearDiff, "year-diff"),
            (ComputedOp::MonthDiff, "month-diff"),
            (ComputedOp::DayDiff, "day-diff"),
            (ComputedOp::MoveDate, "move-date"),
            (ComputedOp::FormatDate, "format-date"),
            (ComputedOp::CharLength, "char-length"),
        ] {
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{name}\""));
            let decoded: ComputedOp = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }

        let function = ComputedLiteral::function(
            ComputedOp::Add,
            vec![Literal::column("a"), Literal::from(1i64)],
        );
        let round_trip: ComputedLiteral =
            serde_json::from_value(serde_json::to_value(&function).unwrap()).unwrap();
        assert_eq!(round_trip, function);

        let case_without_otherwise = ComputedLiteral::CaseThen {
            branches: vec![(
                Condition::Expr(Expr::column_equals("a", 1i64)),
                Literal::from("yes"),
            )],
            otherwise: None,
        };
        let mut case_value = serde_json::to_value(&case_without_otherwise).unwrap();
        case_value["CaseThen"]
            .as_object_mut()
            .unwrap()
            .remove("otherwise");
        let round_trip: ComputedLiteral = serde_json::from_value(case_value).unwrap();
        assert_eq!(round_trip, case_without_otherwise);

        let case = ComputedLiteral::CaseThen {
            branches: vec![
                (Condition::Expr(Expr::column_equals("a", 1i64)), Literal::from("yes")),
                (Condition::Expr(Expr::column_equals("b", 2i64)), Literal::from("maybe")),
            ],
            otherwise: Some(Box::new(Literal::from("no"))),
        };
        let round_trip: ComputedLiteral =
            serde_json::from_value(serde_json::to_value(&case).unwrap()).unwrap();
        assert_eq!(round_trip, case);

        assert_eq!(Literal::column("a"), Literal::Column(ColumnRef::new("a")));
        assert_eq!(
            Literal::qualified_column("t", "a"),
            Literal::Column(ColumnRef::qualified("t", "a"))
        );
        assert_eq!(
            Literal::function(ComputedOp::Concat, vec![Literal::from("x")]),
            Literal::Computed(ComputedLiteral::function(
                ComputedOp::Concat,
                vec![Literal::from("x")]
            ))
        );
        let conversions = [
            Literal::from(Value::Bool(true)),
            Literal::from(5i64),
            Literal::from("str"),
            Literal::from("owned".to_string()),
            Literal::from(false),
        ];
        assert_eq!(conversions[0], Literal::Value(Value::Bool(true)));
        assert_eq!(conversions[1], Literal::Value(Value::Int(5)));
        assert_eq!(conversions[2], Literal::Value(Value::String("str".to_string())));
        assert_eq!(
            conversions[3],
            Literal::Value(Value::String("owned".to_string()))
        );
        assert_eq!(conversions[4], Literal::Value(Value::Bool(false)));

        let literals = vec![
            Literal::Value(Value::Int(1)),
            Literal::List(vec![Literal::Value(Value::Int(1))]),
            Literal::Column(ColumnRef::qualified("t", "a")),
            Literal::Computed(function),
        ];
        for literal in literals {
            let round_trip: Literal =
                serde_json::from_value(serde_json::to_value(&literal).unwrap()).unwrap();
            assert_eq!(round_trip, literal);
        }
    }
}
