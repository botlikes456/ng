use serde::{Deserialize, Serialize};

use crate::model::Value;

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
