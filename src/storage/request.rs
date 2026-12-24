use serde::{Deserialize, Serialize};

use super::criteria::{Criteria, Literal};
use super::error::StorageError;
use super::pager::Pageable;
use super::sort::SortKey;
use crate::model::Row;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableRef {
    #[serde(default)]
    pub namespace: Option<String>,
    pub name: String,
}

impl TableRef {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            namespace: None,
            name: name.into(),
        }
    }

    pub fn qualified(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: Some(namespace.into()),
            name: name.into(),
        }
    }

    pub fn with_namespace(mut self, namespace: Option<String>) -> Self {
        self.namespace = namespace;
        self
    }
}

impl From<&str> for TableRef {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl From<String> for TableRef {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Aggregate {
    Count,
    CountDistinct,
    Sum,
    Avg,
    Max,
    Min,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectColumn {
    pub expression: Literal,
    #[serde(default)]
    pub alias: Option<String>,
    #[serde(default)]
    pub aggregate: Option<Aggregate>,
}

impl SelectColumn {
    pub fn new(expression: Literal) -> Self {
        Self {
            expression,
            alias: None,
            aggregate: None,
        }
    }

    pub fn column(name: impl Into<String>) -> Self {
        Self::new(Literal::column(name))
    }

    pub fn aliased(expression: Literal, alias: impl Into<String>) -> Self {
        Self {
            expression,
            alias: Some(alias.into()),
            aggregate: None,
        }
    }

    pub fn aggregated(expression: Literal, aggregate: Aggregate, alias: impl Into<String>) -> Self {
        Self {
            expression,
            alias: Some(alias.into()),
            aggregate: Some(aggregate),
        }
    }

    pub fn output_name(&self) -> Option<&str> {
        if let Some(alias) = &self.alias {
            return Some(alias);
        }
        match &self.expression {
            Literal::Column(column) => Some(&column.name),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
pub enum Selection {
    #[default]
    All,
    Columns(Vec<SelectColumn>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RowLock {
    ForUpdate,
    ForUpdateNoWait,
    ForUpdateSkipLocked,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum QueryHint {
    MaxExecutionTimeMs(u64),
    LockTimeoutMs(u64),
    ReadOnly,
    Custom { name: String, value: String },
}

impl QueryHint {
    pub fn max_execution_time_ms(value: u64) -> Self {
        Self::MaxExecutionTimeMs(value)
    }

    pub fn lock_timeout_ms(value: u64) -> Self {
        Self::LockTimeoutMs(value)
    }

    pub fn read_only() -> Self {
        Self::ReadOnly
    }
}

fn is_default_selection(selection: &Selection) -> bool {
    matches!(selection, Selection::All)
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FindRequest {
    pub table: TableRef,
    #[serde(default, skip_serializing_if = "is_default_selection")]
    pub selection: Selection,
    #[serde(default, skip_serializing_if = "is_false")]
    pub distinct: bool,
    #[serde(default)]
    pub criteria: Criteria,
    #[serde(default)]
    pub sort: Vec<SortKey>,
    #[serde(default)]
    pub limit: Option<u32>,
    #[serde(default)]
    pub offset: Option<u32>,
    #[serde(default)]
    pub lock: Option<RowLock>,
    #[serde(default)]
    pub hints: Vec<QueryHint>,
}

impl FindRequest {
    pub fn new(table: impl Into<TableRef>) -> Self {
        Self {
            table: table.into(),
            selection: Selection::All,
            distinct: false,
            criteria: Criteria::empty(),
            sort: Vec::new(),
            limit: None,
            offset: None,
            lock: None,
            hints: Vec::new(),
        }
    }

    pub fn columns(mut self, selection: Selection) -> Self {
        self.selection = selection;
        self
    }

    pub fn distinct(mut self, distinct: bool) -> Self {
        self.distinct = distinct;
        self
    }

    pub fn criteria(mut self, criteria: Criteria) -> Self {
        self.criteria = criteria;
        self
    }

    pub fn sort(mut self, sort: Vec<SortKey>) -> Self {
        self.sort = sort;
        self
    }

    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn offset(mut self, offset: u32) -> Self {
        self.offset = Some(offset);
        self
    }

    pub fn lock(mut self, lock: RowLock) -> Self {
        self.lock = Some(lock);
        self
    }

    pub fn hints(mut self, hints: Vec<QueryHint>) -> Self {
        self.hints = hints;
        self
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PageRequest {
    pub query: FindRequest,
    pub pageable: Pageable,
}

impl PageRequest {
    pub fn new(query: FindRequest, pageable: Pageable) -> Self {
        Self { query, pageable }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CountRequest {
    pub table: TableRef,
    #[serde(default)]
    pub criteria: Criteria,
    #[serde(default)]
    pub hints: Vec<QueryHint>,
}

impl CountRequest {
    pub fn new(table: impl Into<TableRef>, criteria: Criteria) -> Self {
        Self {
            table: table.into(),
            criteria,
            hints: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateRequest {
    pub table: TableRef,
    #[serde(default)]
    pub criteria: Criteria,
    pub values: Row,
    #[serde(default)]
    pub hints: Vec<QueryHint>,
}

impl UpdateRequest {
    pub fn new(table: impl Into<TableRef>, criteria: Criteria, values: Row) -> Self {
        Self {
            table: table.into(),
            criteria,
            values,
            hints: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteRequest {
    pub table: TableRef,
    #[serde(default)]
    pub criteria: Criteria,
    #[serde(default)]
    pub hints: Vec<QueryHint>,
}

impl DeleteRequest {
    pub fn new(table: impl Into<TableRef>, criteria: Criteria) -> Self {
        Self {
            table: table.into(),
            criteria,
            hints: Vec::new(),
        }
    }
}

pub fn require_non_empty_criteria(
    criteria: &Criteria,
    operation: &str,
) -> Result<(), StorageError> {
    if criteria.is_empty() {
        Err(StorageError::invalid_criteria(format!(
            "{operation} requires non-empty criteria"
        )))
    } else {
        Ok(())
    }
}
