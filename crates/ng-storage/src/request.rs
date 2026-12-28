use serde::{Deserialize, Serialize};

use super::criteria::{Criteria, Literal};
use super::error::StorageError;
use super::pager::Pageable;
use super::sort::SortKey;
use ng_model::Row;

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::criteria::{Condition, Expr};
    use ng_model::Value;
    use serde_json::json;

    fn criteria() -> Criteria {
        Criteria::single(Condition::Expr(Expr::column_equals("id", 1i64)))
    }

    #[test]
    fn table_refs_and_selection_helpers_work() {
        let table = TableRef::new("items");
        assert_eq!(table.namespace, None);
        assert_eq!(table.name, "items");
        let qualified = TableRef::qualified("app", "items");
        assert_eq!(qualified.namespace.as_deref(), Some("app"));
        assert_eq!(qualified.name, "items");
        assert_eq!(
            qualified.clone().with_namespace(Some("other".to_string())),
            TableRef::qualified("other", "items")
        );
        assert_eq!(
            qualified.with_namespace(None),
            TableRef::new("items")
        );
        assert_eq!(TableRef::from("items"), TableRef::new("items"));
        assert_eq!(TableRef::from("items".to_string()), TableRef::new("items"));
        let encoded = serde_json::to_value(TableRef::qualified("app", "items")).unwrap();
        assert_eq!(encoded, json!({"namespace": "app", "name": "items"}));
        let decoded: TableRef = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, TableRef::qualified("app", "items"));

        let aggregates = [
            (Aggregate::Count, "count"),
            (Aggregate::CountDistinct, "count-distinct"),
            (Aggregate::Sum, "sum"),
            (Aggregate::Avg, "avg"),
            (Aggregate::Max, "max"),
            (Aggregate::Min, "min"),
        ];
        for (value, name) in aggregates {
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{name}\""));
            let decoded: Aggregate = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }

        let literal_column = SelectColumn::column("id");
        assert_eq!(literal_column.output_name(), Some("id"));
        assert_eq!(literal_column.aggregate, None);
        let value_column = SelectColumn::new(Literal::Value(Value::Int(1)));
        assert_eq!(value_column.output_name(), None);
        let aliased = SelectColumn::aliased(Literal::column("id"), "identifier");
        assert_eq!(aliased.alias.as_deref(), Some("identifier"));
        assert_eq!(aliased.output_name(), Some("identifier"));
        let aggregated = SelectColumn::aggregated(Literal::column("id"), Aggregate::Count, "count");
        assert_eq!(aggregated.aggregate, Some(Aggregate::Count));
        assert_eq!(aggregated.output_name(), Some("count"));
        let mut minimal = serde_json::to_value(&literal_column).unwrap();
        let object = minimal.as_object_mut().unwrap();
        object.remove("alias");
        object.remove("aggregate");
        let parsed: SelectColumn = serde_json::from_value(minimal).unwrap();
        assert_eq!(parsed.alias, None);
        assert_eq!(parsed.aggregate, None);
        let round_trip: SelectColumn =
            serde_json::from_value(serde_json::to_value(&aggregated).unwrap()).unwrap();
        assert_eq!(round_trip, aggregated);

        assert_eq!(Selection::default(), Selection::All);
        assert_eq!(
            serde_json::to_value(Selection::All).unwrap(),
            json!("All")
        );
        let selection = Selection::Columns(vec![literal_column, aliased]);
        let decoded: Selection =
            serde_json::from_value(serde_json::to_value(&selection).unwrap()).unwrap();
        assert_eq!(decoded, selection);
    }

    #[test]
    fn row_locks_query_hints_and_literals_convert() {
        for (value, name) in [
            (RowLock::ForUpdate, "for-update"),
            (RowLock::ForUpdateNoWait, "for-update-no-wait"),
            (RowLock::ForUpdateSkipLocked, "for-update-skip-locked"),
        ] {
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{name}\""));
            let decoded: RowLock = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }

        let hints = vec![
            QueryHint::max_execution_time_ms(100),
            QueryHint::lock_timeout_ms(200),
            QueryHint::read_only(),
            QueryHint::Custom {
                name: "index".to_string(),
                value: "force".to_string(),
            },
        ];
        assert_eq!(
            hints[0],
            QueryHint::MaxExecutionTimeMs(100)
        );
        assert_eq!(hints[1], QueryHint::LockTimeoutMs(200));
        assert_eq!(hints[2], QueryHint::ReadOnly);
        for hint in hints {
            let decoded: QueryHint =
                serde_json::from_value(serde_json::to_value(&hint).unwrap()).unwrap();
            assert_eq!(decoded, hint);
        }
        assert_eq!(
            serde_json::to_value(QueryHint::read_only()).unwrap(),
            json!("read-only")
        );
    }

    #[test]
    fn find_request_builder_defaults_and_round_trip() {
        let request = FindRequest::new("items");
        assert_eq!(request.table, TableRef::new("items"));
        assert_eq!(request.selection, Selection::All);
        assert!(!request.distinct);
        assert!(request.criteria.is_empty());
        assert!(request.sort.is_empty());
        assert_eq!(request.limit, None);
        assert_eq!(request.offset, None);
        assert_eq!(request.lock, None);
        assert!(request.hints.is_empty());
        let encoded = serde_json::to_value(&request).unwrap();
        assert!(encoded.get("selection").is_none());
        assert!(encoded.get("distinct").is_none());
        let parsed: FindRequest =
            serde_json::from_value(json!({"table": {"name": "items"}})).unwrap();
        assert_eq!(parsed, request);

        let request = FindRequest::new("items")
            .columns(Selection::Columns(vec![SelectColumn::column("id")]))
            .distinct(true)
            .criteria(criteria())
            .sort(vec![SortKey::desc("id"), SortKey::asc("name")])
            .limit(50)
            .offset(10)
            .lock(RowLock::ForUpdate)
            .hints(vec![QueryHint::read_only()]);
        assert!(request.distinct);
        assert_eq!(request.limit, Some(50));
        assert_eq!(request.offset, Some(10));
        assert_eq!(request.lock, Some(RowLock::ForUpdate));
        let encoded = serde_json::to_value(&request).unwrap();
        assert_eq!(encoded["distinct"], json!(true));
        assert!(encoded["selection"].is_object());
        assert_eq!(encoded["lock"], json!("for-update"));
        let decoded: FindRequest = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, request);
    }

    #[test]
    fn page_count_update_and_delete_requests_round_trip() {
        let query = FindRequest::new("items").limit(10);
        let page_request = PageRequest::new(query.clone(), crate::pager::Pageable::new(2, 25));
        assert_eq!(page_request.query, query);
        assert_eq!(page_request.pageable, crate::pager::Pageable::new(2, 25));
        let encoded = serde_json::to_value(&page_request).unwrap();
        assert_eq!(encoded["pageable"]["pageNumber"], json!(2));
        assert_eq!(encoded["pageable"]["pageSize"], json!(25));
        let decoded: PageRequest = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, page_request);

        let mut count_request = CountRequest::new("items", criteria());
        assert!(count_request.hints.is_empty());
        let parsed: CountRequest =
            serde_json::from_value(json!({"table": {"name": "items"}})).unwrap();
        assert!(parsed.criteria.is_empty());
        assert!(parsed.hints.is_empty());
        count_request.hints = vec![QueryHint::read_only()];
        let decoded: CountRequest =
            serde_json::from_value(serde_json::to_value(&count_request).unwrap()).unwrap();
        assert_eq!(decoded, count_request);

        let mut row = ng_model::Row::new();
        row.insert("name".to_string(), Value::String("updated".to_string()));
        let mut update_request = UpdateRequest::new("items", criteria(), row);
        assert!(update_request.hints.is_empty());
        let mut update_value = serde_json::to_value(&update_request).unwrap();
        let object = update_value.as_object_mut().unwrap();
        object.remove("criteria");
        object.remove("hints");
        let parsed: UpdateRequest = serde_json::from_value(update_value).unwrap();
        assert!(parsed.criteria.is_empty());
        assert!(parsed.hints.is_empty());
        assert_eq!(
            parsed.values.get("name"),
            Some(&Value::String("updated".to_string()))
        );
        update_request.hints = vec![QueryHint::max_execution_time_ms(10)];
        let decoded: UpdateRequest =
            serde_json::from_value(serde_json::to_value(&update_request).unwrap()).unwrap();
        assert_eq!(decoded, update_request);

        let mut delete_request = DeleteRequest::new("items", criteria());
        assert!(delete_request.hints.is_empty());
        let parsed: DeleteRequest =
            serde_json::from_value(json!({"table": {"name": "items"}})).unwrap();
        assert!(parsed.criteria.is_empty());
        assert!(parsed.hints.is_empty());
        delete_request.hints = vec![QueryHint::lock_timeout_ms(5)];
        let decoded: DeleteRequest =
            serde_json::from_value(serde_json::to_value(&delete_request).unwrap()).unwrap();
        assert_eq!(decoded, delete_request);
    }

    #[test]
    fn non_empty_criteria_requirement_reports_errors() {
        let error = require_non_empty_criteria(&Criteria::empty(), "delete").unwrap_err();
        assert_eq!(
            error,
            StorageError::InvalidCriteria {
                message: "delete requires non-empty criteria".to_string()
            }
        );
        assert!(require_non_empty_criteria(&criteria(), "delete").is_ok());
    }
}
