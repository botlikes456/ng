use ng_model::{Row, Value};
use ng_storage::{
    Aggregate, Capability, ColumnRef, ComputedLiteral, ComputedOp, Condition, Criteria, CriteriaOp,
    DeleteRequest, Expr, FindRequest, Joint, JointOp, Literal, PageRequest, QueryHint,
    SelectColumn, Selection, StorageError, TableRef, UpdateRequest, require_non_empty_criteria,
};

use super::dialect::SqlDialect;
use super::statement::SqlStatement;

pub(crate) fn render_find<D: SqlDialect + ?Sized>(
    dialect: &D,
    request: &FindRequest,
) -> Result<SqlStatement, StorageError> {
    let mut renderer = SqlRenderer::new(dialect);
    let sql = renderer.render_find_inner(request)?;
    Ok(SqlStatement::new(sql, renderer.params))
}

pub(crate) fn render_count<D: SqlDialect + ?Sized>(
    dialect: &D,
    table: &TableRef,
    criteria: &Criteria,
    hints: &[QueryHint],
) -> Result<SqlStatement, StorageError> {
    let mut renderer = SqlRenderer::new(dialect);
    let sql = renderer.render_count_inner(table, criteria, hints)?;
    Ok(SqlStatement::new(sql, renderer.params))
}

pub(crate) fn render_exists<D: SqlDialect + ?Sized>(
    dialect: &D,
    table: &TableRef,
    criteria: &Criteria,
    hints: &[QueryHint],
) -> Result<SqlStatement, StorageError> {
    let mut renderer = SqlRenderer::new(dialect);
    let hint = renderer.hint_prefix(hints)?;
    let table_name = renderer.table_name(table)?;
    let where_clause = renderer.where_clause(criteria)?;
    let pagination = dialect.pagination_clause(Some(1), None);
    let order_by = dialect
        .order_by_fallback()
        .map(|value| format!(" {value}"))
        .unwrap_or_default();
    let sql = format!("SELECT {hint}1 FROM {table_name}{where_clause}{order_by} {pagination}");
    Ok(SqlStatement::new(
        sql.trim_end().to_string(),
        renderer.params,
    ))
}

pub(crate) fn render_insert<D: SqlDialect + ?Sized>(
    dialect: &D,
    table: &TableRef,
    rows: &[Row],
) -> Result<SqlStatement, StorageError> {
    let mut renderer = SqlRenderer::new(dialect);
    let sql = renderer.render_insert_inner(table, rows)?;
    Ok(SqlStatement::new(sql, renderer.params))
}

pub(crate) fn render_update<D: SqlDialect + ?Sized>(
    dialect: &D,
    request: &UpdateRequest,
) -> Result<SqlStatement, StorageError> {
    let mut renderer = SqlRenderer::new(dialect);
    let sql = renderer.render_update_inner(request)?;
    Ok(SqlStatement::new(sql, renderer.params))
}

pub(crate) fn render_delete<D: SqlDialect + ?Sized>(
    dialect: &D,
    request: &DeleteRequest,
) -> Result<SqlStatement, StorageError> {
    let mut renderer = SqlRenderer::new(dialect);
    let sql = renderer.render_delete_inner(request)?;
    Ok(SqlStatement::new(sql, renderer.params))
}

pub(crate) fn render_page_count<D: SqlDialect + ?Sized>(
    dialect: &D,
    request: &PageRequest,
) -> Result<SqlStatement, StorageError> {
    let mut renderer = SqlRenderer::new(dialect);
    let query = &request.query;
    let simple = matches!(query.selection, Selection::All) && !query.distinct;
    if simple {
        let sql = renderer.render_count_inner(&query.table, &query.criteria, &query.hints)?;
        return Ok(SqlStatement::new(sql, renderer.params));
    }
    let mut inner = query.clone();
    inner.sort.clear();
    inner.limit = None;
    inner.offset = None;
    inner.lock = None;
    let inner_sql = renderer.render_find_inner(&inner)?;
    let sql = format!("SELECT COUNT(*) AS __ng_count FROM ({inner_sql}) AS __ng_count_sub");
    Ok(SqlStatement::new(sql, renderer.params))
}

struct SqlRenderer<'a, D: SqlDialect + ?Sized> {
    dialect: &'a D,
    params: Vec<Value>,
}

impl<'a, D: SqlDialect + ?Sized> SqlRenderer<'a, D> {
    fn new(dialect: &'a D) -> Self {
        Self {
            dialect,
            params: Vec::new(),
        }
    }

    fn bind(&mut self, value: Value) -> String {
        self.params.push(value);
        self.dialect.placeholder(self.params.len())
    }

    fn table_name(&self, table: &TableRef) -> Result<String, StorageError> {
        self.dialect.render_from_table(table, None)
    }

    fn hint_prefix(&self, hints: &[QueryHint]) -> Result<String, StorageError> {
        if hints.is_empty() {
            return Ok(String::new());
        }
        self.dialect
            .capabilities()
            .require(Capability::QueryHints)?;
        self.dialect.hint_prefix(hints)
    }

    fn where_clause(&mut self, criteria: &Criteria) -> Result<String, StorageError> {
        if criteria.is_empty() {
            return Ok(String::new());
        }
        let rendered = self.render_criteria(criteria)?;
        Ok(format!(" WHERE {rendered}"))
    }

    fn render_criteria(&mut self, criteria: &Criteria) -> Result<String, StorageError> {
        if criteria.0.len() == 1 {
            return self.render_condition(&criteria.0[0]);
        }
        let parts = criteria
            .0
            .iter()
            .map(|condition| self.render_condition(condition))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(parts
            .into_iter()
            .map(|part| format!("({part})"))
            .collect::<Vec<_>>()
            .join(" AND "))
    }

    fn render_condition(&mut self, condition: &Condition) -> Result<String, StorageError> {
        match condition {
            Condition::Expr(expression) => self.render_expr(expression),
            Condition::Joint(joint) => self.render_joint(joint),
        }
    }

    fn render_joint(&mut self, joint: &Joint) -> Result<String, StorageError> {
        if joint.children.is_empty() {
            return Ok(match joint.op {
                JointOp::And => "(1 = 1)".to_string(),
                JointOp::Or => "(1 = 0)".to_string(),
            });
        }
        let parts = joint
            .children
            .iter()
            .map(|condition| {
                let rendered = self.render_condition(condition)?;
                Ok(format!("({rendered})"))
            })
            .collect::<Result<Vec<_>, StorageError>>()?;
        let separator = match joint.op {
            JointOp::And => " AND ",
            JointOp::Or => " OR ",
        };
        Ok(format!("({})", parts.join(separator)))
    }

    fn render_expr(&mut self, expression: &Expr) -> Result<String, StorageError> {
        let left = self.render_literal(&expression.left)?;
        match expression.op {
            CriteriaOp::IsEmpty => Ok(format!("({left} IS NULL OR CONCAT({left}, '') = '')")),
            CriteriaOp::IsNotEmpty => {
                Ok(format!("({left} IS NOT NULL AND CONCAT({left}, '') <> '')"))
            }
            CriteriaOp::IsBlank => Ok(format!("({left} IS NULL OR TRIM({left}) = '')")),
            CriteriaOp::IsNotBlank => Ok(format!("({left} IS NOT NULL AND TRIM({left}) <> '')")),
            CriteriaOp::In | CriteriaOp::NotIn => {
                let right = expression.right.as_ref().ok_or_else(|| {
                    StorageError::invalid_criteria("in operator requires right operand")
                })?;
                self.dialect
                    .capabilities()
                    .require(Capability::CriteriaIn)?;
                let values = self.render_in_values(right)?;
                if expression.op == CriteriaOp::In {
                    if values.is_empty() {
                        return Ok("(1 = 0)".to_string());
                    }
                } else if values.is_empty() {
                    return Ok("(1 = 1)".to_string());
                }
                let keyword = if expression.op == CriteriaOp::In {
                    "IN"
                } else {
                    "NOT IN"
                };
                Ok(format!("{left} {keyword} ({})", values.join(", ")))
            }
            CriteriaOp::Like | CriteriaOp::NotLike => {
                self.dialect
                    .capabilities()
                    .require(Capability::CriteriaLike)?;
                let right = expression.right.as_ref().ok_or_else(|| {
                    StorageError::invalid_criteria("like operator requires right operand")
                })?;
                let negated = expression.op == CriteriaOp::NotLike;
                let right_sql = match right {
                    Literal::Value(Value::String(text)) => {
                        self.bind(Value::String(format!("%{}%", text)))
                    }
                    Literal::Value(other) => {
                        let text = match other {
                            Value::Null => String::new(),
                            value => value.to_string(),
                        };
                        self.bind(Value::String(format!("%{}%", text)))
                    }
                    other => {
                        let rendered = self.render_literal(other)?;
                        format!("CONCAT('%', {rendered}, '%')")
                    }
                };
                Ok(self.dialect.render_like(&left, &right_sql, negated))
            }
            CriteriaOp::Eq
            | CriteriaOp::Ne
            | CriteriaOp::Lt
            | CriteriaOp::Le
            | CriteriaOp::Gt
            | CriteriaOp::Ge => {
                let right = expression.right.as_ref().ok_or_else(|| {
                    StorageError::invalid_criteria("comparison operator requires right operand")
                })?;
                if matches!(right, Literal::Value(Value::Null)) {
                    return Ok(match expression.op {
                        CriteriaOp::Eq => format!("({left} IS NULL)"),
                        CriteriaOp::Ne => format!("({left} IS NOT NULL)"),
                        _ => format!("({left} = NULL)"),
                    });
                }
                let right_sql = self.render_literal(right)?;
                let operator = match expression.op {
                    CriteriaOp::Eq => "=",
                    CriteriaOp::Ne => "<>",
                    CriteriaOp::Lt => "<",
                    CriteriaOp::Le => "<=",
                    CriteriaOp::Gt => ">",
                    _ => ">=",
                };
                Ok(format!("({left} {operator} {right_sql})"))
            }
        }
    }

    fn render_in_values(&mut self, literal: &Literal) -> Result<Vec<String>, StorageError> {
        match literal {
            Literal::List(items) => items.iter().map(|item| self.render_literal(item)).collect(),
            Literal::Value(Value::Array(items)) => Ok(items
                .iter()
                .cloned()
                .map(|value| self.bind(value))
                .collect()),
            Literal::Value(Value::String(text)) => Ok(text
                .split(',')
                .map(str::trim)
                .filter(|part| !part.is_empty())
                .map(|part| self.bind(Value::String(part.to_string())))
                .collect()),
            Literal::Value(Value::Null) => Ok(Vec::new()),
            Literal::Value(value) => Ok(vec![self.bind(value.clone())]),
            other => Ok(vec![self.render_literal(other)?]),
        }
    }

    fn render_literal(&mut self, literal: &Literal) -> Result<String, StorageError> {
        match literal {
            Literal::Value(Value::Null) => Ok("NULL".to_string()),
            Literal::Value(value) => Ok(self.bind(value.clone())),
            Literal::List(_) => Err(StorageError::invalid_criteria(
                "list literal is only supported as right operand of in/not-in",
            )),
            Literal::Column(column) => Ok(self.render_column(column)),
            Literal::Computed(computed) => self.render_computed(computed),
        }
    }

    fn render_column(&self, column: &ColumnRef) -> String {
        match &column.table {
            Some(table) if !table.trim().is_empty() => format!(
                "{}.{}",
                self.dialect.quote_identifier(table),
                self.dialect.quote_identifier(&column.name)
            ),
            _ => self.dialect.quote_identifier(&column.name),
        }
    }

    fn render_computed(&mut self, computed: &ComputedLiteral) -> Result<String, StorageError> {
        match computed {
            ComputedLiteral::Function { op, args } => {
                if *op == ComputedOp::FormatDate && args.len() >= 2 {
                    let target = self.render_literal(&args[0])?;
                    let pattern = match &args[1] {
                        Literal::Value(Value::String(pattern)) => {
                            self.dialect.translate_date_format(pattern)
                        }
                        Literal::Value(value) => {
                            self.dialect.translate_date_format(&value.to_string())
                        }
                        other => {
                            let rendered = self.render_literal(other)?;
                            format!("CAST({rendered} AS TEXT)")
                        }
                    };
                    let pattern_sql = self.bind(Value::String(pattern));
                    return self.dialect.render_computed(*op, vec![target, pattern_sql]);
                }
                let rendered_args = args
                    .iter()
                    .map(|arg| self.render_literal(arg))
                    .collect::<Result<Vec<_>, _>>()?;
                self.dialect.render_computed(*op, rendered_args)
            }
            ComputedLiteral::CaseThen {
                branches,
                otherwise,
            } => {
                let mut sql = String::from("CASE");
                for (condition, literal) in branches {
                    let condition_sql = self.render_condition(condition)?;
                    let literal_sql = self.render_literal(literal)?;
                    sql.push_str(&format!(" WHEN {condition_sql} THEN {literal_sql}"));
                }
                if let Some(otherwise) = otherwise {
                    let literal_sql = self.render_literal(otherwise)?;
                    sql.push_str(&format!(" ELSE {literal_sql}"));
                }
                sql.push_str(" END");
                Ok(sql)
            }
        }
    }

    fn render_find_inner(&mut self, request: &FindRequest) -> Result<String, StorageError> {
        let capabilities = self.dialect.capabilities();
        if let Some(lock) = request.lock {
            capabilities.require(match lock {
                ng_storage::RowLock::ForUpdate => Capability::RowLock,
                ng_storage::RowLock::ForUpdateNoWait => Capability::RowLockNoWait,
                ng_storage::RowLock::ForUpdateSkipLocked => Capability::SkipLocked,
            })?;
        }
        if request.distinct {
            capabilities.require(Capability::Distinct)?;
        }
        let hint = self.hint_prefix(&request.hints)?;
        let table = self
            .dialect
            .render_from_table(&request.table, request.lock)?;
        let (selection_sql, group_by) = self.render_selection(&request.selection)?;
        let distinct_sql = if request.distinct { "DISTINCT " } else { "" };
        let mut sql = format!("SELECT {hint}{distinct_sql}{selection_sql} FROM {table}");
        sql.push_str(&self.where_clause(&request.criteria)?);
        if !group_by.is_empty() {
            capabilities.require(Capability::GroupBy)?;
            sql.push_str(&format!(" GROUP BY {}", group_by.join(", ")));
        }
        if !request.sort.is_empty() {
            if request.sort.len() > 1 {
                capabilities.require(Capability::SortMultiple)?;
            }
            let sort_parts = request
                .sort
                .iter()
                .map(|sort| {
                    format!(
                        "{} {}",
                        self.dialect.quote_identifier(&sort.column),
                        match sort.direction {
                            ng_storage::SortDirection::Asc => "ASC",
                            ng_storage::SortDirection::Desc => "DESC",
                        }
                    )
                })
                .collect::<Vec<_>>();
            sql.push_str(&format!(" ORDER BY {}", sort_parts.join(", ")));
        }
        if request.limit.is_some() || request.offset.is_some() {
            capabilities.require(Capability::OffsetPagination)?;
            if request.sort.is_empty()
                && let Some(fallback) = self.dialect.order_by_fallback()
            {
                sql.push(' ');
                sql.push_str(fallback);
            }
            let pagination = self
                .dialect
                .pagination_clause(request.limit, request.offset);
            if !pagination.is_empty() {
                sql.push(' ');
                sql.push_str(&pagination);
            }
        }
        if let Some(lock) = request.lock {
            let lock_clause = self.dialect.lock_clause(lock)?;
            if !lock_clause.is_empty() {
                sql.push(' ');
                sql.push_str(&lock_clause);
            }
        }
        Ok(sql)
    }

    fn render_selection(
        &mut self,
        selection: &Selection,
    ) -> Result<(String, Vec<String>), StorageError> {
        match selection {
            Selection::All => Ok(("*".to_string(), Vec::new())),
            Selection::Columns(columns) => {
                self.dialect
                    .capabilities()
                    .require(Capability::Projection)?;
                if columns.is_empty() {
                    return Err(StorageError::invalid_criteria(
                        "projection requires at least one column",
                    ));
                }
                let has_aggregate = columns.iter().any(|column| column.aggregate.is_some());
                let mut group_by = Vec::new();
                let mut rendered = Vec::with_capacity(columns.len());
                for column in columns {
                    let expression = self.render_literal(&column.expression)?;
                    rendered.push(self.render_select_column(column, expression.clone())?);
                    if has_aggregate && column.aggregate.is_none() {
                        group_by.push(expression);
                    }
                }
                Ok((rendered.join(", "), group_by))
            }
        }
    }

    fn render_select_column(
        &mut self,
        column: &SelectColumn,
        expression: String,
    ) -> Result<String, StorageError> {
        let expression = match column.aggregate {
            None => expression,
            Some(aggregate) => {
                let capability = match aggregate {
                    Aggregate::Count => Capability::AggregateCount,
                    Aggregate::CountDistinct => Capability::AggregateCountDistinct,
                    Aggregate::Sum => Capability::AggregateSum,
                    Aggregate::Avg => Capability::AggregateAvg,
                    Aggregate::Max => Capability::AggregateMax,
                    Aggregate::Min => Capability::AggregateMin,
                };
                self.dialect.capabilities().require(capability)?;
                match aggregate {
                    Aggregate::Count => "COUNT(1)".to_string(),
                    Aggregate::CountDistinct => format!("COUNT(DISTINCT {expression})"),
                    Aggregate::Sum => format!("SUM({expression})"),
                    Aggregate::Avg => format!("AVG({expression})"),
                    Aggregate::Max => format!("MAX({expression})"),
                    Aggregate::Min => format!("MIN({expression})"),
                }
            }
        };
        match &column.alias {
            Some(alias) if !alias.trim().is_empty() => Ok(format!(
                "{expression} AS {}",
                self.dialect.quote_identifier(alias)
            )),
            _ => Ok(expression),
        }
    }

    fn render_count_inner(
        &mut self,
        table: &TableRef,
        criteria: &Criteria,
        hints: &[QueryHint],
    ) -> Result<String, StorageError> {
        let hint = self.hint_prefix(hints)?;
        let table_name = self.table_name(table)?;
        let where_clause = self.where_clause(criteria)?;
        Ok(format!(
            "SELECT {hint}COUNT(*) AS __ng_count FROM {table_name}{where_clause}"
        ))
    }

    fn render_insert_inner(
        &mut self,
        table: &TableRef,
        rows: &[Row],
    ) -> Result<String, StorageError> {
        if rows.is_empty() {
            return Err(StorageError::invalid_criteria(
                "insert requires at least one row",
            ));
        }
        let first = &rows[0];
        if first.is_empty() {
            return Err(StorageError::invalid_criteria(
                "insert row must have at least one column",
            ));
        }
        if rows.len() > 1 {
            self.dialect
                .capabilities()
                .require(Capability::BatchInsert)?;
        }
        let columns: Vec<String> = first
            .keys()
            .map(|column| self.dialect.quote_identifier(column))
            .collect();
        let expected_keys: std::collections::BTreeSet<&str> =
            first.keys().map(String::as_str).collect();
        let mut value_groups = Vec::with_capacity(rows.len());
        for row in rows {
            let keys: std::collections::BTreeSet<&str> = row.keys().map(String::as_str).collect();
            if keys != expected_keys {
                return Err(StorageError::invalid_criteria(
                    "all inserted rows must have the same columns",
                ));
            }
            let mut values = Vec::with_capacity(first.len());
            for column in first.keys() {
                let value = row.get(column).cloned().unwrap_or(Value::Null);
                values.push(self.render_assignment_value(value));
            }
            value_groups.push(format!("({})", values.join(", ")));
        }
        Ok(format!(
            "INSERT INTO {} ({}) VALUES {}",
            self.table_name(table)?,
            columns.join(", "),
            value_groups.join(", ")
        ))
    }

    fn render_assignment_value(&mut self, value: Value) -> String {
        match value {
            Value::Null => "NULL".to_string(),
            other => self.bind(other),
        }
    }

    fn render_update_inner(&mut self, request: &UpdateRequest) -> Result<String, StorageError> {
        require_non_empty_criteria(&request.criteria, "update")?;
        if request.values.is_empty() {
            return Err(StorageError::invalid_criteria(
                "update requires at least one column",
            ));
        }
        let hint = self.hint_prefix(&request.hints)?;
        let table = self.table_name(&request.table)?;
        let mut assignments = Vec::with_capacity(request.values.len());
        let keys: Vec<String> = request.values.keys().cloned().collect();
        for key in keys {
            let value = request.values.get(&key).cloned().unwrap_or(Value::Null);
            assignments.push(format!(
                "{} = {}",
                self.dialect.quote_identifier(&key),
                self.render_assignment_value(value)
            ));
        }
        let where_clause = self.where_clause(&request.criteria)?;
        Ok(format!(
            "UPDATE {hint}{table} SET {}{where_clause}",
            assignments.join(", ")
        ))
    }

    fn render_delete_inner(&mut self, request: &DeleteRequest) -> Result<String, StorageError> {
        require_non_empty_criteria(&request.criteria, "delete")?;
        let hint = self.hint_prefix(&request.hints)?;
        let table = self.table_name(&request.table)?;
        let where_clause = self.where_clause(&request.criteria)?;
        Ok(format!("DELETE FROM {hint}{table}{where_clause}"))
    }
}
