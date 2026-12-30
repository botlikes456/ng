use mongodb::bson::{Bson, Document, doc};
use ng_storage::{
    Aggregate, ComputedLiteral, ComputedOp, Condition, Criteria, CriteriaOp, Expr,
    FindRequest, Joint, JointOp, Literal, SelectColumn, Selection, SortKey, StorageError,
};
use ng_model::Value;

use super::codec::value_to_bson;

fn invalid(message: impl Into<String>) -> StorageError {
    StorageError::invalid_criteria(message.into())
}

fn arg(args: &[Literal], index: usize) -> Result<&Literal, StorageError> {
    args.get(index)
        .ok_or_else(|| invalid(format!("computed expression misses argument {index}")))
}

fn value_as_string(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn regex_escape(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for ch in text.chars() {
        if matches!(
            ch,
            '.' | '^' | '$' | '*' | '+' | '?' | '(' | ')' | '[' | ']' | '{' | '}' | '|' | '\\'
        ) {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    escaped
}

fn string_expression(expression: Bson) -> Bson {
    Bson::Document(doc! {
        "$toString": {
            "$ifNull": [expression, Bson::String(String::new())]
        }
    })
}

fn to_date_expression(expression: Bson) -> Bson {
    Bson::Document(doc! { "$toDate": expression })
}

fn week_expression(date: Bson, unit: &str) -> Bson {
    let date = to_date_expression(date);
    let day_offset = if unit == "year" {
        Bson::Document(doc! { "$subtract": [ { "$dayOfYear": "$$d" }, 1 ] })
    } else {
        Bson::Document(doc! { "$subtract": [ { "$dayOfMonth": "$$d" }, 1 ] })
    };
    let first_date = if unit == "year" {
        Bson::Document(doc! {
            "$dateFromParts": {
                "year": { "$year": "$$d" },
                "month": 1,
                "day": 1
            }
        })
    } else {
        Bson::Document(doc! {
            "$dateFromParts": {
                "year": { "$year": "$$d" },
                "month": { "$month": "$$d" },
                "day": 1
            }
        })
    };
    let offset = Bson::Document(doc! {
        "$subtract": [ { "$dayOfWeek": "$$first" }, 1 ]
    });
    Bson::Document(doc! {
        "$let": {
            "vars": { "d": date },
            "in": {
                "$let": {
                    "vars": { "first": first_date },
                    "in": {
                        "$floor": {
                            "$divide": [
                                { "$add": [ day_offset, offset ] },
                                7
                            ]
                        }
                    }
                }
            }
        }
    })
}

fn fold_binary(operator: &str, expressions: Vec<Bson>) -> Bson {
    let mut iter = expressions.into_iter();
    let first = iter.next().unwrap_or(Bson::Null);
    iter.fold(first, |left, right| {
        Bson::Document(doc! { operator: [left, right] })
    })
}

fn date_operation(args: &[Literal], op: ComputedOp) -> Result<Bson, StorageError> {
    let first = to_date_expression(compile_literal(arg(args, 0)?)?);
    Ok(match op {
        ComputedOp::YearOf => Bson::Document(doc! { "$year": first }),
        ComputedOp::HalfYearOf => Bson::Document(doc! {
            "$cond": [ { "$lte": [ { "$month": first }, 6 ] }, 1, 2 ]
        }),
        ComputedOp::QuarterOf => Bson::Document(doc! { "$quarter": first }),
        ComputedOp::MonthOf => Bson::Document(doc! { "$month": first }),
        ComputedOp::WeekOfYear => week_expression(Bson::Document(doc! { "$toDate": first }), "year"),
        ComputedOp::WeekOfMonth => week_expression(Bson::Document(doc! { "$toDate": first }), "month"),
        ComputedOp::DayOfMonth => Bson::Document(doc! { "$dayOfMonth": first }),
        ComputedOp::DayOfWeek => Bson::Document(doc! { "$dayOfWeek": first }),
        _ => return Err(invalid("unsupported date operation")),
    })
}

fn parse_move_pattern(pattern: &str) -> Result<Vec<(char, i64)>, StorageError> {
    let mut operations = Vec::new();
    let mut number = String::new();
    for ch in pattern.chars() {
        if ch.is_ascii_digit() {
            number.push(ch);
            continue;
        }
        let amount = if number.is_empty() {
            1
        } else {
            number.parse::<i64>().unwrap_or(0)
        };
        number.clear();
        match ch {
            'y' | 'Y' => {
                let months = amount
                    .checked_mul(12)
                    .ok_or_else(|| invalid("move-date offset overflows"))?;
                operations.push(('m', months));
            }
            'm' | 'M' => operations.push(('m', amount)),
            'd' | 'D' => operations.push(('d', amount)),
            _ => {}
        }
    }
    if !number.is_empty() {
        let amount = number.parse::<i64>().unwrap_or(0);
        operations.push(('d', amount));
    }
    Ok(operations)
}

fn move_date_expression(args: &[Literal]) -> Result<Bson, StorageError> {
    let start = to_date_expression(compile_literal(arg(args, 0)?)?);
    let pattern = match arg(args, 1)? {
        Literal::Value(value) => value_as_string(value),
        _ => {
            return Err(invalid(
                "move-date pattern must be a literal for mongo storage",
            ));
        }
    };
    let mut current = start;
    for (unit, amount) in parse_move_pattern(&pattern)? {
        let unit = if unit == 'm' { "month" } else { "day" };
        current = Bson::Document(doc! {
            "$dateAdd": {
                "startDate": current,
                "unit": unit,
                "amount": amount
            }
        });
    }
    Ok(current)
}

fn format_date_expression(args: &[Literal]) -> Result<Bson, StorageError> {
    let date = to_date_expression(compile_literal(arg(args, 0)?)?);
    let pattern = match arg(args, 1)? {
        Literal::Value(value) => value_as_string(value),
        _ => {
            return Err(invalid(
                "format-date pattern must be a literal for mongo storage",
            ));
        }
    };
    let pattern = pattern
        .replace('Y', "%Y")
        .replace('M', "%m")
        .replace('D', "%d")
        .replace('h', "%H")
        .replace('H', "%I")
        .replace('m', "%M")
        .replace('s', "%S");
    Ok(Bson::Document(doc! {
        "$dateToString": {
            "date": date,
            "format": pattern
        }
    }))
}

fn compile_computed(computed: &ComputedLiteral) -> Result<Bson, StorageError> {
    match computed {
        ComputedLiteral::Function { op, args } => match op {
            ComputedOp::Add
            | ComputedOp::Subtract
            | ComputedOp::Multiply
            | ComputedOp::Divide
            | ComputedOp::Modulus => {
                if args.len() < 2 {
                    return Err(invalid(
                        "arithmetic computation requires at least two operands",
                    ));
                }
                let expressions = args
                    .iter()
                    .map(compile_literal)
                    .collect::<Result<Vec<_>, StorageError>>()?;
                let operator = match op {
                    ComputedOp::Add => "$add",
                    ComputedOp::Subtract => "$subtract",
                    ComputedOp::Multiply => "$multiply",
                    ComputedOp::Divide => "$divide",
                    ComputedOp::Modulus => "$mod",
                    _ => return Err(invalid("unsupported arithmetic operation")),
                };
                if operator == "$add" || operator == "$multiply" {
                    Ok(Bson::Document(doc! { operator: expressions }))
                } else {
                    Ok(fold_binary(operator, expressions))
                }
            }
            ComputedOp::YearOf
            | ComputedOp::HalfYearOf
            | ComputedOp::QuarterOf
            | ComputedOp::MonthOf
            | ComputedOp::WeekOfYear
            | ComputedOp::WeekOfMonth
            | ComputedOp::DayOfMonth
            | ComputedOp::DayOfWeek => date_operation(args, *op),
            ComputedOp::Concat => {
                let values = args
                    .iter()
                    .map(compile_literal)
                    .map(|value| value.map(string_expression))
                    .collect::<Result<Vec<_>, StorageError>>()?;
                Ok(Bson::Document(doc! { "$concat": values }))
            }
            ComputedOp::YearDiff => {
                let left = to_date_expression(compile_literal(arg(args, 0)?)?);
                let right = to_date_expression(compile_literal(arg(args, 1)?)?);
                Ok(Bson::Document(doc! {
                    "$subtract": [ { "$year": left }, { "$year": right } ]
                }))
            }
            ComputedOp::MonthDiff => {
                let left = to_date_expression(compile_literal(arg(args, 0)?)?);
                let right = to_date_expression(compile_literal(arg(args, 1)?)?);
                let year_diff = Bson::Document(doc! {
                    "$multiply": [
                        { "$subtract": [ { "$year": left.clone() }, { "$year": right.clone() } ] },
                        12
                    ]
                });
                let month_delta = Bson::Document(doc! {
                    "$subtract": [ { "$month": left }, { "$month": right } ]
                });
                Ok(Bson::Document(doc! {
                    "$add": [ year_diff, month_delta ]
                }))
            }
            ComputedOp::DayDiff => {
                let left = to_date_expression(compile_literal(arg(args, 0)?)?);
                let right = to_date_expression(compile_literal(arg(args, 1)?)?);
                Ok(Bson::Document(doc! {
                    "$trunc": {
                        "$divide": [
                            { "$subtract": [ left, right ] },
                            86_400_000
                        ]
                    }
                }))
            }
            ComputedOp::MoveDate => move_date_expression(args),
            ComputedOp::FormatDate => format_date_expression(args),
            ComputedOp::CharLength => {
                let value = compile_literal(arg(args, 0)?)?;
                Ok(Bson::Document(doc! {
                    "$strLenCP": {
                        "$ifNull": [ string_expression(value), "" ]
                    }
                }))
            }
        },
        ComputedLiteral::CaseThen {
            branches,
            otherwise,
        } => {
            let default = match otherwise {
                Some(literal) => compile_literal(literal)?,
                None => Bson::Null,
            };
            if branches.is_empty() {
                return Ok(default);
            }
            let mut compiled = Vec::with_capacity(branches.len());
            for (condition, literal) in branches {
                compiled.push(Bson::Document(doc! {
                    "case": compile_condition(condition)?,
                    "then": compile_literal(literal)?
                }));
            }
            Ok(Bson::Document(doc! {
                "$switch": {
                    "branches": compiled,
                    "default": default
                }
            }))
        }
    }
}

fn compile_literal(literal: &Literal) -> Result<Bson, StorageError> {
    match literal {
        Literal::Value(value) => value_to_bson(value),
        Literal::List(_) => Err(invalid(
            "list literal is only supported as right operand of in/not-in",
        )),
        Literal::Column(column) => Ok(Bson::String(format!("${}", column.name))),
        Literal::Computed(computed) => compile_computed(computed),
    }
}

fn compile_like(left: Bson, right: &Literal, negated: bool) -> Result<Bson, StorageError> {
    let pattern = match right {
        Literal::Value(value) => value_as_string(value),
        _ => {
            return Err(invalid(
                "like operand must be a literal for mongo storage",
            ));
        }
    };
    let matched = Bson::Document(doc! {
        "$regexMatch": {
            "input": string_expression(left),
            "regex": regex_escape(&pattern),
            "options": "i"
        }
    });
    if negated {
        Ok(Bson::Document(doc! { "$not": [ matched ] }))
    } else {
        Ok(matched)
    }
}

fn in_candidates(right: &Literal) -> Result<Vec<Bson>, StorageError> {
    match right {
        Literal::List(items) => items.iter().map(compile_literal).collect(),
        Literal::Value(Value::Array(items)) => items.iter().map(value_to_bson).collect(),
        Literal::Value(Value::String(text)) => Ok(text
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .map(|part| Bson::String(part.to_string()))
            .collect()),
        other => Ok(vec![compile_literal(other)?]),
    }
}

fn blank_expression(left: Bson) -> Bson {
    let is_null = Bson::Document(doc! {
        "$eq": [ left.clone(), Bson::Null ]
    });
    let is_string = Bson::Document(doc! {
        "$eq": [ { "$type": left.clone() }, "string" ]
    });
    let trimmed_empty = Bson::Document(doc! {
        "$eq": [ { "$trim": { "input": left } }, "" ]
    });
    let string_blank = Bson::Document(doc! {
        "$cond": [ is_string, trimmed_empty, false ]
    });
    Bson::Document(doc! {
        "$or": [ is_null, string_blank ]
    })
}

fn compile_condition(condition: &Condition) -> Result<Bson, StorageError> {
    match condition {
        Condition::Expr(expression) => compile_expr(expression),
        Condition::Joint(joint) => compile_joint(joint),
    }
}

fn compile_joint(joint: &Joint) -> Result<Bson, StorageError> {
    if joint.children.is_empty() {
        return Ok(match joint.op {
            JointOp::And => Bson::Document(doc! { "$eq": [1, 1] }),
            JointOp::Or => Bson::Document(doc! { "$eq": [1, 0] }),
        });
    }
    let children = joint
        .children
        .iter()
        .map(compile_condition)
        .collect::<Result<Vec<_>, StorageError>>()?;
    let operator = match joint.op {
        JointOp::And => "$and",
        JointOp::Or => "$or",
    };
    Ok(Bson::Document(doc! { operator: children }))
}

fn compile_expr(expression: &Expr) -> Result<Bson, StorageError> {
    let left = compile_literal(&expression.left)?;
    let require_right = || -> Result<&Literal, StorageError> {
        expression
            .right
            .as_ref()
            .ok_or_else(|| invalid("operator requires right operand"))
    };
    Ok(match expression.op {
        CriteriaOp::IsEmpty => Bson::Document(doc! {
            "$or": [
                { "$eq": [ left.clone(), Bson::Null ] },
                { "$eq": [ left, "" ] }
            ]
        }),
        CriteriaOp::IsNotEmpty => {
            let empty = Bson::Document(doc! {
                "$or": [
                    { "$eq": [ left.clone(), Bson::Null ] },
                    { "$eq": [ left, "" ] }
                ]
            });
            Bson::Document(doc! { "$not": [ empty ] })
        }
        CriteriaOp::IsBlank => blank_expression(left),
        CriteriaOp::IsNotBlank => {
            let blank = blank_expression(left);
            Bson::Document(doc! { "$not": [ blank ] })
        }
        CriteriaOp::In | CriteriaOp::NotIn => {
            let right = match &expression.right {
                Some(right) => right,
                None => {
                    return Err(invalid("in operator requires right operand"));
                }
            };
            let candidates = in_candidates(right)?;
            let inverted = expression.op == CriteriaOp::NotIn;
            if candidates.is_empty() {
                return Ok(Bson::Document(doc! {
                    "$eq": [ if inverted { 1 } else { 0 }, 1 ]
                }));
            }
            let membership = Bson::Document(doc! {
                "$in": [ left, Bson::Array(candidates) ]
            });
            if inverted {
                Bson::Document(doc! { "$not": [ membership ] })
            } else {
                membership
            }
        }
        CriteriaOp::Like | CriteriaOp::NotLike => {
            let right = require_right()?;
            compile_like(left, right, expression.op == CriteriaOp::NotLike)?
        }
        CriteriaOp::Eq
        | CriteriaOp::Ne
        | CriteriaOp::Lt
        | CriteriaOp::Le
        | CriteriaOp::Gt
        | CriteriaOp::Ge => {
            let right = compile_literal(require_right()?)?;
            let operator = match expression.op {
                CriteriaOp::Eq => "$eq",
                CriteriaOp::Ne => "$ne",
                CriteriaOp::Lt => "$lt",
                CriteriaOp::Le => "$lte",
                CriteriaOp::Gt => "$gt",
                CriteriaOp::Ge => "$gte",
                _ => return Err(invalid("unsupported comparison operator")),
            };
            Bson::Document(doc! { operator: [ left, right ] })
        }
    })
}

/// Builds the `$expr` filter document for a criteria. Empty criteria yields `{}`.
pub(crate) fn criteria_filter(criteria: &Criteria) -> Result<Document, StorageError> {
    let expression = criteria_expression(criteria)?;
    Ok(match expression {
        Some(expression) => doc! { "$expr": expression },
        None => Document::new(),
    })
}

pub(crate) fn criteria_expression(criteria: &Criteria) -> Result<Option<Bson>, StorageError> {
    if criteria.0.is_empty() {
        return Ok(None);
    }
    let expressions = criteria
        .0
        .iter()
        .map(compile_condition)
        .collect::<Result<Vec<_>, StorageError>>()?;
    if expressions.len() == 1 {
        return Ok(expressions.into_iter().next());
    }
    Ok(Some(Bson::Document(doc! { "$and": expressions })))
}

fn has_aggregates(selection: &Selection) -> bool {
    matches!(selection, Selection::Columns(columns) if columns.iter().any(|column| column.aggregate.is_some()))
}

fn output_column_name(column: &SelectColumn) -> Result<String, StorageError> {
    column
        .output_name()
        .map(str::to_string)
        .ok_or_else(|| invalid("selection column requires an alias"))
}

fn selection_projection(selection: &Selection) -> Result<Option<Document>, StorageError> {
    match selection {
        Selection::All => Ok(None),
        Selection::Columns(columns) => {
            let mut projection = Document::new();
            if columns.iter().any(|column| column.aggregate.is_some()) {
                return Err(invalid(
                    "aggregate selection must be rendered as a group stage",
                ));
            }
            projection.insert("_id", 0);
            for column in columns {
                let name = output_column_name(column)?;
                projection.insert(name, compile_literal(&column.expression)?);
            }
            Ok(Some(projection))
        }
    }
}

fn aggregate_stages(columns: &[SelectColumn]) -> Result<Vec<Document>, StorageError> {
    let mut group_keys: Vec<String> = Vec::new();
    let mut group_expressions: Vec<Bson> = Vec::new();
    let mut accumulator_names: Vec<(usize, String)> = Vec::new();
    let mut accumulators = Document::new();
    for (index, column) in columns.iter().enumerate() {
        if column.aggregate.is_none() {
            let name = output_column_name(column)?;
            group_keys.push(name);
            group_expressions.push(compile_literal(&column.expression)?);
        } else {
            let key = format!("agg_{index}");
            let expression = compile_literal(&column.expression)?;
            let accumulator = match column.aggregate {
                Some(Aggregate::Count) => Bson::Document(doc! { "$sum": 1 }),
                Some(Aggregate::CountDistinct) => {
                    Bson::Document(doc! { "$addToSet": expression })
                }
                Some(Aggregate::Sum) => Bson::Document(doc! { "$sum": expression }),
                Some(Aggregate::Avg) => Bson::Document(doc! { "$avg": expression }),
                Some(Aggregate::Max) => Bson::Document(doc! { "$max": expression }),
                Some(Aggregate::Min) => Bson::Document(doc! { "$min": expression }),
                None => Bson::Null,
            };
            accumulators.insert(key.clone(), accumulator);
            accumulator_names.push((index, key));
        }
    }
    let group_id = if group_expressions.is_empty() {
        Bson::Null
    } else {
        Bson::Array(group_expressions)
    };
    let mut group = Document::new();
    group.insert("_id", group_id);
    for (key, value) in &accumulators {
        group.insert(key.clone(), value.clone());
    }
    let mut projection = Document::new();
    projection.insert("_id", 0);
    for (position, name) in group_keys.iter().enumerate() {
        projection.insert(
            name.clone(),
            Bson::Document(doc! { "$arrayElemAt": [ "$_id", position as i64 ] }),
        );
    }
    for (index, key) in accumulator_names {
        let column = columns
            .get(index)
            .ok_or_else(|| invalid("aggregate column index is out of range"))?;
        let name = output_column_name(column)?;
        let value = match column.aggregate {
            Some(Aggregate::CountDistinct) => {
                Bson::Document(doc! { "$size": format!("${key}") })
            }
            _ => Bson::String(format!("${key}")),
        };
        projection.insert(name, value);
    }
    Ok(vec![
        doc! { "$group": group },
        doc! { "$project": projection },
    ])
}

fn sort_document(sort: &[SortKey]) -> Option<Document> {
    if sort.is_empty() {
        return None;
    }
    let mut document = Document::new();
    for key in sort {
        let direction = match key.direction {
            ng_storage::SortDirection::Asc => 1,
            ng_storage::SortDirection::Desc => -1,
        };
        document.insert(key.column.clone(), direction);
    }
    Some(document)
}

fn skip_limit_stages(request: &FindRequest) -> Result<Vec<Document>, StorageError> {
    let mut stages = Vec::new();
    if let Some(offset) = request.offset
        && offset > 0
    {
        stages.push(doc! { "$skip": i64::from(offset) });
    }
    if let Some(limit) = request.limit {
        if limit == 0 {
            return Err(invalid("limit must be greater than 0"));
        }
        stages.push(doc! { "$limit": i64::from(limit) });
    }
    Ok(stages)
}

fn match_stage(criteria: &Criteria) -> Result<Option<Document>, StorageError> {
    Ok(criteria_expression(criteria)?.map(|expression| doc! { "$match": { "$expr": expression } }))
}

/// Builds the aggregation pipeline used by `find`.
pub(crate) fn find_pipeline(request: &FindRequest) -> Result<Vec<Document>, StorageError> {
    let mut stages = Vec::new();
    if let Some(stage) = match_stage(&request.criteria)? {
        stages.push(stage);
    }
    let aggregate = has_aggregates(&request.selection);
    let sort = sort_document(&request.sort);
    if aggregate || request.distinct {
        if aggregate {
            let columns = match &request.selection {
                Selection::Columns(columns) => columns.as_slice(),
                Selection::All => &[],
            };
            stages.extend(aggregate_stages(columns)?);
        } else if let Some(projection) = selection_projection(&request.selection)? {
            stages.push(doc! { "$project": projection });
        } else {
            stages.push(doc! { "$project": { "_id": 0 } });
        }
        if request.distinct {
            stages.push(doc! { "$group": { "_id": "$$ROOT" } });
            stages.push(doc! { "$replaceRoot": { "newRoot": "$_id" } });
        }
        if let Some(sort) = sort {
            stages.push(doc! { "$sort": sort });
        }
        stages.extend(skip_limit_stages(request)?);
    } else {
        if let Some(sort) = sort {
            stages.push(doc! { "$sort": sort });
        }
        stages.extend(skip_limit_stages(request)?);
        if let Some(projection) = selection_projection(&request.selection)? {
            stages.push(doc! { "$project": projection });
        }
    }
    Ok(stages)
}

/// Builds the aggregation pipeline that counts rows for a find/page query.
pub(crate) fn count_pipeline_for_find(request: &FindRequest) -> Result<Vec<Document>, StorageError> {
    let mut stages = Vec::new();
    if let Some(stage) = match_stage(&request.criteria)? {
        stages.push(stage);
    }
    let aggregate = has_aggregates(&request.selection);
    if aggregate {
        let columns = match &request.selection {
            Selection::Columns(columns) => columns.as_slice(),
            Selection::All => &[],
        };
        stages.extend(aggregate_stages(columns)?);
        if request.distinct {
            stages.push(doc! { "$group": { "_id": "$$ROOT" } });
            stages.push(doc! { "$replaceRoot": { "newRoot": "$_id" } });
        }
    } else if request.distinct {
        if let Some(projection) = selection_projection(&request.selection)? {
            stages.push(doc! { "$project": projection });
        } else {
            stages.push(doc! { "$project": { "_id": 0 } });
        }
        stages.push(doc! { "$group": { "_id": "$$ROOT" } });
        stages.push(doc! { "$replaceRoot": { "newRoot": "$_id" } });
    }
    stages.push(doc! { "$count": "__ng_count" });
    Ok(stages)
}

/// Builds the aggregation pipeline that counts rows for a plain count request.
pub(crate) fn count_pipeline(criteria: &Criteria) -> Result<Vec<Document>, StorageError> {
    let mut stages = Vec::new();
    if let Some(stage) = match_stage(criteria)? {
        stages.push(stage);
    }
    stages.push(doc! { "$count": "__ng_count" });
    Ok(stages)
}

/// Builds the aggregation pipeline used by exists.
pub(crate) fn exists_pipeline(criteria: &Criteria) -> Result<Vec<Document>, StorageError> {
    let mut stages = Vec::new();
    if let Some(stage) = match_stage(criteria)? {
        stages.push(stage);
    }
    stages.push(doc! { "$limit": 1 });
    Ok(stages)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ng_model::Value;
    use ng_storage::{ColumnRef, ComputedLiteral, SortDirection};

    fn column(name: &str) -> Literal {
        Literal::Column(ColumnRef::new(name))
    }

    fn function(op: ComputedOp, args: Vec<Literal>) -> Literal {
        Literal::Computed(ComputedLiteral::Function { op, args })
    }

    fn bson_text(value: Bson) -> String {
        let document = doc! { "v": value };
        document.to_string()
    }

    #[test]
    fn criteria_filters_cover_operators() {
        let empty = criteria_filter(&Criteria::empty()).unwrap();
        assert!(empty.is_empty());
        let cases: Vec<(Expr, &str)> = vec![
            (
                Expr { left: column("a"), op: CriteriaOp::IsEmpty, right: None },
                "$eq",
            ),
            (
                Expr {
                    left: column("a"),
                    op: CriteriaOp::In,
                    right: Some(Literal::Value(Value::String("a, b,,".to_string()))),
                },
                "$in",
            ),
            (
                Expr {
                    left: column("a"),
                    op: CriteriaOp::NotIn,
                    right: Some(Literal::List(Vec::new())),
                },
                "$eq",
            ),
            (
                Expr {
                    left: column("a"),
                    op: CriteriaOp::Like,
                    right: Some(Literal::Value(Value::String("a.b".to_string()))),
                },
                "$regexMatch",
            ),
            (
                Expr {
                    left: column("a"),
                    op: CriteriaOp::NotLike,
                    right: Some(Literal::Value(Value::Null)),
                },
                "$not",
            ),
            (
                Expr {
                    left: column("a"),
                    op: CriteriaOp::Eq,
                    right: Some(Literal::Value(Value::Int(1))),
                },
                "$eq",
            ),
        ];
        for (expr, expected) in cases {
            let filter = criteria_filter(&Criteria::single(Condition::Expr(expr))).unwrap();
            assert!(filter.to_string().contains(expected), "{}", filter);
        }
        let not_empty = Expr { left: column("a"), op: CriteriaOp::IsNotEmpty, right: None };
        assert!(criteria_filter(&Criteria::single(Condition::Expr(not_empty)))
            .unwrap()
            .to_string()
            .contains("$not"));
        for op in [
            CriteriaOp::IsBlank,
            CriteriaOp::IsNotBlank,
            CriteriaOp::Ne,
            CriteriaOp::Lt,
            CriteriaOp::Le,
            CriteriaOp::Gt,
            CriteriaOp::Ge,
        ] {
            let expr = Expr {
                left: column("a"),
                op,
                right: if matches!(op, CriteriaOp::IsBlank | CriteriaOp::IsNotBlank) {
                    None
                } else {
                    Some(Literal::Value(Value::Int(2)))
                },
            };
            assert!(criteria_filter(&Criteria::single(Condition::Expr(expr))).is_ok());
        }
        let in_string = Expr {
            left: column("a"),
            op: CriteriaOp::In,
            right: Some(Literal::Value(Value::String("x, y".to_string()))),
        };
        let filter = criteria_filter(&Criteria::single(Condition::Expr(in_string))).unwrap();
        assert!(filter.to_string().contains("\"x\""));
        assert!(filter.to_string().contains("\"y\""));
    }

    #[test]
    fn criteria_reports_missing_or_unsupported_operands() {
        for expr in [
            Expr { left: column("a"), op: CriteriaOp::In, right: None },
            Expr { left: column("a"), op: CriteriaOp::Eq, right: None },
            Expr { left: column("a"), op: CriteriaOp::Like, right: None },
            Expr {
                left: column("a"),
                op: CriteriaOp::Like,
                right: Some(column("b")),
            },
        ] {
            assert!(criteria_filter(&Criteria::single(Condition::Expr(expr))).is_err());
        }
        let joint = Condition::Joint(Joint {
            op: JointOp::And,
            children: Vec::new(),
        });
        assert!(criteria_filter(&Criteria::single(joint)).unwrap().to_string().contains("$eq"));
        let joint_or = Condition::Joint(Joint {
            op: JointOp::Or,
            children: vec![Condition::Expr(Expr {
                left: column("a"),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(1))),
            })],
        });
        assert!(criteria_filter(&Criteria::single(joint_or)).is_ok());
    }

    #[test]
    fn computed_literals_compile_every_operator() {
        let args = vec![column("a"), column("b")];
        let binary_ops = [
            ComputedOp::Add,
            ComputedOp::Subtract,
            ComputedOp::Multiply,
            ComputedOp::Divide,
            ComputedOp::Modulus,
        ];
        for op in binary_ops {
            let expr = Expr {
                left: function(op, args.clone()),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(1))),
            };
            let filter = criteria_filter(&Criteria::single(Condition::Expr(expr))).unwrap();
            assert!(!filter.is_empty());
        }
        for op in [
            ComputedOp::YearOf,
            ComputedOp::HalfYearOf,
            ComputedOp::QuarterOf,
            ComputedOp::MonthOf,
            ComputedOp::WeekOfYear,
            ComputedOp::WeekOfMonth,
            ComputedOp::DayOfMonth,
            ComputedOp::DayOfWeek,
        ] {
            let expr = Expr {
                left: function(op, vec![column("d")]),
                op: CriteriaOp::Ge,
                right: Some(Literal::Value(Value::Int(1))),
            };
            assert!(criteria_filter(&Criteria::single(Condition::Expr(expr))).is_ok());
        }
        for op in [ComputedOp::YearDiff, ComputedOp::MonthDiff, ComputedOp::DayDiff] {
            let expr = Expr {
                left: function(op, args.clone()),
                op: CriteriaOp::Ge,
                right: Some(Literal::Value(Value::Int(1))),
            };
            assert!(criteria_filter(&Criteria::single(Condition::Expr(expr))).is_ok());
        }
        let concat = Expr {
            left: function(ComputedOp::Concat, args.clone()),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::String("ab".to_string()))),
        };
        assert!(criteria_filter(&Criteria::single(Condition::Expr(concat))).is_ok());
        let move_date = Expr {
            left: function(
                ComputedOp::MoveDate,
                vec![
                    column("d"),
                    Literal::Value(Value::String("1y2m3d".to_string())),
                ],
            ),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::String("2024-01-01".to_string()))),
        };
        assert!(criteria_filter(&Criteria::single(Condition::Expr(move_date))).is_ok());
        let format_date = Expr {
            left: function(
                ComputedOp::FormatDate,
                vec![
                    column("d"),
                    Literal::Value(Value::String("Y-M-D".to_string())),
                ],
            ),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::String("2024-01-01".to_string()))),
        };
        assert!(criteria_filter(&Criteria::single(Condition::Expr(format_date))).is_ok());
        let char_length = Expr {
            left: function(ComputedOp::CharLength, vec![column("a")]),
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Int(1))),
        };
        assert!(criteria_filter(&Criteria::single(Condition::Expr(char_length))).is_ok());
        let case_then = Literal::Computed(ComputedLiteral::CaseThen {
            branches: vec![(
                Condition::Expr(Expr {
                    left: column("a"),
                    op: CriteriaOp::Eq,
                    right: Some(Literal::Value(Value::Int(1))),
                }),
                Literal::Value(Value::String("one".to_string())),
            )],
            otherwise: Some(Box::new(Literal::Value(Value::String("other".to_string())))),
        });
        let case_expr = Expr {
            left: case_then,
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::String("one".to_string()))),
        };
        assert!(criteria_filter(&Criteria::single(Condition::Expr(case_expr))).is_ok());
        let empty_case = Literal::Computed(ComputedLiteral::CaseThen {
            branches: Vec::new(),
            otherwise: None,
        });
        let expr = Expr {
            left: empty_case,
            op: CriteriaOp::Eq,
            right: Some(Literal::Value(Value::Null)),
        };
        assert!(criteria_filter(&Criteria::single(Condition::Expr(expr))).is_ok());
    }

    #[test]
    fn computed_literals_report_invalid_arguments() {
        for expr in [
            Expr {
                left: function(ComputedOp::Add, vec![column("a")]),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(0))),
            },
            Expr {
                left: function(ComputedOp::YearOf, Vec::new()),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(0))),
            },
            Expr {
                left: function(ComputedOp::YearDiff, vec![column("a")]),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(0))),
            },
            Expr {
                left: function(ComputedOp::MoveDate, vec![column("d")]),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(0))),
            },
            Expr {
                left: function(
                    ComputedOp::MoveDate,
                    vec![column("d"), column("p")],
                ),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(0))),
            },
            Expr {
                left: function(
                    ComputedOp::MoveDate,
                    vec![
                        column("d"),
                        Literal::Value(Value::String("9223372036854775807y".to_string())),
                    ],
                ),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(0))),
            },
            Expr {
                left: function(ComputedOp::FormatDate, vec![column("d"), column("p")]),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(0))),
            },
            Expr {
                left: function(ComputedOp::CharLength, Vec::new()),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(0))),
            },
            Expr {
                left: Literal::List(vec![Literal::Value(Value::Int(1))]),
                op: CriteriaOp::Eq,
                right: Some(Literal::Value(Value::Int(0))),
            },
        ] {
            assert!(criteria_filter(&Criteria::single(Condition::Expr(expr))).is_err());
        }
    }

    #[test]
    fn find_and_count_pipelines_cover_selection_modes() {
        let all = FindRequest::new("items");
        assert!(find_pipeline(&all).unwrap().is_empty());
        let distinct_all = FindRequest::new("items").distinct(true);
        let pipeline = find_pipeline(&distinct_all).unwrap();
        assert!(pipeline.iter().any(|stage| stage.contains_key("$group")));

        let columns = Selection::Columns(vec![
            SelectColumn::column("a"),
            SelectColumn::aliased(column("b"), "alias"),
        ]);
        let projected = FindRequest::new("items")
            .columns(columns.clone())
            .sort(vec![SortKey {
                column: "a".to_string(),
                direction: SortDirection::Desc,
            }])
            .offset(2)
            .limit(5);
        let pipeline = find_pipeline(&projected).unwrap();
        assert_eq!(pipeline[0].get_document("$sort").unwrap().get_i32("a").unwrap(), -1);
        assert_eq!(pipeline[1].get_i64("$skip").unwrap(), 2);
        assert_eq!(pipeline[2].get_i64("$limit").unwrap(), 5);
        assert!(pipeline[3].contains_key("$project"));

        let distinct_columns = FindRequest::new("items")
            .columns(columns.clone())
            .distinct(true);
        assert!(find_pipeline(&distinct_columns).unwrap().iter().any(|stage| stage.contains_key("$project")));

        let aggregate = Selection::Columns(vec![
            SelectColumn::column("group"),
            SelectColumn::aggregated(column("amount"), Aggregate::Sum, "total"),
            SelectColumn::aggregated(column("amount"), Aggregate::CountDistinct, "distinct"),
            SelectColumn::aggregated(column("amount"), Aggregate::Count, "count"),
            SelectColumn::aggregated(column("amount"), Aggregate::Avg, "avg"),
            SelectColumn::aggregated(column("amount"), Aggregate::Max, "max"),
            SelectColumn::aggregated(column("amount"), Aggregate::Min, "min"),
        ]);
        let aggregate_request = FindRequest::new("items").columns(aggregate.clone());
        let pipeline = find_pipeline(&aggregate_request).unwrap();
        assert!(pipeline.iter().any(|stage| stage.contains_key("$group")));
        assert!(pipeline.iter().any(|stage| stage.contains_key("$project")));

        let aggregate_only = Selection::Columns(vec![SelectColumn::aggregated(
            column("amount"),
            Aggregate::Sum,
            "total",
        )]);
        let pipeline = find_pipeline(&FindRequest::new("items").columns(aggregate_only.clone())).unwrap();
        assert!(pipeline[0].get_document("$group").unwrap().contains_key("agg_0"));
        let count = count_pipeline_for_find(&aggregate_request).unwrap();
        assert_eq!(count.last().unwrap().get_str("$count").unwrap(), "__ng_count");
        let distinct_count = count_pipeline_for_find(&distinct_columns).unwrap();
        assert_eq!(distinct_count.last().unwrap().get_str("$count").unwrap(), "__ng_count");
        let distinct_all_count = count_pipeline_for_find(&distinct_all).unwrap();
        assert!(distinct_all_count.iter().any(|stage| stage.contains_key("$replaceRoot")));
        let plain_count = count_pipeline_for_find(&all).unwrap();
        assert_eq!(plain_count.len(), 1);
        let count_req = count_pipeline(&Criteria::empty()).unwrap();
        assert_eq!(count_req.len(), 1);
        assert!(exists_pipeline(&Criteria::empty()).unwrap().iter().any(|stage| stage.contains_key("$limit")));
    }

    #[test]
    fn pipeline_reports_invalid_requests() {
        let zero_limit = FindRequest::new("items").limit(0);
        assert!(find_pipeline(&zero_limit).is_err());
        let invalid_alias = Selection::Columns(vec![SelectColumn::new(function(
            ComputedOp::YearOf,
            vec![column("d")],
        ))]);
        let request = FindRequest::new("items").columns(invalid_alias);
        assert!(find_pipeline(&request).is_err());
        let aggregate_selection_error = selection_projection(&Selection::Columns(vec![
            SelectColumn::aggregated(column("a"), Aggregate::Count, "c"),
        ]));
        assert!(aggregate_selection_error.is_err());
        let _ = bson_text(Bson::Int32(1));
    }
}
