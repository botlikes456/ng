use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use async_trait::async_trait;
use bigdecimal::Zero;
use indexmap::IndexMap;

use crate::model::{Page, Row, Value};
use crate::storage::{
    Aggregate, BackendKind, Capability, ColumnSpec, ColumnType, CountRequest, Criteria,
    DeleteRequest, FindRequest, PageRequest, SchemaChange, SchemaDelta, SelectColumn, Selection,
    Storage, StorageCapabilities, StorageError, StorageOps, StorageSession, TableRef, TableSpec,
    UpdateRequest, compute_page, eval::evaluate_literal, evaluate_criteria, page_offset,
    require_non_empty_criteria,
};

#[derive(Clone, Default)]
struct MemoryTable {
    spec: Option<TableSpec>,
    rows: Vec<Row>,
}

#[derive(Clone, Default)]
struct MemoryStore {
    tables: HashMap<String, MemoryTable>,
}

fn table_key(table: &TableRef) -> String {
    match &table.namespace {
        Some(namespace) if !namespace.trim().is_empty() => {
            format!("{}.{}", namespace.trim(), table.name)
        }
        _ => table.name.clone(),
    }
}

pub struct MemoryStorage {
    store: Arc<RwLock<MemoryStore>>,
}

impl Default for MemoryStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryStorage {
    pub fn new() -> Self {
        Self {
            store: Arc::new(RwLock::new(MemoryStore::default())),
        }
    }

    pub fn default_capabilities() -> StorageCapabilities {
        StorageCapabilities::new(BackendKind::Memory).with_all([
            Capability::Transactions,
            Capability::RowLock,
            Capability::RowLockNoWait,
            Capability::SkipLocked,
            Capability::SchemaCreate,
            Capability::SchemaAlter,
            Capability::SchemaDrop,
            Capability::SchemaReflect,
            Capability::SchemaTruncate,
            Capability::Distinct,
            Capability::Projection,
            Capability::GroupBy,
            Capability::AggregateCount,
            Capability::AggregateCountDistinct,
            Capability::AggregateSum,
            Capability::AggregateAvg,
            Capability::AggregateMax,
            Capability::AggregateMin,
            Capability::CriteriaIn,
            Capability::CriteriaLike,
            Capability::CriteriaComputedArithmetic,
            Capability::CriteriaComputedDate,
            Capability::CriteriaComputedCase,
            Capability::SortMultiple,
            Capability::OffsetPagination,
            Capability::BatchInsert,
            Capability::NativeJson,
            Capability::QueryHints,
        ])
    }

    fn read_store(&self) -> std::sync::RwLockReadGuard<'_, MemoryStore> {
        self.store.read().expect("memory store lock poisoned")
    }

    fn write_store(&self) -> std::sync::RwLockWriteGuard<'_, MemoryStore> {
        self.store.write().expect("memory store lock poisoned")
    }
}

pub struct MemorySession {
    base: Arc<RwLock<MemoryStore>>,
    snapshot: Mutex<MemoryStore>,
}

fn output_name(column: &SelectColumn, index: usize) -> String {
    if let Some(alias) = &column.alias
        && !alias.trim().is_empty()
    {
        return alias.clone();
    }
    match &column.expression {
        crate::storage::Literal::Column(column) => column.name.clone(),
        _ => format!("column_{}", index + 1),
    }
}

fn output_row_key(column: &SelectColumn, index: usize) -> String {
    output_name(column, index)
}

fn aggregate_values(
    aggregate: Aggregate,
    column: &SelectColumn,
    rows: &[&Row],
) -> Result<Value, StorageError> {
    match aggregate {
        Aggregate::Count => Ok(Value::Int(rows.len() as i64)),
        Aggregate::CountDistinct => {
            let mut seen: Vec<Value> = Vec::new();
            let mut count = 0i64;
            for row in rows {
                let value = evaluate_literal(&column.expression, row)?;
                if value.is_null() {
                    continue;
                }
                if !seen.contains(&value) {
                    seen.push(value);
                    count += 1;
                }
            }
            Ok(Value::Int(count))
        }
        Aggregate::Sum | Aggregate::Avg => {
            let mut sum = bigdecimal::BigDecimal::zero();
            let mut count = 0i64;
            for row in rows {
                let value = evaluate_literal(&column.expression, row)?;
                if let Some(decimal) = value.as_decimal() {
                    sum += decimal;
                    count += 1;
                }
            }
            if count == 0 && aggregate == Aggregate::Avg {
                Ok(Value::Null)
            } else if aggregate == Aggregate::Avg {
                Ok(Value::Decimal(sum / bigdecimal::BigDecimal::from(count)))
            } else {
                Ok(Value::Decimal(sum))
            }
        }
        Aggregate::Max | Aggregate::Min => {
            let mut selected: Option<Value> = None;
            for row in rows {
                let value = evaluate_literal(&column.expression, row)?;
                if value.is_null() {
                    continue;
                }
                if let Some(current) = &selected {
                    let ordering = crate::storage::compare_values(&value, current)?;
                    let replace = match aggregate {
                        Aggregate::Max => ordering == std::cmp::Ordering::Greater,
                        Aggregate::Min => ordering == std::cmp::Ordering::Less,
                        _ => false,
                    };
                    if replace {
                        selected = Some(value);
                    }
                } else {
                    selected = Some(value);
                }
            }
            Ok(selected.unwrap_or(Value::Null))
        }
    }
}

fn project_rows(rows: &[&Row], selection: &Selection) -> Result<Vec<Row>, StorageError> {
    match selection {
        Selection::All => Ok(rows.iter().map(|row| (*row).clone()).collect()),
        Selection::Columns(columns) => {
            if columns.is_empty() {
                return Err(StorageError::invalid_criteria(
                    "projection requires at least one column",
                ));
            }
            let has_aggregate = columns.iter().any(|column| column.aggregate.is_some());
            if !has_aggregate {
                let mut output = Vec::with_capacity(rows.len());
                for row in rows {
                    let mut output_row = IndexMap::new();
                    for (index, column) in columns.iter().enumerate() {
                        let value = evaluate_literal(&column.expression, row)?;
                        output_row.insert(output_row_key(column, index), value);
                    }
                    output.push(output_row);
                }
                return Ok(output);
            }
            let non_aggregate: Vec<&SelectColumn> = columns
                .iter()
                .filter(|column| column.aggregate.is_none())
                .collect();
            let mut groups: Vec<(Vec<Value>, Vec<&Row>)> = Vec::new();
            if non_aggregate.is_empty() {
                groups.push((Vec::new(), rows.to_vec()));
            } else {
                for row in rows {
                    let mut key = Vec::with_capacity(non_aggregate.len());
                    for column in &non_aggregate {
                        key.push(evaluate_literal(&column.expression, row)?);
                    }
                    if let Some((_, group_rows)) =
                        groups.iter_mut().find(|(group_key, _)| *group_key == key)
                    {
                        group_rows.push(*row);
                    } else {
                        groups.push((key, vec![*row]));
                    }
                }
            }
            let mut output = Vec::with_capacity(groups.len());
            for (key, group_rows) in groups {
                let mut output_row = IndexMap::new();
                let mut non_aggregate_index = 0usize;
                for (index, column) in columns.iter().enumerate() {
                    let value = match column.aggregate {
                        Some(aggregate) => aggregate_values(aggregate, column, &group_rows)?,
                        None => {
                            let value =
                                key.get(non_aggregate_index).cloned().unwrap_or(Value::Null);
                            non_aggregate_index += 1;
                            value
                        }
                    };
                    output_row.insert(output_row_key(column, index), value);
                }
                output.push(output_row);
            }
            Ok(output)
        }
    }
}

fn apply_distinct(rows: Vec<Row>) -> Vec<Row> {
    let mut unique: Vec<Row> = Vec::new();
    for row in rows {
        if !unique.iter().any(|existing| existing == &row) {
            unique.push(row);
        }
    }
    unique
}

fn sort_rows(mut rows: Vec<Row>, request: &FindRequest) -> Vec<Row> {
    if request.sort.is_empty() {
        return rows;
    }
    rows.sort_by(|left, right| {
        for sort in &request.sort {
            let left_value = left.get(&sort.column).cloned().unwrap_or(Value::Null);
            let right_value = right.get(&sort.column).cloned().unwrap_or(Value::Null);
            let ordering = crate::storage::compare_values(&left_value, &right_value)
                .unwrap_or(std::cmp::Ordering::Equal);
            if ordering != std::cmp::Ordering::Equal {
                return match sort.direction {
                    crate::storage::SortDirection::Asc => ordering,
                    crate::storage::SortDirection::Desc => ordering.reverse(),
                };
            }
        }
        std::cmp::Ordering::Equal
    });
    rows
}

fn slice_rows(rows: Vec<Row>, request: &FindRequest) -> Vec<Row> {
    let offset = request.offset.unwrap_or(0) as usize;
    let limit = request.limit.map(|value| value as usize);
    match limit {
        Some(limit) => rows.into_iter().skip(offset).take(limit).collect(),
        None => rows.into_iter().skip(offset).collect(),
    }
}

fn query_rows(store: &MemoryStore, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
    let Some(table) = store.tables.get(&table_key(&request.table)) else {
        return Ok(Vec::new());
    };
    let filtered: Vec<&Row> = if request.criteria.is_empty() {
        table.rows.iter().collect()
    } else {
        table
            .rows
            .iter()
            .filter(|row| evaluate_criteria(&request.criteria, row).unwrap_or(false))
            .collect()
    };
    let mut output = project_rows(&filtered, &request.selection)?;
    if request.distinct {
        output = apply_distinct(output);
    }
    let output = sort_rows(output, request);
    Ok(slice_rows(output, request))
}

fn count_rows(store: &MemoryStore, request: &CountRequest) -> Result<u64, StorageError> {
    let Some(table) = store.tables.get(&table_key(&request.table)) else {
        return Ok(0);
    };
    if request.criteria.is_empty() {
        return Ok(table.rows.len() as u64);
    }
    let mut count = 0u64;
    for row in &table.rows {
        if evaluate_criteria(&request.criteria, row)? {
            count += 1;
        }
    }
    Ok(count)
}

fn page_rows(store: &MemoryStore, request: &PageRequest) -> Result<Page<Row>, StorageError> {
    request.pageable.validate()?;
    let mut query = request.query.clone();
    query.limit = None;
    query.offset = None;
    let rows = query_rows(store, &query)?;
    let item_count = rows.len() as u64;
    if item_count == 0 {
        return Ok(Page::empty(request.pageable.page_size));
    }
    let (page_number, page_count) = compute_page(
        item_count,
        request.pageable.page_size,
        request.pageable.page_number,
    );
    let offset = page_offset(request.pageable.page_size, page_number) as usize;
    let data: Vec<Row> = rows
        .into_iter()
        .skip(offset)
        .take(request.pageable.page_size as usize)
        .collect();
    Ok(Page {
        data,
        page_number,
        page_size: request.pageable.page_size,
        item_count,
        page_count,
    })
}

fn validate_row_columns(table: &MemoryTable, row: &Row) -> Result<(), StorageError> {
    if let Some(spec) = &table.spec {
        for column in row.keys() {
            if spec.column(column).is_none() {
                return Err(StorageError::invalid_schema(format!(
                    "column[{column}] does not exist on table[{}]",
                    spec.table.name
                )));
            }
        }
    }
    Ok(())
}

fn unique_constraints(spec: &TableSpec) -> Vec<Vec<String>> {
    let mut constraints = Vec::new();
    if !spec.primary_key.is_empty() {
        constraints.push(spec.primary_key.clone());
    }
    for index in &spec.indexes {
        if index.unique {
            constraints.push(index.columns.clone());
        }
    }
    constraints
}

fn row_key(row: &Row, columns: &[String]) -> Option<Vec<Value>> {
    let mut key = Vec::with_capacity(columns.len());
    for column in columns {
        let value = row.get(column).cloned().unwrap_or(Value::Null);
        if value.is_null() {
            return None;
        }
        key.push(value);
    }
    Some(key)
}

fn check_unique(table: &MemoryTable, rows: &[Row], candidate: &Row) -> Result<(), StorageError> {
    let Some(spec) = &table.spec else {
        return Ok(());
    };
    for columns in unique_constraints(spec) {
        let Some(key) = row_key(candidate, &columns) else {
            continue;
        };
        if rows
            .iter()
            .any(|row| row_key(row, &columns).as_ref() == Some(&key))
        {
            return Err(StorageError::Constraint {
                kind: crate::storage::ConstraintKind::Unique,
                constraint: Some(columns.join(",")),
                message: format!(
                    "duplicate value for unique constraint[{}] on table[{}]",
                    columns.join(","),
                    table
                        .spec
                        .as_ref()
                        .map(|spec| spec.table.name.as_str())
                        .unwrap_or("")
                ),
            });
        }
    }
    Ok(())
}

fn insert_row(
    store: &mut MemoryStore,
    table_ref: &TableRef,
    row: &Row,
) -> Result<(), StorageError> {
    let key = table_key(table_ref);
    let table = store.tables.entry(key).or_default();
    validate_row_columns(table, row)?;
    check_unique(table, &table.rows, row)?;
    table.rows.push(row.clone());
    Ok(())
}

fn insert_rows(
    store: &mut MemoryStore,
    table_ref: &TableRef,
    rows: &[Row],
) -> Result<u64, StorageError> {
    let key = table_key(table_ref);
    let table = store.tables.entry(key).or_default();
    let mut candidate_rows = table.rows.clone();
    for row in rows {
        validate_row_columns(table, row)?;
        check_unique(table, &candidate_rows, row)?;
        candidate_rows.push(row.clone());
    }
    table.rows = candidate_rows;
    Ok(rows.len() as u64)
}

fn update_rows(store: &mut MemoryStore, request: &UpdateRequest) -> Result<u64, StorageError> {
    require_non_empty_criteria(&request.criteria, "update")?;
    if request.values.is_empty() {
        return Err(StorageError::invalid_criteria(
            "update requires at least one column",
        ));
    }
    let Some(table) = store.tables.get_mut(&table_key(&request.table)) else {
        return Ok(0);
    };
    for column in request.values.keys() {
        if let Some(spec) = &table.spec
            && spec.column(column).is_none()
        {
            return Err(StorageError::invalid_schema(format!(
                "column[{column}] does not exist on table[{}]",
                spec.table.name
            )));
        }
    }
    let mut rows = table.rows.clone();
    let mut updated = 0u64;
    for row in &mut rows {
        if evaluate_criteria(&request.criteria, row)? {
            for (key, value) in &request.values {
                row.insert(key.clone(), value.clone());
            }
            updated += 1;
        }
    }
    if let Some(spec) = &table.spec {
        for columns in unique_constraints(spec) {
            let mut seen: Vec<Vec<Value>> = Vec::new();
            for row in &rows {
                if let Some(key) = row_key(row, &columns) {
                    if seen.contains(&key) {
                        return Err(StorageError::Constraint {
                            kind: crate::storage::ConstraintKind::Unique,
                            constraint: Some(columns.join(",")),
                            message: format!(
                                "duplicate value for unique constraint[{}] on table[{}]",
                                columns.join(","),
                                spec.table.name
                            ),
                        });
                    }
                    seen.push(key);
                }
            }
        }
    }
    table.rows = rows;
    Ok(updated)
}

fn delete_rows(store: &mut MemoryStore, request: &DeleteRequest) -> Result<u64, StorageError> {
    require_non_empty_criteria(&request.criteria, "delete")?;
    let Some(table) = store.tables.get_mut(&table_key(&request.table)) else {
        return Ok(0);
    };
    let mut kept = Vec::with_capacity(table.rows.len());
    let mut deleted = 0u64;
    for row in table.rows.drain(..) {
        if evaluate_criteria(&request.criteria, &row)? {
            deleted += 1;
        } else {
            kept.push(row);
        }
    }
    table.rows = kept;
    Ok(deleted)
}

fn apply_schema(store: &mut MemoryStore, change: &SchemaChange) -> Result<(), StorageError> {
    match change {
        SchemaChange::CreateTable { table } => {
            let key = table_key(&table.table);
            if store.tables.contains_key(&key) {
                return Err(StorageError::invalid_schema(format!(
                    "table[{}] already exists",
                    table.table.name
                )));
            }
            store.tables.insert(
                key,
                MemoryTable {
                    spec: Some(table.clone()),
                    rows: Vec::new(),
                },
            );
            Ok(())
        }
        SchemaChange::AlterTable { table, deltas } => {
            let key = table_key(table);
            let memory_table =
                store
                    .tables
                    .get_mut(&key)
                    .ok_or_else(|| StorageError::NotFound {
                        entity: format!("table[{}]", table.name),
                    })?;
            for delta in deltas {
                match delta {
                    SchemaDelta::AddColumn { column } => {
                        let default = column.default.clone().unwrap_or(Value::Null);
                        if let Some(spec) = &mut memory_table.spec {
                            spec.columns.push(column.clone());
                        }
                        for row in &mut memory_table.rows {
                            row.insert(column.name.clone(), default.clone());
                        }
                    }
                    SchemaDelta::AlterColumn {
                        name,
                        data_type,
                        nullable,
                    } => {
                        if let Some(spec) = &mut memory_table.spec {
                            if let Some(column) = spec.columns.iter_mut().find(|c| &c.name == name)
                            {
                                column.data_type = data_type.clone();
                                if let Some(nullable) = nullable {
                                    column.nullable = *nullable;
                                }
                            } else {
                                return Err(StorageError::invalid_schema(format!(
                                    "column[{name}] does not exist on table[{}]",
                                    table.name
                                )));
                            }
                        }
                    }
                    SchemaDelta::DropColumn { name } => {
                        if let Some(spec) = &mut memory_table.spec {
                            spec.columns.retain(|column| &column.name != name);
                        }
                        for row in &mut memory_table.rows {
                            row.shift_remove(name);
                        }
                    }
                }
            }
            Ok(())
        }
        SchemaChange::DropTable { table } => {
            store.tables.remove(&table_key(table));
            Ok(())
        }
        SchemaChange::CreateIndex { table, index } => {
            let key = table_key(table);
            let memory_table =
                store
                    .tables
                    .get_mut(&key)
                    .ok_or_else(|| StorageError::NotFound {
                        entity: format!("table[{}]", table.name),
                    })?;
            if let Some(spec) = &mut memory_table.spec {
                if let Some(existing) = spec
                    .indexes
                    .iter_mut()
                    .find(|existing| existing.name.is_some() && existing.name == index.name)
                {
                    *existing = index.clone();
                } else {
                    spec.indexes.push(index.clone());
                }
            }
            Ok(())
        }
        SchemaChange::DropIndex { table, name } => {
            let key = table_key(table);
            let memory_table =
                store
                    .tables
                    .get_mut(&key)
                    .ok_or_else(|| StorageError::NotFound {
                        entity: format!("table[{}]", table.name),
                    })?;
            if let Some(spec) = &mut memory_table.spec {
                spec.indexes
                    .retain(|index| index.name.as_deref() != Some(name.as_str()));
            }
            Ok(())
        }
    }
}

#[async_trait]
impl StorageOps for MemoryStorage {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        let store = self.read_store();
        query_rows(&store, request)
    }

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError> {
        let mut request = request.clone();
        request.limit = Some(request.limit.unwrap_or(2).min(2));
        let store = self.read_store();
        let rows = query_rows(&store, &request)?;
        match rows.len() {
            0 => Ok(None),
            1 => Ok(rows.into_iter().next()),
            found => Err(StorageError::TooManyRows {
                table: request.table.name,
                found,
            }),
        }
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        let store = self.read_store();
        page_rows(&store, request)
    }

    async fn count(&self, request: &CountRequest) -> Result<u64, StorageError> {
        let store = self.read_store();
        count_rows(&store, request)
    }

    async fn exists(&self, table: &TableRef, criteria: &Criteria) -> Result<bool, StorageError> {
        let store = self.read_store();
        let request = FindRequest {
            table: table.clone(),
            selection: Selection::All,
            distinct: false,
            criteria: criteria.clone(),
            sort: Vec::new(),
            limit: Some(1),
            offset: None,
            lock: None,
            hints: Vec::new(),
        };
        Ok(!query_rows(&store, &request)?.is_empty())
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        let mut store = self.write_store();
        insert_row(&mut store, table, row)
    }

    async fn insert_many(&self, table: &TableRef, rows: &[Row]) -> Result<u64, StorageError> {
        let mut store = self.write_store();
        insert_rows(&mut store, table, rows)
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        let mut store = self.write_store();
        update_rows(&mut store, request)
    }

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError> {
        let mut store = self.write_store();
        delete_rows(&mut store, request)
    }
}

#[async_trait]
impl Storage for MemoryStorage {
    fn capabilities(&self) -> StorageCapabilities {
        Self::default_capabilities()
    }

    async fn begin(&self) -> Result<Box<dyn StorageSession>, StorageError> {
        let snapshot = self.read_store().clone();
        Ok(Box::new(MemorySession {
            base: self.store.clone(),
            snapshot: Mutex::new(snapshot),
        }))
    }

    async fn apply_schema(&self, change: &SchemaChange) -> Result<(), StorageError> {
        let mut store = self.write_store();
        apply_schema(&mut store, change)
    }

    async fn describe_table(&self, table: &TableRef) -> Result<Option<TableSpec>, StorageError> {
        let store = self.read_store();
        Ok(store
            .tables
            .get(&table_key(table))
            .and_then(|table| table.spec.clone()))
    }

    async fn truncate(&self, table: &TableRef) -> Result<(), StorageError> {
        let mut store = self.write_store();
        if let Some(memory_table) = store.tables.get_mut(&table_key(table)) {
            memory_table.rows.clear();
        }
        Ok(())
    }

    async fn health_check(&self) -> Result<(), StorageError> {
        Ok(())
    }
}

#[async_trait]
impl StorageOps for MemorySession {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        let snapshot = self.snapshot.lock().expect("memory session lock poisoned");
        query_rows(&snapshot, request)
    }

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError> {
        let mut request = request.clone();
        request.limit = Some(request.limit.unwrap_or(2).min(2));
        let snapshot = self.snapshot.lock().expect("memory session lock poisoned");
        let rows = query_rows(&snapshot, &request)?;
        match rows.len() {
            0 => Ok(None),
            1 => Ok(rows.into_iter().next()),
            found => Err(StorageError::TooManyRows {
                table: request.table.name,
                found,
            }),
        }
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        let snapshot = self.snapshot.lock().expect("memory session lock poisoned");
        page_rows(&snapshot, request)
    }

    async fn count(&self, request: &CountRequest) -> Result<u64, StorageError> {
        let snapshot = self.snapshot.lock().expect("memory session lock poisoned");
        count_rows(&snapshot, request)
    }

    async fn exists(&self, table: &TableRef, criteria: &Criteria) -> Result<bool, StorageError> {
        let request = FindRequest {
            table: table.clone(),
            selection: Selection::All,
            distinct: false,
            criteria: criteria.clone(),
            sort: Vec::new(),
            limit: Some(1),
            offset: None,
            lock: None,
            hints: Vec::new(),
        };
        let snapshot = self.snapshot.lock().expect("memory session lock poisoned");
        Ok(!query_rows(&snapshot, &request)?.is_empty())
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        let mut snapshot = self.snapshot.lock().expect("memory session lock poisoned");
        insert_row(&mut snapshot, table, row)
    }

    async fn insert_many(&self, table: &TableRef, rows: &[Row]) -> Result<u64, StorageError> {
        let mut snapshot = self.snapshot.lock().expect("memory session lock poisoned");
        insert_rows(&mut snapshot, table, rows)
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        let mut snapshot = self.snapshot.lock().expect("memory session lock poisoned");
        update_rows(&mut snapshot, request)
    }

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError> {
        let mut snapshot = self.snapshot.lock().expect("memory session lock poisoned");
        delete_rows(&mut snapshot, request)
    }
}

#[async_trait]
impl StorageSession for MemorySession {
    async fn commit(&mut self) -> Result<(), StorageError> {
        let snapshot = self
            .snapshot
            .lock()
            .expect("memory session lock poisoned")
            .clone();
        let mut store = self.base.write().expect("memory store lock poisoned");
        *store = snapshot;
        Ok(())
    }

    async fn rollback(&mut self) -> Result<(), StorageError> {
        let base = self
            .base
            .read()
            .expect("memory store lock poisoned")
            .clone();
        let mut snapshot = self.snapshot.lock().expect("memory session lock poisoned");
        *snapshot = base;
        Ok(())
    }
}

#[allow(dead_code)]
fn _assert_column_type(_: ColumnType, _: ColumnSpec) {}

#[allow(dead_code)]
fn _ensure_backend_kind(_: crate::storage::BackendKind) {}
