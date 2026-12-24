use std::sync::Arc;

use crate::model::{Page, Row, TopicTrigger, Value};
use crate::storage::{
    Condition, CountRequest, Criteria, DeleteRequest, Expr, FindRequest, PageRequest, Pageable,
    RowLock, SelectColumn, Selection, SortKey, Storage, TableRef, UpdateRequest,
};

use super::context::DataContext;
use super::error::DataError;
use super::storage_resolver::ResolvedStorage;
use super::topic_schema::TopicSchema;
use super::topic_shaper::{
    AGGREGATE_ASSIST_COLUMN, ID_COLUMN, INSERT_TIME_COLUMN, RAW_DATA_COLUMN, TENANT_ID_COLUMN,
    TopicShaper, UPDATE_TIME_COLUMN, VERSION_COLUMN,
};

pub struct TopicDataService {
    schema: Arc<TopicSchema>,
    storage: Arc<dyn Storage>,
    table: TableRef,
    shaper: TopicShaper,
    context: DataContext,
}

impl TopicDataService {
    pub fn new(schema: Arc<TopicSchema>, storage: ResolvedStorage, context: DataContext) -> Self {
        let table = schema.table_ref(storage.namespace);
        let shaper = TopicShaper::new(schema.clone());
        Self {
            schema,
            storage: storage.storage,
            table,
            shaper,
            context,
        }
    }

    pub fn with_storage(
        schema: Arc<TopicSchema>,
        storage: Arc<dyn Storage>,
        namespace: Option<String>,
        context: DataContext,
    ) -> Self {
        Self::new(schema, ResolvedStorage { storage, namespace }, context)
    }

    pub fn schema(&self) -> &TopicSchema {
        &self.schema
    }

    pub fn shaper(&self) -> &TopicShaper {
        &self.shaper
    }

    pub fn table(&self) -> &TableRef {
        &self.table
    }

    pub fn principal(&self) -> &crate::data::context::Principal {
        &self.context.principal
    }

    pub fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
    }

    pub fn context(&self) -> &DataContext {
        &self.context
    }

    pub fn is_versioned(&self) -> bool {
        let topic = self.schema.topic();
        !topic.is_raw() && topic.is_aggregation()
    }

    fn find_data_id(&self, data: &Row) -> Result<(bool, Option<i64>), DataError> {
        match data.get(ID_COLUMN) {
            None | Some(Value::Null) => Ok((false, None)),
            Some(Value::Int(value)) => Ok((true, Some(*value))),
            Some(Value::Decimal(value)) => value
                .to_string()
                .parse::<i64>()
                .map(|value| (true, Some(value)))
                .map_err(|_| DataError::invalid_data(format!("invalid data id[{value}]"))),
            Some(Value::String(value)) => value
                .trim()
                .parse::<i64>()
                .map(|value| (true, Some(value)))
                .map_err(|_| DataError::invalid_data(format!("invalid data id[{value}]"))),
            Some(other) => Err(DataError::invalid_data(format!(
                "invalid data id type[{}]",
                other.type_name()
            ))),
        }
    }

    fn assign_id_column(&self, data: &mut Row, id: i64) {
        data.insert(ID_COLUMN.to_string(), Value::Int(id));
    }

    fn find_version(&self, data: &Row) -> Result<i64, DataError> {
        if !self.is_versioned() {
            return Ok(-1);
        }
        match data.get(VERSION_COLUMN) {
            Some(Value::Int(value)) => Ok(*value),
            Some(Value::Decimal(value)) => value
                .to_string()
                .parse::<i64>()
                .map_err(|_| DataError::invalid_data("invalid version value")),
            Some(Value::String(value)) => value
                .trim()
                .parse::<i64>()
                .map_err(|_| DataError::invalid_data("invalid version value")),
            _ => Err(DataError::invalid_data(
                "version is required for versioned topic",
            )),
        }
    }

    fn assign_version(&self, data: &mut Row, version: i64) {
        if self.is_versioned() {
            data.insert(VERSION_COLUMN.to_string(), Value::Int(version));
        }
    }

    fn build_id_criteria(&self, data: &Row) -> Result<Criteria, DataError> {
        let (has_id, id) = self.find_data_id(data)?;
        let id = id.ok_or_else(|| DataError::invalid_data("id is required"))?;
        if !has_id {
            return Err(DataError::invalid_data("id is required"));
        }
        Ok(Criteria::single(Condition::Expr(Expr::column_equals(
            ID_COLUMN,
            Value::Int(id),
        ))))
    }

    fn build_id_version_criteria(&self, data: &Row) -> Result<Criteria, DataError> {
        let mut criteria = self.build_id_criteria(data)?;
        if self.is_versioned() {
            let version = self.find_version(data)?;
            criteria.push(Condition::Expr(Expr::column_equals(
                VERSION_COLUMN,
                Value::Int(version),
            )));
        }
        Ok(criteria)
    }

    fn assign_tenant_id(&self, data: &mut Row) {
        data.insert(
            TENANT_ID_COLUMN.to_string(),
            Value::String(self.context.tenant_id().to_string()),
        );
    }

    fn assign_insert_time(&self, data: &mut Row, insert_time: Value) {
        data.insert(INSERT_TIME_COLUMN.to_string(), insert_time);
    }

    fn assign_update_time(&self, data: &mut Row, update_time: Value) {
        data.insert(UPDATE_TIME_COLUMN.to_string(), update_time);
    }

    fn find_update_time(&self, data: &Row) -> Value {
        data.get(UPDATE_TIME_COLUMN).cloned().unwrap_or(Value::Null)
    }

    fn assign_fix_columns_on_create(&self, data: &mut Row, id: i64, now: Value) {
        self.assign_id_column(data, id);
        self.assign_tenant_id(data);
        self.assign_insert_time(data, now.clone());
        self.assign_update_time(data, now);
        self.assign_version(data, 1);
    }

    fn assign_fix_columns_on_update(&self, data: &mut Row, now: Value, version: i64) {
        self.assign_tenant_id(data);
        self.assign_update_time(data, now);
        self.assign_version(data, version);
    }

    fn delete_reserved_columns(&self, data: &mut Row) {
        for column in [
            ID_COLUMN,
            AGGREGATE_ASSIST_COLUMN,
            VERSION_COLUMN,
            TENANT_ID_COLUMN,
            INSERT_TIME_COLUMN,
            UPDATE_TIME_COLUMN,
        ] {
            data.shift_remove(column);
        }
    }

    fn copy_regular_fix_columns(&self, topic_data: &Row, data: &mut Row) {
        if self.schema.kind() != super::topic_schema::TopicSchemaKind::Regular {
            return;
        }
        for column in [
            ID_COLUMN,
            TENANT_ID_COLUMN,
            INSERT_TIME_COLUMN,
            UPDATE_TIME_COLUMN,
            VERSION_COLUMN,
            AGGREGATE_ASSIST_COLUMN,
        ] {
            if let Some(value) = topic_data.get(column) {
                data.insert(column.to_string(), value.clone());
            }
        }
    }

    fn try_to_wrap_to_topic_data(&self, data: &mut Row) -> Row {
        self.delete_reserved_columns(data);
        if self.schema.topic().kind == crate::model::TopicKind::Synonym {
            return data.clone();
        }
        if self.schema.kind() != super::topic_schema::TopicSchemaKind::Raw {
            return data.clone();
        }
        let mut wrapped = Row::new();
        for factor in self.schema.flatten_factors() {
            let name = factor.name.trim();
            if name.is_empty() {
                continue;
            }
            let value = data.get(name).cloned().unwrap_or(Value::Null);
            if name.contains('.') {
                data.shift_remove(name);
            }
            wrapped.insert(name.to_string(), value);
        }
        wrapped.insert(RAW_DATA_COLUMN.to_string(), Value::Object(data.clone()));
        wrapped
    }

    fn unwrap_from_topic_data(&self, topic_data: Row) -> Row {
        if self.schema.topic().kind == crate::model::TopicKind::Synonym {
            let mut output = Row::new();
            if let Some(Value::Object(pure_data)) = topic_data.get(RAW_DATA_COLUMN) {
                for (key, value) in pure_data {
                    output.insert(key.clone(), value.clone());
                }
            }
            return output;
        }
        if self.schema.kind() != super::topic_schema::TopicSchemaKind::Raw {
            return topic_data;
        }
        let mut output = Row::new();
        for key in [
            ID_COLUMN,
            TENANT_ID_COLUMN,
            INSERT_TIME_COLUMN,
            UPDATE_TIME_COLUMN,
        ] {
            if let Some(value) = topic_data.get(key) {
                output.insert(key.to_string(), value.clone());
            }
        }
        if let Some(Value::Object(pure_data)) = topic_data.get(RAW_DATA_COLUMN) {
            for (key, value) in pure_data {
                output.insert(key.clone(), value.clone());
            }
        }
        output
    }

    fn storage_row_to_topic_data(&self, row: &Row) -> Result<Row, DataError> {
        self.shaper.deserialize(row)
    }

    async fn find_storage_row_by_id(&self, id: i64) -> Result<Option<Row>, DataError> {
        let request = FindRequest::new(self.table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr::column_equals(ID_COLUMN, Value::Int(id))),
        ));
        let row = self.storage.find_one(&request).await?;
        row.map(|row| self.storage_row_to_topic_data(&row))
            .transpose()
    }

    async fn find_and_lock_storage_row_by_id(&self, id: i64) -> Result<Option<Row>, DataError> {
        let request = FindRequest::new(self.table.clone())
            .criteria(Criteria::single(Condition::Expr(Expr::column_equals(
                ID_COLUMN,
                Value::Int(id),
            ))))
            .lock(RowLock::ForUpdate);
        let row = self.storage.find_one(&request).await?;
        row.map(|row| self.storage_row_to_topic_data(&row))
            .transpose()
    }

    async fn update_one_by_id(&self, data: &Row, id: i64) -> Result<u64, DataError> {
        let mut values = self.shaper.serialize(data);
        values.shift_remove(ID_COLUMN);
        let criteria = Criteria::single(Condition::Expr(Expr::column_equals(
            ID_COLUMN,
            Value::Int(id),
        )));
        let updated = self
            .storage
            .update(&UpdateRequest::new(self.table.clone(), criteria, values))
            .await?;
        if updated > 1 {
            return Err(DataError::TooManyEntities {
                entity: self.table.name.clone(),
                found: updated as usize,
            });
        }
        Ok(updated)
    }

    pub async fn trigger_by_insert(&self, data: &mut Row) -> Result<TopicTrigger, DataError> {
        let topic_data = self.try_to_wrap_to_topic_data(data);
        let id = self.context.ids.next_id().await?;
        let now = Value::DateTime(self.context.clock.now());
        let mut topic_data = topic_data;
        self.assign_fix_columns_on_create(&mut topic_data, id, now);
        let storage_row = self.shaper.serialize(&topic_data);
        self.storage.insert(&self.table, &storage_row).await?;
        self.copy_regular_fix_columns(&topic_data, data);
        Ok(TopicTrigger::insert(data.clone(), id))
    }

    pub async fn find_data_by_id(&self, id: i64) -> Result<Option<Row>, DataError> {
        self.find_storage_row_by_id(id).await
    }

    pub async fn find_by_id(&self, id: i64) -> Result<Option<Row>, DataError> {
        self.find_data_by_id(id).await
    }

    pub async fn find_one(&self, criteria: &Criteria) -> Result<Option<Row>, DataError> {
        let request = FindRequest::new(self.table.clone()).criteria(criteria.clone());
        let row = self.storage.find_one(&request).await?;
        row.map(|row| self.storage_row_to_topic_data(&row))
            .transpose()
    }

    pub async fn find_previous_data_by_id(
        &self,
        id: i64,
        raise_on_not_found: bool,
    ) -> Result<Option<Row>, DataError> {
        let found = self.find_storage_row_by_id(id).await?;
        if found.is_none() && raise_on_not_found {
            return Err(DataError::NotFound {
                entity: format!("{}[id={id}]", self.table.name),
            });
        }
        Ok(found)
    }

    pub async fn trigger_by_merge(&self, data: &mut Row) -> Result<TopicTrigger, DataError> {
        let (has_id, id) = self.find_data_id(data)?;
        let id = id.ok_or_else(|| DataError::invalid_data("id is required for merge"))?;
        if !has_id {
            return Err(DataError::invalid_data("id is required for merge"));
        }
        let previous_topic_data =
            self.find_previous_data_by_id(id, true)
                .await?
                .ok_or_else(|| DataError::NotFound {
                    entity: format!("{}[id={id}]", self.table.name),
                })?;
        let mut topic_data = self.try_to_wrap_to_topic_data(data);
        self.assign_id_column(&mut topic_data, id);
        let insert_time = previous_topic_data
            .get(INSERT_TIME_COLUMN)
            .cloned()
            .unwrap_or(Value::Null);
        self.assign_insert_time(&mut topic_data, insert_time);
        let version = self.find_version(&previous_topic_data)?;
        let now = Value::DateTime(self.context.clock.now());
        self.assign_fix_columns_on_update(&mut topic_data, now, version + 1);
        let updated = self.update_one_by_id(&topic_data, id).await?;
        if updated == 0 {
            return Err(DataError::NotFound {
                entity: format!("{}[id={id}]", self.table.name),
            });
        }
        self.copy_regular_fix_columns(&topic_data, data);
        Ok(TopicTrigger::merge(
            self.unwrap_from_topic_data(previous_topic_data),
            data.clone(),
            id,
        ))
    }

    pub async fn trigger_by_insert_or_merge(
        &self,
        data: &mut Row,
    ) -> Result<TopicTrigger, DataError> {
        let (has_id, _) = self.find_data_id(data)?;
        if has_id {
            self.trigger_by_merge(data).await
        } else {
            self.trigger_by_insert(data).await
        }
    }

    pub async fn trigger_by_delete(&self, data: &Row) -> Result<TopicTrigger, DataError> {
        let (has_id, id) = self.find_data_id(data)?;
        let id = id.ok_or_else(|| DataError::invalid_data("id is required for delete"))?;
        if !has_id {
            return Err(DataError::invalid_data("id is required for delete"));
        }
        let previous_topic_data =
            self.find_previous_data_by_id(id, true)
                .await?
                .ok_or_else(|| DataError::NotFound {
                    entity: format!("{}[id={id}]", self.table.name),
                })?;
        let criteria = Criteria::single(Condition::Expr(Expr::column_equals(
            ID_COLUMN,
            Value::Int(id),
        )));
        let deleted = self
            .storage
            .delete(&DeleteRequest::new(self.table.clone(), criteria))
            .await?;
        if deleted == 0 {
            return Err(DataError::NotFound {
                entity: format!("{}[id={id}]", self.table.name),
            });
        }
        Ok(TopicTrigger::delete(
            self.unwrap_from_topic_data(previous_topic_data),
            id,
        ))
    }

    pub async fn exists(&self, criteria: &Criteria) -> Result<bool, DataError> {
        Ok(self.storage.exists(&self.table, criteria).await?)
    }

    pub async fn count(&self) -> Result<u64, DataError> {
        self.count_by_criteria(&Criteria::empty()).await
    }

    pub async fn count_by_criteria(&self, criteria: &Criteria) -> Result<u64, DataError> {
        Ok(self
            .storage
            .count(&CountRequest::new(self.table.clone(), criteria.clone()))
            .await?)
    }

    pub async fn find(&self, criteria: &Criteria) -> Result<Vec<Row>, DataError> {
        let request = FindRequest::new(self.table.clone()).criteria(criteria.clone());
        let rows = self.storage.find(&request).await?;
        rows.iter()
            .map(|row| self.storage_row_to_topic_data(row))
            .collect()
    }

    pub async fn find_and_lock_by_id(&self, data_id: i64) -> Result<Option<Row>, DataError> {
        self.find_and_lock_storage_row_by_id(data_id).await
    }

    pub async fn find_distinct_values(
        &self,
        criteria: Option<&Criteria>,
        column_names: &[String],
        distinct_value_on_single_column: bool,
    ) -> Result<Vec<Row>, DataError> {
        if column_names.is_empty() {
            return Err(DataError::invalid_data(
                "distinct values requires at least one column",
            ));
        }
        let columns = column_names
            .iter()
            .map(|column| SelectColumn::column(column.clone()))
            .collect::<Vec<_>>();
        let distinct = distinct_value_on_single_column && column_names.len() == 1;
        let request = FindRequest::new(self.table.clone())
            .criteria(criteria.cloned().unwrap_or_default())
            .columns(Selection::Columns(columns))
            .distinct(distinct);
        let rows = self.storage.find(&request).await?;
        rows.iter()
            .map(|row| self.storage_row_to_topic_data(row))
            .collect()
    }

    pub async fn find_straight_values(
        &self,
        criteria: &Criteria,
        columns: Vec<SelectColumn>,
    ) -> Result<Vec<Row>, DataError> {
        let request = FindRequest::new(self.table.clone())
            .criteria(criteria.clone())
            .columns(Selection::Columns(columns));
        Ok(self.storage.find(&request).await?)
    }

    pub async fn find_limited_straight_values(
        &self,
        criteria: &Criteria,
        columns: Vec<SelectColumn>,
        sort: Vec<SortKey>,
        limit: u32,
    ) -> Result<Vec<Row>, DataError> {
        let request = FindRequest::new(self.table.clone())
            .criteria(criteria.clone())
            .columns(Selection::Columns(columns))
            .sort(sort)
            .limit(limit);
        Ok(self.storage.find(&request).await?)
    }

    pub async fn find_limited_values(
        &self,
        criteria: &Criteria,
        limit: u32,
        sort: Vec<SortKey>,
    ) -> Result<Vec<Row>, DataError> {
        let request = FindRequest::new(self.table.clone())
            .criteria(criteria.clone())
            .sort(sort)
            .limit(limit);
        let rows = self.storage.find(&request).await?;
        rows.iter()
            .map(|row| self.storage_row_to_topic_data(row))
            .collect()
    }

    pub async fn insert(&self, data: &mut Row) -> Result<Row, DataError> {
        let id = self.context.ids.next_id().await?;
        self.assign_id_column(data, id);
        self.assign_version(data, 1);
        let now = Value::DateTime(self.context.clock.now());
        self.assign_tenant_id(data);
        self.assign_insert_time(data, now.clone());
        self.assign_update_time(data, now);
        let storage_row = self.shaper.serialize(data);
        self.storage.insert(&self.table, &storage_row).await?;
        Ok(data.clone())
    }

    pub async fn update_by_id_and_version(
        &self,
        data: &mut Row,
        additional_criteria: Option<&Criteria>,
    ) -> Result<(u64, Criteria), DataError> {
        let mut criteria = self.build_id_version_criteria(data)?;
        if let Some(additional) = additional_criteria {
            criteria.extend(additional.clone());
        }
        let current_version = self.find_version(data)?;
        let current_update_time = self.find_update_time(data);
        if self.is_versioned() {
            self.assign_version(data, current_version + 1);
        }
        let now = Value::DateTime(self.context.clock.now());
        self.assign_update_time(data, now);
        let values = self.shaper.serialize(data);
        let updated = self
            .storage
            .update(&UpdateRequest::new(
                self.table.clone(),
                criteria.clone(),
                values,
            ))
            .await?;
        if updated > 1 {
            return Err(DataError::TooManyEntities {
                entity: self.table.name.clone(),
                found: updated as usize,
            });
        }
        if updated == 0 {
            self.assign_version(data, current_version);
            self.assign_update_time(data, current_update_time);
        }
        Ok((updated, criteria))
    }

    pub async fn update_with_lock_by_id(
        &self,
        data: &mut Row,
    ) -> Result<(u64, Criteria), DataError> {
        let criteria = self.build_id_criteria(data)?;
        let current_version = self.find_version(data)?;
        let current_update_time = self.find_update_time(data);
        if self.is_versioned() {
            self.assign_version(data, current_version + 1);
        }
        let now = Value::DateTime(self.context.clock.now());
        self.assign_update_time(data, now);
        let values = self.shaper.serialize(data);
        let updated = self
            .storage
            .update(&UpdateRequest::new(
                self.table.clone(),
                criteria.clone(),
                values,
            ))
            .await?;
        if updated > 1 {
            return Err(DataError::TooManyEntities {
                entity: self.table.name.clone(),
                found: updated as usize,
            });
        }
        if updated == 0 {
            self.assign_version(data, current_version);
            self.assign_update_time(data, current_update_time);
        }
        Ok((updated, criteria))
    }

    pub async fn delete_by_id_and_version(&self, data: &Row) -> Result<(u64, Criteria), DataError> {
        let criteria = self.build_id_version_criteria(data)?;
        let deleted = self
            .storage
            .delete(&DeleteRequest::new(self.table.clone(), criteria.clone()))
            .await?;
        Ok((deleted, criteria))
    }

    pub async fn page(
        &self,
        criteria: Option<&Criteria>,
        sort: Vec<SortKey>,
        pageable: Pageable,
    ) -> Result<Page<Row>, DataError> {
        let query = FindRequest::new(self.table.clone())
            .criteria(criteria.cloned().unwrap_or_default())
            .sort(sort);
        let page = self
            .storage
            .page(&PageRequest::new(query, pageable))
            .await?;
        let mut data = Vec::with_capacity(page.data.len());
        for row in page.data {
            data.push(self.storage_row_to_topic_data(&row)?);
        }
        Ok(Page {
            data,
            page_number: page.page_number,
            page_size: page.page_size,
            item_count: page.item_count,
            page_count: page.page_count,
        })
    }

    pub async fn page_and_unwrap(
        &self,
        criteria: Option<&Criteria>,
        sort: Vec<SortKey>,
        pageable: Pageable,
    ) -> Result<Page<Row>, DataError> {
        let page = self.page(criteria, sort, pageable).await?;
        Ok(Page {
            data: page
                .data
                .into_iter()
                .map(|row| self.unwrap_from_topic_data(row))
                .collect(),
            page_number: page.page_number,
            page_size: page.page_size,
            item_count: page.item_count,
            page_count: page.page_count,
        })
    }

    pub async fn truncate(&self) -> Result<(), DataError> {
        Ok(self.storage.truncate(&self.table).await?)
    }
}
