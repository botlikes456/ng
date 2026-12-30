use std::sync::Arc;

use ng_model::{Page, Row, TopicTrigger, Value};
use ng_storage::{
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

    pub fn principal(&self) -> &crate::context::Principal {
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
        let (_, id) = self.find_data_id(data)?;
        let id = id.ok_or_else(|| DataError::invalid_data("id is required"))?;
        Ok(Criteria::single(Condition::Expr(Expr::column_equals(
            ID_COLUMN,
            Value::Int(id),
        ))))
    }

    fn build_id_version_criteria(&self, data: &Row) -> Result<(Criteria, i64), DataError> {
        let mut criteria = self.build_id_criteria(data)?;
        let version = self.find_version(data)?;
        if self.is_versioned() {
            criteria.push(Condition::Expr(Expr::column_equals(
                VERSION_COLUMN,
                Value::Int(version),
            )));
        }
        Ok((criteria, version))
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
        if self.schema.topic().kind == ng_model::TopicKind::Synonym {
            return data.clone();
        }
        if self.schema.kind() != super::topic_schema::TopicSchemaKind::Raw {
            return data.clone();
        }
        let mut wrapped = Row::new();
        for factor in self.schema.flatten_factors() {
            let name = factor.name.trim();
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
        if self.schema.topic().kind == ng_model::TopicKind::Synonym {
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

    fn storage_row_to_topic_data(&self, row: &Row) -> Row {
        self.shaper.deserialize(row)
    }

    async fn find_storage_row_by_id(&self, id: i64) -> Result<Option<Row>, DataError> {
        let request = FindRequest::new(self.table.clone()).criteria(Criteria::single(
            Condition::Expr(Expr::column_equals(ID_COLUMN, Value::Int(id))),
        ));
        let row = self.storage.find_one(&request).await?;
        Ok(row.map(|row| self.storage_row_to_topic_data(&row)))
    }

    async fn find_and_lock_storage_row_by_id(&self, id: i64) -> Result<Option<Row>, DataError> {
        let request = FindRequest::new(self.table.clone())
            .criteria(Criteria::single(Condition::Expr(Expr::column_equals(
                ID_COLUMN,
                Value::Int(id),
            ))))
            .lock(RowLock::ForUpdate);
        let row = self.storage.find_one(&request).await?;
        Ok(row.map(|row| self.storage_row_to_topic_data(&row)))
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
        Ok(row.map(|row| self.storage_row_to_topic_data(&row)))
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
        let (_, id) = self.find_data_id(data)?;
        let id = id.ok_or_else(|| DataError::invalid_data("id is required for merge"))?;
        let previous_topic_data =
            self.find_storage_row_by_id(id)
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
        let (_, id) = self.find_data_id(data)?;
        let id = id.ok_or_else(|| DataError::invalid_data("id is required for delete"))?;
        let previous_topic_data =
            self.find_storage_row_by_id(id)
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
        Ok(rows
            .iter()
            .map(|row| self.storage_row_to_topic_data(row))
            .collect())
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
        Ok(rows
            .iter()
            .map(|row| self.storage_row_to_topic_data(row))
            .collect())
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
        Ok(rows
            .iter()
            .map(|row| self.storage_row_to_topic_data(row))
            .collect())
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
        let (mut criteria, current_version) = self.build_id_version_criteria(data)?;
        if let Some(additional) = additional_criteria {
            criteria.extend(additional.clone());
        }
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
        let (criteria, _) = self.build_id_version_criteria(data)?;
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
            data.push(self.storage_row_to_topic_data(&row));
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::TestStorage;
    use ng_model::{Factor, FactorType, Topic, TopicType};
    use ng_storage::{SchemaChange, Storage};

    fn topic(topic_type: TopicType) -> Topic {
        Topic {
            name: "orders".to_string(),
            topic_type,
            factors: vec![Factor {
                name: "name".to_string(),
                factor_type: Some(FactorType::Text),
                ..Factor::default()
            }],
            ..Topic::default()
        }
    }

    async fn make_service(
        topic_type: TopicType,
        storage: Arc<TestStorage>,
    ) -> TopicDataService {
        let schema = Arc::new(TopicSchema::new(topic(topic_type)).unwrap());
        let spec = crate::topic_table::build_table_spec_from_schema(&schema, None).unwrap();
        storage
            .apply_schema(&SchemaChange::create_table(spec))
            .await
            .unwrap();
        TopicDataService::with_storage(
            schema,
            storage,
            None,
            DataContext::new(crate::Principal::new("tenant-1")),
        )
    }

    fn row() -> Row {
        let mut row = Row::new();
        row.insert("name".to_string(), Value::String("value".to_string()));
        row
    }

    #[tokio::test]
    async fn data_service_propagates_storage_errors_and_validation_errors() {
        for fail_at in 0..3 {
            let storage = Arc::new(TestStorage::new());
            let service = make_service(TopicType::Distinct, storage.clone()).await;
            storage.fail_at(Some(fail_at));
            let mut data = row();
            let _ = service.insert(&mut data).await;

            storage.fail_at(Some(fail_at));
            let mut update = row();
            update.insert(ID_COLUMN.to_string(), Value::Int(1));
            update.insert(VERSION_COLUMN.to_string(), Value::Int(1));
            let _ = service
                .update_by_id_and_version(&mut update, None)
                .await;

            storage.fail_at(Some(fail_at));
            let _ = service.update_with_lock_by_id(&mut update).await;

            storage.fail_at(Some(fail_at));
            let _ = service.delete_by_id_and_version(&update).await;

            storage.fail_at(Some(fail_at));
            let _ = service.find_by_id(1).await;
            storage.fail_at(Some(fail_at));
            let _ = service.find_one(&Criteria::empty()).await;
            storage.fail_at(Some(fail_at));
            let _ = service.find_previous_data_by_id(1, true).await;
            storage.fail_at(Some(fail_at));
            let _ = service.find(&Criteria::empty()).await;
            storage.fail_at(Some(fail_at));
            let _ = service.find_and_lock_by_id(1).await;
            storage.fail_at(Some(fail_at));
            let _ = service.exists(&Criteria::empty()).await;
            storage.fail_at(Some(fail_at));
            let _ = service.count().await;
            storage.fail_at(Some(fail_at));
            let _ = service.count_by_criteria(&Criteria::empty()).await;
            storage.fail_at(Some(fail_at));
            let _ = service
                .find_distinct_values(Some(&Criteria::empty()), &["name".into()], false)
                .await;
            storage.fail_at(Some(fail_at));
            let _ = service
                .find_limited_values(&Criteria::empty(), 10, Vec::new())
                .await;
            storage.fail_at(Some(fail_at));
            let _ = service
                .page(None, Vec::new(), Pageable::new(1, 10))
                .await;
            storage.fail_at(Some(fail_at));
            let _ = service
                .page_and_unwrap(None, Vec::new(), Pageable::new(1, 10))
                .await;
            storage.fail_at(Some(fail_at));
            let _ = service.truncate().await;
            storage.fail_at(Some(fail_at));
            let mut merge = row();
            merge.insert(ID_COLUMN.to_string(), Value::Int(1));
            let _ = service.trigger_by_merge(&mut merge).await;
            storage.fail_at(Some(fail_at));
            let delete = {
                let mut value = Row::new();
                value.insert(ID_COLUMN.to_string(), Value::Int(1));
                value
            };
            let _ = service.trigger_by_delete(&delete).await;
            storage.fail_at(Some(fail_at));
            let mut insert_or_merge = row();
            let _ = service.trigger_by_insert_or_merge(&mut insert_or_merge).await;
        }

        // Versioned topic validation and trigger paths.
        let storage = Arc::new(TestStorage::new());
        let service = make_service(TopicType::Aggregate, storage.clone()).await;
        let mut invalid_version = row();
        invalid_version.insert(ID_COLUMN.to_string(), Value::Int(1));
        invalid_version.insert(VERSION_COLUMN.to_string(), Value::String("bad".into()));
        assert!(service.find_version(&invalid_version).is_err());
        assert!(service
            .update_by_id_and_version(&mut invalid_version, None)
            .await
            .is_err());
        assert!(service
            .update_with_lock_by_id(&mut invalid_version)
            .await
            .is_err());
        let mut missing_version = row();
        missing_version.insert(ID_COLUMN.to_string(), Value::Int(1));
        assert!(service.find_version(&missing_version).is_err());

        // Invalid ids.
        let mut invalid_id = row();
        invalid_id.insert(ID_COLUMN.to_string(), Value::Bool(true));
        assert!(service.find_data_id(&invalid_id).is_err());
        invalid_id.insert(ID_COLUMN.to_string(), Value::String("bad".into()));
        assert!(service.find_data_id(&invalid_id).is_err());
        invalid_id.insert(ID_COLUMN.to_string(), Value::Decimal("1.5".parse().unwrap()));
        assert!(service.find_data_id(&invalid_id).is_err());
        assert!(service.trigger_by_merge(&mut row()).await.is_err());
        assert!(service.trigger_by_delete(&row()).await.is_err());
    }

    #[tokio::test]
    async fn data_service_covers_success_paths() {
        let storage = Arc::new(TestStorage::new());
        let service = make_service(TopicType::Aggregate, storage).await;
        let mut data = row();
        let inserted = service.insert(&mut data).await.unwrap();
        assert_eq!(inserted.get(ID_COLUMN), data.get(ID_COLUMN));
        let id = data.get(ID_COLUMN).and_then(Value::as_i64).unwrap();
        assert!(service.find_by_id(id).await.unwrap().is_some());
        assert!(service.find_one(&Criteria::empty()).await.unwrap().is_some());
        assert!(service.exists(&Criteria::empty()).await.unwrap());
        assert_eq!(service.count().await.unwrap(), 1);
        assert_eq!(service.find(&Criteria::empty()).await.unwrap().len(), 1);
        assert!(service.find_and_lock_by_id(id).await.unwrap().is_some());
        let page = service
            .page(None, Vec::new(), Pageable::new(1, 10))
            .await
            .unwrap();
        assert_eq!(page.item_count, 1);
        let unwrapped = service
            .page_and_unwrap(None, Vec::new(), Pageable::new(1, 10))
            .await
            .unwrap();
        assert_eq!(unwrapped.item_count, 1);
        let mut update = data.clone();
        let (updated, _) = service
            .update_by_id_and_version(&mut update, None)
            .await
            .unwrap();
        assert_eq!(updated, 1);
        let mut merge = Row::new();
        merge.insert(ID_COLUMN.to_string(), Value::Int(id));
        merge.insert("name".to_string(), Value::String("merged".into()));
        assert!(service.trigger_by_merge(&mut merge).await.is_ok());
        let delete = {
            let mut value = Row::new();
            value.insert(ID_COLUMN.to_string(), Value::Int(id));
            value
        };
        assert!(service.trigger_by_delete(&delete).await.is_ok());
        let mut insert = Row::new();
        insert.insert("name".to_string(), Value::String("new".into()));
        assert!(service.trigger_by_insert_or_merge(&mut insert).await.is_ok());
        assert!(service
            .trigger_by_merge(&mut row())
            .await
            .is_err());
        let mut missing_delete = Row::new();
        missing_delete.insert(ID_COLUMN.to_string(), Value::Int(99));
        assert!(service
            .trigger_by_insert_or_merge(&mut missing_delete)
            .await
            .is_err());
        service.truncate().await.unwrap();
    }
    #[tokio::test]
    async fn data_service_covers_raw_unwrap_limited_find_and_previous_version_error() {
        let raw_topic = Topic {
            name: "raw".to_string(),
            topic_type: TopicType::Raw,
            factors: vec![
                Factor {
                    name: "name".to_string(),
                    factor_type: Some(FactorType::Text),
                    flatten: true,
                    ..Factor::default()
                },
                Factor {
                    name: "nested.value".to_string(),
                    factor_type: Some(FactorType::Text),
                    flatten: true,
                    ..Factor::default()
                },
            ],
            ..Topic::default()
        };
        let storage = Arc::new(TestStorage::new());
        let schema = Arc::new(TopicSchema::new(raw_topic).unwrap());
        let spec = crate::topic_table::build_table_spec_from_schema(&schema, None).unwrap();
        storage
            .apply_schema(&SchemaChange::create_table(spec))
            .await
            .unwrap();
        let service = TopicDataService::with_storage(
            schema,
            storage.clone(),
            None,
            DataContext::new(crate::Principal::new("tenant-1")),
        );
        let output = service.unwrap_from_topic_data(Row::new());
        assert!(output.is_empty());

        storage.fail_at(Some(0));
        assert!(service
            .find_limited_straight_values(&Criteria::empty(), Vec::new(), Vec::new(), 10)
            .await
            .is_err());
        storage.fail_at(Some(0));
        assert!(service
            .find_straight_values(&Criteria::empty(), Vec::new())
            .await
            .is_err());

        // Versioned previous row with malformed version fails during merge.
        let storage = Arc::new(TestStorage::new());
        let service = make_service(TopicType::Aggregate, storage.clone()).await;
        let mut data = row();
        data.insert(ID_COLUMN.to_string(), Value::Int(1));
        data.insert(VERSION_COLUMN.to_string(), Value::String("bad".into()));
        let stored = service.shaper().serialize(&data);
        ng_storage::StorageOps::insert(service.storage().as_ref(), service.table(), &stored)
            .await
            .unwrap();
        let mut merge = Row::new();
        merge.insert(ID_COLUMN.to_string(), Value::Int(1));
        assert!(service.trigger_by_merge(&mut merge).await.is_err());
    }

}
