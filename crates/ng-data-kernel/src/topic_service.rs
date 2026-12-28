use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use ng_model::{Factor, Topic, TopicId, TopicKind, TopicType, Value};
use ng_storage::{
    Condition, Criteria, DeleteRequest, Expr, FindRequest, Storage, TableRef, UpdateRequest,
};

use super::context::DataContext;
use super::error::DataError;
use super::row_utils::{get_i64, get_json, get_naive_datetime, get_string};
use super::storage_resolver::StorageResolver;
use super::topic_schema::TopicSchema;
use super::topic_structure::{create_topic_structure, update_topic_structure};

pub struct TopicService {
    storage: Arc<dyn Storage>,
    resolver: Arc<dyn StorageResolver>,
    table: TableRef,
    schema_cache: RwLock<HashMap<TopicId, Arc<TopicSchema>>>,
    sync_structure: bool,
}

impl TopicService {
    pub fn new(storage: Arc<dyn Storage>, resolver: Arc<dyn StorageResolver>) -> Self {
        Self {
            storage,
            resolver,
            table: TableRef::new("topics"),
            schema_cache: RwLock::new(HashMap::new()),
            sync_structure: true,
        }
    }

    pub fn with_structure_sync(mut self, sync_structure: bool) -> Self {
        self.sync_structure = sync_structure;
        self
    }

    pub fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
    }

    pub fn invalidate(&self, topic_id: &TopicId) {
        self.schema_cache
            .write()
            .expect("topic schema cache lock poisoned")
            .remove(topic_id);
    }

    fn cache_schema(&self, topic: &Topic) -> Result<Arc<TopicSchema>, DataError> {
        let schema = Arc::new(TopicSchema::new(topic.clone())?);
        self.schema_cache
            .write()
            .expect("topic schema cache lock poisoned")
            .insert(topic.topic_id.clone(), schema.clone());
        Ok(schema)
    }

    async fn assign_ids(&self, topic: &mut Topic, ctx: &DataContext) -> Result<(), DataError> {
        if topic.topic_id.is_blank() {
            topic.topic_id = TopicId::new(ctx.ids.next_id().await?.to_string());
        }
        for factor in &mut topic.factors {
            if factor.factor_id.is_blank() {
                factor.factor_id =
                    ng_model::FactorId::new(ctx.ids.next_id().await?.to_string());
            }
        }
        Ok(())
    }

    pub async fn create(&self, topic: &mut Topic, ctx: &DataContext) -> Result<Topic, DataError> {
        self.assign_ids(topic, ctx).await?;
        topic.tenant_id = ctx.tenant_id().clone();
        let now = ctx.clock.now();
        topic.version = 1;
        topic.created_at = Some(now);
        topic.created_by = ctx.principal.actor_id();
        topic.last_modified_at = Some(now);
        topic.last_modified_by = ctx.principal.actor_id();
        let schema = self.cache_schema(topic)?;
        let row = serialize_topic(topic)?;
        self.storage.insert(&self.table, &row).await?;
        if self.sync_structure
            && let Some(data_source_id) = &topic.data_source_id
            && topic.kind != TopicKind::Synonym
        {
            let resolved = self.resolver.resolve(data_source_id).await?;
            create_topic_structure(
                resolved.storage.as_ref(),
                schema.topic(),
                resolved.namespace,
            )
            .await?;
        }
        Ok(topic.clone())
    }

    pub async fn update(&self, topic: &mut Topic, ctx: &DataContext) -> Result<Topic, DataError> {
        if topic.topic_id.is_blank() {
            return Err(DataError::invalid_topic("topic id is required for update"));
        }
        let existing =
            self.find_by_id(&topic.topic_id)
                .await?
                .ok_or_else(|| DataError::NotFound {
                    entity: format!("topic[{}]", topic.topic_id),
                })?;
        if existing.tenant_id != ctx.tenant_id().clone() {
            return Err(DataError::invalid_topic(format!(
                "topic[{}] does not belong to tenant[{}]",
                topic.topic_id,
                ctx.tenant_id()
            )));
        }
        if topic.version != existing.version {
            return Err(DataError::OptimisticLock {
                entity: "topic".to_string(),
                id: topic.topic_id.to_string(),
                version: existing.version,
            });
        }
        self.assign_ids(topic, ctx).await?;
        topic.tenant_id = existing.tenant_id.clone();
        topic.created_at = existing.created_at;
        topic.created_by = existing.created_by.clone();
        let now = ctx.clock.now();
        topic.last_modified_at = Some(now);
        topic.last_modified_by = ctx.principal.actor_id();
        topic.version = existing.version + 1;
        let schema = self.cache_schema(topic)?;
        let row = serialize_topic(topic)?;
        let mut update_values = row;
        update_values.shift_remove("topic_id");
        let criteria = Criteria::new(vec![
            Condition::Expr(Expr::column_equals(
                "topic_id",
                Value::String(topic.topic_id.to_string()),
            )),
            Condition::Expr(Expr::column_equals("version", Value::Int(existing.version))),
        ]);
        let updated = self
            .storage
            .update(&UpdateRequest::new(
                self.table.clone(),
                criteria,
                update_values,
            ))
            .await?;
        if updated == 0 {
            topic.version = existing.version;
            return Err(DataError::OptimisticLock {
                entity: "topic".to_string(),
                id: topic.topic_id.to_string(),
                version: existing.version,
            });
        }
        if updated > 1 {
            return Err(DataError::TooManyEntities {
                entity: format!("topic[{}]", topic.topic_id),
                found: updated as usize,
            });
        }
        if self.sync_structure
            && let Some(data_source_id) = &topic.data_source_id
            && topic.kind != TopicKind::Synonym
        {
            let resolved = self.resolver.resolve(data_source_id).await?;
            let same_datasource = existing.data_source_id == topic.data_source_id;
            let same_name = existing.name.trim().eq_ignore_ascii_case(topic.name.trim());
            if same_datasource && same_name && existing.data_source_id.is_some() {
                update_topic_structure(
                    resolved.storage.as_ref(),
                    schema.topic(),
                    &existing,
                    resolved.namespace,
                )
                .await?;
            } else {
                create_topic_structure(
                    resolved.storage.as_ref(),
                    schema.topic(),
                    resolved.namespace,
                )
                .await?;
            }
        }
        Ok(topic.clone())
    }

    pub async fn delete(
        &self,
        topic_id: &TopicId,
        ctx: &DataContext,
    ) -> Result<Option<Topic>, DataError> {
        let existing = self.find_by_id(topic_id).await?;
        let Some(existing) = existing else {
            return Ok(None);
        };
        if existing.tenant_id != *ctx.tenant_id() {
            return Err(DataError::invalid_topic(format!(
                "topic[{topic_id}] does not belong to tenant[{}]",
                ctx.tenant_id()
            )));
        }
        let criteria = Criteria::single(Condition::Expr(Expr::column_equals(
            "topic_id",
            Value::String(topic_id.to_string()),
        )));
        let deleted = self
            .storage
            .delete(&DeleteRequest::new(self.table.clone(), criteria))
            .await?;
        if deleted == 0 {
            return Ok(None);
        }
        self.invalidate(topic_id);
        Ok(Some(existing))
    }

    pub async fn find_by_id(&self, topic_id: &TopicId) -> Result<Option<Topic>, DataError> {
        let request =
            FindRequest::new(self.table.clone()).criteria(Criteria::single(Condition::Expr(
                Expr::column_equals("topic_id", Value::String(topic_id.to_string())),
            )));
        let row = self.storage.find_one(&request).await?;
        row.map(|row| deserialize_topic(&row)).transpose()
    }

    pub async fn find_by_name(
        &self,
        name: &str,
        tenant_id: &ng_model::TenantId,
    ) -> Result<Option<Topic>, DataError> {
        let request = FindRequest::new(self.table.clone()).criteria(Criteria::new(vec![
            Condition::Expr(Expr::column_equals("name", Value::String(name.to_string()))),
            Condition::Expr(Expr::column_equals(
                "tenant_id",
                Value::String(tenant_id.to_string()),
            )),
        ]));
        let row = self.storage.find_one(&request).await?;
        row.map(|row| deserialize_topic(&row)).transpose()
    }

    pub async fn find_all(
        &self,
        tenant_id: Option<&ng_model::TenantId>,
    ) -> Result<Vec<Topic>, DataError> {
        let criteria = match tenant_id {
            Some(tenant_id) => Criteria::single(Condition::Expr(Expr::column_equals(
                "tenant_id",
                Value::String(tenant_id.to_string()),
            ))),
            None => Criteria::empty(),
        };
        let request = FindRequest::new(self.table.clone()).criteria(criteria);
        let rows = self.storage.find(&request).await?;
        rows.iter().map(deserialize_topic).collect()
    }

    pub async fn schema_by_id(
        &self,
        topic_id: &TopicId,
    ) -> Result<Option<Arc<TopicSchema>>, DataError> {
        if let Some(schema) = self
            .schema_cache
            .read()
            .expect("topic schema cache lock poisoned")
            .get(topic_id)
            .cloned()
        {
            return Ok(Some(schema));
        }
        let Some(topic) = self.find_by_id(topic_id).await? else {
            return Ok(None);
        };
        let schema = self.cache_schema(&topic)?;
        Ok(Some(schema))
    }

    pub async fn schema_by_name(
        &self,
        name: &str,
        tenant_id: &ng_model::TenantId,
    ) -> Result<Option<Arc<TopicSchema>>, DataError> {
        let Some(topic) = self.find_by_name(name, tenant_id).await? else {
            return Ok(None);
        };
        if let Some(schema) = self
            .schema_cache
            .read()
            .expect("topic schema cache lock poisoned")
            .get(&topic.topic_id)
            .cloned()
        {
            return Ok(Some(schema));
        }
        Ok(Some(self.cache_schema(&topic)?))
    }

    pub async fn schema_of(&self, topic: &Topic) -> Result<Arc<TopicSchema>, DataError> {
        if let Some(schema) = self
            .schema_cache
            .read()
            .expect("topic schema cache lock poisoned")
            .get(&topic.topic_id)
            .cloned()
        {
            return Ok(schema);
        }
        self.cache_schema(topic)
    }
}

fn enum_to_value<T: serde::Serialize>(value: &T) -> Result<Value, DataError> {
    match serde_json::to_value(value).map_err(|error| DataError::invalid_data(error.to_string()))? {
        serde_json::Value::String(text) => Ok(Value::String(text)),
        other => Ok(Value::from_json(other)),
    }
}

pub fn serialize_topic(topic: &Topic) -> Result<ng_model::Row, DataError> {
    let mut row = ng_model::Row::new();
    row.insert(
        "topic_id".to_string(),
        Value::String(topic.topic_id.to_string()),
    );
    row.insert("name".to_string(), Value::String(topic.name.clone()));
    row.insert(
        "description".to_string(),
        topic
            .description
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    row.insert("type".to_string(), enum_to_value(&topic.topic_type)?);
    row.insert("kind".to_string(), enum_to_value(&topic.kind)?);
    row.insert(
        "data_source_id".to_string(),
        topic
            .data_source_id
            .as_ref()
            .map(|value| Value::String(value.to_string()))
            .unwrap_or(Value::Null),
    );
    let factors = serde_json::to_value(&topic.factors)
        .expect("topic factors are always serializable");
    row.insert("factors".to_string(), Value::from_json(factors));
    row.insert(
        "tenant_id".to_string(),
        Value::String(topic.tenant_id.to_string()),
    );
    row.insert(
        "created_at".to_string(),
        topic.created_at.map(Value::DateTime).unwrap_or(Value::Null),
    );
    row.insert(
        "created_by".to_string(),
        topic
            .created_by
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    row.insert(
        "last_modified_at".to_string(),
        topic
            .last_modified_at
            .map(Value::DateTime)
            .unwrap_or(Value::Null),
    );
    row.insert(
        "last_modified_by".to_string(),
        topic
            .last_modified_by
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    row.insert("version".to_string(), Value::Int(topic.version));
    Ok(row)
}

pub fn deserialize_topic(row: &ng_model::Row) -> Result<Topic, DataError> {
    let topic_type = match get_string(row, "type") {
        Some(value) if !value.trim().is_empty() => {
            serde_json::from_value::<TopicType>(serde_json::Value::String(value.trim().to_string()))
                .map_err(|error| DataError::invalid_topic(error.to_string()))?
        }
        _ => TopicType::Distinct,
    };
    let kind = match get_string(row, "kind") {
        Some(value) if !value.trim().is_empty() => {
            serde_json::from_value::<TopicKind>(serde_json::Value::String(value.trim().to_string()))
                .map_err(|error| DataError::invalid_topic(error.to_string()))?
        }
        _ => TopicKind::Business,
    };
    let factors = match get_json(row, "factors") {
        Some(value) if !value.is_null() => serde_json::from_value::<Vec<Factor>>(value)
            .map_err(|error| DataError::invalid_topic(error.to_string()))?,
        _ => Vec::new(),
    };
    Ok(Topic {
        topic_id: TopicId::new(get_string(row, "topic_id").unwrap_or_default()),
        name: get_string(row, "name").unwrap_or_default(),
        topic_type,
        kind,
        data_source_id: get_string(row, "data_source_id").map(ng_model::DataSourceId::new),
        factors,
        description: get_string(row, "description"),
        tags: None,
        tenant_id: get_string(row, "tenant_id")
            .map(ng_model::TenantId::new)
            .unwrap_or_default(),
        created_at: get_naive_datetime(row, "created_at"),
        created_by: get_string(row, "created_by"),
        last_modified_at: get_naive_datetime(row, "last_modified_at"),
        last_modified_by: get_string(row, "last_modified_by"),
        version: get_i64(row, "version").unwrap_or(1),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FailingSerialize;

    impl serde::Serialize for FailingSerialize {
        fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            Err(<S::Error as serde::ser::Error>::custom("boom"))
        }
    }

    enum ProbeSerialize {
        Text,
        Number,
        Error,
    }

    impl serde::Serialize for ProbeSerialize {
        fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            match self {
                Self::Text => serializer.serialize_str("probe"),
                Self::Number => serializer.serialize_u32(7),
                Self::Error => Err(<S::Error as serde::ser::Error>::custom("probe error")),
            }
        }
    }

    #[test]
    fn enum_to_value_supports_non_string_and_reports_errors() {
        assert_eq!(enum_to_value(&42u32).unwrap(), Value::Int(42));
        assert_eq!(
            enum_to_value(&vec![1, 2]).unwrap(),
            Value::Array(vec![Value::Int(1), Value::Int(2)])
        );
        assert_eq!(
            enum_to_value(&ProbeSerialize::Text).unwrap(),
            Value::String("probe".into())
        );
        assert_eq!(
            enum_to_value(&ProbeSerialize::Number).unwrap(),
            Value::Int(7)
        );
        assert!(
            enum_to_value(&ProbeSerialize::Error)
                .unwrap_err()
                .to_string()
                .contains("probe error")
        );
        let error = enum_to_value(&FailingSerialize).unwrap_err();
        assert!(matches!(
            error,
            DataError::InvalidData { message } if message.contains("boom")
        ));
    }
}
