use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;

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
        self.schema_cache.write()
            .remove(topic_id);
    }

    fn cache_schema(&self, topic: &Topic) -> Result<Arc<TopicSchema>, DataError> {
        let schema = Arc::new(TopicSchema::new(topic.clone())?);
        self.schema_cache.write()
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
        if let Some(schema) = self.schema_cache.read()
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
        if let Some(schema) = self.schema_cache.read()
            .get(&topic.topic_id)
            .cloned()
        {
            return Ok(Some(schema));
        }
        Ok(Some(self.cache_schema(&topic)?))
    }

    pub async fn schema_of(&self, topic: &Topic) -> Result<Arc<TopicSchema>, DataError> {
        if let Some(schema) = self.schema_cache.read()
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

fn factors_to_value(factors: &[Factor]) -> Result<Value, DataError> {
    serde_json::to_value(factors)
        .map(Value::from_json)
        .map_err(invalid_data_from_json)
}

fn invalid_data_from_json(error: serde_json::Error) -> DataError {
    DataError::invalid_data(error.to_string())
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
    row.insert("factors".to_string(), factors_to_value(&topic.factors)?);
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
    use crate::test_support::TestStorage;
    use ng_model::Row;
    use std::sync::Arc;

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
        assert!(enum_to_value(&FailingSerialize).unwrap_err().to_string().contains("boom"));
        assert!(factors_to_value(&[]).is_ok());
        let error = invalid_data_from_json(serde_json::from_str::<i64>("bad").unwrap_err());
        assert!(error.to_string().contains("invalid"));
    }
    struct FailAfterIds {
        calls: std::sync::atomic::AtomicUsize,
        fail_after: usize,
    }

    #[async_trait::async_trait]
    impl crate::internal_id::IdGenerator for FailAfterIds {
        async fn next_id(&self) -> Result<i64, DataError> {
            let index = self
                .calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if index >= self.fail_after {
                return Err(DataError::id_generation("id boom"));
            }
            Ok(index as i64 + 1)
        }
    }

    fn topic_with_blank_ids() -> Topic {
        Topic {
            name: "orders".to_string(),
            factors: vec![Factor {
                name: "id".to_string(),
                factor_type: Some(ng_model::FactorType::Text),
                ..Factor::default()
            }],
            ..Topic::default()
        }
    }

    #[tokio::test]
    async fn topic_service_propagates_storage_id_resolver_and_schema_errors() {
        let context = crate::DataContext::new(crate::Principal::new("tenant-1"));
        let resolver = Arc::new(crate::storage_resolver::StaticStorageResolver::new());

        for fail_after in 0..2 {
            let storage = Arc::new(TestStorage::new());
            let service = TopicService::new(storage, resolver.clone()).with_structure_sync(false);
            let mut topic = topic_with_blank_ids();
            let ctx = context
                .clone()
                .with_ids(Arc::new(FailAfterIds {
                    calls: std::sync::atomic::AtomicUsize::new(0),
                    fail_after,
                }));
            assert!(service.create(&mut topic, &ctx).await.is_err());
        }

        for fail_at in 0..3 {
            let storage = Arc::new(TestStorage::new());
            let service =
                TopicService::new(storage.clone(), resolver.clone()).with_structure_sync(false);
            storage.fail_at(Some(fail_at));
            let mut topic = topic_with_blank_ids();
            let created = service.create(&mut topic, &context).await;
            if fail_at == 0 {
                assert!(created.is_err());
            } else {
                assert!(created.is_ok());
            }

            storage.fail_at(Some(fail_at));
            let mut updated = topic.clone();
            updated.name = "updated".into();
            let _ = service.update(&mut updated, &context).await;

            storage.fail_at(Some(fail_at));
            let _ = service.delete(&topic.topic_id, &context).await;

            storage.fail_at(Some(fail_at));
            let _ = service.find_by_id(&topic.topic_id).await;

            storage.fail_at(Some(fail_at));
            let _ = service
                .find_by_name("orders", &ng_model::TenantId::new("tenant-1"))
                .await;

            storage.fail_at(Some(fail_at));
            let _ = service.find_all(None).await;

            storage.fail_at(Some(fail_at));
            let _ = service.schema_by_id(&topic.topic_id).await;

            storage.fail_at(Some(fail_at));
            let _ = service
                .schema_by_name("orders", &ng_model::TenantId::new("tenant-1"))
                .await;

            let _ = service.schema_of(&topic).await;
        }

        // Invalid topic schema errors.
        let storage = Arc::new(TestStorage::new());
        let service = TopicService::new(storage.clone(), resolver.clone()).with_structure_sync(false);
        let mut invalid = Topic {
            name: "   ".to_string(),
            ..Topic::default()
        };
        assert!(service.create(&mut invalid, &context).await.is_err());
        let mut invalid_duplicate = topic_with_blank_ids();
        invalid_duplicate.factors.push(Factor {
            name: "id".to_string(),
            factor_type: Some(ng_model::FactorType::Text),
            ..Factor::default()
        });
        assert!(service.create(&mut invalid_duplicate, &context).await.is_err());
        let mut topic = topic_with_blank_ids();
        service.create(&mut topic, &context).await.unwrap();
        assert!(service.schema_of(&Topic {
            name: "   ".to_string(),
            ..Topic::default()
        })
        .await
        .is_err());
        let schema_cached = service.schema_by_name("orders", &ng_model::TenantId::new("tenant-1")).await.unwrap();
        assert!(schema_cached.is_some());

        // Resolver failures during structure sync.
        let mut with_ds = topic_with_blank_ids();
        with_ds.topic_id = TopicId::new("ds-topic");
        with_ds.data_source_id = Some(ng_model::DataSourceId::new("missing"));
        let sync_service = TopicService::new(Arc::new(TestStorage::new()), resolver.clone());
        assert!(sync_service.create(&mut with_ds, &context).await.is_err());
        let mut existing = topic_with_blank_ids();
        existing.topic_id = TopicId::new("ds-existing");
        let storage_for_existing = Arc::new(TestStorage::new());
        let service_existing =
            TopicService::new(storage_for_existing, resolver.clone()).with_structure_sync(false);
        service_existing.create(&mut existing, &context).await.unwrap();
        existing.data_source_id = Some(ng_model::DataSourceId::new("missing"));
        let failing = TopicService::new(Arc::new(TestStorage::new()), resolver.clone());
        assert!(failing.update(&mut existing, &context).await.is_err());

        // Malformed rows in listing methods.
        let storage = Arc::new(TestStorage::new());
        let mut bad = Row::new();
        bad.insert("topic_id".into(), Value::String("bad".into()));
        bad.insert("name".into(), Value::String("bad".into()));
        bad.insert("tenant_id".into(), Value::String("tenant-1".into()));
        bad.insert("factors".into(), Value::String("not-json".into()));
        ng_storage::StorageOps::insert(
            storage.as_ref(),
            &TableRef::new("topics"),
            &bad,
        )
        .await
        .unwrap();
        let service = TopicService::new(storage, resolver).with_structure_sync(false);
        assert!(service.find_by_id(&TopicId::new("bad")).await.is_err());
        assert!(service
            .find_by_name("bad", &ng_model::TenantId::new("tenant-1"))
            .await
            .is_err());
        assert!(service.find_all(None).await.is_err());
        assert!(service.schema_by_id(&TopicId::new("bad")).await.is_err());
        assert!(service
            .schema_by_name("bad", &ng_model::TenantId::new("tenant-1"))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn topic_service_covers_update_structure_and_schema_errors() {
        let context = crate::DataContext::new(crate::Principal::new("tenant-1"));
        let storage = Arc::new(TestStorage::new());
        let resolver = Arc::new(crate::storage_resolver::StaticStorageResolver::new());
        let failing_storage = Arc::new(TestStorage::new());
        resolver.insert(
            ng_model::DataSourceId::new("ds-fail"),
            failing_storage.clone(),
            None,
        );
        let service = TopicService::new(storage.clone(), resolver.clone());

        // Structure sync failure during create.
        let mut create_topic = topic_with_blank_ids();
        create_topic.data_source_id = Some(ng_model::DataSourceId::new("ds-fail"));
        failing_storage.fail_at(Some(0));
        assert!(service.create(&mut create_topic, &context).await.is_err());

        // Update paths.
        let no_sync = TopicService::new(storage.clone(), resolver.clone()).with_structure_sync(false);
        let mut existing = topic_with_blank_ids();
        no_sync.create(&mut existing, &context).await.unwrap();

        // assign_ids error on update.
        let mut update_ids = existing.clone();
        update_ids.factors[0].factor_id = Default::default();
        let failing_ids_ctx = context.clone().with_ids(Arc::new(FailAfterIds {
            calls: std::sync::atomic::AtomicUsize::new(0),
            fail_after: 0,
        }));
        assert!(no_sync.update(&mut update_ids, &failing_ids_ctx).await.is_err());

        // Invalid schema error during update.
        let mut invalid_update = existing.clone();
        invalid_update.name = "   ".to_string();
        assert!(no_sync.update(&mut invalid_update, &context).await.is_err());

        // Structure sync update/create errors.
        let sync_service = TopicService::new(storage.clone(), resolver.clone());
        let mut stored_with_ds = existing.clone();
        stored_with_ds.topic_id = TopicId::new("stored-ds");
        stored_with_ds.data_source_id = Some(ng_model::DataSourceId::new("ds-fail"));
        no_sync.create(&mut stored_with_ds, &context).await.unwrap();
        failing_storage.fail_at(Some(0));
        assert!(sync_service.update(&mut stored_with_ds, &context).await.is_err());
        let mut with_ds = existing.clone();
        with_ds.topic_id = TopicId::new("new-ds");
        with_ds.data_source_id = Some(ng_model::DataSourceId::new("ds-fail"));
        failing_storage.fail_at(Some(0));
        assert!(sync_service.update(&mut with_ds, &context).await.is_err());

        let mut renamed = existing.clone();
        renamed.name = "renamed".to_string();
        renamed.data_source_id = Some(ng_model::DataSourceId::new("ds-fail"));
        failing_storage.fail_at(Some(0));
        assert!(sync_service.update(&mut renamed, &context).await.is_err());
    }

}
