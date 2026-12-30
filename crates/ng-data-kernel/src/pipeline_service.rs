use std::sync::Arc;

use chrono::NaiveDateTime;

use ng_model::{
    Pipeline, PipelineId, PipelineStage, PipelineTriggerType, Row, TenantId, TopicId, Value,
};
use ng_storage::{
    Condition, Criteria, DeleteRequest, Expr, FindRequest, Storage, TableRef, UpdateRequest,
};

use super::context::DataContext;
use super::error::DataError;
use crate::cache::service::CacheService;
use super::pipeline_cache::PipelineCache;
use super::row_utils::{get_bool, get_i64, get_json, get_naive_datetime, get_string};

pub struct PipelineService {
    storage: Arc<dyn Storage>,
    table: TableRef,
    cache: Arc<PipelineCache>,
}

impl PipelineService {
    pub fn new(storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            table: TableRef::new("pipelines"),
            cache: Arc::new(PipelineCache::new()),
        }
    }

    pub fn with_cache_service(storage: Arc<dyn Storage>, cache_service: &CacheService) -> Self {
        Self {
            storage,
            table: TableRef::new("pipelines"),
            cache: cache_service.pipeline_shared(),
        }
    }

    pub fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
    }

    pub fn cache(&self) -> &PipelineCache {
        self.cache.as_ref()
    }

    async fn assign_ids(
        &self,
        pipeline: &mut Pipeline,
        ctx: &DataContext,
    ) -> Result<(), DataError> {
        if pipeline.pipeline_id.is_blank() {
            pipeline.pipeline_id = PipelineId::new(ctx.ids.next_id().await?.to_string());
        }
        for stage in &mut pipeline.stages {
            if stage.stage_id.is_blank() {
                stage.stage_id =
                    ng_model::PipelineStageId::new(ctx.ids.next_id().await?.to_string());
            }
            for unit in &mut stage.units {
                if unit.unit_id.is_blank() {
                    unit.unit_id =
                        ng_model::PipelineUnitId::new(ctx.ids.next_id().await?.to_string());
                }
                for action in &mut unit.actions {
                    if action.action_id().is_blank() {
                        action.set_action_id(ng_model::PipelineActionId::new(
                            ctx.ids.next_id().await?.to_string(),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn create(
        &self,
        pipeline: &mut Pipeline,
        ctx: &DataContext,
    ) -> Result<Pipeline, DataError> {
        if pipeline.topic_id.is_blank() {
            return Err(DataError::invalid_data("pipeline topicId is required"));
        }
        if pipeline.name.trim().is_empty() {
            return Err(DataError::invalid_data("pipeline name is required"));
        }
        self.assign_ids(pipeline, ctx).await?;
        pipeline.tenant_id = ctx.tenant_id().clone();
        let now = ctx.clock.now();
        pipeline.version = 1;
        pipeline.created_at = Some(now);
        pipeline.created_by = ctx.principal.actor_id();
        pipeline.last_modified_at = Some(now);
        pipeline.last_modified_by = ctx.principal.actor_id();
        let row = serialize_pipeline(pipeline)?;
        self.storage.insert(&self.table, &row).await?;
        self.cache.put(pipeline.clone());
        Ok(pipeline.clone())
    }

    pub async fn update(
        &self,
        pipeline: &mut Pipeline,
        ctx: &DataContext,
    ) -> Result<Pipeline, DataError> {
        if pipeline.pipeline_id.is_blank() {
            return Err(DataError::invalid_data(
                "pipeline id is required for update",
            ));
        }
        let existing = self
            .find_by_id(&pipeline.pipeline_id)
            .await?
            .ok_or_else(|| DataError::NotFound {
                entity: format!("pipeline[{}]", pipeline.pipeline_id),
            })?;
        if existing.tenant_id != *ctx.tenant_id() {
            return Err(DataError::invalid_data(format!(
                "pipeline[{}] does not belong to tenant[{}]",
                pipeline.pipeline_id,
                ctx.tenant_id()
            )));
        }
        if pipeline.version != existing.version {
            return Err(DataError::OptimisticLock {
                entity: "pipeline".to_string(),
                id: pipeline.pipeline_id.to_string(),
                version: existing.version,
            });
        }
        self.assign_ids(pipeline, ctx).await?;
        pipeline.tenant_id = existing.tenant_id.clone();
        pipeline.created_at = existing.created_at;
        pipeline.created_by = existing.created_by.clone();
        let now = ctx.clock.now();
        pipeline.last_modified_at = Some(now);
        pipeline.last_modified_by = ctx.principal.actor_id();
        pipeline.version = existing.version + 1;
        let mut values = serialize_pipeline(pipeline)?;
        values.shift_remove("pipeline_id");
        let criteria = Criteria::new(vec![
            Condition::Expr(Expr::column_equals(
                "pipeline_id",
                Value::String(pipeline.pipeline_id.to_string()),
            )),
            Condition::Expr(Expr::column_equals("version", Value::Int(existing.version))),
        ]);
        let updated = self
            .storage
            .update(&UpdateRequest::new(self.table.clone(), criteria, values))
            .await?;
        if updated == 0 {
            pipeline.version = existing.version;
            return Err(DataError::OptimisticLock {
                entity: "pipeline".to_string(),
                id: pipeline.pipeline_id.to_string(),
                version: existing.version,
            });
        }
        if updated > 1 {
            return Err(DataError::TooManyEntities {
                entity: format!("pipeline[{}]", pipeline.pipeline_id),
                found: updated as usize,
            });
        }
        if existing.topic_id != pipeline.topic_id {
            self.cache.by_topic().remove(&existing.topic_id);
        }
        self.cache.put(pipeline.clone());
        Ok(pipeline.clone())
    }

    pub async fn delete(
        &self,
        pipeline_id: &PipelineId,
        ctx: &DataContext,
    ) -> Result<Option<Pipeline>, DataError> {
        let existing = self.find_by_id(pipeline_id).await?;
        let Some(existing) = existing else {
            return Ok(None);
        };
        if existing.tenant_id != *ctx.tenant_id() {
            return Err(DataError::invalid_data(format!(
                "pipeline[{pipeline_id}] does not belong to tenant[{}]",
                ctx.tenant_id()
            )));
        }
        let criteria = Criteria::single(Condition::Expr(Expr::column_equals(
            "pipeline_id",
            Value::String(pipeline_id.to_string()),
        )));
        let deleted = self
            .storage
            .delete(&DeleteRequest::new(self.table.clone(), criteria))
            .await?;
        if deleted == 0 {
            return Ok(None);
        }
        self.cache.remove(pipeline_id);
        Ok(Some(existing))
    }

    pub async fn find_by_id(
        &self,
        pipeline_id: &PipelineId,
    ) -> Result<Option<Pipeline>, DataError> {
        if let Some(found) = self.cache.get(pipeline_id) {
            return Ok(Some(found));
        }
        let request =
            FindRequest::new(self.table.clone()).criteria(Criteria::single(Condition::Expr(
                Expr::column_equals("pipeline_id", Value::String(pipeline_id.to_string())),
            )));
        let row = self.storage.find_one(&request).await?;
        let pipeline = row.map(|row| deserialize_pipeline(&row)).transpose()?;
        if let Some(pipeline) = &pipeline {
            self.cache.put(pipeline.clone());
        }
        Ok(pipeline)
    }

    pub async fn find_by_topic_id(
        &self,
        topic_id: &TopicId,
        tenant_id: &TenantId,
    ) -> Result<Vec<Pipeline>, DataError> {
        if let Some(cached) = self.cache.by_topic().get(topic_id)
            && cached
                .iter()
                .all(|pipeline| pipeline.tenant_id == *tenant_id)
        {
            return Ok(cached);
        }
        let request = FindRequest::new(self.table.clone()).criteria(Criteria::new(vec![
            Condition::Expr(Expr::column_equals(
                "topic_id",
                Value::String(topic_id.to_string()),
            )),
            Condition::Expr(Expr::column_equals(
                "tenant_id",
                Value::String(tenant_id.to_string()),
            )),
        ]));
        let rows = self.storage.find(&request).await?;
        let pipelines = rows
            .iter()
            .map(deserialize_pipeline)
            .collect::<Result<Vec<_>, _>>()?;
        if pipelines.is_empty() {
            self.cache.by_topic().declare_no_pipelines(topic_id);
        } else {
            self.cache
                .by_topic()
                .put(topic_id.clone(), pipelines.clone());
        }
        Ok(pipelines)
    }

    pub async fn find_pipelines_by_topic_id(
        &self,
        topic_id: &TopicId,
    ) -> Result<Vec<Pipeline>, DataError> {
        let request =
            FindRequest::new(self.table.clone()).criteria(Criteria::single(Condition::Expr(
                Expr::column_equals("topic_id", Value::String(topic_id.to_string())),
            )));
        let rows = self.storage.find(&request).await?;
        rows.iter().map(deserialize_pipeline).collect()
    }

    pub async fn find_modified_after(
        &self,
        last_modified_at: NaiveDateTime,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<Pipeline>, DataError> {
        let mut criteria = Criteria::single(Condition::Expr(Expr {
            left: ng_storage::Literal::column("last_modified_at"),
            op: ng_storage::CriteriaOp::Ge,
            right: Some(ng_storage::Literal::Value(Value::DateTime(
                last_modified_at,
            ))),
        }));
        if let Some(tenant_id) = tenant_id {
            criteria.push(Condition::Expr(Expr::column_equals(
                "tenant_id",
                Value::String(tenant_id.to_string()),
            )));
        }
        let request = FindRequest::new(self.table.clone()).criteria(criteria);
        let rows = self.storage.find(&request).await?;
        rows.iter().map(deserialize_pipeline).collect()
    }

    pub async fn update_name(
        &self,
        pipeline_id: &PipelineId,
        name: &str,
        ctx: &DataContext,
    ) -> Result<Pipeline, DataError> {
        let existing = self
            .find_by_id(pipeline_id)
            .await?
            .ok_or_else(|| DataError::NotFound {
                entity: format!("pipeline[{pipeline_id}]"),
            })?;
        if existing.tenant_id != *ctx.tenant_id() {
            return Err(DataError::invalid_data(format!(
                "pipeline[{pipeline_id}] does not belong to tenant[{}]",
                ctx.tenant_id()
            )));
        }
        let mut values = Row::new();
        values.insert("name".to_string(), Value::String(name.to_string()));
        values.insert(
            "last_modified_at".to_string(),
            Value::DateTime(ctx.clock.now()),
        );
        values.insert(
            "last_modified_by".to_string(),
            ctx.principal
                .actor_id()
                .map(Value::String)
                .unwrap_or(Value::Null),
        );
        let criteria = Criteria::new(vec![
            Condition::Expr(Expr::column_equals(
                "pipeline_id",
                Value::String(pipeline_id.to_string()),
            )),
            Condition::Expr(Expr::column_equals(
                "tenant_id",
                Value::String(existing.tenant_id.to_string()),
            )),
        ]);
        let updated = self
            .storage
            .update(&UpdateRequest::new(self.table.clone(), criteria, values))
            .await?;
        if updated == 0 {
            return Err(DataError::NotFound {
                entity: format!("pipeline[{pipeline_id}]"),
            });
        }
        if updated > 1 {
            return Err(DataError::TooManyEntities {
                entity: format!("pipeline[{pipeline_id}]"),
                found: updated as usize,
            });
        }
        self.cache.remove(pipeline_id);
        self.cache.by_topic().remove(&existing.topic_id);
        self.find_by_id(pipeline_id)
            .await?
            .ok_or_else(|| DataError::NotFound {
                entity: format!("pipeline[{pipeline_id}]"),
            })
    }

    pub async fn update_enablement(
        &self,
        pipeline_id: &PipelineId,
        enabled: bool,
        ctx: &DataContext,
    ) -> Result<Pipeline, DataError> {
        let existing = self
            .find_by_id(pipeline_id)
            .await?
            .ok_or_else(|| DataError::NotFound {
                entity: format!("pipeline[{pipeline_id}]"),
            })?;
        if existing.tenant_id != *ctx.tenant_id() {
            return Err(DataError::invalid_data(format!(
                "pipeline[{pipeline_id}] does not belong to tenant[{}]",
                ctx.tenant_id()
            )));
        }
        let mut values = Row::new();
        values.insert("enabled".to_string(), Value::Bool(enabled));
        values.insert(
            "last_modified_at".to_string(),
            Value::DateTime(ctx.clock.now()),
        );
        values.insert(
            "last_modified_by".to_string(),
            ctx.principal
                .actor_id()
                .map(Value::String)
                .unwrap_or(Value::Null),
        );
        let criteria = Criteria::new(vec![
            Condition::Expr(Expr::column_equals(
                "pipeline_id",
                Value::String(pipeline_id.to_string()),
            )),
            Condition::Expr(Expr::column_equals(
                "tenant_id",
                Value::String(existing.tenant_id.to_string()),
            )),
        ]);
        let updated = self
            .storage
            .update(&UpdateRequest::new(self.table.clone(), criteria, values))
            .await?;
        if updated == 0 {
            return Err(DataError::NotFound {
                entity: format!("pipeline[{pipeline_id}]"),
            });
        }
        if updated > 1 {
            return Err(DataError::TooManyEntities {
                entity: format!("pipeline[{pipeline_id}]"),
                found: updated as usize,
            });
        }
        self.cache.remove(pipeline_id);
        self.cache.by_topic().remove(&existing.topic_id);
        self.find_by_id(pipeline_id)
            .await?
            .ok_or_else(|| DataError::NotFound {
                entity: format!("pipeline[{pipeline_id}]"),
            })
    }

    pub async fn find_by_name(
        &self,
        name: &str,
        tenant_id: &TenantId,
    ) -> Result<Option<Pipeline>, DataError> {
        let request = FindRequest::new(self.table.clone()).criteria(Criteria::new(vec![
            Condition::Expr(Expr::column_equals("name", Value::String(name.to_string()))),
            Condition::Expr(Expr::column_equals(
                "tenant_id",
                Value::String(tenant_id.to_string()),
            )),
        ]));
        let row = self.storage.find_one(&request).await?;
        row.map(|row| deserialize_pipeline(&row)).transpose()
    }

    pub async fn find_all(&self, tenant_id: Option<&TenantId>) -> Result<Vec<Pipeline>, DataError> {
        let criteria = match tenant_id {
            Some(tenant_id) => Criteria::single(Condition::Expr(Expr::column_equals(
                "tenant_id",
                Value::String(tenant_id.to_string()),
            ))),
            None => Criteria::empty(),
        };
        let request = FindRequest::new(self.table.clone()).criteria(criteria);
        let rows = self.storage.find(&request).await?;
        rows.iter().map(deserialize_pipeline).collect()
    }
}

fn enum_to_value<T: serde::Serialize>(value: &T) -> Result<Value, DataError> {
    match serde_json::to_value(value).map_err(|error| DataError::invalid_data(error.to_string()))? {
        serde_json::Value::String(text) => Ok(Value::String(text)),
        other => Ok(Value::from_json(other)),
    }
}

pub fn serialize_pipeline(pipeline: &Pipeline) -> Result<Row, DataError> {
    let mut row = Row::new();
    row.insert(
        "pipeline_id".to_string(),
        Value::String(pipeline.pipeline_id.to_string()),
    );
    row.insert(
        "topic_id".to_string(),
        Value::String(pipeline.topic_id.to_string()),
    );
    row.insert("name".to_string(), Value::String(pipeline.name.clone()));
    let trigger_type = match pipeline.trigger_type {
        Some(trigger_type) => enum_to_value(&trigger_type)?,
        None => Value::String(String::new()),
    };
    row.insert("type".to_string(), trigger_type);
    row.insert(
        "prerequisite_enabled".to_string(),
        Value::Bool(pipeline.conditional),
    );
    row.insert("prerequisite_on".to_string(), to_json_value(&pipeline.on)?);
    row.insert("stages".to_string(), to_json_value(&pipeline.stages)?);
    row.insert(
        "enabled".to_string(),
        pipeline.enabled.map(Value::Bool).unwrap_or(Value::Null),
    );
    row.insert(
        "validated".to_string(),
        pipeline.validated.map(Value::Bool).unwrap_or(Value::Null),
    );
    row.insert(
        "tenant_id".to_string(),
        Value::String(pipeline.tenant_id.to_string()),
    );
    row.insert(
        "created_at".to_string(),
        pipeline
            .created_at
            .map(Value::DateTime)
            .unwrap_or(Value::Null),
    );
    row.insert(
        "created_by".to_string(),
        pipeline
            .created_by
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    row.insert(
        "last_modified_at".to_string(),
        pipeline
            .last_modified_at
            .map(Value::DateTime)
            .unwrap_or(Value::Null),
    );
    row.insert(
        "last_modified_by".to_string(),
        pipeline
            .last_modified_by
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    row.insert("version".to_string(), Value::Int(pipeline.version));
    Ok(row)
}

fn to_json_value<T: serde::Serialize>(value: &T) -> Result<Value, DataError> {
    match serde_json::to_value(value).map_err(|error| DataError::invalid_data(error.to_string()))? {
        serde_json::Value::Null => Ok(Value::Null),
        other => Ok(Value::from_json(other)),
    }
}

pub fn deserialize_pipeline(row: &Row) -> Result<Pipeline, DataError> {
    let trigger_type = match get_string(row, "type") {
        Some(value) if !value.trim().is_empty() => Some(
            serde_json::from_value::<PipelineTriggerType>(serde_json::Value::String(
                value.trim().to_string(),
            ))
            .map_err(|error| DataError::invalid_data(error.to_string()))?,
        ),
        _ => None,
    };
    let prerequisite_on = match get_json(row, "prerequisite_on") {
        Some(serde_json::Value::Null) | None => None,
        Some(value) => Some(
            serde_json::from_value::<ng_model::ParameterJoint>(value)
                .map_err(|error| DataError::invalid_data(error.to_string()))?,
        ),
    };
    let stages = match get_json(row, "stages") {
        Some(serde_json::Value::Null) | None => Vec::new(),
        Some(value) => serde_json::from_value::<Vec<PipelineStage>>(value)
            .map_err(|error| DataError::invalid_data(error.to_string()))?,
    };
    Ok(Pipeline {
        pipeline_id: PipelineId::new(get_string(row, "pipeline_id").unwrap_or_default()),
        topic_id: TopicId::new(get_string(row, "topic_id").unwrap_or_default()),
        name: get_string(row, "name").unwrap_or_default(),
        trigger_type,
        conditional: get_bool(row, "prerequisite_enabled").unwrap_or(false),
        on: prerequisite_on,
        stages,
        enabled: get_bool(row, "enabled"),
        validated: get_bool(row, "validated"),
        tenant_id: get_string(row, "tenant_id")
            .map(TenantId::new)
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
    use std::sync::Arc;

    use chrono::NaiveDate;
    use ng_model::{ParameterJoint, PipelineUnit};

    struct BadSerialize;

    impl serde::Serialize for BadSerialize {
        fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            Err(serde::ser::Error::custom("cannot serialize"))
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
                Self::Error => Err(serde::ser::Error::custom("probe error")),
            }
        }
    }

    fn timestamp() -> NaiveDateTime {
        NaiveDate::from_ymd_opt(2026, 2, 15)
            .unwrap()
            .and_hms_opt(10, 20, 30)
            .unwrap()
    }

    #[test]
    fn serialize_pipeline_writes_all_columns_for_default_and_populated_values() {
        let default_pipeline = Pipeline::default();
        let row = serialize_pipeline(&default_pipeline).unwrap();
        assert_eq!(row["pipeline_id"], Value::String(String::new()));
        assert_eq!(row["topic_id"], Value::String(String::new()));
        assert_eq!(row["name"], Value::String(String::new()));
        assert_eq!(row["type"], Value::String(String::new()));
        assert_eq!(row["prerequisite_enabled"], Value::Bool(false));
        assert_eq!(row["prerequisite_on"], Value::Null);
        assert_eq!(row["stages"], Value::Array(Vec::new()));
        assert_eq!(row["enabled"], Value::Null);
        assert_eq!(row["validated"], Value::Null);
        assert_eq!(row["tenant_id"], Value::String(String::new()));
        assert_eq!(row["created_at"], Value::Null);
        assert_eq!(row["created_by"], Value::Null);
        assert_eq!(row["last_modified_at"], Value::Null);
        assert_eq!(row["last_modified_by"], Value::Null);
        assert_eq!(row["version"], Value::Int(1));

        let created = timestamp();
        let pipeline = Pipeline {
            pipeline_id: PipelineId::new("p-1"),
            topic_id: TopicId::new("t-1"),
            name: "nightly".to_string(),
            trigger_type: Some(PipelineTriggerType::InsertOrMerge),
            conditional: true,
            on: Some(ParameterJoint::default()),
            stages: vec![PipelineStage {
                stage_id: "s-1".into(),
                name: "stage".to_string(),
                units: vec![PipelineUnit {
                    unit_id: "u-1".into(),
                    name: "unit".to_string(),
                    ..PipelineUnit::default()
                }],
                ..PipelineStage::default()
            }],
            enabled: Some(true),
            validated: Some(false),
            tenant_id: TenantId::new("tenant-1"),
            created_at: Some(created),
            created_by: Some("creator".to_string()),
            last_modified_at: Some(created),
            last_modified_by: Some("modifier".to_string()),
            version: 4,
        };
        let row = serialize_pipeline(&pipeline).unwrap();
        assert_eq!(row["pipeline_id"], Value::String("p-1".into()));
        assert_eq!(row["topic_id"], Value::String("t-1".into()));
        assert_eq!(row["name"], Value::String("nightly".into()));
        assert_eq!(row["type"], Value::String("insert-or-merge".into()));
        assert_eq!(row["prerequisite_enabled"], Value::Bool(true));
        assert!(row["prerequisite_on"].as_object().is_some());
        assert!(row["stages"].as_array().is_some());
        assert_eq!(row["enabled"], Value::Bool(true));
        assert_eq!(row["validated"], Value::Bool(false));
        assert_eq!(row["tenant_id"], Value::String("tenant-1".into()));
        assert_eq!(row["created_at"], Value::DateTime(created));
        assert_eq!(row["created_by"], Value::String("creator".into()));
        assert_eq!(row["last_modified_at"], Value::DateTime(created));
        assert_eq!(row["last_modified_by"], Value::String("modifier".into()));
        assert_eq!(row["version"], Value::Int(4));

        let restored = deserialize_pipeline(&row).unwrap();
        assert_eq!(restored, pipeline);
    }

    #[test]
    fn deserialize_pipeline_handles_empty_and_blank_columns() {
        let restored = deserialize_pipeline(&Row::new()).unwrap();
        assert_eq!(restored, Pipeline::default());

        let mut row = Row::new();
        row.insert("type".to_string(), Value::String("   ".into()));
        row.insert("enabled".to_string(), Value::Bool(true));
        row.insert("validated".to_string(), Value::Bool(false));
        row.insert("prerequisite_enabled".to_string(), Value::String("yes".into()));
        row.insert("version".to_string(), Value::Int(7));
        let restored = deserialize_pipeline(&row).unwrap();
        assert_eq!(restored.trigger_type, None);
        assert!(restored.conditional);
        assert_eq!(restored.enabled, Some(true));
        assert_eq!(restored.validated, Some(false));
        assert_eq!(restored.version, 7);
    }

    #[test]
    fn deserialize_pipeline_reports_invalid_columns() {
        let mut row = Row::new();
        row.insert("type".to_string(), Value::String("not-a-trigger".into()));
        let error = deserialize_pipeline(&row).unwrap_err();
        assert_eq!(std::mem::discriminant(&error), std::mem::discriminant(&DataError::invalid_data("")));

        let mut row = Row::new();
        row.insert(
            "prerequisite_on".to_string(),
            Value::String("not-a-joint".into()),
        );
        let error = deserialize_pipeline(&row).unwrap_err();
        assert_eq!(std::mem::discriminant(&error), std::mem::discriminant(&DataError::invalid_data("")));

        let mut row = Row::new();
        row.insert("stages".to_string(), Value::String("not-stages".into()));
        let error = deserialize_pipeline(&row).unwrap_err();
        assert_eq!(std::mem::discriminant(&error), std::mem::discriminant(&DataError::invalid_data("")));
    }

    #[test]
    fn serialization_helpers_convert_enum_and_errors() {
        assert_eq!(
            enum_to_value(&PipelineTriggerType::Insert).unwrap(),
            Value::String("insert".into())
        );
        assert_eq!(
            enum_to_value(&PipelineTriggerType::Delete).unwrap(),
            Value::String("delete".into())
        );
        assert_eq!(enum_to_value(&5u32).unwrap(), Value::Int(5));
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
        assert!(enum_to_value(&BadSerialize).unwrap_err().to_string().contains("cannot serialize"));
        assert_eq!(to_json_value(&Option::<u32>::None).unwrap(), Value::Null);
        assert_eq!(to_json_value(&5u32).unwrap(), Value::Int(5));
        assert_eq!(
            to_json_value(&"text").unwrap(),
            Value::String("text".into())
        );
        assert!(to_json_value(&BadSerialize).unwrap_err().to_string().contains("cannot serialize"));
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

    fn pipeline_with_blank_ids() -> Pipeline {
        Pipeline {
            topic_id: TopicId::new("topic-1"),
            name: "p".to_string(),
            stages: vec![PipelineStage {
                units: vec![PipelineUnit {
                    actions: vec![ng_model::PipelineAction::InsertRow {
                        action_id: Default::default(),
                        topic_id: TopicId::new("topic-1"),
                        mapping: Vec::new(),
                        accumulate_mode: Default::default(),
                    }],
                    ..PipelineUnit::default()
                }],
                ..PipelineStage::default()
            }],
            ..Pipeline::default()
        }
    }

    #[tokio::test]
    async fn service_methods_propagate_storage_and_id_errors() {
        let context = crate::DataContext::new(crate::Principal::new("tenant-1"));

        // Failing id generator at each position covers all assign_ids branches.
        for fail_after in 0..5 {
            let storage = Arc::new(TestStorage::new());
            let service = PipelineService::new(storage);
            let mut pipeline = pipeline_with_blank_ids();
            let ctx = context
                .clone()
                .with_ids(Arc::new(FailAfterIds {
                    calls: std::sync::atomic::AtomicUsize::new(0),
                    fail_after,
                }));
            let result = service.create(&mut pipeline, &ctx).await;
            if fail_after < 4 {
                assert!(result.is_err());
            } else {
                assert!(result.is_ok());
            }
        }

        // Failing storage at each operation for the service methods.
        for fail_at in 0..3 {
            let storage = Arc::new(TestStorage::new());
            let service = PipelineService::new(storage.clone());
            storage.fail_at(Some(fail_at));
            let mut pipeline = pipeline_with_blank_ids();
            let result = service.create(&mut pipeline, &context).await;
            if fail_at == 0 {
                assert!(result.is_err());
            } else {
                assert!(result.is_ok());
            }

            storage.fail_at(Some(fail_at));
            let mut update = pipeline.clone();
            update.name = "updated".into();
            let _ = service.update(&mut update, &context).await;

            storage.fail_at(Some(fail_at));
            let _ = service
                .delete(&pipeline.pipeline_id, &context)
                .await;

            storage.fail_at(Some(fail_at));
            let _ = service.find_by_id(&pipeline.pipeline_id).await;

            storage.fail_at(Some(fail_at));
            let _ = service
                .find_by_topic_id(&TopicId::new("topic-1"), &TenantId::new("tenant-1"))
                .await;

            storage.fail_at(Some(fail_at));
            let _ = service
                .find_pipelines_by_topic_id(&TopicId::new("topic-1"))
                .await;

            storage.fail_at(Some(fail_at));
            let _ = service
                .find_modified_after(timestamp(), Some(&TenantId::new("tenant-1")))
                .await;

            storage.fail_at(Some(fail_at));
            let _ = service
                .find_by_name("p", &TenantId::new("tenant-1"))
                .await;

            storage.fail_at(Some(fail_at));
            let _ = service.find_all(None).await;

            storage.fail_at(Some(fail_at));
            let _ = service
                .update_name(&pipeline.pipeline_id, "new-name", &context)
                .await;

            storage.fail_at(Some(fail_at));
            let _ = service
                .update_enablement(&pipeline.pipeline_id, false, &context)
                .await;
        }

        // Malformed rows exercise deserialize error propagation in listing methods.
        let storage = Arc::new(TestStorage::new());
        let mut bad = Row::new();
        bad.insert("pipeline_id".into(), Value::String("bad".into()));
        bad.insert("name".into(), Value::String("bad".into()));
        bad.insert("topic_id".into(), Value::String("topic-1".into()));
        bad.insert("tenant_id".into(), Value::String("tenant-1".into()));
        bad.insert("last_modified_at".into(), Value::DateTime(timestamp()));
        bad.insert("stages".into(), Value::String("not-json".into()));
        ng_storage::StorageOps::insert(
            storage.as_ref(),
            &TableRef::new("pipelines"),
            &bad,
        )
        .await
        .unwrap();
        let service = PipelineService::new(storage);
        assert!(service
            .find_by_topic_id(&TopicId::new("topic-1"), &TenantId::new("tenant-1"))
            .await
            .is_err());
        assert!(service
            .find_pipelines_by_topic_id(&TopicId::new("topic-1"))
            .await
            .is_err());
        assert!(service.find_all(None).await.is_err());
        assert!(service
            .find_modified_after(timestamp(), None)
            .await
            .is_err());
        assert!(service
            .find_by_name("bad", &TenantId::new("tenant-1"))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn pipeline_update_id_errors_and_post_update_find_errors() {
        let context = crate::DataContext::new(crate::Principal::new("tenant-1"));
        let storage = Arc::new(TestStorage::new());
        let service = PipelineService::new(storage.clone());
        let mut created = pipeline_with_blank_ids();
        let created = service.create(&mut created, &context).await.unwrap();
        assert!(!created.pipeline_id.as_str().is_empty());

        let mut update_ids = created.clone();
        update_ids.stages[0].stage_id = Default::default();
        let failing_ctx = context.clone().with_ids(Arc::new(FailAfterIds {
            calls: std::sync::atomic::AtomicUsize::new(0),
            fail_after: 0,
        }));
        assert!(service.update(&mut update_ids, &failing_ctx).await.is_err());

        // Post-update find_by_id error branches in update_name/update_enablement.
        for index in 0..2 {
            let fresh = PipelineService::new(storage.clone());
            storage.fail_at(Some(2));
            let result = if index == 0 {
                fresh
                    .update_name(&created.pipeline_id, "renamed", &context)
                    .await
            } else {
                fresh
                    .update_enablement(&created.pipeline_id, false, &context)
                    .await
            };
            assert!(result.is_err());
        }
    }

}
