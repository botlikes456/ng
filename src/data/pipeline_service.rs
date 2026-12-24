use std::sync::Arc;

use chrono::NaiveDateTime;

use crate::model::{
    Pipeline, PipelineId, PipelineStage, PipelineTriggerType, PipelineUnit, Row, TenantId, TopicId,
    Value,
};
use crate::storage::{
    Condition, Criteria, DeleteRequest, Expr, FindRequest, Storage, TableRef, UpdateRequest,
};

use super::context::DataContext;
use super::error::DataError;
use super::pipeline_cache::PipelineCache;
use super::row_utils::{get_bool, get_i64, get_json, get_naive_datetime, get_string};

pub struct PipelineService {
    storage: Arc<dyn Storage>,
    table: TableRef,
    cache: PipelineCache,
}

impl PipelineService {
    pub fn new(storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            table: TableRef::new("pipelines"),
            cache: PipelineCache::new(),
        }
    }

    pub fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
    }

    pub fn cache(&self) -> &PipelineCache {
        &self.cache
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
                    crate::model::PipelineStageId::new(ctx.ids.next_id().await?.to_string());
            }
            for unit in &mut stage.units {
                if unit.unit_id.is_blank() {
                    unit.unit_id =
                        crate::model::PipelineUnitId::new(ctx.ids.next_id().await?.to_string());
                }
                for action in &mut unit.actions {
                    if action.action_id().is_blank() {
                        action.set_action_id(crate::model::PipelineActionId::new(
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
            left: crate::storage::Literal::column("last_modified_at"),
            op: crate::storage::CriteriaOp::Ge,
            right: Some(crate::storage::Literal::Value(Value::DateTime(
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
            serde_json::from_value::<crate::model::ParameterJoint>(value)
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

#[allow(dead_code)]
fn _ensure_unit_used(_: PipelineUnit) {}
