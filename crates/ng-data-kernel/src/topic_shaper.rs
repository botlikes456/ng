use std::sync::Arc;

use ng_model::{FactorType, Row, TopicKind, Value};

use super::error::DataError;
use super::topic_schema::TopicSchema;

pub const ID_COLUMN: &str = "id_";
pub const RAW_DATA_COLUMN: &str = "data_";
pub const AGGREGATE_ASSIST_COLUMN: &str = "aggregate_assist_";
pub const VERSION_COLUMN: &str = "version_";
pub const TENANT_ID_COLUMN: &str = "tenant_id_";
pub const INSERT_TIME_COLUMN: &str = "insert_time_";
pub const UPDATE_TIME_COLUMN: &str = "update_time_";

pub struct TopicShaper {
    schema: Arc<TopicSchema>,
}

impl TopicShaper {
    pub fn new(schema: Arc<TopicSchema>) -> Self {
        Self { schema }
    }

    pub fn schema(&self) -> &TopicSchema {
        &self.schema
    }

    pub fn is_synonym(&self) -> bool {
        self.schema.topic().kind == TopicKind::Synonym
    }

    fn serialize_fix_columns(&self, data: &Row) -> Row {
        let mut row = Row::new();
        for column in [
            ID_COLUMN,
            TENANT_ID_COLUMN,
            INSERT_TIME_COLUMN,
            UPDATE_TIME_COLUMN,
        ] {
            row.insert(
                column.to_string(),
                data.get(column).cloned().unwrap_or(Value::Null),
            );
        }
        row
    }

    fn deserialize_fix_columns(&self, row: &Row) -> Row {
        let mut data = Row::new();
        for column in [
            ID_COLUMN,
            TENANT_ID_COLUMN,
            INSERT_TIME_COLUMN,
            UPDATE_TIME_COLUMN,
        ] {
            data.insert(
                column.to_string(),
                row.get(column).cloned().unwrap_or(Value::Null),
            );
        }
        data
    }

    fn serialize_factor(&self, data: &Row, factor_name: &str, column: &str, row: &mut Row) {
        row.insert(
            column.to_string(),
            data.get(factor_name).cloned().unwrap_or(Value::Null),
        );
    }

    fn deserialize_column(&self, row: &Row, column: &str, factor_name: &str, data: &mut Row) {
        data.insert(
            factor_name.to_string(),
            row.get(column).cloned().unwrap_or(Value::Null),
        );
    }

    pub fn serialize(&self, data: &Row) -> Row {
        let topic = self.schema.topic();
        match self.schema.kind() {
            super::topic_schema::TopicSchemaKind::Raw => {
                if self.is_synonym() {
                    let mut row = Row::new();
                    for factor in self.schema.column_factors() {
                        let column = self
                            .schema
                            .column_for_factor(&factor.name)
                            .expect("column factor always maps to a column");
                            self.serialize_factor(data, factor.name.trim(), column, &mut row);
                    }
                    row
                } else {
                    let mut row = self.serialize_fix_columns(data);
                    row.insert(
                        RAW_DATA_COLUMN.to_string(),
                        data.get(RAW_DATA_COLUMN).cloned().unwrap_or(Value::Null),
                    );
                    for factor in self.schema.column_factors() {
                        let column = self
                            .schema
                            .column_for_factor(&factor.name)
                            .expect("column factor always maps to a column");
                            self.serialize_factor(data, factor.name.trim(), column, &mut row);
                    }
                    row
                }
            }
            super::topic_schema::TopicSchemaKind::Regular => {
                let mut row = if self.is_synonym() {
                    Row::new()
                } else {
                    let mut row = self.serialize_fix_columns(data);
                    if topic.is_aggregation() {
                        row.insert(
                            AGGREGATE_ASSIST_COLUMN.to_string(),
                            data.get(AGGREGATE_ASSIST_COLUMN)
                                .cloned()
                                .unwrap_or(Value::Null),
                        );
                        row.insert(
                            VERSION_COLUMN.to_string(),
                            data.get(VERSION_COLUMN).cloned().unwrap_or(Value::Null),
                        );
                    }
                    row
                };
                for factor in self.schema.column_factors() {
                    let column = self
                        .schema
                        .column_for_factor(&factor.name)
                        .expect("column factor always maps to a column");
                        self.serialize_factor(data, factor.name.trim(), column, &mut row);
                }
                row
            }
        }
    }

    pub fn deserialize(&self, row: &Row) -> Result<Row, DataError> {
        let topic = self.schema.topic();
        match self.schema.kind() {
            super::topic_schema::TopicSchemaKind::Raw => {
                if self.is_synonym() {
                    let mut temp = Row::new();
                    for factor in self.schema.column_factors() {
                        let column = self
                            .schema
                            .column_for_factor(&factor.name)
                            .expect("column factor always maps to a column");
                            temp.insert(
                                factor.name.trim().to_string(),
                                row.get(column).cloned().unwrap_or(Value::Null),
                            );
                    }
                    let mut data = Row::new();
                    for (name, value) in &temp {
                        if let Some(factor) = self.schema.factor_by_name(name)
                            && !matches!(
                                factor.factor_type,
                                Some(FactorType::Object | FactorType::Array)
                            )
                        {
                            data.insert(name.clone(), value.clone());
                        }
                    }
                    data.insert(RAW_DATA_COLUMN.to_string(), Value::Object(temp));
                    Ok(data)
                } else {
                    let mut data = self.deserialize_fix_columns(row);
                    data.insert(
                        RAW_DATA_COLUMN.to_string(),
                        row.get(RAW_DATA_COLUMN).cloned().unwrap_or(Value::Null),
                    );
                    for factor in self.schema.column_factors() {
                        let column = self
                            .schema
                            .column_for_factor(&factor.name)
                            .expect("column factor always maps to a column");
                            self.deserialize_column(row, column, factor.name.trim(), &mut data);
                    }
                    Ok(data)
                }
            }
            super::topic_schema::TopicSchemaKind::Regular => {
                let mut data = if self.is_synonym() {
                    Row::new()
                } else {
                    let mut data = self.deserialize_fix_columns(row);
                    if topic.is_aggregation() {
                        data.insert(
                            AGGREGATE_ASSIST_COLUMN.to_string(),
                            row.get(AGGREGATE_ASSIST_COLUMN)
                                .cloned()
                                .unwrap_or(Value::Null),
                        );
                        data.insert(
                            VERSION_COLUMN.to_string(),
                            row.get(VERSION_COLUMN).cloned().unwrap_or(Value::Null),
                        );
                    }
                    data
                };
                for factor in self.schema.column_factors() {
                    let column = self
                        .schema
                        .column_for_factor(&factor.name)
                        .expect("column factor always maps to a column");
                        self.deserialize_column(row, column, factor.name.trim(), &mut data);
                }
                Ok(data)
            }
        }
    }
}
