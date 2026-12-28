use serde::{Deserialize, Serialize};

use super::request::TableRef;
use ng_model::{FactorType, Value};

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum ColumnType {
    BigInt,
    Integer,
    SmallInt,
    Boolean,
    Decimal {
        #[serde(default)]
        precision: Option<u32>,
        #[serde(default)]
        scale: Option<u32>,
    },
    VarChar {
        #[serde(default)]
        length: Option<u32>,
    },
    Text,
    Date,
    Time,
    DateTime,
    Json,
    Factor {
        factor_type: FactorType,
        #[serde(default)]
        precision: Option<String>,
    },
}

impl ColumnType {
    pub fn decimal(precision: u32, scale: u32) -> Self {
        Self::Decimal {
            precision: Some(precision),
            scale: Some(scale),
        }
    }

    pub fn varchar(length: u32) -> Self {
        Self::VarChar {
            length: Some(length),
        }
    }

    pub fn factor(factor_type: FactorType, precision: Option<String>) -> Self {
        Self::Factor {
            factor_type,
            precision,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnSpec {
    pub name: String,
    pub data_type: ColumnType,
    #[serde(default)]
    pub nullable: bool,
    #[serde(default)]
    pub default: Option<Value>,
}

impl ColumnSpec {
    pub fn new(name: impl Into<String>, data_type: ColumnType) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable: true,
            default: None,
        }
    }

    pub fn not_null(mut self) -> Self {
        self.nullable = false;
        self
    }

    pub fn with_default(mut self, default: Value) -> Self {
        self.default = Some(default);
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexSpec {
    #[serde(default)]
    pub name: Option<String>,
    pub columns: Vec<String>,
    #[serde(default)]
    pub unique: bool,
}

impl IndexSpec {
    pub fn new(name: Option<String>, columns: Vec<String>, unique: bool) -> Self {
        Self {
            name,
            columns,
            unique,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableSpec {
    pub table: TableRef,
    pub columns: Vec<ColumnSpec>,
    #[serde(default)]
    pub primary_key: Vec<String>,
    #[serde(default)]
    pub indexes: Vec<IndexSpec>,
}

impl TableSpec {
    pub fn new(table: impl Into<TableRef>, columns: Vec<ColumnSpec>) -> Self {
        Self {
            table: table.into(),
            columns,
            primary_key: Vec::new(),
            indexes: Vec::new(),
        }
    }

    pub fn primary_key(mut self, columns: Vec<String>) -> Self {
        self.primary_key = columns;
        self
    }

    pub fn indexes(mut self, indexes: Vec<IndexSpec>) -> Self {
        self.indexes = indexes;
        self
    }

    pub fn column(&self, name: &str) -> Option<&ColumnSpec> {
        self.columns.iter().find(|column| column.name == name)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum SchemaDelta {
    AddColumn {
        column: ColumnSpec,
    },
    AlterColumn {
        name: String,
        data_type: ColumnType,
        #[serde(default)]
        nullable: Option<bool>,
    },
    DropColumn {
        name: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum SchemaChange {
    CreateTable {
        table: TableSpec,
    },
    AlterTable {
        table: TableRef,
        deltas: Vec<SchemaDelta>,
    },
    DropTable {
        table: TableRef,
    },
    CreateIndex {
        table: TableRef,
        index: IndexSpec,
    },
    DropIndex {
        table: TableRef,
        name: String,
    },
}

impl SchemaChange {
    pub fn create_table(table: TableSpec) -> Self {
        Self::CreateTable { table }
    }

    pub fn drop_table(table: impl Into<TableRef>) -> Self {
        Self::DropTable {
            table: table.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ng_model::FactorType;
    use serde_json::json;

    fn table_spec() -> TableSpec {
        TableSpec::new(
            "items",
            vec![
                ColumnSpec::new("id", ColumnType::BigInt).not_null(),
                ColumnSpec::new("name", ColumnType::varchar(64)).with_default(Value::String("x".to_string())),
            ],
        )
    }

    #[test]
    fn column_types_constructors_and_round_trip() {
        assert_eq!(
            ColumnType::decimal(10, 2),
            ColumnType::Decimal {
                precision: Some(10),
                scale: Some(2)
            }
        );
        assert_eq!(
            ColumnType::varchar(255),
            ColumnType::VarChar {
                length: Some(255)
            }
        );
        assert_eq!(
            ColumnType::factor(FactorType::Number, Some("10,2".to_string())),
            ColumnType::Factor {
                factor_type: FactorType::Number,
                precision: Some("10,2".to_string())
            }
        );

        let variants = vec![
            (ColumnType::BigInt, "big-int"),
            (ColumnType::Integer, "integer"),
            (ColumnType::SmallInt, "small-int"),
            (ColumnType::Boolean, "boolean"),
            (
                ColumnType::Decimal {
                    precision: Some(10),
                    scale: Some(2),
                },
                "decimal",
            ),
            (
                ColumnType::VarChar {
                    length: Some(64),
                },
                "var-char",
            ),
            (ColumnType::Text, "text"),
            (ColumnType::Date, "date"),
            (ColumnType::Time, "time"),
            (ColumnType::DateTime, "date-time"),
            (ColumnType::Json, "json"),
            (
                ColumnType::Factor {
                    factor_type: FactorType::Text,
                    precision: Some("ignored".to_string()),
                },
                "factor",
            ),
        ];
        for (value, kind) in variants {
            let encoded = serde_json::to_value(&value).unwrap();
            assert_eq!(encoded["kind"], json!(kind));
            let decoded: ColumnType = serde_json::from_value(encoded).unwrap();
            assert_eq!(decoded, value);
        }

        let mut decimal = serde_json::to_value(ColumnType::Decimal {
            precision: None,
            scale: None,
        })
        .unwrap();
        let object = decimal.as_object_mut().unwrap();
        object.remove("precision");
        object.remove("scale");
        assert_eq!(
            serde_json::from_value::<ColumnType>(decimal).unwrap(),
            ColumnType::Decimal {
                precision: None,
                scale: None
            }
        );

        let mut varchar = serde_json::to_value(ColumnType::VarChar { length: None }).unwrap();
        varchar.as_object_mut().unwrap().remove("length");
        assert_eq!(
            serde_json::from_value::<ColumnType>(varchar).unwrap(),
            ColumnType::VarChar { length: None }
        );

        let mut factor = serde_json::to_value(ColumnType::factor(FactorType::Number, None)).unwrap();
        factor.as_object_mut().unwrap().remove("precision");
        assert_eq!(
            serde_json::from_value::<ColumnType>(factor).unwrap(),
            ColumnType::Factor {
                factor_type: FactorType::Number,
                precision: None
            }
        );
    }

    #[test]
    fn column_spec_index_spec_and_table_spec_round_trip() {
        let column = ColumnSpec::new("name", ColumnType::Text);
        assert!(column.nullable);
        assert_eq!(column.default, None);
        let not_null = column.clone().not_null();
        assert!(!not_null.nullable);
        let with_default = not_null.clone().with_default(Value::Int(1));
        assert_eq!(with_default.default, Some(Value::Int(1)));
        let encoded = serde_json::to_value(&with_default).unwrap();
        assert_eq!(encoded["name"], json!("name"));
        assert_eq!(encoded["dataType"]["kind"], json!("text"));
        assert_eq!(
            serde_json::from_value::<ColumnSpec>(encoded).unwrap(),
            with_default
        );
        let mut minimal = serde_json::to_value(&column).unwrap();
        let object = minimal.as_object_mut().unwrap();
        object.remove("nullable");
        object.remove("default");
        let parsed: ColumnSpec = serde_json::from_value(minimal).unwrap();
        assert_eq!(
            parsed,
            ColumnSpec {
                name: "name".to_string(),
                data_type: ColumnType::Text,
                nullable: false,
                default: None
            }
        );

        let index = IndexSpec::new(Some("idx_name".to_string()), vec!["name".to_string()], true);
        assert_eq!(index.name.as_deref(), Some("idx_name"));
        assert!(index.unique);
        let mut index_value = serde_json::to_value(&index).unwrap();
        let object = index_value.as_object_mut().unwrap();
        object.remove("name");
        object.remove("unique");
        assert_eq!(
            serde_json::from_value::<IndexSpec>(index_value).unwrap(),
            IndexSpec {
                name: None,
                columns: vec!["name".to_string()],
                unique: false
            }
        );
        let round_trip: IndexSpec =
            serde_json::from_value(serde_json::to_value(&index).unwrap()).unwrap();
        assert_eq!(round_trip, index);

        let spec = table_spec()
            .primary_key(vec!["id".to_string()])
            .indexes(vec![index.clone()]);
        assert_eq!(spec.column("id").map(|column| column.nullable), Some(false));
        assert!(spec.column("missing").is_none());
        let encoded = serde_json::to_value(&spec).unwrap();
        assert_eq!(encoded["table"]["name"], json!("items"));
        assert_eq!(encoded["primaryKey"], json!(["id"]));
        let decoded: TableSpec = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, spec);

        let mut minimal = serde_json::to_value(TableSpec::new("items", Vec::new())).unwrap();
        let object = minimal.as_object_mut().unwrap();
        object.remove("primaryKey");
        object.remove("indexes");
        let parsed: TableSpec = serde_json::from_value(minimal).unwrap();
        assert!(parsed.primary_key.is_empty());
        assert!(parsed.indexes.is_empty());
        assert_eq!(parsed.table, TableRef::new("items"));
    }

    #[test]
    fn schema_deltas_and_changes_round_trip() {
        let add_column = SchemaDelta::AddColumn {
            column: ColumnSpec::new("note", ColumnType::Text),
        };
        let alter_column = SchemaDelta::AlterColumn {
            name: "note".to_string(),
            data_type: ColumnType::varchar(100),
            nullable: Some(true),
        };
        let alter_column_default = SchemaDelta::AlterColumn {
            name: "note".to_string(),
            data_type: ColumnType::Text,
            nullable: None,
        };
        let drop_column = SchemaDelta::DropColumn {
            name: "note".to_string(),
        };
        for (delta, kind) in [
            (add_column.clone(), "add-column"),
            (alter_column.clone(), "alter-column"),
            (drop_column.clone(), "drop-column"),
        ] {
            let encoded = serde_json::to_value(&delta).unwrap();
            assert_eq!(encoded["kind"], json!(kind));
            let decoded: SchemaDelta = serde_json::from_value(encoded).unwrap();
            assert_eq!(decoded, delta);
        }
        let mut alter_value = serde_json::to_value(&alter_column_default).unwrap();
        alter_value.as_object_mut().unwrap().remove("nullable");
        assert_eq!(
            serde_json::from_value::<SchemaDelta>(alter_value).unwrap(),
            alter_column_default
        );

        let spec = table_spec();
        let create_table = SchemaChange::create_table(spec.clone());
        let drop_table = SchemaChange::drop_table("items");
        assert_eq!(
            drop_table,
            SchemaChange::DropTable {
                table: TableRef::new("items")
            }
        );
        let changes = vec![
            (create_table, "create-table"),
            (
                SchemaChange::AlterTable {
                    table: TableRef::new("items"),
                    deltas: vec![add_column, alter_column, drop_column],
                },
                "alter-table",
            ),
            (drop_table, "drop-table"),
            (
                SchemaChange::CreateIndex {
                    table: TableRef::new("items"),
                    index: IndexSpec::new(Some("idx".to_string()), vec!["name".to_string()], true),
                },
                "create-index",
            ),
            (
                SchemaChange::DropIndex {
                    table: TableRef::new("items"),
                    name: "idx".to_string(),
                },
                "drop-index",
            ),
        ];
        for (change, kind) in changes {
            let encoded = serde_json::to_value(&change).unwrap();
            assert_eq!(encoded["kind"], json!(kind));
            let decoded: SchemaChange = serde_json::from_value(encoded).unwrap();
            assert_eq!(decoded, change);
        }
    }
}
