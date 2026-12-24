use serde::{Deserialize, Serialize};

use super::request::TableRef;
use crate::model::{FactorType, Value};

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
