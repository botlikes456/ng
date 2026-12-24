use chrono::NaiveDateTime;
use serde::de::{Deserializer, Visitor};
use serde::{Deserialize, Serialize};

use super::ids::{DataSourceId, TenantId};
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DataSourceType {
    Mysql,
    Oracle,
    Mongodb,
    Mssql,
    Postgresql,
    Snowflake,
    Oss,
    Dynamodb,
    S3,
    Adls,
    Dsql,
    #[serde(other)]
    Unknown,
}

impl DataSourceType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Mysql => "mysql",
            Self::Oracle => "oracle",
            Self::Mongodb => "mongodb",
            Self::Mssql => "mssql",
            Self::Postgresql => "postgresql",
            Self::Snowflake => "snowflake",
            Self::Oss => "oss",
            Self::Dynamodb => "dynamodb",
            Self::S3 => "s3",
            Self::Adls => "adls",
            Self::Dsql => "dsql",
            Self::Unknown => "unknown",
        }
    }
}

fn deserialize_optional_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    struct OptionalStringVisitor;

    impl<'de> Visitor<'de> for OptionalStringVisitor {
        type Value = Option<String>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a string, number, boolean, or null")
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
        where
            D2: Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
            Ok(Some(value.to_string()))
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
            Ok(Some(value))
        }

        fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
            Ok(Some(value.to_string()))
        }

        fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
            Ok(Some(value.to_string()))
        }

        fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
            Ok(Some(value.to_string()))
        }

        fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E> {
            Ok(Some(value.to_string()))
        }
    }

    deserializer.deserialize_any(OptionalStringVisitor)
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DataSourceParam {
    #[serde(default)]
    pub name: String,
    #[serde(default, deserialize_with = "deserialize_optional_string")]
    pub value: Option<String>,
}

fn default_version() -> i64 {
    1
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DataSource {
    #[serde(default)]
    pub data_source_id: DataSourceId,
    #[serde(default)]
    pub data_source_code: Option<String>,
    #[serde(rename = "dataSourceType", default)]
    pub data_source_type: Option<DataSourceType>,
    #[serde(default)]
    pub host: Option<String>,
    #[serde(default)]
    pub port: Option<String>,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub params: Vec<DataSourceParam>,
    #[serde(default)]
    pub tenant_id: TenantId,
    #[serde(default)]
    pub created_at: Option<NaiveDateTime>,
    #[serde(default)]
    pub created_by: Option<String>,
    #[serde(default)]
    pub last_modified_at: Option<NaiveDateTime>,
    #[serde(default)]
    pub last_modified_by: Option<String>,
    #[serde(default = "default_version")]
    pub version: i64,
}

impl Default for DataSource {
    fn default() -> Self {
        Self {
            data_source_id: DataSourceId::default(),
            data_source_code: None,
            data_source_type: None,
            host: None,
            port: None,
            username: None,
            password: None,
            name: None,
            url: None,
            params: Vec::new(),
            tenant_id: TenantId::default(),
            created_at: None,
            created_by: None,
            last_modified_at: None,
            last_modified_by: None,
            version: 1,
        }
    }
}

impl DataSource {
    pub fn param(&self, key: &str) -> Option<&str> {
        let key = key.trim().to_ascii_lowercase();
        self.params
            .iter()
            .find(|param| param.name.trim().to_ascii_lowercase() == key)
            .and_then(|param| param.value.as_deref())
    }
}
