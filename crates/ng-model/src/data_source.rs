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

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;
    use serde::de::Visitor;
    use serde::Deserializer;
    use serde_json::json;

    fn timestamp() -> NaiveDateTime {
        NaiveDate::from_ymd_opt(2026, 1, 2)
            .unwrap()
            .and_hms_opt(3, 4, 5)
            .unwrap()
    }

    #[test]
    fn data_source_type_round_trips_and_maps_unknown() {
        let variants = [
            (DataSourceType::Mysql, "mysql"),
            (DataSourceType::Oracle, "oracle"),
            (DataSourceType::Mongodb, "mongodb"),
            (DataSourceType::Mssql, "mssql"),
            (DataSourceType::Postgresql, "postgresql"),
            (DataSourceType::Snowflake, "snowflake"),
            (DataSourceType::Oss, "oss"),
            (DataSourceType::Dynamodb, "dynamodb"),
            (DataSourceType::S3, "s3"),
            (DataSourceType::Adls, "adls"),
            (DataSourceType::Dsql, "dsql"),
            (DataSourceType::Unknown, "unknown"),
        ];
        for (value, expected) in variants {
            assert_eq!(value.as_str(), expected);
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{expected}\""));
            let decoded: DataSourceType = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }
        let unknown: DataSourceType = serde_json::from_str("\"clickhouse\"").unwrap();
        assert_eq!(unknown, DataSourceType::Unknown);
    }

    enum CustomMode {
        None,
        SomeStr(&'static str),
    }

    struct CustomDeserializer(CustomMode);

    impl<'de> Deserializer<'de> for CustomDeserializer {
        type Error = serde::de::value::Error;

        fn deserialize_any<V>(self, visitor: V) -> Result<V::Value, Self::Error>
        where
            V: Visitor<'de>,
        {
            match self.0 {
                CustomMode::None => visitor.visit_none(),
                CustomMode::SomeStr(text) => {
                    let inner: serde::de::value::StrDeserializer<'de, Self::Error> =
                        serde::de::value::StrDeserializer::new(text);
                    visitor.visit_some(inner)
                }
            }
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct map struct enum identifier ignored_any
        }
    }

    #[test]
    fn data_source_param_deserializes_scalar_values_to_strings() {
        let string_param: DataSourceParam =
            serde_json::from_value(json!({"name": "p", "value": "v"})).unwrap();
        assert_eq!(string_param.name, "p");
        assert_eq!(string_param.value.as_deref(), Some("v"));
        let borrowed_param = serde_json::from_str::<DataSourceParam>(
            "{\"name\":\"p\",\"value\":\"from-str\"}",
        )
        .unwrap();
        assert_eq!(borrowed_param.value.as_deref(), Some("from-str"));

        let bool_param: DataSourceParam =
            serde_json::from_value(json!({"name": "p", "value": true})).unwrap();
        assert_eq!(bool_param.value.as_deref(), Some("true"));
        let int_param: DataSourceParam =
            serde_json::from_value(json!({"name": "p", "value": -7})).unwrap();
        assert_eq!(int_param.value.as_deref(), Some("-7"));
        let uint_param: DataSourceParam =
            serde_json::from_value(json!({"name": "p", "value": 7})).unwrap();
        assert_eq!(uint_param.value.as_deref(), Some("7"));
        let float_param: DataSourceParam =
            serde_json::from_value(json!({"name": "p", "value": 1.5})).unwrap();
        assert_eq!(float_param.value.as_deref(), Some("1.5"));
        let null_param: DataSourceParam =
            serde_json::from_value(json!({"name": "p", "value": null})).unwrap();
        assert_eq!(null_param.value, None);
        let missing_param: DataSourceParam =
            serde_json::from_value(json!({"name": "p"})).unwrap();
        assert_eq!(missing_param.value, None);
        let empty_param: DataSourceParam = serde_json::from_value(json!({})).unwrap();
        assert_eq!(empty_param.name, "");
        assert_eq!(empty_param.value, None);
        assert!(serde_json::from_value::<DataSourceParam>(json!({"name": "p", "value": [1]})).is_err());

        let none = deserialize_optional_string(CustomDeserializer(CustomMode::None)).unwrap();
        assert_eq!(none, None);
        let some =
            deserialize_optional_string(CustomDeserializer(CustomMode::SomeStr("inner"))).unwrap();
        assert_eq!(some.as_deref(), Some("inner"));
    }

    #[test]
    fn data_source_defaults_and_param_lookup() {
        let default_source = DataSource::default();
        assert_eq!(default_source.version, 1);
        assert_eq!(default_source.data_source_id, DataSourceId::default());
        assert!(default_source.params.is_empty());
        let parsed: DataSource = serde_json::from_str("{}").unwrap();
        assert_eq!(parsed, default_source);

        let source = DataSource {
            data_source_id: DataSourceId::new("ds-1"),
            data_source_code: Some("pg".to_string()),
            data_source_type: Some(DataSourceType::Postgresql),
            host: Some("localhost".to_string()),
            port: Some("5432".to_string()),
            username: Some("user".to_string()),
            password: Some("pass".to_string()),
            name: Some("main".to_string()),
            url: Some("postgres://localhost".to_string()),
            params: vec![
                DataSourceParam {
                    name: " Schema ".to_string(),
                    value: Some("public".to_string()),
                },
                DataSourceParam {
                    name: "flag".to_string(),
                    value: None,
                },
            ],
            tenant_id: TenantId::new("tenant-1"),
            created_at: Some(timestamp()),
            created_by: Some("creator".to_string()),
            last_modified_at: Some(timestamp()),
            last_modified_by: Some("modifier".to_string()),
            version: 3,
        };
        assert_eq!(source.param("schema"), Some("public"));
        assert_eq!(source.param(" SCHEMA "), Some("public"));
        assert_eq!(source.param("flag"), None);
        assert_eq!(source.param("missing"), None);

        let encoded = serde_json::to_value(&source).unwrap();
        assert_eq!(encoded["dataSourceId"], json!("ds-1"));
        assert_eq!(encoded["dataSourceCode"], json!("pg"));
        assert_eq!(encoded["dataSourceType"], json!("postgresql"));
        assert_eq!(encoded["tenantId"], json!("tenant-1"));
        assert_eq!(encoded["version"], json!(3));
        let decoded: DataSource = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, source);
    }
}
