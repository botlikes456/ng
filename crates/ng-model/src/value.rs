use std::collections::HashMap;
use std::fmt::{Display, Formatter};
use std::str::FromStr;

use bigdecimal::BigDecimal;
use bigdecimal::num_traits::ToPrimitive;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use indexmap::IndexMap;
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value as JsonValue;

pub type Row = IndexMap<String, Value>;

/// Backend-neutral runtime value.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Decimal(BigDecimal),
    String(String),
    Date(NaiveDate),
    Time(NaiveTime),
    DateTime(NaiveDateTime),
    Object(IndexMap<String, Value>),
    Array(Vec<Value>),
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            Self::Decimal(value) if value.is_integer() => value.to_i64(),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int(value) => Some(*value as f64),
            Self::Decimal(value) => value.to_f64(),
            Self::String(value) => value.parse::<f64>().ok(),
            _ => None,
        }
    }

    pub fn as_decimal(&self) -> Option<BigDecimal> {
        match self {
            Self::Int(value) => Some(BigDecimal::from(*value)),
            Self::Decimal(value) => Some(value.clone()),
            Self::String(value) => BigDecimal::from_str(value.trim()).ok(),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_object(&self) -> Option<&IndexMap<String, Value>> {
        match self {
            Self::Object(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_object_mut(&mut self) -> Option<&mut IndexMap<String, Value>> {
        match self {
            Self::Object(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Self::Array(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_array_mut(&mut self) -> Option<&mut Vec<Value>> {
        match self {
            Self::Array(value) => Some(value),
            _ => None,
        }
    }

    pub fn into_json(self) -> JsonValue {
        serde_json::to_value(self).unwrap_or(JsonValue::Null)
    }

    pub fn from_json(value: JsonValue) -> Self {
        match value {
            JsonValue::Null => Self::Null,
            JsonValue::Bool(value) => Self::Bool(value),
            JsonValue::Number(value) => {
                if let Some(int) = value.as_i64() {
                    Self::Int(int)
                } else if let Some(uint) = value.as_u64() {
                    Self::Decimal(BigDecimal::from_str(&uint.to_string()).unwrap_or_default())
                } else {
                    value.as_f64().map_or(Self::Null, Self::from_f64)
                }
            }
            JsonValue::String(value) => Self::String(value),
            JsonValue::Array(values) => {
                Self::Array(values.into_iter().map(Self::from_json).collect())
            }
            JsonValue::Object(values) => Self::Object(
                values
                    .into_iter()
                    .map(|(key, value)| (key, Self::from_json(value)))
                    .collect(),
            ),
        }
    }

    fn from_f64(value: f64) -> Self {
        BigDecimal::from_str(&value.to_string())
            .map(Self::Decimal)
            .unwrap_or_else(|_| Self::String(value.to_string()))
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool(_) => "boolean",
            Self::Int(_) => "integer",
            Self::Decimal(_) => "decimal",
            Self::String(_) => "string",
            Self::Date(_) => "date",
            Self::Time(_) => "time",
            Self::DateTime(_) => "datetime",
            Self::Object(_) => "object",
            Self::Array(_) => "array",
        }
    }
}

impl Display for Value {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Null => f.write_str("null"),
            Self::Bool(value) => write!(f, "{value}"),
            Self::Int(value) => write!(f, "{value}"),
            Self::Decimal(value) => write!(f, "{value}"),
            Self::String(value) => f.write_str(value),
            Self::Date(value) => write!(f, "{value}"),
            Self::Time(value) => write!(f, "{value}"),
            Self::DateTime(value) => write!(f, "{value}"),
            Self::Object(value) => {
                let json: JsonValue = serde_json::to_value(value).unwrap_or(JsonValue::Null);
                write!(f, "{json}")
            }
            Self::Array(value) => {
                let json: JsonValue = serde_json::to_value(value).unwrap_or(JsonValue::Null);
                write!(f, "{json}")
            }
        }
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Self::Int(value)
    }
}

impl From<i32> for Value {
    fn from(value: i32) -> Self {
        Self::Int(value as i64)
    }
}

impl From<u32> for Value {
    fn from(value: u32) -> Self {
        Self::Int(value as i64)
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Self::String(value.to_string())
    }
}

impl From<BigDecimal> for Value {
    fn from(value: BigDecimal) -> Self {
        Self::Decimal(value)
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::String(value.to_string())
    }
}

impl From<NaiveDate> for Value {
    fn from(value: NaiveDate) -> Self {
        Self::Date(value)
    }
}

impl From<NaiveTime> for Value {
    fn from(value: NaiveTime) -> Self {
        Self::Time(value)
    }
}

impl From<NaiveDateTime> for Value {
    fn from(value: NaiveDateTime) -> Self {
        Self::DateTime(value)
    }
}

impl From<JsonValue> for Value {
    fn from(value: JsonValue) -> Self {
        Self::from_json(value)
    }
}

impl From<IndexMap<String, Value>> for Value {
    fn from(value: IndexMap<String, Value>) -> Self {
        Self::Object(value)
    }
}

impl From<Vec<Value>> for Value {
    fn from(value: Vec<Value>) -> Self {
        Self::Array(value)
    }
}

const JSON_SAFE_DECIMAL_LIMIT: i64 = 999_999_999_999_999;

impl Serialize for Value {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::Null => serializer.serialize_unit(),
            Self::Bool(value) => serializer.serialize_bool(*value),
            Self::Int(value) => serializer.serialize_i64(*value),
            Self::Decimal(value) => {
                if value.is_integer()
                    && let Some(integer) = value.to_i64()
                {
                    if integer.abs() <= JSON_SAFE_DECIMAL_LIMIT {
                        return serializer.serialize_i64(integer);
                    }
                    return serializer.serialize_str(&integer.to_string());
                }
                let float = value.to_f64().unwrap_or(f64::NAN);
                if float.abs() <= JSON_SAFE_DECIMAL_LIMIT as f64 {
                    return serializer.serialize_f64(float);
                }
                serializer.serialize_str(&value.to_string())
            }
            Self::String(value) => serializer.serialize_str(value),
            Self::Date(value) => serializer.serialize_str(&value.format("%Y-%m-%d").to_string()),
            Self::Time(value) => serializer.serialize_str(&value.format("%H:%M:%S%.f").to_string()),
            Self::DateTime(value) => {
                serializer.serialize_str(&value.format("%Y-%m-%dT%H:%M:%S%.f").to_string())
            }
            Self::Object(value) => value.serialize(serializer),
            Self::Array(value) => value.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ValueVisitor;

        impl<'de> Visitor<'de> for ValueVisitor {
            type Value = Value;

            fn expecting(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON value")
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(Value::Null)
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(Value::Null)
            }

            fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
            where
                D: Deserializer<'de>,
            {
                Deserialize::deserialize(deserializer)
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
                Ok(Value::Bool(value))
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(Value::Int(value))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                if value <= i64::MAX as u64 {
                    Ok(Value::Int(value as i64))
                } else {
                    Ok(Value::Decimal(
                        BigDecimal::from_str(&value.to_string()).unwrap_or_default(),
                    ))
                }
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E> {
                Ok(Value::from_f64(value))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(Value::String(value.to_string()))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
                Ok(Value::String(value))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut values = Vec::new();
                while let Some(value) = seq.next_element::<Value>()? {
                    values.push(value);
                }
                Ok(Value::Array(values))
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut object = IndexMap::new();
                while let Some((key, value)) = map.next_entry::<String, Value>()? {
                    object.insert(key, value);
                }
                Ok(Value::Object(object))
            }
        }

        deserializer.deserialize_any(ValueVisitor)
    }
}

pub fn row_from_pairs<I, K>(pairs: I) -> Row
where
    I: IntoIterator<Item = (K, Value)>,
    K: Into<String>,
{
    pairs
        .into_iter()
        .map(|(key, value)| (key.into(), value))
        .collect()
}

pub fn row_to_json(row: &Row) -> JsonValue {
    let mut object = serde_json::Map::new();
    for (key, value) in row {
        object.insert(key.clone(), value.clone().into_json());
    }
    JsonValue::Object(object)
}

pub fn row_from_json(value: &JsonValue) -> Option<Row> {
    value.as_object().map(|object| {
        object
            .iter()
            .map(|(key, value)| (key.clone(), Value::from_json(value.clone())))
            .collect::<Row>()
    })
}

pub fn row_to_string_map(row: &Row) -> HashMap<String, String> {
    row.iter()
        .map(|(key, value)| (key.clone(), value.to_string()))
        .collect()
}

/// Page result shared by storage and data services.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Page<T> {
    #[serde(default)]
    pub data: Vec<T>,
    #[serde(default = "default_page_number")]
    pub page_number: u64,
    #[serde(default = "default_page_size")]
    pub page_size: u64,
    #[serde(default)]
    pub item_count: u64,
    #[serde(default)]
    pub page_count: u64,
}

fn default_page_number() -> u64 {
    1
}

fn default_page_size() -> u64 {
    10
}

impl<T> Default for Page<T> {
    fn default() -> Self {
        Self {
            data: Vec::new(),
            page_number: 1,
            page_size: 10,
            item_count: 0,
            page_count: 0,
        }
    }
}

impl<T> Page<T> {
    pub fn empty(page_size: u64) -> Self {
        Self {
            data: Vec::new(),
            page_number: 1,
            page_size,
            item_count: 0,
            page_count: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bigdecimal::BigDecimal;
    use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
    use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};
    use serde::{Deserialize, Deserializer};
    use serde_json::json;
    use std::collections::HashMap;
    use std::str::FromStr;

    fn decimal(text: &str) -> BigDecimal {
        BigDecimal::from_str(text).unwrap()
    }

    fn sample_object() -> IndexMap<String, Value> {
        let mut object = IndexMap::new();
        object.insert("name".to_string(), Value::String("alice".to_string()));
        object.insert("age".to_string(), Value::Int(30));
        object
    }

    fn date() -> NaiveDate {
        NaiveDate::from_ymd_opt(2024, 3, 5).unwrap()
    }

    fn time() -> NaiveTime {
        NaiveTime::from_hms_opt(14, 7, 9).unwrap()
    }

    fn date_time() -> NaiveDateTime {
        date().and_time(time())
    }

    #[test]
    fn value_accessors_cover_every_variant() {
        let null = Value::Null;
        assert!(null.is_null());
        assert_eq!(null.as_bool(), None);
        assert_eq!(null.as_i64(), None);
        assert_eq!(null.as_f64(), None);
        assert_eq!(null.as_decimal(), None);
        assert_eq!(null.as_str(), None);
        assert!(null.as_object().is_none());
        assert!(null.as_array().is_none());

        assert_eq!(Value::Bool(true).as_bool(), Some(true));
        assert_eq!(Value::Bool(true).as_i64(), None);
        assert_eq!(Value::Bool(true).as_f64(), None);
        assert_eq!(Value::Bool(true).as_decimal(), None);

        let int = Value::Int(12);
        assert!(!int.is_null());
        assert_eq!(int.as_i64(), Some(12));
        assert_eq!(int.as_f64(), Some(12.0));
        assert_eq!(int.as_decimal(), Some(decimal("12")));
        assert_eq!(int.as_str(), None);

        let integral_decimal = Value::Decimal(decimal("12"));
        assert_eq!(integral_decimal.as_i64(), Some(12));
        assert_eq!(integral_decimal.as_f64(), Some(12.0));
        assert_eq!(integral_decimal.as_decimal(), Some(decimal("12")));

        let fractional_decimal = Value::Decimal(decimal("12.5"));
        assert_eq!(fractional_decimal.as_i64(), None);
        assert_eq!(fractional_decimal.as_f64(), Some(12.5));
        assert_eq!(fractional_decimal.as_decimal(), Some(decimal("12.5")));

        let numeric_string = Value::String("12.5".to_string());
        assert_eq!(numeric_string.as_f64(), Some(12.5));
        assert_eq!(numeric_string.as_decimal(), Some(decimal("12.5")));
        assert_eq!(numeric_string.as_str(), Some("12.5"));
        let padded_string = Value::String(" 12.5 ".to_string());
        assert_eq!(padded_string.as_f64(), None);
        assert_eq!(padded_string.as_decimal(), Some(decimal("12.5")));

        let bad_string = Value::String("not-a-number".to_string());
        assert_eq!(bad_string.as_f64(), None);
        assert_eq!(bad_string.as_decimal(), None);

        let mut object = sample_object();
        assert_eq!(Value::Object(object.clone()).as_object(), Some(&object));
        assert_eq!(
            Value::Object(object.clone()).as_object_mut(),
            Some(&mut object)
        );
        assert!(Value::Null.as_object_mut().is_none());

        let mut array = vec![Value::Int(1), Value::String("x".to_string())];
        assert_eq!(Value::Array(array.clone()).as_array(), Some(array.as_slice()));
        assert_eq!(Value::Array(array.clone()).as_array_mut(), Some(&mut array));
        assert!(Value::Null.as_array_mut().is_none());

        let values = vec![
            (Value::Null, "null"),
            (Value::Bool(false), "boolean"),
            (Value::Int(1), "integer"),
            (Value::Decimal(decimal("1")), "decimal"),
            (Value::String(String::new()), "string"),
            (Value::Date(date()), "date"),
            (Value::Time(time()), "time"),
            (Value::DateTime(date_time()), "datetime"),
            (Value::Object(sample_object()), "object"),
            (Value::Array(Vec::new()), "array"),
        ];
        for (value, expected) in values {
            assert_eq!(value.type_name(), expected);
        }
    }

    #[test]
    fn value_from_impls_convert_expected_variants() {
        assert_eq!(Value::from(true), Value::Bool(true));
        assert_eq!(Value::from(7i64), Value::Int(7));
        assert_eq!(Value::from(7i32), Value::Int(7));
        assert_eq!(Value::from(7u32), Value::Int(7));
        assert_eq!(Value::from(1.5f64), Value::String("1.5".to_string()));
        assert_eq!(Value::from(decimal("1.25")), Value::Decimal(decimal("1.25")));
        assert_eq!(
            Value::from("text".to_string()),
            Value::String("text".to_string())
        );
        assert_eq!(Value::from("text"), Value::String("text".to_string()));
        assert_eq!(Value::from(date()), Value::Date(date()));
        assert_eq!(Value::from(time()), Value::Time(time()));
        assert_eq!(Value::from(date_time()), Value::DateTime(date_time()));
        assert_eq!(Value::from(JsonValue::from(3)), Value::Int(3));
        assert_eq!(Value::from(sample_object()), Value::Object(sample_object()));
        assert_eq!(
            Value::from(vec![Value::Int(1)]),
            Value::Array(vec![Value::Int(1)])
        );
    }

    #[test]
    fn value_json_conversion_handles_all_json_shapes() {
        assert_eq!(Value::from_json(JsonValue::Null), Value::Null);
        assert_eq!(Value::from_json(JsonValue::Bool(true)), Value::Bool(true));
        assert_eq!(Value::from_json(json!(-5)), Value::Int(-5));
        assert_eq!(Value::from_json(json!(5)), Value::Int(5));
        assert_eq!(
            Value::from_json(JsonValue::from(u64::MAX)),
            Value::Decimal(decimal(&u64::MAX.to_string()))
        );
        assert_eq!(
            Value::from_json(json!(1.5)),
            Value::Decimal(decimal("1.5"))
        );
        assert_eq!(
            Value::from_json(json!("hello")),
            Value::String("hello".to_string())
        );
        assert_eq!(
            Value::from_json(json!([1, "a", null])),
            Value::Array(vec![
                Value::Int(1),
                Value::String("a".to_string()),
                Value::Null
            ])
        );
        let object = Value::from_json(json!({"name": "alice", "age": 30}));
        let object_map = object.as_object().unwrap();
        assert_eq!(object_map.get("name"), Some(&Value::String("alice".to_string())));
        assert_eq!(object_map.get("age"), Some(&Value::Int(30)));

        assert_eq!(Value::Int(5).into_json(), json!(5));
        assert_eq!(Value::Bool(true).into_json(), json!(true));
        assert_eq!(Value::Null.into_json(), JsonValue::Null);
        assert_eq!(
            Value::Decimal(decimal("12")).into_json(),
            json!(12)
        );
        assert_eq!(
            Value::Decimal(decimal("1.5")).into_json(),
            json!(1.5)
        );
        assert_eq!(
            Value::Decimal(decimal("1000000000000000")).into_json(),
            json!("1000000000000000")
        );
        assert_eq!(
            Value::Decimal(decimal("1000000000000000.5")).into_json(),
            json!("1000000000000000.5")
        );
        assert_eq!(
            Value::String("s".to_string()).into_json(),
            json!("s")
        );
        assert_eq!(Value::Date(date()).into_json(), json!("2024-03-05"));
        assert_eq!(Value::Time(time()).into_json(), json!("14:07:09"));
        assert_eq!(
            Value::DateTime(date_time()).into_json(),
            json!("2024-03-05T14:07:09")
        );
        assert_eq!(
            Value::Array(vec![Value::Int(1)]).into_json(),
            json!([1])
        );
        assert_eq!(
            Value::Object(sample_object()).into_json(),
            json!({"name": "alice", "age": 30})
        );
    }

    #[test]
    fn value_display_formats_all_variants() {
        assert_eq!(Value::Null.to_string(), "null");
        assert_eq!(Value::Bool(false).to_string(), "false");
        assert_eq!(Value::Int(-3).to_string(), "-3");
        assert_eq!(Value::Decimal(decimal("12")).to_string(), "12");
        assert_eq!(Value::String("hello".to_string()).to_string(), "hello");
        assert_eq!(Value::Date(date()).to_string(), "2024-03-05");
        assert_eq!(Value::Time(time()).to_string(), "14:07:09");
        assert_eq!(Value::DateTime(date_time()).to_string(), "2024-03-05 14:07:09");
        let object_text = Value::Object(sample_object()).to_string();
        assert_eq!(
            serde_json::from_str::<JsonValue>(&object_text).unwrap(),
            json!({"name": "alice", "age": 30})
        );
        assert_eq!(
            Value::Array(vec![Value::Int(1), Value::String("a".to_string())]).to_string(),
            "[1,\"a\"]"
        );
    }

    #[test]
    fn value_serialize_covers_decimal_boundaries_and_temporals() {
        assert_eq!(serde_json::to_string(&Value::Null).unwrap(), "null");
        assert_eq!(serde_json::to_string(&Value::Bool(true)).unwrap(), "true");
        assert_eq!(serde_json::to_string(&Value::Int(-2)).unwrap(), "-2");
        assert_eq!(serde_json::to_string(&Value::String("s".to_string())).unwrap(), "\"s\"");
        assert_eq!(serde_json::to_string(&Value::Date(date())).unwrap(), "\"2024-03-05\"");
        assert_eq!(serde_json::to_string(&Value::Time(time())).unwrap(), "\"14:07:09\"");
        assert_eq!(
            serde_json::to_string(&Value::DateTime(date_time())).unwrap(),
            "\"2024-03-05T14:07:09\""
        );
        assert_eq!(
            serde_json::to_string(&Value::Decimal(decimal("42"))).unwrap(),
            "42"
        );
        assert_eq!(
            serde_json::to_string(&Value::Decimal(decimal("1.0"))).unwrap(),
            "1"
        );
        assert_eq!(
            serde_json::to_string(&Value::Decimal(decimal("1000000000000000"))).unwrap(),
            "\"1000000000000000\""
        );
        assert_eq!(
            serde_json::to_string(&Value::Decimal(decimal("100000000000000000000"))).unwrap(),
            "\"100000000000000000000\""
        );
        assert_eq!(
            serde_json::to_string(&Value::Decimal(decimal("1.5"))).unwrap(),
            "1.5"
        );
        assert_eq!(
            serde_json::to_string(&Value::Decimal(decimal("1000000000000000.5"))).unwrap(),
            "\"1000000000000000.5\""
        );
        let object_json: JsonValue =
            serde_json::from_str(&serde_json::to_string(&Value::Object(sample_object())).unwrap())
                .unwrap();
        assert_eq!(object_json, json!({"name": "alice", "age": 30}));
        assert_eq!(
            serde_json::to_string(&Value::Array(vec![Value::Int(1)])).unwrap(),
            "[1]"
        );
    }

    enum CustomMode {
        None,
        SomeStr(&'static str),
        Float(f64),
        Bytes,
        SeqSuccess,
        SeqError,
        MapSuccess,
        MapError,
    }

    struct TestSeqAccess {
        yielded: bool,
        error: bool,
    }

    impl<'de> SeqAccess<'de> for TestSeqAccess {
        type Error = serde::de::value::Error;

        fn next_element_seed<T>(&mut self, seed: T) -> Result<Option<T::Value>, Self::Error>
        where
            T: DeserializeSeed<'de>,
        {
            if !self.yielded {
                self.yielded = true;
                let element = seed
                    .deserialize(serde::de::value::U64Deserializer::<Self::Error>::new(1))
                    .unwrap();
                Ok(Some(element))
            } else if self.error {
                Err(<Self::Error as serde::de::Error>::custom("seq failure"))
            } else {
                Ok(None)
            }
        }
    }

    struct TestMapAccess {
        step: u8,
        error: bool,
    }

    impl<'de> MapAccess<'de> for TestMapAccess {
        type Error = serde::de::value::Error;

        fn next_key_seed<K>(&mut self, seed: K) -> Result<Option<K::Value>, Self::Error>
        where
            K: DeserializeSeed<'de>,
        {
            let key = if self.step == 0 {
                self.step = 1;
                Some("key")
            } else if self.error && self.step == 1 {
                self.step = 2;
                Some("bad")
            } else {
                None
            };
            match key {
                Some(text) => seed
                    .deserialize(serde::de::value::StrDeserializer::<Self::Error>::new(text))
                    .map(Some),
                None => Ok(None),
            }
        }

        fn next_value_seed<V>(&mut self, seed: V) -> Result<V::Value, Self::Error>
        where
            V: DeserializeSeed<'de>,
        {
            if self.step == 1 {
                seed.deserialize(serde::de::value::U64Deserializer::<Self::Error>::new(1))
            } else {
                Err(<Self::Error as serde::de::Error>::custom("map failure"))
            }
        }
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
                CustomMode::Float(value) => visitor.visit_f64(value),
                CustomMode::Bytes => visitor.visit_bytes(b"bytes"),
                CustomMode::SeqSuccess => visitor.visit_seq(TestSeqAccess {
                    yielded: false,
                    error: false,
                }),
                CustomMode::SeqError => visitor.visit_seq(TestSeqAccess {
                    yielded: false,
                    error: true,
                }),
                CustomMode::MapSuccess => visitor.visit_map(TestMapAccess {
                    step: 0,
                    error: false,
                }),
                CustomMode::MapError => visitor.visit_map(TestMapAccess {
                    step: 0,
                    error: true,
                }),
            }
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct map struct enum identifier ignored_any
        }
    }

    #[test]
    fn value_deserialize_covers_visitor_methods() {
        assert_eq!(serde_json::from_str::<Value>("null").unwrap(), Value::Null);
        assert_eq!(serde_json::from_str::<Value>("true").unwrap(), Value::Bool(true));
        assert_eq!(serde_json::from_str::<Value>("-7").unwrap(), Value::Int(-7));
        assert_eq!(serde_json::from_str::<Value>("7").unwrap(), Value::Int(7));
        assert_eq!(
            serde_json::from_str::<Value>("18446744073709551615").unwrap(),
            Value::Decimal(decimal(&u64::MAX.to_string()))
        );
        assert_eq!(
            serde_json::from_str::<Value>("1.5").unwrap(),
            Value::Decimal(decimal("1.5"))
        );
        assert_eq!(
            serde_json::from_str::<Value>("\"text\"").unwrap(),
            Value::String("text".to_string())
        );
        assert_eq!(
            serde_json::from_str::<Value>("[1,\"a\"]").unwrap(),
            Value::Array(vec![Value::Int(1), Value::String("a".to_string())])
        );
        let object = serde_json::from_str::<Value>("{\"name\":\"alice\",\"age\":30}").unwrap();
        assert_eq!(object.as_object().unwrap().get("age"), Some(&Value::Int(30)));
        let owned = serde_json::from_value::<Value>(JsonValue::String("owned".to_string())).unwrap();
        assert_eq!(owned, Value::String("owned".to_string()));

        let none = Value::deserialize(CustomDeserializer(CustomMode::None)).unwrap();
        assert_eq!(none, Value::Null);
        let some = Value::deserialize(CustomDeserializer(CustomMode::SomeStr("inner"))).unwrap();
        assert_eq!(some, Value::String("inner".to_string()));
        let nan = Value::deserialize(CustomDeserializer(CustomMode::Float(f64::NAN))).unwrap();
        assert_eq!(nan, Value::String("NaN".to_string()));
        assert!(Value::deserialize(CustomDeserializer(CustomMode::Bytes)).is_err());
        assert!(Value::deserialize(CustomDeserializer(CustomMode::SeqError)).is_err());
        assert!(Value::deserialize(CustomDeserializer(CustomMode::MapError)).is_err());
        assert_eq!(
            Value::deserialize(CustomDeserializer(CustomMode::SeqSuccess)).unwrap(),
            Value::Array(vec![Value::Int(1)])
        );
        let mapped = Value::deserialize(CustomDeserializer(CustomMode::MapSuccess)).unwrap();
        assert_eq!(
            mapped.as_object().unwrap().get("key"),
            Some(&Value::Int(1))
        );
        assert!(serde_json::from_str::<Value>("[1,").is_err());
        assert!(serde_json::from_str::<Value>("{\"a\":").is_err());
    }

    #[test]
    fn row_helpers_and_page_defaults_work() {
        let row = row_from_pairs([("a", Value::Int(1)), ("b", Value::String("x".to_string()))]);
        assert_eq!(row.get("a"), Some(&Value::Int(1)));
        assert_eq!(row.get("b"), Some(&Value::String("x".to_string())));

        let pairs = vec![("c".to_string(), Value::Bool(true))];
        let owned_row = row_from_pairs(pairs);
        assert_eq!(owned_row.get("c"), Some(&Value::Bool(true)));

        let json_value = row_to_json(&row);
        assert_eq!(json_value, json!({"a": 1, "b": "x"}));

        let parsed = row_from_json(&json_value).unwrap();
        assert_eq!(parsed.get("a"), Some(&Value::Int(1)));
        assert!(row_from_json(&json!([1, 2])).is_none());

        let string_map = row_to_string_map(&row);
        let mut expected = HashMap::new();
        expected.insert("a".to_string(), "1".to_string());
        expected.insert("b".to_string(), "x".to_string());
        assert_eq!(string_map, expected);

        let default_page: Page<Value> = Page::default();
        assert_eq!(default_page.data.len(), 0);
        assert_eq!(default_page.page_number, 1);
        assert_eq!(default_page.page_size, 10);
        assert_eq!(default_page.item_count, 0);
        assert_eq!(default_page.page_count, 0);

        let empty_page: Page<Value> = Page::empty(25);
        assert_eq!(empty_page.data.len(), 0);
        assert_eq!(empty_page.page_number, 1);
        assert_eq!(empty_page.page_size, 25);
        assert_eq!(empty_page.item_count, 0);
        assert_eq!(empty_page.page_count, 0);

        let minimal: Page<i32> = serde_json::from_str("{}").unwrap();
        assert_eq!(minimal, Page::default());
        let page: Page<i32> = serde_json::from_str(
            "{\"data\":[1,2],\"pageNumber\":2,\"pageSize\":5,\"itemCount\":9,\"pageCount\":2}",
        )
        .unwrap();
        assert_eq!(page.data, vec![1, 2]);
        assert_eq!(page.page_number, 2);
        assert_eq!(page.page_size, 5);
        assert_eq!(page.item_count, 9);
        assert_eq!(page.page_count, 2);
        let serialized = serde_json::to_value(&page).unwrap();
        assert_eq!(serialized["pageNumber"], json!(2));
        assert_eq!(serialized["pageSize"], json!(5));
        assert_eq!(serialized["itemCount"], json!(9));
        assert_eq!(serialized["pageCount"], json!(2));
        let round_tripped: Page<i32> = serde_json::from_value(serialized).unwrap();
        assert_eq!(round_tripped, page);
    }
}
