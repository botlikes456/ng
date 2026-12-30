use std::str::FromStr;

use bigdecimal::BigDecimal;
use mongodb::bson::{Bson, Document};
use chrono::DateTime as ChronoDateTime;
use indexmap::IndexMap;
use mongodb::bson::DateTime;
use ng_model::{Row, Value};
use ng_storage::StorageError;

fn decimal_from_text(text: &str) -> Value {
    let text = text.trim();
    let text = text.strip_suffix('.').unwrap_or(text);
    BigDecimal::from_str(text)
        .map(Value::Decimal)
        .unwrap_or_else(|_| Value::String(text.to_string()))
}

/// Converts a neutral value into its BSON representation.
pub(crate) fn value_to_bson(value: &Value) -> Result<Bson, StorageError> {
    Ok(match value {
        Value::Null => Bson::Null,
        Value::Bool(value) => Bson::Boolean(*value),
        Value::Int(value) => Bson::Int64(*value),
        Value::Decimal(value) => {
            let parsed = value
                .to_string()
                .parse::<mongodb::bson::Decimal128>()
                .map_err(|error| StorageError::TypeConversion {
                    column: None,
                    message: format!("decimal[{value}] cannot be stored as BSON Decimal128: {error}"),
                })?;
            Bson::Decimal128(parsed)
        }
        Value::String(value) => Bson::String(value.clone()),
        Value::Date(value) => {
            let millis = value
                .and_hms_opt(0, 0, 0)
                .map(|datetime| datetime.and_utc().timestamp_millis())
                .ok_or_else(|| StorageError::TypeConversion {
                    column: None,
                    message: format!("date[{value}] cannot be converted to BSON datetime"),
                })?;
            Bson::DateTime(DateTime::from_millis(millis))
        }
        Value::DateTime(value) => {
            Bson::DateTime(DateTime::from_millis(value.and_utc().timestamp_millis()))
        }
        Value::Time(value) => Bson::String(value.format("%H:%M:%S%.f").to_string()),
        Value::Object(value) => Bson::Document(object_to_document(value)?),
        Value::Array(value) => Bson::Array(
            value
                .iter()
                .map(value_to_bson)
                .collect::<Result<Vec<_>, StorageError>>()?,
        ),
    })
}

fn object_to_document(object: &IndexMap<String, Value>) -> Result<Document, StorageError> {
    let mut document = Document::new();
    for (key, value) in object {
        document.insert(key.clone(), value_to_bson(value)?);
    }
    Ok(document)
}

/// Converts a BSON value into a neutral value.
pub(crate) fn bson_to_value(value: &Bson) -> Result<Value, StorageError> {
    Ok(match value {
        Bson::Double(value) => decimal_from_text(&value.to_string()),
        Bson::String(value) => Value::String(value.clone()),
        Bson::Document(value) => Value::Object(document_to_object(value)?),
        Bson::Array(values) => Value::Array(
            values
                .iter()
                .map(bson_to_value)
                .collect::<Result<Vec<_>, StorageError>>()?,
        ),
        Bson::Binary(value) => Value::String(String::from_utf8_lossy(&value.bytes).into_owned()),
        Bson::ObjectId(value) => Value::String(value.to_hex()),
        Bson::Boolean(value) => Value::Bool(*value),
        Bson::DateTime(value) => {
            let chrono = ChronoDateTime::from_timestamp_millis(value.timestamp_millis())
                .ok_or_else(|| StorageError::TypeConversion {
                    column: None,
                    message: format!(
                        "bson datetime[{}] is outside the supported range",
                        value.timestamp_millis()
                    ),
                })?;
            Value::DateTime(chrono.naive_utc())
        }
        Bson::Null | Bson::Undefined => Value::Null,
        Bson::Decimal128(value) => decimal_from_text(&value.to_string()),
        Bson::Int32(value) => Value::Int(i64::from(*value)),
        Bson::Int64(value) => Value::Int(*value),
        Bson::Timestamp(value) => Value::String(value.to_string()),
        Bson::RegularExpression(value) => {
            Value::String(format!("/{}/{}", value.pattern, value.options))
        }
        Bson::JavaScriptCode(value) => Value::String(value.clone()),
        Bson::JavaScriptCodeWithScope(value) => Value::String(value.code.clone()),
        Bson::Symbol(value) => Value::String(value.clone()),
        Bson::DbPointer(_) => Value::String("dbpointer".to_string()),
        Bson::MaxKey => Value::String("maxkey".to_string()),
        Bson::MinKey => Value::String("minkey".to_string()),
    })
}

fn document_to_object(document: &Document) -> Result<IndexMap<String, Value>, StorageError> {
    let mut object = IndexMap::new();
    for (key, value) in document {
        object.insert(key.clone(), bson_to_value(value)?);
    }
    Ok(object)
}

/// Converts a neutral row to a BSON document, preserving field order.
pub(crate) fn row_to_document(row: &Row) -> Result<Document, StorageError> {
    object_to_document(row)
}

/// Converts a BSON document to a neutral row, stripping MongoDB's internal `_id`.
pub(crate) fn document_to_row(document: &Document) -> Result<Row, StorageError> {
    let mut row = Row::new();
    for (key, value) in document {
        if key == "_id" {
            continue;
        }
        row.insert(key.clone(), bson_to_value(value)?);
    }
    Ok(row)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    #[test]
    fn value_round_trips_through_bson() {
        let mut object = IndexMap::new();
        object.insert("nested".to_string(), Value::Int(1));
        let values = vec![
            Value::Null,
            Value::Bool(true),
            Value::Int(42),
            Value::Decimal(BigDecimal::from_str("12.34").unwrap()),
            Value::String("text".to_string()),
            Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()),
            Value::DateTime(
                NaiveDate::from_ymd_opt(2024, 1, 2)
                    .unwrap()
                    .and_hms_milli_opt(3, 4, 5, 600)
                    .unwrap(),
            ),
            Value::Time(chrono::NaiveTime::from_hms_opt(3, 4, 5).unwrap()),
            Value::Object(object),
            Value::Array(vec![Value::Int(1), Value::String("a".to_string())]),
        ];
        for value in values {
            let bson = value_to_bson(&value).unwrap();
            let round_trip = bson_to_value(&bson).unwrap();
            match (&value, &round_trip) {
                (Value::Date(input), Value::DateTime(output)) => {
                    assert_eq!(input.and_hms_opt(0, 0, 0).unwrap(), *output);
                }
                (Value::Time(input), Value::String(output)) => {
                    assert_eq!(input.format("%H:%M:%S%.f").to_string(), *output);
                }
                _ => assert_eq!(round_trip, value, "value={value:?}"),
            }
        }
    }

    #[test]
    fn row_document_round_trip_strips_internal_id() {
        let mut row = Row::new();
        row.insert("id_".to_string(), Value::Int(7));
        row.insert("name".to_string(), Value::String("alice".to_string()));
        let mut document = row_to_document(&row).unwrap();
        assert_eq!(document.get("name"), Some(&Bson::String("alice".to_string())));
        document.insert("_id", Bson::Int32(99));
        let decoded = document_to_row(&document).unwrap();
        assert_eq!(decoded, row);
        assert!(decoded.get("_id").is_none());
    }

    #[test]
    fn bson_scalar_variants_convert_to_neutral_values() {
        let cases: Vec<(Bson, Value)> = vec![
            (Bson::Double(1.5), Value::Decimal(BigDecimal::from_str("1.5").unwrap())),
            (Bson::Int32(3), Value::Int(3)),
            (Bson::Int64(4), Value::Int(4)),
            (Bson::Decimal128("2.5".parse().unwrap()), Value::Decimal(BigDecimal::from_str("2.5").unwrap())),
            (Bson::Boolean(false), Value::Bool(false)),
            (Bson::Null, Value::Null),
            (Bson::Undefined, Value::Null),
            (Bson::ObjectId(mongodb::bson::oid::ObjectId::from_bytes([1; 12])), Value::String(mongodb::bson::oid::ObjectId::from_bytes([1; 12]).to_hex())),
            (Bson::Binary(mongodb::bson::Binary { subtype: mongodb::bson::spec::BinarySubtype::Generic, bytes: b"hi".to_vec() }), Value::String("hi".to_string())),
            (Bson::Timestamp(mongodb::bson::Timestamp { time: 1, increment: 2 }), Value::String("Timestamp(1, 2)".to_string())),
            (Bson::RegularExpression(mongodb::bson::Regex { pattern: mongodb::bson::raw::CString::try_from("a").unwrap(), options: mongodb::bson::raw::CString::try_from("i").unwrap() }), Value::String("/a/i".to_string())),
            (Bson::JavaScriptCode("code".to_string()), Value::String("code".to_string())),
            (Bson::JavaScriptCodeWithScope(mongodb::bson::JavaScriptCodeWithScope { code: "c".to_string(), scope: Document::new() }), Value::String("c".to_string())),
            (Bson::Symbol("s".to_string()), Value::String("s".to_string())),
            (Bson::MaxKey, Value::String("maxkey".to_string())),
            (Bson::MinKey, Value::String("minkey".to_string())),
            (Bson::DateTime(DateTime::from_millis(0)), Value::DateTime(NaiveDate::from_ymd_opt(1970, 1, 1).unwrap().and_hms_opt(0, 0, 0).unwrap())),
        ];
        for (bson, expected) in cases {
            assert_eq!(bson_to_value(&bson).unwrap(), expected, "{bson:?}");
        }
        let out_of_range = Bson::DateTime(DateTime::from_millis(i64::MAX));
        assert!(bson_to_value(&out_of_range).is_err());
    }

    #[test]
    fn decimal_overflow_and_decimal_fallback_are_reported() {
        let huge = Value::Decimal(
            BigDecimal::from_str("12345678901234567890123456789012345").unwrap(),
        );
        assert!(value_to_bson(&huge).is_err());
        assert_eq!(
            decimal_from_text("not-a-number"),
            Value::String("not-a-number".to_string())
        );
    }
}
