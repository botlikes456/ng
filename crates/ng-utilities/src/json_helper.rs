use serde::Serialize;
use serde_json::Value as JsonValue;

#[derive(Debug, thiserror::Error)]
pub enum JsonError {
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

/// Serializes compact JSON with non-ASCII characters left unescaped, matching
/// `DEFAULT_JSON_CONFIG` in upstream `json_helper`.
pub fn serialize_to_json<T: Serialize>(value: &T) -> Result<String, JsonError> {
    Ok(serde_json::to_string(value)?)
}

/// Deserializes JSON text; `None` or whitespace-only input returns `Ok(None)`.
pub fn deserialize_from_json(text: Option<&str>) -> Result<Option<JsonValue>, JsonError> {
    match text {
        None => Ok(None),
        Some(text) if text.trim().is_empty() => Ok(None),
        Some(text) => Ok(Some(serde_json::from_str(text)?)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
    use serde::Serialize;
    use serde_json::json;

    #[derive(Serialize)]
    struct Payload {
        name: String,
        items: Vec<i32>,
        date: NaiveDate,
        time: NaiveTime,
        datetime: NaiveDateTime,
    }

    struct TestPayload {
        fail: bool,
        payload: Payload,
    }

    impl Serialize for TestPayload {
        fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            if self.fail {
                Err(serde::ser::Error::custom("cannot serialize"))
            } else {
                self.payload.serialize(serializer)
            }
        }
    }

    fn payload(fail: bool) -> TestPayload {
        let date = NaiveDate::from_ymd_opt(2026, 1, 2).unwrap();
        let time = NaiveTime::from_hms_opt(3, 4, 5).unwrap();
        TestPayload {
            fail,
            payload: Payload {
                name: "南公".to_string(),
                items: vec![1, 2],
                date,
                time,
                datetime: NaiveDateTime::new(date, time),
            },
        }
    }

    #[test]
    fn serialize_writes_compact_unescaped_json_and_errors() {
        let encoded = serialize_to_json(&payload(false)).unwrap();
        assert_eq!(
            encoded,
            "{\"name\":\"南公\",\"items\":[1,2],\"date\":\"2026-01-02\",\"time\":\"03:04:05\",\"datetime\":\"2026-01-02T03:04:05\"}"
        );
        assert!(encoded.contains("南公"));
        let error = serialize_to_json(&payload(true)).unwrap_err();
        assert!(error.to_string().contains("json error"));
        let value = json!({"name": "南公"});
        assert!(value.to_string().contains("南公"));
    }

    #[test]
    fn deserialize_handles_none_blank_valid_and_invalid_json() {
        assert_eq!(deserialize_from_json(None).unwrap(), None);
        assert_eq!(deserialize_from_json(Some("")).unwrap(), None);
        assert_eq!(deserialize_from_json(Some("   \n")).unwrap(), None);
        assert_eq!(
            deserialize_from_json(Some("{\"a\":1}")).unwrap(),
            Some(json!({"a": 1}))
        );
        let error = deserialize_from_json(Some("{bad")).unwrap_err();
        assert!(error.to_string().contains("json error"));
    }
}
