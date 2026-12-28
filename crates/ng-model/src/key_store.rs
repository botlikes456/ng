use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use super::ids::TenantId;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyStore {
    #[serde(default)]
    pub tenant_id: TenantId,
    #[serde(default)]
    pub key_type: String,
    #[serde(default)]
    pub params: Option<JsonValue>,
    #[serde(default)]
    pub created_at: Option<NaiveDateTime>,
    #[serde(default)]
    pub created_by: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;
    use serde_json::json;

    fn timestamp() -> NaiveDateTime {
        NaiveDate::from_ymd_opt(2026, 1, 2)
            .unwrap()
            .and_hms_opt(3, 4, 5)
            .unwrap()
    }

    #[test]
    fn key_store_defaults_and_round_trip() {
        let default_store = KeyStore::default();
        assert_eq!(default_store.tenant_id, TenantId::default());
        assert_eq!(default_store.key_type, "");
        assert_eq!(default_store.params, None);
        let parsed: KeyStore = serde_json::from_value(json!({})).unwrap();
        assert_eq!(parsed, default_store);

        let store = KeyStore {
            tenant_id: TenantId::new("tenant-1"),
            key_type: "AES256-PKCS5-PADDING".to_string(),
            params: Some(json!({"key": "secret", "iv": "vector"})),
            created_at: Some(timestamp()),
            created_by: Some("u-1".to_string()),
        };
        let encoded = serde_json::to_value(&store).unwrap();
        assert_eq!(encoded["tenantId"], json!("tenant-1"));
        assert_eq!(encoded["keyType"], json!("AES256-PKCS5-PADDING"));
        assert_eq!(encoded["createdAt"], json!("2026-01-02T03:04:05"));
        assert_eq!(encoded["createdBy"], json!("u-1"));
        let decoded: KeyStore = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, store);
    }
}
