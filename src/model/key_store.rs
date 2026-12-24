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
