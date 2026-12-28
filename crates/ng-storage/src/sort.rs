use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SortDirection {
    #[default]
    Asc,
    Desc,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SortKey {
    pub column: String,
    pub direction: SortDirection,
}

impl SortKey {
    pub fn asc(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            direction: SortDirection::Asc,
        }
    }

    pub fn desc(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            direction: SortDirection::Desc,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sort_keys_and_directions_round_trip() {
        assert_eq!(SortDirection::default(), SortDirection::Asc);
        for (value, name) in [(SortDirection::Asc, "asc"), (SortDirection::Desc, "desc")] {
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{name}\""));
            let decoded: SortDirection = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }
        let asc = SortKey::asc("name");
        assert_eq!(asc.column, "name");
        assert_eq!(asc.direction, SortDirection::Asc);
        let desc = SortKey::desc("created_at");
        assert_eq!(desc.column, "created_at");
        assert_eq!(desc.direction, SortDirection::Desc);
        let encoded = serde_json::to_value(&desc).unwrap();
        assert_eq!(encoded, json!({"column": "created_at", "direction": "desc"}));
        let decoded: SortKey = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, desc);
    }
}
