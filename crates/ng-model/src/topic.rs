use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};

use super::ids::{DataSourceId, EnumId, FactorId, TenantId, TopicId};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TopicKind {
    System,
    #[default]
    Business,
    Synonym,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TopicType {
    Raw,
    Meta,
    #[default]
    Distinct,
    Aggregate,
    Time,
    Ratio,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FactorType {
    Sequence,
    Number,
    Unsigned,
    Text,
    Address,
    Continent,
    Region,
    Country,
    Province,
    City,
    District,
    Road,
    Community,
    Floor,
    ResidenceType,
    ResidentialArea,
    Email,
    Phone,
    Mobile,
    Fax,
    Datetime,
    FullDatetime,
    Date,
    Time,
    Year,
    HalfYear,
    Quarter,
    Month,
    HalfMonth,
    TenDays,
    WeekOfYear,
    WeekOfMonth,
    HalfWeek,
    DayOfMonth,
    DayOfWeek,
    DayKind,
    Hour,
    HourKind,
    Minute,
    Second,
    Millisecond,
    AmPm,
    Gender,
    Occupation,
    DateOfBirth,
    Age,
    IdNo,
    Religion,
    Nationality,
    BizTrade,
    BizScale,
    Boolean,
    Enum,
    Object,
    Array,
}

impl FactorType {
    pub fn is_date_or_time(self) -> bool {
        matches!(
            self,
            Self::FullDatetime | Self::Datetime | Self::Date | Self::Time | Self::DateOfBirth
        )
    }

    pub fn is_numeric(self) -> bool {
        matches!(
            self,
            Self::Sequence
                | Self::Number
                | Self::Unsigned
                | Self::Floor
                | Self::ResidentialArea
                | Self::Age
                | Self::BizScale
                | Self::Year
                | Self::HalfYear
                | Self::Quarter
                | Self::Month
                | Self::HalfMonth
                | Self::TenDays
                | Self::WeekOfYear
                | Self::WeekOfMonth
                | Self::HalfWeek
                | Self::DayOfMonth
                | Self::DayOfWeek
                | Self::DayKind
                | Self::Hour
                | Self::HourKind
                | Self::Minute
                | Self::Second
                | Self::Millisecond
                | Self::AmPm
        )
    }

    pub fn is_object_like(self) -> bool {
        matches!(self, Self::Object | Self::Array)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FactorIndexGroup {
    #[serde(rename = "")]
    Empty,
    #[serde(rename = "i-1")]
    Index1,
    #[serde(rename = "i-2")]
    Index2,
    #[serde(rename = "i-3")]
    Index3,
    #[serde(rename = "i-4")]
    Index4,
    #[serde(rename = "i-5")]
    Index5,
    #[serde(rename = "i-6")]
    Index6,
    #[serde(rename = "i-7")]
    Index7,
    #[serde(rename = "i-8")]
    Index8,
    #[serde(rename = "i-9")]
    Index9,
    #[serde(rename = "i-10")]
    Index10,
    #[serde(rename = "i-11")]
    Index11,
    #[serde(rename = "i-12")]
    Index12,
    #[serde(rename = "i-13")]
    Index13,
    #[serde(rename = "i-14")]
    Index14,
    #[serde(rename = "i-15")]
    Index15,
    #[serde(rename = "u-1")]
    UniqueIndex1,
    #[serde(rename = "u-2")]
    UniqueIndex2,
    #[serde(rename = "u-3")]
    UniqueIndex3,
    #[serde(rename = "u-4")]
    UniqueIndex4,
    #[serde(rename = "u-5")]
    UniqueIndex5,
    #[serde(rename = "u-6")]
    UniqueIndex6,
    #[serde(rename = "u-7")]
    UniqueIndex7,
    #[serde(rename = "u-8")]
    UniqueIndex8,
    #[serde(rename = "u-9")]
    UniqueIndex9,
    #[serde(rename = "u-10")]
    UniqueIndex10,
    #[serde(rename = "u-11")]
    UniqueIndex11,
    #[serde(rename = "u-12")]
    UniqueIndex12,
    #[serde(rename = "u-13")]
    UniqueIndex13,
    #[serde(rename = "u-14")]
    UniqueIndex14,
    #[serde(rename = "u-15")]
    UniqueIndex15,
}

impl FactorIndexGroup {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Empty => "",
            Self::Index1 => "i-1",
            Self::Index2 => "i-2",
            Self::Index3 => "i-3",
            Self::Index4 => "i-4",
            Self::Index5 => "i-5",
            Self::Index6 => "i-6",
            Self::Index7 => "i-7",
            Self::Index8 => "i-8",
            Self::Index9 => "i-9",
            Self::Index10 => "i-10",
            Self::Index11 => "i-11",
            Self::Index12 => "i-12",
            Self::Index13 => "i-13",
            Self::Index14 => "i-14",
            Self::Index15 => "i-15",
            Self::UniqueIndex1 => "u-1",
            Self::UniqueIndex2 => "u-2",
            Self::UniqueIndex3 => "u-3",
            Self::UniqueIndex4 => "u-4",
            Self::UniqueIndex5 => "u-5",
            Self::UniqueIndex6 => "u-6",
            Self::UniqueIndex7 => "u-7",
            Self::UniqueIndex8 => "u-8",
            Self::UniqueIndex9 => "u-9",
            Self::UniqueIndex10 => "u-10",
            Self::UniqueIndex11 => "u-11",
            Self::UniqueIndex12 => "u-12",
            Self::UniqueIndex13 => "u-13",
            Self::UniqueIndex14 => "u-14",
            Self::UniqueIndex15 => "u-15",
        }
    }

    pub fn is_unique(self) -> bool {
        self.as_str().starts_with("u-")
    }

    pub fn is_index(self) -> bool {
        self.as_str().starts_with("i-")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FactorEncryptMethod {
    #[serde(rename = "none")]
    None,
    #[serde(rename = "AES256-PKCS5-PADDING")]
    Aes256Pkcs5Padding,
    #[serde(rename = "MD5")]
    Md5,
    #[serde(rename = "SHA256")]
    Sha256,
    #[serde(rename = "MASK-MAIL")]
    MaskMail,
    #[serde(rename = "MASK-CENTER-3")]
    MaskCenter3,
    #[serde(rename = "MASK-CENTER-5")]
    MaskCenter5,
    #[serde(rename = "MASK-LAST-3")]
    MaskLast3,
    #[serde(rename = "MASK-LAST-6")]
    MaskLast6,
    #[serde(rename = "MASK-DAY")]
    MaskDay,
    #[serde(rename = "MASK-MONTH")]
    MaskMonth,
    #[serde(rename = "MASK-MONTH-DAY")]
    MaskMonthDay,
}

impl FactorEncryptMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Aes256Pkcs5Padding => "AES256-PKCS5-PADDING",
            Self::Md5 => "MD5",
            Self::Sha256 => "SHA256",
            Self::MaskMail => "MASK-MAIL",
            Self::MaskCenter3 => "MASK-CENTER-3",
            Self::MaskCenter5 => "MASK-CENTER-5",
            Self::MaskLast3 => "MASK-LAST-3",
            Self::MaskLast6 => "MASK-LAST-6",
            Self::MaskDay => "MASK-DAY",
            Self::MaskMonth => "MASK-MONTH",
            Self::MaskMonthDay => "MASK-MONTH-DAY",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Factor {
    #[serde(default)]
    pub factor_id: FactorId,
    #[serde(rename = "type", default)]
    pub factor_type: Option<FactorType>,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub enum_id: Option<EnumId>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub default_value: Option<String>,
    #[serde(default)]
    pub flatten: bool,
    #[serde(default)]
    pub index_group: Option<FactorIndexGroup>,
    #[serde(default)]
    pub encrypt: Option<FactorEncryptMethod>,
    #[serde(default)]
    pub precision: Option<String>,
}

impl Factor {
    pub fn new(
        factor_id: impl Into<FactorId>,
        name: impl Into<String>,
        factor_type: FactorType,
    ) -> Self {
        Self {
            factor_id: factor_id.into(),
            factor_type: Some(factor_type),
            name: name.into(),
            ..Self::default()
        }
    }

    pub fn is_hierarchy(&self) -> bool {
        self.name.contains('.')
    }

    pub fn normalized_name(&self) -> String {
        self.name.trim().to_string()
    }
}

fn default_version() -> i64 {
    1
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Topic {
    #[serde(default)]
    pub topic_id: TopicId,
    #[serde(default)]
    pub name: String,
    #[serde(rename = "type", default)]
    pub topic_type: TopicType,
    #[serde(default)]
    pub kind: TopicKind,
    #[serde(default)]
    pub data_source_id: Option<DataSourceId>,
    #[serde(default)]
    pub factors: Vec<Factor>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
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

impl Default for Topic {
    fn default() -> Self {
        Self {
            topic_id: TopicId::default(),
            name: String::new(),
            topic_type: TopicType::Distinct,
            kind: TopicKind::Business,
            data_source_id: None,
            factors: Vec::new(),
            description: None,
            tags: None,
            tenant_id: TenantId::default(),
            created_at: None,
            created_by: None,
            last_modified_at: None,
            last_modified_by: None,
            version: 1,
        }
    }
}

impl Topic {
    pub fn is_raw(&self) -> bool {
        self.topic_type == TopicType::Raw
    }

    pub fn is_aggregation(&self) -> bool {
        matches!(
            self.topic_type,
            TopicType::Aggregate | TopicType::Ratio | TopicType::Time
        )
    }

    pub fn is_synonym(&self) -> bool {
        self.kind == TopicKind::Synonym
    }

    pub fn find_factor_by_id(&self, factor_id: &FactorId) -> Option<&Factor> {
        self.factors
            .iter()
            .find(|factor| &factor.factor_id == factor_id)
    }

    pub fn find_factor_by_name(&self, name: &str) -> Option<&Factor> {
        let name = name.trim();
        self.factors
            .iter()
            .find(|factor| factor.name.trim() == name)
    }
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

    fn factor_type_cases() -> Vec<(FactorType, &'static str)> {
        vec![
            (FactorType::Sequence, "sequence"),
            (FactorType::Number, "number"),
            (FactorType::Unsigned, "unsigned"),
            (FactorType::Text, "text"),
            (FactorType::Address, "address"),
            (FactorType::Continent, "continent"),
            (FactorType::Region, "region"),
            (FactorType::Country, "country"),
            (FactorType::Province, "province"),
            (FactorType::City, "city"),
            (FactorType::District, "district"),
            (FactorType::Road, "road"),
            (FactorType::Community, "community"),
            (FactorType::Floor, "floor"),
            (FactorType::ResidenceType, "residence-type"),
            (FactorType::ResidentialArea, "residential-area"),
            (FactorType::Email, "email"),
            (FactorType::Phone, "phone"),
            (FactorType::Mobile, "mobile"),
            (FactorType::Fax, "fax"),
            (FactorType::Datetime, "datetime"),
            (FactorType::FullDatetime, "full-datetime"),
            (FactorType::Date, "date"),
            (FactorType::Time, "time"),
            (FactorType::Year, "year"),
            (FactorType::HalfYear, "half-year"),
            (FactorType::Quarter, "quarter"),
            (FactorType::Month, "month"),
            (FactorType::HalfMonth, "half-month"),
            (FactorType::TenDays, "ten-days"),
            (FactorType::WeekOfYear, "week-of-year"),
            (FactorType::WeekOfMonth, "week-of-month"),
            (FactorType::HalfWeek, "half-week"),
            (FactorType::DayOfMonth, "day-of-month"),
            (FactorType::DayOfWeek, "day-of-week"),
            (FactorType::DayKind, "day-kind"),
            (FactorType::Hour, "hour"),
            (FactorType::HourKind, "hour-kind"),
            (FactorType::Minute, "minute"),
            (FactorType::Second, "second"),
            (FactorType::Millisecond, "millisecond"),
            (FactorType::AmPm, "am-pm"),
            (FactorType::Gender, "gender"),
            (FactorType::Occupation, "occupation"),
            (FactorType::DateOfBirth, "date-of-birth"),
            (FactorType::Age, "age"),
            (FactorType::IdNo, "id-no"),
            (FactorType::Religion, "religion"),
            (FactorType::Nationality, "nationality"),
            (FactorType::BizTrade, "biz-trade"),
            (FactorType::BizScale, "biz-scale"),
            (FactorType::Boolean, "boolean"),
            (FactorType::Enum, "enum"),
            (FactorType::Object, "object"),
            (FactorType::Array, "array"),
        ]
    }

    #[test]
    fn topic_enums_round_trip_and_default() {
        assert_eq!(TopicKind::default(), TopicKind::Business);
        for (value, name) in [
            (TopicKind::System, "system"),
            (TopicKind::Business, "business"),
            (TopicKind::Synonym, "synonym"),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), format!("\"{name}\""));
            let decoded: TopicKind = serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(decoded, value);
        }
        assert_eq!(TopicType::default(), TopicType::Distinct);
        for (value, name) in [
            (TopicType::Raw, "raw"),
            (TopicType::Meta, "meta"),
            (TopicType::Distinct, "distinct"),
            (TopicType::Aggregate, "aggregate"),
            (TopicType::Time, "time"),
            (TopicType::Ratio, "ratio"),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), format!("\"{name}\""));
            let decoded: TopicType = serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(decoded, value);
        }
    }

    #[test]
    fn factor_type_round_trips_and_predicates_match_watchmen() {
        let cases = factor_type_cases();
        assert_eq!(cases.len(), 55);
        for (value, name) in cases {
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{name}\""));
            let decoded: FactorType = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
            let expected_date = matches!(
                name,
                "datetime" | "full-datetime" | "date" | "time" | "date-of-birth"
            );
            assert_eq!(value.is_date_or_time(), expected_date);
            let expected_numeric = matches!(
                name,
                "sequence"
                    | "number"
                    | "unsigned"
                    | "floor"
                    | "residential-area"
                    | "age"
                    | "biz-scale"
                    | "year"
                    | "half-year"
                    | "quarter"
                    | "month"
                    | "half-month"
                    | "ten-days"
                    | "week-of-year"
                    | "week-of-month"
                    | "half-week"
                    | "day-of-month"
                    | "day-of-week"
                    | "day-kind"
                    | "hour"
                    | "hour-kind"
                    | "minute"
                    | "second"
                    | "millisecond"
                    | "am-pm"
            );
            assert_eq!(value.is_numeric(), expected_numeric);
            assert_eq!(
                value.is_object_like(),
                matches!(name, "object" | "array")
            );
        }
    }

    #[test]
    fn factor_index_groups_and_encrypt_methods_round_trip() {
        let groups = [
            (FactorIndexGroup::Empty, ""),
            (FactorIndexGroup::Index1, "i-1"),
            (FactorIndexGroup::Index2, "i-2"),
            (FactorIndexGroup::Index3, "i-3"),
            (FactorIndexGroup::Index4, "i-4"),
            (FactorIndexGroup::Index5, "i-5"),
            (FactorIndexGroup::Index6, "i-6"),
            (FactorIndexGroup::Index7, "i-7"),
            (FactorIndexGroup::Index8, "i-8"),
            (FactorIndexGroup::Index9, "i-9"),
            (FactorIndexGroup::Index10, "i-10"),
            (FactorIndexGroup::Index11, "i-11"),
            (FactorIndexGroup::Index12, "i-12"),
            (FactorIndexGroup::Index13, "i-13"),
            (FactorIndexGroup::Index14, "i-14"),
            (FactorIndexGroup::Index15, "i-15"),
            (FactorIndexGroup::UniqueIndex1, "u-1"),
            (FactorIndexGroup::UniqueIndex2, "u-2"),
            (FactorIndexGroup::UniqueIndex3, "u-3"),
            (FactorIndexGroup::UniqueIndex4, "u-4"),
            (FactorIndexGroup::UniqueIndex5, "u-5"),
            (FactorIndexGroup::UniqueIndex6, "u-6"),
            (FactorIndexGroup::UniqueIndex7, "u-7"),
            (FactorIndexGroup::UniqueIndex8, "u-8"),
            (FactorIndexGroup::UniqueIndex9, "u-9"),
            (FactorIndexGroup::UniqueIndex10, "u-10"),
            (FactorIndexGroup::UniqueIndex11, "u-11"),
            (FactorIndexGroup::UniqueIndex12, "u-12"),
            (FactorIndexGroup::UniqueIndex13, "u-13"),
            (FactorIndexGroup::UniqueIndex14, "u-14"),
            (FactorIndexGroup::UniqueIndex15, "u-15"),
        ];
        for (value, expected) in groups {
            assert_eq!(value.as_str(), expected);
            assert_eq!(value.is_unique(), expected.starts_with("u-"));
            assert_eq!(value.is_index(), expected.starts_with("i-"));
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{expected}\""));
            let decoded: FactorIndexGroup = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }

        let methods = [
            (FactorEncryptMethod::None, "none"),
            (FactorEncryptMethod::Aes256Pkcs5Padding, "AES256-PKCS5-PADDING"),
            (FactorEncryptMethod::Md5, "MD5"),
            (FactorEncryptMethod::Sha256, "SHA256"),
            (FactorEncryptMethod::MaskMail, "MASK-MAIL"),
            (FactorEncryptMethod::MaskCenter3, "MASK-CENTER-3"),
            (FactorEncryptMethod::MaskCenter5, "MASK-CENTER-5"),
            (FactorEncryptMethod::MaskLast3, "MASK-LAST-3"),
            (FactorEncryptMethod::MaskLast6, "MASK-LAST-6"),
            (FactorEncryptMethod::MaskDay, "MASK-DAY"),
            (FactorEncryptMethod::MaskMonth, "MASK-MONTH"),
            (FactorEncryptMethod::MaskMonthDay, "MASK-MONTH-DAY"),
        ];
        for (value, expected) in methods {
            assert_eq!(value.as_str(), expected);
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{expected}\""));
            let decoded: FactorEncryptMethod = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }
    }

    #[test]
    fn factor_constructors_and_helpers_work() {
        let factor = Factor::new(FactorId::new("f-1"), "customer.id", FactorType::Text);
        assert_eq!(factor.factor_id, FactorId::new("f-1"));
        assert_eq!(factor.name, "customer.id");
        assert_eq!(factor.factor_type, Some(FactorType::Text));
        assert!(factor.is_hierarchy());
        assert_eq!(factor.normalized_name(), "customer.id");

        let plain = Factor::new("f-2", "  amount  ", FactorType::Number);
        assert!(!plain.is_hierarchy());
        assert_eq!(plain.normalized_name(), "amount");

        let parsed: Factor = serde_json::from_str("{}").unwrap();
        assert_eq!(parsed, Factor::default());
        assert_eq!(Factor::default().factor_type, None);

        let full = Factor {
            factor_id: FactorId::new("f-3"),
            factor_type: Some(FactorType::Number),
            name: "amount".to_string(),
            enum_id: Some(EnumId::new("e-1")),
            label: Some("Amount".to_string()),
            description: Some("money".to_string()),
            default_value: Some("0".to_string()),
            flatten: true,
            index_group: Some(FactorIndexGroup::Index1),
            encrypt: Some(FactorEncryptMethod::Md5),
            precision: Some("16,2".to_string()),
        };
        let encoded = serde_json::to_value(&full).unwrap();
        assert_eq!(encoded["factorId"], json!("f-3"));
        assert_eq!(encoded["enumId"], json!("e-1"));
        assert_eq!(encoded["defaultValue"], json!("0"));
        assert_eq!(encoded["indexGroup"], json!("i-1"));
        let decoded: Factor = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, full);
    }

    #[test]
    fn topic_defaults_helpers_and_round_trip() {
        let default_topic = Topic::default();
        assert_eq!(default_topic.topic_type, TopicType::Distinct);
        assert_eq!(default_topic.kind, TopicKind::Business);
        assert_eq!(default_topic.version, 1);
        assert!(default_topic.factors.is_empty());
        let parsed: Topic = serde_json::from_str("{}").unwrap();
        assert_eq!(parsed, default_topic);

        for topic_type in [
            TopicType::Raw,
            TopicType::Meta,
            TopicType::Distinct,
            TopicType::Aggregate,
            TopicType::Time,
            TopicType::Ratio,
        ] {
            let topic = Topic {
                topic_type,
                ..Topic::default()
            };
            assert_eq!(topic.is_raw(), topic_type == TopicType::Raw);
            assert_eq!(
                topic.is_aggregation(),
                matches!(
                    topic_type,
                    TopicType::Aggregate | TopicType::Ratio | TopicType::Time
                )
            );
        }
        for kind in [TopicKind::System, TopicKind::Business, TopicKind::Synonym] {
            let topic = Topic {
                kind,
                ..Topic::default()
            };
            assert_eq!(topic.is_synonym(), kind == TopicKind::Synonym);
        }

        let topic = Topic {
            topic_id: TopicId::new("t-1"),
            name: "orders".to_string(),
            topic_type: TopicType::Aggregate,
            kind: TopicKind::Synonym,
            data_source_id: Some(DataSourceId::new("ds-1")),
            factors: vec![
                Factor::new("f-1", " customer.id ", FactorType::Text),
                Factor::new("f-2", "amount", FactorType::Number),
            ],
            description: Some("orders topic".to_string()),
            tags: Some(vec!["sales".to_string()]),
            tenant_id: TenantId::new("tenant-1"),
            created_at: Some(timestamp()),
            created_by: Some("u-1".to_string()),
            last_modified_at: Some(timestamp()),
            last_modified_by: Some("u-2".to_string()),
            version: 4,
        };
        assert!(topic.is_aggregation());
        assert!(!topic.is_raw());
        assert!(topic.is_synonym());
        assert_eq!(
            topic.find_factor_by_id(&FactorId::new("f-1")).map(|factor| factor.name.as_str()),
            Some(" customer.id ")
        );
        assert!(topic.find_factor_by_id(&FactorId::new("missing")).is_none());
        assert_eq!(
            topic.find_factor_by_name("customer.id").map(|factor| factor.factor_id.clone()),
            Some(FactorId::new("f-1"))
        );
        assert!(topic.find_factor_by_name("missing").is_none());

        let encoded = serde_json::to_value(&topic).unwrap();
        assert_eq!(encoded["topicId"], json!("t-1"));
        assert_eq!(encoded["dataSourceId"], json!("ds-1"));
        assert_eq!(encoded["tenantId"], json!("tenant-1"));
        assert_eq!(encoded["lastModifiedBy"], json!("u-2"));
        let decoded: Topic = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, topic);
    }
}
