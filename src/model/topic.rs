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
