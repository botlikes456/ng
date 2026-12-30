use std::collections::BTreeSet;
use std::fmt::{Display, Formatter};

use serde::{Deserialize, Serialize};

use crate::error::StorageError;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BackendKind {
    PostgreSql,
    MySql,
    Memory,
    Oracle,
    MsSql,
    MongoDb,
    S3,
    Oss,
    Adls,
    FileSystem,
    Custom(String),
}

impl Display for BackendKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PostgreSql => f.write_str("postgresql"),
            Self::MySql => f.write_str("mysql"),
            Self::Memory => f.write_str("memory"),
            Self::Oracle => f.write_str("oracle"),
            Self::MsSql => f.write_str("mssql"),
            Self::MongoDb => f.write_str("mongodb"),
            Self::S3 => f.write_str("s3"),
            Self::Oss => f.write_str("oss"),
            Self::Adls => f.write_str("adls"),
            Self::FileSystem => f.write_str("filesystem"),
            Self::Custom(name) => f.write_str(name),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Capability {
    Transactions,
    Savepoints,
    RowLock,
    RowLockNoWait,
    SkipLocked,
    SchemaCreate,
    SchemaAlter,
    SchemaDrop,
    SchemaReflect,
    SchemaTruncate,
    Distinct,
    Projection,
    GroupBy,
    AggregateCount,
    AggregateCountDistinct,
    AggregateSum,
    AggregateAvg,
    AggregateMax,
    AggregateMin,
    CriteriaIn,
    CriteriaLike,
    CriteriaComputedArithmetic,
    CriteriaComputedDate,
    CriteriaComputedCase,
    SortMultiple,
    OffsetPagination,
    BatchInsert,
    NativeJson,
    QueryHints,
}

impl Display for Capability {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageCapabilities {
    pub backend: BackendKind,
    flags: BTreeSet<Capability>,
}

impl StorageCapabilities {
    pub fn new(backend: BackendKind) -> Self {
        Self {
            backend,
            flags: BTreeSet::new(),
        }
    }

    pub fn with(mut self, capability: Capability) -> Self {
        self.flags.insert(capability);
        self
    }

    pub fn with_all<I>(mut self, capabilities: I) -> Self
    where
        I: IntoIterator<Item = Capability>,
    {
        self.flags.extend(capabilities);
        self
    }

    pub fn without(mut self, capability: Capability) -> Self {
        self.flags.remove(&capability);
        self
    }

    pub fn supports(&self, capability: Capability) -> bool {
        self.flags.contains(&capability)
    }

    pub fn require(&self, capability: Capability) -> Result<(), StorageError> {
        if self.supports(capability) {
            Ok(())
        } else {
            Err(StorageError::unsupported(self.backend.clone(), capability))
        }
    }

    pub fn capabilities(&self) -> impl Iterator<Item = Capability> + '_ {
        self.flags.iter().copied()
    }
}

use crate::schema::SchemaChange;

pub fn capability_for_schema_change(change: &SchemaChange) -> Capability {
    match change {
        SchemaChange::CreateTable { .. } => Capability::SchemaCreate,
        SchemaChange::AlterTable { .. } => Capability::SchemaAlter,
        SchemaChange::DropTable { .. } => Capability::SchemaDrop,
        SchemaChange::CreateIndex { .. } | SchemaChange::DropIndex { .. } => {
            Capability::SchemaAlter
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn backend_kind_display_and_serde_round_trip() {
        let cases = [
            (BackendKind::PostgreSql, "postgresql"),
            (BackendKind::MySql, "mysql"),
            (BackendKind::Memory, "memory"),
            (BackendKind::Oracle, "oracle"),
            (BackendKind::MsSql, "mssql"),
            (BackendKind::MongoDb, "mongodb"),
            (BackendKind::S3, "s3"),
            (BackendKind::Oss, "oss"),
            (BackendKind::Adls, "adls"),
            (BackendKind::FileSystem, "filesystem"),
            (BackendKind::Custom("custom-db".to_string()), "custom-db"),
        ];
        for (value, display) in cases {
            assert_eq!(value.to_string(), display);
            let encoded = serde_json::to_string(&value).unwrap();
            let decoded: BackendKind = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }
        assert_eq!(serde_json::to_string(&BackendKind::Memory).unwrap(), "\"memory\"");
        let decoded: BackendKind = serde_json::from_str("\"memory\"").unwrap();
        assert_eq!(decoded, BackendKind::Memory);
    }

    #[test]
    fn capability_display_and_serde_round_trip() {
        let cases = [
            (Capability::Transactions, "transactions", "Transactions"),
            (Capability::Savepoints, "savepoints", "Savepoints"),
            (Capability::RowLock, "row-lock", "RowLock"),
            (Capability::RowLockNoWait, "row-lock-no-wait", "RowLockNoWait"),
            (Capability::SkipLocked, "skip-locked", "SkipLocked"),
            (Capability::SchemaCreate, "schema-create", "SchemaCreate"),
            (Capability::SchemaAlter, "schema-alter", "SchemaAlter"),
            (Capability::SchemaDrop, "schema-drop", "SchemaDrop"),
            (Capability::SchemaReflect, "schema-reflect", "SchemaReflect"),
            (Capability::SchemaTruncate, "schema-truncate", "SchemaTruncate"),
            (Capability::Distinct, "distinct", "Distinct"),
            (Capability::Projection, "projection", "Projection"),
            (Capability::GroupBy, "group-by", "GroupBy"),
            (Capability::AggregateCount, "aggregate-count", "AggregateCount"),
            (
                Capability::AggregateCountDistinct,
                "aggregate-count-distinct",
                "AggregateCountDistinct",
            ),
            (Capability::AggregateSum, "aggregate-sum", "AggregateSum"),
            (Capability::AggregateAvg, "aggregate-avg", "AggregateAvg"),
            (Capability::AggregateMax, "aggregate-max", "AggregateMax"),
            (Capability::AggregateMin, "aggregate-min", "AggregateMin"),
            (Capability::CriteriaIn, "criteria-in", "CriteriaIn"),
            (Capability::CriteriaLike, "criteria-like", "CriteriaLike"),
            (
                Capability::CriteriaComputedArithmetic,
                "criteria-computed-arithmetic",
                "CriteriaComputedArithmetic",
            ),
            (
                Capability::CriteriaComputedDate,
                "criteria-computed-date",
                "CriteriaComputedDate",
            ),
            (
                Capability::CriteriaComputedCase,
                "criteria-computed-case",
                "CriteriaComputedCase",
            ),
            (Capability::SortMultiple, "sort-multiple", "SortMultiple"),
            (
                Capability::OffsetPagination,
                "offset-pagination",
                "OffsetPagination",
            ),
            (Capability::BatchInsert, "batch-insert", "BatchInsert"),
            (Capability::NativeJson, "native-json", "NativeJson"),
            (Capability::QueryHints, "query-hints", "QueryHints"),
        ];
        for (value, wire, display) in cases {
            assert_eq!(value.to_string(), display);
            let encoded = serde_json::to_string(&value).unwrap();
            assert_eq!(encoded, format!("\"{wire}\""));
            let decoded: Capability = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, value);
        }
    }

    #[test]
    fn storage_capabilities_builder_and_require() {
        let capabilities = StorageCapabilities::new(BackendKind::Memory);
        assert_eq!(capabilities.backend, BackendKind::Memory);
        assert!(capabilities.capabilities().next().is_none());
        assert!(!capabilities.supports(Capability::Transactions));

        let capabilities = capabilities
            .with(Capability::Transactions)
            .with_all([Capability::Projection, Capability::Distinct])
            .without(Capability::Savepoints);
        assert!(capabilities.supports(Capability::Transactions));
        assert!(capabilities.supports(Capability::Distinct));
        assert!(capabilities.supports(Capability::Projection));
        assert!(!capabilities.supports(Capability::Savepoints));
        assert!(capabilities.require(Capability::Transactions).is_ok());
        let error = capabilities.require(Capability::QueryHints).unwrap_err();
        assert_eq!(
            error,
            StorageError::UnsupportedCapability {
                backend: BackendKind::Memory,
                capability: Capability::QueryHints
            }
        );
        let collected: Vec<Capability> = capabilities.capabilities().collect();
        assert_eq!(
            collected,
            vec![
                Capability::Transactions,
                Capability::Distinct,
                Capability::Projection
            ]
        );

        let removed = capabilities.clone().without(Capability::Transactions);
        assert!(!removed.supports(Capability::Transactions));
        assert_eq!(
            StorageCapabilities::new(BackendKind::Memory).with_all([Capability::Transactions]),
            StorageCapabilities::new(BackendKind::Memory).with(Capability::Transactions)
        );

        let encoded = serde_json::to_value(&capabilities).unwrap();
        assert_eq!(encoded["backend"], json!("memory"));
        assert_eq!(
            encoded["flags"],
            json!(["transactions", "distinct", "projection"])
        );
        let decoded: StorageCapabilities = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, capabilities);
        let explicit: StorageCapabilities =
            serde_json::from_value(json!({"backend": "memory", "flags": ["transactions"]}))
                .unwrap();
        assert_eq!(
            explicit,
            StorageCapabilities::new(BackendKind::Memory).with(Capability::Transactions)
        );
    }
}
