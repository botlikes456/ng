use std::collections::BTreeSet;
use std::fmt::{Display, Formatter};

use serde::{Deserialize, Serialize};

use super::error::StorageError;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BackendKind {
    PostgreSql,
    MySql,
    Memory,
    Oracle,
    MsSql,
    MongoDb,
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

pub fn capability_for_schema_change(change: &super::schema::SchemaChange) -> Capability {
    match change {
        super::schema::SchemaChange::CreateTable { .. } => Capability::SchemaCreate,
        super::schema::SchemaChange::AlterTable { .. } => Capability::SchemaAlter,
        super::schema::SchemaChange::DropTable { .. } => Capability::SchemaDrop,
        super::schema::SchemaChange::CreateIndex { .. }
        | super::schema::SchemaChange::DropIndex { .. } => Capability::SchemaAlter,
    }
}
