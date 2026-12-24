use std::borrow::Borrow;
use std::fmt::{Display, Formatter};
use std::ops::Deref;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

macro_rules! define_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }

            pub fn is_blank(&self) -> bool {
                self.0.trim().is_empty()
            }

            pub fn into_string(self) -> String {
                self.0
            }
        }

        impl Display for $name {
            fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl Deref for $name {
            type Target = str;

            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl Borrow<str> for $name {
            fn borrow(&self) -> &str {
                &self.0
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(value)
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(value.to_string())
            }
        }

        impl FromStr for $name {
            type Err = std::convert::Infallible;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Ok(Self(s.to_string()))
            }
        }
    };
}

define_id!(
    /// Identifier of a tenant.
    TenantId
);
define_id!(
    /// Identifier of a user.
    UserId
);
define_id!(
    /// Identifier of a data source.
    DataSourceId
);
define_id!(
    /// Identifier of a topic.
    TopicId
);
define_id!(
    /// Identifier of a factor.
    FactorId
);
define_id!(
    /// Identifier of an enumeration.
    EnumId
);
define_id!(
    /// Identifier of a pipeline.
    PipelineId
);
define_id!(
    /// Identifier of a pipeline stage.
    PipelineStageId
);
define_id!(
    /// Identifier of a pipeline unit.
    PipelineUnitId
);
define_id!(
    /// Identifier of a pipeline action.
    PipelineActionId
);
define_id!(
    /// Identifier of an external writer.
    ExternalWriterId
);
define_id!(
    /// Identifier of a stored operation.
    OperationId
);
define_id!(
    /// Identifier of a topic snapshot scheduler.
    TopicSnapshotSchedulerId
);
define_id!(
    /// Identifier of a topic snapshot job lock.
    TopicSnapshotJobLockId
);
