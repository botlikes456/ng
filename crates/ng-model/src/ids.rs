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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeSet, HashSet};

    macro_rules! check_id {
        ($ty:ty) => {{
            let default = <$ty>::default();
            assert!(default.is_blank());
            assert_eq!(default.as_str(), "");
            let id = <$ty>::new("abc");
            assert_eq!(id.as_str(), "abc");
            assert!(!id.is_blank());
            assert_eq!(id.to_string(), "abc");
            assert_eq!(&*id, "abc");
            let as_ref: &str = id.as_ref();
            assert_eq!(as_ref, "abc");
            let borrowed: &str = std::borrow::Borrow::borrow(&id);
            assert_eq!(borrowed, "abc");
            let from_string: $ty = String::from("abc").into();
            assert_eq!(from_string, id);
            let from_str_ref: $ty = "abc".into();
            assert_eq!(from_str_ref, id);
            let parsed: $ty = "abc".parse().unwrap();
            assert_eq!(parsed, id);
            let encoded = serde_json::to_string(&id).unwrap();
            assert_eq!(encoded, "\"abc\"");
            let decoded: $ty = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, id);
            let mut ordered = BTreeSet::new();
            ordered.insert(id.clone());
            ordered.insert(from_str_ref.clone());
            assert_eq!(ordered.len(), 1);
            let mut hashed = HashSet::new();
            hashed.insert(id.clone());
            assert!(hashed.contains(&from_string));
            assert!(<$ty>::new("a") < <$ty>::new("b"));
            assert!(<$ty>::new("  ").is_blank());
            assert_eq!(<$ty>::new("  x  ").as_str(), "  x  ");
            let owned: String = id.clone().into_string();
            assert_eq!(owned, "abc");
            owned
        }};
    }

    #[test]
    fn generated_id_types_support_all_traits() {
        let ids = vec![
            check_id!(TenantId),
            check_id!(UserId),
            check_id!(DataSourceId),
            check_id!(TopicId),
            check_id!(FactorId),
            check_id!(EnumId),
            check_id!(PipelineId),
            check_id!(PipelineStageId),
            check_id!(PipelineUnitId),
            check_id!(PipelineActionId),
            check_id!(ExternalWriterId),
            check_id!(OperationId),
            check_id!(TopicSnapshotSchedulerId),
            check_id!(TopicSnapshotJobLockId),
        ];
        assert_eq!(ids.len(), 14);
        assert!(ids.iter().all(|id| id == "abc"));
        assert_eq!(ids.iter().map(String::as_str).collect::<HashSet<_>>().len(), 1);
    }
}
