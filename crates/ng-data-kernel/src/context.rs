use std::sync::{Arc, RwLock};

use chrono::{NaiveDateTime, Timelike};
use serde::{Deserialize, Serialize};

use ng_model::{TenantId, UserId};

use super::encryption::EncryptionService;
use super::internal_id::{IdGenerator, SnowflakeIdGenerator};

/// Minimal principal context. It is intentionally not backed by an authentication system.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Principal {
    #[serde(default)]
    pub tenant_id: TenantId,
    #[serde(default)]
    pub user_id: Option<UserId>,
    #[serde(default)]
    pub user_name: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
}

impl Principal {
    pub fn new(tenant_id: impl Into<TenantId>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            user_id: None,
            user_name: None,
            role: None,
        }
    }

    pub fn with_user(mut self, user_id: impl Into<UserId>, user_name: impl Into<String>) -> Self {
        self.user_id = Some(user_id.into());
        self.user_name = Some(user_name.into());
        self
    }

    pub fn actor_id(&self) -> Option<String> {
        self.user_id.as_ref().map(|id| id.to_string())
    }
}

pub trait Clock: Send + Sync {
    fn now(&self) -> NaiveDateTime;
}

#[derive(Clone, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> NaiveDateTime {
        let now = chrono::Local::now().naive_local();
        now.with_nanosecond(0).unwrap_or(now)
    }
}

#[derive(Debug)]
pub struct FixedClock {
    now: RwLock<NaiveDateTime>,
}

impl FixedClock {
    pub fn new(now: NaiveDateTime) -> Self {
        Self {
            now: RwLock::new(now),
        }
    }

    pub fn set(&self, now: NaiveDateTime) {
        let mut guard = self.now.write().expect("fixed clock lock poisoned");
        *guard = now;
    }

    pub fn advance_seconds(&self, seconds: i64) {
        let mut guard = self.now.write().expect("fixed clock lock poisoned");
        *guard += chrono::Duration::seconds(seconds);
    }
}

impl Clock for FixedClock {
    fn now(&self) -> NaiveDateTime {
        *self.now.read().expect("fixed clock lock poisoned")
    }
}

#[derive(Clone)]
pub struct DataContext {
    pub principal: Principal,
    pub encryption: Arc<EncryptionService>,
    pub ids: Arc<dyn IdGenerator>,
    pub clock: Arc<dyn Clock>,
}

impl DataContext {
    pub fn new(principal: Principal) -> Self {
        // Worker id 0 is always within the valid range 0..=MAX_WORKER_ID.
        let ids: Arc<dyn IdGenerator> = Arc::new(
            SnowflakeIdGenerator::new(0).expect("worker id 0 is within the valid range"),
        );
        Self {
            principal,
            encryption: Arc::new(EncryptionService::default()),
            ids,
            clock: Arc::new(SystemClock),
        }
    }

    pub fn with_encryption(mut self, encryption: Arc<EncryptionService>) -> Self {
        self.encryption = encryption;
        self
    }

    pub fn with_ids(mut self, ids: Arc<dyn IdGenerator>) -> Self {
        self.ids = ids;
        self
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_principal(mut self, principal: Principal) -> Self {
        self.principal = principal;
        self
    }

    pub fn tenant_id(&self) -> &TenantId {
        &self.principal.tenant_id
    }
}

impl Default for DataContext {
    fn default() -> Self {
        Self::new(Principal::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    #[test]
    fn principal_tracks_user_and_actor_id() {
        let principal = Principal::new("tenant-1");
        assert_eq!(principal.tenant_id.as_str(), "tenant-1");
        assert_eq!(principal.user_id, None);
        assert_eq!(principal.user_name, None);
        assert_eq!(principal.role, None);
        assert_eq!(principal.actor_id(), None);

        let principal = principal.with_user("user-7", "Alice");
        assert_eq!(principal.actor_id().as_deref(), Some("user-7"));
        assert_eq!(principal.user_name.as_deref(), Some("Alice"));
    }

    #[test]
    fn fixed_clock_reads_sets_and_advances() {
        let start = NaiveDate::from_ymd_opt(2026, 2, 15)
            .unwrap()
            .and_hms_opt(10, 20, 30)
            .unwrap();
        let clock = FixedClock::new(start);
        assert_eq!(clock.now(), start);

        let updated = start + chrono::Duration::hours(1);
        clock.set(updated);
        assert_eq!(clock.now(), updated);

        clock.advance_seconds(90);
        assert_eq!(clock.now(), updated + chrono::Duration::seconds(90));
    }

    #[test]
    fn system_clock_truncates_sub_second_precision() {
        let clock = SystemClock;
        let now = clock.now();
        assert_eq!(now.nanosecond(), 0);
        assert!(now.and_utc().timestamp() > 0);
    }

    #[test]
    fn data_context_defaults_and_builders() {
        let context = DataContext::default();
        assert_eq!(context.tenant_id().as_str(), "");
        assert!(context.principal.actor_id().is_none());

        let fixed = FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        );
        let encryption = Arc::new(EncryptionService::default());
        let ids: Arc<dyn IdGenerator> = Arc::new(SnowflakeIdGenerator::new(3).unwrap());
        let principal = Principal::new("tenant-9").with_user("u-1", "User");
        let context = DataContext::new(Principal::new("tenant-0"))
            .with_encryption(encryption.clone())
            .with_ids(ids.clone())
            .with_clock(Arc::new(fixed))
            .with_principal(principal.clone());
        assert_eq!(context.tenant_id().as_str(), "tenant-9");
        assert_eq!(context.principal, principal);
        assert!(Arc::ptr_eq(&context.encryption, &encryption));
        assert_eq!(context.clock.now().time().to_string(), "03:04:05");
    }
}
